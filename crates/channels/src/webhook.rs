use std::net::SocketAddr;
use std::time::Duration;

use async_trait::async_trait;
use ns_core::{is_disallowed_webhook_ip, Notification, RecipientAddress};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde::Serialize;
use uuid::Uuid;

use crate::channel::NotificationChannel;
use crate::error::{ChannelError, ChannelResult};

/// Request timeout `WebhookChannel::default` gives its client.
///
/// The URL a webhook POSTs to is tenant-supplied, so it can point at a
/// host that never responds at all. Without a bound, that single stuck
/// request would hold a worker slot indefinitely -- never succeeding,
/// never failing, and so never tripping the circuit breaker either, since
/// there is no attempt for it to count as a failure.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Re-checks every address a webhook host resolves to against the same
/// disallowed ranges `RecipientAddress::validate` checks a literal address
/// against.
///
/// Registration only ever sees the host as written, and most webhook hosts
/// are domain names, not literals -- `RecipientAddress::validate` lets any
/// domain but `localhost` through unchecked. A domain that resolves to a
/// public address today can resolve to `169.254.169.254` on the next
/// lookup with nothing about the stored URL changing, so the address a
/// request would actually reach has to be checked again right before it is
/// used, not just once at registration.
#[derive(Clone, Default)]
struct SafeResolver;

impl Resolve for SafeResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            // Port 0 here is what reqwest itself passes a default resolver:
            // the URL's own port (or the scheme's) replaces it afterwards.
            let resolved = tokio::net::lookup_host((name.as_str(), 0)).await?;
            let allowed: Vec<SocketAddr> =
                resolved.filter(|addr| !is_disallowed_webhook_ip(addr.ip())).collect();

            if allowed.is_empty() {
                return Err("webhook host resolved to no address allowed for delivery".into());
            }

            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

/// Delivers by POSTing a JSON payload describing the notification to the
/// recipient's webhook URL. Any non-2xx response is treated as a
/// rejection so the queue's retry/backoff can kick in.
pub struct WebhookChannel {
    client: reqwest::Client,
}

impl WebhookChannel {
    pub fn new(client: reqwest::Client) -> Self {
        Self { client }
    }
}

impl Default for WebhookChannel {
    fn default() -> Self {
        let client = reqwest::Client::builder()
            .timeout(DEFAULT_TIMEOUT)
            .dns_resolver(SafeResolver)
            .build()
            .expect("the default client configuration is always valid");
        Self::new(client)
    }
}

#[derive(Serialize)]
struct WebhookPayload<'a> {
    notification_id: Uuid,
    tenant_id: Uuid,
    subject: Option<&'a str>,
    body: &'a str,
}

#[async_trait]
impl NotificationChannel for WebhookChannel {
    async fn send(&self, notification: &Notification, address: &RecipientAddress) -> ChannelResult<()> {
        let RecipientAddress::WebhookUrl(url) = address else {
            return Err(ChannelError::AddressMismatch);
        };

        let payload = WebhookPayload {
            notification_id: notification.id,
            tenant_id: notification.tenant_id,
            subject: notification.subject.as_deref(),
            body: &notification.body,
        };

        let response = self
            .client
            .post(url)
            .json(&payload)
            .send()
            .await
            .map_err(|e| ChannelError::Transport(e.to_string()))?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(ChannelError::Rejected(format!("webhook responded with status {}", response.status())))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ns_core::ChannelKind;
    use std::str::FromStr;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn sample_notification() -> Notification {
        Notification::builder(Uuid::new_v4(), Uuid::new_v4(), ChannelKind::Webhook)
            .subject("Alert")
            .body("Something happened")
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn posts_payload_and_succeeds_on_2xx() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let channel = WebhookChannel::default();
        let address = RecipientAddress::WebhookUrl(format!("{}/hook", server.uri()));

        channel.send(&sample_notification(), &address).await.unwrap();
    }

    #[tokio::test]
    async fn returns_rejected_on_non_2xx() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let channel = WebhookChannel::default();
        let address = RecipientAddress::WebhookUrl(format!("{}/hook", server.uri()));

        let err = channel.send(&sample_notification(), &address).await.unwrap_err();
        assert!(matches!(err, ChannelError::Rejected(_)));
    }

    #[tokio::test]
    async fn a_hung_endpoint_times_out_instead_of_blocking_forever() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
            .mount(&server)
            .await;

        let client = reqwest::Client::builder().timeout(Duration::from_millis(50)).build().unwrap();
        let channel = WebhookChannel::new(client);
        let address = RecipientAddress::WebhookUrl(format!("{}/hook", server.uri()));

        let err =
            tokio::time::timeout(Duration::from_secs(5), channel.send(&sample_notification(), &address))
                .await
                .expect("the client's own timeout should fire well before this outer guard")
                .unwrap_err();
        assert!(matches!(err, ChannelError::Transport(_)));
    }

    #[tokio::test]
    async fn rejects_mismatched_address() {
        let channel = WebhookChannel::default();
        let address = RecipientAddress::Email("a@example.com".into());

        let err = channel.send(&sample_notification(), &address).await.unwrap_err();
        assert!(matches!(err, ChannelError::AddressMismatch));
    }

    /// `name.as_str()` being a numeric address, rather than one that needs an
    /// actual lookup, is what keeps this test hermetic -- `getaddrinfo`
    /// resolves a dotted-decimal string without touching the network, so
    /// this exercises the same filtering a real domain's resolved addresses
    /// would go through without depending on DNS being reachable in CI.
    #[tokio::test]
    async fn safe_resolver_rejects_a_host_that_resolves_only_to_disallowed_addresses() {
        let name = Name::from_str("169.254.169.254").unwrap();

        let result = SafeResolver.resolve(name).await;
        let Err(err) = result else { panic!("expected a disallowed address to be refused") };
        assert!(err.to_string().contains("no address allowed"));
    }

    #[tokio::test]
    async fn safe_resolver_allows_a_host_that_resolves_to_a_public_address() {
        let name = Name::from_str("8.8.8.8").unwrap();

        let addrs: Vec<SocketAddr> = SafeResolver.resolve(name).await.unwrap().collect();
        assert_eq!(addrs, vec![SocketAddr::from(([8, 8, 8, 8], 0))]);
    }
}
