use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::header::{HeaderMap, HeaderName, HeaderValue};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use ns_auth::Scope;
use ns_core::{
    AttemptResult, ChannelKind, DeliveryAttempt, DeliveryStatus, IdempotencyKey, Notification, Priority,
    Topic,
};
use ns_metrics::ServiceMetrics;
use ns_queue::Submission;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::Caller;
use crate::error::{ApiError, ApiJson, ApiResult};
use crate::state::{AppState, Repositories};

/// Turns "this belongs to another tenant" into "this doesn't exist" for
/// lookups by id.
///
/// A 403 here would confirm that the id names a real notification, which
/// is exactly the thing another tenant shouldn't be able to learn -- and
/// unlike a `tenant_id` the caller supplied explicitly (where a 403 tells
/// a misconfigured client something useful about its own request), an id
/// that resolves to someone else's row is indistinguishable, from the
/// caller's side, from an id that resolves to nothing.
fn hide_other_tenants<T>(result: ApiResult<T>, missing: impl FnOnce() -> String) -> ApiResult<T> {
    match result {
        Err(ApiError::Auth(ns_auth::AuthError::WrongTenant { .. })) => Err(ApiError::NotFound(missing())),
        other => other,
    }
}

/// Applied when a `GET /notifications` request omits `limit`, so an
/// unbounded query can't be used to pull an entire tenant's history in one
/// request.
const DEFAULT_LIST_LIMIT: u32 = 50;

/// Ceiling on an explicitly requested `limit`. Without one, the default
/// above only protects callers who forget the parameter -- `?limit=1000000`
/// still asks the service to deserialize a tenant's entire history into
/// memory and serialize it into one response. Clamping rather than
/// rejecting keeps a caller paging with an over-large limit working, just
/// bounded.
const MAX_LIST_LIMIT: u32 = 500;

/// Attempts are per-notification and far more numerous than
/// notifications, so they get their own, larger, default: a caller asking
/// for one notification's history almost always wants all of it, and
/// `max_attempts` is single digits even before rate-limit skips are
/// counted.
const DEFAULT_ATTEMPT_LIMIT: u32 = 100;
const MAX_ATTEMPT_LIMIT: u32 = 1000;

/// Where a caller names its submission. A header rather than a body
/// field, matching the convention every client library already
/// implements: it belongs to the request rather than to the notification,
/// and a client that retries by replaying a buffered request keeps it for
/// free.
const IDEMPOTENCY_KEY_HEADER: HeaderName = HeaderName::from_static("idempotency-key");

/// Set on a response the service answered from an existing notification
/// rather than by queueing a new one.
///
/// The status code already says it -- 200 where a fresh submission
/// answers 201 -- but a client that treats every 2xx alike would miss
/// that, and "did my retry actually send a second message?" is a question
/// worth being able to answer from a log of response headers alone.
const IDEMPOTENT_REPLAY_HEADER: HeaderName = HeaderName::from_static("idempotent-replay");

#[derive(Debug, Deserialize)]
pub struct ListAttemptsQuery {
    pub limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct ListTenantAttemptsQuery {
    pub tenant_id: Option<Uuid>,
    /// Only attempts with this outcome: `delivered`, `failed` or `skipped`.
    pub result: Option<AttemptResult>,
    pub limit: Option<u32>,
}

/// One line of delivery history as the API reports it.
///
/// `tenant_id` is deliberately absent even though the stored record
/// carries one: every route reaching this is already scoped to a single
/// tenant, so echoing it back adds a field to every element of a
/// hundred-item list and tells the caller only what it already said.
#[derive(Debug, Serialize)]
pub struct DeliveryAttemptResponse {
    pub id: Uuid,
    pub notification_id: Uuid,
    pub channel: ChannelKind,
    pub attempt_number: u32,
    pub result: AttemptResult,
    /// True when this attempt actually reached a provider, and so says
    /// something about that provider rather than about this service.
    /// Derived rather than stored, so a client doesn't have to know which
    /// results imply it.
    pub reached_provider: bool,
    pub error: Option<String>,
    pub duration_ms: Option<u64>,
    pub occurred_at: DateTime<Utc>,
}

impl From<DeliveryAttempt> for DeliveryAttemptResponse {
    fn from(attempt: DeliveryAttempt) -> Self {
        Self {
            reached_provider: attempt.reached_provider(),
            id: attempt.id,
            notification_id: attempt.notification_id,
            channel: attempt.channel,
            attempt_number: attempt.attempt_number,
            result: attempt.result,
            error: attempt.error,
            duration_ms: attempt.duration_ms,
            occurred_at: attempt.occurred_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct SubmitNotificationRequest {
    /// Optional when authenticated: the key already names the tenant, and
    /// supplying one that disagrees is refused rather than overridden.
    pub tenant_id: Option<Uuid>,
    pub recipient_id: Uuid,
    pub channel: ChannelKind,
    #[serde(default)]
    pub priority: Priority,
    pub subject: Option<String>,
    pub body: Option<String>,
    pub template_id: Option<String>,
    #[serde(default)]
    pub template_vars: HashMap<String, String>,
    /// What this message is about, so the recipient's preferences for
    /// that topic apply to it. Omitting it means nobody has been given
    /// the chance to opt out, and the message is delivered whatever they
    /// have said about anything else.
    pub topic: Option<Topic>,
    pub max_attempts: Option<u32>,
    pub scheduled_for: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct NotificationResponse {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub recipient_id: Uuid,
    pub channel: ChannelKind,
    pub priority: Priority,
    pub status: DeliveryStatus,
    pub subject: Option<String>,
    /// Echoed back so a caller can see which preferences this message is
    /// subject to. Absent rather than null when the caller sent none, so
    /// "no topic" and "a topic named null" can't be confused.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<Topic>,
    /// Echoed back so a caller can confirm the key it sent is the key the
    /// service stored, and so the notification a later lookup returns
    /// carries the name the caller knows it by.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<IdempotencyKey>,
    pub attempt_count: u32,
    pub max_attempts: u32,
    pub created_at: DateTime<Utc>,
    pub scheduled_for: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

impl From<Notification> for NotificationResponse {
    fn from(n: Notification) -> Self {
        Self {
            id: n.id,
            tenant_id: n.tenant_id,
            recipient_id: n.recipient_id,
            channel: n.channel,
            priority: n.priority,
            status: n.status,
            subject: n.subject,
            topic: n.topic,
            idempotency_key: n.idempotency_key,
            attempt_count: n.attempt_count,
            max_attempts: n.max_attempts,
            created_at: n.created_at,
            scheduled_for: n.scheduled_for,
            updated_at: n.updated_at,
        }
    }
}

/// Reads the `Idempotency-Key` header, if the caller sent one.
///
/// A malformed key is refused rather than ignored. Ignoring it would send
/// the message and answer 201, and the caller -- believing it had asked
/// for deduplication -- would send it again on its next retry.
fn idempotency_key(headers: &HeaderMap) -> ApiResult<Option<IdempotencyKey>> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY_HEADER) else {
        return Ok(None);
    };
    let value =
        value.to_str().map_err(|_| ApiError::BadRequest("Idempotency-Key must be printable ASCII".into()))?;
    Ok(Some(IdempotencyKey::new(value)?))
}

/// Builds the notification a request is asking for.
///
/// Pure: it touches no storage, so the caller can build the notification a
/// request describes before deciding whether anything needs to be
/// submitted at all. That ordering is what lets a repeated submission be
/// answered without re-running the checks the first one passed.
fn build_notification(
    request: &SubmitNotificationRequest,
    tenant_id: Uuid,
    key: Option<IdempotencyKey>,
) -> ApiResult<Notification> {
    let mut builder =
        Notification::builder(tenant_id, request.recipient_id, request.channel).priority(request.priority);
    if let Some(subject) = &request.subject {
        builder = builder.subject(subject.clone());
    }
    if let Some(body) = &request.body {
        builder = builder.body(body.clone());
    }
    if let Some(template_id) = &request.template_id {
        builder = builder.template(template_id.clone());
    }
    for (name, value) in &request.template_vars {
        builder = builder.template_var(name.clone(), value.clone());
    }
    if let Some(topic) = &request.topic {
        builder = builder.topic(topic.clone());
    }
    if let Some(key) = key {
        builder = builder.idempotency_key(key);
    }
    if let Some(max_attempts) = request.max_attempts {
        builder = builder.max_attempts(max_attempts);
    }
    if let Some(scheduled_for) = request.scheduled_for {
        builder = builder.scheduled_for(scheduled_for);
    }
    Ok(builder.build()?)
}

/// Answers a submission whose idempotency key has already been used.
///
/// The comparison is the reason this isn't just "return the existing
/// row". A caller retrying its own request presents the same content, and
/// gets the notification its first attempt created. A caller reusing a
/// key for a *different* message has made a mistake -- most often a key
/// derived from something less unique than it looked -- and gets a 409,
/// because answering with the first notification would silently drop the
/// second message with nothing anywhere reporting a failure.
fn idempotent_replay(
    metrics: &ServiceMetrics,
    existing: Notification,
    candidate: &Notification,
) -> ApiResult<Response> {
    if !existing.has_same_content_as(candidate) {
        return Err(ApiError::IdempotencyConflict {
            key: candidate.idempotency_key.as_ref().map(IdempotencyKey::to_string).unwrap_or_default(),
        });
    }

    metrics.record_deduplicated(existing.channel);
    let mut response = (StatusCode::OK, Json(NotificationResponse::from(existing))).into_response();
    response.headers_mut().insert(IDEMPOTENT_REPLAY_HEADER, HeaderValue::from_static("true"));
    Ok(response)
}

/// Submits a notification for delivery.
///
/// Answers 201 with the queued notification, or 200 with an existing one
/// when an `Idempotency-Key` names a submission this tenant has already
/// made.
///
/// The up-front checks exist for one reason: a notification that can
/// never be delivered should be rejected here, synchronously, rather than
/// being accepted, retried on backoff until its attempts run out and
/// dead-lettered minutes later where nobody is watching. So an unknown
/// recipient is a 404, a suppressed address is a 422, a topic the
/// recipient has opted out of is a 422, and a `template_id`
/// is resolved and test-rendered against the supplied `template_vars`
/// before the notification is queued.
///
/// The rendered text is deliberately thrown away rather than stored on
/// the notification: `ns-worker` renders again at send time, so an edit to
/// the template still reaches everything queued behind it. This is purely
/// a validity check.
///
/// A submission resolved by its idempotency key skips all of it. Those
/// checks describe the message that was already accepted, and re-running
/// them would let a retry fail over a recipient deleted, an address
/// suppressed or a topic opted out of since -- turning the one call that
/// exists to make retrying safe into the one call that punishes it.
pub async fn submit_notification<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    headers: HeaderMap,
    ApiJson(request): ApiJson<SubmitNotificationRequest>,
) -> ApiResult<Response>
where
    R: Repositories,
{
    caller.require(Scope::Write)?;
    let tenant_id = caller.tenant_for(request.tenant_id)?;
    let key = idempotency_key(&headers)?;

    // Built before anything is looked up, because the lookup below needs
    // something to compare against. A request that doesn't describe a
    // valid notification is still a 400 either way.
    let candidate = build_notification(&request, tenant_id, key.clone())?;

    if let Some(key) = &key {
        if let Some(existing) = state.repo.find_by_idempotency_key(tenant_id, key).await? {
            return idempotent_replay(&state.metrics, existing, &candidate);
        }
    }

    // Fail fast with a 404 rather than letting a bad recipient_id surface
    // only once the worker tries (and fails) to dispatch the notification.
    // The tenant check rides along here: sending to someone else's
    // recipient is the one way a caller could otherwise reach an address
    // it was never given, and it answers 404 so that guessing recipient
    // ids tells an attacker nothing about which ones exist.
    let recipient = state.repo.get_recipient(request.recipient_id).await?;
    if caller.tenant_id().is_some() && !recipient.belongs_to(tenant_id) {
        return Err(ApiError::NotFound(format!("recipient {} not found", request.recipient_id)));
    }

    // Checked here as well as in the worker, and for the reason every
    // other up-front check in this handler exists: a notification that can
    // never be delivered should be refused while the caller is still on
    // the line. The worker's check is still the authoritative one, since
    // an address can be suppressed after this point and before the send.
    //
    // Only when the recipient actually has an address for this channel --
    // if it doesn't, that is a separate problem the worker already
    // reports, and inventing an address to test would answer the wrong
    // question.
    if let Ok(address) = recipient.address_for(request.channel) {
        if let Some(suppression) = state.repo.find_suppression(tenant_id, address).await? {
            return Err(ApiError::Suppressed { reason: suppression.reason });
        }
    }

    // Same rationale as the suppression check above, and the same
    // division of labour: this is the courteous answer while the caller
    // is still on the line, and the worker's check is the authoritative
    // one, since a recipient can opt out between this moment and the
    // send.
    if let Some(topic) = &candidate.topic {
        let preferences = state.repo.preferences_for(tenant_id, request.recipient_id, topic).await?;
        if !preferences.allows(request.channel) {
            return Err(ApiError::OptedOut { topic: topic.clone(), channel: request.channel });
        }
    }

    if let Some(template_id) = &candidate.template_id {
        let template = state.repo.get_template(candidate.tenant_id, template_id).await?;
        template.render_for(&candidate)?;
    }

    // Cloned so the candidate survives to be compared against whatever
    // the queue reports back. Only a keyed submission can come back as a
    // duplicate, but the clone is a handful of strings next to the writes
    // on either side of it.
    match state.queue.submit_idempotent(candidate.clone(), Utc::now()).await? {
        Submission::Created(submitted) => {
            // Counted here rather than inside NotificationQueue::submit so
            // the number means "accepted from a caller", not "written to
            // storage" -- the queue's own submit is also what replay uses
            // to re-enqueue work that was already counted once.
            state.metrics.record_submitted(submitted.channel);
            Ok((StatusCode::CREATED, Json(NotificationResponse::from(submitted))).into_response())
        }
        // The lookup above missed and the insert still collided, so a
        // concurrent retry of this same request won the race. Answered
        // exactly as the sequential case is: two retries arriving at once
        // must not be distinguishable, from the client's side, from two
        // arriving in order.
        Submission::Duplicate(existing) => idempotent_replay(&state.metrics, existing, &candidate),
    }
}

/// The tenant a by-key lookup is for, when the API is running without
/// authentication. An authenticated caller's key already says.
#[derive(Debug, Deserialize)]
pub struct ByKeyQuery {
    pub tenant_id: Option<Uuid>,
}

/// Fetches the notification a tenant submitted under `key`.
///
/// This is what a client does when it never saw the response to a
/// submission and does not want to re-send it to find out -- during an
/// incident, say, where re-submitting a thousand buffered requests to
/// learn which ones landed is exactly the traffic nobody wants. The
/// submit endpoint would answer the same question, but only by being
/// willing to send the message if the answer turns out to be "it never
/// arrived"; this one is a plain read.
///
/// A key that names nothing answers 404, and so does a key belonging to
/// another tenant -- which is not a special case here, because the lookup
/// is tenant-scoped in storage and never sees the other tenant's row at
/// all.
pub async fn get_notification_by_key<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Path(key): Path<String>,
    Query(query): Query<ByKeyQuery>,
) -> ApiResult<Json<NotificationResponse>>
where
    R: Repositories,
{
    caller.require(Scope::Read)?;
    let tenant_id = caller.tenant_for(query.tenant_id)?;
    let key = IdempotencyKey::new(key)?;

    let notification = state
        .repo
        .find_by_idempotency_key(tenant_id, &key)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no notification was submitted under key `{key}`")))?;

    Ok(Json(notification.into()))
}

pub async fn get_notification<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<NotificationResponse>>
where
    R: Repositories,
{
    caller.require(Scope::Read)?;
    let notification = state.repo.get_notification(id).await?;
    hide_other_tenants(caller.require_tenant(notification.tenant_id), || {
        format!("notification {id} not found")
    })?;
    Ok(Json(notification.into()))
}

/// Cancels a notification that hasn't started sending yet. `Notification`'s
/// own state machine (`DeliveryStatus::can_transition_to`) is what actually
/// decides whether that's legal -- only `Pending` and `Queued` can move to
/// `Cancelled`, so a notification already `Sending` or terminal returns a
/// 409 via `CoreError::InvalidTransition` rather than silently no-opping.
pub async fn cancel_notification<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<NotificationResponse>>
where
    R: Repositories,
{
    caller.require(Scope::Write)?;
    let mut notification = state.repo.get_notification(id).await?;
    hide_other_tenants(caller.require_tenant(notification.tenant_id), || {
        format!("notification {id} not found")
    })?;
    notification.transition(DeliveryStatus::Cancelled, Utc::now())?;
    state.repo.update_notification(&notification).await?;
    Ok(Json(notification.into()))
}

#[derive(Debug, Deserialize)]
pub struct ListNotificationsQuery {
    pub tenant_id: Option<Uuid>,
    pub status: Option<DeliveryStatus>,
    pub limit: Option<u32>,
}

pub async fn list_notifications<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Query(query): Query<ListNotificationsQuery>,
) -> ApiResult<Json<Vec<NotificationResponse>>>
where
    R: Repositories,
{
    caller.require(Scope::Read)?;
    let tenant_id = caller.tenant_for(query.tenant_id)?;
    let limit = query.limit.unwrap_or(DEFAULT_LIST_LIMIT).min(MAX_LIST_LIMIT);
    let notifications = state.repo.list_by_tenant(tenant_id, query.status, limit).await?;
    Ok(Json(notifications.into_iter().map(NotificationResponse::from).collect()))
}

/// A notification's delivery history, oldest attempt first.
///
/// The listing this serves is the answer to "why is this notification
/// dead-lettered?", which the notification itself can't give: its row
/// holds a final status and an attempt count, and the interesting part --
/// which provider refused it, what it said, whether the attempts were
/// rejections or rate-limit skips -- only exists here.
///
/// It's a subresource of the notification rather than a filter on a
/// top-level collection because the tenant check is the notification's:
/// an attempt is only reachable through the thing it describes, so an id
/// belonging to someone else answers 404 in exactly the same way a
/// straight GET of that notification would.
pub async fn list_notification_attempts<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Path(id): Path<Uuid>,
    Query(query): Query<ListAttemptsQuery>,
) -> ApiResult<Json<Vec<DeliveryAttemptResponse>>>
where
    R: Repositories,
{
    caller.require(Scope::Read)?;
    let notification = state.repo.get_notification(id).await?;
    hide_other_tenants(caller.require_tenant(notification.tenant_id), || {
        format!("notification {id} not found")
    })?;

    let limit = query.limit.unwrap_or(DEFAULT_ATTEMPT_LIMIT).min(MAX_ATTEMPT_LIMIT);
    let attempts = state.repo.list_attempts(id, limit).await?;
    Ok(Json(attempts.into_iter().map(DeliveryAttemptResponse::from).collect()))
}

/// A tenant's most recent attempts across all its notifications,
/// newest-first.
///
/// A different question from the one above, and the reason it gets its own
/// route: "what is failing right now" is answered by scanning recent
/// attempts, not by knowing which notification to ask about. The tenant
/// comes from the key, so this cannot reach across the boundary even
/// though it isn't scoped to a particular id.
pub async fn list_attempts<R>(
    State(state): State<AppState<R>>,
    caller: Caller,
    Query(query): Query<ListTenantAttemptsQuery>,
) -> ApiResult<Json<Vec<DeliveryAttemptResponse>>>
where
    R: Repositories,
{
    caller.require(Scope::Read)?;
    let tenant_id = caller.tenant_for(query.tenant_id)?;
    let limit = query.limit.unwrap_or(DEFAULT_ATTEMPT_LIMIT).min(MAX_ATTEMPT_LIMIT);
    let attempts = state.repo.list_tenant_attempts(tenant_id, query.result, limit).await?;
    Ok(Json(attempts.into_iter().map(DeliveryAttemptResponse::from).collect()))
}
