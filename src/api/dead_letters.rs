//! `/v1/dead-letters`: list and retry webhook events that ran out of attempts (design §5, §6).

use axum::Json;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use utoipa::IntoParams;

use super::openapi::{DeadLetterList, ErrorBody, Queued};
use super::subscriptions::missing;
use super::{ApiError, ApiState, blocking, path, query};
use crate::store::{DeadLetter, Store};

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(super) struct SubQuery {
    /// Only the dead letters of this subscription.
    subscription: Option<String>,
}

#[utoipa::path(get, path = "/v1/dead-letters", params(SubQuery), responses(
    (status = 200, description = "Dead letters, optionally of one subscription", body = DeadLetterList),
    (status = 400, description = "Invalid query", body = ErrorBody),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
    (status = 404, description = "No such subscription", body = ErrorBody),
))]
pub(super) async fn list(
    State(state): State<ApiState>,
    q: Result<Query<SubQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let sub = query(q)?.subscription;
    let s = state.inner.clone();
    blocking(move || {
        if let Some(name) = &sub
            && s.store.subscription(name)?.is_none()
        {
            return Err(missing(name));
        }
        let rows = s
            .store
            .dead_letters(sub.as_deref())?
            .iter()
            .map(|d| view(&s.store, d))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Json(json!({ "dead_letters": rows })))
    })
    .await
}

/// `202`: the attempt runs in the background; the row is replaced only after it.
#[utoipa::path(
    post,
    path = "/v1/dead-letters/{id}/retry",
    params(("id" = i64, Path, description = "Dead letter id")),
    responses(
        (status = 202, description = "Retry queued", body = Queued),
        (status = 400, description = "Invalid path", body = ErrorBody),
        (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
        (status = 404, description = "No such dead letter or subscription", body = ErrorBody),
        (status = 409, description = "Not a webhook subscription, or the event is no longer stored", body = ErrorBody),
        (status = 503, description = "Webhook delivery is not running", body = ErrorBody),
    ),
)]
pub(super) async fn retry(
    State(state): State<ApiState>,
    id: Result<Path<i64>, PathRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let id = path(id)?;
    let s = state.inner.clone();
    blocking(move || {
        let dl = s
            .store
            .dead_letter(id)?
            .ok_or_else(|| ApiError::NotFound(format!("dead letter {id} does not exist")))?;
        webhook_subscription(&s.store, &dl.subscription)?;
        if s.store.event_by_seq(dl.event_seq)?.is_none() {
            return Err(ApiError::Conflict(format!(
                "event {} of dead letter {id} is no longer stored",
                dl.event_seq
            )));
        }
        Ok(())
    })
    .await?;
    queue(&state, vec![id])
}

#[utoipa::path(post, path = "/v1/dead-letters/retry", params(
    ("subscription" = String, Query, description = "Subscription whose dead letters to retry"),
), responses(
    (status = 202, description = "Retries queued for every dead letter of the subscription", body = Queued),
    (status = 400, description = "Invalid query or missing subscription", body = ErrorBody),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
    (status = 404, description = "No such subscription", body = ErrorBody),
    (status = 409, description = "Not a webhook subscription", body = ErrorBody),
    (status = 503, description = "Webhook delivery is not running", body = ErrorBody),
))]
pub(super) async fn retry_all(
    State(state): State<ApiState>,
    q: Result<Query<SubQuery>, QueryRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = query(q)?
        .subscription
        .ok_or_else(|| ApiError::Invalid("subscription is required".into()))?;
    let s = state.inner.clone();
    let ids = blocking(move || {
        webhook_subscription(&s.store, &name)?;
        Ok(s.store
            .dead_letters(Some(&name))?
            .iter()
            .map(|d| d.id)
            .collect())
    })
    .await?;
    queue(&state, ids)
}

fn queue(state: &ApiState, ids: Vec<i64>) -> Result<(StatusCode, Json<Value>), ApiError> {
    let webhooks = state
        .webhooks
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("webhook delivery is not running".into()))?;
    let queued = ids.len();
    webhooks
        .retry(ids)
        .map_err(|e| ApiError::Unavailable(e.to_string()))?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "queued": queued }))))
}

fn webhook_subscription(store: &Store, name: &str) -> Result<(), ApiError> {
    let sub = store.subscription(name)?.ok_or_else(|| missing(name))?;
    if sub.sink.get("type").and_then(Value::as_str) != Some("webhook") {
        return Err(ApiError::Conflict(format!(
            "subscription '{name}' is not a webhook subscription"
        )));
    }
    Ok(())
}

fn view(store: &Store, d: &DeadLetter) -> Result<Value, ApiError> {
    let event_id = store.event_by_seq(d.event_seq)?.map(|e| e.id);
    Ok(json!({
        "id": d.id,
        "subscription": d.subscription,
        "event_seq": d.event_seq,
        "event_id": event_id,
        "attempts": d.attempts,
        "last_error": d.last_error,
        "failed_at": d.failed_at,
    }))
}
