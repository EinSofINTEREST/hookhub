use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::Path as FsPath;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::{IntoParams, ToSchema};

use super::openapi::{ErrorBody, FilterSchema, SubscriptionList, SubscriptionView};
use super::{ApiError, ApiState, blocking, json_body, path, query};
use crate::event::{Filter, watch_target};
use crate::store::{NewSubscription, Store, Subscription};

const NAME_MAX_LEN: usize = 100;

/// Enough to see the `whsec_` prefix without reading an arbitrarily large file.
const SECRET_HEAD_BYTES: u64 = 256;

const UNWATCHED_WARNING: &str =
    "resource does not name a single repository; only already-watched repositories match";

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct PutBody {
    #[serde(default)]
    #[schema(value_type = FilterSchema)]
    filter: Filter,
    sink: Sink,
    /// Seconds without a poll before the subscription is removed; `null` = never.
    ttl_secs: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub(super) enum Sink {
    // A struct variant: serde ignores unknown fields next to the tag of a unit variant.
    Stream {},
    /// `secret_file`: absolute path of a mode-600 file starting with `whsec_`.
    Webhook {
        url: String,
        secret_file: String,
    },
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(super) struct PutQuery {
    /// Replace an existing subscription with a different definition.
    #[serde(default)]
    replace: bool,
}

#[utoipa::path(get, path = "/v1/subscriptions", responses(
    (status = 200, description = "All subscriptions", body = SubscriptionList),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
))]
pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    let s = state.inner.clone();
    blocking(move || {
        let subs: Vec<Value> = s.store.subscriptions()?.iter().map(view).collect();
        Ok(Json(json!({ "subscriptions": subs })))
    })
    .await
}

#[utoipa::path(get, path = "/v1/subscriptions/{name}", params(("name" = String, Path, description = "Subscription name")), responses(
    (status = 200, description = "The subscription", body = SubscriptionView),
    (status = 400, description = "Invalid path", body = ErrorBody),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
    (status = 404, description = "No such subscription", body = ErrorBody),
))]
pub(super) async fn get(
    State(state): State<ApiState>,
    name: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, ApiError> {
    let name = path(name)?;
    let s = state.inner.clone();
    blocking(move || Ok(Json(view(&existing(&s.store, &name)?)))).await
}

#[utoipa::path(delete, path = "/v1/subscriptions/{name}", params(("name" = String, Path, description = "Subscription name")), responses(
    (status = 204, description = "Deleted"),
    (status = 400, description = "Invalid path", body = ErrorBody),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
    (status = 404, description = "No such subscription", body = ErrorBody),
))]
pub(super) async fn delete(
    State(state): State<ApiState>,
    name: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let name = path(name)?;
    // Notified inside the blocking task: it finishes even when the client goes away.
    blocking(move || {
        let _guard = state.inner.lock()?;
        if state.inner.store.delete_subscription(&name)? {
            state.subscriptions_changed();
            Ok(StatusCode::NO_CONTENT)
        } else {
            Err(missing(&name))
        }
    })
    .await
}

#[utoipa::path(
    put,
    path = "/v1/subscriptions/{name}",
    params(("name" = String, Path, description = "Subscription name"), PutQuery),
    request_body = PutBody,
    responses(
        (status = 200, description = "Already existed with this definition, or replaced", body = SubscriptionView),
        (status = 201, description = "Created", body = SubscriptionView),
        (status = 400, description = "Invalid name, query, body, filter, sink or secret file", body = ErrorBody),
        (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
        (status = 409, description = "Exists with a different definition (`conflict`) or would exceed github.max_repos (`repo_limit`)", body = ErrorBody),
    ),
)]
pub(super) async fn put(
    State(state): State<ApiState>,
    name: Result<Path<String>, PathRejection>,
    q: Result<Query<PutQuery>, QueryRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = path(name)?;
    let replace = query(q)?.replace;
    let body: PutBody = json_body(body)?;
    validate_name(&name)?;
    let mut filter = body.filter;
    filter
        .validate()
        .map_err(|e| ApiError::Invalid(format!("invalid filter: {e}")))?;
    if filter.allowed_bots.is_none() {
        filter.allowed_bots = Some(state.inner.allowed_bots.clone());
    }
    validate_sink_format(&body.sink)?;
    if body.ttl_secs.is_some_and(|t| t <= 0) {
        return Err(ApiError::Invalid(
            "ttl_secs must be positive or null".into(),
        ));
    }
    let new = NewSubscription {
        name,
        filter,
        // Serializing a plain enum into a Value cannot fail.
        sink: serde_json::to_value(&body.sink).expect("sink serializes"),
        ttl_secs: body.ttl_secs,
    };

    let secret_file = match &body.sink {
        Sink::Webhook { secret_file, .. } => Some(secret_file.clone()),
        Sink::Stream {} => None,
    };
    // Notified inside the blocking task: it finishes even when the client goes away.
    blocking(move || {
        let s = &state.inner;
        if let Some(f) = &secret_file {
            check_secret_file(FsPath::new(f))?;
        }
        // The check, the repo limit and the write run under the lock, so no other change of a
        // subscription in this process interleaves; another process's create still surfaces as the
        // UNIQUE violation handled below.
        let _guard = s.lock()?;
        let store = &s.store;
        let current = store.subscription(&new.name)?;
        if let Some(cur) = &current {
            if cur.filter == new.filter && cur.sink == new.sink && cur.ttl_secs == new.ttl_secs {
                return Ok((StatusCode::OK, Json(view(cur))));
            }
            if !replace {
                return Err(ApiError::Conflict(format!(
                    "subscription '{}' exists with a different definition; use replace",
                    new.name
                )));
            }
        }
        check_repo_limit(store, &s.repos, s.max_repos, &new)?;
        if current.is_some() {
            let sub = store
                .replace_subscription(&new)?
                .ok_or_else(|| missing(&new.name))?;
            state.subscriptions_changed();
            return Ok((StatusCode::OK, Json(view(&sub))));
        }
        match store.create_subscription(&new) {
            Ok(sub) => {
                state.subscriptions_changed();
                Ok((StatusCode::CREATED, Json(view(&sub))))
            }
            Err(e) if is_unique_violation(&e) => Err(ApiError::Conflict(format!(
                "subscription '{}' was created concurrently",
                new.name
            ))),
            Err(e) => Err(e.into()),
        }
    })
    .await
}

fn existing(store: &Store, name: &str) -> Result<Subscription, ApiError> {
    store.subscription(name)?.ok_or_else(|| missing(name))
}

pub(super) fn missing(name: &str) -> ApiError {
    ApiError::NotFound(format!("subscription '{name}' does not exist"))
}

fn view(s: &Subscription) -> Value {
    let warnings: Vec<&str> = if watch_target(s.filter.resource.as_deref()).is_none() {
        vec![UNWATCHED_WARNING]
    } else {
        vec![]
    };
    json!({
        "name": s.name,
        "filter": s.filter,
        "sink": s.sink,
        "ttl_secs": s.ttl_secs,
        "cursor_seq": s.cursor_seq,
        "watches": s.watches.iter().collect::<Vec<_>>(),
        "warnings": warnings,
        "created_at": s.created_at,
        "last_used_at": s.last_used_at,
        "last_error": s.last_error,
    })
}

fn validate_name(name: &str) -> Result<(), ApiError> {
    let ok = (1..=NAME_MAX_LEN).contains(&name.len())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if ok {
        Ok(())
    } else {
        Err(ApiError::Invalid(format!(
            "subscription name must be 1..={NAME_MAX_LEN} characters of [A-Za-z0-9._-]"
        )))
    }
}

/// Shape checks only; the secret file is read by [`check_secret_file`] off the async runtime.
fn validate_sink_format(sink: &Sink) -> Result<(), ApiError> {
    let Sink::Webhook { url, secret_file } = sink else {
        return Ok(());
    };
    // The URL is never echoed: its query may carry a token.
    let url_ok = reqwest::Url::parse(url).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.host_str().is_some_and(|h| !h.is_empty())
            && u.username().is_empty()
            && u.password().is_none()
    });
    if !url_ok {
        return Err(ApiError::Invalid(
            "webhook url must be an http or https URL with a host and without credentials".into(),
        ));
    }
    if !FsPath::new(secret_file).is_absolute() {
        return Err(ApiError::Invalid(format!(
            "secret_file {secret_file} must be an absolute path"
        )));
    }
    Ok(())
}

/// Checks only type, mode and the `whsec_` prefix; the secret itself never reaches a message.
fn check_secret_file(p: &FsPath) -> Result<(), ApiError> {
    let shown = p.display();
    let invalid = |m: String| Err(ApiError::Invalid(m));
    let meta = match std::fs::metadata(p) {
        Ok(m) if m.is_file() => m,
        Ok(_) => return invalid(format!("secret_file {shown} is not a regular file")),
        Err(e) => return invalid(format!("cannot read secret_file {shown}: {e}")),
    };
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return invalid(format!(
            "secret_file {shown} has mode {mode:04o}; it must not be accessible by group or others (chmod 600)"
        ));
    }
    let mut head = Vec::new();
    if let Err(e) = File::open(p).and_then(|f| f.take(SECRET_HEAD_BYTES).read_to_end(&mut head)) {
        return invalid(format!("cannot read secret_file {shown}: {e}"));
    }
    if !head.starts_with(b"whsec_") {
        return invalid(format!(
            "secret_file {shown} must start with 'whsec_' (see 'hookhub secret new')"
        ));
    }
    Ok(())
}

/// Rejects a definition that would add a new repository beyond `max_repos`. The subscription's own
/// current repository is left out so replacing it with another one is judged correctly.
fn check_repo_limit(
    store: &Store,
    config_repos: &[String],
    max_repos: u32,
    new: &NewSubscription,
) -> Result<(), ApiError> {
    let Some(target) = watch_target(new.filter.resource.as_deref()) else {
        return Ok(());
    };
    let mut watched: BTreeSet<String> = config_repos.iter().cloned().collect();
    watched.extend(
        store
            .subscriptions()?
            .into_iter()
            .filter(|s| s.name != new.name)
            .filter_map(|s| s.watches),
    );
    if watched.contains(&target) || watched.len() < max_repos as usize {
        return Ok(());
    }
    Err(ApiError::RepoLimit(format!(
        "watching {target} would exceed github.max_repos ({max_repos})"
    )))
}

fn is_unique_violation(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(f, _))
            if f.code == rusqlite::ErrorCode::ConstraintViolation
    )
}
