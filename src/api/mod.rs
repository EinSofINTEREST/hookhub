//! Loopback HTTP API (`/v1`): bearer auth, subscriptions, events and long-poll (design §5, §7).

mod dead_letters;
mod events;
mod openapi;
mod status;
mod subscriptions;
mod token;

use std::sync::{Arc, Mutex, MutexGuard};

use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::http::header::AUTHORIZATION;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::sync::{Notify, watch};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::config::{Github, Secret};
use crate::delivery::webhook::Webhooks;
use crate::store::Store;

pub use token::load_or_create_api_token;

/// `meta` key holding the token owner's GitHub login; the daemon fills it at startup.
pub const GITHUB_LOGIN_META: &str = "github_login";

/// Events one long-poll scan reads before it releases the subscription lock.
pub const SCAN_LIMIT: usize = 5000;

/// Shared handler state. Cheap to clone.
#[derive(Clone)]
pub struct ApiState {
    inner: Arc<Inner>,
    scan_limit: usize,
    /// Turns `true` when the daemon stops; waiting long-polls then return at once.
    shutdown: Option<watch::Receiver<bool>>,
    /// Told about subscription changes and asked for dead letter retries; `None` without delivery.
    webhooks: Option<Webhooks>,
}

struct Inner {
    store: Arc<Store>,
    notify: Arc<Notify>,
    token: Secret,
    repos: Vec<String>,
    allowed_bots: Vec<String>,
    max_repos: u32,
    version: String,
    /// Serializes subscription changes, acks and scans: the store locks per call only, so a
    /// filter decision and the cursor move it causes would otherwise see different definitions.
    subscriptions: Arc<Mutex<()>>,
}

impl Inner {
    fn lock(&self) -> Result<MutexGuard<'_, ()>, ApiError> {
        self.subscriptions.lock().map_err(|_| {
            ApiError::Internal(anyhow::anyhow!(
                "subscription lock poisoned by an earlier panic"
            ))
        })
    }
}

impl ApiState {
    /// `notify` must be woken with `notify_waiters()` after every commit that stores events.
    pub fn new(
        store: Arc<Store>,
        notify: Arc<Notify>,
        token: Secret,
        github: &Github,
        version: impl Into<String>,
    ) -> Self {
        ApiState {
            inner: Arc::new(Inner {
                store,
                notify,
                token,
                repos: github.repos.clone(),
                allowed_bots: github.allowed_bots.clone(),
                max_repos: github.max_repos,
                version: version.into(),
                subscriptions: Arc::default(),
            }),
            scan_limit: SCAN_LIMIT,
            shutdown: None,
            webhooks: None,
        }
    }

    /// The lock serializing subscription changes, acks and scans; webhook workers share it.
    pub fn subscription_lock(&self) -> Arc<Mutex<()>> {
        self.inner.subscriptions.clone()
    }

    /// Lets subscription changes reach the webhook workers and enables dead letter retries.
    pub fn with_webhooks(mut self, webhooks: Webhooks) -> Self {
        self.webhooks = Some(webhooks);
        self
    }

    fn subscriptions_changed(&self) {
        if let Some(w) = &self.webhooks {
            w.subscriptions_changed();
        }
    }

    /// Long-polls stop waiting and answer with no events once `shutdown` is `true`.
    pub fn with_shutdown(mut self, shutdown: watch::Receiver<bool>) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    fn shutting_down(&self) -> bool {
        // A closed channel can never say `true` any more: treat it as shutdown too.
        self.shutdown
            .as_ref()
            .is_some_and(|s| s.has_changed().is_err() || *s.borrow())
    }

    /// Overrides [`SCAN_LIMIT`]; tests use a small value instead of storing thousands of events.
    pub fn with_scan_limit(mut self, limit: usize) -> Self {
        self.scan_limit = limit.max(1);
        self
    }
}

pub fn router(state: ApiState) -> Router {
    let not_found = || async { ApiError::NotFound("no such endpoint".into()) };
    Router::new()
        .route("/v1/status", get(status::get))
        .route("/v1/subscriptions", get(subscriptions::list))
        .route(
            "/v1/subscriptions/{name}",
            get(subscriptions::get)
                .put(subscriptions::put)
                .delete(subscriptions::delete),
        )
        .route("/v1/subscriptions/{name}/events", get(events::poll))
        .route("/v1/events/{key}", get(events::get))
        .route("/v1/dead-letters", get(dead_letters::list))
        .route("/v1/dead-letters/retry", post(dead_letters::retry_all))
        .route("/v1/dead-letters/{id}/retry", post(dead_letters::retry))
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .layer(middleware::from_fn_with_state(state.clone(), auth))
        // Docs stay outside auth so Swagger UI can load before the token is entered in Authorize.
        .merge(SwaggerUi::new("/docs").url("/openapi.json", openapi::ApiDoc::openapi()))
        .with_state(state)
}

async fn auth(State(state): State<ApiState>, req: Request, next: Next) -> Response {
    let expected = state.inner.token.expose().as_bytes();
    let ok = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|given| constant_time_eq(given.as_bytes(), expected));
    if !ok {
        return ApiError::Unauthorized.into_response();
    }
    next.run(req).await
}

/// Time depends only on the length, which is fixed for generated tokens.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Every 4xx/5xx body is `{"error":{"code","message"}}`.
#[derive(Debug)]
pub enum ApiError {
    Unauthorized,
    NotFound(String),
    Conflict(String),
    RepoLimit(String),
    Invalid(String),
    Unavailable(String),
    /// Details stay out of the body; they ride in the response extensions as [`InternalError`].
    Internal(anyhow::Error),
}

/// Attached to 500 responses so a logging layer can report what went wrong.
#[derive(Debug, Clone)]
pub struct InternalError(pub Arc<anyhow::Error>);

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::Internal(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut internal = None;
        let (status, code, message) = match self {
            ApiError::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing or invalid bearer token".to_string(),
            ),
            ApiError::NotFound(m) => (StatusCode::NOT_FOUND, "not_found", m),
            ApiError::Conflict(m) => (StatusCode::CONFLICT, "conflict", m),
            ApiError::RepoLimit(m) => (StatusCode::CONFLICT, "repo_limit", m),
            ApiError::Invalid(m) => (StatusCode::BAD_REQUEST, "invalid_request", m),
            ApiError::Unavailable(m) => (StatusCode::SERVICE_UNAVAILABLE, "unavailable", m),
            ApiError::Internal(e) => {
                internal = Some(InternalError(Arc::new(e)));
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "internal error".to_string(),
                )
            }
        };
        let body = json!({ "error": { "code": code, "message": message } });
        let mut resp = (status, Json(body)).into_response();
        if let Some(e) = internal {
            resp.extensions_mut().insert(e);
        }
        resp
    }
}

/// Runs store work off the async runtime; a panicked or cancelled task is a 500, never a 200.
async fn blocking<T, F>(f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ApiError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::Internal(anyhow::Error::new(e).context("store task failed")))?
}

// Rejection messages are fixed: axum's own text may quote the URL query.
fn query<T>(q: Result<Query<T>, QueryRejection>) -> Result<T, ApiError> {
    q.map(|Query(v)| v)
        .map_err(|_| ApiError::Invalid("invalid query string".into()))
}

fn path<T>(p: Result<Path<T>, PathRejection>) -> Result<T, ApiError> {
    p.map(|Path(v)| v)
        .map_err(|_| ApiError::Invalid("invalid path".into()))
}

fn json_body<T: DeserializeOwned>(body: Result<Bytes, BytesRejection>) -> Result<T, ApiError> {
    let body = body.map_err(|_| ApiError::Invalid("cannot read request body".into()))?;
    serde_json::from_slice(&body).map_err(|e| ApiError::Invalid(format!("invalid JSON body: {e}")))
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn subscription_changes_acks_and_scans_wait_for_the_lock() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let state = ApiState::new(
            store.clone(),
            Arc::new(Notify::new()),
            Secret::new("t"),
            &Github::default(),
            "v",
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1/subscriptions", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, router(state.clone())).into_future());

        store
            .create_subscription(&crate::store::NewSubscription {
                name: "c".into(),
                filter: crate::event::Filter::default(),
                sink: serde_json::json!({ "type": "stream" }),
                ttl_secs: None,
            })
            .unwrap();
        // A plain thread holds the lock so no guard lives across an await here.
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let inner = state.inner.clone();
        let holder = std::thread::spawn(move || {
            let _guard = inner.lock().unwrap();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.recv().unwrap();

        let http = reqwest::Client::new();
        let requests = [
            http.put(format!("{base}/a"))
                .body(r#"{"sink":{"type":"stream"}}"#),
            http.delete(format!("{base}/b")),
            http.get(format!("{base}/c/events?after=0&limit=1")),
        ]
        .map(|r| tokio::spawn(r.bearer_auth("t").send()));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(requests.iter().all(|r| !r.is_finished()));
        assert!(store.subscription("a").unwrap().is_none());

        release_tx.send(()).unwrap();
        holder.join().unwrap();
        let mut statuses = Vec::new();
        for r in requests {
            statuses.push(r.await.unwrap().unwrap().status().as_u16());
        }
        assert_eq!(statuses, [201, 404, 200]);
    }
}
