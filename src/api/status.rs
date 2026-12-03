use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

use super::openapi::{ErrorBody, StatusBody};
use super::{ApiError, ApiState, GITHUB_LOGIN_META, blocking};

#[utoipa::path(get, path = "/v1/status", responses(
    (status = 200, description = "Daemon status", body = StatusBody),
    (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
))]
pub(super) async fn get(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    let s = state.inner.clone();
    blocking(move || {
        let store = &s.store;
        Ok(Json(json!({
            "version": s.version,
            "github_login": store.meta(GITHUB_LOGIN_META)?,
            "subscriptions": store.subscriptions()?.len(),
            "watched_repos": store.watched_repos(&s.repos)?,
            "max_seq": store.max_seq()?,
        })))
    })
    .await
}
