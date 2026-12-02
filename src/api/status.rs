use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

use super::{ApiError, ApiState, GITHUB_LOGIN_META, blocking};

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
