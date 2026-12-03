//! OpenAPI document for `/v1`, served at `/openapi.json` with Swagger UI at `/docs`.
//!
//! Most handlers build their bodies with `json!`; the structs here only describe those bodies.

// Spec-only types: nothing reads their fields.
#![allow(dead_code)]

use utoipa::openapi::security::{Http, HttpAuthScheme, SecurityScheme};
use utoipa::{Modify, OpenApi, ToSchema};

use super::{dead_letters, events, status, subscriptions};
use crate::event::Filter;

#[derive(OpenApi)]
#[openapi(
    info(title = "hookhub", description = "Loopback API of the hookhub daemon."),
    paths(
        status::get,
        subscriptions::list,
        subscriptions::get,
        subscriptions::put,
        subscriptions::delete,
        events::poll,
        events::get,
        dead_letters::list,
        dead_letters::retry_all,
        dead_letters::retry,
    ),
    modifiers(&BearerAuth),
    security(("bearer" = []))
)]
pub(super) struct ApiDoc;

struct BearerAuth;

impl Modify for BearerAuth {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "bearer",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
    }
}

/// Body of every 4xx/5xx response.
///
/// In response bodies below, a nullable field is always present (as `null`) unless noted.
#[derive(ToSchema)]
pub(super) struct ErrorBody {
    error: ErrorDetail,
}

#[derive(ToSchema)]
pub(super) struct ErrorDetail {
    /// `unauthorized`, `not_found`, `conflict`, `repo_limit`, `invalid_request`, `unavailable` or `internal`.
    code: String,
    message: String,
}

#[derive(ToSchema)]
pub(super) struct StatusBody {
    version: String,
    #[schema(required = true)]
    github_login: Option<String>,
    subscriptions: usize,
    watched_repos: Vec<String>,
    max_seq: i64,
}

/// Every field may be omitted; the defaults are shown.
#[derive(ToSchema)]
#[serde(default, deny_unknown_fields)]
pub(super) struct FilterSchema {
    /// Globs, any may match. Empty = every kind.
    kinds: Vec<String>,
    /// Glob such as `github/owner/repo/pr/*`.
    resource: Option<String>,
    actors: Vec<String>,
    exclude_actors: Vec<String>,
    /// `NONE`, `FIRST_TIMER`, `FIRST_TIME_CONTRIBUTOR`, `CONTRIBUTOR`, `COLLABORATOR`, `MEMBER` or `OWNER`.
    min_association: String,
    /// Omitted = the daemon's `github.allowed_bots`.
    allowed_bots: Option<Vec<String>>,
}

// Defaults come from the real `Filter`; the full destructuring breaks the build when it gains a field.
impl Default for FilterSchema {
    fn default() -> Self {
        let Filter {
            kinds,
            resource,
            actors,
            exclude_actors,
            min_association,
            allowed_bots,
        } = Filter::default();
        let min_association = serde_json::to_value(min_association).expect("enum serializes");
        FilterSchema {
            kinds,
            resource,
            actors,
            exclude_actors,
            min_association: min_association.as_str().unwrap_or_default().to_owned(),
            allowed_bots,
        }
    }
}

#[derive(ToSchema)]
pub(super) struct SubscriptionView {
    name: String,
    /// Every field is present in responses.
    filter: FilterSchema,
    sink: subscriptions::Sink,
    #[schema(required = true)]
    ttl_secs: Option<i64>,
    cursor_seq: i64,
    /// The single repository this subscription makes the daemon watch, if any.
    watches: Vec<String>,
    warnings: Vec<String>,
    created_at: String,
    last_used_at: String,
    #[schema(required = true)]
    last_error: Option<String>,
}

#[derive(ToSchema)]
pub(super) struct SubscriptionList {
    subscriptions: Vec<SubscriptionView>,
}

#[derive(ToSchema)]
pub(super) struct ActorSchema {
    login: String,
    r#type: String,
    #[schema(required = true)]
    association: Option<String>,
}

#[derive(ToSchema)]
pub(super) struct EventSchema {
    id: String,
    seq: i64,
    source: String,
    kind: String,
    resource: String,
    occurred_at: String,
    detected_at: String,
    #[schema(required = true)]
    actor: Option<ActorSchema>,
    summary: String,
    #[schema(required = true)]
    url: Option<String>,
    data: serde_json::Value,
    /// Original payload; only with `raw=true`.
    #[schema(required = false)]
    raw: Option<String>,
}

#[derive(ToSchema)]
pub(super) struct EventPage {
    events: Vec<EventSchema>,
    cursor_seq: i64,
}

#[derive(ToSchema)]
pub(super) struct DeadLetterView {
    id: i64,
    subscription: String,
    event_seq: i64,
    /// `null` once retention deleted the event.
    #[schema(required = true)]
    event_id: Option<String>,
    attempts: i64,
    last_error: String,
    failed_at: String,
}

#[derive(ToSchema)]
pub(super) struct DeadLetterList {
    dead_letters: Vec<DeadLetterView>,
}

#[derive(ToSchema)]
pub(super) struct Queued {
    queued: usize,
}
