//! Fake GitHub REST API on a real TCP port, driven by shared state.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

/// Headers the fake records from every request.
const RECORDED_HEADERS: [&str; 4] = ["if-none-match", "authorization", "accept", "user-agent"];

#[derive(Debug, Clone)]
pub struct Recorded {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    /// Lower-case name -> value, only for `RECORDED_HEADERS` that were present.
    pub headers: HashMap<String, String>,
}

/// A canned reply for the next request, ahead of the normal routing.
#[derive(Debug, Clone)]
pub struct Injected {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Value,
}

#[derive(Debug, Clone, Copy)]
pub struct RateHeaders {
    pub limit: u64,
    pub remaining: u64,
    pub reset: u64,
}

#[derive(Debug, Default)]
pub struct FakeState {
    /// Path (without query) -> 200 body. Unregistered paths are 404.
    pub routes: HashMap<String, Value>,
    pub requests: Vec<Recorded>,
    /// Sent on every response when set.
    pub rate: Option<RateHeaders>,
    /// `Link` header sent on 200 responses when set.
    pub link: Option<String>,
    pub injected: VecDeque<Injected>,
    /// `path` or `path?query` -> (200 body, own `Link` header). Checked before `routes`; the global
    /// `link` is not added to these.
    pub pages: HashMap<String, (Value, Option<String>)>,
}

pub struct FakeGithub {
    addr: SocketAddr,
    pub state: Arc<Mutex<FakeState>>,
}

pub async fn spawn() -> FakeGithub {
    let state = Arc::new(Mutex::new(FakeState::default()));
    let app = Router::new().fallback(handle).with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    FakeGithub { addr, state }
}

impl FakeGithub {
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn route(&self, path: &str, body: Value) {
        self.state
            .lock()
            .unwrap()
            .routes
            .insert(path.to_owned(), body);
    }

    pub fn set_user(&self, login: &str) {
        self.route("/user", json!({ "login": login }));
    }

    pub fn set_comments(&self, repo: &str, comments: Value) {
        self.route(&format!("/repos/{repo}/issues/comments"), comments);
    }

    pub fn set_pulls(&self, repo: &str, pulls: Value) {
        self.route(&format!("/repos/{repo}/pulls"), pulls);
    }

    pub fn set_runs(&self, repo: &str, runs: Value) {
        self.route(&format!("/repos/{repo}/actions/runs"), runs);
    }

    pub fn set_check_runs(&self, repo: &str, sha: &str, check_runs: Value) {
        self.route(
            &format!("/repos/{repo}/commits/{sha}/check-runs"),
            check_runs,
        );
    }

    pub fn set_rate(&self, limit: u64, remaining: u64, reset: u64) {
        self.state.lock().unwrap().rate = Some(RateHeaders {
            limit,
            remaining,
            reset,
        });
    }

    pub fn set_link(&self, link: &str) {
        self.state.lock().unwrap().link = Some(link.to_owned());
    }

    /// The next `count` requests get `status` with `headers` and no routing.
    pub fn inject(&self, count: usize, status: u16, headers: &[(&str, &str)]) {
        self.inject_with_body(count, status, headers, json!({ "message": "injected" }));
    }

    pub fn inject_with_body(
        &self,
        count: usize,
        status: u16,
        headers: &[(&str, &str)],
        body: Value,
    ) {
        let reply = Injected {
            status,
            body,
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        let mut state = self.state.lock().unwrap();
        state.injected.extend(std::iter::repeat_n(reply, count));
    }

    pub fn requests(&self) -> Vec<Recorded> {
        self.state.lock().unwrap().requests.clone()
    }
}

fn etag_of(body: &Value, query: Option<&str>) -> String {
    let mut h = DefaultHasher::new();
    body.to_string().hash(&mut h);
    query.hash(&mut h);
    format!("W/\"{:016x}\"", h.finish())
}

async fn handle(
    State(state): State<Arc<Mutex<FakeState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().unwrap();
    state.requests.push(Recorded {
        method: method.to_string(),
        path: uri.path().to_owned(),
        query: uri.query().map(str::to_owned),
        headers: RECORDED_HEADERS
            .iter()
            .filter_map(|name| {
                let v = headers.get(*name)?.to_str().ok()?;
                Some((name.to_string(), v.to_owned()))
            })
            .collect(),
    });

    let mut out: Vec<(String, String)> = Vec::new();
    if let Some(r) = state.rate {
        out.push(("x-ratelimit-limit".into(), r.limit.to_string()));
        out.push(("x-ratelimit-remaining".into(), r.remaining.to_string()));
        out.push(("x-ratelimit-reset".into(), r.reset.to_string()));
    }

    if let Some(reply) = state.injected.pop_front() {
        // Injected headers replace defaults of the same name rather than adding a second value.
        out.retain(|(k, _)| !reply.headers.iter().any(|(n, _)| n.eq_ignore_ascii_case(k)));
        out.extend(reply.headers);
        let status = StatusCode::from_u16(reply.status).unwrap();
        return reply_with(status, out, reply.body);
    }

    let full = match uri.query() {
        Some(q) => format!("{}?{q}", uri.path()),
        None => uri.path().to_owned(),
    };
    let page = state
        .pages
        .get(&full)
        .or_else(|| state.pages.get(uri.path()))
        .cloned();
    let (body, link) = match page {
        Some(page) => page,
        None => {
            let Some(body) = state.routes.get(uri.path()).cloned() else {
                return reply_with(
                    StatusCode::NOT_FOUND,
                    out,
                    json!({ "message": "Not Found" }),
                );
            };
            (body, state.link.clone())
        }
    };
    let etag = etag_of(&body, uri.query());
    out.push(("etag".into(), etag.clone()));
    let if_none_match = headers.get("if-none-match").and_then(|v| v.to_str().ok());
    if if_none_match == Some(etag.as_str()) {
        return reply_with(StatusCode::NOT_MODIFIED, out, Value::Null);
    }
    if let Some(link) = link {
        out.push(("link".into(), link));
    }
    reply_with(StatusCode::OK, out, body)
}

fn reply_with(status: StatusCode, headers: Vec<(String, String)>, body: Value) -> Response {
    let mut resp = if status == StatusCode::NOT_MODIFIED {
        status.into_response()
    } else {
        (status, axum::Json(body)).into_response()
    };
    for (k, v) in headers {
        resp.headers_mut().append(
            axum::http::HeaderName::try_from(k).unwrap(),
            axum::http::HeaderValue::try_from(v).unwrap(),
        );
    }
    resp
}
