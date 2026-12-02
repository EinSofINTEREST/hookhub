//! Fake webhook receiver on a real TCP port: answers with a scripted status sequence, records
//! every request (path, headers, body) on arrival and can delay its answers.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

#[derive(Debug, Clone)]
pub struct Received {
    pub path: String,
    /// Lower-case name -> value.
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
    /// Unix seconds when the request arrived.
    pub at: u64,
}

#[derive(Debug)]
pub struct ReceiverState {
    /// Statuses for the next requests, in order; `then` answers once they are used up.
    pub statuses: VecDeque<u16>,
    pub then: u16,
    /// Sent as `retry-after` with every non-2xx answer when set.
    pub retry_after: Option<String>,
    pub delay: Duration,
    pub requests: Vec<Received>,
    /// Requests being answered right now, and the most there ever were at once.
    pub in_flight: usize,
    pub max_in_flight: usize,
}

pub struct FakeReceiver {
    addr: SocketAddr,
    pub state: Arc<Mutex<ReceiverState>>,
}

pub async fn spawn(statuses: &[u16], then: u16) -> FakeReceiver {
    let state = Arc::new(Mutex::new(ReceiverState {
        statuses: statuses.iter().copied().collect(),
        then,
        retry_after: None,
        delay: Duration::ZERO,
        requests: Vec::new(),
        in_flight: 0,
        max_in_flight: 0,
    }));
    let app = Router::new().fallback(handle).with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    FakeReceiver { addr, state }
}

impl FakeReceiver {
    /// URL of `path` on this receiver, e.g. `url("/hook")`.
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    pub fn requests(&self) -> Vec<Received> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn count(&self) -> usize {
        self.state.lock().unwrap().requests.len()
    }

    pub fn max_in_flight(&self) -> usize {
        self.state.lock().unwrap().max_in_flight
    }

    pub fn set_then(&self, status: u16) {
        self.state.lock().unwrap().then = status;
    }

    pub fn set_delay(&self, delay: Duration) {
        self.state.lock().unwrap().delay = delay;
    }

    pub fn set_retry_after(&self, value: &str) {
        self.state.lock().unwrap().retry_after = Some(value.to_owned());
    }
}

async fn handle(
    State(state): State<Arc<Mutex<ReceiverState>>>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (status, delay, retry_after) = {
        let mut s = state.lock().unwrap();
        s.requests.push(Received {
            path: uri.path().to_owned(),
            headers: headers
                .iter()
                .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
                .collect(),
            body: body.to_vec(),
            at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        });
        let status = s.statuses.pop_front().unwrap_or(s.then);
        s.in_flight += 1;
        s.max_in_flight = s.max_in_flight.max(s.in_flight);
        (status, s.delay, s.retry_after.clone())
    };
    tokio::time::sleep(delay).await;
    state.lock().unwrap().in_flight -= 1;
    let status = StatusCode::from_u16(status).unwrap();
    let mut resp = status.into_response();
    if !status.is_success() {
        let h = resp.headers_mut();
        if let Some(v) = retry_after {
            h.insert("retry-after", v.parse().unwrap());
        }
        // A redirect that hookhub must not follow.
        if status.is_redirection() {
            h.insert("location", "/redirected".parse().unwrap());
        }
    }
    resp
}
