//! Webhook delivery against fake receivers: workers with a real API server and store, the
//! dead letter API and `dlq` CLI, and the assembled daemon.

pub mod common;
// Only this test uses it; declared here so other test crates do not compile it as dead code.
#[path = "common/fake_receiver.rs"]
pub mod fake_receiver;

use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use fake_receiver::{FakeReceiver, spawn as receiver};
use hmac::{Hmac, KeyInit, Mac};
use hookhub::api::{ApiState, router};
use hookhub::cli::daemon::{DaemonOptions, run};
use hookhub::config::{Config, Dirs, Github, Secret};
use hookhub::delivery::webhook::{self, Schedule};
use hookhub::event::{Actor, Filter, NewEvent};
use hookhub::store::{Batch, DeadLetter, NewSubscription, Store, Subscription};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinHandle;

const TOKEN: &str = "delivery-test-token-0123456789";
const SECRET: &str = "whsec_C2FVsBQIhrscChlQIMV+b5sSYspob7oD";
const WAIT: Duration = Duration::from_secs(5);
const BIN: &str = env!("CARGO_BIN_EXE_hookhub");

static N: AtomicU32 = AtomicU32::new(0);

struct Tmp(PathBuf);

impl Tmp {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "hookhub-delivery-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Tmp(dir)
    }

    /// A 0600 webhook secret file.
    fn secret(&self) -> PathBuf {
        let path = self.0.join("hook.secret");
        std::fs::write(&path, format!("{SECRET}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn dirs(&self) -> Dirs {
        Dirs {
            config_file: self.0.join("config.toml"),
            config_explicit: true,
            state_dir: self.0.join("state/hookhub"),
            home: Some(self.0.clone()),
        }
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn event(key: &str, kind: &str) -> NewEvent {
    NewEvent {
        dedup_key: key.into(),
        source: "github".into(),
        kind: kind.into(),
        resource: "github/o/r/pr/1".into(),
        actor: Some(Actor {
            login: "bob".into(),
            r#type: "User".into(),
            association: Some("MEMBER".into()),
        }),
        occurred_at: "2026-12-02T09:10:11Z".into(),
        summary: "s".into(),
        url: None,
        data: json!({ "k": key }),
        raw: Some(format!("{{\"raw\":\"{key}\"}}")),
    }
}

const REVIEW: &str = "github.pull_request_review.submitted";

/// Commits events and returns their seqs.
fn commit(store: &Store, events: Vec<NewEvent>) -> Vec<i64> {
    let n = events.len();
    let stats = store
        .commit(
            "github",
            Batch {
                events,
                ..Batch::default()
            },
        )
        .unwrap();
    assert_eq!(stats.inserted, n);
    let first = stats.first_seq.unwrap();
    (first..first + n as i64).collect()
}

fn sign(secret: &str, id: &str, ts: &str, body: &[u8]) -> String {
    let key = hookhub::base64::decode(secret.trim().strip_prefix("whsec_").unwrap()).unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
    mac.update(format!("{id}.{ts}.").as_bytes());
    mac.update(body);
    format!(
        "v1,{}",
        hookhub::base64::encode(&mac.finalize().into_bytes())
    )
}

fn fast(max_attempts: u32) -> Schedule {
    Schedule {
        timeout: Duration::from_secs(2),
        base_delay: Duration::from_millis(10),
        max_delay: Duration::from_millis(40),
        max_attempts,
    }
}

async fn wait_until(what: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_async<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    let start = Instant::now();
    while !check().await {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Store, API server and webhook manager in this process.
struct Hub {
    store: Arc<Store>,
    notify: Arc<Notify>,
    addr: SocketAddr,
    http: reqwest::Client,
    tmp: Tmp,
    secret: PathBuf,
    _stop: watch::Sender<bool>,
}

async fn hub(schedule: Schedule) -> Hub {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let notify = Arc::new(Notify::new());
    let state = ApiState::new(
        store.clone(),
        notify.clone(),
        Secret::new(TOKEN),
        &Github::default(),
        "v",
    );
    let (webhooks, manager) = webhook::new(
        store.clone(),
        state.subscription_lock(),
        notify.clone(),
        schedule,
    )
    .unwrap();
    let state = state.with_webhooks(webhooks);
    let (stop, stop_rx) = watch::channel(false);
    tokio::spawn(async move {
        // A failing manager must fail the test loudly, not stop delivering silently.
        if let Err(e) = manager.run(stop_rx).await {
            panic!("webhook manager failed: {e:#}");
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(axum::serve(listener, router(state)).into_future());
    let tmp = Tmp::new();
    let secret = tmp.secret();
    Hub {
        store,
        notify,
        addr,
        http: reqwest::Client::new(),
        tmp,
        secret,
        _stop: stop,
    }
}

impl Hub {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> (u16, Value) {
        let resp = req.bearer_auth(TOKEN).send().await.unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn put(&self, name: &str, body: Value) -> u16 {
        let req = self
            .http
            .put(self.url(&format!("/v1/subscriptions/{name}?replace=true")))
            .body(body.to_string());
        let (status, v) = self.send(req).await;
        assert!(status == 200 || status == 201, "{status} {v}");
        status
    }

    async fn webhook(&self, name: &str, url: &str) {
        self.webhook_with(name, url, json!({})).await;
    }

    async fn webhook_with(&self, name: &str, url: &str, filter: Value) {
        let sink = json!({ "type": "webhook", "url": url, "secret_file": self.secret });
        self.put(name, json!({ "sink": sink, "filter": filter }))
            .await;
    }

    async fn post(&self, path: &str) -> (u16, Value) {
        self.send(self.http.post(self.url(path))).await
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        self.send(self.http.get(self.url(path))).await
    }

    fn commit(&self, events: Vec<NewEvent>) -> Vec<i64> {
        let seqs = commit(&self.store, events);
        self.notify.notify_waiters();
        seqs
    }

    fn sub(&self, name: &str) -> Subscription {
        self.store.subscription(name).unwrap().unwrap()
    }

    fn dead_letters(&self, name: &str) -> Vec<DeadLetter> {
        self.store.dead_letters(Some(name)).unwrap()
    }

    /// Cursor at `seq` and `last_error` cleared: a delivery's outcome is written in that order.
    async fn wait_delivered(&self, name: &str, seq: i64) {
        wait_until(&format!("{name} delivered up to {seq}"), || {
            let sub = self.sub(name);
            sub.cursor_seq == seq && sub.last_error.is_none()
        })
        .await;
    }

    async fn wait_cursor(&self, name: &str, seq: i64) {
        wait_until(&format!("cursor of {name} at {seq}"), || {
            self.sub(name).cursor_seq == seq
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn third_attempt_delivers_with_one_id_fresh_timestamps_and_valid_signatures() {
    let h = hub(Schedule {
        // Attempts 1.2 s apart, so the first and the last timestamp differ.
        base_delay: Duration::from_millis(600),
        max_delay: Duration::from_millis(600),
        ..fast(8)
    })
    .await;
    let r = receiver(&[500, 500], 200).await;
    h.webhook("w", &r.url("/hook?token=q")).await;
    let started = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    h.wait_delivered("w", seq).await;
    let stored = h.store.event_by_seq(seq).unwrap().unwrap();

    let reqs = r.requests();
    assert_eq!(reqs.len(), 3);
    let mut stamps = Vec::new();
    for req in &reqs {
        let hd = &req.headers;
        assert_eq!(hd["webhook-id"], stored.id);
        assert_eq!(hd["content-type"], "application/json");
        assert_eq!(
            hd["user-agent"],
            format!("hookhub/{}", env!("CARGO_PKG_VERSION"))
        );
        let ts: u64 = hd["webhook-timestamp"].parse().unwrap();
        assert!(
            ts >= started && ts <= req.at && ts + 1 >= req.at,
            "{ts} vs {}",
            req.at
        );
        stamps.push(ts);
        let secret = std::fs::read_to_string(&h.secret).unwrap();
        assert_eq!(
            hd["webhook-signature"],
            sign(&secret, &stored.id, &hd["webhook-timestamp"], &req.body)
        );
        // The delivered body is the event JSON without `raw`.
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body, serde_json::to_value(&stored).unwrap());
        assert!(body.get("raw").is_none());
    }
    assert!(stamps[2] > stamps[0], "{stamps:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_event_becomes_a_dead_letter_and_the_next_one_is_delivered() {
    let h = hub(fast(3)).await;
    let r = receiver(&[500, 500, 500], 200).await;
    h.webhook("w", &r.url("/hook")).await;
    let seqs = h.commit(vec![event("a", REVIEW), event("b", REVIEW)]);
    h.wait_delivered("w", seqs[1]).await;

    let dl = h.dead_letters("w");
    assert_eq!(dl.len(), 1, "{dl:?}");
    assert_eq!(dl[0].event_seq, seqs[0]);
    assert_eq!(dl[0].attempts, 3);
    assert_eq!(dl[0].last_error, "HTTP 500 after 3 attempts");
    let reqs = r.requests();
    assert_eq!(reqs.len(), 4);
    let second = h.store.event_by_seq(seqs[1]).unwrap().unwrap();
    assert_eq!(reqs[3].headers["webhook-id"], second.id);
}

#[tokio::test(flavor = "multi_thread")]
async fn client_errors_are_final_everything_else_is_retried() {
    let h = hub(Schedule {
        timeout: Duration::from_millis(300),
        ..fast(3)
    })
    .await;
    let not_found = receiver(&[404], 200).await;
    let redirect = receiver(&[302], 200).await;
    let throttled = receiver(&[408, 429], 200).await;
    let slow = receiver(&[], 200).await;
    slow.set_delay(Duration::from_millis(600));
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}/hook", l.local_addr().unwrap())
    };
    h.webhook("not-found", &not_found.url("/hook")).await;
    h.webhook("redirect", &redirect.url("/hook")).await;
    h.webhook("throttled", &throttled.url("/hook")).await;
    h.webhook("slow", &slow.url("/hook")).await;
    h.webhook("closed", &closed).await;
    // A secret file that disappears after registration: a retried failure, not a final one.
    let gone = h.tmp.0.join("gone.secret");
    std::fs::copy(&h.secret, &gone).unwrap();
    let sink =
        json!({ "type": "webhook", "url": throttled.url("/no-secret"), "secret_file": gone });
    h.put("no-secret", json!({ "sink": sink })).await;
    std::fs::remove_file(&gone).unwrap();
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    for name in [
        "not-found",
        "redirect",
        "throttled",
        "slow",
        "closed",
        "no-secret",
    ] {
        h.wait_cursor(name, seq).await;
    }

    let only = |name| {
        let dl = h.dead_letters(name);
        assert_eq!(dl.len(), 1, "{name}: {dl:?}");
        (dl[0].attempts, dl[0].last_error.clone())
    };
    assert_eq!(only("not-found"), (1, "HTTP 404".into()));
    assert_eq!(not_found.count(), 1);
    assert_eq!(only("slow"), (3, "timeout after 3 attempts".into()));
    assert_eq!(
        only("closed"),
        (3, "connection failed after 3 attempts".into())
    );
    assert_eq!(
        only("no-secret"),
        (3, "cannot read secret file after 3 attempts".into())
    );
    for (name, rcv, n) in [("redirect", &redirect, 2), ("throttled", &throttled, 3)] {
        assert!(h.dead_letters(name).is_empty(), "{name}");
        let hits: Vec<_> = rcv
            .requests()
            .into_iter()
            .filter(|r| r.path == "/hook")
            .collect();
        assert_eq!(hits.len(), n, "{name}");
    }
    assert!(redirect.requests().iter().all(|r| r.path == "/hook"));
    // The secret never reaches a stored error.
    for sub in h.store.subscriptions().unwrap() {
        assert!(!sub.last_error.unwrap_or_default().contains("C2FV"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_after_seconds_replace_the_backoff() {
    let h = hub(Schedule {
        base_delay: Duration::from_secs(30),
        max_delay: Duration::from_secs(30),
        ..fast(8)
    })
    .await;
    let r = receiver(&[503], 200).await;
    r.set_retry_after("0");
    h.webhook("w", &r.url("/hook")).await;
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    h.wait_cursor("w", seq).await;
    assert_eq!(r.count(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_receiver_does_not_hold_up_other_subscriptions() {
    let h = hub(fast(3)).await;
    let slow = receiver(&[], 200).await;
    slow.set_delay(Duration::from_millis(1500));
    let quick = receiver(&[], 200).await;
    h.webhook_with("slow", &slow.url("/hook"), json!({ "kinds": [REVIEW] }))
        .await;
    h.webhook_with(
        "quick",
        &quick.url("/hook"),
        json!({ "kinds": ["github.other.*"] }),
    )
    .await;
    let [held] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    wait_until("slow request in flight", || slow.count() == 1).await;
    let started = Instant::now();
    let [seq] = h.commit(vec![event("b", "github.other.x")])[..] else {
        unreachable!()
    };
    h.wait_cursor("quick", seq).await;
    assert!(started.elapsed() < Duration::from_millis(1000));
    assert_eq!(quick.count(), 1);
    assert!(h.sub("slow").cursor_seq < held);
}

#[tokio::test(flavor = "multi_thread")]
async fn filtered_out_events_move_the_cursor_without_a_request() {
    let h = hub(fast(3)).await;
    let r = receiver(&[], 200).await;
    h.webhook_with("w", &r.url("/hook"), json!({ "kinds": ["github.other.*"] }))
        .await;
    let seqs = h.commit(vec![event("a", REVIEW), event("b", REVIEW)]);
    h.wait_cursor("w", seqs[1]).await;
    assert_eq!(r.count(), 0);

    let more = h.commit(vec![event("c", REVIEW), event("d", "github.other.x")]);
    h.wait_cursor("w", more[1]).await;
    let reqs = r.requests();
    assert_eq!(reqs.len(), 1);
    let matched = h.store.event_by_seq(more[1]).unwrap().unwrap();
    assert_eq!(reqs[0].headers["webhook-id"], matched.id);
}

#[tokio::test(flavor = "multi_thread")]
async fn redefinition_restarts_and_deletion_stops_the_worker() {
    // After the first failure the worker would wait 30 s.
    let h = hub(Schedule {
        base_delay: Duration::from_secs(30),
        max_delay: Duration::from_secs(30),
        ..fast(8)
    })
    .await;
    let old = receiver(&[], 500).await;
    let new = receiver(&[], 200).await;
    h.webhook("w", &old.url("/hook")).await;
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    wait_until("failed attempt recorded", || {
        h.sub("w").last_error.as_deref() == Some("HTTP 500")
    })
    .await;
    assert_eq!(old.count(), 1);

    // The new definition takes over at once instead of after the wait.
    h.webhook("w", &new.url("/hook")).await;
    h.wait_cursor("w", seq).await;
    assert_eq!(new.count(), 1);
    assert_eq!(old.count(), 1);

    let (status, _) = h.send(h.http.delete(h.url("/v1/subscriptions/w"))).await;
    assert_eq!(status, 204);
    h.put("w2", json!({ "sink": { "type": "stream" } })).await;
    h.commit(vec![event("b", REVIEW)]);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(new.count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn dead_letter_api_lists_and_retries() {
    let h = hub(fast(3)).await;
    let r = receiver(&[404], 500).await;
    h.webhook("w", &r.url("/hook")).await;
    h.put("s", json!({ "sink": { "type": "stream" } })).await;
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    h.wait_cursor("w", seq).await;
    let id = h.store.event_by_seq(seq).unwrap().unwrap().id;

    let (status, v) = h.get("/v1/dead-letters").await;
    assert_eq!(status, 200);
    let rows = v["dead_letters"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{v}");
    assert_eq!(rows[0]["subscription"], "w");
    assert_eq!(rows[0]["event_seq"], seq);
    assert_eq!(rows[0]["event_id"], id);
    assert_eq!(rows[0]["last_error"], "HTTP 404");
    let dl = rows[0]["id"].as_i64().unwrap();
    assert_eq!(h.get("/v1/dead-letters?subscription=w").await.1, v);
    assert_eq!(
        h.get("/v1/dead-letters?subscription=s").await.1["dead_letters"],
        json!([])
    );
    assert_eq!(h.get("/v1/dead-letters?subscription=nope").await.0, 404);

    // A failed retry updates the row in place.
    let (status, v) = h.post(&format!("/v1/dead-letters/{dl}/retry")).await;
    assert_eq!((status, &v), (202, &json!({ "queued": 1 })));
    wait_until("re-recorded dead letter", || {
        h.dead_letters("w").first().is_some_and(|d| d.attempts == 2)
    })
    .await;
    let again = h.dead_letters("w");
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].id, dl);
    assert_eq!((again[0].event_seq, again[0].attempts), (seq, 2));
    assert_eq!(again[0].last_error, "HTTP 500");
    assert_eq!(r.count(), 2);

    assert_eq!(h.post("/v1/dead-letters/retry").await.0, 400);
    assert_eq!(
        h.post("/v1/dead-letters/retry?subscription=nope").await.0,
        404
    );
    assert_eq!(h.post("/v1/dead-letters/retry?subscription=s").await.0, 409);
    assert_eq!(h.post("/v1/dead-letters/999/retry").await.0, 404);
    assert_eq!(h.post("/v1/dead-letters/x/retry").await.0, 400);

    r.set_then(200);
    let (status, v) = h.post("/v1/dead-letters/retry?subscription=w").await;
    assert_eq!((status, v), (202, json!({ "queued": 1 })));
    wait_until("retried dead letter delivered", || {
        h.dead_letters("w").is_empty()
    })
    .await;
    let reqs = r.requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[2].headers["webhook-id"], id);
    assert_eq!(h.sub("w").cursor_seq, seq);
}

/// Two dead letters of `name` on a receiver that answers 404 once per event, then `then`.
async fn two_dead_letters(h: &Hub, name: &str, r: &FakeReceiver) -> Vec<i64> {
    h.webhook(name, &r.url("/hook")).await;
    let seqs = h.commit(vec![event("a", REVIEW), event("b", REVIEW)]);
    h.wait_cursor(name, seqs[1]).await;
    let ids: Vec<i64> = h.dead_letters(name).iter().map(|d| d.id).collect();
    assert_eq!(ids.len(), 2);
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_to_an_old_definition_keeps_the_dead_letter() {
    logs();
    let h = hub(fast(3)).await;
    let old = receiver(&[404, 404], 200).await;
    let new = receiver(&[], 200).await;
    // Names are unique per log-asserting test: `cargo test` shares one log between tests.
    let ids = two_dead_letters(&h, "kept", &old).await;
    old.set_delay(Duration::from_millis(400));

    let (status, _) = h.post(&format!("/v1/dead-letters/{}/retry", ids[0])).await;
    assert_eq!(status, 202);
    wait_until("retry in flight", || old.count() == 3).await;
    h.webhook("kept", &new.url("/hook")).await;
    wait_until("retry outcome", || {
        log_lines("dead letter kept: subscription changed", "kept") == 1
    })
    .await;
    // The old receiver's 200 does not count for the new definition.
    let kept = h.store.dead_letter(ids[0]).unwrap().unwrap();
    assert_eq!((kept.attempts, kept.last_error.as_str()), (1, "HTTP 404"));
    assert_eq!(new.count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_retry_keeps_the_row_and_retries_run_one_at_a_time() {
    let h = hub(fast(3)).await;
    let r = receiver(&[404, 404, 500], 200).await;
    let ids = two_dead_letters(&h, "w", &r).await;

    // The first row fails again and is updated in place, not deleted and re-added.
    let (status, _) = h.post(&format!("/v1/dead-letters/{}/retry", ids[0])).await;
    assert_eq!(status, 202);
    wait_until("failed retry recorded", || {
        h.store
            .dead_letter(ids[0])
            .unwrap()
            .is_some_and(|d| d.attempts == 2)
    })
    .await;
    let rows: Vec<i64> = h.dead_letters("w").iter().map(|d| d.id).collect();
    assert_eq!(rows, ids);

    r.set_delay(Duration::from_millis(100));
    for _ in 0..2 {
        let (status, _) = h.post("/v1/dead-letters/retry?subscription=w").await;
        assert_eq!(status, 202);
    }
    wait_until("dead letters delivered", || h.dead_letters("w").is_empty()).await;
    // The second request found both rows already delivered.
    assert_eq!(r.count(), 5);
    assert_eq!(r.max_in_flight(), 1);
}

fn dlq(h: &Hub, args: &[&str]) -> Output {
    let token = h.tmp.0.join("api-token");
    std::fs::write(&token, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut c = Command::new(BIN);
    for (k, _) in std::env::vars_os() {
        let k = k.to_string_lossy().into_owned();
        if k.starts_with("HOOKHUB_") || k.to_ascii_lowercase().ends_with("_proxy") {
            c.env_remove(k);
        }
    }
    c.arg("dlq")
        .args(args)
        .env("HOME", &h.tmp.0)
        .env("XDG_CONFIG_HOME", h.tmp.0.join("config"))
        .env("XDG_STATE_HOME", h.tmp.0.join("state"))
        .env("HOOKHUB_API_URL", format!("http://{}", h.addr))
        .env("HOOKHUB_API_TOKEN_FILE", &token)
        .output()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn dlq_cli_lists_and_retries_through_the_api() {
    let h = hub(fast(3)).await;
    let r = receiver(&[404], 200).await;
    h.webhook("w", &r.url("/hook")).await;
    let [seq] = h.commit(vec![event("a", REVIEW)])[..] else {
        unreachable!()
    };
    h.wait_cursor("w", seq).await;
    let dl = h.dead_letters("w").remove(0);
    let id = h.store.event_by_seq(seq).unwrap().unwrap().id;

    let h = Arc::new(h);
    let run = |args: &'static [&'static str]| {
        let h = h.clone();
        tokio::task::spawn_blocking(move || dlq(&h, args))
    };
    let out = run(&["ls"]).await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        stdout,
        format!("{}\tw\t{seq}\t{id}\t{}\tHTTP 404\n", dl.id, dl.failed_at)
    );
    assert_eq!(run(&["ls", "--sub", "w"]).await.unwrap().stdout, out.stdout);
    let missing = run(&["ls", "--sub", "nope"]).await.unwrap();
    assert_eq!(missing.status.code(), Some(4), "{missing:?}");

    let h2 = h.clone();
    let dl_id = dl.id.to_string();
    let out = tokio::task::spawn_blocking(move || dlq(&h2, &["retry", &dl_id]))
        .await
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "1 queued for retry\n");
    wait_until("retried dead letter delivered", || {
        h.dead_letters("w").is_empty()
    })
    .await;
    assert_eq!(r.count(), 2);

    let out = run(&["retry", "--sub", "w"]).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout), "0 queued for retry\n");
    assert_eq!(
        run(&["retry", "--sub", "nope"])
            .await
            .unwrap()
            .status
            .code(),
        Some(4)
    );
}

// --- the assembled daemon ---

/// Everything the daemon logs in this process. nextest runs each test in its own process.
fn logs() -> &'static Arc<Mutex<Vec<u8>>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LOGS.get_or_init(|| {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let sink = buf.clone();
        tracing_subscriber::fmt()
            .with_env_filter("hookhub=debug")
            .with_writer(move || Capture(sink.clone()))
            .init();
        buf
    })
}

fn log_lines(needle: &str, sub: &str) -> usize {
    let text = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    let sub = format!("subscription=\"{sub}\"");
    text.lines()
        .filter(|l| l.contains(needle) && l.contains(&sub))
        .count()
}

struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Daemon {
    addr: SocketAddr,
    token: String,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<()>>,
}

/// Starts the daemon on `tmp`'s state directory; subscriptions and events stored before it
/// starts are there at startup.
async fn daemon(tmp: &Tmp, github: &str, schedule: Schedule) -> Daemon {
    logs();
    let (stop, stopped) = oneshot::channel::<()>();
    let (bound_tx, bound_rx) = oneshot::channel();
    let shutdown = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut config = Config::default();
    config.api.port = 0;
    let mut opts = DaemonOptions::new(config, tmp.dirs(), Secret::new("ghp_x"), shutdown);
    opts.github_base_url = github.to_owned();
    opts.shutdown_grace = Duration::from_millis(300);
    opts.ttl_every = Duration::from_millis(100);
    opts.bound = Some(bound_tx);
    opts.delivery = schedule;
    let task = tokio::spawn(run(opts));
    let addr = tokio::time::timeout(WAIT, bound_rx).await.unwrap().unwrap();
    let token = std::fs::read_to_string(tmp.dirs().state_dir.join("api-token"))
        .unwrap()
        .trim()
        .to_owned();
    Daemon {
        addr,
        token,
        stop,
        task,
    }
}

impl Daemon {
    async fn send(&self, req: reqwest::RequestBuilder) -> (u16, Value) {
        let resp = req.bearer_auth(&self.token).send().await.unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(15), self.task)
            .await
            .expect("daemon did not stop")
            .unwrap()
    }
}

fn store_of(tmp: &Tmp) -> Store {
    std::fs::create_dir_all(tmp.dirs().state_dir).unwrap();
    Store::open(&tmp.dirs().state_dir.join("hookhub.db")).unwrap()
}

fn create(store: &Store, name: &str, url: &str, secret: &Path, ttl_secs: Option<i64>) {
    store
        .create_subscription(&NewSubscription {
            name: name.into(),
            filter: Filter::default(),
            sink: json!({ "type": "webhook", "url": url, "secret_file": secret }),
            ttl_secs,
        })
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_starts_restarts_and_stops_workers_with_the_subscriptions() {
    let github = common::fake_github::spawn().await;
    github.set_user("me");
    let tmp = Tmp::new();
    let secret = tmp.secret();
    let failing = receiver(&[], 500).await;
    let ok = receiver(&[], 200).await;
    let seq = {
        let store = store_of(&tmp);
        create(&store, "redef", &failing.url("/w"), &secret, None);
        create(&store, "expiring", &ok.url("/t"), &secret, Some(1));
        commit(&store, vec![event("a", REVIEW)])[0]
    };
    let schedule = Schedule {
        base_delay: Duration::from_millis(20),
        max_delay: Duration::from_millis(20),
        ..fast(1000)
    };
    let d = daemon(&tmp, &github.base_url(), schedule).await;
    let http = reqwest::Client::new();

    // Workers for the subscriptions stored before startup.
    wait_until("retries of w", || failing.count() >= 2).await;
    wait_until("delivery to t", || ok.count() == 1).await;

    // A changed definition is picked up between attempts.
    let sink = json!({ "type": "webhook", "url": ok.url("/w"), "secret_file": secret });
    let put = http
        .put(d.url("/v1/subscriptions/redef?replace=true"))
        .body(json!({ "sink": sink }).to_string());
    assert_eq!(d.send(put).await.0, 200);
    wait_until_async("cursor of w", || async {
        d.send(http.get(d.url("/v1/subscriptions/redef"))).await.1["cursor_seq"] == seq
    })
    .await;
    assert!(ok.requests().iter().any(|r| r.path == "/w"));
    let before = failing.count();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(failing.count(), before);

    // TTL expiry stops t's idle worker.
    wait_until("t expired", || {
        log_lines("webhook worker stopped", "expiring") == 1
    })
    .await;

    assert_eq!(log_lines("webhook worker stopped", "redef"), 1);
    let (status, _) = d.send(http.delete(d.url("/v1/subscriptions/redef"))).await;
    assert_eq!(status, 204);
    wait_until("w deleted", || {
        log_lines("webhook worker stopped", "redef") == 2
    })
    .await;
    assert_eq!(log_lines("webhook worker started", "redef"), 2);
    d.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_the_in_flight_request_finish() {
    let github = common::fake_github::spawn().await;
    github.set_user("me");
    let tmp = Tmp::new();
    let secret = tmp.secret();
    let slow = receiver(&[], 200).await;
    slow.set_delay(Duration::from_millis(800));
    let seqs = {
        let store = store_of(&tmp);
        create(&store, "s", &slow.url("/s"), &secret, None);
        commit(&store, vec![event("a", REVIEW), event("b", REVIEW)])
    };
    let d = daemon(&tmp, &github.base_url(), fast(3)).await;
    wait_until("request in flight", || slow.count() == 1).await;
    let started = Instant::now();
    d.stop().await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(slow.count(), 1);
    let cursor = store_of(&tmp)
        .subscription("s")
        .unwrap()
        .unwrap()
        .cursor_seq;
    assert_eq!(cursor, seqs[0]);
}
