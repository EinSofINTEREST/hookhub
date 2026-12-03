use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use hookhub::api::{ApiState, GITHUB_LOGIN_META, load_or_create_api_token, router};
use hookhub::config::{Github, Secret};
use hookhub::event::{Actor, NewEvent};
use hookhub::store::{Batch, Store};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::sync::Notify;

const TOKEN: &str = "test-api-token-0123456789abcdef";

struct Api {
    base: String,
    store: Arc<Store>,
    notify: Arc<Notify>,
    http: reqwest::Client,
}

async fn spawn_with(github: Github) -> Api {
    spawn_state(github, hookhub::api::SCAN_LIMIT).await
}

async fn spawn_state(github: Github, scan_limit: usize) -> Api {
    spawn_store(Store::open_in_memory().unwrap(), github, scan_limit).await
}

async fn spawn_store(store: Store, github: Github, scan_limit: usize) -> Api {
    let store = Arc::new(store);
    let notify = Arc::new(Notify::new());
    let state = ApiState::new(
        store.clone(),
        notify.clone(),
        Secret::new(TOKEN),
        &github,
        "9.9.9",
    )
    .with_scan_limit(scan_limit);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await });
    Api {
        base: format!("http://{addr}"),
        store,
        notify,
        http: reqwest::Client::new(),
    }
}

async fn spawn() -> Api {
    spawn_with(Github {
        allowed_bots: vec!["ci[bot]".into()],
        ..Github::default()
    })
    .await
}

impl Api {
    async fn send(&self, method: Method, path: &str, body: Option<&str>) -> (StatusCode, Value) {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(TOKEN);
        if let Some(b) = body {
            req = req.body(b.to_owned());
        }
        let resp = req.send().await.unwrap();
        let status = resp.status();
        let bytes = resp.bytes().await.unwrap();
        let v = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, v)
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.send(Method::GET, path, None).await
    }

    async fn put(&self, name_and_query: &str, body: Value) -> (StatusCode, Value) {
        self.send(
            Method::PUT,
            &format!("/v1/subscriptions/{name_and_query}"),
            Some(&body.to_string()),
        )
        .await
    }

    async fn poll(&self, name: &str, query: &str) -> (Vec<i64>, i64) {
        let (status, v) = self
            .get(&format!("/v1/subscriptions/{name}/events?{query}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let seqs = v["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["seq"].as_i64().unwrap())
            .collect();
        (seqs, v["cursor_seq"].as_i64().unwrap())
    }

    fn commit(&self, events: Vec<NewEvent>) {
        self.store
            .commit(
                "github",
                Batch {
                    events,
                    ..Batch::default()
                },
            )
            .unwrap();
        self.notify.notify_waiters();
    }

    fn cursor(&self, name: &str) -> i64 {
        self.store.subscription(name).unwrap().unwrap().cursor_seq
    }
}

static N: AtomicU32 = AtomicU32::new(0);

fn ev(key: &str, actor: Option<(&str, &str)>) -> NewEvent {
    NewEvent {
        dedup_key: key.into(),
        source: "github".into(),
        kind: "github.issue_comment.created".into(),
        resource: "github/o/r/pr/1".into(),
        actor: actor.map(|(login, assoc)| Actor {
            login: login.into(),
            r#type: "User".into(),
            association: Some(assoc.into()),
        }),
        occurred_at: "2026-12-02T09:10:11Z".into(),
        summary: "s".into(),
        url: None,
        data: json!({ "k": key }),
        raw: Some(format!("{{\"raw\":\"{key}\"}}")),
    }
}

fn member(key: &str) -> NewEvent {
    ev(key, Some(("bob", "MEMBER")))
}

fn stream() -> Value {
    json!({ "sink": { "type": "stream" } })
}

fn assert_error(status: StatusCode, v: &Value, want_status: StatusCode, code: &str) {
    assert_eq!(status, want_status, "{v}");
    assert_eq!(v["error"]["code"], code, "{v}");
    assert!(v["error"]["message"].is_string(), "{v}");
}

/// Unique per-test directory under the system temp dir; removed on drop.
struct Tmp(PathBuf);

impl Tmp {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "hookhub-api-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Tmp(dir)
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn write_mode(path: &Path, text: &str, mode: u32) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[tokio::test]
async fn missing_or_wrong_token_is_401_json() {
    let api = spawn().await;
    let url = format!("{}/v1/status", api.base);
    let tries = [
        api.http.get(&url),
        api.http.get(&url).bearer_auth("wrong"),
        api.http.get(&url).bearer_auth(format!("{TOKEN}x")),
        api.http.get(&url).header("authorization", TOKEN),
        api.http.get(format!("{}/nope", api.base)),
    ];
    for req in tries {
        let resp = req.send().await.unwrap();
        let status = resp.status();
        assert!(resp.headers().get("access-control-allow-origin").is_none());
        let v: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
        assert_error(status, &v, StatusCode::UNAUTHORIZED, "unauthorized");
        assert!(!v.to_string().contains(TOKEN));
    }
}

#[tokio::test]
async fn status_reports_state() {
    let api = spawn_with(Github {
        repos: vec!["o/cfg".into()],
        ..Github::default()
    })
    .await;
    api.store.set_meta(GITHUB_LOGIN_META, "alice").unwrap();
    api.commit(vec![member("a")]);
    api.put(
        "s",
        json!({ "filter": { "resource": "github/o/sub/pr/1" }, "sink": { "type": "stream" } }),
    )
    .await;
    let (status, v) = api.get("/v1/status").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v,
        json!({
            "version": "9.9.9",
            "github_login": "alice",
            "subscriptions": 1,
            "watched_repos": ["o/cfg", "o/sub"],
            "max_seq": 1,
        })
    );
}

#[tokio::test]
async fn subscription_lifecycle() {
    let api = spawn().await;
    api.commit(vec![member("a"), member("b")]);
    let body = json!({
        "filter": { "kinds": ["github.**"], "resource": "github/o/r/pr/1" },
        "sink": { "type": "stream" },
        "ttl_secs": 7200,
    });
    let (status, v) = api.put("s1", body.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{v}");
    assert_eq!(v["name"], "s1");
    assert_eq!(v["cursor_seq"], 2);
    assert_eq!(v["watches"], json!(["o/r"]));
    assert_eq!(v["warnings"], json!([]));
    assert_eq!(v["ttl_secs"], 7200);
    assert_eq!(v["sink"], json!({ "type": "stream" }));
    assert!(v["last_error"].is_null());
    assert!(v["created_at"].is_string() && v["last_used_at"].is_string());
    assert_eq!(
        v["filter"],
        json!({
            "kinds": ["github.**"],
            "resource": "github/o/r/pr/1",
            "actors": [],
            "exclude_actors": ["@me"],
            "min_association": "COLLABORATOR",
            "allowed_bots": ["ci[bot]"],
        })
    );

    let (status, _) = api.put("s1", body.clone()).await;
    assert_eq!(status, StatusCode::OK);

    api.store.advance_cursor("s1", 1).unwrap();
    api.commit(vec![member("c")]);
    api.store.advance_cursor("s1", 3).unwrap();
    let changed = json!({ "filter": { "kinds": ["github.*"] }, "sink": { "type": "stream" } });
    let (status, v) = api.put("s1", changed.clone()).await;
    assert_error(status, &v, StatusCode::CONFLICT, "conflict");
    let (status, v) = api.put("s1?replace=true", changed.clone()).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["cursor_seq"], 3, "replace keeps the cursor");
    assert_eq!(v["filter"]["kinds"], json!(["github.*"]));
    assert_eq!(v["ttl_secs"], Value::Null);
    assert_eq!(v["watches"], json!([]));
    // replace with the same definition is also just 200
    let (status, _) = api.put("s1?replace=true", changed).await;
    assert_eq!(status, StatusCode::OK);

    let (status, v) = api.get("/v1/subscriptions/s1").await;
    assert_eq!((status, v["name"].clone()), (StatusCode::OK, json!("s1")));
    api.put("s0", stream()).await;
    let (status, v) = api.get("/v1/subscriptions").await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = v["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["s0", "s1"]);

    let (status, v) = api.send(Method::DELETE, "/v1/subscriptions/s1", None).await;
    assert_eq!((status, v), (StatusCode::NO_CONTENT, Value::Null));
    let (status, v) = api.send(Method::DELETE, "/v1/subscriptions/s1", None).await;
    assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
    let (status, v) = api.get("/v1/subscriptions/s1").await;
    assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
}

#[tokio::test]
async fn omitted_and_explicit_defaults_are_the_same_definition() {
    let api = spawn().await;
    let (status, v) = api.put("s", stream()).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        v["warnings"],
        json!([
            "resource does not name a single repository; only already-watched repositories match"
        ])
    );
    let explicit = json!({
        "ttl_secs": null,
        "sink": { "type": "stream" },
        "filter": {
            "allowed_bots": ["ci[bot]"],
            "min_association": "COLLABORATOR",
            "exclude_actors": ["@me"],
            "actors": [],
            "kinds": [],
        },
    });
    let (status, v) = api.put("s", explicit).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let (status, _) = api
        .put(
            "s",
            json!({ "filter": { "allowed_bots": [] }, "sink": { "type": "stream" } }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "empty allowed_bots differs from the config"
    );
}

#[tokio::test]
async fn invalid_requests_are_400() {
    let api = spawn().await;
    let cases = [
        ("s", json!({ "sink": { "type": "stream" }, "bogus": 1 })),
        (
            "s",
            json!({ "filter": { "bogus": 1 }, "sink": { "type": "stream" } }),
        ),
        (
            "s",
            json!({ "filter": { "min_association": "BOSS" }, "sink": { "type": "stream" } }),
        ),
        (
            "s",
            json!({ "filter": { "kinds": ["a.***"] }, "sink": { "type": "stream" } }),
        ),
        (
            "s",
            json!({ "filter": { "resource": "" }, "sink": { "type": "stream" } }),
        ),
        ("s", json!({ "filter": {} })),
        ("s", json!({ "sink": { "type": "pigeon" } })),
        ("s", json!({ "sink": { "type": "stream", "url": "x" } })),
        (
            "s",
            json!({ "sink": { "type": "webhook", "url": "https://x", "secret_file": "/x", "y": 1 } }),
        ),
        (
            "s",
            json!({ "sink": { "type": "webhook", "url": "ftp://x", "secret_file": "/x" } }),
        ),
        ("s", json!({ "sink": { "type": "stream" }, "ttl_secs": 0 })),
        ("bad%20name", stream()),
        ("bad%2Fname", stream()),
        (&"n".repeat(101), stream()),
        ("s?replace=maybe", stream()),
        ("s?bogus=1", stream()),
    ];
    for (name, body) in cases {
        let (status, v) = api.put(name, body.clone()).await;
        assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
        assert!(
            !v.to_string().contains("maybe"),
            "no query in messages: {v}"
        );
    }
    let (status, _) = api.put(&"n".repeat(100), stream()).await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, v) = api
        .send(Method::PUT, "/v1/subscriptions/s", Some("{not json"))
        .await;
    assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
    let (status, v) = api.send(Method::PUT, "/v1/subscriptions/s", None).await;
    assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
    assert!(api.store.subscriptions().unwrap().len() == 1);
}

#[tokio::test]
async fn unknown_paths_and_methods_are_404_json() {
    let api = spawn().await;
    let (status, v) = api.get("/v1/nope").await;
    assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
    let (status, v) = api.send(Method::POST, "/v1/status", None).await;
    assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
}

#[tokio::test]
async fn webhook_secret_file_is_validated() {
    let api = spawn().await;
    let tmp = Tmp::new();
    let secret = tmp.0.join("hook.secret");
    let hook = |file: &Path| {
        json!({ "sink": { "type": "webhook", "url": "https://h.invalid/x",
                          "secret_file": file.to_str().unwrap() } })
    };
    let check_400 = |status: StatusCode, v: &Value| {
        assert_error(status, v, StatusCode::BAD_REQUEST, "invalid_request");
        assert!(!v.to_string().contains("topsecret"), "{v}");
    };
    let (status, v) = api.put("h", hook(&secret)).await;
    check_400(status, &v);
    let (status, v) = api.put("h", hook(Path::new("relative.secret"))).await;
    check_400(status, &v);
    let (status, v) = api.put("h", hook(&tmp.0)).await;
    check_400(status, &v);
    write_mode(&secret, "whsec_topsecret\n", 0o644);
    let (status, v) = api.put("h", hook(&secret)).await;
    check_400(status, &v);
    write_mode(&secret, "topsecret\n", 0o600);
    let (status, v) = api.put("h", hook(&secret)).await;
    check_400(status, &v);
    write_mode(&secret, "whsec_topsecret\n", 0o600);
    let (status, v) = api.put("h", hook(&secret)).await;
    assert_eq!(status, StatusCode::CREATED, "{v}");
    assert_eq!(v["sink"]["type"], "webhook");

    let (status, v) = api.get("/v1/subscriptions/h/events").await;
    assert_error(status, &v, StatusCode::CONFLICT, "conflict");

    // Non-UTF-8 content is compared as bytes, not a panic.
    std::fs::write(&secret, [0xff, 0xfe, b'\n']).unwrap();
    let (status, v) = api.put("bin", hook(&secret)).await;
    check_400(status, &v);
    // Only the head is read: a huge file with the prefix is accepted.
    let mut big = b"whsec_".to_vec();
    big.resize(4 << 20, b'a');
    std::fs::write(&secret, big).unwrap();
    assert_eq!(api.put("big", hook(&secret)).await.0, StatusCode::CREATED);

    write_mode(&secret, "whsec_topsecret\n", 0o600);
    for url in [
        "http://",
        "https://:80",
        "http:// x",
        "not a url",
        "ftp://h.invalid/x",
        "https://user:hunter2@h.invalid/x?token=hunter2",
        "https://user@h.invalid/x",
    ] {
        let body = json!({ "sink": { "type": "webhook", "url": url,
                                     "secret_file": secret.to_str().unwrap() } });
        let (status, v) = api.put("u", body).await;
        check_400(status, &v);
        let msg = v["error"]["message"].as_str().unwrap();
        assert!(
            msg.contains("webhook url") && !msg.contains("hunter2"),
            "{msg}"
        );
    }
    let ok = json!({ "sink": { "type": "webhook", "url": "http://127.0.0.1:9/x?t=1",
                               "secret_file": secret.to_str().unwrap() } });
    assert_eq!(api.put("u", ok).await.0, StatusCode::CREATED);
}

#[tokio::test]
async fn repo_limit_is_409() {
    let api = spawn_with(Github {
        repos: vec!["o/a".into()],
        max_repos: 2,
        ..Github::default()
    })
    .await;
    let sub = |resource: &str| json!({ "filter": { "resource": resource }, "sink": { "type": "stream" } });
    assert_eq!(api.put("b", sub("github/o/b")).await.0, StatusCode::CREATED);
    let (status, v) = api.put("c", sub("github/o/c/pr/1")).await;
    assert_error(status, &v, StatusCode::CONFLICT, "repo_limit");
    // Already watched repositories and unspecific resources do not count.
    assert_eq!(
        api.put("a", sub("github/o/a/pr/2")).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        api.put("b2", sub("github/o/b/pr/3")).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        api.put("any", sub("github/o/*")).await.0,
        StatusCode::CREATED
    );
    // Replacing "b" frees o/b only if no one else watches it: b2 still does.
    let (status, v) = api.put("b?replace=true", sub("github/o/c")).await;
    assert_error(status, &v, StatusCode::CONFLICT, "repo_limit");
    api.send(Method::DELETE, "/v1/subscriptions/b2", None).await;
    let (status, v) = api.put("b?replace=true", sub("github/o/c")).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["watches"], json!(["o/c"]));
}

#[tokio::test]
async fn long_poll_redelivers_until_acked() {
    let api = spawn().await;
    api.put("s", stream()).await;
    api.commit(vec![member("a"), member("b"), member("c")]);
    let (seqs, cursor) = api.poll("s", "").await;
    assert_eq!((seqs, cursor), (vec![1, 2, 3], 0));
    let (seqs, _) = api.poll("s", "").await;
    assert_eq!(seqs, [1, 2, 3], "no ack, same events");
    let (seqs, _) = api.poll("s", "after=0").await;
    assert_eq!(seqs, [1, 2, 3], "same after, same events");
    let (seqs, _) = api.poll("s", "after=1&limit=1").await;
    assert_eq!(seqs, [2]);
    assert_eq!(api.cursor("s"), 1);

    let started = Instant::now();
    let (seqs, cursor) = api.poll("s", "after=3&wait=1").await;
    assert_eq!((seqs, cursor), (vec![], 3));
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "waited for wait=1"
    );
    assert_eq!(api.cursor("s"), 3);
}

#[tokio::test]
async fn ack_with_limit_zero_and_future_after() {
    let api = spawn().await;
    api.put("s", stream()).await;
    api.commit(vec![member("a"), member("b")]);
    let (status, v) = api.get("/v1/subscriptions/s/events?after=3").await;
    assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
    assert_eq!(api.cursor("s"), 0);
    let (seqs, cursor) = api.poll("s", "after=2&limit=0&wait=5").await;
    assert_eq!((seqs, cursor), (vec![], 2));
    for bad in ["after=-1", "wait=61", "limit=1001", "limit=x", "bogus=1"] {
        let (status, v) = api.get(&format!("/v1/subscriptions/s/events?{bad}")).await;
        assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
    }
    let (status, v) = api.get("/v1/subscriptions/nope/events").await;
    assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
}

#[tokio::test]
async fn ack_up_to_the_cursor_stays_valid_after_events_are_purged() {
    let tmp = Tmp::new();
    let db = tmp.0.join("hookhub.db");
    let api = spawn_store(
        Store::open(&db).unwrap(),
        Github::default(),
        hookhub::api::SCAN_LIMIT,
    )
    .await;
    api.put("s", stream()).await;
    api.commit(vec![member("a"), member("b"), member("c")]);
    assert_eq!(api.poll("s", "after=3").await, (vec![], 3));
    // Retention may delete every event while the cursor stays; a second connection simulates it.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("DELETE FROM events", [])
        .unwrap();
    assert_eq!(api.store.max_seq().unwrap(), 0);
    assert_eq!(api.poll("s", "after=3").await, (vec![], 3));
    assert_eq!(api.poll("s", "after=2").await, (vec![], 3));
    let (status, v) = api.get("/v1/subscriptions/s/events?after=4").await;
    assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
    assert_eq!(api.cursor("s"), 3);
}

#[tokio::test]
async fn filtered_events_pass_the_cursor_without_ack() {
    let api = spawn().await;
    api.store.set_meta(GITHUB_LOGIN_META, "alice").unwrap();
    api.put("s", stream()).await;
    api.commit(vec![
        ev("outsider", Some(("eve", "NONE"))),
        ev("me", Some(("alice", "OWNER"))),
        ev("contrib", Some(("eve", "CONTRIBUTOR"))),
    ]);
    let (seqs, cursor) = api.poll("s", "").await;
    assert_eq!((seqs, cursor), (vec![], 3));
    assert_eq!(api.cursor("s"), 3);

    api.commit(vec![
        ev("outsider2", Some(("eve", "NONE"))),
        ev("ci", None),
        ev("me2", Some(("alice", "OWNER"))),
        member("bob"),
    ]);
    let (seqs, cursor) = api.poll("s", "").await;
    assert_eq!(
        seqs,
        [5, 7],
        "null actor and members pass, outsiders and @me do not"
    );
    assert_eq!(cursor, 4, "stops just before the first matching event");
    assert_eq!(api.cursor("s"), 4);
}

#[tokio::test]
async fn capped_scan_reaches_a_match_behind_many_filtered_events() {
    let api = spawn_state(Github::default(), 10).await;
    api.put("s", stream()).await;
    let mut events: Vec<NewEvent> = (0..25)
        .map(|i| ev(&format!("x{i}"), Some(("eve", "NONE"))))
        .collect();
    events.push(member("hit"));
    api.commit(events);
    // wait=0: each request reads at most 10 and returns the progress so far.
    assert_eq!(api.poll("s", "").await, (vec![], 10));
    assert_eq!(api.poll("s", "").await, (vec![], 20));
    assert_eq!(api.poll("s", "").await, (vec![26], 25));
    // With time left, one request keeps scanning instead of waiting for a notification.
    let fresh = spawn_state(Github::default(), 10).await;
    fresh.put("s", stream()).await;
    let mut events: Vec<NewEvent> = (0..25)
        .map(|i| ev(&format!("y{i}"), Some(("eve", "NONE"))))
        .collect();
    events.push(member("hit"));
    fresh.commit(events);
    let started = Instant::now();
    assert_eq!(fresh.poll("s", "wait=5").await, (vec![26], 25));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn capped_scan_returns_the_matches_it_read() {
    let api = spawn_state(Github::default(), 10).await;
    api.put("s", stream()).await;
    let mut events = vec![member("first")];
    events.extend((0..20).map(|i| ev(&format!("x{i}"), Some(("eve", "NONE")))));
    events.push(member("beyond"));
    api.commit(events);
    // seq 22 also matches but lies past the 10-event read cap.
    assert_eq!(api.poll("s", "wait=1").await, (vec![1], 0));
    assert_eq!(api.poll("s", "after=1").await, (vec![], 11));
    assert_eq!(api.poll("s", "").await, (vec![], 21));
    assert_eq!(api.poll("s", "").await, (vec![22], 21));
}

#[tokio::test]
async fn scan_crosses_batches() {
    let api = spawn().await;
    api.put("s", stream()).await;
    let mut events: Vec<NewEvent> = (0..1200)
        .map(|i| ev(&format!("x{i}"), Some(("eve", "NONE"))))
        .collect();
    events.push(member("last"));
    api.commit(events);
    let (seqs, cursor) = api.poll("s", "").await;
    assert_eq!((seqs, cursor), (vec![1201], 1200));
}

#[tokio::test]
async fn waiting_poll_wakes_on_notify() {
    let api = Arc::new(spawn().await);
    api.put("s", stream()).await;
    let waiter = {
        let api = api.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let got = api.poll("s", "wait=4").await;
            (got, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    api.commit(vec![member("a")]);
    let ((seqs, _), elapsed) = waiter.await.unwrap();
    assert_eq!(seqs, [1]);
    assert!(elapsed < Duration::from_secs(2), "woke early: {elapsed:?}");
}

#[tokio::test]
async fn waiting_poll_ends_with_409_when_replaced_by_webhook() {
    let api = Arc::new(spawn().await);
    let tmp = Tmp::new();
    let secret = tmp.0.join("hook.secret");
    write_mode(&secret, "whsec_x\n", 0o600);
    api.put("s", stream()).await;
    let waiter = {
        let api = api.clone();
        tokio::spawn(async move { api.get("/v1/subscriptions/s/events?wait=4").await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let hook = json!({ "sink": { "type": "webhook", "url": "https://h.invalid/x",
                                 "secret_file": secret.to_str().unwrap() } });
    assert_eq!(api.put("s?replace=true", hook).await.0, StatusCode::OK);
    api.commit(vec![member("a")]);
    let (status, v) = waiter.await.unwrap();
    assert_error(status, &v, StatusCode::CONFLICT, "conflict");
    assert_eq!(
        api.cursor("s"),
        0,
        "the webhook's event stays ahead of the cursor"
    );
}

#[tokio::test]
async fn event_by_seq_or_id() {
    let api = spawn().await;
    api.commit(vec![member("a")]);
    let (status, v) = api.get("/v1/events/1").await;
    assert_eq!(status, StatusCode::OK);
    assert!(v.get("raw").is_none());
    let id = v["id"].as_str().unwrap().to_owned();
    let (status, by_id) = api.get(&format!("/v1/events/{id}?raw=true")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(by_id["seq"], 1);
    assert_eq!(by_id["raw"], "{\"raw\":\"a\"}");
    for missing in ["/v1/events/9", "/v1/events/ffff"] {
        let (status, v) = api.get(missing).await;
        assert_error(status, &v, StatusCode::NOT_FOUND, "not_found");
    }
    let (status, v) = api.get("/v1/events/1?raw=yes").await;
    assert_error(status, &v, StatusCode::BAD_REQUEST, "invalid_request");
}

#[test]
fn api_token_is_created_once_and_mode_checked() {
    let tmp = Tmp::new();
    let path = tmp.0.join("state/hookhub/api-token");
    let token = load_or_create_api_token(&path).unwrap();
    assert_eq!(token.expose().len(), 64);
    assert!(token.expose().bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(mode(&path), 0o600);
    assert_eq!(mode(path.parent().unwrap()), 0o700);
    assert_eq!(load_or_create_api_token(&path).unwrap(), token);

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let err = format!("{:#}", load_or_create_api_token(&path).unwrap_err());
    assert!(
        err.contains("chmod 600") && !err.contains(token.expose()),
        "{err}"
    );

    write_mode(&path, "\n", 0o600);
    assert!(load_or_create_api_token(&path).is_err());
    write_mode(&path, "  given-token  \nignored\n", 0o600);
    assert_eq!(
        load_or_create_api_token(&path).unwrap().expose(),
        "given-token"
    );
    assert!(load_or_create_api_token(&tmp.0).is_err(), "directory");
}

#[tokio::test]
async fn openapi_and_docs_are_served_without_a_token() {
    let api = spawn().await;
    let fetch = |path: &str| api.http.get(format!("{}{path}", api.base)).send();

    let resp = fetch("/openapi.json").await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let spec: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(
        spec["components"]["securitySchemes"]["bearer"]["scheme"],
        "bearer"
    );
    // Nullable response fields are always present, so the spec marks them required.
    let required = &spec["components"]["schemas"]["SubscriptionView"]["required"];
    assert!(
        required.as_array().unwrap().contains(&json!("ttl_secs")),
        "{required}"
    );
    let retry = &spec["paths"]["/v1/dead-letters/retry"]["post"]["parameters"][0];
    assert_eq!(
        (&retry["name"], &retry["required"]),
        (&json!("subscription"), &json!(true))
    );

    // `/docs` redirects to `/docs/`; reqwest follows it.
    let resp = fetch("/docs").await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.url().path().ends_with("/docs/"), "{}", resp.url());
    let html = resp.text().await.unwrap();
    assert!(html.contains("swagger-ui"), "{html}");

    // Values of `href="..."` and `src="..."` (relative paths).
    let parts: Vec<&str> = html.split('"').collect();
    let assets: Vec<&str> = parts
        .windows(2)
        .filter(|w| w[0].ends_with(" href=") || w[0].ends_with(" src="))
        .map(|w| w[1].trim_start_matches("./"))
        .collect();
    assert!(assets.contains(&"index.css"), "{assets:?}");
    assert!(assets.iter().any(|a| a.ends_with(".js")), "{assets:?}");
    assert!(assets.iter().any(|a| a.ends_with(".css")), "{assets:?}");
    for asset in &assets {
        let resp = fetch(&format!("/docs/{asset}")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{asset}");
    }
    let init = fetch("/docs/swagger-initializer.js")
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let compact: String = init.split_whitespace().collect();
    assert!(compact.contains(r#""url":"/openapi.json""#), "{init}");
}

/// `(method, path)` pairs registered in `router()`, read from its source so a new route cannot be
/// left out of the spec. shortcut: only sees literal `.route("...", get(..).put(..))` calls; a route
/// added another way (nest, route_service, macro) needs this parser extended.
fn router_routes() -> std::collections::BTreeSet<(String, String)> {
    let src = include_str!("../src/api/mod.rs");
    let body = src.split("pub fn router(").nth(1).unwrap();
    let body = body.split(".with_state(").next().unwrap();
    let mut routes = std::collections::BTreeSet::new();
    for chunk in body.split(".route(").skip(1) {
        let path = chunk.split('"').nth(1).unwrap();
        for method in ["get", "post", "put", "delete", "patch", "head", "options"] {
            let call = format!("{method}(");
            let found = chunk.match_indices(&call).any(|(i, _)| {
                !chunk[..i]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == ':')
            });
            if found {
                routes.insert((method.to_string(), path.to_string()));
            }
        }
    }
    routes
}

#[tokio::test]
async fn openapi_lists_every_route_of_the_router() {
    let api = spawn().await;
    let (status, spec) = api.get("/openapi.json").await;
    assert_eq!(status, StatusCode::OK);
    let documented: std::collections::BTreeSet<(String, String)> = spec["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, ops)| {
            ops.as_object()
                .unwrap()
                .keys()
                .map(move |m| (m.clone(), path.clone()))
        })
        .collect();
    let routed = router_routes();
    assert_eq!(routed.len(), 10, "{routed:?}");
    assert_eq!(documented, routed);

    // The source-read list matches the live router: no documented route hits the fallback 404.
    for (method, path) in &documented {
        let path: Vec<&str> = path
            .split('/')
            .map(|seg| if seg.starts_with('{') { "1" } else { seg })
            .collect();
        let path = path.join("/");
        let method = Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
        let (_, v) = api.send(method.clone(), &path, None).await;
        assert_ne!(v["error"]["message"], "no such endpoint", "{method} {path}");
    }
}
