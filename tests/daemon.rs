//! The assembled daemon (`hookhub::cli::daemon::run`) against the fake GitHub, plus the built
//! binary for the startup failures that happen before GitHub is reached.

pub mod common;

use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::Router;
use axum::routing::get;
use common::fake_github::{FakeGithub, spawn};
use hookhub::api::{ApiError, GITHUB_LOGIN_META};
use hookhub::cli::daemon::{DaemonOptions, run, with_request_log};
use hookhub::config::{Config, Dirs, Secret};
use hookhub::store::Store;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const BIN: &str = env!("CARGO_BIN_EXE_hookhub");
const GITHUB_TOKEN: &str = "ghp_daemon_test_secret_0123456789";
const WAIT: Duration = Duration::from_secs(5);

static N: AtomicU32 = AtomicU32::new(0);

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

fn log_text() -> String {
    String::from_utf8_lossy(&logs().lock().unwrap()).into_owned()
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

struct Tmp(PathBuf);

impl Tmp {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "hookhub-daemon-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Tmp(dir)
    }

    /// Same layout the binary derives from `XDG_STATE_HOME=<tmp>/state`.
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

struct Daemon {
    addr: SocketAddr,
    api_token: String,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
    http: reqwest::Client,
}

fn test_config(repos: &[&str]) -> Config {
    let mut c = Config::default();
    c.github.repos = repos.iter().map(|r| r.to_string()).collect();
    c.api.port = 0;
    c
}

async fn start(github: &str, tmp: &Tmp, config: Config) -> Daemon {
    logs();
    let (stop, stopped) = oneshot::channel::<()>();
    let (bound_tx, bound_rx) = oneshot::channel();
    let shutdown = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut opts = DaemonOptions::new(config, tmp.dirs(), Secret::new(GITHUB_TOKEN), shutdown);
    opts.github_base_url = github.to_owned();
    opts.shutdown_grace = Duration::from_millis(300);
    opts.poll_interval = Some((Duration::from_millis(100), Duration::from_millis(200)));
    opts.ttl_every = Duration::from_millis(200);
    opts.bound = Some(bound_tx);
    let task = tokio::spawn(run(opts));
    let addr = tokio::time::timeout(WAIT, bound_rx)
        .await
        .expect("daemon did not bind")
        .expect("daemon stopped before binding");
    let api_token = std::fs::read_to_string(tmp.dirs().state_dir.join("api-token"))
        .unwrap()
        .trim()
        .to_owned();
    Daemon {
        addr,
        api_token,
        stop: Some(stop),
        task,
        http: reqwest::Client::new(),
    }
}

impl Daemon {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let resp = self
            .http
            .get(self.url(path))
            .bearer_auth(&self.api_token)
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn put(&self, path: &str, body: Value) -> u16 {
        self.http
            .put(self.url(path))
            .bearer_auth(&self.api_token)
            .body(body.to_string())
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    /// Signals shutdown and waits for `run` to return.
    async fn stop(mut self) -> Result<()> {
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(Duration::from_secs(15), self.task)
            .await
            .expect("daemon did not stop")
            .unwrap()
    }
}

async fn wait_until<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    let start = Instant::now();
    while !check().await {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn requests_for(fake: &FakeGithub, prefix: &str) -> usize {
    fake.requests()
        .iter()
        .filter(|r| r.path.starts_with(prefix))
        .count()
}

fn empty_repo(fake: &FakeGithub, repo: &str) {
    fake.set_comments(repo, json!([]));
    fake.route(&format!("/repos/{repo}/pulls/comments"), json!([]));
    fake.set_pulls(repo, json!([]));
    fake.set_runs(repo, json!({ "total_count": 0, "workflow_runs": [] }));
}

fn pr_comment(id: u64, pr: u64, login: &str) -> Value {
    // Far in the future, so it is newer than any baseline the daemon takes now.
    let at = "2099-01-01T00:00:00Z";
    json!({
        "id": id, "updated_at": at, "created_at": at, "body": "please fix",
        "html_url": format!("https://github.com/o/r/pull/{pr}#issuecomment-{id}"),
        "user": { "login": login, "type": "User" }, "author_association": "MEMBER",
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn poll_to_long_poll_ttl_expiry_and_graceful_shutdown() {
    let fake = spawn().await;
    fake.set_user("me");
    empty_repo(&fake, "o/r");
    empty_repo(&fake, "o/gone");
    // `o/missing` is configured but unreadable: a logged warning, once.
    let tmp = Tmp::new();
    let d = start(&fake.base_url(), &tmp, test_config(&["o/missing"])).await;

    // The login was stored before the API opened.
    let (status, body) = d.get("/v1/status").await;
    assert_eq!(status, 200);
    assert_eq!(body["github_login"], "me");

    // A subscription adds its repository to the polled set.
    let filter = json!({ "resource": "github/o/r/pr/7" });
    let sub = json!({ "sink": { "type": "stream" }, "filter": filter });
    assert_eq!(d.put("/v1/subscriptions/s", sub).await, 201);
    let ttl = json!({
        "sink": { "type": "stream" }, "filter": { "resource": "github/o/gone/pr/1" }, "ttl_secs": 1,
    });
    assert_eq!(d.put("/v1/subscriptions/ttl", ttl).await, 201);
    // The baseline of issue comments is committed once the next endpoint is requested.
    wait_until("o/r baseline", || async {
        requests_for(&fake, "/repos/o/r/pulls/comments") > 0
    })
    .await;

    fake.set_comments("o/r", json!([pr_comment(11, 7, "bob")]));
    let (status, body) = d.get("/v1/subscriptions/s/events?wait=5").await;
    assert_eq!(status, 200);
    let events = body["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{body}");
    assert_eq!(events[0]["kind"], "github.issue_comment.created");
    assert_eq!(events[0]["resource"], "github/o/r/pr/7");
    let seq = events[0]["seq"].as_i64().unwrap();

    // The TTL subscription is deleted and its repository is no longer polled.
    assert!(requests_for(&fake, "/repos/o/gone/") > 0);
    wait_until("ttl expiry", || async {
        d.get("/v1/subscriptions/ttl").await.0 == 404
    })
    .await;
    // A poll that started before the expiry may still finish.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let gone = requests_for(&fake, "/repos/o/gone/");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(requests_for(&fake, "/repos/o/gone/"), gone);
    assert!(requests_for(&fake, "/repos/o/r/") > 0);

    // Shutdown answers the open long-poll at once (it would otherwise wait 30 s).
    let poll = {
        let (http, url, token) = (d.http.clone(), d.url(""), d.api_token.clone());
        tokio::spawn(async move {
            let resp = http
                .get(format!(
                    "{url}/v1/subscriptions/s/events?after={seq}&wait=30"
                ))
                .bearer_auth(token)
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let bytes = resp.bytes().await.unwrap();
            (status, serde_json::from_slice::<Value>(&bytes).unwrap())
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!poll.is_finished());
    let started = Instant::now();
    d.stop().await.unwrap();
    let (status, body) = poll.await.unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert_eq!(status, 200);
    assert_eq!(body["events"], json!([]));
    assert_eq!(body["cursor_seq"], seq);

    let store = Store::open(&tmp.dirs().state_dir.join("hookhub.db")).unwrap();
    assert_eq!(
        store.meta(GITHUB_LOGIN_META).unwrap().as_deref(),
        Some("me")
    );

    let log = log_text();
    for needle in [
        "hookhub daemon started",
        "github_login=\"me\"",
        "expired subscriptions deleted",
        "token cannot read this target",
        "hookhub daemon stopped",
    ] {
        assert!(log.contains(needle), "log lacks {needle:?}:\n{log}");
    }
    assert_eq!(
        log.matches("Repo(\"o/missing\")").count(),
        1,
        "warning repeated:\n{log}"
    );
    for secret in [GITHUB_TOKEN, d_token(&tmp).as_str(), "Bearer", "wait=30"] {
        assert!(!log.contains(secret), "log leaks {secret:?}:\n{log}");
    }
}

fn d_token(tmp: &Tmp) -> String {
    std::fs::read_to_string(tmp.dirs().state_dir.join("api-token"))
        .unwrap()
        .trim()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_token_owner_fails_unless_a_previous_login_is_stored() {
    let fake = spawn().await;
    let tmp = Tmp::new();
    // No `/user` route: the fake answers 404.
    let (_stop, stopped) = oneshot::channel::<()>();
    let shutdown = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut opts = DaemonOptions::new(
        test_config(&[]),
        tmp.dirs(),
        Secret::new(GITHUB_TOKEN),
        shutdown,
    );
    opts.github_base_url = fake.base_url();
    let e = run(opts).await.unwrap_err();
    let err = format!("{e:#}");
    assert!(err.contains("GET /user"), "{err}");
    // A startup failure keeps the default exit code 2: it is not typed as a runtime failure.
    assert!(e.downcast_ref::<hookhub::client::Error>().is_none());
    assert!(!err.contains(GITHUB_TOKEN));

    Store::open(&tmp.dirs().state_dir.join("hookhub.db"))
        .unwrap()
        .set_meta(GITHUB_LOGIN_META, "earlier")
        .unwrap();
    let d = start(&fake.base_url(), &tmp, test_config(&[])).await;
    assert_eq!(d.get("/v1/status").await.1["github_login"], "earlier");
    d.stop().await.unwrap();
    assert!(log_text().contains("using the login from the last start"));
}

#[tokio::test(flavor = "multi_thread")]
async fn internal_errors_are_logged_without_headers_or_query() {
    logs();
    let app = Router::new().route(
        "/boom",
        get(|| async { ApiError::Internal(anyhow::anyhow!("database exploded")) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(axum::serve(listener, with_request_log(app)).into_future());
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/boom?secret_query=1"))
        .bearer_auth("api-token-in-header")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 500);
    let log = log_text();
    assert!(
        log.contains("database exploded") && log.contains("path=\"/boom\""),
        "{log}"
    );
    assert!(
        !log.contains("api-token-in-header") && !log.contains("secret_query"),
        "{log}"
    );
}

/// The binary with a scratch HOME and nothing inherited that could steer it elsewhere.
fn binary(tmp: &Tmp, github_token: Option<&str>) -> Command {
    std::fs::write(tmp.0.join("config.toml"), "").unwrap();
    let mut c = Command::new(BIN);
    for (k, _) in std::env::vars_os() {
        let k = k.to_string_lossy().into_owned();
        if k.starts_with("HOOKHUB_") || k.to_ascii_lowercase().ends_with("_proxy") {
            c.env_remove(k);
        }
    }
    c.arg("daemon")
        .env("HOME", &tmp.0)
        .env("HOOKHUB_CONFIG", tmp.0.join("config.toml"))
        .env("XDG_STATE_HOME", tmp.0.join("state"))
        // Should anything reach for GitHub, it hits a closed port instead.
        .env("HTTPS_PROXY", "http://127.0.0.1:9")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    if let Some(t) = github_token {
        c.env("HOOKHUB_GITHUB_TOKEN", t);
    }
    c
}

struct Proc(Child);

impl Proc {
    fn finish(mut self) -> (Option<i32>, String) {
        let start = Instant::now();
        let status = loop {
            if let Some(s) = self.0.try_wait().unwrap() {
                break s;
            }
            assert!(start.elapsed() < WAIT, "daemon binary did not exit");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut err = String::new();
        std::io::Read::read_to_string(self.0.stderr.as_mut().unwrap(), &mut err).unwrap();
        (status.code(), err)
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn second_daemon_exits_on_the_instance_lock() {
    let fake = spawn().await;
    fake.set_user("me");
    let tmp = Tmp::new();
    let d = start(&fake.base_url(), &tmp, test_config(&[])).await;
    // No token at all: the lock must be checked before the token is looked for.
    let child = Proc(binary(&tmp, None).spawn().unwrap());
    let (code, err) = tokio::task::spawn_blocking(move || child.finish())
        .await
        .unwrap();
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("hookhub: ") && err.contains("already running"),
        "{err}"
    );
    d.stop().await.unwrap();
}

#[test]
fn no_github_token_is_a_startup_error() {
    let tmp = Tmp::new();
    let (code, err) = Proc(binary(&tmp, None).spawn().unwrap()).finish();
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("no GitHub token"), "{err}");
    // The lock comes first; the store is never opened.
    let state = tmp.dirs().state_dir;
    assert!(state.join("daemon.lock").exists());
    assert!(!Path::new(&state.join("hookhub.db")).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_a_running_poll_finish_past_the_api_grace() {
    const SLOW: Duration = Duration::from_millis(1500);
    let first = Arc::new(AtomicU32::new(0));
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let (f, started) = (first.clone(), slow_started.clone());
    // Only the first repository request is slow, so the poll ends soon after it.
    let app = Router::new()
        .route(
            "/user",
            get(|| async { axum::Json(json!({ "login": "me" })) }),
        )
        .fallback(move |uri: axum::http::Uri| {
            let (f, started) = (f.clone(), started.clone());
            async move {
                if f.fetch_add(1, Ordering::SeqCst) == 0 {
                    started.notify_one();
                    tokio::time::sleep(SLOW).await;
                }
                match uri.path().ends_with("/actions/runs") {
                    true => axum::Json(json!({ "total_count": 0, "workflow_runs": [] })),
                    false => axum::Json(json!([])),
                }
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let github = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(axum::serve(listener, app).into_future());

    let tmp = Tmp::new();
    let d = start(&github, &tmp, test_config(&["o/r"])).await;
    tokio::time::timeout(WAIT, slow_started.notified())
        .await
        .expect("no poll started");
    let started = Instant::now();
    // The API grace (300 ms) runs out long before the poll ends; the poll is not cancelled.
    d.stop().await.unwrap();
    let took = started.elapsed();
    assert!(took >= SLOW - Duration::from_millis(200), "{took:?}");
    assert!(
        first.load(Ordering::SeqCst) > 1,
        "the poll did not go on after the slow request"
    );
}
