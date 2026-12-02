//! The built `hookhub` binary against a real API server running in this test process.

use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
use hookhub::api::{ApiState, router};
use hookhub::config::{Github, Secret};
use hookhub::event::{Actor, NewEvent};
use hookhub::store::{Batch, NewSubscription, Store};
use serde_json::{Value, json};
use tokio::runtime::Runtime;
use tokio::sync::Notify;

const TOKEN: &str = "cli-test-token-0123456789";
const BIN: &str = env!("CARGO_BIN_EXE_hookhub");
const WAIT: Duration = Duration::from_secs(10);

static N: AtomicU32 = AtomicU32::new(0);

/// An API server on its own runtime, so stopping it drops every open connection at once.
struct Server {
    rt: Option<Runtime>,
    addr: SocketAddr,
    store: Arc<Store>,
    notify: Arc<Notify>,
    version: &'static str,
    /// Request URIs in arrival order.
    log: Arc<Mutex<Vec<String>>>,
    /// While set, requests whose URI contains it wait before reaching the handler.
    hold: Arc<Mutex<Option<&'static str>>>,
    /// Requests whose URI contains it get a 404 without reaching the handler.
    fake_404: Arc<Mutex<Option<&'static str>>>,
    scan_limit: usize,
}

impl Server {
    fn new() -> Self {
        Self::with_version("9.9.9")
    }

    fn with_version(version: &'static str) -> Self {
        Self::with(version, hookhub::api::SCAN_LIMIT)
    }

    fn with(version: &'static str, scan_limit: usize) -> Self {
        let mut s = Server {
            rt: None,
            addr: "127.0.0.1:0".parse().unwrap(),
            store: Arc::new(Store::open_in_memory().unwrap()),
            notify: Arc::new(Notify::new()),
            version,
            log: Arc::default(),
            hold: Arc::default(),
            fake_404: Arc::default(),
            scan_limit,
        };
        s.start();
        s
    }

    fn start(&mut self) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let state = ApiState::new(
            self.store.clone(),
            self.notify.clone(),
            Secret::new(TOKEN),
            &Github::default(),
            self.version,
        )
        .with_scan_limit(self.scan_limit);
        let (log, hold, fake) = (self.log.clone(), self.hold.clone(), self.fake_404.clone());
        let app = router(state).layer(middleware::from_fn(move |req: Request, next: Next| {
            let (log, hold, fake) = (log.clone(), hold.clone(), fake.clone());
            async move {
                let uri = req.uri().to_string();
                log.lock().unwrap().push(uri.clone());
                while hold.lock().unwrap().is_some_and(|h| uri.contains(h)) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if fake.lock().unwrap().is_some_and(|f| uri.contains(f)) {
                    let body = json!({ "error": { "code": "not_found", "message": "faked" } });
                    return (StatusCode::NOT_FOUND, axum::Json(body)).into_response();
                }
                next.run(req).await
            }
        }));
        let addr = self.addr;
        let listener = rt.block_on(async {
            // The old listener of a restart may take a moment to go away.
            for _ in 0..100 {
                if let Ok(l) = tokio::net::TcpListener::bind(addr).await {
                    return l;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("cannot bind {addr}");
        });
        self.addr = listener.local_addr().unwrap();
        rt.spawn(async move { axum::serve(listener, app).await });
        self.rt = Some(rt);
    }

    fn stop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn subscribe(&self, name: &str, sink: Value) {
        self.store
            .create_subscription(&NewSubscription {
                name: name.into(),
                filter: hookhub::event::Filter::default(),
                sink,
                ttl_secs: None,
            })
            .unwrap();
    }

    fn commit(&self, keys: &[&str]) {
        self.commit_events(keys.iter().map(|k| event(k)).collect());
    }

    fn commit_events(&self, events: Vec<NewEvent>) {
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

    fn set_hold(&self, h: Option<&'static str>) {
        *self.hold.lock().unwrap() = h;
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    /// Waits until `n` logged requests satisfy `pred`.
    fn wait_for(&self, n: usize, pred: impl Fn(&str) -> bool) {
        let start = Instant::now();
        while self.log().iter().filter(|u| pred(u)).count() < n {
            assert!(start.elapsed() < WAIT, "timed out; log: {:?}", self.log());
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn event(key: &str) -> NewEvent {
    NewEvent {
        dedup_key: key.into(),
        source: "github".into(),
        kind: "github.pull_request_review.submitted".into(),
        resource: "github/o/r/pr/12".into(),
        actor: Some(Actor {
            login: "alice".into(),
            r#type: "User".into(),
            association: Some("MEMBER".into()),
        }),
        occurred_at: "2026-12-02T09:10:11Z".into(),
        summary: "s".into(),
        url: None,
        data: json!({ "state": "APPROVED", "body": format!("looks\ngood {key}") }),
        raw: None,
    }
}

/// Drops what the developer's shell may export that could point a child at a real daemon, another
/// config or a proxy; the test then sets only what it needs.
fn isolate(c: &mut Command) {
    for (k, _) in std::env::vars_os() {
        let k = k.to_string_lossy().into_owned();
        if k.starts_with("HOOKHUB_") || k.to_ascii_lowercase().ends_with("_proxy") {
            c.env_remove(k);
        }
    }
}

/// A scratch HOME with an API token file; env reaches only the children it starts.
struct Env {
    dir: PathBuf,
    url: String,
}

impl Env {
    fn new(url: String) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "hookhub-cli-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let env = Env { dir, url };
        env.write_token(TOKEN, 0o600);
        env
    }

    fn write_token(&self, token: &str, mode: u32) {
        let path = self.dir.join("token");
        std::fs::write(&path, format!("{token}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(BIN);
        isolate(&mut c);
        c.args(args)
            .current_dir(&self.dir)
            .env("HOME", &self.dir)
            .env("XDG_CONFIG_HOME", self.dir.join("config"))
            .env("XDG_STATE_HOME", self.dir.join("state"))
            .env("HOOKHUB_API_URL", &self.url)
            .env("HOOKHUB_API_TOKEN_FILE", self.dir.join("token"));
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn spawn(&self, args: &[&str]) -> Proc {
        let child = self
            .cmd(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Proc(child)
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Killed and reaped on drop so no `tail` outlives its test.
struct Proc(Child);

impl Proc {
    fn lines(&mut self) -> mpsc::Receiver<String> {
        let out = self.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                if tx.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        rx
    }

    fn wait(&mut self) -> Option<i32> {
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status.code();
            }
            assert!(start.elapsed() < WAIT, "child did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn next(rx: &mpsc::Receiver<String>) -> String {
    rx.recv_timeout(WAIT).expect("no line from tail")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[track_caller]
fn assert_exit(o: &Output, code: i32) {
    assert_eq!(o.status.code(), Some(code), "stderr: {}", stderr(o));
}

fn seqs(out: &str) -> Vec<i64> {
    out.lines()
        .map(|l| {
            serde_json::from_str::<Value>(l).unwrap()["seq"]
                .as_i64()
                .unwrap()
        })
        .collect()
}

#[test]
fn unreachable_daemon_exits_three() {
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let env = Env::new(format!("http://{addr}"));
    let want =
        format!("hookhub: daemon not reachable at http://{addr} (is 'hookhub daemon' running?)\n");
    for args in [&["sub", "ls"][..], &["status"], &["tail", "x", "--once"]] {
        let out = env.run(args);
        assert_exit(&out, 3);
        assert_eq!(stderr(&out), want, "{args:?}");
    }
}

#[test]
fn exit_codes_for_auth_api_and_usage_errors() {
    let server = Server::new();
    let env = Env::new(server.url());

    let out = env.run(&["sub", "rm", "nope"]);
    assert_exit(&out, 4);
    assert_eq!(
        stderr(&out),
        "hookhub: subscription 'nope' does not exist\n"
    );
    assert_exit(&env.run(&["show", "999"]), 4);
    assert_exit(&env.run(&["sub", "add", "x", "--stream", "--ttl", "2w"]), 2);
    assert_exit(&env.run(&["sub", "rm", "a/b"]), 2);
    assert_exit(&env.run(&["tail", "x", "--kind", "a"]), 2);
    assert_exit(&env.run(&["dlq", "retry", "x"]), 2);

    let out = env
        .cmd(&["sub", "ls"])
        .env("HOOKHUB_API_URL", "http://192.0.2.1:8790")
        .output()
        .unwrap();
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("loopback"), "{}", stderr(&out));

    env.write_token("wrong", 0o600);
    let out = env.run(&["sub", "ls"]);
    assert_exit(&out, 5);
    assert!(!stderr(&out).contains("wrong"));
    assert_exit(&env.run(&["tail", "x"]), 5);

    env.write_token(TOKEN, 0o644);
    let out = env.run(&["sub", "ls"]);
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("chmod 600"), "{}", stderr(&out));

    std::fs::remove_file(env.dir.join("token")).unwrap();
    let out = env.run(&["sub", "ls"]);
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("start 'hookhub daemon' first"));

    env.write_token(TOKEN, 0o600);
    std::fs::create_dir_all(env.dir.join("config/hookhub")).unwrap();
    std::fs::write(env.dir.join("config/hookhub/config.toml"), "bogus = 1\n").unwrap();
    let out = env.run(&["sub", "ls"]);
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("bogus"));
}

#[test]
fn sub_show_and_status_against_the_server() {
    let server = Server::with_version(env!("CARGO_PKG_VERSION"));
    let env = Env::new(server.url());
    let add = [
        "sub",
        "add",
        "pr",
        "--stream",
        "--resource",
        "github/o/r/pr/12",
        "--kind",
        "github.pull_request_review.*",
        "--ttl",
        "2h",
    ];
    let out = env.run(&add);
    assert_exit(&out, 0);
    let cols: Vec<String> = stdout(&out)
        .trim_end()
        .split('\t')
        .map(String::from)
        .collect();
    assert_eq!(cols.len(), 7, "{cols:?}");
    assert_eq!(cols[..4], ["pr", "stream", "0", "7200"]);
    assert_eq!(cols[5..], ["o/r", "-"]);
    assert_exit(&env.run(&add), 0);
    let mut changed = add.to_vec();
    changed[7] = "github.issue_comment.*";
    let out = env.run(&changed);
    assert_exit(&out, 4);
    assert!(stderr(&out).contains("different definition"));
    changed.push("--replace");
    assert_exit(&env.run(&changed), 0);

    // A relative secret path is sent as an absolute one.
    assert_exit(&env.run(&["secret", "new", "hook.secret"]), 0);
    let out = env.run(&[
        "sub",
        "add",
        "hook",
        "--webhook",
        "http://127.0.0.1:9/h",
        "--secret-file",
        "hook.secret",
        "--resource",
        "github/o/**",
    ]);
    assert_exit(&out, 0);
    assert!(stderr(&out).starts_with("hookhub: warning: resource does not name"));
    let sink = server.store.subscription("hook").unwrap().unwrap().sink;
    assert_eq!(
        sink["secret_file"],
        json!(env.dir.join("hook.secret").display().to_string())
    );

    let ls = stdout(&env.run(&["sub", "ls"]));
    let names: Vec<&str> = ls.lines().map(|l| l.split('\t').next().unwrap()).collect();
    assert_eq!(names, ["hook", "pr"]);
    assert!(ls.contains("hook\twebhook\t"));
    assert_exit(&env.run(&["sub", "rm", "pr"]), 0);
    assert_exit(&env.run(&["sub", "rm", "hook"]), 0);
    let out = env.run(&["sub", "ls"]);
    assert_exit(&out, 0);
    assert_eq!(stdout(&out), "");

    server.commit(&["e1"]);
    let out = env.run(&["show", "1"]);
    assert_exit(&out, 0);
    let shown: Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(shown["seq"], 1);
    assert!(stdout(&out).contains("\n  \"seq\": 1"), "not pretty");
    let id = shown["id"].as_str().unwrap();
    let raw: Value = serde_json::from_slice(&env.run(&["show", id, "--raw"]).stdout).unwrap();
    assert_eq!(raw["seq"], 1);
    assert!(raw.get("raw").is_some());

    let out = env.run(&["status"]);
    assert_exit(&out, 0);
    assert_eq!(stderr(&out), "");
    let status: Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(status["max_seq"], 1);

    let old = Server::new();
    let out = Env::new(old.url()).run(&["status"]);
    assert_exit(&out, 0);
    assert!(stderr(&out).contains("daemon version 9.9.9 differs"));
}

#[test]
fn tail_once_prints_backlog_then_acks() {
    let server = Server::new();
    let env = Env::new(server.url());
    server.subscribe("t", json!({ "type": "stream" }));
    server.commit(&["e1", "e2", "e3"]);

    let out = env.run(&["tail", "t", "--once"]);
    assert_exit(&out, 0);
    assert_eq!(seqs(&stdout(&out)), [1, 2, 3]);
    assert_eq!(server.cursor("t"), 3);
    let log = server.log();
    assert!(!log[0].contains("after="), "{log:?}");
    assert!(
        log.last().unwrap().ends_with("after=3&wait=0&limit=0"),
        "{log:?}"
    );

    let before = server.log().len();
    let out = env.run(&["tail", "t", "--once", "--format", "line"]);
    assert_exit(&out, 0);
    assert_eq!(stdout(&out), "");
    // Nothing printed, so nothing to ack.
    assert!(server.log()[before..].iter().all(|u| !u.contains("after=")));

    server.commit(&["e4"]);
    let out = env.run(&["tail", "t", "--once", "--format", "line"]);
    assert_eq!(
        stdout(&out),
        "#4 github.pull_request_review.submitted o/r#12 alice(MEMBER) APPROVED: looks good e4\n"
    );
}

#[test]
fn tail_prints_before_it_acks() {
    let server = Server::new();
    let env = Env::new(server.url());
    server.subscribe("t", json!({ "type": "stream" }));
    server.commit(&["e1"]);
    server.set_hold(Some("after="));

    let mut tail = env.spawn(&["tail", "t"]);
    let lines = tail.lines();
    server.wait_for(1, |u| u.contains("after=1"));
    // The ack is still held, so the line can only be there if it was flushed before the ack left.
    assert_eq!(seqs(&next(&lines)), [1]);
    assert_eq!(server.cursor("t"), 0);
    drop(tail);
    server.set_hold(None);
}

#[test]
fn tail_with_closed_stdout_does_not_ack() {
    let server = Server::new();
    let env = Env::new(server.url());
    server.subscribe("t", json!({ "type": "stream" }));

    let mut tail = env.spawn(&["tail", "t"]);
    server.wait_for(1, |u| u.contains("/events?"));
    drop(tail.0.stdout.take());
    server.commit(&["e1"]);
    assert_eq!(tail.wait(), Some(0));
    assert!(server.log().iter().all(|u| !u.contains("after=")));
    assert_eq!(server.cursor("t"), 0);

    let out = env.run(&["tail", "t", "--once"]);
    assert_eq!(seqs(&stdout(&out)), [1]);
}

#[test]
fn tail_survives_a_daemon_restart() {
    let mut server = Server::new();
    let env = Env::new(server.url());
    server.subscribe("t", json!({ "type": "stream" }));

    let mut tail = env.spawn(&["tail", "t", "--format", "line", "--unreachable-after", "1"]);
    let lines = tail.lines();
    server.wait_for(1, |u| u.contains("/events?"));
    server.commit(&["e1"]);
    assert!(next(&lines).starts_with("#1 "));

    server.stop();
    let down = next(&lines);
    let url = server.url();
    assert!(
        down.starts_with("hookhub-status daemon-unreachable since=20")
            && down.ends_with(&format!("Z url={url}")),
        "{down}"
    );
    server.start();
    assert_eq!(server.url(), url);
    server.commit(&["e2"]);
    assert_eq!(next(&lines), "hookhub-status daemon-reachable");
    assert!(next(&lines).starts_with("#2 "));
    assert_eq!(tail.0.try_wait().unwrap(), None, "tail exited");
}

#[test]
fn tail_create_is_idempotent_and_recreates() {
    let server = Server::new();
    let env = Env::new(server.url());
    let create = ["tail", "c", "--create", "--kind", "github.*", "--once"];
    assert_exit(&env.run(&create), 0);
    assert_exit(&env.run(&create), 0);
    let filter = server.store.subscription("c").unwrap().unwrap().filter;
    assert_eq!(filter.kinds, ["github.*"]);
    let mut other = create.to_vec();
    other[4] = "other.*";
    let out = env.run(&other);
    assert_exit(&out, 4);
    assert!(stderr(&out).contains("different definition"));

    assert_exit(&env.run(&["tail", "nope", "--once"]), 4);
    server.subscribe(
        "hook",
        json!({ "type": "webhook", "url": "http://127.0.0.1:9", "secret_file": "/x" }),
    );
    let out = env.run(&["tail", "hook"]);
    assert_exit(&out, 4);
    assert!(stderr(&out).contains("not a stream subscription"));

    // Deleted under a running tail that has polled successfully before (as TTL expiry does): it is
    // created again and tail goes on.
    let mut tail = env.spawn(&["tail", "r", "--create"]);
    let lines = tail.lines();
    let put = |u: &str| u == "/v1/subscriptions/r";
    let events = |u: &str| u.starts_with("/v1/subscriptions/r/events");
    server.wait_for(1, events);
    server.commit(&["e1"]);
    assert_eq!(seqs(&next(&lines)), [1]);
    server.wait_for(2, events);
    server.store.delete_subscription("r").unwrap();
    server.notify.notify_waiters();
    server.wait_for(2, put);
    server.wait_for(3, events);
    server.commit(&["e2"]);
    assert_eq!(seqs(&next(&lines)), [2]);
}

#[test]
fn secret_new_writes_a_private_file_once() {
    let env = Env::new("http://127.0.0.1:1".into());
    let path = env.dir.join("s.secret");
    let p = path.to_str().unwrap();
    let out = env.run(&["secret", "new", p]);
    assert_exit(&out, 0);
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!stdout(&out).contains(text.trim()) && !stderr(&out).contains("whsec_"));
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let key = text
        .strip_suffix('\n')
        .unwrap()
        .strip_prefix("whsec_")
        .unwrap();
    assert_eq!(hookhub::base64::decode(key).unwrap().len(), 32);

    let out = env.run(&["secret", "new", p]);
    assert_exit(&out, 2);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
}

#[test]
fn closed_stdout_is_a_quiet_success() {
    let server = Server::new();
    let env = Env::new(server.url());
    server.subscribe("a", json!({ "type": "stream" }));
    // Held until the pipe is closed, so the child is sure to write into a closed pipe.
    server.set_hold(Some("/v1/subscriptions"));
    let mut ls = env.spawn(&["sub", "ls"]);
    server.wait_for(1, |u| u == "/v1/subscriptions");
    drop(ls.0.stdout.take());
    server.set_hold(None);
    assert_eq!(ls.wait(), Some(0));
    let mut err = String::new();
    ls.0.stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert_eq!(err, "");
}

#[test]
fn cli_ignores_the_daemons_github_token_file() {
    let server = Server::new();
    let env = Env::new(server.url());
    let dir = env.dir.join("config/hookhub");
    std::fs::create_dir_all(&dir).unwrap();
    let absent = env.dir.join("absent-gh-token");
    std::fs::write(
        dir.join("config.toml"),
        format!("[github]\ntoken_file = \"{}\"\n", absent.display()),
    )
    .unwrap();
    let out = env.run(&["daemon", "--check-config"]);
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("does not exist"), "{}", stderr(&out));
    assert_exit(&env.run(&["sub", "ls"]), 0);
}

#[test]
fn proxy_settings_never_see_the_token() {
    let server = Server::new();
    let env = Env::new(server.url());
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let p = format!("http://{}", proxy.local_addr().unwrap());
    let mut cmd = env.cmd(&["status"]);
    for k in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
        cmd.env(k, &p);
    }
    let out = cmd.output().unwrap();
    assert_exit(&out, 0);
    assert!(server.log().iter().any(|u| u == "/v1/status"));
    let accepted = proxy.accept();
    assert!(
        matches!(&accepted, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "the proxy got a connection: {accepted:?}"
    );
}

#[test]
fn tail_create_stops_when_a_fresh_subscription_is_missing() {
    let server = Server::new();
    let env = Env::new(server.url());
    *server.fake_404.lock().unwrap() = Some("/events");
    for args in [
        &["tail", "c", "--create"][..],
        &["tail", "c", "--create", "--once"],
    ] {
        let before = server.log().len();
        // Spawned with a bounded wait so a regression into a busy loop fails instead of hanging.
        let mut tail = env.spawn(args);
        assert_eq!(tail.wait(), Some(4));
        let mut err = String::new();
        tail.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut err)
            .unwrap();
        assert!(err.ends_with("hookhub: faked\n"), "{err}");
        // One PUT and the GET that 404s; a loop would have sent hundreds.
        assert_eq!(server.log().len() - before, 2, "{:?}", server.log());
    }
}

#[test]
fn tail_once_reads_past_the_servers_scan_limit() {
    let server = Server::with("9.9.9", 3);
    let env = Env::new(server.url());
    server.subscribe("t", json!({ "type": "stream" }));
    let mut events: Vec<NewEvent> = (0..10)
        .map(|i| {
            let mut e = event(&format!("outsider{i}"));
            e.actor.as_mut().unwrap().association = Some("NONE".into());
            e
        })
        .collect();
    events.push(event("member"));
    server.commit_events(events);

    let out = env.run(&["tail", "t", "--once"]);
    assert_exit(&out, 0);
    assert_eq!(seqs(&stdout(&out)), [11]);
    assert_eq!(server.cursor("t"), 11);
}

#[test]
fn explicit_config_path_must_exist() {
    let server = Server::new();
    let env = Env::new(server.url());
    let out = env
        .cmd(&["sub", "ls"])
        .env("HOOKHUB_CONFIG", env.dir.join("no-such.toml"))
        .output()
        .unwrap();
    assert_exit(&out, 2);
    assert!(stderr(&out).contains("cannot read config file"));
    // No file at the default path: the defaults apply and the env URL is used.
    assert_exit(&env.run(&["sub", "ls"]), 0);
}

#[test]
fn closed_stderr_keeps_the_exit_code() {
    let server = Server::new();
    let env = Env::new(server.url());
    // Held until stderr is closed, so the error message is sure to hit a closed pipe.
    server.set_hold(Some("/v1/subscriptions/nope"));
    let mut rm = env.spawn(&["sub", "rm", "nope"]);
    server.wait_for(1, |u| u == "/v1/subscriptions/nope");
    drop(rm.0.stderr.take());
    server.set_hold(None);
    assert_eq!(rm.wait(), Some(4));
}

#[test]
fn allow_bot_without_config_warns() {
    let server = Server::new();
    let env = Env::new(server.url());
    let out = env.run(&["sub", "add", "b", "--stream", "--allow-bot", "x[bot]"]);
    assert_exit(&out, 0);
    assert!(stderr(&out).contains("no config file found; --allow-bot replaces"));
    let out = env.run(&[
        "sub",
        "add",
        "c",
        "--stream",
        "--allow-bot",
        "x[bot]",
        "--no-default-bots",
    ]);
    assert_exit(&out, 0);
    assert!(!stderr(&out).contains("no config file"));
}
