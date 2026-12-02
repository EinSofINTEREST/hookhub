//! `hookhub daemon`: the only place that assembles store, GitHub source, API server and cleanup.

use std::collections::HashMap;
use std::fs::{DirBuilder, File, OpenOptions, TryLockError};
use std::future::Future;
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::Router;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::Response;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

use crate::api::{self, ApiState, GITHUB_LOGIN_META, InternalError};
use crate::config::{Config, Dirs, Secret};
use crate::delivery::webhook::{self, Schedule, Webhooks};
use crate::source::github::client::{DEFAULT_BASE_URL, GithubClient};
use crate::source::github::poll::GithubPoller;
use crate::source::{PollOutcome, PollStatus, PollTarget, Poller, Polling, Source, SourceCtx};
use crate::store::Store;

/// Env variable holding the GitHub token; wins over `token_file` and `token_command`.
pub const GITHUB_TOKEN_ENV: &str = "HOOKHUB_GITHUB_TOKEN";
/// Env variable with the log filter (`tracing` directives), default `info`.
pub const LOG_ENV: &str = "HOOKHUB_LOG";

const TTL_EVERY: Duration = Duration::from_secs(60);
const PURGE_EVERY: Duration = Duration::from_secs(3600);
/// Safety net: long-polls return on shutdown, so only a stuck request reaches this.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

pub type ShutdownSignal = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Everything `run` needs. `new` gives the production values; tests override the public fields.
pub struct DaemonOptions {
    pub config: Config,
    pub dirs: Dirs,
    pub github_token: Secret,
    /// Resolves when the daemon should stop.
    pub shutdown: ShutdownSignal,
    /// Not a config key: only tests point it at a fake server.
    pub github_base_url: String,
    /// `(min, max)` polling interval, bypassing the config's 5 s floor (tests only).
    pub poll_interval: Option<(Duration, Duration)>,
    /// Period of the TTL expiry task.
    pub ttl_every: Duration,
    /// Receives the bound API address (useful with port 0).
    pub bound: Option<oneshot::Sender<SocketAddr>>,
    /// `daemon.lock` already held by the caller; `None` makes `run` take it.
    pub lock: Option<File>,
    /// How long open API requests may run after the shutdown signal.
    pub shutdown_grace: Duration,
    /// Webhook timeout and retry timing (tests only).
    pub delivery: Schedule,
}

impl DaemonOptions {
    pub fn new(config: Config, dirs: Dirs, github_token: Secret, shutdown: ShutdownSignal) -> Self {
        DaemonOptions {
            config,
            dirs,
            github_token,
            shutdown,
            github_base_url: DEFAULT_BASE_URL.to_owned(),
            poll_interval: None,
            ttl_every: TTL_EVERY,
            bound: None,
            lock: None,
            shutdown_grace: SHUTDOWN_GRACE,
            delivery: Schedule::default(),
        }
    }
}

/// CLI entry: config, lock, token, logging and signals, then [`run`] on a multi-threaded runtime.
pub fn main() -> Result<()> {
    let dirs = Dirs::from_env(|k| std::env::var(k).ok())?;
    let config = Config::load(&dirs)?;
    // Before the token: a running daemon must stop a second one before `token_command` runs.
    let lock = lock_instance(&dirs.state_dir)?;
    let token = github_token(&config, &dirs, |k| std::env::var(k).ok())?;
    init_logging(std::env::var(LOG_ENV).ok().as_deref())?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("cannot start the async runtime")?;
    rt.block_on(async {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).context("cannot listen for SIGTERM")?;
        let mut int = signal(SignalKind::interrupt()).context("cannot listen for SIGINT")?;
        let shutdown = Box::pin(async move {
            tokio::select! {
                _ = term.recv() => info!("SIGTERM received, shutting down"),
                _ = int.recv() => info!("SIGINT received, shutting down"),
            }
        });
        let mut opts = DaemonOptions::new(config, dirs, token, shutdown);
        opts.lock = Some(lock);
        run(opts).await
    })
}

/// Logs go to stderr (journald under systemd). `filter` is `HOOKHUB_LOG`; unset or empty is `info`.
pub fn init_logging(filter: Option<&str>) -> Result<()> {
    let filter = match filter.filter(|f| !f.is_empty()) {
        Some(f) => tracing_subscriber::EnvFilter::try_new(f)
            .map_err(|e| anyhow!("invalid {LOG_ENV} '{f}': {e}"))?,
        None => tracing_subscriber::EnvFilter::new("info"),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(|e| anyhow!("cannot set up logging: {e}"))
}

/// Design §9 order: env, then `github.token_file` (first line), then `github.token_command`
/// (only when configured, run without a shell). The token never appears in an error.
pub fn github_token(
    config: &Config,
    dirs: &Dirs,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Secret> {
    if let Some(t) = env(GITHUB_TOKEN_ENV)
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
    {
        return Ok(Secret::new(t));
    }
    if let Some(p) = &config.github.token_file {
        let path = dirs.expand(p).context("github.token_file")?;
        let bytes = std::fs::read(&path)
            .with_context(|| format!("cannot read GitHub token file {}", path.display()))?;
        // Only the first line is the token; whatever follows need not be text.
        let line = bytes.split(|b| *b == b'\n').next().unwrap_or_default();
        let line = std::str::from_utf8(line)
            .map_err(|_| anyhow!("GitHub token file {} is not UTF-8 text", path.display()))?;
        return first_line(line)
            .with_context(|| format!("GitHub token file {} is empty", path.display()));
    }
    if let Some(cmd) = &config.github.token_command {
        return run_token_command(cmd);
    }
    bail!("no GitHub token: set {GITHUB_TOKEN_ENV}, github.token_file or github.token_command")
}

fn first_line(text: &str) -> Option<Secret> {
    text.lines()
        .next()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(Secret::new)
}

fn run_token_command(cmd: &[String]) -> Result<Secret> {
    let (program, args) = cmd
        .split_first()
        .context("github.token_command must not be empty")?;
    // stderr is inherited so the command's own diagnostics reach the log; stdout is the token.
    let out = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .with_context(|| format!("cannot run github.token_command '{program}'"))?;
    ensure!(
        out.status.success(),
        "github.token_command '{program}' failed ({})",
        out.status
    );
    let text = String::from_utf8(out.stdout)
        .map_err(|_| anyhow!("github.token_command '{program}' printed non-UTF-8 output"))?;
    first_line(&text).with_context(|| format!("github.token_command '{program}' printed nothing"))
}

/// Holds `daemon.lock` in the state directory for as long as the returned file lives.
fn lock_instance(state_dir: &Path) -> Result<File> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(state_dir)
        .with_context(|| format!("cannot create state directory {}", state_dir.display()))?;
    let path = state_dir.join("daemon.lock");
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("cannot open lock file {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => bail!(
            "another hookhub daemon is already running (lock {} is held)",
            path.display()
        ),
        Err(TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("cannot lock {}", path.display()))
        }
    }
}

/// Runs the daemon until `opts.shutdown` resolves or a task fails.
///
/// Startup order: lock → store → GitHub login into `meta` → API token → API bind → source,
/// webhook delivery and cleanup tasks. Shutdown: the source stops after its current poll, webhook
/// workers after their in-flight request, the API finishes open requests, waiting long-polls
/// answering at once (only the API is cut off after the grace).
/// Errors after startup are typed to exit 1; startup errors exit 2.
pub async fn run(opts: DaemonOptions) -> Result<()> {
    let DaemonOptions {
        config,
        dirs,
        github_token,
        shutdown,
        github_base_url,
        poll_interval,
        ttl_every,
        bound,
        lock,
        shutdown_grace,
        delivery,
    } = opts;
    let _lock = match lock {
        Some(held) => held,
        None => lock_instance(&dirs.state_dir)?,
    };

    let db = match &config.store.path {
        Some(p) => dirs.expand(p).context("store.path")?,
        None => dirs.state_dir.join("hookhub.db"),
    };
    let store = Arc::new(Store::open(&db)?);

    // `@me` in filters reads this, so it must be stored before the API accepts subscriptions.
    let client = GithubClient::new(github_base_url, github_token)?;
    let login = match client.current_user().await {
        Ok(login) => {
            store.set_meta(GITHUB_LOGIN_META, &login)?;
            login
        }
        Err(e) => match store.meta(GITHUB_LOGIN_META)? {
            Some(login) => {
                warn!(error = %format!("{e:#}"), login, "cannot read the GitHub token owner; using the login from the last start");
                login
            }
            None => return Err(e.context("cannot read the GitHub token owner (GET /user)")),
        },
    };

    let api_token = api::load_or_create_api_token(&config.api_token_path(&dirs)?)?;
    let notify = Arc::new(Notify::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let state = ApiState::new(
        store.clone(),
        notify.clone(),
        api_token,
        &config.github,
        env!("CARGO_PKG_VERSION"),
    )
    .with_shutdown(stop_rx.clone());
    let lock = state.subscription_lock();
    let (webhooks, manager) = webhook::new(store.clone(), lock.clone(), notify.clone(), delivery)?;
    let state = state.with_webhooks(webhooks.clone());
    let bind = SocketAddr::new(config.api.bind, config.api.port);
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .with_context(|| format!("cannot listen on {bind}"))?;
    let addr = listener
        .local_addr()
        .context("cannot read the API address")?;

    let watched = store.watched_repos(&config.github.repos)?.len();
    info!(
        version = env!("CARGO_PKG_VERSION"),
        state_dir = %dirs.state_dir.display(),
        api = %addr,
        github_login = login,
        watched_repos = watched,
        "hookhub daemon started"
    );
    if let Some(tx) = bound {
        // The receiver may be gone; nobody else needs the address.
        let _ = tx.send(addr);
    }

    let mut tasks: JoinSet<(&'static str, Result<()>)> = JoinSet::new();

    let mut api_stop = stop_rx.clone();
    let app = with_request_log(api::router(state));
    let api_task = tasks.spawn(async move {
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                // An error means the sender is gone, which is a shutdown too.
                let _ = api_stop.wait_for(|stop| *stop).await;
            })
            .await
            .context("API server failed");
        ("api", served)
    });

    let (min, max) = poll_interval.unwrap_or((
        Duration::from_secs(config.github.poll.min_secs.into()),
        Duration::from_secs(config.github.poll.max_secs.into()),
    ));
    let retention = Duration::from_secs(u64::from(config.retention.days) * 86_400);
    let poller = LoggedPoller::new(GithubPoller::new(client).with_seen_retention(retention));
    let source = Polling::new(poller, min, max);
    let ctx = SourceCtx::new(
        store.clone(),
        source.id(),
        config.github.repos.clone(),
        notify,
        stop_rx.clone(),
    );
    tasks.spawn(async move { ("source", source.run(ctx).await) });

    let delivery_stop = stop_rx.clone();
    tasks.spawn(async move { ("delivery", manager.run(delivery_stop).await) });

    let days = config.retention.days;
    let subs = Subscriptions { lock, webhooks };
    tasks.spawn(async move {
        (
            "cleanup",
            cleanup(store, subs, days, ttl_every, stop_rx).await,
        )
    });

    // A task that ends before shutdown is a failure, even with `Ok`: the daemon is incomplete.
    let mut result = Ok(());
    tokio::select! {
        () = shutdown => {}
        Some(joined) = tasks.join_next() => {
            result = Err(match task_result(joined) {
                Err(e) => e,
                Ok(name) => anyhow!("{name} task stopped unexpectedly"),
            });
        }
    }
    // The receivers outlive this send: every task holds one.
    let _ = stop_tx.send(true);
    // The source and cleanup finish their current work; only API requests are cut off.
    let grace = tokio::time::sleep(shutdown_grace);
    tokio::pin!(grace);
    let mut api_aborted = false;
    loop {
        tokio::select! {
            joined = tasks.join_next() => match joined {
                None => break,
                Some(Err(e)) if api_aborted && e.is_cancelled() => {}
                Some(joined) => {
                    if let Err(e) = task_result(joined) {
                        error!(error = %format!("{e:#}"), "task failed during shutdown");
                        if result.is_ok() {
                            result = Err(e);
                        }
                    }
                }
            },
            () = &mut grace, if !api_aborted => {
                warn!(
                    grace_secs = shutdown_grace.as_secs_f64(),
                    "open requests did not finish in time; closing them"
                );
                api_task.abort();
                api_aborted = true;
            }
        }
    }
    match &result {
        Ok(()) => info!("hookhub daemon stopped"),
        Err(e) => error!(error = %format!("{e:#}"), "hookhub daemon stopped on error"),
    }
    result.map_err(runtime_failure)
}

/// Startup errors keep the default exit code 2 (configuration, lock, bind, token owner); a
/// failure after startup exits 1, like any other general failure of the CLI.
fn runtime_failure(e: anyhow::Error) -> anyhow::Error {
    crate::client::Error::Failed(format!("{e:#}")).into()
}

/// Name of a task that ended fine, or its error (a panic or cancellation included).
fn task_result(
    joined: Result<(&'static str, Result<()>), tokio::task::JoinError>,
) -> Result<&'static str> {
    match joined {
        Ok((name, Ok(()))) => Ok(name),
        Ok((name, Err(e))) => Err(e.context(format!("{name} task failed"))),
        Err(e) => Err(anyhow::Error::new(e).context("daemon task panicked or was cancelled")),
    }
}

/// What TTL expiry needs to change subscriptions like the API does.
struct Subscriptions {
    lock: Arc<Mutex<()>>,
    webhooks: Webhooks,
}

/// TTL expiry every `ttl_every` and retention purge every hour, both also right at startup.
/// A store error ends the task (and so the daemon): systemd restarts it.
async fn cleanup(
    store: Arc<Store>,
    subs: Subscriptions,
    retention_days: u32,
    ttl_every: Duration,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let mut ttl = tokio::time::interval(ttl_every);
    let mut purge = tokio::time::interval(PURGE_EVERY);
    for tick in [&mut ttl, &mut purge] {
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    }
    loop {
        tokio::select! {
            _ = ttl.tick() => {
                let (s, lock) = (store.clone(), subs.lock.clone());
                // Under the subscription lock: a webhook worker writing for an expiring
                // subscription would otherwise hit its deleted row.
                let names = tokio::task::spawn_blocking(move || {
                    let _guard = lock
                        .lock()
                        .map_err(|_| anyhow!("subscription lock poisoned by an earlier panic"))?;
                    s.expire_subscriptions()
                })
                .await
                .context("store task failed")??;
                if names.is_empty() {
                    debug!("no expired subscriptions");
                } else {
                    info!(subscriptions = ?names, "expired subscriptions deleted");
                    subs.webhooks.subscriptions_changed();
                }
            }
            _ = purge.tick() => {
                let s = store.clone();
                let stats = tokio::task::spawn_blocking(move || s.purge_expired(retention_days))
                    .await
                    .context("store task failed")??;
                let total = stats.events + stats.dead_letters + stats.seen;
                if total == 0 {
                    debug!("retention purge deleted nothing");
                } else {
                    info!(
                        events = stats.events,
                        dead_letters = stats.dead_letters,
                        seen = stats.seen,
                        "retention purge"
                    );
                }
            }
            // Only `true` is ever sent; an error means the sender is gone, a shutdown too.
            _ = stop.changed() => return Ok(()),
        }
    }
}

/// Logs method, path (no query) and status of every request, and the cause of every 500.
/// Headers and bodies are never logged.
pub fn with_request_log(router: Router) -> Router {
    router.layer(middleware::from_fn(log_request))
}

async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let resp = next.run(req).await;
    let status = resp.status();
    if status == StatusCode::INTERNAL_SERVER_ERROR {
        let cause = resp
            .extensions()
            .get::<InternalError>()
            .map_or_else(|| "unknown".to_owned(), |e| format!("{:#}", e.0));
        error!(%method, path, status = status.as_u16(), error = cause, "API request failed");
    } else {
        debug!(%method, path, status = status.as_u16(), "API request");
    }
    resp
}

/// Wraps a poller to log its failures. A target's problem is logged when it appears or changes,
/// not on every poll, so a persistent one cannot flood the log.
pub struct LoggedPoller<P> {
    inner: P,
    last: HashMap<PollTarget, String>,
}

impl<P> LoggedPoller<P> {
    pub fn new(inner: P) -> Self {
        LoggedPoller {
            inner,
            last: HashMap::new(),
        }
    }

    fn report(&mut self, target: &PollTarget, problem: Option<String>) {
        match problem {
            Some(p) => {
                if self.last.get(target) != Some(&p) {
                    warn!(target = ?target, problem = p, "poll problem");
                    self.last.insert(target.clone(), p);
                }
            }
            None => {
                if self.last.remove(target).is_some() {
                    info!(target = ?target, "poll recovered");
                }
            }
        }
    }
}

/// One line describing what went wrong in a poll, or `None` for a clean one.
fn poll_problem(result: &Result<PollOutcome>) -> Option<String> {
    let o = match result {
        Ok(o) => o,
        Err(e) => return Some(format!("error: {e:#}")),
    };
    let mut parts = Vec::new();
    match o.status {
        PollStatus::RateLimited(wait) => {
            parts.push(format!("rate limited, waiting {}s", wait.as_secs()));
        }
        PollStatus::Unreadable => parts.push("token cannot read this target".to_owned()),
        PollStatus::Changed | PollStatus::Unchanged => {}
    }
    if let Some(w) = &o.warning {
        parts.push(format!("warning: {w}"));
    }
    if o.skipped > 0 {
        parts.push(format!("{} malformed items skipped", o.skipped));
    }
    if o.truncated > 0 {
        parts.push(format!("{} endpoints stopped at the page cap", o.truncated));
    }
    (!parts.is_empty()).then(|| parts.join("; "))
}

impl<P: Poller> Poller for LoggedPoller<P> {
    fn id(&self) -> &str {
        self.inner.id()
    }

    async fn targets(&self, ctx: &SourceCtx) -> Result<Vec<(PollTarget, Option<Duration>)>> {
        let targets = self.inner.targets(ctx).await;
        if let Err(e) = &targets {
            warn!(error = %format!("{e:#}"), "cannot list poll targets");
        }
        targets
    }

    async fn poll(&mut self, target: &PollTarget, ctx: &SourceCtx) -> Result<PollOutcome> {
        let result = self.inner.poll(target, ctx).await;
        if let Ok(o) = &result
            && o.status == PollStatus::Changed
        {
            debug!(target = ?target, "new events");
        }
        self.report(target, poll_problem(&result));
        result
    }

    async fn forget(&mut self, target: &PollTarget, ctx: &SourceCtx) -> Result<()> {
        let result = self.inner.forget(target, ctx).await;
        match &result {
            Ok(()) => {
                self.last.remove(target);
                debug!(target = ?target, "stopped polling");
            }
            Err(e) => warn!(target = ?target, error = %format!("{e:#}"), "cannot forget target"),
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dirs(home: &Path) -> Dirs {
        Dirs {
            config_file: home.join("config.toml"),
            config_explicit: false,
            state_dir: home.join("state"),
            home: Some(home.to_owned()),
        }
    }

    fn config(toml_text: &str) -> Config {
        toml::from_str(toml_text).unwrap()
    }

    fn token(cfg: &Config, env: Option<&str>) -> Result<String> {
        let d = dirs(Path::new("/nonexistent-home"));
        github_token(cfg, &d, |k| {
            (k == GITHUB_TOKEN_ENV)
                .then(|| env.map(str::to_owned))
                .flatten()
        })
        .map(|s| s.expose().to_owned())
    }

    #[test]
    fn env_wins_then_command_and_nothing_is_an_error() {
        let cmd = config(
            r#"[github]
token_command = ["printf", "%s", "from-cmd"]"#,
        );
        assert_eq!(token(&cmd, Some(" from-env\n")).unwrap(), "from-env");
        assert_eq!(token(&cmd, Some("")).unwrap(), "from-cmd");
        let err = token(&Config::default(), None).unwrap_err().to_string();
        assert!(err.contains("no GitHub token"), "{err}");
    }

    #[test]
    fn token_file_first_line() {
        let dir = std::env::temp_dir().join(format!("hookhub-daemon-tok-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t");
        std::fs::write(&path, "ghp_file\nsecond\n").unwrap();
        let cfg = config(&format!("[github]\ntoken_file = \"{}\"", path.display()));
        assert_eq!(token(&cfg, None).unwrap(), "ghp_file");
        std::fs::write(&path, "\n").unwrap();
        assert!(token(&cfg, None).unwrap_err().to_string().contains("empty"));
        std::fs::write(&path, b"ghp_bytes\n\xff\xfe\n").unwrap();
        assert_eq!(token(&cfg, None).unwrap(), "ghp_bytes");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn token_command_gets_its_arguments_verbatim_without_a_shell() {
        let words = |w: &[&str]| w.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // A shell would split this at ';' and run `echo`; printf receives it as one argument.
        let t = run_token_command(&words(&["printf", "%s", "a b; echo $HOME"])).unwrap();
        assert_eq!(t.expose(), "a b; echo $HOME");
        let t = run_token_command(&words(&["/bin/sh", "-c", "printf 'tok\\nrest'"])).unwrap();
        assert_eq!(t.expose(), "tok");
        for bad in [&["false"][..], &["true"], &["/nonexistent/hookhub-cmd"]] {
            assert!(run_token_command(&words(bad)).is_err(), "{bad:?}");
        }
        let err = run_token_command(&words(&["/bin/sh", "-c", "printf secret; exit 3"]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed") && !err.contains("secret"), "{err}");
    }

    #[test]
    fn second_lock_is_refused() {
        let dir = std::env::temp_dir().join(format!("hookhub-daemon-lock-{}", std::process::id()));
        let held = lock_instance(&dir).unwrap();
        let err = lock_instance(&dir).unwrap_err().to_string();
        assert!(err.contains("already running"), "{err}");
        drop(held);
        lock_instance(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn poll_problems_are_summarised() {
        let ok = |status| PollOutcome {
            status,
            rate: None,
            skipped: 0,
            truncated: 0,
            pin_min: false,
            cap: None,
            wake: Vec::new(),
            warning: None,
        };
        assert_eq!(poll_problem(&Ok(ok(PollStatus::Changed))), None);
        assert_eq!(
            poll_problem(&Ok(ok(PollStatus::RateLimited(Duration::from_secs(7))))).unwrap(),
            "rate limited, waiting 7s"
        );
        let mixed = PollOutcome {
            skipped: 2,
            truncated: 1,
            warning: Some("w".into()),
            ..ok(PollStatus::Unreadable)
        };
        assert_eq!(
            poll_problem(&Ok(mixed)).unwrap(),
            "token cannot read this target; warning: w; 2 malformed items skipped; 1 endpoints stopped at the page cap"
        );
        assert_eq!(poll_problem(&Err(anyhow!("boom"))).unwrap(), "error: boom");
    }

    #[test]
    fn failures_after_startup_exit_one() {
        let e = runtime_failure(anyhow!("inner").context("source task failed"));
        let typed = e.downcast_ref::<crate::client::Error>().unwrap();
        assert_eq!(typed.exit_code(), 1);
        assert_eq!(e.to_string(), "source task failed: inner");
    }

    #[test]
    fn repeated_problem_is_reported_once() {
        let mut p = LoggedPoller::new(());
        let t = PollTarget::Repo("o/r".into());
        p.report(&t, Some("x".into()));
        p.report(&t, Some("x".into()));
        assert_eq!(p.last.get(&t).map(String::as_str), Some("x"));
        p.report(&t, None);
        assert!(p.last.is_empty());
    }
}
