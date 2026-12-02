//! Webhook delivery (design §6): one worker task per webhook subscription posts matching events
//! in `seq` order with Standard Webhooks signatures, retries with backoff and moves exhausted
//! events to dead letters. A [`Manager`] keeps the workers in line with the stored subscriptions.
//!
//! Locking: scans (filter decision plus the cursor move past filtered-out events) and every write
//! after an attempt run under the API's subscription lock, the same one subscription changes,
//! acks and long-poll scans take. No lock is held while a request is in flight; the write after it
//! re-reads the subscription and records nothing if its definition changed meanwhile.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::header::{CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use serde::Deserialize;
use serde_json::Value;
use sha2::Sha256;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::{AbortHandle, JoinError, JoinSet};
use tracing::{debug, info, warn};

use crate::api::{GITHUB_LOGIN_META, SCAN_LIMIT};
use crate::event::Event;
use crate::store::{DeadLetter, Store, Subscription};

const SCAN_BATCH: usize = 500;

/// Retry timing. `Default` is the design's schedule; only tests change it (not a config key).
#[derive(Debug, Clone, Copy)]
pub struct Schedule {
    /// Whole-request timeout of one attempt.
    pub timeout: Duration,
    /// Wait after the first failed attempt; doubles after each further one.
    pub base_delay: Duration,
    /// Upper bound of any wait, `Retry-After` included.
    pub max_delay: Duration,
    /// Attempts per event before it becomes a dead letter.
    pub max_attempts: u32,
}

impl Default for Schedule {
    fn default() -> Self {
        Schedule {
            timeout: Duration::from_secs(10),
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(300),
            max_attempts: 8,
        }
    }
}

impl Schedule {
    /// Wait after the `attempts`-th failed attempt of an event.
    fn delay(&self, attempts: u32, retry_after: Option<Duration>) -> Duration {
        let doubled = self
            .base_delay
            .saturating_mul(2u32.saturating_pow(attempts.saturating_sub(1)));
        retry_after.unwrap_or(doubled).min(self.max_delay)
    }
}

/// Standard Webhooks `webhook-signature` value. `secret` is the secret file's text
/// (`whsec_` + base64 key); the error never contains it.
pub fn sign(secret: &str, id: &str, timestamp: u64, body: &[u8]) -> Result<String> {
    let key = secret_key(secret).ok_or_else(|| anyhow!("invalid webhook secret"))?;
    Ok(signature(&key, id, timestamp, body))
}

fn secret_key(text: &str) -> Option<Vec<u8>> {
    let b64 = text.trim().strip_prefix("whsec_")?;
    crate::base64::decode(b64).ok().filter(|k| !k.is_empty())
}

fn signature(key: &[u8], id: &str, timestamp: u64, body: &[u8]) -> String {
    // HMAC accepts keys of any length.
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(format!("{id}.{timestamp}.").as_bytes());
    mac.update(body);
    format!("v1,{}", crate::base64::encode(&mac.finalize().into_bytes()))
}

#[derive(Debug, Deserialize)]
struct Target {
    url: String,
    secret_file: String,
}

/// The webhook part of a stored sink; `None` for any other sink.
fn target(sink: &Value) -> Option<Target> {
    if sink.get("type").and_then(Value::as_str) != Some("webhook") {
        return None;
    }
    serde_json::from_value(sink.clone()).ok()
}

/// Only the host is ever logged: the path or query of a webhook URL may carry a token.
fn host(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_else(|| "-".to_owned())
}

/// What a worker delivers with; a change of any of these restarts it.
fn same_definition(a: &Subscription, b: &Subscription) -> bool {
    a.id == b.id && a.sink == b.sink && a.filter == b.filter
}

/// Why an attempt failed. `reason` is short, without URL or secret, and goes into `last_error`
/// and dead letters.
#[derive(Debug, PartialEq)]
struct Failure {
    reason: String,
    retry: bool,
    retry_after: Option<Duration>,
}

impl Failure {
    fn retry(reason: &str) -> Self {
        Failure {
            reason: reason.to_owned(),
            retry: true,
            retry_after: None,
        }
    }
}

/// 2xx succeeds; 408, 429, 3xx (never followed) and 5xx are retried; any other 4xx is final.
fn classify(status: u16, retry_after: Option<Duration>) -> Result<(), Failure> {
    let reason = format!("HTTP {status}");
    match status {
        200..=299 => Ok(()),
        408 | 429 => Err(Failure {
            reason,
            retry: true,
            retry_after,
        }),
        400..=499 => Err(Failure {
            reason,
            retry: false,
            retry_after: None,
        }),
        _ => Err(Failure {
            reason,
            retry: true,
            retry_after,
        }),
    }
}

/// Only whole seconds; the HTTP-date form is ignored.
fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let secs = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(Duration::from_secs(secs))
}

fn read_key(path: &Path) -> Result<Vec<u8>, Failure> {
    let text =
        std::fs::read_to_string(path).map_err(|_| Failure::retry("cannot read secret file"))?;
    secret_key(&text).ok_or_else(|| Failure::retry("invalid secret file"))
}

fn lock(m: &Mutex<()>) -> Result<MutexGuard<'_, ()>> {
    m.lock()
        .map_err(|_| anyhow!("subscription lock poisoned by an earlier panic"))
}

async fn blocking<T, F>(f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .context("store task failed")?
}

fn is_stopping(stop: &watch::Receiver<bool>) -> bool {
    // A closed channel can never say `true` any more: treat it as a stop too.
    stop.has_changed().is_err() || *stop.borrow()
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    // `wait_for` sees the current value first; an error means the sender is gone.
    let _ = stop.wait_for(|s| *s).await;
}

struct Shared {
    store: Arc<Store>,
    lock: Arc<Mutex<()>>,
    events: Arc<Notify>,
    http: reqwest::Client,
    schedule: Schedule,
    changed: Notify,
    retries: mpsc::UnboundedSender<Vec<i64>>,
}

/// Handle for the API and the cleanup task. Cheap to clone.
#[derive(Clone)]
pub struct Webhooks {
    shared: Arc<Shared>,
}

/// Owns the workers; [`Manager::run`] is the daemon's delivery task.
pub struct Manager {
    shared: Arc<Shared>,
    retries: mpsc::UnboundedReceiver<Vec<i64>>,
}

/// `lock` is the API's subscription lock; `events` is woken after every commit of new events.
pub fn new(
    store: Arc<Store>,
    lock: Arc<Mutex<()>>,
    events: Arc<Notify>,
    schedule: Schedule,
) -> Result<(Webhooks, Manager)> {
    let http = reqwest::Client::builder()
        .timeout(schedule.timeout)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("hookhub/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("cannot build the webhook HTTP client")?;
    let (tx, rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        store,
        lock,
        events,
        http,
        schedule,
        changed: Notify::new(),
        retries: tx,
    });
    Ok((
        Webhooks {
            shared: shared.clone(),
        },
        Manager {
            shared,
            retries: rx,
        },
    ))
}

impl Webhooks {
    /// Call after every stored change of subscriptions (create, replace, delete, expiry).
    pub fn subscriptions_changed(&self) {
        // `notify_one` keeps a permit, so a change during a reconcile is not lost.
        self.shared.changed.notify_one();
    }

    /// Queues one more attempt of each dead letter; the attempts run in the background.
    pub fn retry(&self, ids: Vec<i64>) -> Result<()> {
        self.shared
            .retries
            .send(ids)
            .map_err(|_| anyhow!("webhook delivery is not running"))
    }
}

/// Task output: the worker's subscription name (empty for dead letter retries) and its result.
type TaskOutput = (String, Result<()>);

impl Manager {
    /// Runs until `stop` turns `true`, then waits for the workers: an in-flight request finishes
    /// (bounded by the request timeout), waits between attempts end at once.
    /// A worker that fails (store error or panic) ends this task with its error.
    pub async fn run(self, stop: watch::Receiver<bool>) -> Result<()> {
        let shared = self.shared.clone();
        let (s, rx, st) = (shared.clone(), self.retries, stop.clone());
        let mut tasks: JoinSet<TaskOutput> = JoinSet::new();
        tasks.spawn(async move { (String::new(), retry_loop(s, rx, st).await) });
        let mut workers: HashMap<String, (Subscription, AbortHandle)> = HashMap::new();
        let mut stop_wait = stop.clone();
        reconcile(&shared, &mut workers, &mut tasks, &stop).await?;
        loop {
            tokio::select! {
                () = shared.changed.notified() => {
                    reconcile(&shared, &mut workers, &mut tasks, &stop).await?;
                }
                Some(joined) = tasks.join_next_with_id() => {
                    let (id, (name, result)) = match joined {
                        Err(e) if e.is_cancelled() => continue,
                        Err(e) => return Err(panicked(e)),
                        Ok(done) => done,
                    };
                    result.with_context(|| task_name(&name))?;
                    // The worker saw its subscription gone or changed before we were told.
                    if workers.get(&name).is_some_and(|(_, a)| a.id() == id) {
                        workers.remove(&name);
                        info!(subscription = name, "webhook worker stopped");
                        reconcile(&shared, &mut workers, &mut tasks, &stop).await?;
                    }
                }
                () = stopped(&mut stop_wait) => break,
            }
        }
        let mut result = Ok(());
        while let Some(joined) = tasks.join_next().await {
            let failed = match joined {
                Err(e) if e.is_cancelled() => continue,
                Err(e) => panicked(e),
                Ok((_, Ok(()))) => continue,
                Ok((name, Err(e))) => e.context(task_name(&name)),
            };
            if result.is_ok() {
                result = Err(failed);
            }
        }
        result
    }
}

fn task_name(name: &str) -> String {
    match name {
        "" => "dead letter retry failed".to_owned(),
        n => format!("webhook worker '{n}' failed"),
    }
}

fn panicked(e: JoinError) -> anyhow::Error {
    anyhow::Error::new(e).context("webhook task panicked")
}

/// Starts a worker for every webhook subscription without one and stops those whose subscription
/// is gone, no longer a webhook or defined differently (a changed one starts again at once).
async fn reconcile(
    shared: &Arc<Shared>,
    workers: &mut HashMap<String, (Subscription, AbortHandle)>,
    tasks: &mut JoinSet<TaskOutput>,
    stop: &watch::Receiver<bool>,
) -> Result<()> {
    let store = shared.store.clone();
    let subs = blocking(move || store.subscriptions()).await?;
    let wanted: HashMap<String, Subscription> = subs
        .into_iter()
        .filter(|s| target(&s.sink).is_some())
        .map(|s| (s.name.clone(), s))
        .collect();
    workers.retain(|name, (running, abort)| {
        let keep = wanted
            .get(name)
            .is_some_and(|s| same_definition(s, running));
        if !keep {
            // An aborted request is sent again later: delivery is at-least-once.
            abort.abort();
            info!(subscription = name, "webhook worker stopped");
        }
        keep
    });
    if is_stopping(stop) {
        return Ok(());
    }
    for (name, sub) in wanted {
        if workers.contains_key(&name) {
            continue;
        }
        let url = target(&sub.sink).map(|t| host(&t.url)).unwrap_or_default();
        info!(subscription = name, host = url, "webhook worker started");
        let (s, sub2, st, n) = (shared.clone(), sub.clone(), stop.clone(), name.clone());
        let abort = tasks.spawn(async move { (n, worker(s, sub2, st).await) });
        workers.insert(name, (sub, abort));
    }
    Ok(())
}

enum Step {
    Next(Box<Event>),
    /// Nothing to deliver now.
    Idle,
    /// Stopped at the scan limit; scan again.
    Capped,
    /// The subscription is gone or defined differently.
    Gone,
}

/// The first event after the cursor that the filter matches. Events in front of it that the
/// filter rejects are passed by moving the cursor (design §6), under the lock like long-poll.
fn next_event(shared: &Shared, sub: &Subscription) -> Result<Step> {
    let _guard = lock(&shared.lock)?;
    let store = &shared.store;
    let Some(cur) = store.subscription(&sub.name)? else {
        return Ok(Step::Gone);
    };
    if !same_definition(&cur, sub) {
        return Ok(Step::Gone);
    }
    let me = store.meta(GITHUB_LOGIN_META)?;
    let mut last = cur.cursor_seq;
    let mut read = 0;
    let step = 'scan: loop {
        if read >= SCAN_LIMIT {
            break Step::Capped;
        }
        let want = SCAN_BATCH.min(SCAN_LIMIT - read);
        let batch = store.events_after(last, want)?;
        let full = batch.len() == want;
        read += batch.len();
        for event in batch {
            if sub.filter.matches(&event, me.as_deref()) {
                break 'scan Step::Next(Box::new(event));
            }
            last = event.seq;
        }
        if !full {
            break Step::Idle;
        }
    };
    if last > cur.cursor_seq {
        store.advance_cursor(&sub.name, last)?;
    }
    Ok(step)
}

enum Record {
    Delivered,
    Failed(String),
    Dead { attempts: u32, reason: String },
}

/// Writes the outcome of an attempt for `seq`. Returns `false` (and writes nothing) when the
/// subscription changed meanwhile: its new definition starts over with this event.
fn record(shared: &Shared, sub: &Subscription, seq: i64, rec: Record) -> Result<bool> {
    let _guard = lock(&shared.lock)?;
    let store = &shared.store;
    let name = &sub.name;
    if !store
        .subscription(name)?
        .is_some_and(|cur| same_definition(&cur, sub))
    {
        return Ok(false);
    }
    match rec {
        Record::Delivered => {
            store.advance_cursor(name, seq)?;
            store.set_last_error(name, None)?;
        }
        Record::Failed(reason) => {
            store.set_last_error(name, Some(&reason))?;
        }
        Record::Dead { attempts, reason } => {
            store.add_dead_letter(sub.id, seq, attempts, &reason)?;
            store.advance_cursor(name, seq)?;
            store.set_last_error(name, Some(&reason))?;
        }
    }
    Ok(true)
}

impl Shared {
    /// One signed POST of `event`. The secret file is read on every attempt so a rotated secret
    /// takes effect at once.
    async fn post(&self, target: &Target, event: &Event) -> Result<(), Failure> {
        let path = target.secret_file.clone();
        let key = tokio::task::spawn_blocking(move || read_key(Path::new(&path)))
            .await
            .map_err(|_| Failure::retry("cannot read secret file"))??;
        // An `Event` holds only strings, numbers and a JSON value.
        let body = serde_json::to_vec(event).expect("event serializes");
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let resp = self
            .http
            .post(&target.url)
            .header(CONTENT_TYPE, "application/json")
            .header("webhook-id", &event.id)
            .header("webhook-timestamp", timestamp.to_string())
            .header(
                "webhook-signature",
                signature(&key, &event.id, timestamp, &body),
            )
            .body(body)
            .send()
            .await;
        match resp {
            Ok(r) => classify(r.status().as_u16(), retry_after(r.headers())),
            Err(e) if e.is_timeout() => Err(Failure::retry("timeout")),
            Err(e) if e.is_connect() => Err(Failure::retry("connection failed")),
            Err(_) => Err(Failure::retry("request failed")),
        }
    }
}

/// Delivers the subscription's events in `seq` order until stopped or until the subscription is
/// gone or redefined (the manager then starts a new worker, so attempts start from zero).
async fn worker(
    shared: Arc<Shared>,
    sub: Subscription,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let Some(target) = target(&sub.sink) else {
        return Ok(());
    };
    let sub = Arc::new(sub);
    let name = sub.name.clone();
    let mut attempts = 0u32;
    let mut current = None;
    loop {
        if is_stopping(&stop) {
            return Ok(());
        }
        // Created before the scan so a commit between the scan and the wait still wakes us.
        let notified = shared.events.notified();
        let (s, sb) = (shared.clone(), sub.clone());
        let event = match blocking(move || next_event(&s, &sb)).await? {
            Step::Gone => return Ok(()),
            Step::Capped => continue,
            Step::Idle => {
                tokio::select! {
                    () = notified => {}
                    () = stopped(&mut stop) => return Ok(()),
                }
                continue;
            }
            Step::Next(e) => e,
        };
        let seq = event.seq;
        if current != Some(seq) {
            current = Some(seq);
            attempts = 0;
        }
        attempts += 1;

        let rec = match shared.post(&target, &event).await {
            Ok(()) => {
                debug!(subscription = name, seq, attempts, "webhook delivered");
                Record::Delivered
            }
            Err(f) => {
                debug!(
                    subscription = name,
                    seq,
                    attempts,
                    reason = f.reason,
                    "webhook attempt failed"
                );
                if !f.retry || attempts >= shared.schedule.max_attempts {
                    let reason = match f.retry {
                        true => format!("{} after {attempts} attempts", f.reason),
                        false => f.reason,
                    };
                    warn!(
                        subscription = name,
                        event = event.id,
                        reason,
                        "webhook event moved to dead letters"
                    );
                    Record::Dead { attempts, reason }
                } else {
                    let wait = shared.schedule.delay(attempts, f.retry_after);
                    let (s, sb) = (shared.clone(), sub.clone());
                    blocking(move || record(&s, &sb, seq, Record::Failed(f.reason))).await?;
                    tokio::select! {
                        () = tokio::time::sleep(wait) => {}
                        () = stopped(&mut stop) => return Ok(()),
                    }
                    continue;
                }
            }
        };
        let (s, sb) = (shared.clone(), sub.clone());
        blocking(move || record(&s, &sb, seq, rec)).await?;
    }
}

/// Runs retry requests one after another, so retries never send to a receiver concurrently.
// shortcut: the queue is unbounded; fine for the token-protected loopback API of one user,
// bound it if the API ever faces untrusted callers.
async fn retry_loop(
    shared: Arc<Shared>,
    mut requests: mpsc::UnboundedReceiver<Vec<i64>>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let mut wait = stop.clone();
    loop {
        tokio::select! {
            Some(ids) = requests.recv() => {
                retry_dead_letters(shared.clone(), ids, stop.clone()).await?;
            }
            () = stopped(&mut wait) => return Ok(()),
        }
    }
}

/// One more attempt per dead letter. The row changes only after the attempt, so a stop in
/// between keeps it: a success deletes it, a failure updates it in place. Nothing is written when
/// the subscription was redefined meanwhile, so the row stays for a retry to the new target.
async fn retry_dead_letters(
    shared: Arc<Shared>,
    ids: Vec<i64>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    for id in ids {
        if is_stopping(&stop) {
            break;
        }
        let s = shared.clone();
        // Under the lock, so the row, its subscription and its event belong together.
        let loaded = blocking(move || {
            let _guard = lock(&s.lock)?;
            let Some(dl) = s.store.dead_letter(id)? else {
                return Ok(None);
            };
            // A subscription deleted and created again under the same name is another one.
            let sub = s
                .store
                .subscription(&dl.subscription)?
                .filter(|sub| sub.id == dl.sub_id);
            let event = s.store.event_by_seq(dl.event_seq)?;
            Ok(Some((dl, sub, event)))
        })
        .await?;
        // Already retried by an earlier request.
        let Some((dl, sub, event)) = loaded else {
            continue;
        };
        let found = match (sub, event) {
            (Some(sub), Some(event)) => target(&sub.sink).map(|t| (sub, t, event)),
            _ => None,
        };
        let Some((sub, target, event)) = found else {
            warn!(
                dead_letter = id,
                "dead letter not retried: its webhook subscription or event is gone"
            );
            continue;
        };
        let reason = shared.post(&target, &event).await.err().map(|f| f.reason);
        match &reason {
            None => debug!(
                dead_letter = id,
                subscription = dl.subscription,
                "dead letter delivered"
            ),
            Some(r) => warn!(
                dead_letter = id,
                subscription = dl.subscription,
                reason = r,
                "dead letter retry failed"
            ),
        }
        let s = shared.clone();
        blocking(move || record_retry(&s, &dl, &sub, reason)).await?;
    }
    Ok(())
}

/// Deletes (success) or updates (failure) the retried row. Writes nothing and returns `false`
/// when the subscription was redefined or the row is not the one read before the attempt (ids
/// are reused once retention deleted a row).
fn record_retry(
    shared: &Shared,
    dl: &DeadLetter,
    sub: &Subscription,
    reason: Option<String>,
) -> Result<bool> {
    let _guard = lock(&shared.lock)?;
    let store = &shared.store;
    if !store
        .subscription(&sub.name)?
        .is_some_and(|cur| same_definition(&cur, sub))
    {
        info!(
            dead_letter = dl.id,
            subscription = sub.name,
            "dead letter kept: subscription changed during the retry"
        );
        return Ok(false);
    }
    let same_row = store.dead_letter(dl.id)?.is_some_and(|cur| {
        (cur.sub_id, cur.event_seq, &cur.failed_at) == (dl.sub_id, dl.event_seq, &dl.failed_at)
    });
    if !same_row {
        debug!(
            dead_letter = dl.id,
            "dead letter changed during the retry; nothing recorded"
        );
        return Ok(false);
    }
    match reason {
        None => store.delete_dead_letter(dl.id)?,
        Some(r) => {
            let attempts = u32::try_from(dl.attempts)
                .unwrap_or(u32::MAX)
                .saturating_add(1);
            store.update_dead_letter(dl.id, attempts, &r)?
        }
    };
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_webhooks_reference_vector() {
        // standardwebhooks 1.0.1 public example.
        let sig = sign(
            "whsec_C2FVsBQIhrscChlQIMV+b5sSYspob7oD",
            "msg_27UH4WbU6Z5A5EzD8u03UvzRbpk",
            1649367553,
            br#"{"email":"test@example.com","username":"test_user"}"#,
        )
        .unwrap();
        assert_eq!(sig, "v1,tZ1I4/hDygAJgO5TYxiSd6Sd0kDW6hPenDe+bTa3Kkw=");
    }

    #[test]
    fn bad_secrets_are_rejected_without_echoing_them() {
        for bad in [
            "C2FVsBQIhrscChlQIMV+b5sSYspob7oD",
            "whsec_not*base64",
            "whsec_",
        ] {
            let err = sign(bad, "id", 1, b"{}").unwrap_err().to_string();
            assert_eq!(err, "invalid webhook secret");
        }
        // A trailing newline (as `hookhub secret new` writes) is not part of the key.
        assert!(secret_key("whsec_C2FVsBQIhrscChlQIMV+b5sSYspob7oD\n").is_some());
    }

    #[test]
    fn status_classes() {
        assert_eq!(classify(200, None), Ok(()));
        assert_eq!(classify(204, None), Ok(()));
        for retried in [301, 302, 408, 429, 500, 503] {
            assert!(classify(retried, None).unwrap_err().retry, "{retried}");
        }
        for fatal in [400, 401, 404, 410, 422] {
            let f = classify(fatal, Some(Duration::from_secs(1))).unwrap_err();
            assert!(!f.retry, "{fatal}");
            assert_eq!(f.reason, format!("HTTP {fatal}"));
        }
        let f = classify(429, Some(Duration::from_secs(7))).unwrap_err();
        assert_eq!(f.retry_after, Some(Duration::from_secs(7)));
    }

    #[test]
    fn delays_double_and_are_capped() {
        let s = Schedule::default();
        let secs = |n, after| s.delay(n, after).as_secs();
        assert_eq!([1, 2, 3, 4].map(|n| secs(n, None)), [1, 2, 4, 8]);
        assert_eq!(secs(10, None), 300);
        assert_eq!(secs(40, None), 300);
        assert_eq!(secs(1, Some(Duration::from_secs(30))), 30);
        assert_eq!(secs(1, Some(Duration::from_secs(9999))), 300);
    }

    #[test]
    fn retry_after_takes_only_seconds() {
        let h = |v: &str| {
            let mut m = HeaderMap::new();
            m.insert(RETRY_AFTER, v.parse().unwrap());
            retry_after(&m)
        };
        assert_eq!(h("5"), Some(Duration::from_secs(5)));
        assert_eq!(h(" 0 "), Some(Duration::ZERO));
        assert_eq!(h("Wed, 21 Oct 2015 07:28:00 GMT"), None);
        assert_eq!(h("-1"), None);
        assert_eq!(retry_after(&HeaderMap::new()), None);
    }

    #[test]
    fn outcome_for_an_old_definition_is_not_recorded() {
        use crate::event::Filter;
        use crate::store::NewSubscription;

        let store = Arc::new(Store::open_in_memory().unwrap());
        let def = |url: &str| NewSubscription {
            name: "w".into(),
            filter: Filter::default(),
            sink: serde_json::json!({ "type": "webhook", "url": url, "secret_file": "/s" }),
            ttl_secs: None,
        };
        let old = store.create_subscription(&def("http://a.test/")).unwrap();
        let (webhooks, _manager) = new(
            store.clone(),
            Arc::default(),
            Arc::new(Notify::new()),
            Schedule::default(),
        )
        .unwrap();
        let shared = &webhooks.shared;
        let cur = store
            .replace_subscription(&def("http://b.test/"))
            .unwrap()
            .unwrap();

        // A request to the old URL finished after the replace: the new definition sends again.
        assert!(!record(shared, &old, 5, Record::Delivered).unwrap());
        let dead = Record::Dead {
            attempts: 1,
            reason: "HTTP 404".into(),
        };
        assert!(!record(shared, &old, 5, dead).unwrap());
        assert_eq!(store.subscription("w").unwrap().unwrap().cursor_seq, 0);
        assert!(store.dead_letters(None).unwrap().is_empty());

        let dead = Record::Dead {
            attempts: 1,
            reason: "HTTP 404".into(),
        };
        assert!(record(shared, &cur, 5, dead).unwrap());
        let after = store.subscription("w").unwrap().unwrap();
        assert_eq!(after.cursor_seq, 5);
        assert_eq!(after.last_error.as_deref(), Some("HTTP 404"));
        assert_eq!(store.dead_letters(None).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_failing_worker_ends_the_manager_with_its_error() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .create_subscription(&crate::store::NewSubscription {
                name: "w".into(),
                filter: crate::event::Filter::default(),
                sink: serde_json::json!({ "type": "webhook", "url": "http://a.test/", "secret_file": "/s" }),
                ttl_secs: None,
            })
            .unwrap();
        let lock: Arc<Mutex<()>> = Arc::default();
        let l = lock.clone();
        // A poisoned lock makes every store step of the worker fail.
        let _ = std::thread::spawn(move || {
            let _guard = l.lock().unwrap();
            panic!("poison");
        })
        .join();
        let (_webhooks, manager) =
            new(store, lock, Arc::new(Notify::new()), Schedule::default()).unwrap();
        let (_stop, stop_rx) = watch::channel(false);
        let err = tokio::time::timeout(Duration::from_secs(5), manager.run(stop_rx))
            .await
            .expect("manager kept running")
            .unwrap_err();
        let err = format!("{err:#}");
        assert!(
            err.contains("webhook worker 'w' failed") && err.contains("poisoned"),
            "{err}"
        );
    }

    #[test]
    fn retry_outcome_is_recorded_only_on_the_row_it_was_sent_for() {
        use crate::event::Filter;
        use crate::store::NewSubscription;

        let store = Arc::new(Store::open_in_memory().unwrap());
        let sub = store
            .create_subscription(&NewSubscription {
                name: "w".into(),
                filter: Filter::default(),
                sink: serde_json::json!({ "type": "webhook", "url": "http://a.test/", "secret_file": "/s" }),
                ttl_secs: None,
            })
            .unwrap();
        let (webhooks, _manager) = new(
            store.clone(),
            Arc::default(),
            Arc::new(Notify::new()),
            Schedule::default(),
        )
        .unwrap();
        let shared = &webhooks.shared;
        let id = store.add_dead_letter(sub.id, 3, 1, "HTTP 404").unwrap();
        let read = store.dead_letter(id).unwrap().unwrap();

        // Retention deleted the row and another dead letter took its id.
        store.delete_dead_letter(id).unwrap();
        assert_eq!(store.add_dead_letter(sub.id, 9, 1, "HTTP 410").unwrap(), id);
        assert!(!record_retry(shared, &read, &sub, None).unwrap());
        assert!(!record_retry(shared, &read, &sub, Some("HTTP 500".into())).unwrap());
        let other = store.dead_letter(id).unwrap().unwrap();
        assert_eq!(
            (other.event_seq, other.attempts, other.last_error.as_str()),
            (9, 1, "HTTP 410")
        );

        let read = other;
        assert!(record_retry(shared, &read, &sub, Some("HTTP 500".into())).unwrap());
        assert_eq!(store.dead_letter(id).unwrap().unwrap().attempts, 2);
        let read = store.dead_letter(id).unwrap().unwrap();
        assert!(record_retry(shared, &read, &sub, None).unwrap());
        assert!(store.dead_letter(id).unwrap().is_none());
    }

    #[test]
    fn only_the_host_is_logged() {
        assert_eq!(
            host("https://hooks.example.com/p/a?token=x"),
            "hooks.example.com"
        );
        assert_eq!(host("not a url"), "-");
    }
}
