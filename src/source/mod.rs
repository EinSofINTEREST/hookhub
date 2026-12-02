//! Source adapters and the shared polling scheduler (design §3).

pub mod github;
mod schedule;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::{Notify, watch};

pub use crate::store::{Batch, CommitStats, SeenUpdate};
use crate::store::{Store, Subscription};
pub use github::client::RateLevel;
pub use schedule::{Polling, TargetState, next_interval, rate_limit_pause};

/// Handle a source uses to reach the store. Store calls run on the blocking pool.
#[derive(Clone)]
pub struct SourceCtx {
    store: Arc<Store>,
    source: Arc<str>,
    config_repos: Arc<[String]>,
    notify: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
}

impl SourceCtx {
    /// `notify` is woken after every commit that inserted an event; `shutdown` turning `true` stops the source.
    pub fn new(
        store: Arc<Store>,
        source: &str,
        config_repos: Vec<String>,
        notify: Arc<Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        SourceCtx {
            store,
            source: source.into(),
            config_repos: config_repos.into(),
            notify,
            shutdown,
        }
    }

    async fn blocking<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Store, &str) -> Result<T> + Send + 'static,
    {
        let (store, source) = (self.store.clone(), self.source.clone());
        tokio::task::spawn_blocking(move || f(&store, &source))
            .await
            .context("store task failed")?
    }

    pub async fn cursor(&self, key: &str) -> Result<Option<serde_json::Value>> {
        let key = key.to_owned();
        self.blocking(move |s, src| s.cursor(src, &key)).await
    }

    pub async fn seen(&self, object_key: &str) -> Result<Option<String>> {
        let key = object_key.to_owned();
        self.blocking(move |s, src| s.seen(src, &key)).await
    }

    /// Events, cursors and seen in one transaction; on error nothing is stored.
    pub async fn commit(&self, batch: Batch) -> Result<CommitStats> {
        let stats = self.blocking(move |s, src| s.commit(src, batch)).await?;
        if stats.inserted > 0 {
            self.notify.notify_waiters();
        }
        Ok(stats)
    }

    /// Deletes this source's cursors and seen rows whose key starts with `key_prefix`.
    pub async fn forget(&self, key_prefix: &str) -> Result<()> {
        let prefix = key_prefix.to_owned();
        self.blocking(move |s, src| s.forget(src, &prefix)).await
    }

    /// Configured repositories ∪ repositories named by subscriptions, recomputed on every call.
    pub async fn watched_repos(&self) -> Result<Vec<String>> {
        let repos = self.config_repos.clone();
        self.blocking(move |s, _| s.watched_repos(&repos)).await
    }

    pub async fn subscriptions(&self) -> Result<Vec<Subscription>> {
        self.blocking(|s, _| s.subscriptions()).await
    }

    pub fn shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.clone()
    }
}

pub trait Source: Send + 'static {
    fn id(&self) -> &str;
    fn run(self, ctx: SourceCtx) -> impl Future<Output = Result<()>> + Send;
}

/// One unit the scheduler polls with its own adaptive interval.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PollTarget {
    /// `owner/repo`: the repository-wide list endpoints.
    Repo(String),
    /// An open pull request of `repo`: its reviews and the check runs of its head.
    Pr { repo: String, number: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollStatus {
    /// New events were stored: back to the minimum interval.
    Changed,
    /// 304 or no new event: the interval grows.
    Unchanged,
    /// The token cannot read the target: retry only after a long pause.
    Unreadable,
    /// Stop the whole source for this long.
    RateLimited(Duration),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PollOutcome {
    pub status: PollStatus,
    /// Rate-limit level of the last response, if any response carried one.
    pub rate: Option<RateLevel>,
    /// Response items dropped for missing or mistyped fields.
    pub skipped: usize,
    /// Endpoints that stopped at the page cap with pages left unread.
    pub truncated: usize,
    /// Work is in progress on the target (e.g. CI running): keep it at the minimum interval.
    pub pin_min: bool,
    /// Upper bound for this target's interval, on top of the cap from `Poller::targets`.
    pub cap: Option<Duration>,
    /// Other targets this poll saw change: poll them now.
    pub wake: Vec<PollTarget>,
    /// A partial failure that did not stop the poll; shown as the target's `last_error`.
    pub warning: Option<String>,
}

pub trait Poller: Send + Sync + 'static {
    fn id(&self) -> &str;
    /// Targets to poll now, derived from the watched set, each with its current interval cap
    /// (e.g. a subscription names it). Called on every scheduler tick.
    fn targets(
        &self,
        ctx: &SourceCtx,
    ) -> impl Future<Output = Result<Vec<(PollTarget, Option<Duration>)>>> + Send;
    fn poll(
        &mut self,
        target: &PollTarget,
        ctx: &SourceCtx,
    ) -> impl Future<Output = Result<PollOutcome>> + Send;
    /// Drops the stored state of a target that left the target list.
    fn forget(
        &mut self,
        target: &PollTarget,
        ctx: &SourceCtx,
    ) -> impl Future<Output = Result<()>> + Send;
}
