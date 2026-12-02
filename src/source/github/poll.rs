//! Repository target of the GitHub source: four list endpoints turned into events (design §1, §2, §4).
//! The PR target lives in `pr.rs`.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::client::{GithubClient, Response};
use super::pr::subscribed_cap;
use crate::event::{self, Actor, BODY_LIMIT, NewEvent, truncate_body};
use crate::source::{
    Batch, PollOutcome, PollStatus, PollTarget, Poller, RateLevel, SeenUpdate, SourceCtx,
};

pub(super) const SOURCE: &str = "github";
pub(super) const MAX_PAGES: usize = 10;
const RUNS_WINDOW_SECS: u64 = 2 * 86_400;
/// Default age after which the store may purge a seen row (design §8 retention).
const DEFAULT_SEEN_RETENTION: Duration = Duration::from_secs(30 * 86_400);

/// Polls the repositories of the watched set. All store keys of a repository start with `repo:{o}/{r}:`.
/// The seen retention must equal the store's real purge period: a longer one lets purged old items out again.
pub struct GithubPoller {
    client: GithubClient,
    /// Current time in epoch seconds; injectable so tests can pin the runs window.
    pub(super) now: fn() -> u64,
    /// How long the store keeps seen rows; older items may have lost theirs.
    pub(super) seen_retention: Duration,
    pub(super) rate: Option<RateLevel>,
    pub(super) skipped: usize,
    pub(super) truncated: usize,
    pub(super) pin_min: bool,
    pub(super) warning: Option<String>,
    /// PR targets the repository poll saw change.
    wake: Vec<PollTarget>,
}

fn system_now() -> u64 {
    // A clock before 1970 only widens the runs window; it cannot lose events.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub(super) enum Fetched {
    Items {
        items: Vec<Value>,
        etag: Option<String>,
    },
    NotModified,
    Stop(PollStatus),
}

/// One GET of a list page.
pub(super) enum Page {
    Items {
        items: Vec<Value>,
        etag: Option<String>,
        next: Option<String>,
    },
    NotModified,
    Stop(PollStatus),
}

/// Result of one endpoint: `Ok(true)` = new events stored; `Err(status)` ends the poll.
pub(super) type Step = std::result::Result<bool, PollStatus>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommentKind {
    Issue,
    Review,
}

impl CommentKind {
    fn endpoint(self) -> &'static str {
        match self {
            CommentKind::Issue => "issues/comments",
            CommentKind::Review => "pulls/comments",
        }
    }
    fn cursor(self) -> &'static str {
        match self {
            CommentKind::Issue => "issue_comments",
            CommentKind::Review => "review_comments",
        }
    }
    fn seen(self) -> &'static str {
        match self {
            CommentKind::Issue => "issue_comment",
            CommentKind::Review => "review_comment",
        }
    }
}

impl GithubPoller {
    pub fn new(client: GithubClient) -> Self {
        Self::with_clock(client, system_now)
    }

    /// Items older than this may have lost their seen row to retention.
    pub(super) fn seen_cutoff(&self) -> String {
        timestamp_at((self.now)().saturating_sub(self.seen_retention.as_secs()))
    }

    /// The store's seen retention (`retention.days`); defaults to 30 days.
    pub fn with_seen_retention(mut self, retention: Duration) -> Self {
        self.seen_retention = retention;
        self
    }

    pub fn with_clock(client: GithubClient, now: fn() -> u64) -> Self {
        GithubPoller {
            client,
            now,
            seen_retention: DEFAULT_SEEN_RETENTION,
            rate: None,
            skipped: 0,
            truncated: 0,
            pin_min: false,
            warning: None,
            wake: Vec::new(),
        }
    }

    /// GETs one list page; `field` names the array inside an object body.
    pub(super) async fn get_page(
        &mut self,
        path: &str,
        etag: Option<&str>,
        field: Option<&str>,
    ) -> Result<Page> {
        Ok(match self.client.get(path, etag).await? {
            Response::Modified {
                mut body,
                etag,
                next,
                rate,
            } => {
                self.rate = Some(rate.level());
                let list = match field {
                    Some(f) => body.get_mut(f).map(Value::take),
                    None => Some(body),
                };
                let Some(Value::Array(items)) = list else {
                    bail!(
                        "GET {} returned an unexpected JSON shape",
                        strip_query(path)
                    );
                };
                Page::Items { items, etag, next }
            }
            Response::NotModified { rate } => {
                self.rate = Some(rate.level());
                Page::NotModified
            }
            Response::Unreadable { .. } => Page::Stop(PollStatus::Unreadable),
            Response::RateLimited { wait, rate } => {
                self.rate = Some(rate.level());
                Page::Stop(PollStatus::RateLimited(wait))
            }
        })
    }

    /// GETs `path` and follows `next` up to `max_pages` or until `done(page)`. Only page 1 is conditional.
    /// Stopping at `max_pages > 1` with a next page left counts in `truncated`.
    pub(super) async fn fetch(
        &mut self,
        path: String,
        etag: Option<&str>,
        max_pages: usize,
        done: impl Fn(&[Value]) -> bool,
    ) -> Result<Fetched> {
        let mut items = Vec::new();
        let mut first_etag = None;
        let mut next = Some(path);
        for page in 0..max_pages {
            let Some(path) = next.take() else { break };
            let etag = if page == 0 { etag } else { None };
            match self.get_page(&path, etag, None).await? {
                Page::Items {
                    items: list,
                    etag,
                    next: n,
                } => {
                    if page == 0 {
                        first_etag = etag;
                    }
                    let stop = done(&list);
                    items.extend(list);
                    if stop {
                        break;
                    }
                    next = n;
                }
                // Without an ETag only page 1 can be 304.
                Page::NotModified => return Ok(Fetched::NotModified),
                Page::Stop(s) => return Ok(Fetched::Stop(s)),
            }
        }
        // A one-page fetch (the baseline probe) reads one page by intent.
        if next.is_some() && max_pages > 1 {
            self.truncated += 1;
        }
        Ok(Fetched::Items {
            items,
            etag: first_etag,
        })
    }

    async fn comments(&mut self, repo: &str, kind: CommentKind, ctx: &SourceCtx) -> Result<Step> {
        let key = format!("repo:{repo}:{}", kind.cursor());
        let cursor = ctx.cursor(&key).await?;
        let baseline = cursor.is_none();
        let mut hw = cursor_field(&cursor, "hw").filter(|h| is_timestamp(h));
        let etag = cursor_field(&cursor, "etag");
        let ep = format!("/repos/{repo}/{}", kind.endpoint());
        let cutoff = self.seen_cutoff();
        if baseline {
            // Ascending from the start would walk the whole history; the newest item gives the high-water mark.
            let path = format!("{ep}?sort=updated&direction=desc&per_page=1");
            match self.fetch(path, None, 1, |_| false).await? {
                Fetched::Items { items, .. } => hw = max_updated(&items),
                Fetched::NotModified => {}
                Fetched::Stop(s) => return Ok(Err(s)),
            }
        }
        // Kept apart from `hw`, which moves while the items are read.
        let old_hw = if baseline { None } else { hw.clone() };
        let base = self.baseline_mark(&cursor, baseline.then(|| hw.clone()));
        let since = hw
            .as_deref()
            .map(|h| format!("since={h}&"))
            .unwrap_or_default();
        let path = format!("{ep}?{since}sort=updated&direction=asc&per_page=100");
        let (items, etag) = match self
            .fetch(path, etag.as_deref(), MAX_PAGES, |_| false)
            .await?
        {
            Fetched::Items { items, etag } => (items, etag),
            Fetched::NotModified => return Ok(Ok(false)),
            Fetched::Stop(s) => return Ok(Err(s)),
        };
        let mut batch = Batch::default();
        for item in &items {
            let Some(c) = parse_comment(item) else {
                self.skipped += 1;
                continue;
            };
            if hw.as_deref().is_none_or(|h| c.updated_at > h) {
                hw = Some(c.updated_at.to_owned());
            }
            let Some(number) = c.number else {
                // An issue (not PR) comment is out of scope; a review comment must name its PR.
                if kind == CommentKind::Review {
                    self.skipped += 1;
                }
                continue;
            };
            let seen_key = format!("repo:{repo}:{}:{}", kind.seen(), c.id);
            let edited = match ctx.seen(&seen_key).await?.as_deref() {
                Some(prev) if prev < c.updated_at => true,
                Some(_) => continue,
                // Seen rows expire after the retention period; a comment that existed at the last
                // poll is not new, so it can only have been edited.
                None if existed_before(c.created_at, old_hw.as_deref(), &cutoff, base.as_ref()) => {
                    if c.updated_at <= c.created_at {
                        batch.seen.push(SeenUpdate {
                            object_key: seen_key,
                            version: c.updated_at.to_owned(),
                        });
                        continue;
                    }
                    true
                }
                None => false,
            };
            batch.seen.push(SeenUpdate {
                object_key: seen_key,
                version: c.updated_at.to_owned(),
            });
            if !baseline {
                batch
                    .events
                    .push(comment_event(repo, kind, &c, number, edited, item));
                self.wake.push(PollTarget::Pr {
                    repo: repo.to_owned(),
                    number,
                });
            }
        }
        let mut cursor = json!({ "etag": etag, "hw": hw });
        BaselineMark::store(&base, &mut cursor);
        batch.cursors.push((key, cursor));
        Ok(Ok(ctx.commit(batch).await?.inserted > 0))
    }

    /// Set once by the baseline poll from its high-water mark (`baseline_hw`), or from the local
    /// clock when the list was empty (clock skew against GitHub is accepted); carried over
    /// unchanged afterwards.
    fn baseline_mark(
        &self,
        cursor: &Option<Value>,
        baseline_hw: Option<Option<String>>,
    ) -> Option<BaselineMark> {
        match baseline_hw {
            Some(Some(at)) => Some(BaselineMark {
                at,
                from_clock: false,
            }),
            Some(None) => Some(BaselineMark {
                at: timestamp_at((self.now)()),
                from_clock: true,
            }),
            None => BaselineMark::load(cursor),
        }
    }

    async fn pulls(&mut self, repo: &str, ctx: &SourceCtx) -> Result<Step> {
        let key = format!("repo:{repo}:pulls");
        let cursor = ctx.cursor(&key).await?;
        let baseline = cursor.is_none();
        let old_hw = cursor_field(&cursor, "hw").filter(|h| is_timestamp(h));
        let etag = cursor_field(&cursor, "etag");
        let old_open = open_pulls(cursor.as_ref())?;
        let cutoff = self.seen_cutoff();
        let base = self.baseline_mark(&cursor, None);
        let mut open = old_open.clone();
        let path = format!("/repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=50");
        let stop_at = old_hw.clone();
        let reached_hw = move |page: &[Value]| {
            stop_at.as_deref().is_some_and(|h| {
                page.iter()
                    .any(|p| p["updated_at"].as_str().is_some_and(|u| u < h))
            })
        };
        // shortcut: changes older than the 10th page are lost for good (reported as `truncated`); keep a
        // paging position in the cursor if busy repositories hit this.
        let (items, etag) = match self
            .fetch(path, etag.as_deref(), MAX_PAGES, reached_hw)
            .await?
        {
            Fetched::Items { items, etag } => (items, etag),
            Fetched::NotModified => return Ok(Ok(false)),
            Fetched::Stop(s) => return Ok(Err(s)),
        };
        let mut hw = old_hw.clone();
        let mut batch = Batch::default();
        for item in &items {
            let Some(p) = parse_pull(item) else {
                self.skipped += 1;
                continue;
            };
            if old_hw.as_deref().is_some_and(|h| p.updated_at < h) {
                continue;
            }
            if hw.as_deref().is_none_or(|h| p.updated_at > h) {
                hw = Some(p.updated_at.to_owned());
            }
            // Newer than the last poll (a push, a comment, a state change), or a new head within the
            // same second.
            let moved = old_open
                .get(&p.number)
                .is_some_and(|h| *h != p.snap.head_sha);
            let newer = old_hw.as_deref().is_some_and(|h| p.updated_at > h);
            if p.snap.state == "open" && (newer || moved) {
                self.wake.push(PollTarget::Pr {
                    repo: repo.to_owned(),
                    number: p.number,
                });
            }
            if p.snap.state == "open" {
                open.insert(p.number, p.snap.head_sha.clone());
            } else {
                open.remove(&p.number);
            }
            let seen_key = format!("repo:{repo}:pull:{}", p.number);
            let prev: Option<PullSnap> = match ctx.seen(&seen_key).await? {
                Some(s) => Some(serde_json::from_str(&s).context("corrupt pull snapshot")?),
                // The snapshot expired (retention), but the PR existed at the last poll.
                None if existed_before(p.created_at, old_hw.as_deref(), &cutoff, base.as_ref()) => {
                    Some(assumed_snapshot(old_open.get(&p.number), &p.snap))
                }
                None => None,
            };
            if prev.as_ref() == Some(&p.snap) {
                continue;
            }
            if !baseline {
                for t in pull_transitions(prev.as_ref(), &p.snap) {
                    batch.events.push(pull_event(repo, &p, t, item));
                }
                // Opened after the baseline: its PR target starts without a baseline of its own.
                // Only an open PR gets a target, whose forget removes the marker again.
                if prev.is_none() && p.snap.state == "open" {
                    batch.seen.push(SeenUpdate {
                        // The trailing ':' lets the PR's forget remove exactly this key.
                        object_key: format!("repo:{repo}:fresh:{}:", p.number),
                        version: "1".to_owned(),
                    });
                }
            }
            batch.seen.push(SeenUpdate {
                object_key: seen_key,
                version: serde_json::to_string(&p.snap)?,
            });
        }
        // Every PR existing at the baseline was updated no later than the newest one listed.
        let base = if baseline {
            self.baseline_mark(&cursor, Some(hw.clone()))
        } else {
            base
        };
        let mut cursor = json!({ "etag": etag, "hw": hw, "open": open });
        BaselineMark::store(&base, &mut cursor);
        batch.cursors.push((key, cursor));
        Ok(Ok(ctx.commit(batch).await?.inserted > 0))
    }

    async fn runs(&mut self, repo: &str, ctx: &SourceCtx) -> Result<Step> {
        let key = format!("repo:{repo}:runs");
        let cursor = ctx.cursor(&key).await?;
        let baseline = cursor.is_none();
        let window = ymd((self.now)().saturating_sub(RUNS_WINDOW_SECS));
        // A new window start means a new URL: the stored page ETags no longer apply.
        let old_etags: Vec<Option<String>> = match &cursor {
            Some(c) if c["window"].as_str() == Some(window.as_str()) => c["etags"]
                .as_array()
                .map(|a| a.iter().map(|e| e.as_str().map(str::to_owned)).collect())
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        let base = format!(
            "/repos/{repo}/actions/runs?status=completed&created=%3E%3D{window}&per_page=100"
        );
        // Every page is conditional: a re-run on page 2 changes page 2 only, so a 304 on page 1
        // says nothing about the rest. Unchanged pages cost one 304 each.
        let mut items = Vec::new();
        let mut etags = Vec::new();
        let mut more = true;
        for page in 1..=MAX_PAGES {
            let old = old_etags.get(page - 1).cloned().flatten();
            let path = format!("{base}&page={page}");
            match self
                .get_page(&path, old.as_deref(), Some("workflow_runs"))
                .await?
            {
                Page::Items {
                    items: list,
                    etag,
                    next,
                } => {
                    items.extend(list);
                    etags.push(etag);
                    more = next.is_some();
                }
                // A 304 has no `Link`; keep walking the pages known from last time.
                Page::NotModified => {
                    etags.push(old);
                    more = page < old_etags.len();
                }
                Page::Stop(s) => return Ok(Err(s)),
            }
            if !more {
                break;
            }
        }
        if more {
            self.truncated += 1;
        }
        if items.is_empty() && etags == old_etags {
            return Ok(Ok(false));
        }
        let open = open_pulls(ctx.cursor(&format!("repo:{repo}:pulls")).await?.as_ref())?;
        let mut batch = Batch::default();
        for item in &items {
            let Some(r) = parse_run(item) else {
                self.skipped += 1;
                continue;
            };
            let seen_key = format!("repo:{repo}:run:{}", r.id);
            let prev = match ctx.seen(&seen_key).await? {
                Some(s) => Some(s.parse::<u64>().context("corrupt run attempt")?),
                None => None,
            };
            if prev.is_some_and(|p| p >= r.attempt) {
                continue;
            }
            batch.seen.push(SeenUpdate {
                object_key: seen_key,
                version: r.attempt.to_string(),
            });
            if !baseline {
                // Push runs carry no `pull_requests`; the open PR with that head is the best match.
                let pr = r.pr.or_else(|| {
                    open.iter()
                        .find(|(_, sha)| sha.as_str() == r.head_sha)
                        .map(|(n, _)| *n)
                });
                batch.events.push(run_event(repo, &r, pr, item));
            }
        }
        batch
            .cursors
            .push((key, json!({ "etags": etags, "window": window })));
        Ok(Ok(ctx.commit(batch).await?.inserted > 0))
    }

    async fn poll_repo(&mut self, repo: &str, ctx: &SourceCtx) -> Result<PollStatus> {
        ensure!(valid_repo(repo), "invalid repository name '{repo}'");
        let mut changed = false;
        for step in 0..4 {
            let r = match step {
                0 => self.comments(repo, CommentKind::Issue, ctx).await?,
                1 => self.comments(repo, CommentKind::Review, ctx).await?,
                2 => self.pulls(repo, ctx).await?,
                _ => self.runs(repo, ctx).await?,
            };
            match r {
                Ok(c) => changed |= c,
                Err(status) => return Ok(status),
            }
        }
        Ok(if changed {
            PollStatus::Changed
        } else {
            PollStatus::Unchanged
        })
    }
}

impl Poller for GithubPoller {
    fn id(&self) -> &str {
        SOURCE
    }

    /// Each watched repository, plus one target per open PR once the repository has a baseline;
    /// a target an active subscription names is capped at `SUBSCRIBED_CAP`.
    async fn targets(&self, ctx: &SourceCtx) -> Result<Vec<(PollTarget, Option<Duration>)>> {
        let mut targets = Vec::new();
        for repo in ctx.watched_repos().await? {
            let pulls = ctx.cursor(&format!("repo:{repo}:pulls")).await?;
            for number in open_pulls(pulls.as_ref())?.into_keys() {
                targets.push(PollTarget::Pr {
                    repo: repo.clone(),
                    number,
                });
            }
            targets.push(PollTarget::Repo(repo));
        }
        let subs = ctx.subscriptions().await?;
        let resources: Vec<&str> = subs
            .iter()
            .filter_map(|s| s.filter.resource.as_deref())
            .collect();
        Ok(targets
            .into_iter()
            .map(|t| {
                let cap = subscribed_cap(&t, resources.iter().copied());
                (t, cap)
            })
            .collect())
    }

    async fn poll(&mut self, target: &PollTarget, ctx: &SourceCtx) -> Result<PollOutcome> {
        self.rate = None;
        self.skipped = 0;
        self.truncated = 0;
        self.pin_min = false;
        self.warning = None;
        self.wake.clear();
        let status = match target {
            PollTarget::Repo(repo) => self.poll_repo(repo, ctx).await?,
            PollTarget::Pr { repo, number } => self.poll_pr(repo, *number, ctx).await?,
        };
        // The cap comes with the target list, so no store read here can hide this poll's status.
        Ok(PollOutcome {
            status,
            rate: self.rate,
            skipped: self.skipped,
            truncated: self.truncated,
            pin_min: self.pin_min,
            cap: None,
            wake: std::mem::take(&mut self.wake),
            warning: self.warning.take(),
        })
    }

    async fn forget(&mut self, target: &PollTarget, ctx: &SourceCtx) -> Result<()> {
        // The trailing ':' keeps `o/r` from matching `o/r2`, and `#1` from matching `#12`.
        match target {
            PollTarget::Repo(repo) => {
                ctx.forget(&format!("repo:{repo}:")).await?;
                ctx.forget(&format!("pr:{repo}#")).await
            }
            PollTarget::Pr { repo, number } => {
                ctx.forget(&format!("pr:{repo}#{number}:")).await?;
                // A reopened PR has history from before: its first poll must be a baseline again.
                ctx.forget(&format!("repo:{repo}:fresh:{number}:")).await
            }
        }
    }
}

fn strip_query(path: &str) -> &str {
    path.split('?').next().unwrap_or_default()
}

pub(super) fn cursor_field(cursor: &Option<Value>, field: &str) -> Option<String> {
    cursor.as_ref()?.get(field)?.as_str().map(str::to_owned)
}

pub(super) fn open_pulls(cursor: Option<&Value>) -> Result<BTreeMap<u64, String>> {
    match cursor.and_then(|c| c.get("open")) {
        Some(v) => serde_json::from_value(v.clone()).context("corrupt open pull list"),
        None => Ok(BTreeMap::new()),
    }
}

/// `owner/repo` with GitHub's name characters only, so it cannot change the request path.
pub(super) fn valid_repo(repo: &str) -> bool {
    let ok = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    repo.split_once('/').is_some_and(|(o, r)| ok(o) && ok(r))
}

/// `YYYY-MM-DDTHH:MM:SSZ`, the only form GitHub sends; it also goes into the `since` query unescaped.
pub(super) fn is_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 20
        && b.iter().enumerate().all(|(i, c)| match i {
            4 | 7 => *c == b'-',
            10 => *c == b'T',
            13 | 16 => *c == b':',
            19 => *c == b'Z',
            _ => c.is_ascii_digit(),
        })
}

fn timestamp(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| is_timestamp(s))
}

fn max_updated(items: &[Value]) -> Option<String> {
    items
        .iter()
        .filter_map(|i| timestamp(&i["updated_at"]))
        .max()
        .map(str::to_owned)
}

/// `YYYY-MM-DDTHH:MM:SSZ` of an epoch second, comparable as a string with GitHub's timestamps.
fn timestamp_at(epoch_secs: u64) -> String {
    let s = epoch_secs % 86_400;
    format!(
        "{}T{:02}:{:02}:{:02}Z",
        ymd(epoch_secs),
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// UTC date of an epoch second (civil-from-days).
fn ymd(epoch_secs: u64) -> String {
    let z = epoch_secs / 86_400 + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + u64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

fn pr_number(html_url: &str) -> Option<u64> {
    let rest = &html_url[html_url.find("/pull/")? + "/pull/".len()..];
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

/// A missing association would pass `min_association` (null passes), so it is required here.
pub(super) fn actor(user: &Value, association: &Value) -> Option<Actor> {
    Some(Actor {
        login: user["login"].as_str()?.to_owned(),
        r#type: user["type"].as_str()?.to_owned(),
        association: Some(association.as_str()?.to_owned()),
    })
}

/// `key` must be present; `null` is a real "not set", a missing key is a broken item.
pub(super) fn present_ts(item: &Value, key: &str) -> Option<Option<String>> {
    match item.get(key)? {
        Value::Null => Some(None),
        v => timestamp(v).map(|s| Some(s.to_owned())),
    }
}

struct Comment<'a> {
    id: u64,
    updated_at: &'a str,
    created_at: &'a str,
    html_url: &'a str,
    /// `None` when the comment is not on a pull request.
    number: Option<u64>,
    actor: Actor,
    body: &'a str,
}

fn parse_comment(item: &Value) -> Option<Comment<'_>> {
    let html_url = item["html_url"].as_str()?;
    Some(Comment {
        id: item["id"].as_u64()?,
        updated_at: timestamp(&item["updated_at"])?,
        created_at: timestamp(&item["created_at"])?,
        html_url,
        number: pr_number(html_url),
        actor: actor(&item["user"], &item["author_association"])?,
        // A null body is an empty comment, not a broken item.
        body: match item.get("body")? {
            Value::Null => "",
            v => v.as_str()?,
        },
    })
}

fn comment_event(
    repo: &str,
    kind: CommentKind,
    c: &Comment<'_>,
    number: u64,
    edited: bool,
    raw: &Value,
) -> NewEvent {
    let (body, truncated) = truncate_body(c.body, BODY_LIMIT);
    let mut data = json!({ "comment_id": c.id, "body": body, "body_truncated": truncated });
    let login = &c.actor.login;
    let (kind_name, dedup_name, summary) = match (kind, edited) {
        (CommentKind::Issue, false) => (
            event::ISSUE_COMMENT_CREATED,
            "issue_comment",
            format!("{login} commented on {repo}#{number}"),
        ),
        (CommentKind::Issue, true) => (
            event::ISSUE_COMMENT_EDITED,
            "issue_comment",
            format!("{login} edited a comment on {repo}#{number}"),
        ),
        (CommentKind::Review, false) => (
            event::REVIEW_COMMENT_CREATED,
            "pull_request_review_comment",
            format!("{login} left a review comment on {repo}#{number}"),
        ),
        (CommentKind::Review, true) => (
            event::REVIEW_COMMENT_EDITED,
            "pull_request_review_comment",
            format!("{login} edited a review comment on {repo}#{number}"),
        ),
    };
    if kind == CommentKind::Review {
        data["path"] = raw["path"].clone();
        data["line"] = raw["line"].clone();
    }
    NewEvent {
        dedup_key: format!("github:{dedup_name}:{}:{}", c.id, c.updated_at),
        source: SOURCE.to_owned(),
        kind: kind_name.to_owned(),
        resource: format!("github/{repo}/pr/{number}"),
        actor: Some(c.actor.clone()),
        occurred_at: c.updated_at.to_owned(),
        summary,
        url: Some(c.html_url.to_owned()),
        data,
        raw: Some(raw.to_string()),
    }
}

/// What the seen row of a pull request remembers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PullSnap {
    state: String,
    merged_at: Option<String>,
    closed_at: Option<String>,
    head_sha: String,
}

struct Pull<'a> {
    number: u64,
    updated_at: &'a str,
    created_at: &'a str,
    html_url: &'a str,
    opener: Actor,
    snap: PullSnap,
}

fn parse_pull(item: &Value) -> Option<Pull<'_>> {
    Some(Pull {
        number: item["number"].as_u64()?,
        updated_at: timestamp(&item["updated_at"])?,
        created_at: timestamp(&item["created_at"])?,
        html_url: item["html_url"].as_str()?,
        opener: actor(&item["user"], &item["author_association"])?,
        snap: PullSnap {
            state: item["state"].as_str()?.to_owned(),
            merged_at: present_ts(item, "merged_at")?,
            closed_at: present_ts(item, "closed_at")?,
            head_sha: item["head"]["sha"].as_str()?.to_owned(),
        },
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transition {
    Opened,
    Closed,
    Merged,
    Reopened,
}

/// Time before which every item already existed at the repository baseline.
#[derive(Debug, Clone, PartialEq)]
struct BaselineMark {
    at: String,
    /// Taken from the clock because the list was empty, so an item of that very second is new;
    /// otherwise `at` is an item's own time and that item was in the baseline.
    from_clock: bool,
}

impl BaselineMark {
    fn covers(&self, created_at: &str) -> bool {
        if self.from_clock {
            created_at < self.at.as_str()
        } else {
            created_at <= self.at.as_str()
        }
    }

    fn load(cursor: &Option<Value>) -> Option<Self> {
        let at = cursor_field(cursor, "baseline").filter(|b| is_timestamp(b))?;
        let from_clock = cursor.as_ref()?.get("baseline_empty") == Some(&Value::Bool(true));
        Some(BaselineMark { at, from_clock })
    }

    fn store(mark: &Option<Self>, cursor: &mut Value) {
        if let Some(m) = mark {
            cursor["baseline"] = json!(m.at);
            cursor["baseline_empty"] = json!(m.from_clock);
        }
    }
}

/// Without a seen row, an item counts as existing at the last poll when it was created no later
/// than the repository baseline (it predates the baseline, so it never got a row), or when it is
/// older than `cutoff` (now − seen retention, so its row may have expired) and strictly older than
/// the previous high-water mark (strict: a newcomer in that second is new). A seen row is written
/// no earlier than `created_at`, so a newer item without one was never handled, even if listed late.
fn existed_before(
    created_at: &str,
    old_hw: Option<&str>,
    cutoff: &str,
    baseline: Option<&BaselineMark>,
) -> bool {
    let older_than_hw = old_hw.is_some_and(|h| created_at < h);
    match baseline {
        Some(b) => b.covers(created_at) || (created_at < cutoff && older_than_hw),
        // A cursor from before the baseline mark existed: rather a missed event than a duplicate.
        None => older_than_hw,
    }
}

/// Stand-in for an expired snapshot: open with the remembered head if it was in the open list,
/// else closed exactly as it is now, so that "closed before, closed now" yields no new `merged`.
fn assumed_snapshot(open_head: Option<&String>, now: &PullSnap) -> PullSnap {
    match open_head {
        Some(head) => PullSnap {
            state: "open".to_owned(),
            merged_at: None,
            closed_at: None,
            head_sha: head.clone(),
        },
        None => PullSnap {
            state: "closed".to_owned(),
            ..now.clone()
        },
    }
}

/// A merge yields `Merged` only; `Closed` means closed without merge.
fn pull_transitions(prev: Option<&PullSnap>, new: &PullSnap) -> Vec<Transition> {
    let mut out = Vec::new();
    let closed_now = |prev_closed: Option<&String>| {
        new.closed_at.is_some() && new.closed_at.as_ref() != prev_closed
    };
    match prev {
        None => out.push(Transition::Opened),
        Some(p) if p.state == "closed" && new.state == "open" => out.push(Transition::Reopened),
        Some(_) => {}
    }
    let (prev_merged, prev_closed) = prev.map_or((None, None), |p| {
        (p.merged_at.as_ref(), p.closed_at.as_ref())
    });
    if new.merged_at.is_some() {
        if prev_merged.is_none() {
            out.push(Transition::Merged);
        }
    } else if new.state == "closed" && closed_now(prev_closed) {
        out.push(Transition::Closed);
    }
    out
}

fn pull_event(repo: &str, p: &Pull<'_>, t: Transition, raw: &Value) -> NewEvent {
    let n = p.number;
    let snap = &p.snap;
    let base = format!("github:pull_request:{repo}#{n}");
    // `closed_now`/`Merged` guarantee these are set; fall back to `updated_at` defensively.
    let at = |v: &Option<String>| v.clone().unwrap_or_else(|| p.updated_at.to_owned());
    let (kind, dedup, occurred_at, actor, summary) = match t {
        Transition::Opened => (
            event::PULL_REQUEST_OPENED,
            format!("{base}:opened:{}", p.created_at),
            p.created_at.to_owned(),
            Some(p.opener.clone()),
            format!("{} opened {repo}#{n}", p.opener.login),
        ),
        Transition::Merged => {
            let at = at(&snap.merged_at);
            (
                event::PULL_REQUEST_MERGED,
                format!("{base}:merged:{at}"),
                at,
                None,
                format!("{repo}#{n} was merged"),
            )
        }
        Transition::Closed => {
            let at = at(&snap.closed_at);
            (
                event::PULL_REQUEST_CLOSED,
                format!("{base}:closed:{at}"),
                at,
                None,
                format!("{repo}#{n} was closed without merging"),
            )
        }
        Transition::Reopened => (
            event::PULL_REQUEST_REOPENED,
            format!("{base}:reopened:{}", p.updated_at),
            p.updated_at.to_owned(),
            None,
            format!("{repo}#{n} was reopened"),
        ),
    };
    // Actor-less events skip the author filter, so their data holds no string people outside the
    // repository can pick or create (branch names, workflow names, logins); never title or body.
    let mut data = json!({ "number": n, "head_sha": snap.head_sha, "draft": raw["draft"] });
    if t == Transition::Opened {
        data["head_ref"] = raw["head"]["ref"].clone();
        data["base_ref"] = raw["base"]["ref"].clone();
    }
    NewEvent {
        dedup_key: dedup,
        source: SOURCE.to_owned(),
        kind: kind.to_owned(),
        resource: format!("github/{repo}/pr/{n}"),
        actor,
        occurred_at,
        summary,
        url: Some(p.html_url.to_owned()),
        data,
        raw: Some(raw.to_string()),
    }
}

struct Run<'a> {
    id: u64,
    attempt: u64,
    updated_at: &'a str,
    head_sha: &'a str,
    html_url: &'a str,
    /// `None` = no conclusion reported.
    conclusion: Option<&'a str>,
    /// First entry of `pull_requests[]`, if any.
    pr: Option<u64>,
}

fn parse_run(item: &Value) -> Option<Run<'_>> {
    Some(Run {
        id: item["id"].as_u64()?,
        attempt: item["run_attempt"].as_u64()?,
        updated_at: timestamp(&item["updated_at"])?,
        head_sha: item["head_sha"].as_str()?,
        html_url: item["html_url"].as_str()?,
        conclusion: match item.get("conclusion")? {
            Value::Null => None,
            v => Some(v.as_str()?),
        },
        // Missing (not empty) would wrongly send the run to the head-sha guess.
        pr: match item.get("pull_requests")?.as_array()?.first() {
            Some(p) => Some(p["number"].as_u64()?),
            None => None,
        },
    })
}

fn run_event(repo: &str, r: &Run<'_>, pr: Option<u64>, raw: &Value) -> NewEvent {
    let conclusion = r.conclusion.unwrap_or("unknown");
    // Actor-less events skip the author filter, so `data` holds no text an outsider can pick:
    // workflow name and head branch can come from a fork, `triggering_actor` is any login.
    let mut data = json!({
        "run_id": r.id,
        "run_attempt": r.attempt,
        "conclusion": r.conclusion,
        "head_sha": r.head_sha,
        "event": raw["event"],
    });
    if let Some(id) = raw["workflow_id"].as_u64() {
        data["workflow_id"] = id.into();
    }
    NewEvent {
        dedup_key: format!("github:workflow_run:{}:{}", r.id, r.attempt),
        source: SOURCE.to_owned(),
        kind: event::WORKFLOW_RUN_COMPLETED.to_owned(),
        resource: match pr {
            Some(n) => format!("github/{repo}/pr/{n}"),
            None => format!("github/{repo}"),
        },
        actor: None,
        occurred_at: r.updated_at.to_owned(),
        summary: format!(
            "workflow run {} (attempt {}) in {repo} completed: {conclusion}",
            r.id, r.attempt
        ),
        url: Some(r.html_url.to_owned()),
        data,
        raw: Some(raw.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_at_formats_like_github() {
        assert_eq!(timestamp_at(0), "1970-01-01T00:00:00Z");
        assert_eq!(timestamp_at(1_796_169_600), "2026-12-02T00:00:00Z");
        assert_eq!(timestamp_at(1_796_169_600 + 86_399), "2026-12-02T23:59:59Z");
        assert_eq!(timestamp_at(951_868_800 - 1), "2000-02-29T23:59:59Z");
        assert!(is_timestamp(&timestamp_at(4_107_542_400 + 3_723)));
        assert_eq!(timestamp_at(4_107_542_400 + 3_723), "2100-03-01T01:02:03Z");
    }

    #[test]
    fn ymd_handles_leap_years_and_boundaries() {
        let cases = [
            (0, "1970-01-01"),
            (86_399, "1970-01-01"),
            (951_782_400, "2000-02-29"),
            (951_868_800, "2000-03-01"),
            (1_709_164_800, "2024-02-29"),
            (1_735_603_200, "2024-12-31"),
            (1_735_689_600, "2025-01-01"),
            (4_107_542_400, "2100-03-01"),
        ];
        for (secs, want) in cases {
            assert_eq!(ymd(secs), want, "{secs}");
        }
    }

    #[test]
    fn timestamps_and_repo_names_are_strict() {
        assert!(is_timestamp("2026-12-02T08:56:02Z"));
        assert!(!is_timestamp("2026-12-02T08:56:02+09:00"));
        assert!(!is_timestamp("2026-12-02T08:56:0&Z"));
        assert!(valid_repo("EinSofINTEREST/hook.hub-1_x"));
        for bad in ["o", "o/", "/r", "o/r/x", "../r", "o/r?x", "o/r#1"] {
            assert!(!valid_repo(bad), "{bad}");
        }
        assert_eq!(
            pr_number("https://github.com/o/r/pull/12#issuecomment-1"),
            Some(12)
        );
        assert_eq!(pr_number("https://github.com/o/r/pull/7"), Some(7));
        assert_eq!(pr_number("https://github.com/o/r/issues/12#x"), None);
    }

    fn snap(state: &str, merged: Option<&str>, closed: Option<&str>) -> PullSnap {
        PullSnap {
            state: state.into(),
            merged_at: merged.map(Into::into),
            closed_at: closed.map(Into::into),
            head_sha: "abc".into(),
        }
    }

    #[test]
    fn pull_state_diff() {
        use Transition::*;
        let open = snap("open", None, None);
        let closed = snap("closed", None, Some("T1"));
        let merged = snap("closed", Some("T1"), Some("T1"));
        assert_eq!(pull_transitions(None, &open), [Opened]);
        assert_eq!(pull_transitions(None, &merged), [Opened, Merged]);
        assert_eq!(pull_transitions(Some(&open), &open), []);
        assert_eq!(pull_transitions(Some(&open), &merged), [Merged]);
        assert_eq!(pull_transitions(Some(&open), &closed), [Closed]);
        assert_eq!(pull_transitions(Some(&closed), &open), [Reopened]);
        assert_eq!(pull_transitions(Some(&merged), &merged), []);
        assert_eq!(pull_transitions(Some(&closed), &closed), []);
        let reclosed = snap("closed", None, Some("T2"));
        assert_eq!(pull_transitions(Some(&closed), &reclosed), [Closed]);
        let mut pushed = open.clone();
        pushed.head_sha = "def".into();
        assert_eq!(pull_transitions(Some(&open), &pushed), []);
    }

    #[test]
    fn comment_event_fields_and_truncation() {
        let item = json!({
            "id": 5, "updated_at": "2026-12-02T08:56:02Z", "created_at": "2026-12-01T00:00:00Z",
            "html_url": "https://github.com/o/r/pull/12#issuecomment-5",
            "user": { "login": "alice", "type": "User" }, "author_association": "MEMBER",
            "body": "x".repeat(BODY_LIMIT + 10),
        });
        let c = parse_comment(&item).unwrap();
        let e = comment_event("o/r", CommentKind::Issue, &c, 12, false, &item);
        assert_eq!(e.kind, event::ISSUE_COMMENT_CREATED);
        assert_eq!(e.dedup_key, "github:issue_comment:5:2026-12-02T08:56:02Z");
        assert_eq!(e.resource, "github/o/r/pr/12");
        assert_eq!(e.summary, "alice commented on o/r#12");
        assert_eq!(e.actor.unwrap().association.as_deref(), Some("MEMBER"));
        assert_eq!(e.data["body"].as_str().unwrap().len(), BODY_LIMIT);
        assert_eq!(e.data["body_truncated"], true);
        assert!(!e.summary.contains('x'));

        let review = json!({
            "id": 6, "updated_at": "2026-12-02T08:56:03Z", "created_at": "2026-12-01T00:00:00Z",
            "html_url": "https://github.com/o/r/pull/3#discussion_r6",
            "user": { "login": "bob", "type": "Bot" }, "author_association": "NONE",
            "body": "secret plan", "path": "src/a.rs", "line": 4,
        });
        let c = parse_comment(&review).unwrap();
        let e = comment_event("o/r", CommentKind::Review, &c, 3, true, &review);
        assert_eq!(e.kind, event::REVIEW_COMMENT_EDITED);
        assert_eq!(
            e.dedup_key,
            "github:pull_request_review_comment:6:2026-12-02T08:56:03Z"
        );
        assert_eq!(e.data["path"], "src/a.rs");
        assert_eq!(e.data["line"], 4);
        assert_eq!(e.data["body_truncated"], false);
        assert!(!e.summary.contains("secret"));

        let no_user =
            json!({ "id": 7, "updated_at": "2026-12-02T08:56:03Z", "html_url": "u", "user": null });
        assert!(parse_comment(&no_user).is_none());
    }

    /// Outsider-chosen strings, each tagged so a leak names its field.
    const MARKS: [&str; 7] = [
        "MK-BASEREF",
        "MK-TITLE",
        "MK-BODY",
        "MK-HEADREF",
        "MK-WFNAME",
        "MK-BRANCH",
        "MK-TRIGGER",
    ];

    fn visible(e: &NewEvent) -> String {
        // Everything delivered except `raw`.
        format!("{} {} {:?} {:?}", e.summary, e.data, e.url, e.actor)
    }

    #[test]
    fn actor_less_events_carry_no_external_text() {
        let item = json!({
            "number": 9, "state": "closed", "title": "MK-TITLE", "body": "MK-BODY",
            "updated_at": "2026-12-02T10:00:00Z", "created_at": "2026-12-01T10:00:00Z",
            "merged_at": "2026-12-02T10:00:00Z", "closed_at": "2026-12-02T10:00:00Z",
            "html_url": "https://github.com/o/r/pull/9", "draft": false,
            "head": { "sha": "abc", "ref": "MK-HEADREF" }, "base": { "ref": "MK-BASEREF" },
            "user": { "login": "alice", "type": "User" }, "author_association": "OWNER",
        });
        let p = parse_pull(&item).unwrap();
        let merged = pull_event("o/r", &p, Transition::Merged, &item);
        assert_eq!(
            merged.dedup_key,
            "github:pull_request:o/r#9:merged:2026-12-02T10:00:00Z"
        );
        for t in [Transition::Merged, Transition::Closed, Transition::Reopened] {
            let e = pull_event("o/r", &p, t, &item);
            assert_eq!(e.actor, None);
            let v = visible(&e);
            assert!(MARKS.iter().all(|m| !v.contains(m)), "{t:?}: {v}");
            assert!(
                e.raw.unwrap().contains("MK-HEADREF"),
                "raw keeps the original"
            );
        }
        let opened = pull_event("o/r", &p, Transition::Opened, &item);
        assert_eq!(
            opened.dedup_key,
            "github:pull_request:o/r#9:opened:2026-12-01T10:00:00Z"
        );
        assert_eq!(opened.actor.as_ref().unwrap().login, "alice");
        assert_eq!(opened.summary, "alice opened o/r#9");
        // `opened` has an actor, so the author filter guards its head_ref.
        assert_eq!(opened.data["head_ref"], "MK-HEADREF");
        assert_eq!(opened.data["base_ref"], "MK-BASEREF");
        let v = visible(&opened);
        assert!(!v.contains("MK-TITLE") && !v.contains("MK-BODY"), "{v}");

        let run = json!({
            "id": 77, "run_attempt": 2, "updated_at": "2026-12-02T11:00:00Z", "head_sha": "abc",
            "html_url": "https://github.com/o/r/actions/runs/77", "name": "MK-WFNAME",
            "conclusion": "success", "workflow_id": 31, "head_branch": "MK-BRANCH",
            "event": "push", "triggering_actor": { "login": "MK-TRIGGER" }, "pull_requests": [],
        });
        let r = parse_run(&run).unwrap();
        let e = run_event("o/r", &r, None, &run);
        assert_eq!(e.dedup_key, "github:workflow_run:77:2");
        assert_eq!(e.resource, "github/o/r");
        assert_eq!(e.actor, None);
        assert_eq!(e.data["workflow_id"], 31);
        assert_eq!(e.data["conclusion"], "success");
        let v = visible(&e);
        assert!(MARKS.iter().all(|m| !v.contains(m)), "{v}");
    }

    #[test]
    fn missing_keys_are_not_read_as_null() {
        let pull = json!({
            "number": 9, "state": "closed", "updated_at": "2026-12-02T10:00:00Z",
            "created_at": "2026-12-01T10:00:00Z", "merged_at": null,
            "closed_at": "2026-12-02T10:00:00Z", "html_url": "u", "head": { "sha": "a" },
            "user": { "login": "alice", "type": "User" }, "author_association": "OWNER",
        });
        assert!(parse_pull(&pull).is_some(), "null merged_at is fine");
        for key in [
            "merged_at",
            "closed_at",
            "state",
            "author_association",
            "user",
        ] {
            let mut p = pull.clone();
            p.as_object_mut().unwrap().remove(key);
            assert!(parse_pull(&p).is_none(), "missing {key}");
        }
        let run = json!({
            "id": 1, "run_attempt": 1, "updated_at": "2026-12-02T11:00:00Z", "head_sha": "a",
            "html_url": "u", "conclusion": null, "pull_requests": [],
        });
        assert!(parse_run(&run).is_some());
        for key in ["conclusion", "pull_requests", "run_attempt"] {
            let mut r = run.clone();
            r.as_object_mut().unwrap().remove(key);
            assert!(parse_run(&r).is_none(), "missing {key}");
        }
        let comment = json!({
            "id": 1, "updated_at": "2026-12-02T11:00:00Z", "html_url": "u", "body": null, "created_at": "2026-12-01T00:00:00Z",
            "user": { "login": "a", "type": "User" }, "author_association": "NONE",
        });
        assert!(parse_comment(&comment).is_some());
        for key in ["body", "author_association", "created_at"] {
            let mut c = comment.clone();
            c.as_object_mut().unwrap().remove(key);
            assert!(parse_comment(&c).is_none(), "missing {key}");
        }
    }
}
