//! Pull request target of the GitHub source: reviews, check runs and the synthetic
//! `checks_completed` (design §1, §2). All store keys of one PR start with `pr:{o}/{r}#{n}:`.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::poll::{
    Fetched, GithubPoller, MAX_PAGES, Page, SOURCE, Step, actor, cursor_field, is_timestamp,
    open_pulls, present_ts, valid_repo,
};
use crate::event::{self, Actor, BODY_LIMIT, NewEvent, truncate_body};
use crate::source::{Batch, PollStatus, PollTarget, SeenUpdate, SourceCtx};

/// Interval cap of a target an active subscription names.
pub const SUBSCRIBED_CAP: Duration = Duration::from_secs(30);
const PER_PAGE: usize = 100;
const CHECKS_UNREADABLE: &str = "token cannot read check runs (needs Checks: read)";
const RUNS_UNREADABLE: &str = "token cannot read workflow runs (needs Actions: read)";
/// Conclusions that make `checks_completed` a failure; `neutral` and `skipped` count as success.
const FAILING: [&str; 5] = [
    "failure",
    "timed_out",
    "cancelled",
    "action_required",
    "startup_failure",
];

/// `SUBSCRIBED_CAP` when a subscription resource names `target`: the exact PR path for a PR
/// target; the repository alone or followed by glob-only segments (`/**`, `/*`) for a repository.
pub fn subscribed_cap<'a>(
    target: &PollTarget,
    resources: impl IntoIterator<Item = &'a str>,
) -> Option<Duration> {
    let names = |res: &str| match target {
        PollTarget::Pr { repo, number } => res == format!("github/{repo}/pr/{number}"),
        PollTarget::Repo(repo) => {
            event::watch_target(Some(res)).as_deref() == Some(repo.as_str()) && {
                // `watch_target` matched, so `res` starts with exactly `github/{repo}`.
                let rest = &res["github/".len() + repo.len()..];
                rest.split('/')
                    .skip(1)
                    .all(|seg| !seg.is_empty() && seg.bytes().all(|b| b == b'*'))
            }
        }
    };
    resources.into_iter().any(names).then_some(SUBSCRIBED_CAP)
}

/// A full commit sha: the only head form that goes into a request path.
fn is_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

struct Review<'a> {
    id: u64,
    state: &'a str,
    /// `None` = not submitted yet.
    submitted_at: Option<String>,
    html_url: &'a str,
    actor: Actor,
    body: &'a str,
}

fn parse_review(item: &Value) -> Option<Review<'_>> {
    let state = item["state"].as_str()?;
    Some(Review {
        id: item["id"].as_u64()?,
        state,
        // A pending review has no `submitted_at` key at all.
        submitted_at: if state == "PENDING" {
            None
        } else {
            present_ts(item, "submitted_at")?
        },
        html_url: item["html_url"].as_str()?,
        actor: actor(&item["user"], &item["author_association"])?,
        body: match item.get("body")? {
            Value::Null => "",
            v => v.as_str()?,
        },
    })
}

fn review_event(repo: &str, n: u64, r: &Review<'_>, submitted_at: &str, raw: &Value) -> NewEvent {
    let (body, truncated) = truncate_body(r.body, BODY_LIMIT);
    NewEvent {
        dedup_key: format!("github:pull_request_review:{}", r.id),
        source: SOURCE.to_owned(),
        kind: event::REVIEW_SUBMITTED.to_owned(),
        resource: format!("github/{repo}/pr/{n}"),
        actor: Some(r.actor.clone()),
        occurred_at: submitted_at.to_owned(),
        summary: format!("{} {} on {repo}#{n}", r.actor.login, r.state),
        url: Some(r.html_url.to_owned()),
        data: json!({
            "review_id": r.id,
            "state": r.state,
            "body": body,
            "body_truncated": truncated,
            "commit_id": raw["commit_id"],
        }),
        raw: Some(raw.to_string()),
    }
}

struct CheckRun<'a> {
    id: u64,
    status: &'a str,
    /// Set exactly when `status` is `completed`, together with `completed_at`.
    done: Option<(&'a str, String)>,
    html_url: &'a str,
}

fn parse_check(item: &Value) -> Option<CheckRun<'_>> {
    let status = item["status"].as_str()?;
    let conclusion = match item.get("conclusion")? {
        Value::Null => None,
        v => Some(v.as_str()?),
    };
    let completed_at = present_ts(item, "completed_at")?;
    Some(CheckRun {
        id: item["id"].as_u64()?,
        status,
        done: if status == "completed" {
            // A completed run without a conclusion or time is broken, not "unknown".
            Some((conclusion?, completed_at?))
        } else {
            None
        },
        html_url: item["html_url"].as_str()?,
    })
}

fn check_event(
    repo: &str,
    n: u64,
    head: &str,
    c: &CheckRun<'_>,
    (conclusion, completed_at): (&str, &str),
    raw: &Value,
) -> NewEvent {
    // Actor-less: no check name, app slug or output — a fork's workflow file picks those.
    NewEvent {
        // Per PR: two open PRs with the same head see the same check run, and each needs its event.
        dedup_key: format!("github:check_run:{repo}#{n}:{}", c.id),
        source: SOURCE.to_owned(),
        kind: event::CHECK_RUN_COMPLETED.to_owned(),
        resource: format!("github/{repo}/pr/{n}"),
        actor: None,
        occurred_at: completed_at.to_owned(),
        summary: format!("check run {} on {repo}#{n} completed: {conclusion}", c.id),
        url: Some(c.html_url.to_owned()),
        data: json!({
            "check_run_id": c.id,
            "conclusion": conclusion,
            "head_sha": head,
            "app_id": raw["app"]["id"],
        }),
        raw: Some(raw.to_string()),
    }
}

/// The check runs of one head, as last read.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ChecksState {
    /// At least one run, every run completed, and the list was read whole.
    done: bool,
    /// Some run is queued or in progress.
    pending: bool,
    total: usize,
    max_id: u64,
    /// Completed runs per conclusion.
    counts: BTreeMap<String, usize>,
    last_completed_at: Option<String>,
}

fn summarize(runs: &[CheckRun<'_>], whole: bool) -> ChecksState {
    let mut s = ChecksState {
        total: runs.len(),
        ..ChecksState::default()
    };
    for r in runs {
        s.max_id = s.max_id.max(r.id);
        match &r.done {
            Some((conclusion, at)) => {
                *s.counts.entry((*conclusion).to_owned()).or_default() += 1;
                if s.last_completed_at.as_ref().is_none_or(|l| at > l) {
                    s.last_completed_at = Some(at.clone());
                }
            }
            None => s.pending = true,
        }
    }
    s.done = whole && !runs.is_empty() && !s.pending;
    s
}

/// Latest time handled in a list and the ids handled at exactly that time. Kept in the cursor,
/// which retention never purges, so an item whose seen row expired is not taken for a new one.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct HighWater {
    at: Option<String>,
    ids: Vec<u64>,
}

impl HighWater {
    /// From a stored cursor; a value that is not a GitHub timestamp is dropped.
    fn load(v: Option<&Value>) -> Result<Self> {
        let mut hw: Self = match v {
            Some(v) => serde_json::from_value(v.clone()).context("corrupt high-water mark")?,
            None => Self::default(),
        };
        if !hw.at.as_deref().is_some_and(is_timestamp) {
            hw = Self::default();
        }
        Ok(hw)
    }

    /// The item was handled before and its seen row may be gone. Only items older than `cutoff`
    /// (now − seen retention) qualify: a seen row is written when its item is handled, which is no
    /// earlier than the item's time, so a newer item without one has never been seen.
    fn lost(&self, at: &str, id: u64, cutoff: &str) -> bool {
        at < cutoff && self.covers(at, id)
    }

    /// Same second only counts the ids handled in it, so a newcomer in that second is not lost.
    fn covers(&self, at: &str, id: u64) -> bool {
        self.at
            .as_deref()
            .is_some_and(|h| at < h || (at == h && self.ids.contains(&id)))
    }

    fn advance(&mut self, at: &str, id: u64) {
        match self.at.as_deref() {
            Some(h) if at < h => {}
            Some(h) if at == h => {
                if !self.ids.contains(&id) {
                    self.ids.push(id);
                }
            }
            _ => {
                self.at = Some(at.to_owned());
                self.ids = vec![id];
            }
        }
    }
}

/// Workflow runs of one head, as far as they could be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum RunsState {
    /// None left unfinished (also: no runs at all).
    Done,
    /// At least one run is not completed yet.
    Running,
    /// Not readable, cut off at the page cap, or an item without a status.
    Unknown,
}

/// Checks cursor of one PR; reset when the head moves.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ChecksCursor {
    etag: Option<String>,
    head_sha: String,
    /// `max_id` of a set seen complete once; one more poll in the same state emits.
    first_met: Option<u64>,
    /// `max_id` whose `checks_completed` was emitted (or recorded at the baseline).
    emitted: Option<u64>,
    state: ChecksState,
    /// Over `completed_at` of this head's runs.
    #[serde(default)]
    hw: HighWater,
}

/// Advances the two-poll rule for the current `c.state`; true = emit `checks_completed` now.
fn step_completion(c: &mut ChecksCursor, met: bool, baseline: bool) -> bool {
    if !met {
        c.first_met = None;
        return false;
    }
    let id = c.state.max_id;
    if c.emitted == Some(id) {
        return false;
    }
    if baseline || c.first_met == Some(id) {
        c.first_met = None;
        c.emitted = Some(id);
        return !baseline;
    }
    c.first_met = Some(id);
    false
}

fn checks_completed_event(repo: &str, n: u64, head: &str, s: &ChecksState) -> NewEvent {
    let failed = s.counts.keys().any(|k| FAILING.contains(&k.as_str()));
    let conclusion = if failed { "failure" } else { "success" };
    let success = s.counts.get("success").copied().unwrap_or(0);
    NewEvent {
        dedup_key: format!("github:checks_completed:{repo}#{n}@{head}:{}", s.max_id),
        source: SOURCE.to_owned(),
        kind: event::CHECKS_COMPLETED.to_owned(),
        resource: format!("github/{repo}/pr/{n}"),
        actor: None,
        // `done` means every run had a completion time, so this is always set.
        occurred_at: s.last_completed_at.clone().unwrap_or_default(),
        summary: format!(
            "checks on {repo}#{n} completed: {conclusion} ({success}/{} success)",
            s.total
        ),
        url: Some(format!("https://github.com/{repo}/pull/{n}/checks")),
        data: json!({
            "head_sha": head,
            "total": s.total,
            "counts": s.counts,
            "conclusion": conclusion,
        }),
        raw: None,
    }
}

impl GithubPoller {
    pub(super) async fn poll_pr(
        &mut self,
        repo: &str,
        n: u64,
        ctx: &SourceCtx,
    ) -> Result<PollStatus> {
        ensure!(valid_repo(repo), "invalid repository name '{repo}'");
        let open = open_pulls(ctx.cursor(&format!("repo:{repo}:pulls")).await?.as_ref())?;
        // Closed since the last target sync; the next sync forgets this target.
        let Some(head) = open.get(&n) else {
            return Ok(PollStatus::Unchanged);
        };
        ensure!(is_sha(head), "invalid head sha for {repo}#{n}");
        let pfx = format!("pr:{repo}#{n}:");
        // Opened after the repository baseline: everything on it is new, so no baseline of its own.
        let fresh = ctx
            .seen(&format!("repo:{repo}:fresh:{n}:"))
            .await?
            .is_some();
        let mut changed = match self.reviews(repo, n, &pfx, fresh, ctx).await? {
            Ok(c) => c,
            Err(s) => return Ok(s),
        };
        match self.checks(repo, n, head, &pfx, fresh, ctx).await? {
            Ok(c) => changed |= c,
            Err(s) => return Ok(s),
        }
        Ok(if changed {
            PollStatus::Changed
        } else {
            PollStatus::Unchanged
        })
    }

    async fn reviews(
        &mut self,
        repo: &str,
        n: u64,
        pfx: &str,
        fresh: bool,
        ctx: &SourceCtx,
    ) -> Result<Step> {
        let key = format!("{pfx}reviews");
        let cursor = ctx.cursor(&key).await?;
        let baseline = cursor.is_none() && !fresh;
        let etag = cursor_field(&cursor, "etag");
        let old_hw = HighWater::load(cursor.as_ref().and_then(|c| c.get("hw")))?;
        let mut hw = old_hw.clone();
        let cutoff = self.seen_cutoff();
        let path = format!("/repos/{repo}/pulls/{n}/reviews?per_page={PER_PAGE}");
        let (items, etag) = match self
            .fetch(path, etag.as_deref(), MAX_PAGES, |_| false)
            .await?
        {
            Fetched::Items { items, etag } => (items, etag),
            Fetched::NotModified => return Ok(Ok(false)),
            Fetched::Stop(s) => return Ok(Err(s)),
        };
        // Reviews come oldest first, so a new one past page 1 leaves page 1 unchanged: a 304 on
        // page 1 would hide it. Multi-page lists are read unconditionally.
        let etag = if items.len() >= PER_PAGE { None } else { etag };
        let mut batch = Batch::default();
        for item in &items {
            let Some(r) = parse_review(item) else {
                self.skipped += 1;
                continue;
            };
            // Not submitted yet: it becomes an event once it is.
            let Some(submitted_at) = r.submitted_at.as_deref() else {
                continue;
            };
            hw.advance(submitted_at, r.id);
            let seen_key = format!("{pfx}review:{}", r.id);
            let prev = ctx.seen(&seen_key).await?;
            if prev.as_deref() == Some(r.state) {
                continue;
            }
            // A later state of a known review (e.g. dismissed) is not an event in v1. A lost seen
            // row is written again below.
            if prev.is_none() && !baseline && !old_hw.lost(submitted_at, r.id, &cutoff) {
                batch
                    .events
                    .push(review_event(repo, n, &r, submitted_at, item));
            }
            batch.seen.push(SeenUpdate {
                object_key: seen_key,
                version: r.state.to_owned(),
            });
        }
        batch.cursors.push((key, json!({ "etag": etag, "hw": hw })));
        Ok(Ok(ctx.commit(batch).await?.inserted > 0))
    }

    async fn checks(
        &mut self,
        repo: &str,
        n: u64,
        head: &str,
        pfx: &str,
        fresh: bool,
        ctx: &SourceCtx,
    ) -> Result<Step> {
        let key = format!("{pfx}checks");
        let stored = ctx.cursor(&key).await?;
        let baseline = stored.is_none() && !fresh;
        let mut c: ChecksCursor = match stored {
            Some(v) => serde_json::from_value(v).context("corrupt checks cursor")?,
            None => ChecksCursor::default(),
        };
        if c.head_sha != head {
            // A new commit: its check runs are all new, and the old head's state no longer applies.
            c = ChecksCursor {
                head_sha: head.to_owned(),
                ..ChecksCursor::default()
            };
        }
        // `latest` (GitHub's default, spelled out) drops runs a re-run replaced, so a passing re-run
        // makes the conclusion a success.
        let path =
            format!("/repos/{repo}/commits/{head}/check-runs?filter=latest&per_page={PER_PAGE}");
        let mut batch = Batch::default();
        match self
            .get_page(&path, c.etag.as_deref(), Some("check_runs"))
            .await?
        {
            Page::Items { items, etag, next } => {
                // shortcut: only the first 100 check runs are read and such a head never counts as
                // done; follow the pages if a head ever has more.
                if next.is_some() {
                    self.truncated += 1;
                }
                let mut whole = next.is_none();
                let mut runs = Vec::new();
                let old_hw = c.hw.clone();
                let cutoff = self.seen_cutoff();
                for item in &items {
                    let Some(cr) = parse_check(item) else {
                        self.skipped += 1;
                        whole = false;
                        continue;
                    };
                    let seen_key = format!("{pfx}check:{}", cr.id);
                    if let Some((_, at)) = &cr.done {
                        c.hw.advance(at, cr.id);
                    }
                    let prev = ctx.seen(&seen_key).await?;
                    if prev.as_deref() != Some(cr.status) {
                        // As with reviews: a lost seen row is not a new completion.
                        if let Some((conclusion, at)) = &cr.done
                            && !baseline
                            && !(prev.is_none() && old_hw.lost(at, cr.id, &cutoff))
                        {
                            let e = check_event(repo, n, head, &cr, (conclusion, at), item);
                            batch.events.push(e);
                        }
                        batch.seen.push(SeenUpdate {
                            object_key: seen_key,
                            version: cr.status.to_owned(),
                        });
                    }
                    runs.push(cr);
                }
                c.etag = etag;
                c.state = summarize(&runs, whole);
            }
            // Same list as last time: `c.state` still holds.
            Page::NotModified => {}
            // Reviews are already stored; only the checks half of this target is blind.
            Page::Stop(PollStatus::Unreadable) => {
                self.warning = Some(CHECKS_UNREADABLE.to_owned());
                // Not confirmed this time: the two polls in a row start over.
                if c.first_met.take().is_some() {
                    batch.cursors.push((key, serde_json::to_value(&c)?));
                    ctx.commit(batch).await?;
                }
                return Ok(Ok(false));
            }
            Page::Stop(s) => return Ok(Err(s)),
        }
        // The check observations stand on their own: a failing runs lookup must not drop them.
        batch.cursors.push((key.clone(), serde_json::to_value(&c)?));
        let mut changed = ctx.commit(batch).await?.inserted > 0;

        let mut batch = Batch::default();
        let mut met = c.state.done;
        let mut runs_running = false;
        // Workflow runs are read only when the check runs alone are complete, to save requests.
        if met && c.emitted != Some(c.state.max_id) {
            match self.head_runs(repo, head, pfx, ctx, &mut batch).await? {
                Ok(runs) => {
                    runs_running = runs == RunsState::Running;
                    met = runs == RunsState::Done;
                }
                Err(s) => return Ok(Err(s)),
            }
        }
        // Only known progress pins: an unreadable or cut-off run list would otherwise poll at min forever.
        self.pin_min |= c.state.pending || runs_running;
        if step_completion(&mut c, met, baseline) {
            batch
                .events
                .push(checks_completed_event(repo, n, head, &c.state));
        }
        batch.cursors.push((key, serde_json::to_value(&c)?));
        changed |= ctx.commit(batch).await?.inserted > 0;
        Ok(Ok(changed))
    }

    /// State of `head`'s workflow runs (S12: a workflow whose jobs have no check run yet still
    /// shows up here). `Err` ends the poll.
    async fn head_runs(
        &mut self,
        repo: &str,
        head: &str,
        pfx: &str,
        ctx: &SourceCtx,
        batch: &mut Batch,
    ) -> Result<std::result::Result<RunsState, PollStatus>> {
        let key = format!("{pfx}runs");
        let cursor = ctx.cursor(&key).await?;
        let same_head = cursor_field(&cursor, "head_sha").as_deref() == Some(head);
        let etag = cursor_field(&cursor, "etag").filter(|_| same_head);
        let path = format!("/repos/{repo}/actions/runs?head_sha={head}&per_page={PER_PAGE}");
        let (state, etag) = match self
            .get_page(&path, etag.as_deref(), Some("workflow_runs"))
            .await?
        {
            Page::Items { items, etag, next } => {
                let mut running = false;
                let mut broken = false;
                for item in &items {
                    match item["status"].as_str() {
                        Some(s) => running |= s != "completed",
                        None => {
                            self.skipped += 1;
                            broken = true;
                        }
                    }
                }
                // shortcut: only the first 100 runs are read; a longer list is never "done", but a
                // run seen in progress on page 1 is progress all the same.
                if next.is_some() {
                    self.truncated += 1;
                }
                let state = if running {
                    RunsState::Running
                } else if broken || next.is_some() {
                    RunsState::Unknown
                } else {
                    RunsState::Done
                };
                (state, etag)
            }
            // Same list as last time: its stored state still holds (a missing one is unknown).
            Page::NotModified => {
                let stored = cursor.as_ref().and_then(|c| c.get("state")).cloned();
                let state = stored
                    .and_then(|s| serde_json::from_value(s).ok())
                    .unwrap_or(RunsState::Unknown);
                (state, cursor_field(&cursor, "etag"))
            }
            // Without the runs the extra condition cannot be checked: never complete early.
            Page::Stop(PollStatus::Unreadable) => {
                self.warning = Some(RUNS_UNREADABLE.to_owned());
                return Ok(Ok(RunsState::Unknown));
            }
            Page::Stop(s) => return Ok(Err(s)),
        };
        batch.cursors.push((
            key,
            json!({ "etag": etag, "head_sha": head, "state": state }),
        ));
        Ok(Ok(state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

    fn check(id: u64, status: &str, conclusion: Option<&str>) -> Value {
        let done = status == "completed";
        json!({
            "id": id, "name": "MK-NAME", "status": status, "conclusion": conclusion,
            "completed_at": if done { json!("2026-12-02T01:00:00Z") } else { Value::Null },
            "html_url": format!("https://github.com/o/r/runs/{id}"), "head_sha": SHA,
            "app": { "id": 15368, "slug": "MK-SLUG" }, "output": { "title": "MK-OUTPUT" },
        })
    }

    fn state(items: &[Value]) -> ChecksState {
        let runs: Vec<_> = items.iter().map(|i| parse_check(i).unwrap()).collect();
        summarize(&runs, true)
    }

    fn done(id: u64, conclusion: &str) -> Value {
        check(id, "completed", Some(conclusion))
    }

    #[test]
    fn summary_needs_one_run_and_all_completed() {
        assert!(!state(&[]).done, "no check runs");
        let partial = state(&[done(1, "success"), check(2, "in_progress", None)]);
        assert!(!partial.done && partial.pending);
        let all = state(&[done(1, "success"), done(3, "skipped"), done(2, "failure")]);
        assert!(all.done && !all.pending);
        assert_eq!(all.max_id, 3);
        assert_eq!(all.total, 3);
        let item = done(1, "success");
        let runs = [parse_check(&item).unwrap()];
        assert!(
            !summarize(&runs, false).done,
            "a cut-off list is never done"
        );
    }

    #[test]
    fn two_consecutive_polls_emit_once() {
        let mut c = ChecksCursor {
            state: state(&[done(1, "success"), done(2, "success")]),
            ..ChecksCursor::default()
        };
        assert!(!step_completion(&mut c, true, false), "first time: wait");
        assert!(step_completion(&mut c, true, false), "second time: emit");
        assert!(
            !step_completion(&mut c, true, false),
            "same set: never again"
        );

        // A re-run adds a new id: needs two polls again, then emits once more.
        c.state = state(&[done(1, "success"), done(2, "success"), done(5, "failure")]);
        assert!(!step_completion(&mut c, true, false));
        assert!(step_completion(&mut c, true, false));
    }

    #[test]
    fn a_break_between_polls_restarts_the_count() {
        let mut c = ChecksCursor {
            state: state(&[done(1, "success")]),
            ..ChecksCursor::default()
        };
        assert!(!step_completion(&mut c, true, false));
        // e.g. a new queued check run or an unfinished workflow run.
        assert!(!step_completion(&mut c, false, false));
        assert_eq!(c.first_met, None);
        assert!(!step_completion(&mut c, true, false));
        assert!(step_completion(&mut c, true, false));
    }

    #[test]
    fn baseline_records_without_emitting() {
        let mut c = ChecksCursor {
            state: state(&[done(1, "success")]),
            ..ChecksCursor::default()
        };
        assert!(!step_completion(&mut c, true, true));
        assert_eq!(c.emitted, Some(1));
        assert!(!step_completion(&mut c, true, false));
    }

    #[test]
    fn conclusion_and_counts() {
        let s = state(&[
            done(1, "success"),
            done(2, "neutral"),
            done(3, "skipped"),
            done(4, "success"),
        ]);
        let e = checks_completed_event("o/r", 7, SHA, &s);
        assert_eq!(e.data["conclusion"], "success");
        assert_eq!(
            e.data["counts"],
            json!({ "success": 2, "neutral": 1, "skipped": 1 })
        );
        assert_eq!(e.data["total"], 4);
        assert_eq!(
            e.summary,
            "checks on o/r#7 completed: success (2/4 success)"
        );
        assert_eq!(
            e.dedup_key,
            format!("github:checks_completed:o/r#7@{SHA}:4")
        );
        assert_eq!(
            e.url.as_deref(),
            Some("https://github.com/o/r/pull/7/checks")
        );
        assert_eq!(e.occurred_at, "2026-12-02T01:00:00Z");
        assert_eq!(e.actor, None);
        for bad in FAILING {
            let s = state(&[done(1, "success"), done(2, bad)]);
            let e = checks_completed_event("o/r", 7, SHA, &s);
            assert_eq!(e.data["conclusion"], "failure", "{bad}");
        }
    }

    fn visible(e: &NewEvent) -> String {
        format!("{} {} {:?} {:?}", e.summary, e.data, e.url, e.actor)
    }

    #[test]
    fn check_run_event_carries_no_names() {
        let item = done(9, "success");
        let c = parse_check(&item).unwrap();
        let (conclusion, at) = c.done.clone().unwrap();
        let e = check_event("o/r", 7, SHA, &c, (conclusion, &at), &item);
        assert_eq!(e.kind, event::CHECK_RUN_COMPLETED);
        assert_eq!(e.dedup_key, "github:check_run:o/r#7:9");
        assert_eq!(e.resource, "github/o/r/pr/7");
        assert_eq!(e.actor, None);
        assert_eq!(e.summary, "check run 9 on o/r#7 completed: success");
        assert_eq!(
            e.data,
            json!({ "check_run_id": 9, "conclusion": "success", "head_sha": SHA, "app_id": 15368 })
        );
        let v = visible(&e);
        assert!(!v.contains("MK-"), "{v}");
        let s = state(&[item]);
        let v = visible(&checks_completed_event("o/r", 7, SHA, &s));
        assert!(!v.contains("MK-"), "{v}");
    }

    #[test]
    fn broken_check_runs_are_rejected() {
        let mut no_conclusion = done(1, "success");
        no_conclusion["conclusion"] = Value::Null;
        assert!(parse_check(&no_conclusion).is_none());
        for key in ["status", "conclusion", "completed_at", "html_url", "id"] {
            let mut c = check(1, "queued", None);
            c.as_object_mut().unwrap().remove(key);
            assert!(parse_check(&c).is_none(), "missing {key}");
        }
    }

    fn review(state: &str) -> Value {
        json!({
            "id": 99, "state": state, "submitted_at": "2026-12-02T09:10:11Z",
            "user": { "login": "alice", "type": "User" }, "author_association": "MEMBER",
            "body": "x".repeat(BODY_LIMIT + 1), "html_url": "https://github.com/o/r/pull/7#pullrequestreview-99",
            "commit_id": SHA,
        })
    }

    #[test]
    fn review_event_fields() {
        let item = review("CHANGES_REQUESTED");
        let r = parse_review(&item).unwrap();
        let e = review_event("o/r", 7, &r, r.submitted_at.as_deref().unwrap(), &item);
        assert_eq!(e.kind, event::REVIEW_SUBMITTED);
        assert_eq!(e.dedup_key, "github:pull_request_review:99");
        assert_eq!(e.resource, "github/o/r/pr/7");
        assert_eq!(e.occurred_at, "2026-12-02T09:10:11Z");
        assert_eq!(e.summary, "alice CHANGES_REQUESTED on o/r#7");
        let a = e.actor.unwrap();
        assert_eq!((a.login.as_str(), a.r#type.as_str()), ("alice", "User"));
        assert_eq!(a.association.as_deref(), Some("MEMBER"));
        assert_eq!(e.data["state"], "CHANGES_REQUESTED");
        assert_eq!(e.data["body_truncated"], true);
        assert_eq!(e.data["body"].as_str().unwrap().len(), BODY_LIMIT);
        assert_eq!(e.data["commit_id"], SHA);

        let mut pending = review("PENDING");
        pending.as_object_mut().unwrap().remove("submitted_at");
        assert_eq!(parse_review(&pending).unwrap().submitted_at, None);
        for key in [
            "author_association",
            "user",
            "state",
            "submitted_at",
            "body",
        ] {
            let mut r = review("APPROVED");
            r.as_object_mut().unwrap().remove(key);
            assert!(parse_review(&r).is_none(), "missing {key}");
        }
    }

    #[test]
    fn high_water_covers_older_and_handled_same_second_items() {
        let mut hw = HighWater::default();
        assert!(!hw.covers("2026-12-02T01:00:00Z", 1));
        hw.advance("2026-12-02T01:00:00Z", 1);
        hw.advance("2026-12-02T02:00:00Z", 2);
        hw.advance("2026-12-02T02:00:00Z", 3);
        hw.advance("2026-12-02T00:00:00Z", 4);
        assert_eq!(hw.at.as_deref(), Some("2026-12-02T02:00:00Z"));
        assert_eq!(hw.ids, [2, 3]);
        assert!(hw.covers("2026-12-02T01:00:00Z", 1), "older");
        assert!(
            hw.covers("2026-12-02T02:00:00Z", 3),
            "handled in the last second"
        );
        assert!(
            !hw.covers("2026-12-02T02:00:00Z", 5),
            "same second, not handled"
        );
        assert!(!hw.covers("2026-12-02T03:00:00Z", 6), "newer");
        let bad = json!({ "at": "2026-12-02 02:00", "ids": [1] });
        assert_eq!(HighWater::load(Some(&bad)).unwrap(), HighWater::default());
        assert_eq!(HighWater::load(None).unwrap(), HighWater::default());
        assert!(HighWater::load(Some(&json!("x"))).is_err());
    }

    #[test]
    fn subscription_caps() {
        let pr = PollTarget::Pr {
            repo: "o/r".into(),
            number: 1,
        };
        let repo = PollTarget::Repo("o/r".into());
        let cap = |t: &PollTarget, res: &[&str]| subscribed_cap(t, res.iter().copied());
        assert_eq!(cap(&pr, &["github/o/r/pr/1"]), Some(SUBSCRIBED_CAP));
        assert_eq!(cap(&pr, &["github/o/r/pr/12"]), None);
        assert_eq!(
            cap(&pr, &["github/o/r"]),
            None,
            "repository subs cap the repo"
        );
        assert_eq!(cap(&repo, &["github/o/r/pr/1"]), None);
        for res in ["github/o/r", "github/o/r/**", "github/o/r/*"] {
            assert_eq!(cap(&repo, &[res]), Some(SUBSCRIBED_CAP), "{res}");
        }
        for res in [
            "github/o/r2",
            "github/o/*",
            "github/*/r",
            "github/o/r/pr/*",
            "github/o/r/",
        ] {
            assert_eq!(cap(&repo, &[res]), None, "{res}");
        }
        assert_eq!(cap(&repo, &[]), None, "no resource");
        assert!(is_sha(SHA));
        assert!(!is_sha("0123456789abcdef"));
        assert!(!is_sha(&format!("{}/..", &SHA[..37])));
    }
}
