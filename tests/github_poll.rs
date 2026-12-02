//! Repository target polling against the fake GitHub, step by step without the scheduler loop.

pub mod common;

use std::sync::Arc;
use std::time::Duration;

use common::fake_github::{FakeGithub, spawn};
use hookhub::config::Secret;
use hookhub::event::{self, Event, Filter};
use hookhub::source::github::client::GithubClient;
use hookhub::source::github::poll::GithubPoller;
use hookhub::source::{PollOutcome, PollStatus, PollTarget, Polling, RateLevel, Source, SourceCtx};
use hookhub::store::{NewSubscription, Store};
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

/// 2026-12-02T00:00:00Z, so the runs window starts at 2026-11-30.
fn fixed_now() -> u64 {
    1_796_169_600
}

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

struct Env {
    fake: FakeGithub,
    store: Arc<Store>,
    notify: Arc<Notify>,
    ctx: SourceCtx,
    polling: Polling<GithubPoller>,
    _shutdown: watch::Sender<bool>,
}

async fn env(config_repos: &[&str]) -> Env {
    let fake = spawn().await;
    let client = GithubClient::new(fake.base_url(), Secret::new("ghp_test")).unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let notify = Arc::new(Notify::new());
    let (tx, rx) = watch::channel(false);
    let repos = config_repos.iter().map(|r| r.to_string()).collect();
    let ctx = SourceCtx::new(store.clone(), "github", repos, notify.clone(), rx);
    let poller = GithubPoller::with_clock(client, fixed_now);
    Env {
        fake,
        store,
        notify,
        ctx,
        polling: Polling::new(poller, secs(10), secs(120)),
        _shutdown: tx,
    }
}

fn set_review_comments(fake: &FakeGithub, r: &str, comments: Value) {
    fake.route(&format!("/repos/{r}/pulls/comments"), comments);
}

/// Serves `body` for `key` (`path`, or `path?query` for one page) with its own `Link` header.
fn route_page(fake: &FakeGithub, key: &str, body: Value, link: Option<&str>) {
    let page = (body, link.map(str::to_owned));
    fake.state
        .lock()
        .unwrap()
        .pages
        .insert(key.to_owned(), page);
}

fn repo(r: &str) -> PollTarget {
    PollTarget::Repo(r.into())
}

impl Env {
    /// Empty lists for every endpoint of `r`.
    fn empty_repo(&self, r: &str) {
        self.fake.set_comments(r, json!([]));
        set_review_comments(&self.fake, r, json!([]));
        self.fake.set_pulls(r, json!([]));
        self.fake.set_runs(r, runs(vec![]));
    }

    async fn poll(&mut self, r: &str) -> PollOutcome {
        let t = repo(r);
        match self.polling.poll_now(&t, &self.ctx).await {
            Some(o) => o,
            None => panic!("poll failed: {:?}", self.polling.target(&t)),
        }
    }

    fn events(&self) -> Vec<Event> {
        self.store.events_after(0, 1000).unwrap()
    }

    fn interval(&self, r: &str) -> Duration {
        self.polling.target(&repo(r)).unwrap().interval
    }

    fn cursor(&self, key: &str) -> Option<Value> {
        self.store.cursor("github", key).unwrap()
    }
}

fn comment(id: u64, pr: Option<u64>, updated: &str, login: &str, assoc: &str, body: &str) -> Value {
    let html_url = match pr {
        Some(n) => format!("https://github.com/o/r/pull/{n}#issuecomment-{id}"),
        None => format!("https://github.com/o/r/issues/1#issuecomment-{id}"),
    };
    json!({
        "id": id, "updated_at": updated, "created_at": updated, "html_url": html_url, "body": body,
        "user": { "login": login, "type": "User" }, "author_association": assoc,
    })
}

fn pull(
    n: u64,
    state: &str,
    updated: &str,
    merged: Option<&str>,
    closed: Option<&str>,
    sha: &str,
) -> Value {
    json!({
        "number": n, "state": state, "title": "TITLE", "body": "BODY",
        "updated_at": updated, "created_at": updated,
        "merged_at": merged, "closed_at": closed, "draft": false,
        "html_url": format!("https://github.com/o/r/pull/{n}"),
        "head": { "sha": sha, "ref": "feat" }, "base": { "ref": "main" },
        "user": { "login": "alice", "type": "User" }, "author_association": "MEMBER",
    })
}

fn run(id: u64, attempt: u64, updated: &str, sha: &str, prs: &[u64]) -> Value {
    let prs: Vec<Value> = prs.iter().map(|n| json!({ "number": n })).collect();
    json!({
        "id": id, "run_attempt": attempt, "updated_at": updated, "head_sha": sha,
        "html_url": format!("https://github.com/o/r/actions/runs/{id}"),
        "name": "CI", "conclusion": "success", "head_branch": "feat", "event": "push",
        "triggering_actor": { "login": "alice" }, "pull_requests": prs,
    })
}

fn runs(items: Vec<Value>) -> Value {
    json!({ "total_count": items.len(), "workflow_runs": items })
}

fn kinds(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.kind.as_str()).collect()
}

const T1: &str = "2026-12-02T01:00:00Z";
const T2: &str = "2026-12-02T02:00:00Z";
const T3: &str = "2026-12-02T03:00:00Z";
const T4: &str = "2026-12-02T04:00:00Z";
const T5: &str = "2026-12-02T05:00:00Z";
const T6: &str = "2026-12-02T06:00:00Z";

#[tokio::test]
async fn repository_scenario_from_baseline_to_runs() {
    let mut e = env(&["o/r"]).await;
    let c1 = comment(1, Some(7), T1, "bob", "MEMBER", "first");
    e.fake.set_comments("o/r", json!([c1]));
    set_review_comments(&e.fake, "o/r", json!([]));
    e.fake
        .set_pulls("o/r", json!([pull(7, "open", T1, None, None, "sha7")]));
    e.fake
        .set_runs("o/r", runs(vec![run(100, 1, T1, "sha7", &[7])]));
    e.polling.sync_targets(&e.ctx).await.unwrap();

    // 1. baseline: cursors and seen only.
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::Unchanged);
    assert!(e.events().is_empty());
    assert_eq!(e.cursor("repo:o/r:issue_comments").unwrap()["hw"], T1);
    for key in ["review_comments", "pulls", "runs"] {
        assert!(e.cursor(&format!("repo:o/r:{key}")).is_some(), "{key}");
    }
    assert_eq!(
        e.store
            .seen("github", "repo:o/r:issue_comment:1")
            .unwrap()
            .as_deref(),
        Some(T1)
    );
    assert_eq!(
        e.store
            .seen("github", "repo:o/r:run:100")
            .unwrap()
            .as_deref(),
        Some("1")
    );
    let runs_req = e
        .fake
        .requests()
        .into_iter()
        .find(|r| r.path.ends_with("/actions/runs"))
        .unwrap();
    assert!(runs_req.query.unwrap().contains("created=%3E%3D2026-11-30"));

    // 2. same requests again: all conditional, all 304, interval grows.
    let before = e.fake.requests().len();
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::Unchanged);
    let reqs = &e.fake.requests()[before..];
    assert_eq!(reqs.len(), 4);
    assert!(
        reqs.iter().all(|r| r.headers.contains_key("if-none-match")),
        "{reqs:?}"
    );
    assert!(e.events().is_empty());
    assert_eq!(e.interval("o/r"), secs(22));

    // 3. a new PR comment: one event, interval back to min; an issue comment makes none.
    let notify = e.notify.clone();
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let c2 = comment(2, Some(7), T2, "carol", "NONE", "hello");
    let issue = comment(3, None, T2, "dave", "OWNER", "not a PR");
    e.fake.set_comments("o/r", json!([c1, c2, issue]));
    let before = e.fake.requests().len();
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::Changed);
    let q = e.fake.requests()[before].query.clone().unwrap();
    assert!(q.starts_with(&format!("since={T1}&")), "{q}");
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::ISSUE_COMMENT_CREATED]);
    assert_eq!(ev[0].resource, "github/o/r/pr/7");
    // Outside authors are stored; filtering is the subscription's job.
    assert_eq!(
        ev[0].actor.as_ref().unwrap().association.as_deref(),
        Some("NONE")
    );
    assert_eq!(ev[0].data["body"], "hello");
    assert!(!ev[0].summary.contains("hello"));
    assert_eq!(e.interval("o/r"), secs(10));
    tokio::time::timeout(secs(1), notified)
        .await
        .expect("commit wakes waiters");

    // 4. the boundary comment comes again (changed list, same comments): nothing new.
    let issue2 = comment(4, None, T3, "dave", "OWNER", "another issue comment");
    e.fake.set_comments("o/r", json!([c1, c2, issue, issue2]));
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::Unchanged);
    assert_eq!(e.events().len(), 1);
    assert_eq!(e.cursor("repo:o/r:issue_comments").unwrap()["hw"], T3);

    // 5. an edit of comment 2.
    let c2e = comment(2, Some(7), T4, "carol", "NONE", "hello, edited");
    e.fake.set_comments("o/r", json!([c1, c2e, issue, issue2]));
    assert_eq!(e.poll("o/r").await.status, PollStatus::Changed);
    let ev = e.events();
    assert_eq!(kinds(&ev[1..]), [event::ISSUE_COMMENT_EDITED]);
    assert_eq!(ev[1].data["body"], "hello, edited");

    // 6. merge: `merged` only.
    e.fake.set_pulls(
        "o/r",
        json!([pull(7, "closed", T2, Some(T2), Some(T2), "sha7")]),
    );
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev[2..]), [event::PULL_REQUEST_MERGED]);
    assert!(ev[2].actor.is_none());
    assert!(!ev[2].data.to_string().contains("TITLE"));

    // A new PR opens, closes without merge, reopens.
    let merged7 = pull(7, "closed", T2, Some(T2), Some(T2), "sha7");
    e.fake.set_pulls(
        "o/r",
        json!([pull(8, "open", T3, None, None, "sha8"), merged7]),
    );
    e.poll("o/r").await;
    e.fake.set_pulls(
        "o/r",
        json!([pull(8, "closed", T4, None, Some(T4), "sha8"), merged7]),
    );
    e.poll("o/r").await;
    e.fake.set_pulls(
        "o/r",
        json!([pull(8, "open", T5, None, None, "sha8"), merged7]),
    );
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(
        kinds(&ev[3..]),
        [
            event::PULL_REQUEST_OPENED,
            event::PULL_REQUEST_CLOSED,
            event::PULL_REQUEST_REOPENED
        ]
    );
    assert_eq!(ev[3].actor.as_ref().unwrap().login, "alice");

    // 7. completed runs: a push run maps to the open PR with that head; a re-run is one more.
    let old = run(100, 1, T1, "sha7", &[7]);
    e.fake
        .set_runs("o/r", runs(vec![run(101, 1, T5, "sha8", &[]), old.clone()]));
    e.poll("o/r").await;
    e.fake
        .set_runs("o/r", runs(vec![run(101, 2, T6, "sha8", &[]), old.clone()]));
    e.poll("o/r").await;
    e.fake.set_runs(
        "o/r",
        runs(vec![
            run(102, 1, T6, "nomatch", &[]),
            run(101, 2, T6, "sha8", &[]),
            old,
        ]),
    );
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev[6..]), [event::WORKFLOW_RUN_COMPLETED; 3]);
    assert_eq!(ev[6].resource, "github/o/r/pr/8");
    assert_eq!(ev[7].data["run_attempt"], 2);
    assert_eq!(ev[7].resource, "github/o/r/pr/8");
    assert_eq!(ev[8].resource, "github/o/r");
    assert!(ev[6].actor.is_none());
}

#[tokio::test]
async fn run_with_pull_requests_uses_that_pr() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    e.fake
        .set_runs("o/r", runs(vec![run(5, 1, T1, "x", &[42])]));
    assert_eq!(e.poll("o/r").await.status, PollStatus::Changed);
    assert_eq!(e.events()[0].resource, "github/o/r/pr/42");
}

#[tokio::test]
async fn new_pull_after_baseline_is_opened_but_not_during_baseline() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake
        .set_pulls("o/r", json!([pull(1, "open", T1, None, None, "a")]));
    e.poll("o/r").await;
    assert!(e.events().is_empty());
    e.fake.set_pulls(
        "o/r",
        json!([
            pull(2, "open", T2, None, None, "b"),
            pull(1, "open", T1, None, None, "a")
        ]),
    );
    e.poll("o/r").await;
    assert_eq!(kinds(&e.events()), [event::PULL_REQUEST_OPENED]);
    assert_eq!(e.events()[0].resource, "github/o/r/pr/2");
}

#[tokio::test]
async fn bad_items_are_skipped_and_counted() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    let good = comment(1, Some(3), T1, "bob", "MEMBER", "ok");
    e.fake
        .set_comments("o/r", json!([{ "id": "nope" }, good, { "updated_at": T1 }]));
    e.fake.set_pulls("o/r", json!([{ "number": 1 }]));
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::Changed);
    assert_eq!(o.skipped, 3);
    assert_eq!(kinds(&e.events()), [event::ISSUE_COMMENT_CREATED]);
}

#[tokio::test]
async fn comment_pages_are_followed() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let path = "/repos/o/r/issues/comments";
    let next = format!("<{}{path}?page=2>; rel=\"next\"", e.fake.base_url());
    let c1 = comment(1, Some(3), T1, "bob", "MEMBER", "one");
    let c2 = comment(2, Some(3), T2, "bob", "MEMBER", "two");
    route_page(&e.fake, path, json!([c1]), Some(&next));
    route_page(&e.fake, &format!("{path}?page=2"), json!([c2]), None);
    e.poll("o/r").await;
    assert!(e.events().is_empty());
    assert_eq!(
        e.store
            .seen("github", "repo:o/r:issue_comment:2")
            .unwrap()
            .as_deref(),
        Some(T2)
    );
    assert_eq!(e.cursor("repo:o/r:issue_comments").unwrap()["hw"], T2);

    let c3 = comment(3, Some(3), T3, "bob", "MEMBER", "three");
    route_page(&e.fake, &format!("{path}?page=2"), json!([c2, c3]), None);
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].data["comment_id"], 3);
    assert!(
        e.fake
            .requests()
            .iter()
            .any(|r| r.query.as_deref() == Some("page=2"))
    );
}

#[tokio::test]
async fn review_comments_become_events() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    let rc = json!({
        "id": 9, "updated_at": T1, "created_at": T1, "html_url": "https://github.com/o/r/pull/4#discussion_r9",
        "user": { "login": "bob", "type": "User" }, "author_association": "MEMBER",
        "body": "nit", "path": "src/lib.rs", "line": 3,
    });
    set_review_comments(&e.fake, "o/r", json!([rc]));
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::REVIEW_COMMENT_CREATED]);
    assert_eq!(ev[0].resource, "github/o/r/pr/4");
    assert_eq!(ev[0].data["path"], "src/lib.rs");
}

#[tokio::test]
async fn leaving_repo_is_forgotten_and_returning_one_restarts_at_baseline() {
    let mut e = env(&["o/r2"]).await;
    e.empty_repo("o/r");
    e.empty_repo("o/r2");
    let sub = NewSubscription {
        name: "s".into(),
        filter: Filter {
            resource: Some("github/o/r/pr/1".into()),
            ..Filter::default()
        },
        sink: json!({ "type": "stream" }),
        ttl_secs: None,
    };
    e.store.create_subscription(&sub).unwrap();
    e.polling.sync_targets(&e.ctx).await.unwrap();
    e.poll("o/r").await;
    e.poll("o/r2").await;
    assert!(e.cursor("repo:o/r:pulls").is_some());

    e.store.delete_subscription("s").unwrap();
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert!(
        e.polling.target(&repo("o/r")).is_none(),
        "no longer scheduled"
    );
    assert!(e.cursor("repo:o/r:pulls").is_none());
    assert!(e.cursor("repo:o/r:issue_comments").is_none());
    assert!(
        e.cursor("repo:o/r2:pulls").is_some(),
        "o/r2 shares the prefix but is kept"
    );

    // Back in the set with new data: baseline again, so no events.
    e.store.create_subscription(&sub).unwrap();
    e.polling.sync_targets(&e.ctx).await.unwrap();
    e.fake
        .set_pulls("o/r", json!([pull(1, "open", T1, None, None, "a")]));
    e.fake.set_comments(
        "o/r",
        json!([comment(1, Some(1), T1, "bob", "MEMBER", "x")]),
    );
    e.poll("o/r").await;
    assert!(e.events().is_empty());
    assert!(e.cursor("repo:o/r:pulls").is_some());
}

#[tokio::test]
async fn rate_limit_pauses_the_source() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake.inject(1, 403, &[("retry-after", "120")]);
    let start = Instant::now();
    let o = e.poll("o/r").await;
    assert_eq!(o.status, PollStatus::RateLimited(secs(120)));
    assert_eq!(e.fake.requests().len(), 1, "the poll stops at the limit");
    let until = e.polling.paused_until().unwrap();
    assert!(until >= start + secs(120) && until <= Instant::now() + secs(120));
}

#[tokio::test]
async fn unreadable_repo_stops_alone() {
    let mut e = env(&["o/gone", "o/r"]).await;
    e.empty_repo("o/r");
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert_eq!(e.poll("o/gone").await.status, PollStatus::Unreadable);
    assert_eq!(e.poll("o/r").await.status, PollStatus::Unchanged);
    let gone = e.polling.target(&repo("o/gone")).unwrap();
    assert!(gone.last_error.is_some());
    assert!(gone.due > Instant::now() + secs(300));
    assert!(e.polling.target(&repo("o/r")).unwrap().last_error.is_none());
}

#[tokio::test]
async fn invalid_repo_name_is_an_error_not_a_request() {
    let mut e = env(&["o/r?x=1"]).await;
    let t = repo("o/r?x=1");
    assert!(e.polling.poll_now(&t, &e.ctx).await.is_none());
    let err = e.polling.target(&t).unwrap().last_error.clone().unwrap();
    assert!(err.contains("invalid repository name"), "{err}");
    assert!(e.fake.requests().is_empty());
}

#[tokio::test]
async fn unexpected_body_shape_is_an_error() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake.set_runs("o/r", json!([]));
    let t = repo("o/r");
    assert!(e.polling.poll_now(&t, &e.ctx).await.is_none());
    let err = e.polling.target(&t).unwrap().last_error.clone().unwrap();
    assert!(
        err.contains("unexpected JSON shape") && !err.contains("per_page"),
        "{err}"
    );
}

#[test]
fn polling_is_a_source() {
    fn is_source<S: Source>() {}
    is_source::<Polling<GithubPoller>>();
}

#[tokio::test]
async fn low_rate_budget_pins_the_interval_to_max() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake.set_rate(5000, 750, 0);
    let o = e.poll("o/r").await;
    assert_eq!(o.rate, Some(RateLevel::Frozen));
    assert_eq!(e.interval("o/r"), secs(120));
}

#[tokio::test]
async fn pull_pages_stop_at_the_cap() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    // Every other endpoint gets its own (link-less) page so only `pulls` carries the global link.
    for ep in ["issues/comments", "pulls/comments"] {
        route_page(&e.fake, &format!("/repos/o/r/{ep}"), json!([]), None);
    }
    route_page(&e.fake, "/repos/o/r/actions/runs", runs(vec![]), None);
    let page2 = "/repos/o/r/pulls?page=2";
    let next = format!("<{}{page2}>; rel=\"next\"", e.fake.base_url());
    e.fake.set_link(&next);
    route_page(&e.fake, page2, json!([]), Some(&next));
    e.poll("o/r").await;
    let pulls = e
        .fake
        .requests()
        .iter()
        .filter(|r| r.path == "/repos/o/r/pulls")
        .count();
    assert_eq!(pulls, 10);
    assert!(e.fake.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test]
async fn delivered_json_of_actor_less_events_has_no_external_text() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let mut open = pull(5, "open", T1, None, None, "s5");
    open["head"]["ref"] = json!("MK-HEADREF");
    e.fake.set_pulls("o/r", json!([open]));
    e.poll("o/r").await;
    let mut merged = pull(5, "closed", T2, Some(T2), Some(T2), "s5");
    merged["head"]["ref"] = json!("MK-HEADREF");
    merged["base"]["ref"] = json!("MK-BASEREF");
    e.fake.set_pulls("o/r", json!([merged]));
    let mut r = run(9, 1, T2, "s5", &[5]);
    r["name"] = json!("MK-WFNAME");
    r["head_branch"] = json!("MK-BRANCH");
    r["triggering_actor"] = json!({ "login": "MK-TRIGGER" });
    e.fake.set_runs("o/r", runs(vec![r]));
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(
        kinds(&ev),
        [event::PULL_REQUEST_MERGED, event::WORKFLOW_RUN_COMPLETED]
    );
    for event in &ev {
        let json = serde_json::to_string(event).unwrap();
        for mark in [
            "MK-BASEREF",
            "MK-HEADREF",
            "MK-WFNAME",
            "MK-BRANCH",
            "MK-TRIGGER",
            "TITLE",
            "BODY",
        ] {
            assert!(!json.contains(mark), "{mark} in {json}");
        }
        assert!(
            event.raw.as_deref().unwrap().contains("MK-"),
            "raw keeps it"
        );
    }
}

#[tokio::test]
async fn pull_without_merged_at_key_is_skipped() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake.set_pulls(
        "o/r",
        json!([
            pull(1, "open", T1, None, None, "a"),
            pull(2, "open", T1, None, None, "b")
        ]),
    );
    e.poll("o/r").await;
    let mut broken = pull(1, "closed", T2, None, Some(T2), "a");
    broken.as_object_mut().unwrap().remove("merged_at");
    let ok = pull(2, "closed", T2, None, Some(T2), "b");
    e.fake.set_pulls("o/r", json!([broken, ok]));
    let o = e.poll("o/r").await;
    assert_eq!(o.skipped, 1);
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::PULL_REQUEST_CLOSED]);
    assert_eq!(ev[0].resource, "github/o/r/pr/2");
}

#[tokio::test]
async fn page_cap_is_reported_as_truncated() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    assert_eq!(e.polling.target(&repo("o/r")).unwrap().truncated, 0);
    // Page 2 always links to itself: the list never ends.
    let path = "/repos/o/r/issues/comments";
    let page2 = format!("{path}?page=2");
    let next = format!("<{}{page2}>; rel=\"next\"", e.fake.base_url());
    let c1 = comment(1, Some(3), T1, "bob", "MEMBER", "one");
    let c2 = comment(2, Some(3), T2, "bob", "MEMBER", "two");
    route_page(&e.fake, path, json!([c1]), Some(&next));
    route_page(&e.fake, &page2, json!([c2]), Some(&next));
    let o = e.poll("o/r").await;
    assert_eq!(o.truncated, 1);
    assert_eq!(e.polling.target(&repo("o/r")).unwrap().truncated, 1);
    let ids: Vec<_> = e
        .events()
        .iter()
        .map(|ev| ev.data["comment_id"].clone())
        .collect();
    assert_eq!(
        ids,
        [json!(1), json!(2)],
        "items within the cap are processed"
    );
    assert_eq!(e.cursor("repo:o/r:issue_comments").unwrap()["hw"], T2);
}

/// Older than the seen-retention cutoff (the clock minus 30 days = 2026-11-02T00:00:00Z), so a
/// missing seen row of an item created then may have been purged.
const T0: &str = "2026-10-01T00:00:00Z";
const RUNS_PATH: &str = "/repos/o/r/actions/runs";

#[tokio::test]
async fn every_runs_page_is_conditional() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let page2 =
        format!("{RUNS_PATH}?status=completed&created=%3E%3D2026-11-30&per_page=100&page=2");
    let next = format!("<{}{page2}>; rel=\"next\"", e.fake.base_url());
    let p1 = runs(vec![run(1, 1, T1, "a", &[])]);
    // Page 1 is served for any other query, including `page=1`.
    route_page(&e.fake, RUNS_PATH, p1, Some(&next));
    route_page(&e.fake, &page2, runs(vec![run(2, 1, T1, "b", &[])]), None);
    e.poll("o/r").await;
    assert!(e.events().is_empty());

    let before = e.fake.requests().len();
    assert_eq!(e.poll("o/r").await.status, PollStatus::Unchanged);
    let reqs: Vec<_> = e.fake.requests()[before..]
        .iter()
        .filter(|r| r.path == RUNS_PATH)
        .cloned()
        .collect();
    assert_eq!(reqs.len(), 2, "{reqs:?}");
    assert!(reqs.iter().all(|r| r.headers.contains_key("if-none-match")));
    assert!(reqs[1].query.as_deref().unwrap().ends_with("&page=2"));

    // A re-run on page 2 only: page 1 stays 304.
    route_page(&e.fake, &page2, runs(vec![run(2, 2, T2, "b", &[])]), None);
    assert_eq!(e.poll("o/r").await.status, PollStatus::Changed);
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::WORKFLOW_RUN_COMPLETED]);
    assert_eq!(ev[0].data["run_attempt"], 2);
}

fn pull_created(n: u64, state: &str, updated: &str, closed: Option<&str>, created: &str) -> Value {
    let mut p = pull(n, state, updated, None, closed, "sha");
    p["created_at"] = json!(created);
    p
}

#[tokio::test]
async fn expired_pull_snapshot_is_not_a_new_pull() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake
        .set_pulls("o/r", json!([pull_created(1, "open", T1, None, T0)]));
    e.poll("o/r").await;
    // Stand-in for the retention purge; no other PR number starts with 1 here.
    e.ctx.forget("repo:o/r:pull:1").await.unwrap();
    assert!(e.store.seen("github", "repo:o/r:pull:1").unwrap().is_none());

    let closed = pull_created(1, "closed", T3, Some(T3), T0);
    let brand_new = pull_created(2, "open", T3, None, T2);
    e.fake.set_pulls("o/r", json!([closed, brand_new]));
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(
        kinds(&ev),
        [event::PULL_REQUEST_CLOSED, event::PULL_REQUEST_OPENED]
    );
    assert_eq!(ev[0].resource, "github/o/r/pr/1");
    assert_eq!(ev[1].resource, "github/o/r/pr/2");
    assert!(e.store.seen("github", "repo:o/r:pull:1").unwrap().is_some());
}

#[tokio::test]
async fn expired_closed_snapshot_reopens_without_opened() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake
        .set_pulls("o/r", json!([pull_created(1, "closed", T1, Some(T1), T0)]));
    e.poll("o/r").await;
    e.ctx.forget("repo:o/r:pull:1").await.unwrap();
    e.fake
        .set_pulls("o/r", json!([pull_created(1, "open", T3, None, T0)]));
    e.poll("o/r").await;
    assert_eq!(kinds(&e.events()), [event::PULL_REQUEST_REOPENED]);

    // Closed before and closed now with the snapshot gone again: no made-up `merged`.
    e.ctx.forget("repo:o/r:pull:1").await.unwrap();
    let mut merged = pull(1, "closed", T4, Some(T4), Some(T4), "sha");
    merged["created_at"] = json!(T0);
    e.fake.set_pulls("o/r", json!([merged]));
    e.poll("o/r").await;
    assert_eq!(
        e.events().len(),
        2,
        "open in the cursor's list, so this merge is real"
    );
    e.ctx.forget("repo:o/r:pull:1").await.unwrap();
    let mut later = pull(1, "closed", T5, Some(T4), Some(T4), "sha");
    later["created_at"] = json!(T0);
    e.fake.set_pulls("o/r", json!([later]));
    e.poll("o/r").await;
    assert_eq!(e.events().len(), 2);
}

#[tokio::test]
async fn expired_comment_seen_row_gives_edited_not_created() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let mut c = comment(1, Some(3), T1, "bob", "MEMBER", "v1");
    c["created_at"] = json!(T0);
    e.fake.set_comments("o/r", json!([c]));
    e.poll("o/r").await;
    e.ctx.forget("repo:o/r:issue_comment:1").await.unwrap();
    let mut edited = comment(1, Some(3), T3, "bob", "MEMBER", "v2");
    edited["created_at"] = json!(T0);
    e.fake.set_comments("o/r", json!([edited]));
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::ISSUE_COMMENT_EDITED]);
    assert_eq!(ev[0].data["body"], "v2");
}

#[tokio::test]
async fn expired_snapshot_of_merged_pull_makes_no_merged_event() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let mut merged = pull(1, "closed", T1, Some(T1), Some(T1), "sha");
    merged["created_at"] = json!(T0);
    e.fake.set_pulls("o/r", json!([merged]));
    e.poll("o/r").await;
    e.ctx.forget("repo:o/r:pull:1").await.unwrap();
    // Touched later (e.g. a comment), still merged: the baseline merge was never an event.
    let mut touched = pull(1, "closed", T3, Some(T1), Some(T1), "sha");
    touched["created_at"] = json!(T0);
    e.fake.set_pulls("o/r", json!([touched]));
    e.poll("o/r").await;
    assert!(e.events().is_empty(), "{:?}", kinds(&e.events()));
}

#[tokio::test]
async fn late_listed_new_comment_within_retention_is_created() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let c1 = comment(1, Some(3), T1, "bob", "MEMBER", "one");
    e.fake.set_comments("o/r", json!([c1]));
    e.poll("o/r").await;
    assert_eq!(e.cursor("repo:o/r:issue_comments").unwrap()["baseline"], T1);
    let c3 = comment(3, Some(3), T3, "bob", "MEMBER", "three");
    e.fake.set_comments("o/r", json!([c1, c3]));
    e.poll("o/r").await;
    // Created after the baseline (T1) but before the last high-water mark (T3), listed only now.
    // A real `since=T3` request only returns it if it was updated at or after T3.
    let mut late = comment(2, Some(3), T4, "carol", "MEMBER", "late");
    late["created_at"] = json!(T2);
    e.fake.set_comments("o/r", json!([c3, late]));
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::ISSUE_COMMENT_CREATED; 2]);
    assert_eq!(ev[1].data["comment_id"], 2);
}

#[tokio::test]
async fn late_listed_new_pull_within_retention_is_opened() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let p1 = pull_created(1, "open", T1, None, T1);
    e.fake.set_pulls("o/r", json!([p1]));
    e.poll("o/r").await;
    assert_eq!(e.cursor("repo:o/r:pulls").unwrap()["baseline"], T1);
    let p3 = pull_created(3, "open", T3, None, T3);
    e.fake.set_pulls("o/r", json!([p3, p1]));
    e.poll("o/r").await;
    // Created after the baseline (T1) but before the last high-water mark (T3), first listed now.
    e.fake.set_pulls(
        "o/r",
        json!([pull_created(2, "open", T4, None, T2), p3, p1]),
    );
    e.poll("o/r").await;
    let ev = e.events();
    assert_eq!(kinds(&ev), [event::PULL_REQUEST_OPENED; 2]);
    assert_eq!(ev[1].resource, "github/o/r/pr/2");
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:2:")
            .unwrap()
            .is_some()
    );
}

/// Within the retention period but before the baseline mark.
const PRE_BASELINE: &str = "2026-12-01T00:00:00Z";

#[tokio::test]
async fn comment_from_before_the_baseline_is_edited_not_created() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    // The baseline only lists the newest comment; c0 already existed and got no seen row.
    let c1 = comment(1, Some(3), T1, "bob", "MEMBER", "one");
    e.fake.set_comments("o/r", json!([c1]));
    e.poll("o/r").await;
    let mut c0 = comment(9, Some(3), T2, "dave", "MEMBER", "edited");
    c0["created_at"] = json!(PRE_BASELINE);
    e.fake.set_comments("o/r", json!([c1, c0]));
    e.poll("o/r").await;
    assert_eq!(kinds(&e.events()), [event::ISSUE_COMMENT_EDITED]);
}

#[tokio::test]
async fn pull_unread_at_the_baseline_is_not_opened() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake
        .set_pulls("o/r", json!([pull_created(1, "open", T2, None, T2)]));
    e.poll("o/r").await;
    // PR 9 existed at the baseline but was not read then (e.g. past the page cap).
    e.fake.set_pulls(
        "o/r",
        json!([
            pull_created(9, "open", T3, None, PRE_BASELINE),
            pull_created(1, "open", T2, None, T2)
        ]),
    );
    e.poll("o/r").await;
    let ev = e.events();
    assert!(
        !kinds(&ev).contains(&event::PULL_REQUEST_OPENED),
        "{:?}",
        kinds(&ev)
    );
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:9:")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn empty_baseline_marks_the_poll_time() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    let now = "2026-12-02T00:00:00Z";
    assert_eq!(
        e.cursor("repo:o/r:issue_comments").unwrap()["baseline"],
        now
    );
    assert_eq!(e.cursor("repo:o/r:pulls").unwrap()["baseline"], now);
    e.fake.set_comments(
        "o/r",
        json!([comment(1, Some(4), T1, "bob", "MEMBER", "hi")]),
    );
    e.fake
        .set_pulls("o/r", json!([pull_created(4, "open", T1, None, T1)]));
    e.poll("o/r").await;
    assert_eq!(
        kinds(&e.events()),
        [event::ISSUE_COMMENT_CREATED, event::PULL_REQUEST_OPENED]
    );
    // The mark is carried over unchanged.
    assert_eq!(e.cursor("repo:o/r:pulls").unwrap()["baseline"], now);
}

#[tokio::test]
async fn cursor_without_a_baseline_mark_falls_back_to_the_high_water_mark() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let c1 = comment(1, Some(3), T2, "bob", "MEMBER", "one");
    e.fake.set_comments("o/r", json!([c1]));
    e.poll("o/r").await;
    // A cursor written before the mark existed.
    let mut cursor = e.cursor("repo:o/r:issue_comments").unwrap();
    cursor.as_object_mut().unwrap().remove("baseline");
    let mut batch = hookhub::source::Batch::default();
    batch
        .cursors
        .push(("repo:o/r:issue_comments".into(), cursor));
    e.ctx.commit(batch).await.unwrap();
    // Within retention, yet only `created_at < hw` decides: an existing item, so `edited`. It is
    // updated after `since=T2`, as the real filter requires.
    let mut late = comment(2, Some(3), T3, "carol", "MEMBER", "late");
    late["created_at"] = json!(T1);
    e.fake.set_comments("o/r", json!([c1, late]));
    e.poll("o/r").await;
    assert_eq!(kinds(&e.events()), [event::ISSUE_COMMENT_EDITED]);
}

#[tokio::test]
async fn new_comment_after_a_quiet_month_is_created() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    let mut c1 = comment(1, Some(3), T0, "bob", "MEMBER", "old");
    c1["created_at"] = json!(T0);
    e.fake.set_comments("o/r", json!([c1]));
    e.poll("o/r").await;
    // Older than the retention cutoff but newer than the last high-water mark (T0): never handled.
    let mut c2 = comment(2, Some(3), "2026-10-15T00:00:00Z", "carol", "MEMBER", "new");
    c2["created_at"] = json!("2026-10-15T00:00:00Z");
    e.fake.set_comments("o/r", json!([c1, c2]));
    e.poll("o/r").await;
    assert_eq!(kinds(&e.events()), [event::ISSUE_COMMENT_CREATED]);
}

#[tokio::test]
async fn item_in_the_same_second_as_an_empty_baseline_is_new() {
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.poll("o/r").await;
    let now = "2026-12-02T00:00:00Z";
    let pulls = e.cursor("repo:o/r:pulls").unwrap();
    assert_eq!(
        (&pulls["baseline"], &pulls["baseline_empty"]),
        (&json!(now), &json!(true))
    );
    let mut c = comment(1, Some(4), now, "bob", "MEMBER", "hi");
    c["created_at"] = json!(now);
    e.fake.set_comments("o/r", json!([c]));
    e.fake
        .set_pulls("o/r", json!([pull_created(4, "open", now, None, now)]));
    e.poll("o/r").await;
    assert_eq!(
        kinds(&e.events()),
        [event::ISSUE_COMMENT_CREATED, event::PULL_REQUEST_OPENED]
    );
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:4:")
            .unwrap()
            .is_some()
    );
    // A baseline from an item's own time keeps that item: see `comment_from_before_the_baseline_…`.
    let mut e = env(&["o/r"]).await;
    e.empty_repo("o/r");
    e.fake
        .set_pulls("o/r", json!([pull_created(1, "open", T1, None, T1)]));
    e.poll("o/r").await;
    assert_eq!(e.cursor("repo:o/r:pulls").unwrap()["baseline_empty"], false);
}
