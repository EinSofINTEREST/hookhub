//! PR target polling (reviews, check runs, `checks_completed`) against the fake GitHub, step by step.

pub mod common;

use std::sync::Arc;
use std::time::Duration;

use common::fake_github::{FakeGithub, spawn};
use hookhub::config::Secret;
use hookhub::event::{self, Event, Filter};
use hookhub::source::github::client::GithubClient;
use hookhub::source::github::poll::GithubPoller;
use hookhub::source::{Batch, PollOutcome, PollStatus, PollTarget, Polling, SourceCtx};
use hookhub::store::{NewSubscription, Store};
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

const T1: &str = "2026-12-02T01:00:00Z";
const T2: &str = "2026-12-02T02:00:00Z";
const T3: &str = "2026-12-02T03:00:00Z";
const T4: &str = "2026-12-02T04:00:00Z";

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

/// A 40-hex head sha made of one repeated digit.
fn sha(c: char) -> String {
    c.to_string().repeat(40)
}

struct Env {
    fake: FakeGithub,
    store: Arc<Store>,
    ctx: SourceCtx,
    polling: Polling<GithubPoller>,
    _shutdown: watch::Sender<bool>,
}

async fn env(config_repos: &[&str]) -> Env {
    let fake = spawn().await;
    let client = GithubClient::new(fake.base_url(), Secret::new("ghp_test")).unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let (tx, rx) = watch::channel(false);
    let repos = config_repos.iter().map(|r| r.to_string()).collect();
    let ctx = SourceCtx::new(store.clone(), "github", repos, Arc::new(Notify::new()), rx);
    // 2026-12-02T00:00:00Z
    let poller = GithubPoller::with_clock(client, || 1_796_169_600);
    Env {
        fake,
        store,
        ctx,
        polling: Polling::new(poller, secs(10), secs(120)),
        _shutdown: tx,
    }
}

fn set_reviews(fake: &FakeGithub, repo: &str, number: u64, reviews: Value) {
    fake.route(&format!("/repos/{repo}/pulls/{number}/reviews"), reviews);
}

/// Workflow runs of one head (`actions/runs?head_sha=`), apart from the repository-wide list.
fn set_head_runs(fake: &FakeGithub, repo: &str, sha: &str, runs: Value) {
    let key = format!("/repos/{repo}/actions/runs?head_sha={sha}&per_page=100");
    fake.state.lock().unwrap().pages.insert(key, (runs, None));
}

fn pr(n: u64) -> PollTarget {
    PollTarget::Pr {
        repo: "o/r".into(),
        number: n,
    }
}

fn repo() -> PollTarget {
    PollTarget::Repo("o/r".into())
}

impl Env {
    /// Repository endpoints of `o/r` with the given pulls; everything else empty.
    fn repo_with(&self, pulls: Value) {
        self.fake.set_comments("o/r", json!([]));
        self.fake.route("/repos/o/r/pulls/comments", json!([]));
        self.fake.set_pulls("o/r", pulls);
        self.fake.set_runs("o/r", runs(vec![]));
    }

    async fn poll(&mut self, t: &PollTarget) -> PollOutcome {
        match self.polling.poll_now(t, &self.ctx).await {
            Some(o) => o,
            None => panic!("poll failed: {:?}", self.polling.target(t)),
        }
    }

    /// Repository baseline, then the target list picks up the open PRs.
    async fn baseline(&mut self) {
        self.polling.sync_targets(&self.ctx).await.unwrap();
        self.poll(&repo()).await;
        self.polling.sync_targets(&self.ctx).await.unwrap();
    }

    fn events(&self) -> Vec<Event> {
        self.store.events_after(0, 1000).unwrap()
    }

    fn kinds(&self) -> Vec<String> {
        self.events().into_iter().map(|e| e.kind).collect()
    }

    fn count(&self, kind: &str) -> usize {
        self.events().iter().filter(|e| e.kind == kind).count()
    }

    fn cursor(&self, key: &str) -> Option<Value> {
        self.store.cursor("github", key).unwrap()
    }

    fn interval(&self, t: &PollTarget) -> Duration {
        self.polling.target(t).unwrap().interval
    }

    /// Moves to a fresh store holding only these cursors, as after a retention purge of seen
    /// rows and events (cursors are never purged).
    async fn keep_only_cursors(&mut self, keys: &[&str]) {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let mut batch = Batch::default();
        for key in keys {
            let value = self
                .cursor(key)
                .unwrap_or_else(|| panic!("no cursor {key}"));
            batch.cursors.push((key.to_string(), value));
        }
        store.commit("github", batch).unwrap();
        let (tx, rx) = watch::channel(false);
        let repos = vec!["o/r".to_owned()];
        self.ctx = SourceCtx::new(store.clone(), "github", repos, Arc::new(Notify::new()), rx);
        self.store = store;
        self._shutdown = tx;
    }

    fn subscribe(&self, name: &str, resource: &str) {
        let sub = NewSubscription {
            name: name.into(),
            filter: Filter {
                resource: Some(resource.into()),
                ..Filter::default()
            },
            sink: json!({ "type": "stream" }),
            ttl_secs: None,
        };
        self.store.create_subscription(&sub).unwrap();
    }
}

fn pull(n: u64, state: &str, updated: &str, head: &str) -> Value {
    let closed = (state == "closed").then_some(updated);
    json!({
        "number": n, "state": state, "title": "TITLE", "body": "BODY",
        "updated_at": updated, "created_at": updated, "merged_at": null, "closed_at": closed,
        "draft": false, "html_url": format!("https://github.com/o/r/pull/{n}"),
        "head": { "sha": head, "ref": "feat" }, "base": { "ref": "main" },
        "user": { "login": "alice", "type": "User" }, "author_association": "MEMBER",
    })
}

fn review(id: u64, login: &str, assoc: &str, state: &str) -> Value {
    let mut r = json!({
        "id": id, "state": state, "submitted_at": T2, "body": format!("review {id}"),
        "user": { "login": login, "type": "User" }, "author_association": assoc,
        "html_url": format!("https://github.com/o/r/pull/7#pullrequestreview-{id}"),
        "commit_id": sha('a'),
    });
    if state == "PENDING" {
        r.as_object_mut().unwrap().remove("submitted_at");
    }
    r
}

fn check(id: u64, status: &str, conclusion: Option<&str>) -> Value {
    let completed_at = (status == "completed").then_some(T3);
    json!({
        "id": id, "name": "MK-NAME", "status": status, "conclusion": conclusion,
        "completed_at": completed_at, "html_url": format!("https://github.com/o/r/runs/{id}"),
        "app": { "id": 15368, "slug": "MK-SLUG" }, "output": { "title": "MK-OUTPUT" },
    })
}

fn checks(items: Vec<Value>) -> Value {
    json!({ "total_count": items.len(), "check_runs": items })
}

fn runs(items: Vec<Value>) -> Value {
    json!({ "total_count": items.len(), "workflow_runs": items })
}

fn wrun(id: u64, status: &str) -> Value {
    json!({ "id": id, "status": status, "conclusion": null, "name": "MK-WF" })
}

#[tokio::test]
async fn reviews_of_a_baselined_pull() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(
        &e.fake,
        "o/r",
        7,
        json!([review(1, "bob", "MEMBER", "APPROVED")]),
    );
    e.fake.set_check_runs(
        "o/r",
        &head,
        checks(vec![check(10, "completed", Some("success"))]),
    );
    e.baseline().await;
    assert!(
        e.polling.target(&pr(7)).is_some(),
        "the open PR is a target"
    );

    // Existing review and finished check at the baseline: nothing, even over two polls.
    e.poll(&pr(7)).await;
    e.poll(&pr(7)).await;
    assert!(e.events().is_empty(), "{:?}", e.kinds());
    assert!(e.cursor("pr:o/r#7:reviews").is_some());

    // A new review by an outside author, a pending one and a broken one.
    let mut broken = review(4, "eve", "MEMBER", "APPROVED");
    broken.as_object_mut().unwrap().remove("author_association");
    set_reviews(
        &e.fake,
        "o/r",
        7,
        json!([
            review(1, "bob", "MEMBER", "APPROVED"),
            review(2, "carol", "NONE", "CHANGES_REQUESTED"),
            review(3, "dave", "MEMBER", "PENDING"),
            broken,
        ]),
    );
    let o = e.poll(&pr(7)).await;
    assert_eq!(o.status, PollStatus::Changed);
    assert_eq!(o.skipped, 1);
    let ev = e.events();
    assert_eq!(e.kinds(), [event::REVIEW_SUBMITTED]);
    assert_eq!(ev[0].resource, "github/o/r/pr/7");
    let actor = ev[0].actor.clone().unwrap();
    assert_eq!(actor.login, "carol");
    assert_eq!(actor.r#type, "User");
    assert_eq!(actor.association.as_deref(), Some("NONE"));
    assert_eq!(ev[0].data["state"], "CHANGES_REQUESTED");
    assert_eq!(ev[0].data["body"], "review 2");

    // Same list again (304), then a changed list with the same reviews: no new event.
    assert_eq!(e.poll(&pr(7)).await.status, PollStatus::Unchanged);
    set_reviews(
        &e.fake,
        "o/r",
        7,
        json!([
            review(1, "bob", "MEMBER", "APPROVED"),
            review(2, "carol", "NONE", "DISMISSED"),
            review(3, "dave", "MEMBER", "COMMENTED"),
        ]),
    );
    e.poll(&pr(7)).await;
    let ev = e.events();
    assert_eq!(
        ev.len(),
        2,
        "the pending review once submitted; dismissal is no event"
    );
    assert_eq!(ev[1].actor.as_ref().unwrap().login, "dave");
    assert_eq!(
        e.store
            .seen("github", "pr:o/r#7:review:2")
            .unwrap()
            .as_deref(),
        Some("DISMISSED")
    );
}

#[tokio::test]
async fn check_runs_and_checks_completed() {
    let mut e = env(&["o/r"]).await;
    let head = sha('b');
    e.repo_with(json!([pull(8, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 8, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    e.poll(&pr(8)).await;
    assert!(e.events().is_empty());

    // 2 of 3 done: two check run events, no checks_completed; CI running pins min.
    e.fake.set_check_runs(
        "o/r",
        &head,
        checks(vec![
            check(1, "completed", Some("success")),
            check(2, "completed", Some("skipped")),
            check(3, "in_progress", None),
        ]),
    );
    let o = e.poll(&pr(8)).await;
    assert!(o.pin_min);
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 2);
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);
    let o = e.poll(&pr(8)).await;
    assert_eq!(o.status, PollStatus::Unchanged);
    assert_eq!(e.interval(&pr(8)), secs(10), "pinned while CI runs");

    // All three done, but a workflow run of that head is still going: not complete yet.
    let all = vec![
        check(1, "completed", Some("success")),
        check(2, "completed", Some("skipped")),
        check(3, "completed", Some("failure")),
    ];
    e.fake.set_check_runs("o/r", &head, checks(all.clone()));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![wrun(50, "in_progress")]));
    let o = e.poll(&pr(8)).await;
    assert!(o.pin_min, "an unfinished workflow run pins too");
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 3);
    e.poll(&pr(8)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);

    // Workflow run done: first time met, nothing; second time (both 304 for checks), one event.
    set_head_runs(&e.fake, "o/r", &head, runs(vec![wrun(50, "completed")]));
    e.poll(&pr(8)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0, "first time met");
    let o = e.poll(&pr(8)).await;
    assert_eq!(o.status, PollStatus::Changed);
    assert!(!o.pin_min);
    assert_eq!(e.count(event::CHECKS_COMPLETED), 1);
    let done = e
        .events()
        .into_iter()
        .find(|ev| ev.kind == event::CHECKS_COMPLETED)
        .unwrap();
    assert_eq!(
        done.data,
        json!({
            "head_sha": head, "total": 3, "conclusion": "failure",
            "counts": { "success": 1, "skipped": 1, "failure": 1 },
        })
    );
    assert_eq!(done.resource, "github/o/r/pr/8");
    assert!(done.actor.is_none());
    assert_eq!(
        done.summary,
        "checks on o/r#8 completed: failure (1/3 success)"
    );
    assert_eq!(
        done.url.as_deref(),
        Some("https://github.com/o/r/pull/8/checks")
    );
    e.poll(&pr(8)).await;
    e.poll(&pr(8)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 1, "same set never again");

    // A re-run (new id) completes: one more after two polls.
    let mut rerun = all.clone();
    rerun.push(check(4, "queued", None));
    e.fake.set_check_runs("o/r", &head, checks(rerun.clone()));
    assert!(e.poll(&pr(8)).await.pin_min);
    rerun[3] = check(4, "completed", Some("success"));
    e.fake.set_check_runs("o/r", &head, checks(rerun));
    e.poll(&pr(8)).await;
    e.poll(&pr(8)).await;
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 4);
    assert_eq!(e.count(event::CHECKS_COMPLETED), 2);

    // A push: the new head is judged on its own, without a baseline.
    let head2 = sha('c');
    e.fake
        .set_pulls("o/r", json!([pull(8, "open", T2, &head2)]));
    let o = e.poll(&repo()).await;
    assert!(o.wake.contains(&pr(8)), "{:?}", o.wake);
    e.fake.set_check_runs(
        "o/r",
        &head2,
        checks(vec![check(20, "completed", Some("success"))]),
    );
    set_head_runs(&e.fake, "o/r", &head2, runs(vec![]));
    e.poll(&pr(8)).await;
    e.poll(&pr(8)).await;
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 5);
    assert_eq!(e.count(event::CHECKS_COMPLETED), 3);
    let last = e.events().pop().unwrap();
    assert_eq!(last.data["head_sha"], head2);
    assert_eq!(last.data["conclusion"], "success");

    // Outsider-chosen names never reach the delivered JSON.
    for ev in e.events() {
        let json = serde_json::to_string(&ev).unwrap();
        for mark in ["MK-NAME", "MK-SLUG", "MK-OUTPUT", "MK-WF"] {
            assert!(!json.contains(mark), "{mark} in {json}");
        }
    }
}

#[tokio::test]
async fn pull_opened_after_the_baseline_reports_from_its_first_poll() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([]));
    e.baseline().await;
    let head = sha('d');
    e.fake.set_pulls("o/r", json!([pull(9, "open", T2, &head)]));
    e.poll(&repo()).await;
    e.polling.sync_targets(&e.ctx).await.unwrap();
    set_reviews(
        &e.fake,
        "o/r",
        9,
        json!([review(1, "bob", "MEMBER", "APPROVED")]),
    );
    e.fake.set_check_runs(
        "o/r",
        &head,
        checks(vec![check(5, "completed", Some("success"))]),
    );
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.poll(&pr(9)).await;
    e.poll(&pr(9)).await;
    assert_eq!(
        e.kinds(),
        [
            event::PULL_REQUEST_OPENED,
            event::REVIEW_SUBMITTED,
            event::CHECK_RUN_COMPLETED,
            event::CHECKS_COMPLETED
        ]
    );
}

#[tokio::test]
async fn closed_pull_and_departed_repo_are_forgotten() {
    let mut e = env(&[]).await;
    e.subscribe("s", "github/o/r");
    let (h1, h12) = (sha('1'), sha('2'));
    e.repo_with(json!([
        pull(1, "open", T1, &h1),
        pull(12, "open", T1, &h12)
    ]));
    for (n, h) in [(1, &h1), (12, &h12)] {
        set_reviews(&e.fake, "o/r", n, json!([]));
        e.fake.set_check_runs("o/r", h, checks(vec![]));
    }
    e.baseline().await;
    e.poll(&pr(1)).await;
    e.poll(&pr(12)).await;
    assert!(e.cursor("pr:o/r#1:reviews").is_some());

    e.fake.set_pulls(
        "o/r",
        json!([pull(1, "closed", T2, &h1), pull(12, "open", T1, &h12)]),
    );
    e.poll(&repo()).await;
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert!(e.polling.target(&pr(1)).is_none());
    assert!(e.cursor("pr:o/r#1:reviews").is_none());
    assert!(e.cursor("pr:o/r#1:checks").is_none());
    assert!(
        e.cursor("pr:o/r#12:reviews").is_some(),
        "#1 is not a prefix of #12"
    );
    assert!(e.cursor("pr:o/r#12:checks").is_some());

    e.store.delete_subscription("s").unwrap();
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert!(e.polling.target(&pr(12)).is_none());
    assert!(e.cursor("pr:o/r#12:reviews").is_none());
    assert!(e.cursor("repo:o/r:pulls").is_none());
}

#[tokio::test]
async fn unreadable_check_runs_keep_reviews_going() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([pull(7, "open", T1, &sha('e'))]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    // No check-runs route: every check-runs request is a 404.
    e.baseline().await;
    e.poll(&pr(7)).await;
    set_reviews(
        &e.fake,
        "o/r",
        7,
        json!([review(1, "bob", "MEMBER", "APPROVED")]),
    );
    let o = e.poll(&pr(7)).await;
    assert_eq!(o.status, PollStatus::Changed);
    assert_eq!(e.kinds(), [event::REVIEW_SUBMITTED]);
    let st = e.polling.target(&pr(7)).unwrap();
    let err = st.last_error.clone().unwrap();
    assert!(err.contains("Checks: read"), "{err}");
    assert!(
        st.due < Instant::now() + secs(60),
        "not the long unreadable pause"
    );

    // Once readable, the notice goes away.
    let head = sha('e');
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.poll(&pr(7)).await;
    assert_eq!(e.polling.target(&pr(7)).unwrap().last_error, None);
}

#[tokio::test]
async fn forbidden_check_runs_keep_reviews_going() {
    let mut e = env(&["o/r"]).await;
    let head = sha('e');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;
    // The reviews request goes through; the check-runs request right after it is a 403.
    let body = json!([review(1, "bob", "MEMBER", "APPROVED")]);
    e.fake.inject_with_body(1, 200, &[], body);
    e.fake.inject(1, 403, &[]);
    let o = e.poll(&pr(7)).await;
    assert_eq!(o.status, PollStatus::Changed);
    assert_eq!(e.kinds(), [event::REVIEW_SUBMITTED]);
    let err = e
        .polling
        .target(&pr(7))
        .unwrap()
        .last_error
        .clone()
        .unwrap();
    assert!(err.contains("Checks: read"), "{err}");
}

#[tokio::test]
async fn subscriptions_cap_and_repository_changes_wake() {
    let mut e = env(&["o/r"]).await;
    let head = sha('f');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    e.baseline().await;
    for _ in 0..7 {
        e.poll(&pr(7)).await;
        e.poll(&repo()).await;
    }
    assert_eq!(e.interval(&pr(7)), secs(120));
    let due = e.polling.target(&pr(7)).unwrap().due;
    // The cap reaches the already scheduled poll at the next target sync.
    e.subscribe("pr7", "github/o/r/pr/7");
    e.polling.sync_targets(&e.ctx).await.unwrap();
    let st = e.polling.target(&pr(7)).unwrap();
    assert_eq!(st.interval, secs(30));
    assert_eq!(st.due, due - secs(90), "30 s after the last poll");
    for _ in 0..3 {
        e.poll(&pr(7)).await;
        e.poll(&repo()).await;
    }
    assert_eq!(
        e.interval(&pr(7)),
        secs(30),
        "the subscribed PR stays capped"
    );
    assert_eq!(e.interval(&repo()), secs(120), "the repository is not");
    e.subscribe("repo", "github/o/r/**");
    e.polling.sync_targets(&e.ctx).await.unwrap();
    e.poll(&repo()).await;
    assert_eq!(e.interval(&repo()), secs(30));

    // A new comment on PR 7 seen by the repository poll: PR 7 is due now at min.
    let c = json!({
        "id": 1, "updated_at": T4, "created_at": T4, "body": "hi",
        "html_url": "https://github.com/o/r/pull/7#issuecomment-1",
        "user": { "login": "bob", "type": "User" }, "author_association": "MEMBER",
    });
    e.fake.set_comments("o/r", json!([c]));
    assert!(e.polling.target(&pr(7)).unwrap().due > Instant::now());
    e.poll(&repo()).await;
    let st = e.polling.target(&pr(7)).unwrap();
    assert!(st.due <= Instant::now());
    assert_eq!(st.interval, secs(10));
}

#[tokio::test]
async fn bad_head_sha_is_an_error_not_a_request() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([pull(7, "open", T1, "../../x")]));
    e.baseline().await;
    let before = e.fake.requests().len();
    assert!(e.polling.poll_now(&pr(7), &e.ctx).await.is_none());
    let err = e
        .polling
        .target(&pr(7))
        .unwrap()
        .last_error
        .clone()
        .unwrap();
    assert!(err.contains("invalid head sha"), "{err}");
    assert_eq!(e.fake.requests().len(), before);
}

#[tokio::test]
async fn forgetting_a_repository_drops_its_pull_state_only() {
    use hookhub::source::Poller;
    let e = env(&[]).await;
    let mut batch = Batch::default();
    for key in ["pr:o/r#3:reviews", "pr:o/r2#3:reviews", "repo:o/r:pulls"] {
        batch.cursors.push((key.to_owned(), json!({})));
    }
    e.ctx.commit(batch).await.unwrap();
    let client = GithubClient::new(e.fake.base_url(), Secret::new("ghp_test")).unwrap();
    GithubPoller::new(client)
        .forget(&repo(), &e.ctx)
        .await
        .unwrap();
    assert!(e.cursor("pr:o/r#3:reviews").is_none());
    assert!(e.cursor("repo:o/r:pulls").is_none());
    assert!(
        e.cursor("pr:o/r2#3:reviews").is_some(),
        "o/r2 is another repository"
    );
}

fn review_at(id: u64, submitted: &str) -> Value {
    let mut r = review(id, "bob", "MEMBER", "APPROVED");
    r["submitted_at"] = json!(submitted);
    r
}

fn check_at(id: u64, completed: &str) -> Value {
    let mut c = check(id, "completed", Some("success"));
    c["completed_at"] = json!(completed);
    c
}

#[tokio::test]
async fn expired_seen_rows_do_not_bring_old_reviews_and_checks_back() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;

    // Older than the retention cutoff (2026-11-02T00:00:00Z: the clock minus 30 days), so their
    // seen rows may expire.
    let (r1, r2) = (review_at(1, OLD1), review_at(2, OLD2));
    set_reviews(&e.fake, "o/r", 7, json!([r1, r2]));
    e.fake
        .set_check_runs("o/r", &head, checks(vec![check_at(10, OLD1)]));
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::REVIEW_SUBMITTED), 2);
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 1);
    assert_eq!(
        e.cursor("pr:o/r#7:reviews").unwrap()["hw"],
        json!({ "at": OLD2, "ids": [2] })
    );

    // (a) Retention purged the seen rows and the events (so dedup cannot help); cursors stay.
    e.keep_only_cursors(&[
        "repo:o/r:pulls",
        "pr:o/r#7:reviews",
        "pr:o/r#7:checks",
        "pr:o/r#7:runs",
    ])
    .await;
    assert!(
        e.store
            .seen("github", "pr:o/r#7:review:1")
            .unwrap()
            .is_none()
    );
    assert!(e.events().is_empty());
    let r3 = review_at(3, T3);
    set_reviews(&e.fake, "o/r", 7, json!([r1, r2, r3]));
    // (c) and a new check run completing next to the forgotten one.
    e.fake.set_check_runs(
        "o/r",
        &head,
        checks(vec![check_at(10, OLD1), check_at(11, T2)]),
    );
    e.poll(&pr(7)).await;
    let ids: Vec<Value> = e
        .events()
        .iter()
        .filter(|ev| ev.kind == event::REVIEW_SUBMITTED)
        .map(|ev| ev.data["review_id"].clone())
        .collect();
    assert_eq!(ids, [json!(3)], "only review 3 is new");
    let checks_ids: Vec<Value> = e
        .events()
        .iter()
        .filter(|ev| ev.kind == event::CHECK_RUN_COMPLETED)
        .map(|ev| ev.data["check_run_id"].clone())
        .collect();
    assert_eq!(checks_ids, [json!(11)], "only check run 11 is new");
    // The whole-set decision is unaffected: it still completes after the second poll.
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 1);

    // (b) A new review in the same second as the high-water mark is not lost.
    let r4 = review_at(4, T3);
    set_reviews(&e.fake, "o/r", 7, json!([r1, r2, r3, r4]));
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::REVIEW_SUBMITTED), 2);

    // (c) Below the high-water mark but within the retention period: a seen row could not have
    // expired yet, so it is new. One second older than the cutoff is taken for a purged one.
    let at_cutoff = review_at(5, "2026-11-02T00:00:00Z");
    let before_cutoff = review_at(6, "2026-11-01T23:59:59Z");
    set_reviews(
        &e.fake,
        "o/r",
        7,
        json!([r1, r2, r3, r4, at_cutoff, before_cutoff]),
    );
    e.poll(&pr(7)).await;
    let last = e.events().pop().unwrap();
    assert_eq!(e.count(event::REVIEW_SUBMITTED), 3);
    assert_eq!(last.data["review_id"], 5);
}

const OLD1: &str = "2026-10-01T01:00:00Z";
const OLD2: &str = "2026-10-01T02:00:00Z";

#[tokio::test]
async fn late_check_run_older_than_the_high_water_mark_is_reported() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;
    e.fake
        .set_check_runs("o/r", &head, checks(vec![check_at(10, T3)]));
    e.poll(&pr(7)).await;
    // An app reporting a completed run with its own (earlier) completion time.
    e.fake.set_check_runs(
        "o/r",
        &head,
        checks(vec![check_at(10, T3), check_at(11, T2)]),
    );
    e.poll(&pr(7)).await;
    let ids: Vec<Value> = e
        .events()
        .iter()
        .filter(|ev| ev.kind == event::CHECK_RUN_COMPLETED)
        .map(|ev| ev.data["check_run_id"].clone())
        .collect();
    assert_eq!(ids, [json!(10), json!(11)]);
}

/// Check runs of `head` all done; its workflow-run lookup set up by the caller.
async fn all_checks_done(e: &mut Env, head: &str) {
    e.repo_with(json!([pull(7, "open", T1, head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", head, checks(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;
    e.fake
        .set_check_runs("o/r", head, checks(vec![check_at(10, T3)]));
}

#[tokio::test]
async fn unreadable_workflow_runs_block_completion_without_pinning() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    all_checks_done(&mut e, &head).await;
    // No route for the repository runs either, so `?head_sha=` cannot fall back to it: a 404.
    e.fake
        .state
        .lock()
        .unwrap()
        .routes
        .remove("/repos/o/r/actions/runs");
    for _ in 0..4 {
        let o = e.poll(&pr(7)).await;
        assert!(!o.pin_min);
        assert!(o.warning.as_deref().unwrap().contains("Actions: read"));
    }
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);
    assert!(e.interval(&pr(7)) > secs(10), "the interval grows");
    let runs_reqs = e
        .fake
        .requests()
        .iter()
        .filter(|r| {
            r.query
                .as_deref()
                .is_some_and(|q| q.starts_with("head_sha="))
        })
        .count();
    assert_eq!(runs_reqs, 4, "the head runs were asked for each time");
}

#[tokio::test]
async fn cut_off_workflow_runs_never_complete() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    all_checks_done(&mut e, &head).await;
    let key = format!("/repos/o/r/actions/runs?head_sha={head}&per_page=100");
    let next = format!("<{}{key}&page=2>; rel=\"next\"", e.fake.base_url());
    let page = (runs(vec![wrun(1, "completed")]), Some(next));
    e.fake.state.lock().unwrap().pages.insert(key.clone(), page);
    let o = e.poll(&pr(7)).await;
    assert_eq!(o.truncated, 1);
    assert!(!o.pin_min);
    // Both lists unchanged now: 304s keep the "unknown" verdict.
    for _ in 0..3 {
        let before = e.fake.requests().len();
        let o = e.poll(&pr(7)).await;
        assert!(!o.pin_min);
        let reqs = &e.fake.requests()[before..];
        assert!(
            reqs.iter()
                .any(|r| r.query.as_deref() == Some(&key[key.find('?').unwrap() + 1..]))
        );
    }
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);
}

#[tokio::test]
async fn pull_already_closed_when_first_seen_gets_no_fresh_marker() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([]));
    e.baseline().await;
    e.fake
        .set_pulls("o/r", json!([pull(5, "closed", T2, &sha('5'))]));
    e.poll(&repo()).await;
    assert_eq!(
        e.kinds(),
        [event::PULL_REQUEST_OPENED, event::PULL_REQUEST_CLOSED]
    );
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:5:")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn reopened_fresh_pull_starts_at_a_baseline() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([]));
    e.baseline().await;
    let head = sha('9');
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    set_reviews(&e.fake, "o/r", 9, json!([review_at(1, T2)]));
    e.fake.set_pulls("o/r", json!([pull(9, "open", T2, &head)]));
    e.poll(&repo()).await;
    e.polling.sync_targets(&e.ctx).await.unwrap();
    e.poll(&pr(9)).await;
    assert_eq!(e.count(event::REVIEW_SUBMITTED), 1);

    // Closed: the PR target and its fresh marker go.
    e.fake
        .set_pulls("o/r", json!([pull(9, "closed", T3, &head)]));
    e.poll(&repo()).await;
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert!(e.polling.target(&pr(9)).is_none());
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:9:")
            .unwrap()
            .is_none()
    );

    // Reopened: the old review is not reported again; a later one is.
    e.fake.set_pulls("o/r", json!([pull(9, "open", T4, &head)]));
    e.poll(&repo()).await;
    e.polling.sync_targets(&e.ctx).await.unwrap();
    assert_eq!(e.count(event::PULL_REQUEST_REOPENED), 1);
    e.poll(&pr(9)).await;
    assert_eq!(
        e.count(event::REVIEW_SUBMITTED),
        1,
        "baseline after reopening"
    );
    set_reviews(
        &e.fake,
        "o/r",
        9,
        json!([review_at(1, T2), review_at(2, T4)]),
    );
    e.poll(&pr(9)).await;
    assert_eq!(e.count(event::REVIEW_SUBMITTED), 2);
}

#[tokio::test]
async fn fresh_marker_of_pull_1_is_not_a_prefix_of_12() {
    use hookhub::source::{Poller, SeenUpdate};
    let e = env(&[]).await;
    let mut batch = Batch::default();
    for n in [1, 12] {
        batch.seen.push(SeenUpdate {
            object_key: format!("repo:o/r:fresh:{n}:"),
            version: "1".into(),
        });
    }
    e.ctx.commit(batch).await.unwrap();
    let client = GithubClient::new(e.fake.base_url(), Secret::new("ghp_test")).unwrap();
    GithubPoller::new(client)
        .forget(&pr(1), &e.ctx)
        .await
        .unwrap();
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:1:")
            .unwrap()
            .is_none()
    );
    assert!(
        e.store
            .seen("github", "repo:o/r:fresh:12:")
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn two_pulls_on_one_head_each_get_their_check_events() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([
        pull(7, "open", T1, &head),
        pull(8, "open", T1, &head)
    ]));
    for n in [7, 8] {
        set_reviews(&e.fake, "o/r", n, json!([]));
    }
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    for n in [7, 8] {
        e.poll(&pr(n)).await;
    }
    e.fake
        .set_check_runs("o/r", &head, checks(vec![check_at(10, T3)]));
    for _ in 0..2 {
        for n in [7, 8] {
            e.poll(&pr(n)).await;
        }
    }
    for kind in [event::CHECK_RUN_COMPLETED, event::CHECKS_COMPLETED] {
        let mut res: Vec<String> = e
            .events()
            .into_iter()
            .filter(|ev| ev.kind == kind)
            .map(|ev| ev.resource)
            .collect();
        res.sort();
        assert_eq!(res, ["github/o/r/pr/7", "github/o/r/pr/8"], "{kind}");
    }
}

#[tokio::test]
async fn failing_runs_lookup_keeps_the_check_events() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;
    // The last check finishes; the runs lookup right after it fails with a 500.
    let done = checks(vec![check_at(10, T3)]);
    e.fake.inject_with_body(1, 200, &[], json!([]));
    e.fake.inject_with_body(1, 200, &[], done.clone());
    e.fake.inject(1, 500, &[]);
    assert!(e.polling.poll_now(&pr(7), &e.ctx).await.is_none());
    assert_eq!(
        e.count(event::CHECK_RUN_COMPLETED),
        1,
        "stored before the runs lookup"
    );
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);
    e.fake.set_check_runs("o/r", &head, done);
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0, "first time met");
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 1);
    assert_eq!(e.count(event::CHECK_RUN_COMPLETED), 1);
}

#[tokio::test]
async fn unconfirmed_poll_restarts_the_two_poll_count() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    e.repo_with(json!([pull(7, "open", T1, &head)]));
    set_reviews(&e.fake, "o/r", 7, json!([]));
    e.fake.set_check_runs("o/r", &head, checks(vec![]));
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.baseline().await;
    e.poll(&pr(7)).await;
    let done = checks(vec![check_at(10, T3)]);
    e.fake.set_check_runs("o/r", &head, done.clone());
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0, "first time met");
    // Check runs unreadable for one poll.
    let path = format!("/repos/o/r/commits/{head}/check-runs");
    e.fake.state.lock().unwrap().routes.remove(&path);
    let o = e.poll(&pr(7)).await;
    assert!(o.warning.is_some());
    assert!(e.cursor("pr:o/r#7:checks").unwrap()["first_met"].is_null());
    e.fake.set_check_runs("o/r", &head, done);
    e.poll(&pr(7)).await;
    assert_eq!(
        e.count(event::CHECKS_COMPLETED),
        0,
        "counted as the first again"
    );
    e.poll(&pr(7)).await;
    assert_eq!(e.count(event::CHECKS_COMPLETED), 1);
}

#[tokio::test]
async fn cut_off_run_list_with_a_running_run_pins() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    all_checks_done(&mut e, &head).await;
    let key = format!("/repos/o/r/actions/runs?head_sha={head}&per_page=100");
    let next = format!("<{}{key}&page=2>; rel=\"next\"", e.fake.base_url());
    let page = (runs(vec![wrun(1, "in_progress")]), Some(next));
    e.fake.state.lock().unwrap().pages.insert(key, page);
    let o = e.poll(&pr(7)).await;
    assert_eq!(o.truncated, 1);
    assert!(o.pin_min);
    assert_eq!(e.count(event::CHECKS_COMPLETED), 0);
}

#[tokio::test]
async fn check_runs_are_asked_for_the_latest_only() {
    let mut e = env(&["o/r"]).await;
    let head = sha('a');
    all_checks_done(&mut e, &head).await;
    set_head_runs(&e.fake, "o/r", &head, runs(vec![]));
    e.poll(&pr(7)).await;
    let q: Vec<String> = e
        .fake
        .requests()
        .into_iter()
        .filter(|r| r.path.ends_with("/check-runs"))
        .filter_map(|r| r.query)
        .collect();
    assert!(!q.is_empty());
    assert!(q.iter().all(|q| q == "filter=latest&per_page=100"), "{q:?}");
}

#[tokio::test]
async fn new_head_in_the_same_second_wakes_the_pull() {
    let mut e = env(&["o/r"]).await;
    e.repo_with(json!([pull(7, "open", T1, &sha('a'))]));
    e.baseline().await;
    e.fake
        .set_pulls("o/r", json!([pull(7, "open", T1, &sha('b'))]));
    let o = e.poll(&repo()).await;
    assert_eq!(o.wake, [pr(7)]);
}
