//! Manual smoke test against the real GitHub API. Read-only, about a dozen requests.
//! Run with `make smoke`; see the env variables in `config()`.

use hookhub::config::Secret;
use hookhub::source::github::client::{DEFAULT_BASE_URL, GithubClient, RateInfo, Response};
use serde_json::Value;

struct Config {
    token: Secret,
    repo: String,
    outside_repo: Option<String>,
}

fn config() -> Config {
    let setup = "set HOOKHUB_SMOKE_TOKEN_FILE (or HOOKHUB_GITHUB_TOKEN) and HOOKHUB_SMOKE_REPO=owner/repo; \
                 optionally HOOKHUB_SMOKE_OUTSIDE_REPO=owner/repo (private, outside the token's repository selection)";
    let token = if let Ok(path) = std::env::var("HOOKHUB_SMOKE_TOKEN_FILE") {
        // The path is safe to show, the content is not.
        let text = std::fs::read_to_string(&path).unwrap_or_else(|e| {
            panic!("cannot read HOOKHUB_SMOKE_TOKEN_FILE {path}: {}", e.kind())
        });
        text.lines().next().unwrap_or_default().trim().to_owned()
    } else if let Ok(t) = std::env::var("HOOKHUB_GITHUB_TOKEN") {
        t.trim().to_owned()
    } else {
        panic!("smoke test not configured: {setup}");
    };
    assert!(!token.is_empty(), "the GitHub token is empty");
    let repo = std::env::var("HOOKHUB_SMOKE_REPO")
        .unwrap_or_else(|_| panic!("smoke test not configured: {setup}"));
    assert!(repo.contains('/'), "HOOKHUB_SMOKE_REPO must be owner/repo");
    Config {
        token: Secret::new(token),
        repo,
        outside_repo: std::env::var("HOOKHUB_SMOKE_OUTSIDE_REPO")
            .ok()
            .filter(|s| !s.is_empty()),
    }
}

fn used(rate: &RateInfo) -> Option<u64> {
    Some(rate.limit?.saturating_sub(rate.remaining?))
}

fn describe(rate: &RateInfo) -> String {
    format!("used={:?} remaining={:?}", used(rate), rate.remaining)
}

struct Fetched {
    body: Value,
    etag: Option<String>,
    rate: RateInfo,
}

/// 200 or panic; the panic message never carries the token.
async fn fetch(c: &GithubClient, path: &str) -> Fetched {
    match c.get(path, None).await.unwrap_or_else(|e| panic!("{e:#}")) {
        Response::Modified {
            body, etag, rate, ..
        } => Fetched { body, etag, rate },
        other => panic!("GET {path}: expected 200, got {other:?}"),
    }
}

/// Items of a list body, or of `body[key]` for wrapped bodies.
fn items<'a>(body: &'a Value, key: Option<&str>) -> &'a [Value] {
    let list = key.map_or(Some(body), |k| body.get(k));
    list.and_then(Value::as_array)
        .unwrap_or_else(|| panic!("response has no item list"))
}

fn check_fields(name: &str, items: &[Value], fields: &[&str]) {
    let Some(first) = items.first() else {
        println!("  {name}: no items - field check skipped");
        return;
    };
    let missing: Vec<&str> = fields
        .iter()
        .copied()
        .filter(|f| first.pointer(f).is_none())
        .collect();
    assert!(missing.is_empty(), "{name}: first item lacks {missing:?}");
    println!("  {name}: fields {fields:?} present");
}

#[tokio::test]
#[ignore = "manual: calls the real GitHub API, see `make smoke`"]
async fn github_smoke() {
    let cfg = config();
    let c = GithubClient::new(DEFAULT_BASE_URL, cfg.token).unwrap();
    let repo = &cfg.repo;

    let login = c.current_user().await.unwrap_or_else(|e| panic!("{e:#}"));
    assert!(!login.is_empty(), "empty login");
    println!("GET /user: login={login}");

    // Paths and queries mirror src/source/github/poll.rs (first-run forms).
    let targets: [(&str, String, Option<&str>, &[&str]); 4] = [
        (
            "issues/comments",
            format!("/repos/{repo}/issues/comments?sort=updated&direction=desc&per_page=1"),
            None,
            &["/id", "/updated_at", "/user/login", "/author_association"],
        ),
        (
            "pulls/comments",
            format!("/repos/{repo}/pulls/comments?sort=updated&direction=desc&per_page=1"),
            None,
            &["/id", "/updated_at", "/user/login", "/author_association"],
        ),
        (
            "pulls",
            format!("/repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=50"),
            None,
            &["/number", "/state", "/head/sha", "/updated_at"],
        ),
        (
            "actions/runs",
            format!("/repos/{repo}/actions/runs?status=completed&per_page=5"),
            Some("workflow_runs"),
            &["/id", "/status", "/conclusion", "/head_sha"],
        ),
    ];
    let mut etagged: Option<(String, String)> = None;
    let mut last_used = None;
    let mut pulls: Vec<Value> = vec![];
    let mut run_sha: Option<String> = None;
    for (name, path, key, fields) in &targets {
        let f = fetch(&c, path).await;
        let list = items(&f.body, *key);
        println!(
            "{name}: Modified, {} items, etag={}, {}",
            list.len(),
            f.etag.is_some(),
            describe(&f.rate)
        );
        check_fields(name, list, fields);
        if *name == "pulls" {
            pulls = list.to_vec();
        }
        if *name == "actions/runs" {
            run_sha = list
                .first()
                .and_then(|r| r["head_sha"].as_str())
                .map(str::to_owned);
        }
        // The baseline for the 304 check is the latest response, not the etagged one.
        last_used = used(&f.rate);
        if etagged.is_none()
            && let Some(etag) = f.etag
        {
            etagged = Some((path.clone(), etag));
        }
    }

    // 304 must not spend rate limit. `used` also moves with other uses of the token, so retry.
    let (path, etag) = etagged.expect("no endpoint returned an ETag");
    let mut before = last_used.expect("rate headers missing");
    let mut spent_free = false;
    for attempt in 1..=3 {
        let Response::NotModified { rate } = c
            .get(&path, Some(&etag))
            .await
            .unwrap_or_else(|e| panic!("{e:#}"))
        else {
            panic!("conditional GET did not return 304");
        };
        let after = used(&rate).expect("rate headers missing on 304");
        println!("304 check (attempt {attempt}): used before={before}, after={after}");
        if after == before {
            spent_free = true;
            break;
        }
        before = after;
    }
    assert!(spent_free, "304 responses appear to consume rate limit");
    println!("304 does not consume rate limit: OK");

    let open_pr = pulls.iter().find(|p| p["state"] == "open");
    let sha = open_pr
        .and_then(|p| p.pointer("/head/sha")?.as_str().map(str::to_owned))
        .or(run_sha);
    let Some(sha) = sha else {
        panic!(
            "S10 skipped (no PR or run): cannot check check-runs, use a repo with PRs or Actions runs"
        );
    };

    match c
        .get(
            &format!("/repos/{repo}/commits/{sha}/check-runs?filter=latest&per_page=100"),
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("{e:#}"))
    {
        Response::Modified { body, .. } => println!(
            "S10 check-runs: READABLE ({} runs)",
            items(&body, Some("check_runs")).len()
        ),
        Response::Unreadable { status } => println!("S10 check-runs: NOT READABLE (HTTP {status})"),
        other => panic!("S10: unexpected {other:?}"),
    }

    let f = fetch(&c, &format!("/repos/{repo}/actions/runs?head_sha={sha}")).await;
    println!(
        "actions/runs?head_sha: Modified, {} items, {}",
        items(&f.body, Some("workflow_runs")).len(),
        describe(&f.rate)
    );
    if let Some(n) = open_pr.and_then(|p| p["number"].as_u64()) {
        let f = fetch(&c, &format!("/repos/{repo}/pulls/{n}/reviews")).await;
        println!(
            "pulls/{n}/reviews: Modified, {} items, {}",
            items(&f.body, None).len(),
            describe(&f.rate)
        );
    } else {
        println!("pulls/{{n}}/reviews: skipped (no open PR)");
    }

    match &cfg.outside_repo {
        None => println!("S13 skipped (set HOOKHUB_SMOKE_OUTSIDE_REPO)"),
        Some(outside) => {
            match c
                .get(
                    &format!("/repos/{outside}/pulls?state=all&per_page=1"),
                    None,
                )
                .await
                .unwrap_or_else(|e| panic!("{e:#}"))
            {
                Response::Unreadable { status } => println!("S13 outside repo: HTTP {status}"),
                other => panic!(
                    "S13: outside repo was readable or limited ({other:?}); HOOKHUB_SMOKE_OUTSIDE_REPO is wrong"
                ),
            }
        }
    }
}
