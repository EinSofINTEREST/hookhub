mod common;

use std::time::Duration;

use common::fake_github::{FakeGithub, spawn};
use hookhub::config::Secret;
use hookhub::source::github::client::{GithubClient, RateLevel, Response};
use serde_json::json;

const TOKEN: &str = "ghp_test_token_value";
const COMMENTS: &str = "/repos/o/r/issues/comments";

fn client(fake: &FakeGithub) -> GithubClient {
    GithubClient::new(fake.base_url(), Secret::new(TOKEN)).unwrap()
}

fn etag_of(resp: &Response) -> String {
    match resp {
        Response::Modified { etag, .. } => etag.clone().expect("200 carries an ETag"),
        other => panic!("expected 200, got {other:?}"),
    }
}

#[tokio::test]
async fn second_request_sends_etag_and_304_is_not_modified() {
    let fake = spawn().await;
    fake.set_comments("o/r", json!([{ "id": 1 }]));
    fake.set_rate(5000, 4000, 0);
    let c = client(&fake);
    let path = format!("{COMMENTS}?since=2026-12-02T00:00:00Z");

    let first = c.get(&path, None).await.unwrap();
    let etag = etag_of(&first);
    assert!(etag.starts_with("W/\""), "{etag}");
    let Response::Modified { body, .. } = &first else {
        unreachable!()
    };
    assert_eq!(body, &json!([{ "id": 1 }]));

    let second = c.get(&path, Some(&etag)).await.unwrap();
    let Response::NotModified { rate } = second else {
        panic!("expected 304, got {second:?}");
    };
    // 304 still carries rate headers the scheduler must use.
    assert_eq!(rate.remaining, Some(4000));

    let reqs = fake.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].method, "GET");
    assert_eq!(reqs[0].path, COMMENTS);
    assert_eq!(reqs[0].query.as_deref(), Some("since=2026-12-02T00:00:00Z"));
    assert!(!reqs[0].headers.contains_key("if-none-match"));
    assert_eq!(reqs[1].headers.get("if-none-match"), Some(&etag));
}

#[tokio::test]
async fn changed_body_with_old_etag_is_200_with_new_etag() {
    let fake = spawn().await;
    fake.set_comments("o/r", json!([{ "id": 1 }]));
    let c = client(&fake);
    let old = etag_of(&c.get(COMMENTS, None).await.unwrap());

    fake.set_comments("o/r", json!([{ "id": 1 }, { "id": 2 }]));
    let resp = c.get(COMMENTS, Some(&old)).await.unwrap();
    let new = etag_of(&resp);
    assert_ne!(new, old);
    let Response::Modified { body, .. } = resp else {
        unreachable!()
    };
    assert_eq!(body.as_array().map(Vec::len), Some(2));
}

#[tokio::test]
async fn sends_auth_accept_and_user_agent() {
    let fake = spawn().await;
    fake.set_user("octocat");
    client(&fake).get("/user", None).await.unwrap();
    let req = &fake.requests()[0];
    assert_eq!(
        req.headers.get("authorization").map(String::as_str),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(
        req.headers.get("accept").map(String::as_str),
        Some("application/vnd.github+json")
    );
    assert!(req.headers["user-agent"].starts_with("hookhub/"));
}

#[tokio::test]
async fn low_rate_remaining_is_frozen() {
    let fake = spawn().await;
    fake.set_comments("o/r", json!([]));
    fake.set_rate(5000, 750, 0); // 15%
    let Response::Modified { rate, .. } = client(&fake).get(COMMENTS, None).await.unwrap() else {
        panic!("expected 200");
    };
    assert_eq!(rate.limit, Some(5000));
    assert_eq!(rate.level(), RateLevel::Frozen);
}

#[tokio::test]
async fn forbidden_with_retry_after_is_rate_limited_for_that_long() {
    let fake = spawn().await;
    fake.set_comments("o/r", json!([]));
    fake.inject(1, 403, &[("retry-after", "42")]);
    let resp = client(&fake).get(COMMENTS, None).await.unwrap();
    assert!(
        matches!(resp, Response::RateLimited { wait, .. } if wait == Duration::from_secs(42)),
        "{resp:?}"
    );
}

#[tokio::test]
async fn forbidden_with_zero_remaining_waits_until_reset() {
    let fake = spawn().await;
    // A reset already in the past still yields the minimum wait, not zero.
    fake.set_rate(5000, 0, 1);
    fake.inject(1, 403, &[]);
    let resp = client(&fake).get(COMMENTS, None).await.unwrap();
    assert!(
        matches!(resp, Response::RateLimited { wait, .. } if wait == Duration::from_secs(1)),
        "{resp:?}"
    );
}

#[tokio::test]
async fn too_many_requests_without_hints_waits_default() {
    let fake = spawn().await;
    fake.inject(1, 429, &[]);
    let resp = client(&fake).get(COMMENTS, None).await.unwrap();
    assert!(
        matches!(resp, Response::RateLimited { wait, .. } if wait == Duration::from_secs(60)),
        "{resp:?}"
    );
}

#[tokio::test]
async fn not_found_and_plain_forbidden_are_unreadable() {
    let fake = spawn().await;
    fake.set_rate(5000, 4000, 0);
    fake.inject(1, 403, &[]);
    let c = client(&fake);
    assert_eq!(
        c.get(COMMENTS, None).await.unwrap(),
        Response::Unreadable { status: 403 }
    );
    // Not registered: the fake answers 404.
    assert_eq!(
        c.get("/repos/o/private/pulls", None).await.unwrap(),
        Response::Unreadable { status: 404 }
    );
}

#[tokio::test]
async fn link_next_is_returned_as_a_path() {
    let fake = spawn().await;
    fake.set_pulls("o/r", json!([]));
    let base = fake.base_url();
    fake.set_link(&format!(
        r#"<{base}/repos/o/r/pulls?page=2>; rel="next", <{base}/repos/o/r/pulls?page=5>; rel="last""#
    ));
    let Response::Modified { next, .. } =
        client(&fake).get("/repos/o/r/pulls", None).await.unwrap()
    else {
        panic!("expected 200");
    };
    assert_eq!(next.as_deref(), Some("/repos/o/r/pulls?page=2"));
}

#[tokio::test]
async fn link_next_to_another_host_is_an_error() {
    let fake = spawn().await;
    fake.set_pulls("o/r", json!([]));
    fake.set_link(r#"<https://evil.example/repos/o/r/pulls?page=2>; rel="next""#);
    let err = client(&fake)
        .get("/repos/o/r/pulls", None)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("outside the API base URL"),
        "{err:#}"
    );
}

#[tokio::test]
async fn server_error_is_err_without_token() {
    let fake = spawn().await;
    fake.inject(1, 500, &[]);
    let c = client(&fake);
    let err = c
        .get(&format!("{COMMENTS}?since=x"), None)
        .await
        .unwrap_err();
    let msg = format!("{err:#} {err:?}");
    assert!(msg.contains("500") && msg.contains(COMMENTS), "{msg}");
    assert!(!msg.contains(TOKEN) && !msg.contains("since=x"), "{msg}");
    assert!(!format!("{c:?}").contains(TOKEN));
}

#[tokio::test]
async fn current_user_returns_login() {
    let fake = spawn().await;
    fake.set_user("octocat");
    assert_eq!(client(&fake).current_user().await.unwrap(), "octocat");
}

#[tokio::test]
async fn current_user_fails_when_unreadable() {
    let fake = spawn().await; // no /user route -> 404
    let err = client(&fake).current_user().await.unwrap_err();
    assert!(err.to_string().contains("cannot read"), "{err:#}");
}

#[tokio::test]
async fn connection_refused_is_err() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let c = GithubClient::new(format!("http://{addr}"), Secret::new(TOKEN)).unwrap();
    let err = c.get(COMMENTS, None).await.unwrap_err();
    assert!(!format!("{err:#}").contains(TOKEN));
}

#[tokio::test]
async fn repo_list_helpers_register_github_paths() {
    let fake = spawn().await;
    fake.set_runs("o/r", json!({ "workflow_runs": [] }));
    fake.set_check_runs("o/r", "abc", json!({ "check_runs": [] }));
    let c = client(&fake);
    for path in [
        "/repos/o/r/actions/runs",
        "/repos/o/r/commits/abc/check-runs",
    ] {
        let resp = c.get(path, None).await.unwrap();
        assert!(
            matches!(resp, Response::Modified { .. }),
            "{path}: {resp:?}"
        );
    }
}

#[tokio::test]
async fn path_not_starting_with_single_slash_is_rejected_before_sending() {
    let fake = spawn().await;
    let c = client(&fake);
    for bad in ["@evil.example/x", "//evil.example/x", "repos/o/r", ""] {
        let err = c.get(bad, None).await.unwrap_err();
        assert!(err.to_string().contains("single '/'"), "{bad}: {err:#}");
    }
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn injected_rate_header_replaces_default() {
    let fake = spawn().await;
    fake.set_rate(5000, 4000, 0);
    fake.inject(1, 403, &[("X-RateLimit-Remaining", "0")]);
    let resp = client(&fake).get(COMMENTS, None).await.unwrap();
    let Response::RateLimited { rate, .. } = resp else {
        panic!("expected RateLimited, got {resp:?}");
    };
    assert_eq!(rate.remaining, Some(0));
}

#[tokio::test]
async fn forbidden_with_secondary_rate_limit_message_is_rate_limited() {
    let fake = spawn().await;
    fake.set_rate(5000, 4000, 1);
    fake.inject_with_body(
        1,
        403,
        &[],
        json!({ "message": "You have exceeded a secondary rate limit. Please wait a few minutes before you try again." }),
    );
    let resp = client(&fake).get(COMMENTS, None).await.unwrap();
    assert!(
        matches!(resp, Response::RateLimited { wait, .. } if wait == Duration::from_secs(60)),
        "{resp:?}"
    );
}

#[tokio::test]
async fn forbidden_with_other_or_missing_message_is_unreadable() {
    let fake = spawn().await;
    fake.set_rate(5000, 4000, 1);
    let c = client(&fake);
    for body in [
        json!({ "message": "Resource not accessible by personal access token" }),
        json!({ "documentation_url": "https://docs.github.com" }),
        json!("<html>Forbidden</html>"),
    ] {
        fake.inject_with_body(1, 403, &[], body.clone());
        assert_eq!(
            c.get(COMMENTS, None).await.unwrap(),
            Response::Unreadable { status: 403 },
            "{body}"
        );
    }
}
