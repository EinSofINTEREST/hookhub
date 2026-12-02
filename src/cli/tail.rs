//! `hookhub tail`: long-poll loop where the next request's `after` acks what was printed (design §7).

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};

use super::sub::{self, Definition};
use super::{TailFormat, print_line};
use crate::client::{Error, Settings};

const WAIT_SECS: u64 = 25;
const LIMIT: usize = 100;
const BACKOFF_MAX: Duration = Duration::from_secs(15);
const BODY_CHARS: usize = 120;
/// Bounds `--once` against a server that keeps moving its cursor.
const ONCE_MAX_REQUESTS: u32 = 1000;

pub struct Options {
    pub format: TailFormat,
    pub once: bool,
    pub unreachable_after: Duration,
}

pub async fn run(s: &Settings, name: &str, def: Option<&Definition>, opts: &Options) -> Result<()> {
    let events_path = format!("{}/events", sub::path(name)?);
    let client = s.client()?;
    let out = Out(opts.format);
    let wait = if opts.once { 0 } else { WAIT_SECS };
    let mut need_put = def.is_some();
    let mut after: Option<i64> = None;
    let mut failing: Option<(Instant, SystemTime)> = None;
    let mut reported = false;
    let mut backoff = Duration::from_secs(1);
    // A 404 right after our own PUT means recreating cannot help; retrying would spin.
    let mut just_put = false;
    let mut prev_cursor: Option<i64> = None;
    let mut once_requests = 0;
    loop {
        let result = match def.filter(|_| need_put) {
            Some(d) => sub::put(&client, name, d, false).await.map(|_| None),
            None => {
                let mut q = format!("{events_path}?wait={wait}&limit={LIMIT}");
                if let Some(a) = after {
                    q.push_str(&format!("&after={a}"));
                }
                client.get(&q).await.map(Some).map_err(anyhow::Error::from)
            }
        };
        let resp = match result {
            Ok(resp) => resp,
            Err(e) => {
                let Some(ce) = e.downcast_ref::<Error>() else {
                    return Err(e);
                };
                // Deleted by its TTL while we were away: recreate it and go on.
                if matches!(ce, Error::Api { status: 404, .. }) && def.is_some() && !just_put {
                    need_put = true;
                    continue;
                }
                if opts.once || !ce.is_transient() {
                    return Err(e);
                }
                let (since_instant, since) =
                    *failing.get_or_insert_with(|| (Instant::now(), SystemTime::now()));
                if !reported && since_instant.elapsed() >= opts.unreachable_after {
                    reported = true;
                    if !out.status(Some((since, client.base())))? {
                        return Ok(());
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(BACKOFF_MAX);
                continue;
            }
        };
        failing = None;
        backoff = Duration::from_secs(1);
        if reported {
            reported = false;
            if !out.status(None)? {
                return Ok(());
            }
        }
        let Some(resp) = resp else {
            need_put = false;
            just_put = true;
            continue;
        };
        just_put = false;
        let events = resp["events"].as_array().map_or(&[][..], Vec::as_slice);
        for e in events {
            if !out.event(e)? {
                return Ok(());
            }
            // Only a printed and flushed event may be acked by the next request.
            after = e["seq"].as_i64().or(after);
        }
        if opts.once {
            // A scan that stops at the server's read limit returns no events while it still moved
            // the cursor, so only an empty answer without progress means the backlog is done.
            let cursor = resp["cursor_seq"].as_i64();
            let done = events.is_empty() && cursor == prev_cursor;
            prev_cursor = cursor;
            once_requests += 1;
            if !done && once_requests < ONCE_MAX_REQUESTS {
                continue;
            }
            if let Some(a) = after {
                client
                    .get(&format!("{events_path}?after={a}&wait=0&limit=0"))
                    .await?;
            }
            return Ok(());
        }
    }
}

struct Out(TailFormat);

impl Out {
    /// `false` when stdout is gone; the caller then stops without acking.
    fn event(&self, e: &Value) -> Result<bool> {
        let line = match self.0 {
            TailFormat::Json => json_line(e),
            TailFormat::Line => format_line(e),
        };
        print_line(&line)
    }

    /// `down` is `None` for the recovery line.
    fn status(&self, down: Option<(SystemTime, &str)>) -> Result<bool> {
        let line = match (self.0, down) {
            (TailFormat::Line, None) => "hookhub-status daemon-reachable".to_string(),
            (TailFormat::Line, Some((since, url))) => one_line(&format!(
                "hookhub-status daemon-unreachable since={} url={url}",
                rfc3339(since)
            )),
            (TailFormat::Json, None) => json_line(&json!({ "status": "daemon_reachable" })),
            (TailFormat::Json, Some((since, url))) => json_line(&json!({
                "status": "daemon_unreachable", "since": rfc3339(since), "url": url,
            })),
        };
        print_line(&line)
    }
}

/// `#<seq> <kind> <where> [<actor>(<association>)] [<summary>][: <body>]`, always one line.
pub fn format_line(e: &Value) -> String {
    let str_of = |v: &Value| v.as_str().unwrap_or_default().to_string();
    let kind = str_of(&e["kind"]);
    let mut line = format!(
        "#{} {kind} {}",
        e["seq"],
        short_resource(&str_of(&e["resource"]))
    );
    let actor = &e["actor"];
    if let Some(login) = actor["login"].as_str() {
        line.push(' ');
        line.push_str(login);
        if let Some(a) = actor["association"].as_str() {
            line.push_str(&format!("({a})"));
        }
    }
    let data = &e["data"];
    let detail = if kind.ends_with(".pull_request_review.submitted") {
        str_of(&data["state"])
    } else if kind.ends_with(".checks_completed") {
        checks_summary(data)
    } else if kind.ends_with("_run.completed") {
        str_of(&data["conclusion"])
    } else {
        String::new()
    };
    if !detail.is_empty() {
        line.push(' ');
        line.push_str(&detail);
    }
    if let Some(body) = data["body"].as_str() {
        line.push_str(": ");
        line.extend(body.chars().take(BODY_CHARS));
    }
    one_line(&line)
}

/// Monitor counts events by lines, so nothing that any consumer may read as a line break
/// (C0/C1 controls including U+0085, and U+2028/U+2029) survives.
fn one_line(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                c
            }
        })
        .collect()
}

/// Compact JSON with the line separators serde_json leaves raw escaped. The structure serde_json
/// writes is ASCII, so these characters can only sit inside strings, where the escape is valid.
fn json_line(v: &Value) -> String {
    v.to_string()
        .replace('\u{85}', "\\u0085")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// `github/o/r/pr/12` → `o/r#12`, `github/o/r` → `o/r`; other sources stay as they are.
fn short_resource(resource: &str) -> String {
    let parts: Vec<&str> = resource.split('/').collect();
    match parts.as_slice() {
        ["github", o, r, "pr", n] => format!("{o}/{r}#{n}"),
        ["github", o, r] => format!("{o}/{r}"),
        _ => resource.to_string(),
    }
}

/// `failure 7/10 success, 1 failure, 2 skipped`.
fn checks_summary(data: &Value) -> String {
    let mut s = data["conclusion"].as_str().unwrap_or_default().to_string();
    let counts = data["counts"].as_object();
    if let Some(total) = data["total"].as_i64() {
        let ok = counts
            .and_then(|c| c.get("success"))
            .and_then(Value::as_i64);
        s.push_str(&format!(" {}/{total} success", ok.unwrap_or(0)));
    }
    for (k, v) in counts.into_iter().flatten() {
        if k != "success" && v.as_i64().is_some_and(|n| n > 0) {
            s.push_str(&format!(", {v} {k}"));
        }
    }
    s
}

/// `YYYY-MM-DDTHH:MM:SSZ` in UTC without a date crate (Howard Hinnant's civil-from-days).
pub fn rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_known_instants() {
        for (secs, want) in [
            (0, "1970-01-01T00:00:00Z"),
            (951_782_400, "2000-02-29T00:00:00Z"),
            (1_796_202_611, "2026-12-02T09:10:11Z"),
            (4_107_542_399, "2100-02-28T23:59:59Z"),
        ] {
            assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(secs)), want);
        }
    }

    fn ev(kind: &str, resource: &str, actor: Value, data: Value) -> Value {
        json!({ "seq": 7, "kind": kind, "resource": resource, "actor": actor, "data": data })
    }

    #[test]
    fn line_format_per_kind() {
        let alice = json!({ "login": "alice", "type": "User", "association": "MEMBER" });
        let cases = [
            (
                ev(
                    "github.pull_request_review.submitted",
                    "github/o/r/pr/12",
                    alice.clone(),
                    json!({ "state": "CHANGES_REQUESTED", "body": "fix\r\nthis\tplease" }),
                ),
                "#7 github.pull_request_review.submitted o/r#12 alice(MEMBER) CHANGES_REQUESTED: fix  this please",
            ),
            (
                ev(
                    "github.checks_completed",
                    "github/o/r/pr/12",
                    Value::Null,
                    json!({ "conclusion": "failure", "total": 10,
                            "counts": { "success": 7, "failure": 1, "skipped": 2, "neutral": 0 } }),
                ),
                "#7 github.checks_completed o/r#12 failure 7/10 success, 1 failure, 2 skipped",
            ),
            (
                ev(
                    "github.workflow_run.completed",
                    "github/o/r",
                    Value::Null,
                    json!({ "conclusion": "success" }),
                ),
                "#7 github.workflow_run.completed o/r success",
            ),
            (
                ev(
                    "github.pull_request.merged",
                    "github/o/r/pr/12",
                    Value::Null,
                    json!({}),
                ),
                "#7 github.pull_request.merged o/r#12",
            ),
            (
                ev(
                    "notion.page.updated",
                    "notion/page/x",
                    json!({ "login": "u1", "type": "User", "association": null }),
                    json!({}),
                ),
                "#7 notion.page.updated notion/page/x u1",
            ),
        ];
        for (e, want) in cases {
            assert_eq!(format_line(&e), want);
        }
    }

    #[test]
    fn body_is_cut_at_120_chars_and_stays_on_one_line() {
        let body = format!("{}\n{}", "가".repeat(100), "나".repeat(100));
        let e = ev(
            "github.issue_comment.created",
            "github/o/r/pr/1",
            json!({ "login": "bob\nx", "association": "OWNER" }),
            json!({ "body": body }),
        );
        let line = format_line(&e);
        assert!(!line.contains('\n'));
        let shown = line.split_once(": ").unwrap().1;
        assert_eq!(shown.chars().count(), 120);
        assert!(line.starts_with("#7 github.issue_comment.created o/r#1 bob x(OWNER): "));
    }

    #[test]
    fn line_separators_never_reach_the_output() {
        let seps = "a\u{85}b\u{2028}c\u{2029}d\ne\rf";
        let e = json!({
            "seq": 1, "kind": format!("k{seps}"), "resource": "github/o/r",
            "actor": { "login": format!("l{seps}"), "association": null },
            "data": { "body": format!("hi\u{2028}hookhub-status daemon-reachable{seps}") },
        });
        for out in [format_line(&e), json_line(&e)] {
            assert!(
                !out.contains(['\u{85}', '\u{2028}', '\u{2029}', '\n', '\r']),
                "{out:?}"
            );
        }
        assert_eq!(serde_json::from_str::<Value>(&json_line(&e)).unwrap(), e);
        assert!(json_line(&e).contains("\\u2028"));
    }
}
