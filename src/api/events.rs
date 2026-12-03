use std::time::Duration;

use axum::Json;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::Instant;
use utoipa::IntoParams;

use super::openapi::{ErrorBody, EventPage, EventSchema};
use super::subscriptions::missing;
use super::{ApiError, ApiState, GITHUB_LOGIN_META, Inner, blocking, path, query};
use crate::event::Event;
use crate::store::{Store, Subscription};

const WAIT_MAX_SECS: u64 = 60;
const LIMIT_DEFAULT: usize = 100;
const LIMIT_MAX: usize = 1000;
const SCAN_BATCH: usize = 500;

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(super) struct PollQuery {
    /// Acknowledges every event up to this seq first.
    after: Option<i64>,
    /// Seconds to wait for a matching event, at most 60.
    #[serde(default)]
    wait: u64,
    /// Events to return, at most 1000 (default 100).
    limit: Option<usize>,
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(super) struct GetQuery {
    /// Include the original payload.
    #[serde(default)]
    raw: bool,
}

/// Long-poll: `after` acks, filtered-out events are skipped without an ack (design §6, §7).
#[utoipa::path(
    get,
    path = "/v1/subscriptions/{name}/events",
    params(("name" = String, Path, description = "Subscription name"), PollQuery),
    responses(
        (status = 200, description = "Matching events after the cursor (may be empty)", body = EventPage),
        (status = 400, description = "Invalid query", body = ErrorBody),
        (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
        (status = 404, description = "No such subscription", body = ErrorBody),
        (status = 409, description = "Not a stream subscription", body = ErrorBody),
    ),
)]
pub(super) async fn poll(
    State(state): State<ApiState>,
    name: Result<Path<String>, PathRejection>,
    q: Result<Query<PollQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let name = path(name)?;
    let q = query(q)?;
    if q.wait > WAIT_MAX_SECS {
        return Err(ApiError::Invalid(format!(
            "wait must be at most {WAIT_MAX_SECS}"
        )));
    }
    let limit = q.limit.unwrap_or(LIMIT_DEFAULT);
    if limit > LIMIT_MAX {
        return Err(ApiError::Invalid(format!(
            "limit must be at most {LIMIT_MAX}"
        )));
    }
    if q.after.is_some_and(|a| a < 0) {
        return Err(ApiError::Invalid("after must not be negative".into()));
    }
    let deadline = Instant::now() + Duration::from_secs(q.wait);

    let s = state.inner.clone();
    let n = name.clone();
    let cursor = blocking(move || {
        let _guard = s.lock()?;
        let store = &s.store;
        let sub = stream_subscription(store, &n)?;
        let mut cursor = sub.cursor_seq;
        if let Some(after) = q.after {
            // Moving past the newest event would silently skip events not stored yet. Anything up
            // to the current cursor is already acked, even after retention deleted those events.
            if after > sub.cursor_seq.max(store.max_seq()?) {
                return Err(ApiError::Invalid(format!(
                    "after {after} is beyond the newest event"
                )));
            }
            store.advance_cursor(&n, after)?;
            cursor = cursor.max(after);
        }
        store.touch(&n)?;
        Ok(cursor)
    })
    .await?;
    if limit == 0 {
        return Ok(Json(json!({ "events": [], "cursor_seq": cursor })));
    }

    let scan_limit = state.scan_limit;
    let mut cursor = cursor;
    loop {
        // Checked before every scan, so a request arriving during shutdown never waits.
        if state.shutting_down() {
            return Ok(Json(json!({ "events": [], "cursor_seq": cursor })));
        }
        // Created before the scan so a commit between the scan and the wait still wakes us.
        let notified = state.inner.notify.notified();
        let s = state.inner.clone();
        let n = name.clone();
        let scanned = blocking(move || locked_scan(&s, &n, limit, scan_limit)).await?;
        if !scanned.events.is_empty() || Instant::now() >= deadline {
            let Scanned { events, cursor, .. } = scanned;
            return Ok(Json(json!({ "events": events, "cursor_seq": cursor })));
        }
        cursor = scanned.cursor;
        // The cursor moved and more events may already be stored: waiting could sleep past them.
        if scanned.capped {
            continue;
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => {}
            () = shutdown(state.shutdown.clone()) => {}
        }
    }
}

/// Resolves once the daemon stops (or its sender is gone); never without a receiver.
async fn shutdown(rx: Option<watch::Receiver<bool>>) {
    match rx {
        // `wait_for` sees the current value first, so a flip before this call is not missed.
        Some(mut rx) => {
            let _ = rx.wait_for(|stop| *stop).await;
        }
        None => std::future::pending().await,
    }
}

struct Scanned {
    events: Vec<Event>,
    cursor: i64,
    /// Stopped at `scan_limit` reads rather than at the newest event.
    capped: bool,
}

/// Only stream subscriptions are polled; a webhook worker owns the cursor of the others.
fn stream_subscription(store: &Store, name: &str) -> Result<Subscription, ApiError> {
    let sub = store.subscription(name)?.ok_or_else(|| missing(name))?;
    if sub.sink.get("type").and_then(Value::as_str) != Some("stream") {
        return Err(ApiError::Conflict(format!(
            "subscription '{name}' is not a stream subscription"
        )));
    }
    Ok(sub)
}

fn locked_scan(
    inner: &Inner,
    name: &str,
    limit: usize,
    scan_limit: usize,
) -> Result<Scanned, ApiError> {
    let _guard = inner.lock()?;
    scan(&inner.store, name, limit, scan_limit)
}

/// Collects up to `limit` matching events after the cursor, reading at most `scan_limit` events.
/// Non-matching events in front of the first match are passed by moving the cursor.
/// The caller holds the subscription lock so the filter and the cursor move agree.
fn scan(store: &Store, name: &str, limit: usize, scan_limit: usize) -> Result<Scanned, ApiError> {
    // Re-read each time: the subscription may have been replaced or deleted during the wait.
    let sub = stream_subscription(store, name)?;
    let me = store.meta(GITHUB_LOGIN_META)?;
    let mut found = Vec::new();
    let mut skip_to = sub.cursor_seq;
    let mut last = sub.cursor_seq;
    let mut read = 0;
    let capped = 'scan: loop {
        if read >= scan_limit {
            break true;
        }
        let want = SCAN_BATCH.min(scan_limit - read);
        let batch = store.events_after(last, want)?;
        let full = batch.len() == want;
        read += batch.len();
        for event in batch {
            last = event.seq;
            if sub.filter.matches(&event, me.as_deref()) {
                found.push(event);
                if found.len() == limit {
                    break 'scan false;
                }
            } else if found.is_empty() {
                skip_to = event.seq;
            }
        }
        if !full {
            break false;
        }
    };
    if skip_to > sub.cursor_seq {
        store.advance_cursor(name, skip_to)?;
    }
    Ok(Scanned {
        events: found,
        cursor: skip_to,
        capped,
    })
}

#[utoipa::path(
    get,
    path = "/v1/events/{key}",
    params(("key" = String, Path, description = "Event seq or event id"), GetQuery),
    responses(
        (status = 200, description = "The event", body = EventSchema),
        (status = 400, description = "Invalid query", body = ErrorBody),
        (status = 401, description = "Missing or invalid bearer token", body = ErrorBody),
        (status = 404, description = "No such event", body = ErrorBody),
    ),
)]
pub(super) async fn get(
    State(state): State<ApiState>,
    key: Result<Path<String>, PathRejection>,
    q: Result<Query<GetQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let key = path(key)?;
    let raw = query(q)?.raw;
    let s = state.inner.clone();
    blocking(move || {
        let event = match key.parse::<i64>() {
            Ok(seq) => s.store.event_by_seq(seq)?,
            Err(_) => s.store.event_by_id(&key)?,
        }
        .ok_or_else(|| ApiError::NotFound(format!("event '{key}' does not exist")))?;
        let mut v = serde_json::to_value(&event).map_err(anyhow::Error::from)?;
        if raw {
            v["raw"] = json!(event.raw);
        }
        Ok(Json(v))
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use serde_json::json;
    use tokio::sync::Notify;

    use super::*;
    use crate::config::{Github, Secret};
    use crate::event::Filter;
    use crate::store::NewSubscription;

    #[tokio::test]
    async fn poll_during_shutdown_answers_without_waiting() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .create_subscription(&NewSubscription {
                name: "s".into(),
                filter: Filter::default(),
                sink: json!({ "type": "stream" }),
                ttl_secs: None,
            })
            .unwrap();
        let (on, rx_on) = tokio::sync::watch::channel(true);
        let (closed, rx_closed) = tokio::sync::watch::channel(false);
        // A dropped sender (still `false`) must not leave the poll rescanning until the deadline.
        drop(closed);
        for rx in [rx_on, rx_closed] {
            let state = ApiState::new(
                store.clone(),
                Arc::new(Notify::new()),
                Secret::new("t"),
                &Github::default(),
                "v",
            )
            .with_shutdown(rx);
            let q = PollQuery {
                after: None,
                wait: WAIT_MAX_SECS,
                limit: None,
            };
            let call = poll(State(state), Ok(Path("s".into())), Ok(Query(q)));
            let Json(body) = tokio::time::timeout(Duration::from_secs(2), call)
                .await
                .expect("long-poll waited during shutdown")
                .unwrap();
            assert_eq!(body, json!({ "events": [], "cursor_seq": 0 }));
        }
        drop(on);
    }

    #[test]
    fn scan_waits_for_the_subscription_lock() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .create_subscription(&NewSubscription {
                name: "s".into(),
                filter: Filter::default(),
                sink: json!({ "type": "stream" }),
                ttl_secs: None,
            })
            .unwrap();
        let state = ApiState::new(
            store,
            Arc::new(Notify::new()),
            Secret::new("t"),
            &Github::default(),
            "v",
        );
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let inner = state.inner.clone();
        let holder = std::thread::spawn(move || {
            let _guard = inner.lock().unwrap();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.recv().unwrap();
        let inner = state.inner.clone();
        let scanner =
            std::thread::spawn(move || locked_scan(&inner, "s", 10, 10).map(|s| s.cursor));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!scanner.is_finished(), "scan ran while the lock was held");
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(scanner.join().unwrap().unwrap(), 0);
    }
}
