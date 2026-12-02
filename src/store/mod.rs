//! SQLite store: events, subscriptions, source cursors, seen snapshots and dead letters (design §8).
//!
//! The API is synchronous; async callers wrap calls in `spawn_blocking`.

use std::collections::BTreeSet;
use std::fs::{DirBuilder, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use anyhow::{Context, Result, anyhow, bail, ensure};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::de::DeserializeOwned;

use crate::event::{Actor, Event, Filter, NewEvent, event_id, watch_target};

const MIGRATIONS: &[&str] = &[include_str!("migrations/0001_init.sql")];

const NOW: &str = "strftime('%Y-%m-%dT%H:%M:%fZ','now')";

const EVENT_COLUMNS: &str = "seq, id, source, kind, resource, actor_login, actor_type, \
     actor_association, occurred_at, detected_at, summary, url, data, raw";

const SUB_COLUMNS: &str = "id, name, filter, sink, watches, cursor_seq, ttl_secs, last_used_at, \
     last_error, created_at";

const DEAD_LETTER_SELECT: &str = "SELECT d.id, d.sub_id, s.name, d.event_seq, d.attempts, \
     d.last_error, d.failed_at FROM dead_letters d JOIN subscriptions s ON s.id = d.sub_id";

/// What one source poll produced; committed atomically by [`Store::commit`].
#[derive(Debug, Default)]
pub struct Batch {
    pub events: Vec<NewEvent>,
    /// `(key, opaque value)` per source cursor.
    pub cursors: Vec<(String, serde_json::Value)>,
    pub seen: Vec<SeenUpdate>,
}

#[derive(Debug, Clone)]
pub struct SeenUpdate {
    pub object_key: String,
    pub version: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CommitStats {
    /// Events actually inserted (duplicates by `dedup_key` are ignored).
    pub inserted: usize,
    pub first_seq: Option<i64>,
    pub last_seq: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewSubscription {
    pub name: String,
    pub filter: Filter,
    pub sink: serde_json::Value,
    pub ttl_secs: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Subscription {
    pub id: i64,
    pub name: String,
    pub filter: Filter,
    pub sink: serde_json::Value,
    pub watches: Option<String>,
    pub cursor_seq: i64,
    pub ttl_secs: Option<i64>,
    pub last_used_at: String,
    pub last_error: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeadLetter {
    pub id: i64,
    pub sub_id: i64,
    pub subscription: String,
    pub event_seq: i64,
    pub attempts: i64,
    pub last_error: String,
    pub failed_at: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PurgeStats {
    pub events: usize,
    pub dead_letters: usize,
    pub seen: usize,
}

pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    /// Opens (creating if needed) the database file with mode 0600 and its directory with 0700.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)
                .with_context(|| format!("cannot create state directory {}", dir.display()))?;
        }
        // Create the file ourselves so SQLite never creates it with the umask default.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("cannot open database {}", path.display()))?;
        // `mode` above only applies to new files; an existing one may be wider.
        let mode = file
            .metadata()
            .with_context(|| format!("cannot stat database {}", path.display()))?
            .permissions()
            .mode()
            & 0o777;
        ensure!(
            mode & 0o077 == 0,
            "database {} has mode {mode:04o}; it must not be accessible by group or others (chmod 600)",
            path.display()
        );
        drop(file);
        let conn = Connection::open(path)
            .with_context(|| format!("cannot open database {}", path.display()))?;
        Self::init(conn, true).with_context(|| format!("database {}", path.display()))
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?, false)
    }

    fn init(mut conn: Connection, wal: bool) -> Result<Self> {
        let mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(
            !wal || mode.eq_ignore_ascii_case("wal"),
            "cannot enable WAL journal mode (got {mode})"
        );
        conn.execute_batch("PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;")?;
        migrate(&mut conn)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    fn conn(&self) -> Result<MutexGuard<'_, Connection>> {
        // A panic while holding the lock leaves no open transaction behind (it rolls back on drop),
        // but surfacing it as an error keeps the caller in control.
        self.conn
            .lock()
            .map_err(|_| anyhow!("store lock poisoned by an earlier panic"))
    }

    /// Stores events, cursors and seen updates in one transaction; on error nothing is stored.
    pub fn commit(&self, source: &str, batch: Batch) -> Result<CommitStats> {
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        let mut stats = CommitStats::default();
        {
            let mut insert = tx.prepare(
                "INSERT OR IGNORE INTO events (id, dedup_key, source, kind, resource, actor_login, \
                 actor_type, actor_association, occurred_at, summary, url, data, raw) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            )?;
            for e in &batch.events {
                ensure!(
                    e.source == source,
                    "event '{}' has source '{}', expected '{source}'",
                    e.dedup_key,
                    e.source
                );
                let actor = e.actor.as_ref();
                let inserted = insert.execute(params![
                    event_id(&e.dedup_key),
                    e.dedup_key,
                    e.source,
                    e.kind,
                    e.resource,
                    actor.map(|a| &a.login),
                    actor.map(|a| &a.r#type),
                    actor.and_then(|a| a.association.as_ref()),
                    e.occurred_at,
                    e.summary,
                    e.url,
                    e.data.to_string(),
                    e.raw,
                ])?;
                if inserted == 1 {
                    let seq = tx.last_insert_rowid();
                    stats.inserted += 1;
                    stats.first_seq.get_or_insert(seq);
                    stats.last_seq = Some(seq);
                }
            }
            let mut cursor = tx.prepare(&format!(
                "INSERT INTO cursors (source, key, value) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (source, key) DO UPDATE SET value = excluded.value, updated_at = {NOW}"
            ))?;
            for (key, value) in &batch.cursors {
                cursor.execute(params![source, key, value.to_string()])?;
            }
            let mut seen = tx.prepare(&format!(
                "INSERT INTO seen (source, object_key, version) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (source, object_key) DO UPDATE SET version = excluded.version, \
                 seen_at = {NOW}"
            ))?;
            for s in &batch.seen {
                seen.execute(params![source, s.object_key, s.version])?;
            }
        }
        tx.commit()?;
        Ok(stats)
    }

    pub fn cursor(&self, source: &str, key: &str) -> Result<Option<serde_json::Value>> {
        let text: Option<String> = self
            .conn()?
            .query_row(
                "SELECT value FROM cursors WHERE source = ?1 AND key = ?2",
                params![source, key],
                |r| r.get(0),
            )
            .optional()?;
        text.map(|t| serde_json::from_str(&t).context("corrupt cursor value"))
            .transpose()
    }

    pub fn seen(&self, source: &str, object_key: &str) -> Result<Option<String>> {
        Ok(self
            .conn()?
            .query_row(
                "SELECT version FROM seen WHERE source = ?1 AND object_key = ?2",
                params![source, object_key],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Deletes the cursors and seen rows of `source` whose key starts with `key_prefix`.
    pub fn forget(&self, source: &str, key_prefix: &str) -> Result<()> {
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        // substr instead of LIKE so '%' and '_' in keys are literal.
        tx.execute(
            "DELETE FROM cursors WHERE source = ?1 AND substr(key, 1, length(?2)) = ?2",
            params![source, key_prefix],
        )?;
        tx.execute(
            "DELETE FROM seen WHERE source = ?1 AND substr(object_key, 1, length(?2)) = ?2",
            params![source, key_prefix],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Creates a subscription that starts after the newest stored event.
    pub fn create_subscription(&self, new: &NewSubscription) -> Result<Subscription> {
        new.filter.validate()?;
        let conn = self.conn()?;
        conn.query_row(
            &format!(
                "INSERT INTO subscriptions (name, filter, sink, watches, cursor_seq, ttl_secs) \
                 VALUES (?1, ?2, ?3, ?4, (SELECT COALESCE(MAX(seq), 0) FROM events), ?5) \
                 RETURNING {SUB_COLUMNS}"
            ),
            params![
                new.name,
                serde_json::to_string(&new.filter)?,
                new.sink.to_string(),
                watch_target(new.filter.resource.as_deref()),
                new.ttl_secs,
            ],
            sub_row,
        )
        .with_context(|| format!("cannot create subscription '{}'", new.name))
    }

    /// Replaces the definition of an existing subscription, keeping its cursor. `None` if absent.
    pub fn replace_subscription(&self, new: &NewSubscription) -> Result<Option<Subscription>> {
        new.filter.validate()?;
        Ok(self
            .conn()?
            .query_row(
                &format!(
                    "UPDATE subscriptions SET filter = ?2, sink = ?3, watches = ?4, ttl_secs = ?5 \
                     WHERE name = ?1 RETURNING {SUB_COLUMNS}"
                ),
                params![
                    new.name,
                    serde_json::to_string(&new.filter)?,
                    new.sink.to_string(),
                    watch_target(new.filter.resource.as_deref()),
                    new.ttl_secs,
                ],
                sub_row,
            )
            .optional()?)
    }

    pub fn subscription(&self, name: &str) -> Result<Option<Subscription>> {
        Ok(self
            .conn()?
            .query_row(
                &format!("SELECT {SUB_COLUMNS} FROM subscriptions WHERE name = ?1"),
                [name],
                sub_row,
            )
            .optional()?)
    }

    pub fn subscriptions(&self) -> Result<Vec<Subscription>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(&format!(
            "SELECT {SUB_COLUMNS} FROM subscriptions ORDER BY name"
        ))?;
        let subs = stmt
            .query_map([], sub_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(subs)
    }

    /// Returns whether the subscription existed. Its dead letters go with it.
    pub fn delete_subscription(&self, name: &str) -> Result<bool> {
        Ok(self
            .conn()?
            .execute("DELETE FROM subscriptions WHERE name = ?1", [name])?
            == 1)
    }

    /// Moves the cursor forward to `seq`; never backwards. Returns whether the subscription exists.
    pub fn advance_cursor(&self, name: &str, seq: i64) -> Result<bool> {
        Ok(self.conn()?.execute(
            "UPDATE subscriptions SET cursor_seq = max(cursor_seq, ?2) WHERE name = ?1",
            params![name, seq],
        )? == 1)
    }

    /// Marks the subscription as used now (TTL clock). Returns whether it exists.
    pub fn touch(&self, name: &str) -> Result<bool> {
        Ok(self.conn()?.execute(
            &format!("UPDATE subscriptions SET last_used_at = {NOW} WHERE name = ?1"),
            [name],
        )? == 1)
    }

    pub fn set_last_error(&self, name: &str, error: Option<&str>) -> Result<bool> {
        Ok(self.conn()?.execute(
            "UPDATE subscriptions SET last_error = ?2 WHERE name = ?1",
            params![name, error],
        )? == 1)
    }

    /// Events with `seq > after`, oldest first, at most `limit`.
    pub fn events_after(&self, after: i64, limit: usize) -> Result<Vec<Event>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE seq > ?1 ORDER BY seq LIMIT ?2"
        ))?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let events = stmt
            .query_map(params![after, limit], event_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(events)
    }

    pub fn event_by_seq(&self, seq: i64) -> Result<Option<Event>> {
        Ok(self
            .conn()?
            .query_row(
                &format!("SELECT {EVENT_COLUMNS} FROM events WHERE seq = ?1"),
                [seq],
                event_row,
            )
            .optional()?)
    }

    pub fn event_by_id(&self, id: &str) -> Result<Option<Event>> {
        Ok(self
            .conn()?
            .query_row(
                &format!("SELECT {EVENT_COLUMNS} FROM events WHERE id = ?1"),
                [id],
                event_row,
            )
            .optional()?)
    }

    /// Highest stored seq, 0 when there are no events.
    pub fn max_seq(&self) -> Result<i64> {
        Ok(self
            .conn()?
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?)
    }

    /// `config_repos` ∪ repositories named by subscriptions, deduplicated and sorted.
    pub fn watched_repos(&self, config_repos: &[String]) -> Result<Vec<String>> {
        let conn = self.conn()?;
        let mut stmt =
            conn.prepare("SELECT DISTINCT watches FROM subscriptions WHERE watches IS NOT NULL")?;
        let mut set: BTreeSet<String> = config_repos.iter().cloned().collect();
        for repo in stmt.query_map([], |r| r.get(0))? {
            set.insert(repo?);
        }
        Ok(set.into_iter().collect())
    }

    pub fn add_dead_letter(
        &self,
        sub_id: i64,
        event_seq: i64,
        attempts: u32,
        last_error: &str,
    ) -> Result<i64> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO dead_letters (sub_id, event_seq, attempts, last_error) \
             VALUES (?1, ?2, ?3, ?4)",
            params![sub_id, event_seq, attempts, last_error],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Dead letters oldest first, optionally only those of one subscription (by name).
    pub fn dead_letters(&self, subscription: Option<&str>) -> Result<Vec<DeadLetter>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(&format!(
            "{DEAD_LETTER_SELECT} WHERE ?1 IS NULL OR s.name = ?1 ORDER BY d.id"
        ))?;
        let rows = stmt
            .query_map([subscription], dead_letter_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    pub fn dead_letter(&self, id: i64) -> Result<Option<DeadLetter>> {
        Ok(self
            .conn()?
            .query_row(
                &format!("{DEAD_LETTER_SELECT} WHERE d.id = ?1"),
                [id],
                dead_letter_row,
            )
            .optional()?)
    }

    /// Records another failed attempt in place (id kept, `failed_at` now). `false` if it is gone.
    pub fn update_dead_letter(&self, id: i64, attempts: u32, last_error: &str) -> Result<bool> {
        Ok(self.conn()?.execute(
            &format!(
                "UPDATE dead_letters SET attempts = ?2, last_error = ?3, failed_at = {NOW} \
                 WHERE id = ?1"
            ),
            params![id, attempts, last_error],
        )? == 1)
    }

    pub fn delete_dead_letter(&self, id: i64) -> Result<bool> {
        Ok(self
            .conn()?
            .execute("DELETE FROM dead_letters WHERE id = ?1", [id])?
            == 1)
    }

    /// Deletes rows older than `retention_days`, except events some subscription has not passed
    /// yet and events a remaining dead letter points to.
    pub fn purge_expired(&self, retention_days: u32) -> Result<PurgeStats> {
        ensure!(retention_days >= 1, "retention_days must be at least 1");
        let modifier = format!("-{retention_days} days");
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        // Dead letters go first so an expired one no longer protects its event.
        let dead_letters = tx.execute(
            "DELETE FROM dead_letters WHERE failed_at < strftime('%Y-%m-%dT%H:%M:%fZ','now', ?1)",
            [&modifier],
        )?;
        let events = tx.execute(
            "DELETE FROM events WHERE detected_at < strftime('%Y-%m-%dT%H:%M:%fZ','now', ?1) \
             AND seq <= COALESCE((SELECT MIN(cursor_seq) FROM subscriptions), seq) \
             AND seq NOT IN (SELECT event_seq FROM dead_letters)",
            [&modifier],
        )?;
        let seen = tx.execute(
            "DELETE FROM seen WHERE seen_at < strftime('%Y-%m-%dT%H:%M:%fZ','now', ?1)",
            [&modifier],
        )?;
        tx.commit()?;
        Ok(PurgeStats {
            events,
            dead_letters,
            seen,
        })
    }

    /// Deletes subscriptions unused for longer than their TTL and returns their names.
    pub fn expire_subscriptions(&self) -> Result<Vec<String>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "DELETE FROM subscriptions WHERE ttl_secs IS NOT NULL \
             AND unixepoch(last_used_at) + ttl_secs < unixepoch('now') RETURNING name",
        )?;
        let mut names = stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        names.sort();
        Ok(names)
    }

    pub fn meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn()?
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2) \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            [key, value],
        )?;
        Ok(())
    }
}

fn migrate(conn: &mut Connection) -> Result<()> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let current = usize::try_from(version)
        .map_err(|_| anyhow!("invalid database schema version {version}"))?;
    if current > MIGRATIONS.len() {
        bail!(
            "database schema version {current} is newer than this hookhub supports ({}); upgrade hookhub",
            MIGRATIONS.len()
        );
    }
    for (i, sql) in MIGRATIONS.iter().enumerate().skip(current) {
        let tx = conn.transaction()?;
        tx.execute_batch(sql)
            .with_context(|| format!("migration {} failed", i + 1))?;
        tx.pragma_update(None, "user_version", i64::try_from(i + 1)?)?;
        tx.commit()?;
    }
    Ok(())
}

fn json<T: DeserializeOwned>(row: &Row, idx: usize) -> rusqlite::Result<T> {
    let text: String = row.get(idx)?;
    serde_json::from_str(&text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(idx, rusqlite::types::Type::Text, Box::new(e))
    })
}

fn event_row(r: &Row) -> rusqlite::Result<Event> {
    let login: Option<String> = r.get(5)?;
    let actor = match login {
        Some(login) => Some(Actor {
            login,
            r#type: r.get(6)?,
            association: r.get(7)?,
        }),
        None => None,
    };
    Ok(Event {
        seq: r.get(0)?,
        id: r.get(1)?,
        source: r.get(2)?,
        kind: r.get(3)?,
        resource: r.get(4)?,
        actor,
        occurred_at: r.get(8)?,
        detected_at: r.get(9)?,
        summary: r.get(10)?,
        url: r.get(11)?,
        data: json(r, 12)?,
        raw: r.get(13)?,
    })
}

fn sub_row(r: &Row) -> rusqlite::Result<Subscription> {
    Ok(Subscription {
        id: r.get(0)?,
        name: r.get(1)?,
        filter: json(r, 2)?,
        sink: json(r, 3)?,
        watches: r.get(4)?,
        cursor_seq: r.get(5)?,
        ttl_secs: r.get(6)?,
        last_used_at: r.get(7)?,
        last_error: r.get(8)?,
        created_at: r.get(9)?,
    })
}

fn dead_letter_row(r: &Row) -> rusqlite::Result<DeadLetter> {
    Ok(DeadLetter {
        id: r.get(0)?,
        sub_id: r.get(1)?,
        subscription: r.get(2)?,
        event_seq: r.get(3)?,
        attempts: r.get(4)?,
        last_error: r.get(5)?,
        failed_at: r.get(6)?,
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use serde_json::json;

    use super::*;
    use crate::event::CHECKS_COMPLETED;

    static N: AtomicU32 = AtomicU32::new(0);

    /// Unique per-test directory under the system temp dir; removed on drop.
    struct Tmp(PathBuf);

    impl Tmp {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "hookhub-store-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            Tmp(dir)
        }
    }

    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    const OLD: &str = "2000-01-01T00:00:00.000Z";

    fn new_event(key: &str) -> NewEvent {
        NewEvent {
            dedup_key: key.into(),
            source: "github".into(),
            kind: CHECKS_COMPLETED.into(),
            resource: "github/o/r/pr/1".into(),
            actor: Some(Actor {
                login: "bob".into(),
                r#type: "User".into(),
                association: Some("MEMBER".into()),
            }),
            occurred_at: "2026-12-02T09:10:11Z".into(),
            summary: "s".into(),
            url: Some("https://example.invalid".into()),
            data: json!({"n": 1}),
            raw: Some("{\"raw\":true}".into()),
        }
    }

    fn batch(keys: &[&str], cursors: &[(&str, i64)], seen: &[(&str, &str)]) -> Batch {
        Batch {
            events: keys.iter().map(|k| new_event(k)).collect(),
            cursors: cursors
                .iter()
                .map(|(k, v)| (k.to_string(), json!(v)))
                .collect(),
            seen: seen
                .iter()
                .map(|(k, v)| SeenUpdate {
                    object_key: k.to_string(),
                    version: v.to_string(),
                })
                .collect(),
        }
    }

    fn sub(name: &str, resource: Option<&str>, ttl_secs: Option<i64>) -> NewSubscription {
        NewSubscription {
            name: name.into(),
            filter: Filter {
                resource: resource.map(Into::into),
                ..Filter::default()
            },
            sink: json!({"type": "stream"}),
            ttl_secs,
        }
    }

    fn exec(store: &Store, sql: &str) {
        store.conn.lock().unwrap().execute_batch(sql).unwrap();
    }

    #[test]
    fn store_is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<Store>();
    }

    #[test]
    fn failed_commit_changes_nothing() {
        let store = Store::open_in_memory().unwrap();
        store
            .commit("github", batch(&["a"], &[("k", 1)], &[("o", "v1")]))
            .unwrap();
        // The trigger makes the last statement of the next batch fail after its events and
        // cursors were already written inside the transaction.
        exec(
            &store,
            "CREATE TRIGGER poison BEFORE INSERT ON seen WHEN NEW.object_key = 'poison' \
             BEGIN SELECT RAISE(ABORT, 'poisoned'); END;",
        );
        let failing = || batch(&["b"], &[("k", 2)], &[("o", "v2"), ("poison", "x")]);
        let err = store.commit("github", failing()).unwrap_err();
        assert!(format!("{err:#}").contains("poisoned"), "{err:#}");
        assert_eq!(store.cursor("github", "k").unwrap(), Some(json!(1)));
        assert_eq!(store.seen("github", "o").unwrap().as_deref(), Some("v1"));
        assert_eq!(store.max_seq().unwrap(), 1);
        assert!(store.event_by_id(&event_id("b")).unwrap().is_none());

        exec(&store, "DROP TRIGGER poison;");
        let stats = store.commit("github", failing()).unwrap();
        assert_eq!(stats.inserted, 1);
        assert_eq!(store.cursor("github", "k").unwrap(), Some(json!(2)));
        assert_eq!(store.seen("github", "o").unwrap().as_deref(), Some("v2"));
    }

    #[test]
    fn mismatched_source_is_rejected_atomically() {
        let store = Store::open_in_memory().unwrap();
        let mut b = batch(&["a", "b"], &[("k", 1)], &[]);
        b.events[1].source = "notion".into();
        assert!(store.commit("github", b).is_err());
        assert_eq!(store.max_seq().unwrap(), 0);
        assert_eq!(store.cursor("github", "k").unwrap(), None);
    }

    #[test]
    fn duplicate_dedup_key_is_stored_once() {
        let store = Store::open_in_memory().unwrap();
        let first = store
            .commit("github", batch(&["a", "b"], &[], &[]))
            .unwrap();
        assert_eq!(
            first,
            CommitStats {
                inserted: 2,
                first_seq: Some(1),
                last_seq: Some(2)
            }
        );
        let again = store
            .commit("github", batch(&["a", "a"], &[], &[]))
            .unwrap();
        assert_eq!(again, CommitStats::default());
        let events = store.events_after(0, 10).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].id, event_id("a"));
    }

    #[test]
    fn events_round_trip_and_query() {
        let store = Store::open_in_memory().unwrap();
        let mut b = batch(&["a", "b", "c"], &[], &[]);
        b.events[1].actor = None;
        b.events[1].url = None;
        store.commit("github", b).unwrap();
        let e = store.event_by_seq(1).unwrap().unwrap();
        assert_eq!(e.actor.as_ref().unwrap().login, "bob");
        assert_eq!(e.data, json!({"n": 1}));
        assert_eq!(e.raw.as_deref(), Some("{\"raw\":true}"));
        assert!(e.detected_at.ends_with('Z'));
        let e2 = store.event_by_id(&event_id("b")).unwrap().unwrap();
        assert_eq!((e2.seq, e2.actor, e2.url), (2, None, None));
        let seqs: Vec<i64> = store
            .events_after(1, 1)
            .unwrap()
            .iter()
            .map(|e| e.seq)
            .collect();
        assert_eq!(seqs, vec![2]);
        assert!(store.event_by_seq(9).unwrap().is_none());
        assert_eq!(store.max_seq().unwrap(), 3);
    }

    #[test]
    fn subscription_lifecycle() {
        let store = Store::open_in_memory().unwrap();
        store
            .commit("github", batch(&["a", "b"], &[], &[]))
            .unwrap();
        let s = store
            .create_subscription(&sub("s1", Some("github/o/r/pr/1"), Some(60)))
            .unwrap();
        assert_eq!((s.cursor_seq, s.watches.as_deref()), (2, Some("o/r")));
        assert!(store.create_subscription(&sub("s1", None, None)).is_err());

        assert!(store.advance_cursor("s1", 5).unwrap());
        assert!(store.advance_cursor("s1", 3).unwrap());
        assert_eq!(store.subscription("s1").unwrap().unwrap().cursor_seq, 5);
        assert!(!store.advance_cursor("nope", 1).unwrap());

        let replaced = store
            .replace_subscription(&sub("s1", Some("github/o/*"), None))
            .unwrap()
            .unwrap();
        assert_eq!(
            (replaced.cursor_seq, replaced.watches, replaced.ttl_secs),
            (5, None, None)
        );
        assert!(
            store
                .replace_subscription(&sub("nope", None, None))
                .unwrap()
                .is_none()
        );

        assert!(store.set_last_error("s1", Some("boom")).unwrap());
        assert_eq!(
            store
                .subscription("s1")
                .unwrap()
                .unwrap()
                .last_error
                .as_deref(),
            Some("boom")
        );
        assert!(store.touch("s1").unwrap());
        store.create_subscription(&sub("s0", None, None)).unwrap();
        let names: Vec<String> = store
            .subscriptions()
            .unwrap()
            .into_iter()
            .map(|s| s.name)
            .collect();
        assert_eq!(names, ["s0", "s1"]);
        assert!(store.delete_subscription("s1").unwrap());
        assert!(!store.delete_subscription("s1").unwrap());
        assert!(store.subscription("s1").unwrap().is_none());
    }

    #[test]
    fn invalid_filter_is_rejected() {
        let store = Store::open_in_memory().unwrap();
        assert!(
            store
                .create_subscription(&sub("s", Some(""), None))
                .is_err()
        );
    }

    #[test]
    fn watched_repos_union_and_forget() {
        let store = Store::open_in_memory().unwrap();
        store
            .create_subscription(&sub("a", Some("github/o/b/pr/1"), None))
            .unwrap();
        store
            .create_subscription(&sub("b", Some("github/o/b"), None))
            .unwrap();
        store
            .create_subscription(&sub("c", Some("github/o/*"), None))
            .unwrap();
        let config = vec!["o/z".to_string(), "o/a".to_string(), "o/b".to_string()];
        assert_eq!(store.watched_repos(&config).unwrap(), ["o/a", "o/b", "o/z"]);

        store
            .commit(
                "github",
                batch(
                    &[],
                    &[
                        ("repo:o/b:pulls", 1),
                        ("repo:o/bc:pulls", 1),
                        ("repo:o/b%", 1),
                    ],
                    &[("repo:o/b:pr#1", "open"), ("repo:o/c:pr#1", "open")],
                ),
            )
            .unwrap();
        store.forget("github", "repo:o/b:").unwrap();
        assert_eq!(store.cursor("github", "repo:o/b:pulls").unwrap(), None);
        assert!(store.cursor("github", "repo:o/bc:pulls").unwrap().is_some());
        assert!(store.cursor("github", "repo:o/b%").unwrap().is_some());
        assert_eq!(store.seen("github", "repo:o/b:pr#1").unwrap(), None);
        assert!(store.seen("github", "repo:o/c:pr#1").unwrap().is_some());
        // '%' and '_' in the prefix are literal, not wildcards.
        store.forget("github", "repo:o/_").unwrap();
        store.forget("github", "%").unwrap();
        assert!(store.cursor("github", "repo:o/bc:pulls").unwrap().is_some());
        store.forget("notion", "repo:").unwrap();
        assert!(store.cursor("github", "repo:o/b%").unwrap().is_some());
    }

    #[test]
    fn purge_keeps_unpassed_and_dead_lettered_events() {
        let store = Store::open_in_memory().unwrap();
        store
            .commit("github", batch(&["e1", "e2"], &[], &[("old", "v")]))
            .unwrap();
        let lag = store.create_subscription(&sub("lag", None, None)).unwrap();
        assert_eq!(lag.cursor_seq, 2);
        store
            .commit("github", batch(&["e3", "e4"], &[], &[("new", "v")]))
            .unwrap();
        let dl = store.add_dead_letter(lag.id, 1, 8, "HTTP 500").unwrap();
        exec(
            &store,
            &format!(
                "UPDATE events SET detected_at = '{OLD}'; UPDATE seen SET seen_at = '{OLD}' \
                 WHERE object_key = 'old';"
            ),
        );

        let stats = store.purge_expired(30).unwrap();
        assert_eq!(
            stats,
            PurgeStats {
                events: 1,
                dead_letters: 0,
                seen: 1
            }
        );
        let left: Vec<i64> = store
            .events_after(0, 10)
            .unwrap()
            .iter()
            .map(|e| e.seq)
            .collect();
        // e1: dead letter, e3 · e4: beyond lag's cursor. e2 is gone.
        assert_eq!(left, [1, 3, 4]);
        assert!(store.seen("github", "new").unwrap().is_some());

        // Once the dead letter expires and the cursor passes, nothing protects them.
        exec(
            &store,
            &format!("UPDATE dead_letters SET failed_at = '{OLD}' WHERE id = {dl};"),
        );
        store.advance_cursor("lag", 4).unwrap();
        let stats = store.purge_expired(30).unwrap();
        assert_eq!((stats.events, stats.dead_letters), (3, 1));
        assert_eq!(store.max_seq().unwrap(), 0);
    }

    #[test]
    fn purge_keeps_recent_rows() {
        let store = Store::open_in_memory().unwrap();
        store
            .commit("github", batch(&["e1"], &[], &[("o", "v")]))
            .unwrap();
        assert_eq!(store.purge_expired(30).unwrap(), PurgeStats::default());
        assert!(store.purge_expired(0).is_err());
    }

    #[test]
    fn dead_letters_crud() {
        let store = Store::open_in_memory().unwrap();
        let a = store.create_subscription(&sub("a", None, None)).unwrap();
        let b = store.create_subscription(&sub("b", None, None)).unwrap();
        let d1 = store.add_dead_letter(a.id, 7, 8, "HTTP 500").unwrap();
        store.add_dead_letter(b.id, 8, 1, "HTTP 404").unwrap();
        assert_eq!(store.dead_letters(None).unwrap().len(), 2);
        let only_a = store.dead_letters(Some("a")).unwrap();
        assert_eq!(only_a.len(), 1);
        assert_eq!(
            (only_a[0].subscription.as_str(), only_a[0].event_seq),
            ("a", 7)
        );
        assert_eq!(store.dead_letter(d1).unwrap().unwrap().attempts, 8);
        assert!(
            store.add_dead_letter(999, 1, 1, "x").is_err(),
            "foreign key"
        );
        let before = store.dead_letter(d1).unwrap().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(store.update_dead_letter(d1, 9, "HTTP 503").unwrap());
        let after = store.dead_letter(d1).unwrap().unwrap();
        assert_eq!(
            (after.id, after.sub_id, after.event_seq, after.attempts),
            (d1, before.sub_id, before.event_seq, 9)
        );
        assert_eq!(after.last_error, "HTTP 503");
        assert!(after.failed_at > before.failed_at);
        assert!(!store.update_dead_letter(999, 1, "x").unwrap());
        assert!(store.delete_dead_letter(d1).unwrap());
        assert!(!store.delete_dead_letter(d1).unwrap());
        assert!(store.dead_letter(d1).unwrap().is_none());
        store.delete_subscription("b").unwrap();
        assert!(store.dead_letters(None).unwrap().is_empty(), "cascade");
    }

    #[test]
    fn expire_subscriptions_by_ttl() {
        let store = Store::open_in_memory().unwrap();
        let stale = store
            .create_subscription(&sub("stale", None, Some(60)))
            .unwrap();
        store
            .create_subscription(&sub("fresh", None, Some(60)))
            .unwrap();
        store
            .create_subscription(&sub("forever", None, None))
            .unwrap();
        store
            .create_subscription(&sub("touched", None, Some(60)))
            .unwrap();
        store.add_dead_letter(stale.id, 1, 1, "x").unwrap();
        exec(
            &store,
            &format!(
                "UPDATE subscriptions SET last_used_at = '{OLD}' \
                 WHERE name IN ('stale', 'forever', 'touched');"
            ),
        );
        store.touch("touched").unwrap();
        assert_eq!(store.expire_subscriptions().unwrap(), ["stale"]);
        assert!(store.subscription("stale").unwrap().is_none());
        assert_eq!(store.subscriptions().unwrap().len(), 3);
        assert!(store.dead_letters(None).unwrap().is_empty());
        assert!(store.expire_subscriptions().unwrap().is_empty());
    }

    #[test]
    fn meta_get_set() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.meta("github_login").unwrap(), None);
        store.set_meta("github_login", "alice").unwrap();
        store.set_meta("github_login", "bob").unwrap();
        assert_eq!(store.meta("github_login").unwrap().as_deref(), Some("bob"));
    }

    #[test]
    fn open_rejects_group_or_world_accessible_file() {
        let tmp = Tmp::new();
        std::fs::create_dir_all(&tmp.0).unwrap();
        let path = tmp.0.join("hookhub.db");
        for bad in [0o644, 0o640, 0o604] {
            std::fs::write(&path, "").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(bad)).unwrap();
            let err = format!("{:#}", Store::open(&path).err().unwrap());
            assert!(err.contains("chmod 600"), "{err}");
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        Store::open(&path).unwrap();
    }

    #[test]
    fn open_file_sets_modes_pragmas_and_version() {
        let tmp = Tmp::new();
        let path = tmp.0.join("state/hookhub.db");
        let store = Store::open(&path).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().unwrap()), 0o700);
        {
            let conn = store.conn().unwrap();
            let get = |sql: &str| -> String {
                conn.query_row(sql, [], |r| r.get::<_, rusqlite::types::Value>(0))
                    .map(|v| format!("{v:?}"))
                    .unwrap()
            };
            assert!(get("PRAGMA journal_mode").contains("wal"));
            assert_eq!(get("PRAGMA synchronous"), "Integer(1)");
            assert_eq!(get("PRAGMA foreign_keys"), "Integer(1)");
            assert_eq!(get("PRAGMA user_version"), "Integer(1)");
        }
        store.set_meta("k", "v").unwrap();
        drop(store);

        // Reopening keeps data and does not re-run migrations.
        let store = Store::open(&path).unwrap();
        assert_eq!(store.meta("k").unwrap().as_deref(), Some("v"));
        exec(&store, "PRAGMA user_version = 99;");
        drop(store);
        let err = format!("{:#}", Store::open(&path).err().unwrap());
        assert!(err.contains("newer"), "{err}");
    }
}
