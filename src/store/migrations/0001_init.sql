-- Schema v1 (user_version 0 -> 1), see docs/design.md section 8.
CREATE TABLE events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  id                TEXT NOT NULL UNIQUE,          -- hex(sha256(dedup_key))[..32]
  dedup_key         TEXT NOT NULL UNIQUE,
  source            TEXT NOT NULL,
  kind              TEXT NOT NULL,
  resource          TEXT NOT NULL,
  actor_login       TEXT,                          -- all three actor columns are NULL when actor is null
  actor_type        TEXT,                          -- 'User' | 'Bot' | …
  actor_association TEXT,                          -- GitHub author_association as received
  occurred_at       TEXT NOT NULL,                 -- '2026-12-02T08:56:02Z'
  detected_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  summary           TEXT NOT NULL,
  url               TEXT,
  data              TEXT NOT NULL,                 -- JSON
  raw               TEXT                           -- original JSON, never delivered
);
CREATE INDEX events_detected ON events(detected_at);

CREATE TABLE subscriptions (
  id           INTEGER PRIMARY KEY,
  name         TEXT NOT NULL UNIQUE,
  filter       TEXT NOT NULL,   -- JSON {kinds, resource, actors, exclude_actors, min_association, allowed_bots} with defaults filled
  sink         TEXT NOT NULL,   -- JSON {"type":"stream"} | {"type":"webhook","url":..,"secret_file":..}
  watches      TEXT,            -- 'owner/repo' named by resource (NULL if none), for the watched set
  cursor_seq   INTEGER NOT NULL,
  ttl_secs     INTEGER,         -- NULL = permanent
  last_used_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  last_error   TEXT,
  created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE dead_letters (
  id         INTEGER PRIMARY KEY,
  sub_id     INTEGER NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  event_seq  INTEGER NOT NULL,
  attempts   INTEGER NOT NULL,
  last_error TEXT NOT NULL,
  failed_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE cursors (
  source TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (source, key)
);

CREATE TABLE seen (   -- state snapshots for diffing (PR state, comment updated_at, check run status, ...)
  source TEXT NOT NULL, object_key TEXT NOT NULL, version TEXT NOT NULL,
  seen_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (source, object_key)
);

CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);  -- github_login

CREATE INDEX dead_letters_event ON dead_letters(event_seq);
CREATE INDEX dead_letters_sub ON dead_letters(sub_id);
