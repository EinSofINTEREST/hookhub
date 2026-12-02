//! Common event model, event ids and subscription filters (design §2, §5).

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const ISSUE_COMMENT_CREATED: &str = "github.issue_comment.created";
pub const ISSUE_COMMENT_EDITED: &str = "github.issue_comment.edited";
pub const REVIEW_COMMENT_CREATED: &str = "github.pull_request_review_comment.created";
pub const REVIEW_COMMENT_EDITED: &str = "github.pull_request_review_comment.edited";
pub const REVIEW_SUBMITTED: &str = "github.pull_request_review.submitted";
pub const PULL_REQUEST_OPENED: &str = "github.pull_request.opened";
pub const PULL_REQUEST_CLOSED: &str = "github.pull_request.closed";
pub const PULL_REQUEST_MERGED: &str = "github.pull_request.merged";
pub const PULL_REQUEST_REOPENED: &str = "github.pull_request.reopened";
pub const CHECK_RUN_COMPLETED: &str = "github.check_run.completed";
pub const WORKFLOW_RUN_COMPLETED: &str = "github.workflow_run.completed";
pub const CHECKS_COMPLETED: &str = "github.checks_completed";

/// Bytes of `data.body` kept in a delivered event.
pub const BODY_LIMIT: usize = 4096;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Actor {
    pub login: String,
    pub r#type: String,
    /// GitHub `author_association` as received; `None` for sources without one.
    pub association: Option<String>,
}

/// An event produced by a source, before the store assigns `seq`, `id` and `detected_at`.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEvent {
    pub dedup_key: String,
    pub source: String,
    pub kind: String,
    pub resource: String,
    pub actor: Option<Actor>,
    pub occurred_at: String,
    pub summary: String,
    pub url: Option<String>,
    pub data: serde_json::Value,
    /// Original payload; stored but never delivered.
    pub raw: Option<String>,
}

/// A stored event. Serializes to the delivery JSON (without `raw`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub seq: i64,
    pub source: String,
    pub kind: String,
    pub resource: String,
    pub occurred_at: String,
    pub detected_at: String,
    pub actor: Option<Actor>,
    pub summary: String,
    pub url: Option<String>,
    pub data: serde_json::Value,
    #[serde(skip)]
    pub raw: Option<String>,
}

/// Public event id: the first 32 hex digits of sha256(dedup_key).
pub fn event_id(dedup_key: &str) -> String {
    Sha256::digest(dedup_key.as_bytes())[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Cuts `body` to at most `limit` bytes on a char boundary; the flag tells whether it was cut.
pub fn truncate_body(body: &str, limit: usize) -> (&str, bool) {
    if body.len() <= limit {
        return (body, false);
    }
    (&body[..body.floor_char_boundary(limit)], true)
}

/// GitHub author association, lowest first so that `Ord` is the rank.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Association {
    None,
    FirstTimer,
    FirstTimeContributor,
    Contributor,
    Collaborator,
    Member,
    Owner,
}

impl Association {
    /// Unknown values and `MANNEQUIN` rank as `NONE` so that unknown authors stay blocked.
    pub fn parse(value: &str) -> Self {
        match value {
            "OWNER" => Self::Owner,
            "MEMBER" => Self::Member,
            "COLLABORATOR" => Self::Collaborator,
            "CONTRIBUTOR" => Self::Contributor,
            "FIRST_TIME_CONTRIBUTOR" => Self::FirstTimeContributor,
            "FIRST_TIMER" => Self::FirstTimer,
            _ => Self::None,
        }
    }
}

pub const ME: &str = "@me";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Filter {
    /// Globs, any may match. Empty = every kind.
    pub kinds: Vec<String>,
    pub resource: Option<String>,
    pub actors: Vec<String>,
    pub exclude_actors: Vec<String>,
    pub min_association: Association,
    /// `None` = not given; the API fills it from `github.allowed_bots` before storing.
    pub allowed_bots: Option<Vec<String>>,
}

impl Default for Filter {
    fn default() -> Self {
        Filter {
            kinds: Vec::new(),
            resource: None,
            actors: Vec::new(),
            exclude_actors: vec![ME.to_string()],
            min_association: Association::Collaborator,
            allowed_bots: None,
        }
    }
}

impl Filter {
    pub fn validate(&self) -> Result<()> {
        for g in self.kinds.iter().chain(&self.resource) {
            validate_glob(g)?;
        }
        Ok(())
    }

    /// `me` is the token owner's login; `None` while it is still unknown.
    pub fn matches(&self, event: &Event, me: Option<&str>) -> bool {
        if !self.kinds.is_empty() && !self.kinds.iter().any(|g| glob_match(g, &event.kind)) {
            return false;
        }
        if let Some(g) = &self.resource
            && !glob_match(g, &event.resource)
        {
            return false;
        }
        let Some(actor) = &event.actor else {
            return self.actors.is_empty();
        };
        // An unknown `me` matches nobody: excluding it cannot hide anyone yet.
        let is = |entry: &String| {
            let name = if entry == ME {
                me
            } else {
                Some(entry.as_str())
            };
            name.is_some_and(|n| n.eq_ignore_ascii_case(&actor.login))
        };
        if self.exclude_actors.iter().any(is) {
            return false;
        }
        let allowed = if actor.r#type.eq_ignore_ascii_case("Bot") {
            self.allowed_bots.iter().flatten().any(is)
        } else {
            actor
                .association
                .as_deref()
                .is_none_or(|a| Association::parse(a) >= self.min_association)
        };
        allowed && (self.actors.is_empty() || self.actors.iter().any(is))
    }
}

pub fn validate_glob(glob: &str) -> Result<()> {
    ensure!(!glob.is_empty(), "glob must not be empty");
    ensure!(
        glob.len() <= GLOB_MAX_LEN,
        "glob is {} bytes; the limit is {GLOB_MAX_LEN}",
        glob.len()
    );
    ensure!(!glob.contains("***"), "glob '{glob}' contains '***'");
    Ok(())
}

pub const GLOB_MAX_LEN: usize = 256;

/// `*` stays within one `.`/`/` separated segment, `**` crosses separators; everything else is literal.
/// Runs in O(glob × text) time by tracking which text positions each pattern prefix can reach.
pub fn glob_match(glob: &str, text: &str) -> bool {
    let (p, s) = (glob.as_bytes(), text.as_bytes());
    let mut reach = vec![false; s.len() + 1];
    reach[0] = true;
    let mut next = vec![false; s.len() + 1];
    let mut k = 0;
    while k < p.len() {
        let double = p[k] == b'*' && p.get(k + 1) == Some(&b'*');
        for i in 0..=s.len() {
            next[i] = match p[k] {
                b'*' => {
                    reach[i]
                        || (i > 0 && next[i - 1] && (double || !matches!(s[i - 1], b'.' | b'/')))
                }
                c => i > 0 && reach[i - 1] && s[i - 1] == c,
            };
        }
        std::mem::swap(&mut reach, &mut next);
        k += if double { 2 } else { 1 };
    }
    reach[s.len()]
}

/// The `owner/repo` a subscription resource names, if it names exactly one repository (design §1).
pub fn watch_target(resource: Option<&str>) -> Option<String> {
    let mut parts = resource?.split('/');
    let (Some("github"), Some(owner), Some(repo)) = (parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let plain = |s: &str| !s.is_empty() && !s.contains(['*', '?', '[']);
    (plain(owner) && plain(repo)).then(|| format!("{owner}/{repo}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, actor: Option<(&str, &str, Option<&str>)>) -> Event {
        Event {
            id: "0".repeat(32),
            seq: 1,
            source: "github".into(),
            kind: kind.into(),
            resource: "github/o/r/pr/1".into(),
            occurred_at: "2026-12-02T09:10:11Z".into(),
            detected_at: "2026-12-02T09:10:40.123Z".into(),
            actor: actor.map(|(l, t, a)| Actor {
                login: l.into(),
                r#type: t.into(),
                association: a.map(Into::into),
            }),
            summary: "s".into(),
            url: None,
            data: serde_json::json!({}),
            raw: Some("{}".into()),
        }
    }

    fn user<'a>(login: &'a str, assoc: &'a str) -> Option<(&'a str, &'a str, Option<&'a str>)> {
        Some((login, "User", Some(assoc)))
    }

    #[test]
    fn default_filter_drops_outsiders_and_me() {
        let f = Filter::default();
        let me = Some("alice");
        assert!(!f.matches(&event(ISSUE_COMMENT_CREATED, user("eve", "NONE")), me));
        assert!(!f.matches(
            &event(ISSUE_COMMENT_CREATED, user("eve", "CONTRIBUTOR")),
            me
        ));
        assert!(!f.matches(&event(ISSUE_COMMENT_CREATED, user("alice", "OWNER")), me));
        assert!(!f.matches(&event(ISSUE_COMMENT_CREATED, user("ALICE", "OWNER")), me));
        assert!(f.matches(
            &event(ISSUE_COMMENT_CREATED, user("bob", "COLLABORATOR")),
            me
        ));
        assert!(f.matches(&event(ISSUE_COMMENT_CREATED, user("bob", "OWNER")), me));
    }

    #[test]
    fn null_actor_passes_default_filter_but_not_actor_list() {
        let e = event(CHECKS_COMPLETED, None);
        assert!(Filter::default().matches(&e, Some("alice")));
        let f = Filter {
            actors: vec!["bob".into()],
            ..Filter::default()
        };
        assert!(!f.matches(&e, Some("alice")));
    }

    #[test]
    fn unknown_me_matches_nobody() {
        let f = Filter::default();
        assert!(f.matches(&event(REVIEW_SUBMITTED, user("alice", "OWNER")), None));
        let only_me = Filter {
            actors: vec![ME.into()],
            exclude_actors: vec![],
            ..Filter::default()
        };
        assert!(!only_me.matches(&event(REVIEW_SUBMITTED, user("alice", "OWNER")), None));
        assert!(only_me.matches(
            &event(REVIEW_SUBMITTED, user("alice", "OWNER")),
            Some("alice")
        ));
    }

    #[test]
    fn association_rank_and_unknown_values() {
        assert!(Association::Owner > Association::Member);
        assert!(Association::FirstTimeContributor > Association::FirstTimer);
        assert_eq!(Association::parse("MANNEQUIN"), Association::None);
        assert_eq!(Association::parse("bogus"), Association::None);
        assert_eq!(Association::parse("CONTRIBUTOR"), Association::Contributor);
        let open = Filter {
            min_association: Association::None,
            ..Filter::default()
        };
        assert!(open.matches(
            &event(ISSUE_COMMENT_CREATED, user("eve", "MANNEQUIN")),
            None
        ));
        let contrib = Filter {
            min_association: Association::Contributor,
            ..Filter::default()
        };
        assert!(!contrib.matches(&event(ISSUE_COMMENT_CREATED, user("eve", "WHO")), None));
        let no_assoc = event(ISSUE_COMMENT_CREATED, Some(("n", "User", None)));
        assert!(Filter::default().matches(&no_assoc, None));
    }

    #[test]
    fn order_exclude_then_bot_then_association_then_actors() {
        let bot = event(REVIEW_SUBMITTED, Some(("rev[bot]", "Bot", Some("NONE"))));
        let mut f = Filter::default();
        assert!(!f.matches(&bot, None), "bots are blocked unless allowed");
        for spelling in ["bot", "BOT"] {
            let e = event(ISSUE_COMMENT_CREATED, Some(("x[bot]", spelling, None)));
            assert!(
                !f.matches(&e, None),
                "type '{spelling}' must count as a bot"
            );
        }
        f.allowed_bots = Some(vec!["rev[bot]".into()]);
        assert!(f.matches(&bot, None), "allowed bot skips association");
        f.exclude_actors.push("rev[bot]".into());
        assert!(!f.matches(&bot, None), "exclude wins over allowed_bots");
        let f = Filter {
            actors: vec!["eve".into()],
            ..Filter::default()
        };
        assert!(
            !f.matches(&event(REVIEW_SUBMITTED, user("eve", "NONE")), None),
            "actors does not override association"
        );
        assert!(f.matches(&event(REVIEW_SUBMITTED, user("eve", "MEMBER")), None));
        assert!(!f.matches(&event(REVIEW_SUBMITTED, user("bob", "MEMBER")), None));
    }

    #[test]
    fn kinds_and_resource_globs() {
        let f = Filter {
            kinds: vec![
                "github.pull_request_review.*".into(),
                CHECKS_COMPLETED.into(),
            ],
            resource: Some("github/o/*/pr/1".into()),
            ..Filter::default()
        };
        assert!(f.matches(&event(REVIEW_SUBMITTED, None), None));
        assert!(f.matches(&event(CHECKS_COMPLETED, None), None));
        assert!(!f.matches(&event(REVIEW_COMMENT_CREATED, None), None));
        let mut e = event(CHECKS_COMPLETED, None);
        e.resource = "github/x/r/pr/1".into();
        assert!(!f.matches(&e, None));
    }

    #[test]
    fn glob_star_boundaries() {
        let cases = [
            ("a.*.c", "a.b.c", true),
            ("a.*.c", "a.b.d.c", false),
            ("a.**.c", "a.b.c", true),
            ("a.**.c", "a.b.d.c", true),
            ("a.*.c", "a..c", true),
            ("a.**.c", "a..c", true),
            ("a.*", "a.", true),
            ("a.**", "a.", true),
            ("a.**", "a.b/c.d", true),
            ("a.**", "a", false),
            ("**", "", true),
            ("**", "x.y/z", true),
            ("*", "", true),
            ("*", "x.y", false),
            ("*.*", ".", true),
            ("*b", "ab", true),
            ("*b", "a.b", false),
        ];
        for (glob, text, want) in cases {
            assert_eq!(glob_match(glob, text), want, "{glob} vs {text:?}");
        }
    }

    #[test]
    fn glob_pathological_pattern_is_linear() {
        // A backtracking matcher never finishes this; the DP one answers at once.
        let glob = format!("{}b", "*a".repeat(20));
        let text = "a".repeat(2000);
        assert!(!glob_match(&glob, &text));
        assert!(glob_match(&glob, &format!("{text}b")));
        let glob = format!("{}b", "**a".repeat(20));
        assert!(!glob_match(&glob, &text));
    }

    #[test]
    fn glob_length_limit() {
        assert!(validate_glob(&"a".repeat(256)).is_ok());
        assert!(validate_glob(&"a".repeat(257)).is_err());
    }

    #[test]
    fn glob_semantics() {
        assert!(glob_match("github.**", "github.pull_request.opened"));
        assert!(!glob_match("github.*", "github.pull_request.opened"));
        assert!(glob_match("github.*.opened", "github.pull_request.opened"));
        assert!(glob_match("github/o/*", "github/o/r"));
        assert!(!glob_match("github/o/*", "github/o/r/pr/1"));
        assert!(glob_match("github/o/**", "github/o/r/pr/1"));
        assert!(glob_match("a*", "a"));
        assert!(glob_match("a?[b]", "a?[b]"));
        assert!(!glob_match("a?", "ab"));
        assert!(!glob_match("abc", "ab"));
        assert!(validate_glob("").is_err());
        assert!(validate_glob("a.***").is_err());
        assert!(validate_glob("a.**").is_ok());
        let bad = Filter {
            resource: Some(String::new()),
            ..Filter::default()
        };
        assert!(bad.validate().is_err());
    }

    #[test]
    fn filter_serde_defaults_and_unknown_fields() {
        let f: Filter = serde_json::from_str("{}").unwrap();
        assert_eq!(f, Filter::default());
        assert_eq!(f.exclude_actors, vec!["@me"]);
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(v["min_association"], "COLLABORATOR");
        assert!(serde_json::from_str::<Filter>(r#"{"bogus":1}"#).is_err());
        assert!(serde_json::from_str::<Filter>(r#"{"min_association":"X"}"#).is_err());
        let f: Filter =
            serde_json::from_str(r#"{"min_association":"FIRST_TIME_CONTRIBUTOR"}"#).unwrap();
        assert_eq!(f.min_association, Association::FirstTimeContributor);
    }

    #[test]
    fn event_json_omits_raw() {
        let v = serde_json::to_value(event(CHECKS_COMPLETED, user("bob", "MEMBER"))).unwrap();
        assert!(v.get("raw").is_none());
        assert_eq!(v["actor"]["type"], "User");
        assert_eq!(v["seq"], 1);
        let v = serde_json::to_value(event(CHECKS_COMPLETED, None)).unwrap();
        assert!(v["actor"].is_null());
    }

    #[test]
    fn id_is_sha256_prefix() {
        // sha256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
        assert_eq!(event_id("abc"), "ba7816bf8f01cfea414140de5dae2223");
        assert_eq!(event_id("github:check_run:1").len(), 32);
    }

    #[test]
    fn truncate_keeps_utf8_boundary() {
        assert_eq!(truncate_body("short", 10), ("short", false));
        assert_eq!(truncate_body("abcdef", 3), ("abc", true));
        // '가' is 3 bytes; cutting at 4 must not split the second one.
        assert_eq!(truncate_body("가나다", 4), ("가", true));
    }

    #[test]
    fn watch_target_needs_plain_owner_and_repo() {
        assert_eq!(
            watch_target(Some("github/o/r/pr/1")).as_deref(),
            Some("o/r")
        );
        assert_eq!(watch_target(Some("github/o/r")).as_deref(), Some("o/r"));
        for none in [
            None,
            Some("github/o"),
            Some("github/o/*"),
            Some("github/*/r"),
            Some("github/o/r?"),
            Some("github/o/[r]"),
            Some("github//r"),
            Some("notion/page/1"),
        ] {
            assert_eq!(watch_target(none), None, "{none:?}");
        }
    }
}
