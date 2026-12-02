use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use serde_json::{Map, Value, json};

use super::{FilterArgs, SinkArgs};
use crate::client::{Client, Settings, segment};
use crate::config::Config;
use crate::event::ME;

/// A `PUT /v1/subscriptions/{name}` body built from command-line options.
pub struct Definition(pub Value);

impl Definition {
    pub fn new(
        sink: &SinkArgs,
        secret_file: Option<&str>,
        filter: &FilterArgs,
        ttl: Option<&str>,
        config: &Config,
    ) -> Result<Self> {
        let sink = match (&sink.webhook, secret_file) {
            (Some(url), Some(file)) => {
                // The daemon resolves nothing against our working directory; it wants an absolute path.
                let abs = std::path::absolute(file)
                    .with_context(|| format!("cannot resolve secret file path {file}"))?;
                json!({ "type": "webhook", "url": url, "secret_file": abs })
            }
            _ => json!({ "type": "stream" }),
        };
        Ok(Definition(json!({
            "filter": filter_json(filter, config),
            "sink": sink,
            "ttl_secs": ttl.map(parse_ttl).transpose()?,
        })))
    }

    pub fn stream(filter: &FilterArgs, ttl: Option<&str>, config: &Config) -> Result<Self> {
        let sink = SinkArgs {
            stream: true,
            webhook: None,
        };
        Self::new(&sink, None, filter, ttl, config)
    }
}

/// Only options the user gave become fields, so the server's defaults apply to the rest.
fn filter_json(f: &FilterArgs, config: &Config) -> Value {
    let mut m = Map::new();
    if !f.kinds.is_empty() {
        m.insert("kinds".into(), json!(f.kinds));
    }
    if let Some(r) = &f.resource {
        m.insert("resource".into(), json!(r));
    }
    if !f.actors.is_empty() {
        m.insert("actors".into(), json!(f.actors));
    }
    let mut exclude: Vec<String> = if f.include_self {
        vec![]
    } else {
        vec![ME.into()]
    };
    exclude.extend(f.exclude_actors.iter().cloned());
    m.insert("exclude_actors".into(), json!(exclude));
    if let Some(a) = f.min_association
        && let Some(v) = a.to_possible_value()
    {
        m.insert("min_association".into(), json!(v.get_name()));
    }
    if !f.allow_bots.is_empty() || f.no_default_bots {
        let mut bots = if f.no_default_bots {
            vec![]
        } else {
            config.github.allowed_bots.clone()
        };
        bots.extend(f.allow_bots.iter().cloned());
        m.insert("allowed_bots".into(), json!(bots));
    }
    Value::Object(m)
}

/// `90s`, `30m`, `2h`, `7d` or plain seconds.
pub fn parse_ttl(s: &str) -> Result<i64> {
    let (digits, unit) = match s.char_indices().last() {
        Some((i, c)) if c.is_ascii_alphabetic() => (&s[..i], c),
        _ => (s, 's'),
    };
    let mult = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86400,
        _ => bail!("invalid --ttl '{s}': use a number with s, m, h or d"),
    };
    ensure!(
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        "invalid --ttl '{s}': use a number with s, m, h or d"
    );
    let secs = digits
        .parse::<i64>()
        .ok()
        .and_then(|n| n.checked_mul(mult))
        .with_context(|| format!("--ttl '{s}' is too large"))?;
    ensure!(secs > 0, "--ttl must be positive");
    Ok(secs)
}

pub fn path(name: &str) -> Result<String> {
    Ok(format!("/v1/subscriptions/{}", segment(name)?))
}

pub async fn put(client: &Client, name: &str, def: &Definition, replace: bool) -> Result<Value> {
    let query = if replace { "?replace=true" } else { "" };
    let v = client
        .put(&format!("{}{query}", path(name)?), &def.0)
        .await?;
    for w in v["warnings"].as_array().into_iter().flatten() {
        super::print_error(&format!(
            "hookhub: warning: {}",
            w.as_str().unwrap_or_default()
        ));
    }
    Ok(v)
}

pub async fn add(s: &Settings, name: &str, def: &Definition, replace: bool) -> Result<()> {
    let client = s.client()?;
    let v = put(&client, name, def, replace).await?;
    super::print_line(&line(&v))?;
    Ok(())
}

pub async fn ls(s: &Settings) -> Result<()> {
    let v = s.client()?.get("/v1/subscriptions").await?;
    for sub in v["subscriptions"].as_array().into_iter().flatten() {
        if !super::print_line(&line(sub))? {
            break;
        }
    }
    Ok(())
}

pub async fn rm(s: &Settings, name: &str) -> Result<()> {
    let path = path(name)?;
    s.client()?.delete(&path).await?;
    Ok(())
}

/// Tab separated: name, sink type, cursor_seq, ttl_secs, last_used_at, watches, last_error.
/// Missing values are `-`; watches are comma separated; last_error is only `error` or `-`
/// because its text may contain tabs or newlines.
fn line(sub: &Value) -> String {
    let or_dash = |v: &Value| match v {
        Value::Null => "-".to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let watches: Vec<&str> = sub["watches"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    [
        or_dash(&sub["name"]),
        or_dash(&sub["sink"]["type"]),
        or_dash(&sub["cursor_seq"]),
        or_dash(&sub["ttl_secs"]),
        or_dash(&sub["last_used_at"]),
        if watches.is_empty() {
            "-".into()
        } else {
            watches.join(",")
        },
        if sub["last_error"].is_null() {
            "-".into()
        } else {
            "error".into()
        },
    ]
    .join("\t")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::Association;

    fn filter() -> FilterArgs {
        FilterArgs {
            kinds: vec![],
            resource: None,
            actors: vec![],
            exclude_actors: vec![],
            include_self: false,
            min_association: None,
            allow_bots: vec![],
            no_default_bots: false,
        }
    }

    fn config_with_bots() -> Config {
        let mut c = Config::default();
        c.github.allowed_bots = vec!["ci[bot]".into()];
        c
    }

    #[test]
    fn ttl_units_and_rejections() {
        for (s, want) in [
            ("90s", 90),
            ("30m", 1800),
            ("2h", 7200),
            ("7d", 604800),
            ("15", 15),
        ] {
            assert_eq!(parse_ttl(s).unwrap(), want, "{s}");
        }
        for bad in [
            "0",
            "0h",
            "",
            "h",
            "-5",
            "+5",
            "1.5h",
            "2w",
            "99999999999999999d",
        ] {
            assert!(parse_ttl(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn filter_defaults_send_only_exclude_me() {
        assert_eq!(
            filter_json(&filter(), &config_with_bots()),
            json!({ "exclude_actors": ["@me"] })
        );
    }

    #[test]
    fn filter_options_map_to_fields() {
        let f = FilterArgs {
            kinds: vec!["a.*".into(), "b".into()],
            resource: Some("github/o/r/pr/1".into()),
            actors: vec!["bob".into()],
            exclude_actors: vec!["eve".into()],
            include_self: true,
            min_association: Some(Association::FirstTimeContributor),
            allow_bots: vec!["x[bot]".into()],
            no_default_bots: false,
        };
        assert_eq!(
            filter_json(&f, &config_with_bots()),
            json!({
                "kinds": ["a.*", "b"],
                "resource": "github/o/r/pr/1",
                "actors": ["bob"],
                "exclude_actors": ["eve"],
                "min_association": "FIRST_TIME_CONTRIBUTOR",
                "allowed_bots": ["ci[bot]", "x[bot]"],
            })
        );
        let f = FilterArgs {
            no_default_bots: true,
            ..filter()
        };
        assert_eq!(
            filter_json(&f, &config_with_bots())["allowed_bots"],
            json!([])
        );
    }

    #[test]
    fn line_is_tab_separated_with_dashes() {
        let v = json!({
            "name": "a", "sink": {"type": "stream"}, "cursor_seq": 3, "ttl_secs": null,
            "last_used_at": null, "watches": ["o/r", "o/s"], "last_error": "boom\nx",
        });
        assert_eq!(line(&v), "a\tstream\t3\t-\t-\to/r,o/s\terror");
    }
}
