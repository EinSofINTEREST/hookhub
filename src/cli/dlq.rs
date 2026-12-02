use anyhow::{Context, Result};
use serde_json::Value;

use crate::client::{Settings, segment};

/// One line per dead letter, tab separated: id, subscription, event seq, event id, failed_at,
/// reason. Missing values are `-`.
pub async fn ls(s: &Settings, subscription: Option<&str>) -> Result<()> {
    let path = match subscription {
        Some(name) => format!("/v1/dead-letters?subscription={}", segment(name)?),
        None => "/v1/dead-letters".to_owned(),
    };
    let v = s.client()?.get(&path).await?;
    for d in v["dead_letters"].as_array().into_iter().flatten() {
        if !super::print_line(&line(d))? {
            break;
        }
    }
    Ok(())
}

/// Exactly one of `id` and `subscription` is set (clap enforces it).
pub async fn retry(s: &Settings, id: Option<&str>, subscription: Option<&str>) -> Result<()> {
    let path = match (id, subscription) {
        (Some(id), _) => format!("/v1/dead-letters/{}/retry", parse_id(id)?),
        (None, Some(name)) => format!("/v1/dead-letters/retry?subscription={}", segment(name)?),
        (None, None) => anyhow::bail!("give a dead letter ID or --sub NAME"),
    };
    let v = s.client()?.post(&path).await?;
    super::print_line(&format!("{} queued for retry", v["queued"]))?;
    Ok(())
}

pub fn parse_id(id: &str) -> Result<i64> {
    id.parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
        .with_context(|| format!("invalid dead letter id '{id}'"))
}

fn line(d: &Value) -> String {
    let or_dash = |v: &Value| match v {
        Value::Null => "-".to_string(),
        Value::String(s) => s.replace(['\t', '\n'], " "),
        other => other.to_string(),
    };
    [
        "id",
        "subscription",
        "event_seq",
        "event_id",
        "failed_at",
        "last_error",
    ]
    .map(|k| or_dash(&d[k]))
    .join("\t")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn line_is_tab_separated() {
        let d = json!({
            "id": 3, "subscription": "w", "event_seq": 7, "event_id": null,
            "attempts": 8, "failed_at": "t", "last_error": "HTTP 500 after 8 attempts",
        });
        assert_eq!(line(&d), "3\tw\t7\t-\tt\tHTTP 500 after 8 attempts");
    }

    #[test]
    fn ids_are_positive_integers() {
        assert_eq!(parse_id("12").unwrap(), 12);
        for bad in ["0", "-1", "x", "1/retry", ""] {
            assert!(parse_id(bad).is_err(), "{bad}");
        }
    }
}
