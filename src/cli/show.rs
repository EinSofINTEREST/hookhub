use anyhow::Result;

use crate::client::{Settings, segment};

pub async fn run(s: &Settings, id: &str, raw: bool) -> Result<()> {
    let query = if raw { "?raw=true" } else { "" };
    let path = format!("/v1/events/{}{query}", segment(id)?);
    let v = s.client()?.get(&path).await?;
    super::print_line(&serde_json::to_string_pretty(&v)?)?;
    Ok(())
}
