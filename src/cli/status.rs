use anyhow::Result;

use crate::client::Settings;

pub async fn run(s: &Settings) -> Result<()> {
    let v = s.client()?.get("/v1/status").await?;
    let mine = env!("CARGO_PKG_VERSION");
    if let Some(theirs) = v["version"].as_str()
        && theirs != mine
    {
        super::print_error(&format!(
            "hookhub: warning: daemon version {theirs} differs from CLI version {mine}"
        ));
    }
    super::print_line(&serde_json::to_string_pretty(&v)?)?;
    Ok(())
}
