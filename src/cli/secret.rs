use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use anyhow::{Context, Result};

/// Writes `whsec_` + base64 of 32 random bytes to a new 0600 file (design §6).
pub fn new(path: &Path) -> Result<()> {
    // `create_new` so an existing secret, possibly in use by a webhook, is never replaced.
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("cannot create secret file {}", path.display()))?;
    let written = (|| -> Result<()> {
        let mut bytes = [0u8; 32];
        File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        writeln!(file, "whsec_{}", crate::base64::encode(&bytes))?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(e) = written {
        // A half-written secret would be rejected later with a less obvious message.
        let _ = std::fs::remove_file(path);
        return Err(e.context(format!("cannot write secret file {}", path.display())));
    }
    super::print_line(&path.display().to_string())?;
    Ok(())
}
