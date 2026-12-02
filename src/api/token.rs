use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};

use crate::config::Secret;

/// Reads the API token at `path`, creating a random one (64 hex digits, mode 0600) if absent.
pub fn load_or_create_api_token(path: &Path) -> Result<Secret> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("cannot create directory {}", dir.display()))?;
    }
    // `create_new` so two racing daemons never overwrite each other's token.
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(file) => create(file, path),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => load(path),
        Err(e) => Err(e).with_context(|| format!("cannot create API token {}", path.display())),
    }
}

fn create(mut file: File, path: &Path) -> Result<Secret> {
    let written = (|| -> Result<String> {
        let mut bytes = [0u8; 32];
        File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        let token: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        writeln!(file, "{token}")?;
        file.sync_all()?;
        Ok(token)
    })();
    match written {
        Ok(token) => Ok(Secret::new(token)),
        Err(e) => {
            // An empty token file would make every later start fail; leave nothing behind.
            let _ = std::fs::remove_file(path);
            Err(e.context(format!("cannot write API token {}", path.display())))
        }
    }
}

fn load(path: &Path) -> Result<Secret> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("cannot stat API token {}", path.display()))?;
    ensure!(
        meta.is_file(),
        "API token path {} is not a regular file",
        path.display()
    );
    let mode = meta.permissions().mode() & 0o777;
    ensure!(
        mode & 0o077 == 0,
        "API token {} has mode {mode:04o}; it must not be accessible by group or others (chmod 600)",
        path.display()
    );
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read API token {}", path.display()))?;
    match text.lines().next().map(str::trim) {
        Some(token) if !token.is_empty() => Ok(Secret::new(token)),
        _ => bail!("API token {} is empty", path.display()),
    }
}
