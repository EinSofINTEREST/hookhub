use std::fmt;
use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

/// A value that must never reach logs or error messages.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Secret(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Resolved config file location, state directory and home (for `~` expansion).
#[derive(Debug, Clone)]
pub struct Dirs {
    pub config_file: PathBuf,
    /// The config path came from `HOOKHUB_CONFIG`, so a missing file is an error even for the CLI.
    pub config_explicit: bool,
    pub state_dir: PathBuf,
    pub home: Option<PathBuf>,
}

impl Dirs {
    /// `get` abstracts the environment so tests never mutate process-global state.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let non_empty = |k: &str| get(k).filter(|v| !v.is_empty());
        let home = non_empty("HOME").map(PathBuf::from);
        let under_home = |what: &str, rel: &str| -> Result<PathBuf> {
            let home = home
                .as_ref()
                .with_context(|| format!("cannot resolve {what}: HOME is not set"))?;
            Ok(home.join(rel))
        };
        let config_explicit = non_empty("HOOKHUB_CONFIG").is_some();
        let config_file = match non_empty("HOOKHUB_CONFIG") {
            Some(p) => PathBuf::from(p),
            None => match non_empty("XDG_CONFIG_HOME") {
                Some(x) => PathBuf::from(x).join("hookhub/config.toml"),
                None => under_home("config path", ".config/hookhub/config.toml")?,
            },
        };
        let state_dir = match non_empty("XDG_STATE_HOME") {
            Some(x) => PathBuf::from(x).join("hookhub"),
            None => under_home("state directory", ".local/state/hookhub")?,
        };
        Ok(Dirs {
            config_file,
            config_explicit,
            state_dir,
            home,
        })
    }

    /// Expands a leading `~/`. Other `~` forms are rejected rather than treated as relative paths.
    pub fn expand(&self, path: &str) -> Result<PathBuf> {
        ensure!(!path.is_empty(), "path must not be empty");
        if path.starts_with('~') && !path.starts_with("~/") {
            bail!("unsupported path '{path}': only '~/' is expanded");
        }
        match path.strip_prefix("~/") {
            Some(rest) => {
                let home = self
                    .home
                    .as_ref()
                    .with_context(|| format!("cannot expand '{path}': HOME is not set"))?;
                Ok(home.join(rest))
            }
            None => Ok(PathBuf::from(path)),
        }
    }
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    pub github: Github,
    pub api: Api,
    pub store: Store,
    pub retention: Retention,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Github {
    pub repos: Vec<String>,
    pub token_file: Option<String>,
    pub token_command: Option<Vec<String>>,
    pub allowed_bots: Vec<String>,
    pub max_repos: u32,
    pub poll: Poll,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Poll {
    pub min_secs: u32,
    pub max_secs: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Api {
    pub bind: IpAddr,
    pub port: u16,
    pub token_file: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Store {
    pub path: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Retention {
    pub days: u32,
}

impl Default for Github {
    fn default() -> Self {
        Github {
            repos: Vec::new(),
            token_file: None,
            token_command: None,
            allowed_bots: Vec::new(),
            max_repos: 30,
            poll: Poll::default(),
        }
    }
}

impl Default for Poll {
    fn default() -> Self {
        Poll {
            min_secs: 10,
            max_secs: 120,
        }
    }
}

impl Default for Api {
    fn default() -> Self {
        Api {
            bind: IpAddr::from([127, 0, 0, 1]),
            port: 8790,
            token_file: None,
        }
    }
}

impl Default for Retention {
    fn default() -> Self {
        Retention { days: 30 }
    }
}

impl Config {
    /// Reads, parses and validates the file at `dirs.config_file`, including the token files.
    pub fn load(dirs: &Dirs) -> Result<Self> {
        let config = Self::parse(dirs)?;
        config.validate(dirs)?;
        Ok(config)
    }

    /// For the CLI: `None` when the default config path has no file, and only the format is
    /// checked. The CLI uses `[api]` alone, so the GitHub token file is the daemon's business; the
    /// API token is checked when the CLI reads it. An explicit `HOOKHUB_CONFIG` must exist.
    pub fn load_optional(dirs: &Dirs) -> Result<Option<Self>> {
        if !dirs.config_explicit
            && let Err(e) = std::fs::metadata(&dirs.config_file)
            && e.kind() == std::io::ErrorKind::NotFound
        {
            return Ok(None);
        }
        let config = Self::parse(dirs)?;
        config.validate_format(dirs)?;
        Ok(Some(config))
    }

    fn parse(dirs: &Dirs) -> Result<Self> {
        let path = &dirs.config_file;
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read config file {}", path.display()))?;
        toml::from_str(&text)
            .map_err(|e| anyhow::anyhow!("invalid config {}: {}", path.display(), e.message()))
    }

    /// Format checks plus the token files on disk.
    pub fn validate(&self, dirs: &Dirs) -> Result<()> {
        self.validate_format(dirs)?;
        // The API token may be absent (the daemon creates it); an explicit GitHub token may not.
        if let Some(p) = &self.github.token_file {
            let path = dirs.expand(p).context("github.token_file")?;
            ensure!(
                path.exists(),
                "token file {} does not exist",
                path.display()
            );
            check_token_mode(&path)?;
        }
        check_token_mode(&self.api_token_path(dirs)?)
    }

    /// Everything that does not touch the file system.
    pub fn validate_format(&self, dirs: &Dirs) -> Result<()> {
        let gh = &self.github;
        ensure!(
            (1..=200).contains(&gh.max_repos),
            "github.max_repos must be in 1..=200, got {}",
            gh.max_repos
        );
        ensure!(
            (5..=60).contains(&gh.poll.min_secs),
            "github.poll.min_secs must be in 5..=60, got {}",
            gh.poll.min_secs
        );
        ensure!(
            (gh.poll.min_secs..=600).contains(&gh.poll.max_secs),
            "github.poll.max_secs must be in {}..=600, got {}",
            gh.poll.min_secs,
            gh.poll.max_secs
        );
        ensure!(
            self.api.port >= 1024,
            "api.port must be in 1024..=65535, got {}",
            self.api.port
        );
        ensure!(
            self.api.bind.is_loopback(),
            "api.bind must be a loopback address, got {}",
            self.api.bind
        );
        ensure!(
            self.retention.days >= 1,
            "retention.days must be at least 1"
        );
        ensure!(
            gh.token_file.is_none() || gh.token_command.is_none(),
            "github.token_file and github.token_command are mutually exclusive"
        );
        if let Some(cmd) = &gh.token_command {
            ensure!(
                cmd.first().is_some_and(|c| !c.is_empty()),
                "github.token_command must not be empty"
            );
        }
        for repo in &gh.repos {
            ensure!(
                valid_repo(repo),
                "github.repos entry '{repo}' must look like owner/repo"
            );
        }

        if let Some(p) = &gh.token_file {
            dirs.expand(p).context("github.token_file")?;
        }
        if let Some(p) = &self.store.path {
            dirs.expand(p).context("store.path")?;
        }
        self.api_token_path(dirs)?;
        Ok(())
    }

    /// `api.token_file` expanded, else `<state_dir>/api-token`.
    pub fn api_token_path(&self, dirs: &Dirs) -> Result<PathBuf> {
        match &self.api.token_file {
            Some(p) => dirs.expand(p).context("api.token_file"),
            None => Ok(dirs.state_dir.join("api-token")),
        }
    }
}

fn valid_repo(s: &str) -> bool {
    let ok = |p: &str| {
        !p.is_empty()
            && p.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    matches!(s.split_once('/'), Some((o, r)) if ok(o) && ok(r))
}

/// Only type and mode are inspected; the file content is never read. A missing file is fine.
pub fn check_token_mode(path: &Path) -> Result<()> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => bail!("cannot stat token file {}: {e}", path.display()),
    };
    ensure!(
        meta.is_file(),
        "token path {} is not a regular file",
        path.display()
    );
    let mode = meta.permissions().mode() & 0o777;
    ensure!(
        mode & 0o077 == 0,
        "token file {} has mode {mode:04o}; it must not be accessible by group or others (chmod 600)",
        path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    static N: AtomicU32 = AtomicU32::new(0);

    /// Unique per-test directory under the system temp dir; removed on drop.
    struct Tmp(PathBuf);

    impl Tmp {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "hookhub-cfg-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Tmp(dir)
        }
    }

    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn dirs(tmp: &Tmp) -> Dirs {
        Dirs {
            config_file: tmp.0.join("config.toml"),
            config_explicit: false,
            state_dir: tmp.0.join("state"),
            home: Some(tmp.0.clone()),
        }
    }

    fn check(toml_text: &str) -> Result<()> {
        let tmp = Tmp::new();
        let cfg: Config = toml::from_str(toml_text)?;
        cfg.validate(&dirs(&tmp))
    }

    fn rejected(toml_text: &str, needle: &str) {
        let err = format!("{:#}", check(toml_text).unwrap_err());
        assert!(err.contains(needle), "'{err}' lacks '{needle}'");
    }

    fn write_mode(path: &Path, mode: u32) {
        std::fs::write(path, "ghp_secret_value\n").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    const FULL: &str = r#"
[github]
repos = ["EinSofINTEREST/hookhub", "a/b.c"]
allowed_bots = ["github-actions[bot]"]
max_repos = 30
[github.poll]
min_secs = 10
max_secs = 120
[api]
bind = "127.0.0.1"
port = 8790
[store]
path = "~/x.db"
[retention]
days = 30
"#;

    #[test]
    fn accepts_full_and_empty_config() {
        check(FULL).unwrap();
        check("").unwrap();
    }

    #[test]
    fn rejects_unknown_keys() {
        rejected("bogus = 1", "bogus");
        rejected("[github]\nbogus = 1", "bogus");
        rejected("[github.poll]\nbogus = 1", "bogus");
        rejected("[api]\nbogus = 1", "bogus");
        rejected("[store]\nbogus = 1", "bogus");
        rejected("[retention]\nbogus = 1", "bogus");
    }

    #[test]
    fn rejects_out_of_range_values() {
        rejected("[github.poll]\nmin_secs = 4", "min_secs");
        rejected("[github.poll]\nmin_secs = 61", "min_secs");
        rejected("[github.poll]\nmax_secs = 9", "max_secs");
        rejected("[github.poll]\nmax_secs = 601", "max_secs");
        rejected("[github]\nmax_repos = 0", "max_repos");
        rejected("[github]\nmax_repos = 201", "max_repos");
        rejected("[api]\nport = 1023", "api.port");
        rejected("[retention]\ndays = 0", "retention.days");
        assert!(toml::from_str::<Config>("[api]\nport = 65536").is_err());
        check("[github.poll]\nmin_secs = 5\nmax_secs = 600").unwrap();
    }

    #[test]
    fn bind_must_be_loopback() {
        for bad in ["0.0.0.0", "192.168.0.1", "::"] {
            rejected(&format!("[api]\nbind = \"{bad}\""), "loopback");
        }
        for ok in ["127.0.0.2", "::1"] {
            check(&format!("[api]\nbind = \"{ok}\"")).unwrap();
        }
        assert!(toml::from_str::<Config>("[api]\nbind = \"not-an-ip\"").is_err());
    }

    #[test]
    fn token_file_and_command_are_exclusive() {
        rejected(
            "[github]\ntoken_file = \"/x\"\ntoken_command = [\"gh\"]",
            "mutually exclusive",
        );
        rejected("[github]\ntoken_command = []", "token_command");
        check("[github]\ntoken_command = [\"gh\", \"auth\", \"token\"]").unwrap();
    }

    #[test]
    fn repos_must_be_owner_slash_repo() {
        for bad in ["repo", "a/", "/b", "a/b/c", "a b/c", ""] {
            rejected(&format!("[github]\nrepos = [\"{bad}\"]"), "owner/repo");
        }
    }

    #[test]
    fn token_file_mode_is_checked() {
        let tmp = Tmp::new();
        let path = tmp.0.join("token");
        let cfg: Config =
            toml::from_str(&format!("[github]\ntoken_file = \"{}\"", path.display())).unwrap();
        assert!(format!("{:#}", cfg.validate(&dirs(&tmp)).unwrap_err()).contains("does not exist"));
        for bad in [0o644, 0o640, 0o604] {
            write_mode(&path, bad);
            let err = format!("{:#}", cfg.validate(&dirs(&tmp)).unwrap_err());
            assert!(
                err.contains("chmod 600") && !err.contains("ghp_secret_value"),
                "{err}"
            );
        }
        write_mode(&path, 0o600);
        cfg.validate(&dirs(&tmp)).unwrap();
    }

    #[test]
    fn explicit_paths_are_validated() {
        let tmp = Tmp::new();
        let dir = tmp.0.display();
        rejected("[github]\ntoken_file = \"\"", "empty");
        rejected(
            &format!("[github]\ntoken_file = \"{dir}\""),
            "not a regular file",
        );
        rejected(
            &format!("[api]\ntoken_file = \"{dir}\""),
            "not a regular file",
        );
        rejected("[api]\ntoken_file = \"\"", "empty");
        rejected("[store]\npath = \"\"", "empty");
        rejected("[store]\npath = \"~root/x\"", "unsupported");
        rejected("[github]\ntoken_file = \"~\"", "unsupported");
        check(&format!("[api]\ntoken_file = \"{dir}/absent\"")).unwrap();
    }

    #[test]
    fn default_api_token_mode_is_checked() {
        let tmp = Tmp::new();
        let d = dirs(&tmp);
        std::fs::create_dir_all(&d.state_dir).unwrap();
        write_mode(&d.state_dir.join("api-token"), 0o644);
        assert!(Config::default().validate(&d).is_err());
    }

    #[test]
    fn load_reads_file_and_reports_missing() {
        let tmp = Tmp::new();
        let d = dirs(&tmp);
        let err = format!("{:#}", Config::load(&d).unwrap_err());
        assert!(err.contains("cannot read config file"), "{err}");
        std::fs::write(&d.config_file, FULL).unwrap();
        assert_eq!(Config::load(&d).unwrap().api.port, 8790);
        std::fs::write(&d.config_file, "bogus = 1").unwrap();
        assert!(format!("{:#}", Config::load(&d).unwrap_err()).contains("bogus"));
        assert!(Config::load_optional(&d).is_err());
        // The CLI ignores the daemon's token files but not their path format.
        std::fs::write(&d.config_file, "[github]\ntoken_file = \"/absent\"").unwrap();
        assert!(Config::load(&d).is_err());
        assert!(Config::load_optional(&d).is_ok());
        std::fs::write(&d.config_file, "[github]\ntoken_file = \"~x\"").unwrap();
        assert!(Config::load_optional(&d).is_err());
        std::fs::remove_file(&d.config_file).unwrap();
        assert!(Config::load_optional(&d).unwrap().is_none());
        let explicit = Dirs {
            config_explicit: true,
            ..d.clone()
        };
        let err = format!("{:#}", Config::load_optional(&explicit).unwrap_err());
        assert!(err.contains("cannot read config file"), "{err}");
    }

    #[test]
    fn dirs_follow_env_precedence() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        let d = Dirs::from_env(env(&[("HOME", "/h")])).unwrap();
        assert_eq!(d.config_file, Path::new("/h/.config/hookhub/config.toml"));
        assert!(!d.config_explicit);
        assert_eq!(d.state_dir, Path::new("/h/.local/state/hookhub"));
        let d =
            Dirs::from_env(env(&[("XDG_CONFIG_HOME", "/c"), ("XDG_STATE_HOME", "/s")])).unwrap();
        assert_eq!(d.config_file, Path::new("/c/hookhub/config.toml"));
        assert_eq!(d.state_dir, Path::new("/s/hookhub"));
        let d = Dirs::from_env(env(&[
            ("HOOKHUB_CONFIG", "/f.toml"),
            ("XDG_STATE_HOME", "/s"),
        ]))
        .unwrap();
        assert_eq!(d.config_file, Path::new("/f.toml"));
        assert!(d.config_explicit);
        assert!(Dirs::from_env(env(&[])).is_err());
        let d = Dirs::from_env(env(&[("HOME", "/h")])).unwrap();
        assert_eq!(d.expand("~/t").unwrap(), Path::new("/h/t"));
        assert_eq!(d.expand("/t").unwrap(), Path::new("/t"));
    }

    #[test]
    fn secret_never_prints_value() {
        let s = Secret::new("hunter2");
        assert_eq!(format!("{s:?}"), "***");
        assert_eq!(format!("{s}"), "***");
        assert_eq!(s.expose(), "hunter2");
    }
}
