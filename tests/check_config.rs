use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

static N: AtomicU32 = AtomicU32::new(0);

/// Unique per-test directory under the system temp dir; removed on drop.
struct Tmp(PathBuf);

impl Tmp {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "hookhub-it-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Tmp(dir)
    }

    /// Writes `config` and runs the binary; env goes to the child only.
    fn run(&self, config: &str, args: &[&str]) -> Output {
        let path = self.0.join("config.toml");
        std::fs::write(&path, config).unwrap();
        self.run_with(&path, args)
    }

    fn run_with(&self, config: &Path, args: &[&str]) -> Output {
        let mut c = Command::new(env!("CARGO_BIN_EXE_hookhub"));
        // Nothing from the developer's shell may point the child at a real daemon or a proxy.
        for (k, _) in std::env::vars_os() {
            let k = k.to_string_lossy().into_owned();
            if k.starts_with("HOOKHUB_") || k.to_ascii_lowercase().ends_with("_proxy") {
                c.env_remove(k);
            }
        }
        c.args(args)
            .env("HOOKHUB_CONFIG", config)
            .env("HOME", &self.0)
            .env("XDG_STATE_HOME", self.0.join("state"))
            .output()
            .unwrap()
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const CHECK: &[&str] = &["daemon", "--check-config"];

fn assert_rejected(out: &Output, needle: &str) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr: {stderr}");
    assert!(
        stderr.starts_with("hookhub: ") && stderr.contains(needle),
        "stderr: {stderr}"
    );
}

#[test]
fn valid_config_exits_zero() {
    let tmp = Tmp::new();
    let out = tmp.run("[api]\nbind = \"127.0.0.1\"\nport = 8790\n", CHECK);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn unknown_key_exits_two() {
    let tmp = Tmp::new();
    assert_rejected(&tmp.run("bogus = 1\n", CHECK), "bogus");
}

#[test]
fn world_readable_token_file_exits_two() {
    let tmp = Tmp::new();
    let token = tmp.0.join("token");
    std::fs::write(&token, "ghp_secret_value\n").unwrap();
    let config = format!("[github]\ntoken_file = \"{}\"\n", token.display());

    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
    let out = tmp.run(&config, CHECK);
    assert_rejected(&out, "chmod 600");
    assert!(!String::from_utf8_lossy(&out.stderr).contains("ghp_secret_value"));

    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(tmp.run(&config, CHECK).status.code(), Some(0));
}

#[test]
fn non_loopback_bind_exits_two() {
    let tmp = Tmp::new();
    assert_rejected(&tmp.run("[api]\nbind = \"0.0.0.0\"\n", CHECK), "loopback");
}

#[test]
fn missing_config_file_exits_two() {
    let tmp = Tmp::new();
    assert_rejected(
        &tmp.run_with(&tmp.0.join("absent.toml"), CHECK),
        "cannot read config file",
    );
}

#[test]
fn dlq_retry_rejects_a_bad_id_before_contacting_the_daemon() {
    let tmp = Tmp::new();
    assert_rejected(
        &tmp.run("", &["dlq", "retry", "x"]),
        "invalid dead letter id 'x'",
    );
}

#[test]
fn daemon_without_github_token_exits_two() {
    let tmp = Tmp::new();
    assert_rejected(&tmp.run("", &["daemon"]), "no GitHub token");
}

const SUB_ADD: &[&str] = &["sub", "add", "x"];

#[test]
fn sub_add_sink_flag_combinations() {
    let tmp = Tmp::new();
    let w = ["--webhook", "https://e.test"];
    let s = ["--secret-file", "/tmp/s"];
    let cases: [(Vec<&str>, bool); 7] = [
        (vec!["--stream"], true),
        ([&w[..], &s[..]].concat(), true),
        (vec![], false),
        ([&["--stream"][..], &w, &s].concat(), false),
        (w.to_vec(), false),
        (s.to_vec(), false),
        ([&["--stream"][..], &s].concat(), false),
    ];
    for (flags, parses) in cases {
        let out = tmp.run("", &[SUB_ADD, &flags].concat());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{flags:?}: {stderr}");
        // A parsed command gets as far as looking for the API token, which this test never creates.
        assert_eq!(
            stderr.contains("start 'hookhub daemon' first"),
            parses,
            "{flags:?}: {stderr}"
        );
    }
}

#[test]
fn explicit_token_paths_are_validated() {
    let tmp = Tmp::new();
    let dir = tmp.0.display();
    let absent = tmp.0.join("absent");
    let absent = absent.display();
    assert_rejected(
        &tmp.run(&format!("[github]\ntoken_file = \"{dir}\"\n"), CHECK),
        "not a regular file",
    );
    assert_rejected(
        &tmp.run(&format!("[github]\ntoken_file = \"{absent}\"\n"), CHECK),
        "does not exist",
    );
    assert_rejected(&tmp.run("[github]\ntoken_file = \"\"\n", CHECK), "empty");
    assert_rejected(
        &tmp.run("[store]\npath = \"~user/x\"\n", CHECK),
        "unsupported",
    );
    assert_eq!(
        tmp.run(&format!("[api]\ntoken_file = \"{absent}\"\n"), CHECK)
            .status
            .code(),
        Some(0)
    );
    assert_rejected(
        &tmp.run(&format!("[api]\ntoken_file = \"{dir}\"\n"), CHECK),
        "not a regular file",
    );
}
