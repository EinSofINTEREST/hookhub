//! HTTP client for the daemon's loopback API (design §5, §9).

use std::env::VarError;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Method, Url};
use serde_json::Value;

use crate::config::{Config, Dirs, Secret, check_token_mode};

/// Longer than the 25 s long-poll wait `tail` asks for, so a healthy poll never times out.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(35);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Failures whose exit code is not the default 2 (design §5 "CLI 종료 코드").
#[derive(Debug)]
pub enum Error {
    /// Connection refused or timed out (exit 3).
    Unreachable { url: String },
    /// 401 (exit 5).
    Unauthorized(String),
    /// Any other 4xx; `message` is the API's `error.message` (exit 4).
    Api { status: u16, message: String },
    /// 5xx and other transport errors (exit 1).
    Failed(String),
}

impl Error {
    pub fn exit_code(&self) -> u8 {
        match self {
            Error::Unreachable { .. } => 3,
            Error::Unauthorized(_) => 5,
            Error::Api { .. } => 4,
            Error::Failed(_) => 1,
        }
    }

    /// Worth retrying in `tail`: the daemon may come back.
    pub fn is_transient(&self) -> bool {
        matches!(self, Error::Unreachable { .. } | Error::Failed(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Unreachable { url } => write!(
                f,
                "daemon not reachable at {url} (is 'hookhub daemon' running?)"
            ),
            Error::Unauthorized(m) | Error::Api { message: m, .. } | Error::Failed(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for Error {}

/// Where the CLI finds the daemon, plus the parsed configuration.
#[derive(Debug)]
pub struct Settings {
    pub config: Config,
    /// A config file was read; otherwise `config` is the defaults.
    pub config_found: bool,
    pub url: String,
    pub token_file: PathBuf,
}

impl Settings {
    /// `get` has the shape of `std::env::var` and lets tests avoid process-global state.
    pub fn from_env(get: impl Fn(&str) -> Result<String, VarError>) -> Result<Self> {
        // A set but undecodable value must not silently fall back to a default.
        for k in [
            "HOOKHUB_CONFIG",
            "HOOKHUB_API_URL",
            "HOOKHUB_API_TOKEN_FILE",
        ] {
            if let Err(VarError::NotUnicode(_)) = get(k) {
                bail!("{k} is not valid UTF-8");
            }
        }
        let get = |k: &str| get(k).ok();
        let non_empty = |k: &str| get(k).filter(|v| !v.is_empty());
        let dirs = Dirs::from_env(get)?;
        let loaded = Config::load_optional(&dirs)?;
        let config_found = loaded.is_some();
        let config = loaded.unwrap_or_default();
        let url = match non_empty("HOOKHUB_API_URL") {
            Some(u) => loopback_url(&u).context("HOOKHUB_API_URL")?,
            None => format!(
                "http://{}",
                SocketAddr::new(config.api.bind, config.api.port)
            ),
        };
        let token_file = match non_empty("HOOKHUB_API_TOKEN_FILE") {
            Some(p) => dirs.expand(&p).context("HOOKHUB_API_TOKEN_FILE")?,
            None => config.api_token_path(&dirs)?,
        };
        Ok(Settings {
            config,
            config_found,
            url,
            token_file,
        })
    }

    /// Reads the API token; the CLI never creates it.
    pub fn client(&self) -> Result<Client> {
        Client::new(self.url.clone(), read_token(&self.token_file)?)
    }
}

/// Accepts only plain `http://` URLs to a loopback host: the token travels in clear text.
fn loopback_url(raw: &str) -> Result<String> {
    let u = Url::parse(raw).with_context(|| format!("invalid URL '{raw}'"))?;
    ensure!(u.scheme() == "http", "URL '{raw}' must start with http://");
    ensure!(
        u.username().is_empty() && u.password().is_none(),
        "URL '{raw}' must not carry credentials"
    );
    ensure!(
        u.path() == "/" && u.query().is_none() && u.fragment().is_none(),
        "URL '{raw}' must not have a path, query or fragment"
    );
    let host = u.host_str().unwrap_or_default();
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    ensure!(loopback, "URL '{raw}' must point to a loopback host");
    let port = u.port_or_known_default().unwrap_or(80);
    Ok(format!("http://{host}:{port}"))
}

fn read_token(path: &Path) -> Result<Secret> {
    check_token_mode(path)?;
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!(
            "API token {} does not exist; start 'hookhub daemon' first (it creates the token)",
            path.display()
        ),
        Err(e) => {
            return Err(e).with_context(|| format!("cannot read API token {}", path.display()));
        }
    };
    match text.lines().next().map(str::trim) {
        Some(t) if !t.is_empty() => Ok(Secret::new(t)),
        _ => bail!("API token {} is empty", path.display()),
    }
}

/// Rejects anything that is not one plain URL path segment, so user input cannot change the route.
pub fn segment(value: &str) -> Result<&str> {
    let ok = !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    ensure!(
        ok,
        "'{value}' must be one or more characters of [A-Za-z0-9._-]"
    );
    Ok(value)
}

pub struct Client {
    http: reqwest::Client,
    base: String,
    token: Secret,
}

impl Client {
    pub fn new(base: String, token: Secret) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            // The bearer token must only ever reach the loopback daemon, never a proxy or a
            // redirect target; a 3xx then surfaces as a plain failure.
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("cannot build HTTP client")?;
        Ok(Client { http, base, token })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub async fn get(&self, path: &str) -> Result<Value, Error> {
        self.send(Method::GET, path, None).await
    }

    pub async fn put(&self, path: &str, body: &Value) -> Result<Value, Error> {
        self.send(Method::PUT, path, Some(body)).await
    }

    pub async fn delete(&self, path: &str) -> Result<Value, Error> {
        self.send(Method::DELETE, path, None).await
    }

    pub async fn post(&self, path: &str) -> Result<Value, Error> {
        self.send(Method::POST, path, None).await
    }

    /// Returns the JSON body, or `Null` for an empty one (204).
    async fn send(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value, Error> {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(self.token.expose());
        if let Some(b) = body {
            req = req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(b.to_string());
        }
        let resp = req.send().await.map_err(|e| self.transport(e))?;
        let status = resp.status();
        let bytes = resp.bytes().await.map_err(|e| self.transport(e))?;
        let json: Option<Value> = serde_json::from_slice(&bytes).ok();
        if status.is_success() {
            return match json {
                Some(v) => Ok(v),
                None if bytes.is_empty() => Ok(Value::Null),
                None => Err(Error::Failed(format!(
                    "daemon returned {status} with a body that is not JSON"
                ))),
            };
        }
        let message = json
            .as_ref()
            .and_then(|v| v["error"]["message"].as_str())
            .map_or_else(|| status.to_string(), str::to_owned);
        Err(match status.as_u16() {
            401 => Error::Unauthorized(format!("{message} (check the API token file)")),
            s @ 400..=499 => Error::Api { status: s, message },
            _ => Error::Failed(format!("daemon returned {status}: {message}")),
        })
    }

    fn transport(&self, e: reqwest::Error) -> Error {
        if e.is_connect() {
            Error::Unreachable {
                url: self.base.clone(),
            }
        } else {
            // `without_url`: the message names the daemon once instead of repeating the full URL.
            Error::Failed(format!(
                "request to {} failed: {}",
                self.base,
                e.without_url()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_url_accepts_only_plain_loopback_http() {
        for (raw, want) in [
            ("http://127.0.0.1:8790", "http://127.0.0.1:8790"),
            ("http://127.1.2.3:1/", "http://127.1.2.3:1"),
            ("http://localhost:9", "http://localhost:9"),
            ("http://[::1]:8790", "http://[::1]:8790"),
            ("http://127.0.0.1", "http://127.0.0.1:80"),
        ] {
            assert_eq!(loopback_url(raw).unwrap(), want);
        }
        for bad in [
            "https://127.0.0.1:8790",
            "http://10.0.0.1:8790",
            "http://example.com",
            "http://u:p@127.0.0.1:1",
            "http://127.0.0.1:1/v1",
            "http://127.0.0.1:1/?x=1",
            "127.0.0.1:8790",
        ] {
            assert!(loopback_url(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn non_utf8_env_is_an_error_not_a_default() {
        use std::os::unix::ffi::OsStringExt;
        for key in [
            "HOOKHUB_CONFIG",
            "HOOKHUB_API_URL",
            "HOOKHUB_API_TOKEN_FILE",
        ] {
            let get = |k: &str| match k {
                "HOME" => Ok("/nonexistent-home".to_string()),
                _ if k == key => Err(VarError::NotUnicode(std::ffi::OsString::from_vec(vec![
                    0xff,
                ]))),
                _ => Err(VarError::NotPresent),
            };
            let err = format!("{:#}", Settings::from_env(get).unwrap_err());
            assert!(err.contains(&format!("{key} is not valid UTF-8")), "{err}");
        }
        let s = Settings::from_env(|k| match k {
            "HOME" => Ok("/nonexistent-home".to_string()),
            _ => Err(VarError::NotPresent),
        })
        .unwrap();
        assert!(!s.config_found);
        assert_eq!(s.url, "http://127.0.0.1:8790");
    }

    #[test]
    fn segment_rejects_route_changing_input() {
        for ok in ["a", "pr-12", "a.b_c", "3f9c1e0a"] {
            assert!(segment(ok).is_ok(), "{ok}");
        }
        for bad in ["", ".", "..", "a/b", "a?b", "a b", "a%2F"] {
            assert!(segment(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn exit_codes_follow_the_design() {
        let api = Error::Api {
            status: 404,
            message: "m".into(),
        };
        assert_eq!(api.exit_code(), 4);
        assert_eq!(Error::Unauthorized("m".into()).exit_code(), 5);
        assert_eq!(Error::Unreachable { url: "u".into() }.exit_code(), 3);
        assert_eq!(Error::Failed("m".into()).exit_code(), 1);
        assert!(!api.is_transient());
        assert!(Error::Failed("m".into()).is_transient());
    }
}
