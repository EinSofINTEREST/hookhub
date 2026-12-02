use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use reqwest::StatusCode;
use reqwest::header::{self, HeaderMap, HeaderValue};

use crate::config::Secret;

pub const DEFAULT_BASE_URL: &str = "https://api.github.com";

const USER_AGENT: &str = concat!("hookhub/", env!("CARGO_PKG_VERSION"));
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_RATE_LIMIT_WAIT: Duration = Duration::from_secs(60);
// GitHub's rate-limit window is one hour; a bogus reset must not stall the daemon for longer.
const MAX_RESET_WAIT_SECS: u64 = 3600;

/// GitHub REST client. `Debug` is safe: the token is a `Secret`.
#[derive(Debug, Clone)]
pub struct GithubClient {
    http: reqwest::Client,
    base_url: String,
    token: Secret,
}

/// Outcome of one GET, split by how the caller must react.
#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    /// 200. `next` is the `rel="next"` page as a path (relative to the base URL), ready for `get`.
    Modified {
        body: serde_json::Value,
        etag: Option<String>,
        next: Option<String>,
        rate: RateInfo,
    },
    /// 304 for the given ETag.
    NotModified { rate: RateInfo },
    /// 404, or a 403 that is not a rate limit: the token cannot read this resource.
    Unreadable { status: u16 },
    /// 429, or a rate-limit 403. Stop all GitHub requests for `wait`.
    RateLimited { wait: Duration, rate: RateInfo },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RateInfo {
    pub limit: Option<u64>,
    pub remaining: Option<u64>,
    pub reset_epoch: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLevel {
    /// remaining > 50%.
    Normal,
    /// 20% <= remaining <= 50%: raise every target's `min_secs` to 30s.
    Slow,
    /// remaining < 20%: pin every target to `max_secs`.
    Frozen,
}

impl RateInfo {
    fn from_headers(h: &HeaderMap) -> Self {
        RateInfo {
            limit: header_u64(h, "x-ratelimit-limit"),
            remaining: header_u64(h, "x-ratelimit-remaining"),
            reset_epoch: header_u64(h, "x-ratelimit-reset"),
        }
    }

    pub fn level(&self) -> RateLevel {
        match (self.limit, self.remaining) {
            (Some(limit), Some(remaining)) if limit > 0 => {
                let (r, l) = (u128::from(remaining) * 100, u128::from(limit));
                if r > l * 50 {
                    RateLevel::Normal
                } else if r >= l * 20 {
                    RateLevel::Slow
                } else {
                    RateLevel::Frozen
                }
            }
            _ => RateLevel::Normal,
        }
    }
}

impl GithubClient {
    pub fn new(base_url: impl Into<String>, token: Secret) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(
            "x-github-api-version",
            HeaderValue::from_static("2022-11-28"),
        );
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .default_headers(headers)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("failed to build HTTP client")?;
        Ok(GithubClient {
            http,
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            token,
        })
    }

    /// `path_and_query` starts with `/`. A given `etag` is sent as `If-None-Match`.
    pub async fn get(&self, path_and_query: &str, etag: Option<&str>) -> Result<Response> {
        // Anything else (`@host/…`, `//host/…`) could move the request, and the token, to another host.
        if !path_and_query.starts_with('/') || path_and_query.starts_with("//") {
            bail!("GET path must start with a single '/'");
        }
        // Error messages carry the path only: never the token, the query or the body.
        let path = path_and_query.split('?').next().unwrap_or_default();
        let mut req = self
            .http
            .get(format!("{}{path_and_query}", self.base_url))
            .bearer_auth(self.token.expose());
        if let Some(etag) = etag {
            req = req.header(header::IF_NONE_MATCH, etag);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| anyhow!(e.without_url()).context(format!("GET {path} failed")))?;
        let status = resp.status();
        let headers = resp.headers().clone();
        let rate = RateInfo::from_headers(&headers);
        match status {
            StatusCode::OK => {
                let etag = header_str(&headers, header::ETAG.as_str()).map(str::to_owned);
                let next = match next_link(&headers) {
                    Some(url) => Some(
                        self.relative(url)
                            .with_context(|| {
                                format!("GET {path}: next page points outside the API base URL")
                            })?
                            .to_owned(),
                    ),
                    None => None,
                };
                let bytes = resp
                    .bytes()
                    .await
                    .map_err(|e| anyhow!(e.without_url()).context(format!("GET {path} failed")))?;
                let body = serde_json::from_slice(&bytes)
                    .with_context(|| format!("GET {path} returned invalid JSON"))?;
                Ok(Response::Modified {
                    body,
                    etag,
                    next,
                    rate,
                })
            }
            StatusCode::NOT_MODIFIED => Ok(Response::NotModified { rate }),
            StatusCode::TOO_MANY_REQUESTS => Ok(rate_limited(&headers, rate)),
            StatusCode::FORBIDDEN
                if headers.contains_key(header::RETRY_AFTER) || rate.remaining == Some(0) =>
            {
                Ok(rate_limited(&headers, rate))
            }
            StatusCode::FORBIDDEN if is_secondary_rate_limit(resp).await => {
                // Reset headers describe the primary limit, not this one: use the default wait.
                Ok(Response::RateLimited {
                    wait: DEFAULT_RATE_LIMIT_WAIT,
                    rate,
                })
            }
            StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => Ok(Response::Unreadable {
                status: status.as_u16(),
            }),
            other => bail!("GET {path} returned HTTP {}", other.as_u16()),
        }
    }

    /// Login of the token owner (`GET /user`).
    pub async fn current_user(&self) -> Result<String> {
        match self.get("/user", None).await? {
            Response::Modified { body, .. } => body["login"]
                .as_str()
                .map(str::to_owned)
                .context("GET /user returned no login"),
            other => bail!("GET /user failed: {}", outcome_name(&other)),
        }
    }

    // Following only same-origin links keeps the token from going to another host.
    fn relative<'a>(&self, url: &'a str) -> Option<&'a str> {
        url.strip_prefix(&self.base_url)
            .filter(|rest| rest.starts_with('/'))
    }
}

/// A secondary-limit 403 may lack both `retry-after` and a zero `remaining`; only its
/// `message` tells. An unreadable or non-JSON body is not evidence, so it counts as "no".
async fn is_secondary_rate_limit(resp: reqwest::Response) -> bool {
    let Ok(bytes) = resp.bytes().await else {
        return false;
    };
    serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| {
            v["message"]
                .as_str()
                .map(|m| m.to_ascii_lowercase().contains("rate limit"))
        })
        .unwrap_or(false)
}

fn outcome_name(r: &Response) -> &'static str {
    match r {
        Response::Modified { .. } => "modified",
        Response::NotModified { .. } => "not modified",
        Response::Unreadable { .. } => "token cannot read the resource",
        Response::RateLimited { .. } => "rate limited",
    }
}

fn rate_limited(headers: &HeaderMap, rate: RateInfo) -> Response {
    // A clock before 1970 gives no usable "now"; fall back to the default wait.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs());
    Response::RateLimited {
        wait: rate_limit_wait(
            header_u64(headers, header::RETRY_AFTER.as_str()),
            rate.reset_epoch,
            now,
        ),
        rate,
    }
}

/// `retry-after` wins; else wait until `reset` (1s to 1h) when "now" is known; else 60s.
pub fn rate_limit_wait(
    retry_after_secs: Option<u64>,
    reset_epoch: Option<u64>,
    now_epoch: Option<u64>,
) -> Duration {
    match (retry_after_secs, reset_epoch, now_epoch) {
        (Some(secs), _, _) => Duration::from_secs(secs),
        (None, Some(reset), Some(now)) => {
            Duration::from_secs(reset.saturating_sub(now).clamp(1, MAX_RESET_WAIT_SECS))
        }
        _ => DEFAULT_RATE_LIMIT_WAIT,
    }
}

/// URL of the first `Link` entry whose `rel` list contains `next`, across all `Link` headers.
fn next_link(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::LINK)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .find_map(|part| {
            let (url, params) = part.split_once(';')?;
            let is_next = params.split(';').any(|p| match p.split_once('=') {
                Some((key, value)) if key.trim().eq_ignore_ascii_case("rel") => value
                    .trim()
                    .trim_matches('"')
                    .split_whitespace()
                    .any(|t| t.eq_ignore_ascii_case("next")),
                _ => false,
            });
            is_next.then(|| url.trim().trim_start_matches('<').trim_end_matches('>'))
        })
}

fn header_str<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

fn header_u64(h: &HeaderMap, name: &str) -> Option<u64> {
    header_str(h, name).and_then(|v| v.trim().parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rate(limit: u64, remaining: u64) -> RateInfo {
        RateInfo {
            limit: Some(limit),
            remaining: Some(remaining),
            reset_epoch: None,
        }
    }

    #[test]
    fn level_boundaries() {
        assert_eq!(rate(5000, 2501).level(), RateLevel::Normal);
        assert_eq!(rate(5000, 2500).level(), RateLevel::Slow); // exactly 50%
        assert_eq!(rate(5000, 1000).level(), RateLevel::Slow); // exactly 20%
        assert_eq!(rate(5000, 999).level(), RateLevel::Frozen);
        assert_eq!(rate(5000, 750).level(), RateLevel::Frozen); // 15%
        assert_eq!(rate(0, 0).level(), RateLevel::Normal);
        assert_eq!(RateInfo::default().level(), RateLevel::Normal);
    }

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn rate_limit_wait_prefers_retry_after_then_reset_then_default() {
        let now = Some(1000);
        assert_eq!(rate_limit_wait(Some(7), Some(2000), now), secs(7));
        assert_eq!(rate_limit_wait(None, Some(1090), now), secs(90));
        assert_eq!(rate_limit_wait(None, Some(900), now), secs(1));
        assert_eq!(rate_limit_wait(None, Some(1000), now), secs(1));
        assert_eq!(rate_limit_wait(None, None, now), secs(60));
    }

    #[test]
    fn rate_limit_wait_caps_reset_at_one_hour() {
        assert_eq!(
            rate_limit_wait(None, Some(1000 + 3600), Some(1000)),
            secs(3600)
        );
        assert_eq!(
            rate_limit_wait(None, Some(u64::MAX), Some(1000)),
            secs(3600)
        );
    }

    #[test]
    fn rate_limit_wait_unknown_clock_ignores_reset() {
        assert_eq!(rate_limit_wait(None, Some(1_800_000_000), None), secs(60));
        assert_eq!(rate_limit_wait(Some(5), Some(1_800_000_000), None), secs(5));
    }

    fn links(values: &[&str]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for v in values {
            h.append(header::LINK, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn next_link_parsing() {
        let link = r#"<https://x/a?page=1>; rel="prev", <https://x/a?page=3>; rel="next", <https://x/a?page=9>; rel="last""#;
        assert_eq!(next_link(&links(&[link])), Some("https://x/a?page=3"));
        assert_eq!(
            next_link(&links(&[r#"<https://x/a?page=1>; rel="prev""#])),
            None
        );
        assert_eq!(next_link(&HeaderMap::new()), None);
    }

    #[test]
    fn next_link_accepts_rel_lists_unquoted_and_split_headers() {
        let rel_list = r#"<https://x/a?page=2>; rel="prev next""#;
        assert_eq!(next_link(&links(&[rel_list])), Some("https://x/a?page=2"));
        let unquoted = "<https://x/a?page=4>; REL=next";
        assert_eq!(next_link(&links(&[unquoted])), Some("https://x/a?page=4"));
        let split = [
            r#"<https://x/a?page=1>; rel="prev""#,
            r#"<https://x/a?page=5>; rel="next""#,
        ];
        assert_eq!(next_link(&links(&split)), Some("https://x/a?page=5"));
    }
}
