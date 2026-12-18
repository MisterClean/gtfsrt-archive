use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs;
use std::io;
use std::net::IpAddr;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use reqwest::header::{
    AUTHORIZATION, COOKIE, HeaderMap, HeaderName, HeaderValue, IF_MODIFIED_SINCE, IF_NONE_MATCH,
    PROXY_AUTHORIZATION, RANGE,
};
use reqwest::{
    ClientBuilder, Url,
    dns::{Name, Resolve, Resolving},
};
use serde::Deserialize;

type Headers = BTreeMap<String, String>;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub version: String,
    #[serde(default)]
    pub(crate) feed_additions: Vec<FeedAddition>,
    #[serde(default)]
    pub profile: Profile,
    pub expected: ExpectedCounts,
    pub collector: CollectorConfig,
    pub agencies: Vec<AgencyConfig>,
}

/// An additive catalog change. Only the collector can supply a schedule origin.
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FeedAddition {
    pub previous_version: String,
    pub feeds: Vec<String>,
    #[serde(skip_deserializing)]
    pub activated_at_ms: Option<i64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    #[default]
    Canary,
    All,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExpectedCounts {
    pub agencies: usize,
    pub vehicle_positions: usize,
    pub trip_updates: usize,
    pub alerts: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorConfig {
    pub user_agent: String,
    pub connect_timeout_seconds: u64,
    pub request_timeout_seconds: u64,
    pub max_concurrent_requests: usize,
    pub max_requests_per_host: usize,
    pub max_response_bytes: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgencyConfig {
    pub id: String,
    pub name: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub canary: bool,
    pub static_gtfs: StaticConfig,
    pub feeds: Vec<FeedConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedConfig {
    pub id: String,
    pub kind: FeedKind,
    pub url: String,
    #[serde(default)]
    allow_insecure_http: bool,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default = "poll_interval")]
    pub interval_seconds: u64,
    #[serde(default)]
    pub conditional: bool,
    #[serde(default)]
    pub headers: Headers,
    #[serde(default)]
    pub headers_from_env: Headers,
    #[serde(default)]
    pub(crate) query_from_env: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeedKind {
    VehiclePositions,
    TripUpdates,
    Alerts,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticConfig {
    pub url: String,
    #[serde(default)]
    pub(crate) backfill: Vec<StaticBackfill>,
    #[serde(default)]
    pub(crate) redirect_origins: Vec<String>,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default = "daily")]
    pub check_interval_seconds: u64,
    #[serde(default = "static_download_limit")]
    pub max_download_bytes: u64,
    #[serde(default = "static_expanded_limit")]
    pub max_expanded_bytes: u64,
    #[serde(default)]
    pub headers: Headers,
    #[serde(default)]
    pub headers_from_env: Headers,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StaticBackfill {
    pub(crate) url: String,
    pub(crate) retrieved_at: DateTime<Utc>,
    pub(crate) sha256: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents =
            fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
        Self::from_toml(&contents).with_context(|| format!("validate config {}", path.display()))
    }

    pub fn from_toml(contents: &str) -> Result<Self> {
        let config: Self = toml::from_str(contents)?;
        config.validate()?;
        Ok(config)
    }

    pub fn active_agencies(&self) -> impl Iterator<Item = &AgencyConfig> {
        self.agencies
            .iter()
            .filter(|agency| agency.enabled && (self.profile == Profile::All || agency.canary))
    }

    pub fn active_feeds(&self) -> impl Iterator<Item = (&AgencyConfig, &FeedConfig)> {
        self.active_agencies().flat_map(|agency| {
            agency
                .feeds
                .iter()
                .filter(|feed| feed.enabled)
                .map(move |feed| (agency, feed))
        })
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.version.trim().is_empty(),
            "configuration version must be set"
        );
        self.collector.validate()?;
        let mut counts = ExpectedCounts::default();
        let mut agency_ids = HashSet::new();
        let mut feed_ids = HashSet::new();
        let mut urls = HashMap::new();
        for agency in &self.agencies {
            validate_id(&agency.id)?;
            ensure!(
                !agency.name.trim().is_empty(),
                "agency {} needs a name",
                agency.id
            );
            ensure!(
                agency_ids.insert(&agency.id),
                "duplicate agency ID {}",
                agency.id
            );
            ensure!(
                !agency.feeds.is_empty() || agency.static_gtfs.enabled,
                "agency {} needs an enabled static source or realtime feeds",
                agency.id
            );
            agency
                .static_gtfs
                .validate()
                .with_context(|| format!("static GTFS for {}", agency.id))?;
            counts.agencies += 1;
            for feed in &agency.feeds {
                validate_id(&feed.id)?;
                ensure!(feed_ids.insert(&feed.id), "duplicate feed ID {}", feed.id);
                let url = feed
                    .validate()
                    .with_context(|| format!("feed {}", feed.id))?;
                if let Some(other_id) = urls.insert(url, &feed.id) {
                    anyhow::bail!("duplicate realtime URL for {other_id} and {}", feed.id);
                }
                match feed.kind {
                    FeedKind::VehiclePositions => counts.vehicle_positions += 1,
                    FeedKind::TripUpdates => counts.trip_updates += 1,
                    FeedKind::Alerts => counts.alerts += 1,
                }
            }
        }
        ensure!(
            counts == self.expected,
            "expected manifest counts {:?}, got {counts:?}",
            self.expected
        );
        let mut versions = HashSet::from([&self.version]);
        let mut added = HashSet::new();
        for change in &self.feed_additions {
            ensure!(
                !change.previous_version.trim().is_empty()
                    && versions.insert(&change.previous_version)
                    && !change.feeds.is_empty(),
                "feed additions require distinct versions and nonempty feed lists"
            );
            for id in &change.feeds {
                ensure!(
                    feed_ids.contains(id) && added.insert(id),
                    "unknown or repeated feed addition {id}"
                );
            }
        }
        Ok(())
    }
}

impl CollectorConfig {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.user_agent.trim().is_empty(),
            "collector user agent must be set"
        );
        HeaderValue::from_str(&self.user_agent).context("invalid collector user agent")?;
        ensure!(
            self.connect_timeout_seconds > 0
                && self.request_timeout_seconds >= self.connect_timeout_seconds,
            "collector deadlines must be positive and request deadline must cover connect timeout"
        );
        ensure!(
            self.max_concurrent_requests > 0 && self.max_requests_per_host > 0,
            "collector concurrency limits must be positive"
        );
        ensure!(
            self.max_response_bytes > 0 && self.max_response_bytes <= isize::MAX as u64,
            "invalid collector response size limit"
        );
        Ok(())
    }
}

impl FeedConfig {
    fn validate(&self) -> Result<Url> {
        let url = validate_url(&self.url)?;
        ensure!(
            url.scheme() == "https" || self.allow_insecure_http,
            "realtime feeds require HTTPS unless explicitly configured for legacy HTTP"
        );
        validate_interval(self.interval_seconds)?;
        validate_headers(&self.headers, &self.headers_from_env, &url)?;
        ensure!(
            self.query_from_env.is_empty() || url.scheme() == "https",
            "environment-backed query parameters require HTTPS"
        );
        let mut query_names: HashSet<_> = url
            .query_pairs()
            .map(|(name, _)| name.to_ascii_lowercase())
            .collect();
        for (name, variable) in &self.query_from_env {
            ensure!(!name.trim().is_empty(), "empty query parameter name");
            ensure!(
                query_names.insert(name.to_ascii_lowercase()),
                "duplicate query parameter {name}"
            );
            ensure!(
                valid_env_name(variable),
                "invalid environment variable name for query parameter {name}"
            );
        }
        Ok(url)
    }

    pub fn request_headers(&self) -> Result<HeaderMap> {
        request_headers(&self.headers, &self.headers_from_env)
    }

    // The manifest URL remains the credential-free catalog identifier.
    pub(crate) fn request_url(&self, mut url: Url) -> Result<Url> {
        for (name, variable) in &self.query_from_env {
            let value = env::var(variable).map_err(|_| {
                anyhow::anyhow!("missing or unreadable environment variable {variable}")
            })?;
            ensure!(!value.is_empty(), "empty environment variable {variable}");
            url.query_pairs_mut().append_pair(name, &value);
        }
        Ok(url)
    }
}

impl StaticConfig {
    fn validate(&self) -> Result<()> {
        let url = validate_url(&self.url)?;
        ensure!(url.scheme() == "https", "static feeds require HTTPS");
        for origin in &self.redirect_origins {
            let origin = validate_url(origin)?;
            ensure!(
                origin.scheme() == "https" && origin.path() == "/" && origin.query().is_none(),
                "static redirect origins must be bare HTTPS origins"
            );
        }
        ensure!(
            self.headers_from_env.is_empty() || self.redirect_origins.is_empty(),
            "static feeds with credentials cannot use cross-origin redirects"
        );
        for version in &self.backfill {
            validate_static_archive_url(&version.url)?;
            ensure!(
                version.sha256.len() == 64
                    && version
                        .sha256
                        .bytes()
                        .all(|byte| { byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte) }),
                "historical static ZIP needs a lowercase SHA-256"
            );
        }
        validate_interval(self.check_interval_seconds)?;
        ensure!(
            (1..=256 * 1024 * 1024).contains(&self.max_download_bytes)
                && self.max_expanded_bytes > 0,
            "static download limit must be within 256 MiB, and expanded size must be positive"
        );
        validate_headers(&self.headers, &self.headers_from_env, &url)
    }

    pub(crate) fn request_headers(&self) -> Result<HeaderMap> {
        request_headers(&self.headers, &self.headers_from_env)
    }
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 80
            && id.as_bytes()[0].is_ascii_alphanumeric()
            && id.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
            }),
        "invalid path-safe identifier {id:?}"
    );
    Ok(())
}

fn validate_interval(seconds: u64) -> Result<()> {
    ensure!(
        seconds > 0 && seconds <= i64::MAX as u64 / 1_000,
        "invalid check interval in seconds"
    );
    Ok(())
}

pub(crate) fn validate_static_archive_url(value: &str) -> Result<()> {
    let url = validate_url(value).context("invalid historical static archive URL")?;
    ensure!(
        url.scheme() == "https" && url.query().is_none() && value.len() <= 1536,
        "historical static archive URL must be HTTPS without a query string"
    );
    Ok(())
}

fn validate_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).context("invalid URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && named_publisher(&url)
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "URL must use a hostname and HTTP or HTTPS without credentials or a fragment"
    );
    Ok(url)
}

fn validate_headers(headers: &Headers, from_env: &Headers, url: &Url) -> Result<()> {
    ensure!(
        from_env.is_empty() || url.scheme() == "https",
        "environment-backed headers require HTTPS"
    );
    let mut names = HashSet::new();
    for (name, value) in headers {
        let name = validate_header_name(name, &mut names)?;
        ensure!(
            !matches!(name, AUTHORIZATION | COOKIE | PROXY_AUTHORIZATION)
                && !name.as_str().contains("api-key"),
            "credential header {name} must use headers_from_env"
        );
        HeaderValue::from_str(value).with_context(|| format!("invalid value for {name}"))?;
    }
    for (name, variable) in from_env {
        validate_header_name(name, &mut names)?;
        ensure!(
            valid_env_name(variable),
            "invalid environment variable name for header {name}"
        );
    }
    Ok(())
}

fn valid_env_name(variable: &str) -> bool {
    variable
        .as_bytes()
        .first()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
        && variable
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn validate_header_name(name: &str, seen: &mut HashSet<HeaderName>) -> Result<HeaderName> {
    let name = HeaderName::from_bytes(name.as_bytes()).context("invalid header name")?;
    ensure!(
        !matches!(name, IF_NONE_MATCH | IF_MODIFIED_SINCE | RANGE),
        "header {name} is managed by the collector"
    );
    ensure!(seen.insert(name.clone()), "duplicate header {name}");
    Ok(name)
}

fn request_headers(headers: &Headers, from_env: &Headers) -> Result<HeaderMap> {
    let mut request = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes()).context("invalid header name")?;
        request.insert(
            name,
            HeaderValue::from_str(value).context("invalid header value")?,
        );
    }
    for (name, variable) in from_env {
        let name = HeaderName::from_bytes(name.as_bytes()).context("invalid header name")?;
        let value = env::var(variable)
            .with_context(|| format!("missing environment variable {variable}"))?;
        ensure!(!value.is_empty(), "empty environment variable {variable}");
        let mut value = HeaderValue::from_str(&value)
            .with_context(|| format!("invalid header value in {variable}"))?;
        value.set_sensitive(true);
        request.insert(name, value);
    }
    Ok(request)
}

fn named_publisher(url: &Url) -> bool {
    url.host_str()
        .is_some_and(|host| !host.starts_with('[') && host.parse::<IpAddr>().is_err())
}

fn public_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_documentation()
                && a > 0
                && a < 224
                && (a != 100 || !(64..=127).contains(&b))
                && (a != 192 || b != 0 || c != 0)
                && (a != 198 || !matches!(b, 18 | 19))
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return public_address(IpAddr::V4(mapped));
            }
            let [a, b, ..] = ip.segments();
            (0x2000..=0x3fff).contains(&a)
                && !matches!(a, 0x2002 | 0x3fff)
                && (a != 0x2001 || !matches!(b, 0..=0x01ff | 0x0db8))
        }
    }
}

struct PublisherDns;

impl Resolve for PublisherDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let answers: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| public_address(addr.ip()))
                .collect();
            if answers.is_empty() {
                return Err(io::Error::other("publisher DNS has no public addresses").into());
            }
            Ok(Box::new(answers.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

pub(crate) fn publisher_client() -> ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(std::sync::Arc::new(PublisherDns))
}

/// Keep credentials inside their original origin and approve CDN redirects per publisher.
pub(crate) fn redirect_policy(allowed: Vec<(Url, Url)>) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        let Some(origin) = attempt.previous().first() else {
            return attempt.stop();
        };
        if attempt.previous().len() >= 10 {
            return attempt.error("too many publisher redirects");
        }
        let destination = attempt.url();
        let approved = destination.origin() == origin.origin()
            || allowed
                .iter()
                .any(|(from, to)| from == origin && to.origin() == destination.origin());
        if !approved
            || !named_publisher(destination)
            || (origin.scheme() == "https" && destination.scheme() != "https")
            || !attempt.url().username().is_empty()
            || attempt.url().password().is_some()
        {
            return attempt.stop();
        }
        attempt.follow()
    })
}

fn enabled() -> bool {
    true
}

fn poll_interval() -> u64 {
    30
}

fn daily() -> u64 {
    86_400
}

fn static_download_limit() -> u64 {
    128 * 1024 * 1024
}

fn static_expanded_limit() -> u64 {
    1024 * 1024 * 1024
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = include_str!("../config/feeds.toml");

    #[test]
    fn publisher_dns_refuses_internal_and_special_use_addresses() {
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "10.0.0.1",
            "100.64.0.1",
            "198.18.1.1",
            "192.0.0.1",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:10.0.0.1",
        ] {
            assert!(!public_address(address.parse().unwrap()), "{address}");
        }
        for address in ["8.8.8.8", "2606:4700::1111"] {
            assert!(public_address(address.parse().unwrap()), "{address}");
        }
        assert!(Config::from_toml(&MANIFEST.replace("allow_insecure_http = true", "")).is_err());
    }

    #[test]
    fn checked_in_manifest_selects_only_enabled_feeds_in_each_profile() {
        let mut config = Config::from_toml(MANIFEST).unwrap();
        assert_eq!(
            config.expected,
            ExpectedCounts {
                agencies: 23,
                vehicle_positions: 24,
                trip_updates: 24,
                alerts: 23,
            }
        );

        assert_eq!(config.active_feeds().count(), 11);
        let mbta_feeds: HashSet<_> = config
            .active_feeds()
            .filter(|(agency, _)| agency.id == "mbta")
            .map(|(_, feed)| feed.id.as_str())
            .collect();
        assert_eq!(mbta_feeds, HashSet::from(["mbta-vp", "mbta-alerts"]));
        let agencies: HashSet<_> = config
            .active_agencies()
            .map(|agency| agency.id.as_str())
            .collect();
        assert_eq!(
            agencies,
            HashSet::from(["mbta", "ripta", "santa-cruz", "indygo"])
        );
        for (_, feed) in config
            .active_feeds()
            .filter(|(agency, _)| agency.id == "santa-cruz")
        {
            let headers = feed.request_headers().unwrap();
            assert_eq!(headers[reqwest::header::USER_AGENT], "Mozilla/5.0");
            assert_eq!(headers[reqwest::header::ACCEPT_ENCODING], "identity");
        }

        config.profile = Profile::All;
        assert_eq!(config.active_feeds().count(), 70);
        assert!(!config.active_feeds().any(|(_, feed)| feed.id == "mbta-tu"));
        assert_eq!(config.active_agencies().count(), 23);
    }

    #[test]
    fn query_credentials_require_https_and_a_unique_parameter() {
        let endpoint = "https://cdn.mbta.com/realtime/VehiclePositions.pb";
        let manifest = MANIFEST.replacen(
            &format!("url = \"{endpoint}\""),
            &format!("url = \"{endpoint}\"\nquery_from_env = {{ key = \"TEST_FEED_API_KEY\" }}"),
            1,
        );
        let http = manifest.replacen(
            &format!("url = \"{endpoint}\""),
            &format!(
                "url = \"{}\"\nallow_insecure_http = true",
                endpoint.replacen("https", "http", 1)
            ),
            1,
        );
        assert!(
            format!("{:#}", Config::from_toml(&http).unwrap_err())
                .contains("environment-backed query parameters require HTTPS")
        );

        let duplicate = manifest.replacen(endpoint, &format!("{endpoint}?%6Bey=example"), 1);
        assert!(
            format!("{:#}", Config::from_toml(&duplicate).unwrap_err())
                .contains("duplicate query parameter key")
        );
    }

    #[test]
    fn manifest_rejects_mismatched_counts_and_duplicate_urls() {
        let wrong_counts = MANIFEST.replacen("agencies = 23", "agencies = 24", 1);
        assert!(
            Config::from_toml(&wrong_counts)
                .unwrap_err()
                .to_string()
                .contains("expected manifest counts")
        );

        let repeated_url = MANIFEST.replacen(
            "cdn.mbta.com/realtime/TripUpdates.pb",
            "CDN.MBTA.COM:443/realtime/VehiclePositions.pb",
            1,
        );
        assert!(
            Config::from_toml(&repeated_url)
                .unwrap_err()
                .to_string()
                .contains("duplicate realtime URL")
        );
    }
}
