//! Conditional collection and immutable archival of static GTFS schedules.
mod import;
mod lookup;
mod report;

pub(crate) use import::ImportReceipt;
pub use import::{StaticImport, import_static};
pub use lookup::{ScheduleLookup, TripService, lookup_schedule};
pub use report::{LinkageArtifact, Resolution, StaticLinkageReport, report_static_linkage};

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use fs2::FileExt;
use futures_util::{StreamExt, stream};
use reqwest::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use zip::ZipArchive;

use crate::config::{AgencyConfig, Config, publisher_client, redirect_policy};
use crate::model::sha256;

const STATIC_SCHEMA_VERSION: u32 = 1;
const STATIC_WORKERS: usize = 2;
const MAX_ZIP_ENTRIES: u16 = 1_024;
const MAX_CENTRAL_DIRECTORY_BYTES: u32 = 2 * 1024 * 1024;
const MAX_METADATA_MEMBER_BYTES: u64 = 16 * 1024 * 1024;
const MAX_FEED_INFO_ROWS: usize = 64;

#[derive(Serialize, Deserialize)]
struct State {
    request_key: String,
    last_checked_at: DateTime<Utc>,
    current: Option<CurrentVersion>,
}

#[derive(Clone, Serialize, Deserialize)]
struct CurrentVersion {
    sha256: String,
    etag: Option<String>,
    last_modified: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Check {
    schema_version: u32,
    collector_version: String,
    config_version: String,
    agency_id: String,
    check_id: Uuid,
    source_url: String,
    started_at: DateTime<Utc>,
    completed_at: DateTime<Utc>,
    status: CheckStatus,
    http_status: Option<u16>,
    etag: Option<String>,
    last_modified: Option<String>,
    response_bytes: Option<u64>,
    response_sha256: Option<String>,
    version_sha256: Option<String>,
    version_zip_key: Option<String>,
    version_metadata_key: Option<String>,
}

impl Check {
    fn new(agency: &AgencyConfig, config_version: &str, now: DateTime<Utc>) -> Self {
        Self {
            schema_version: STATIC_SCHEMA_VERSION,
            collector_version: env!("CARGO_PKG_VERSION").into(),
            config_version: config_version.to_owned(),
            agency_id: agency.id.clone(),
            check_id: Uuid::new_v4(),
            source_url: agency.static_gtfs.url.clone(),
            started_at: now,
            completed_at: now,
            status: CheckStatus::RequestError,
            http_status: None,
            etag: None,
            last_modified: None,
            response_bytes: None,
            response_sha256: None,
            version_sha256: None,
            version_zip_key: None,
            version_metadata_key: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CheckStatus {
    RequestError,
    MissingRequestHeaders,
    Timeout,
    HttpError,
    DownloadError,
    ResponseTooLarge,
    InvalidZip,
    LocalError,
    Interrupted,
    UnexpectedNotModified,
    NotModified,
    Unchanged,
    Archived,
}

#[derive(Serialize)]
struct Version<'a> {
    schema_version: u32,
    collector_version: &'static str,
    config_version: &'a str,
    agency_id: &'a str,
    source_url: &'a str,
    retrieved_at: DateTime<Utc>,
    sha256: &'a str,
    bytes: u64,
    zip_key: String,
    schedule: ScheduleSummary,
}

#[derive(Debug, Default, Serialize)]
struct ScheduleSummary {
    members: usize,
    uncompressed_bytes: u64,
    calendar_start_date: Option<NaiveDate>,
    calendar_end_date: Option<NaiveDate>,
    feed_info: Vec<FeedInfo>,
    metadata_issues: Vec<&'static str>,
}

#[derive(Debug, Deserialize, Serialize)]
struct FeedInfo {
    feed_publisher_name: Option<String>,
    feed_publisher_url: Option<String>,
    feed_lang: Option<String>,
    default_lang: Option<String>,
    feed_start_date: Option<String>,
    feed_end_date: Option<String>,
    feed_version: Option<String>,
    feed_contact_email: Option<String>,
    feed_contact_url: Option<String>,
}

struct Clients {
    public: Client,
    authenticated: Client,
    history: Client,
}

struct AgencyPaths {
    state: PathBuf,
    outbox: PathBuf,
    staging: PathBuf,
    // Standalone static checks may share the collector's volume.
    _lock: File,
}

impl Clients {
    fn new(config: &Config) -> Result<Self> {
        let mut allowed = Vec::new();
        for agency in config.active_agencies() {
            let source = &agency.static_gtfs;
            for destination in &source.redirect_origins {
                allowed.push((Url::parse(&source.url)?, Url::parse(destination)?));
            }
        }
        let builder = || {
            publisher_client()
                .connect_timeout(Duration::from_secs(
                    config.collector.connect_timeout_seconds,
                ))
                .timeout(Duration::from_secs(120))
                .user_agent(&config.collector.user_agent)
        };
        Ok(Self {
            public: builder().redirect(redirect_policy(allowed)).build()?,
            authenticated: builder().redirect(redirect_policy(Vec::new())).build()?,
            history: builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }
}

/// Checks all enabled static sources in the selected profile once.
pub async fn fetch_static(config: &Config, data_dir: &Path) -> Result<()> {
    fetch_batch(
        config,
        data_dir,
        &Clients::new(config)?,
        true,
        &CancellationToken::new(),
        &Notify::new(),
    )
    .await
}

/// Checks on startup and at the configured intervals. In-flight checks finish on shutdown.
pub async fn run_static(
    config: &Config,
    data_dir: &Path,
    shutdown: CancellationToken,
    history_staged: &Notify,
) -> Result<()> {
    let clients = Clients::new(config)?;
    let cadence = config
        .active_agencies()
        .filter(|agency| agency.static_gtfs.enabled)
        .map(|agency| agency.static_gtfs.check_interval_seconds)
        .min()
        .unwrap_or(60)
        .min(60);
    let mut tick = tokio::time::interval(Duration::from_secs(cadence));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut force = true;
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),
            _ = tick.tick() => {
                if let Err(error) = fetch_batch(config, data_dir, &clients, force, &shutdown, history_staged).await {
                    tracing::error!(%error, "one or more static GTFS checks could not be persisted");
                }
                force = false;
                tick.reset();
            }
        }
    }
}

async fn fetch_batch(
    config: &Config,
    data_dir: &Path,
    clients: &Clients,
    force: bool,
    shutdown: &CancellationToken,
    history_staged: &Notify,
) -> Result<()> {
    let agencies: Vec<_> = config
        .active_agencies()
        .filter(|agency| agency.static_gtfs.enabled)
        .cloned()
        .collect();
    let results = stream::iter(agencies)
        .map(|agency| async move {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            check_agency(
                &agency,
                &config.version,
                data_dir,
                clients,
                force,
                history_staged,
            )
            .await
            .with_context(|| format!("static GTFS check for {}", agency.id))
        })
        .buffer_unordered(STATIC_WORKERS)
        .collect::<Vec<_>>()
        .await;
    // A local failure for one agency must not prevent the other checks.
    let mut first_error = Ok(());
    for result in results {
        if let Err(error) = result {
            tracing::error!(
                error = format_args!("{error:#}"),
                "static GTFS local failure"
            );
            if first_error.is_ok() {
                first_error = Err(error);
            }
        }
    }
    first_error
}

impl AgencyPaths {
    fn prepare(data_dir: &Path, agency_id: &str) -> Result<Option<Self>> {
        let state = data_dir.join("static-state").join(agency_id);
        create_dir_durable(&state)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(state.join("check.lock"))?;
        match FileExt::try_lock_exclusive(&lock) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error.into()),
        }

        let staging = state.join("staging");
        match fs::remove_dir_all(&staging) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let outbox = data_dir.join("outbox").join("static").join(agency_id);
        let paths = Self {
            state,
            outbox,
            staging,
            _lock: lock,
        };
        paths.recover_pending()?;
        Ok(Some(paths))
    }

    fn version_dir(&self, hash: &str) -> PathBuf {
        self.outbox.join("versions").join(hash)
    }

    fn version_is_published(&self, hash: &str) -> Result<bool> {
        let directory = self.version_dir(hash);
        if !directory.exists() {
            return Ok(false);
        }
        ensure!(
            directory.join("feed.zip").is_file() && directory.join("metadata.json").is_file(),
            "published static version {hash} is incomplete"
        );
        sync_dir(&self.outbox.join("versions"))?;
        Ok(true)
    }

    fn publish_version(&self, metadata: &Version<'_>) -> Result<()> {
        let hash = metadata.sha256;
        // Repeat publication of a restored ZIP must send the same metadata bytes.
        let saved = self.state.join("versions").join(format!("{hash}.json"));
        if !saved.exists() {
            write_json(&saved, metadata)?;
        }
        let mut staged_metadata = File::create(self.staging.join("metadata.json"))?;
        staged_metadata.write_all(&fs::read(saved)?)?;
        staged_metadata.sync_all()?;
        sync_dir(&self.staging)?;

        let versions = self.outbox.join("versions");
        create_dir_durable(&versions)?;
        fs::rename(&self.staging, self.version_dir(hash))
            .context("publish static version directory")?;
        sync_dir(&versions)?;
        sync_dir(&self.state)
    }

    fn pending_path(&self) -> PathBuf {
        self.state.join("pending.json")
    }

    fn check_path(&self, check: &Check) -> PathBuf {
        self.outbox.join("checks").join(format!(
            "{}-{}.json",
            check.started_at.timestamp_millis(),
            check.check_id
        ))
    }

    fn recover_pending(&self) -> Result<()> {
        let pending = self.pending_path();
        let file = match File::open(&pending) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let mut check: Check =
            serde_json::from_reader(file).context("read pending static check")?;
        let completed = self.check_path(&check);
        if !completed.exists() {
            check.status = CheckStatus::Interrupted;
            check.completed_at = Utc::now();
            write_json(&completed, &check).context("record interrupted static check")?;
        }
        fs::remove_file(pending)?;
        sync_dir(&self.state)
    }
}

async fn check_agency(
    agency: &AgencyConfig,
    config_version: &str,
    data_dir: &Path,
    clients: &Clients,
    force: bool,
    history_staged: &Notify,
) -> Result<()> {
    let data_dir = data_dir.to_path_buf();
    let agency_id = agency.id.clone();
    let Some(paths) =
        tokio::task::spawn_blocking(move || AgencyPaths::prepare(&data_dir, &agency_id)).await??
    else {
        return Ok(());
    };
    let paths = Arc::new(paths);
    if import::check_backfill(agency, config_version, &paths, &clients.history).await {
        history_staged.notify_one();
    }

    let source = &agency.static_gtfs;
    let request_key = sha256(&serde_json::to_vec(&(
        &source.url,
        &source.headers,
        &source.headers_from_env,
    ))?);
    let state_path = paths.state.join("current.json");
    let state = match tokio::fs::read(&state_path).await {
        Ok(bytes) => Some(serde_json::from_slice::<State>(&bytes).context("read static state")?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let state = state.filter(|state| state.request_key == request_key);
    let now = Utc::now();
    if !force
        && state.as_ref().is_some_and(|state| {
            (now - state.last_checked_at).num_seconds() < source.check_interval_seconds as i64
        })
    {
        return Ok(());
    }

    let check = Check::new(agency, config_version, now);
    let pending = paths.pending_path();
    let mut check = tokio::task::spawn_blocking(move || -> Result<_> {
        write_json(&pending, &check)?;
        Ok(check)
    })
    .await??;

    let mut current = state.and_then(|state| state.current);
    let staged_zip = paths.staging.join("feed.zip");
    let result = download(agency, clients, current.as_ref(), &staged_zip, &mut check).await;
    if result.is_err() {
        check.status = CheckStatus::LocalError;
    }
    check.completed_at = Utc::now();

    // The blocking worker owns its input so task cancellation cannot interrupt a local commit.
    let committed = tokio::task::spawn_blocking({
        let max_expanded = source.max_expanded_bytes;
        move || {
            let result = commit_check(&paths, &mut check, &mut current, max_expanded);
            if result.is_err() {
                check.status = CheckStatus::LocalError;
            }
            finalize_check(&paths, &check, request_key, current)?;
            result
        }
    })
    .await?;
    result.and(committed)
}

async fn download(
    agency: &AgencyConfig,
    clients: &Clients,
    previous: Option<&CurrentVersion>,
    staged_zip: &Path,
    check: &mut Check,
) -> Result<()> {
    let source = &agency.static_gtfs;
    let headers = match source.request_headers() {
        Ok(headers) => headers,
        Err(error) => {
            tracing::warn!(agency = %agency.id, %error, "static GTFS request headers unavailable");
            check.status = CheckStatus::MissingRequestHeaders;
            return Ok(());
        }
    };
    let client = if source.headers_from_env.is_empty() {
        &clients.public
    } else {
        &clients.authenticated
    };
    let mut request = client.get(&source.url).headers(headers);
    let mut conditional = false;
    if let Some(previous) = previous {
        if let Some(etag) = &previous.etag {
            request = request.header(IF_NONE_MATCH, etag);
            conditional = true;
        }
        if let Some(last_modified) = &previous.last_modified {
            request = request.header(IF_MODIFIED_SINCE, last_modified);
            conditional = true;
        }
    }

    let mut response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            check.status = if error.is_timeout() {
                CheckStatus::Timeout
            } else {
                CheckStatus::RequestError
            };
            return Ok(());
        }
    };
    check.http_status = Some(response.status().as_u16());
    check.etag = response
        .headers()
        .get(ETAG)
        .and_then(|header| header.to_str().ok())
        .map(str::to_owned);
    check.last_modified = response
        .headers()
        .get(LAST_MODIFIED)
        .and_then(|header| header.to_str().ok())
        .map(str::to_owned);

    match response.status() {
        StatusCode::NOT_MODIFIED => {
            check.status = if conditional {
                CheckStatus::NotModified
            } else {
                CheckStatus::UnexpectedNotModified
            };
            return Ok(());
        }
        StatusCode::OK => {}
        _ => {
            check.status = CheckStatus::HttpError;
            return Ok(());
        }
    }
    if response
        .content_length()
        .is_some_and(|bytes| bytes > source.max_download_bytes)
    {
        check.status = CheckStatus::ResponseTooLarge;
        return Ok(());
    }

    let directory = staged_zip.parent().context("staging directory missing")?;
    tokio::fs::create_dir(directory).await?;
    let mut output = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staged_zip)
        .await?;
    let mut bytes = 0_u64;
    let mut hash = Sha256::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(error) => {
                check.status = if error.is_timeout() {
                    CheckStatus::Timeout
                } else {
                    CheckStatus::DownloadError
                };
                return Ok(());
            }
        };
        bytes = bytes.saturating_add(chunk.len() as u64);
        if bytes > source.max_download_bytes {
            check.status = CheckStatus::ResponseTooLarge;
            return Ok(());
        }
        output.write_all(&chunk).await?;
        hash.update(&chunk);
    }
    output.sync_all().await?;
    check.response_bytes = Some(bytes);
    check.response_sha256 = Some(hex::encode(hash.finalize()));
    Ok(())
}

fn commit_check(
    paths: &AgencyPaths,
    check: &mut Check,
    current: &mut Option<CurrentVersion>,
    max_expanded: u64,
) -> Result<()> {
    if check.status == CheckStatus::NotModified {
        let previous = current
            .as_mut()
            .context("304 has no previous static version")?;
        if let Some(etag) = &check.etag {
            previous.etag = Some(etag.clone());
        }
        if let Some(last_modified) = &check.last_modified {
            previous.last_modified = Some(last_modified.clone());
        }
        link_version(check, &previous.sha256);
        return Ok(());
    }

    let Some(hash) = check.response_sha256.clone() else {
        return Ok(());
    };
    check.status = if paths.version_is_published(&hash)? {
        CheckStatus::Unchanged
    } else {
        let schedule = match inspect_zip(&paths.staging.join("feed.zip"), max_expanded) {
            Ok(schedule) => schedule,
            Err(_) => {
                check.status = CheckStatus::InvalidZip;
                return Ok(());
            }
        };
        let metadata = Version {
            schema_version: STATIC_SCHEMA_VERSION,
            collector_version: env!("CARGO_PKG_VERSION"),
            config_version: &check.config_version,
            agency_id: &check.agency_id,
            source_url: &check.source_url,
            retrieved_at: check.completed_at,
            sha256: &hash,
            bytes: check
                .response_bytes
                .context("static ZIP byte count missing")?,
            zip_key: format!("static/{}/versions/{hash}/feed.zip", check.agency_id),
            schedule,
        };
        paths.publish_version(&metadata)?;
        CheckStatus::Archived
    };

    link_version(check, &hash);
    *current = Some(CurrentVersion {
        sha256: hash,
        etag: check.etag.clone(),
        last_modified: check.last_modified.clone(),
    });
    Ok(())
}

fn link_version(check: &mut Check, hash: &str) {
    let version_key = format!("static/{}/versions/{hash}", check.agency_id);
    check.version_sha256 = Some(hash.to_owned());
    check.version_zip_key = Some(format!("{version_key}/feed.zip"));
    check.version_metadata_key = Some(format!("{version_key}/metadata.json"));
}

fn finalize_check(
    paths: &AgencyPaths,
    check: &Check,
    request_key: String,
    current: Option<CurrentVersion>,
) -> Result<()> {
    match fs::remove_dir_all(&paths.staging) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%error, agency = %check.agency_id, "cleaning static staging directory failed")
        }
    }

    write_json(&paths.check_path(check), check).context("persist static check")?;
    write_json(
        &paths.state.join("current.json"),
        &State {
            request_key,
            last_checked_at: check.started_at,
            current,
        },
    )
    .context("persist static check state")?;
    fs::remove_file(paths.pending_path())?;
    sync_dir(&paths.state)?;

    if !matches!(
        check.status,
        CheckStatus::Archived | CheckStatus::Unchanged | CheckStatus::NotModified
    ) {
        tracing::warn!(agency = %check.agency_id, status = ?check.status, http_status = ?check.http_status, "static GTFS check failed");
    }
    Ok(())
}

fn create_dir_durable(directory: &Path) -> Result<()> {
    if directory.is_dir() || directory.as_os_str().is_empty() {
        return Ok(());
    }
    let parent = directory.parent().context("directory has no parent")?;
    create_dir_durable(parent)?;
    match fs::create_dir(directory) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => {}
        Err(error) => return Err(error.into()),
    }
    sync_dir(parent)
}

fn sync_dir(directory: &Path) -> Result<()> {
    let directory = if directory.as_os_str().is_empty() {
        Path::new(".")
    } else {
        directory
    };
    File::open(directory)?.sync_all()?;
    Ok(())
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let directory = path.parent().context("JSON path has no parent directory")?;
    create_dir_durable(directory)?;
    let temporary = directory.join(format!("{}.tmp", Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        sync_dir(directory)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

pub(crate) fn open_gtfs_zip(path: &Path) -> Result<ZipArchive<File>> {
    let mut file = File::open(path)?;
    let declared_members = check_zip_directory(&mut file)?;
    let mut archive = ZipArchive::new(file)?;
    ensure!(
        archive.len() == usize::from(declared_members),
        "duplicate ZIP members"
    );
    ensure!(!archive.has_overlapping_files()?, "overlapping ZIP members");
    for required in ["trips.txt", "stop_times.txt"] {
        ensure!(
            archive.index_for_name(required).is_some(),
            "missing {required}"
        );
    }

    Ok(archive)
}

fn inspect_zip(path: &Path, max_expanded: u64) -> Result<ScheduleSummary> {
    let mut archive = open_gtfs_zip(path)?;
    let mut summary = ScheduleSummary {
        members: archive.len(),
        ..ScheduleSummary::default()
    };
    for index in 0..archive.len() {
        let mut member = archive.by_index(index)?;
        ensure!(
            member.enclosed_name().is_some() && !member.is_symlink(),
            "unsafe ZIP member path or type"
        );
        let declared = member.size();
        let max_remaining = max_expanded - summary.uncompressed_bytes;
        ensure!(
            declared <= max_remaining,
            "static ZIP exceeds expanded size limit"
        );
        let expanded = io::copy(
            &mut member.by_ref().take(declared.saturating_add(1)),
            &mut io::sink(),
        )?;
        ensure!(
            expanded == declared,
            "ZIP member length does not match its directory entry"
        );
        summary.uncompressed_bytes += expanded;
    }

    match optional_table(&mut archive, "feed_info.txt", |reader| {
        let rows = reader
            .deserialize::<FeedInfo>()
            .take(MAX_FEED_INFO_ROWS + 1)
            .collect::<csv::Result<Vec<_>>>()?;
        ensure!(rows.len() <= MAX_FEED_INFO_ROWS, "too many feed_info rows");
        Ok(rows)
    }) {
        Ok(Some(rows)) => summary.feed_info = rows,
        Ok(None) => {}
        Err(_) => summary.metadata_issues.push("invalid_feed_info"),
    }

    match optional_table(&mut archive, "calendar.txt", calendar_range) {
        Ok(Some(Some((start, end)))) => extend_range(&mut summary, start, end),
        Ok(_) => {}
        Err(_) => summary.metadata_issues.push("invalid_calendar"),
    }
    match optional_table(&mut archive, "calendar_dates.txt", exception_range) {
        Ok(Some(Some((start, end)))) => extend_range(&mut summary, start, end),
        Ok(_) => {}
        Err(_) => summary.metadata_issues.push("invalid_calendar_dates"),
    }
    if summary.calendar_start_date.is_none() {
        summary
            .metadata_issues
            .push("calendar_coverage_unavailable");
    }
    Ok(summary)
}

/// Bounds the directory before the ZIP reader allocates storage for its declared entries.
fn check_zip_directory(file: &mut File) -> Result<u16> {
    const FOOTER_LEN: usize = 22;
    const MAX_COMMENT_BYTES: usize = u16::MAX as usize;
    let size = file.metadata()?.len();
    let window = size.min((FOOTER_LEN + MAX_COMMENT_BYTES) as u64) as usize;
    let mut tail = vec![0; window];
    file.seek(SeekFrom::End(-(window as i64)))?;
    file.read_exact(&mut tail)?;
    for (offset, footer) in tail.windows(FOOTER_LEN).enumerate().rev() {
        if &footer[..4] != b"PK\x05\x06" {
            continue;
        }
        let read_u16 = |index| u16::from_le_bytes([footer[index], footer[index + 1]]);
        let comment = usize::from(read_u16(20));
        if offset + FOOTER_LEN + comment != tail.len() {
            continue;
        }
        let read_u32 = |index| {
            u32::from_le_bytes([
                footer[index],
                footer[index + 1],
                footer[index + 2],
                footer[index + 3],
            ])
        };
        let entries = read_u16(10);
        let directory_size = read_u32(12);
        let directory_offset = read_u32(16);
        let footer_offset = size - (window - offset) as u64;
        ensure!(
            read_u16(4) == 0
                && read_u16(6) == 0
                && read_u16(8) == entries
                && (1..=MAX_ZIP_ENTRIES).contains(&entries)
                && directory_size <= MAX_CENTRAL_DIRECTORY_BYTES
                && u64::from(directory_offset) + u64::from(directory_size) == footer_offset,
            "static ZIP has an unsupported directory format or exceeds directory limits"
        );
        return Ok(entries);
    }
    anyhow::bail!("invalid ZIP directory footer")
}

fn optional_table<'archive, T>(
    archive: &'archive mut ZipArchive<File>,
    name: &str,
    read: impl FnOnce(&mut csv::Reader<zip::read::ZipFile<'archive, File>>) -> Result<T>,
) -> Result<Option<T>> {
    let Some(index) = archive.index_for_name(name) else {
        return Ok(None);
    };
    let member = archive.by_index(index)?;
    ensure!(
        member.size() <= MAX_METADATA_MEMBER_BYTES,
        "static metadata file exceeds size limit"
    );
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(member);
    read(&mut reader).map(Some)
}

fn calendar_range(reader: &mut csv::Reader<impl Read>) -> Result<Option<(NaiveDate, NaiveDate)>> {
    #[derive(Deserialize)]
    struct CalendarRow {
        start_date: String,
        end_date: String,
    }

    let mut range = None;
    for row in reader.deserialize::<CalendarRow>() {
        let row = row?;
        let start = parse_date(&row.start_date)?;
        let end = parse_date(&row.end_date)?;
        ensure!(start <= end, "calendar date range is inverted");
        add_dates(&mut range, start, end);
    }
    Ok(range)
}

fn exception_range(reader: &mut csv::Reader<impl Read>) -> Result<Option<(NaiveDate, NaiveDate)>> {
    #[derive(Deserialize)]
    struct ExceptionRow {
        date: String,
        exception_type: u8,
    }

    let mut range = None;
    for row in reader.deserialize::<ExceptionRow>() {
        let row = row?;
        ensure!(
            (1..=2).contains(&row.exception_type),
            "invalid calendar exception type"
        );
        let date = parse_date(&row.date)?;
        if row.exception_type == 1 {
            add_dates(&mut range, date, date);
        }
    }
    Ok(range)
}

fn parse_date(value: &str) -> Result<NaiveDate> {
    ensure!(
        value.len() == 8 && value.bytes().all(|byte| byte.is_ascii_digit()),
        "GTFS date must have YYYYMMDD format"
    );
    Ok(NaiveDate::parse_from_str(value, "%Y%m%d")?)
}

fn add_dates(range: &mut Option<(NaiveDate, NaiveDate)>, start: NaiveDate, end: NaiveDate) {
    let (first, last) = range.get_or_insert((start, end));
    *first = (*first).min(start);
    *last = (*last).max(end);
}

fn extend_range(summary: &mut ScheduleSummary, start: NaiveDate, end: NaiveDate) {
    let mut range = summary.calendar_start_date.zip(summary.calendar_end_date);
    add_dates(&mut range, start, end);
    if let Some((start, end)) = range {
        summary.calendar_start_date = Some(start);
        summary.calendar_end_date = Some(end);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use zip::ZipWriter;
    use zip::write::SimpleFileOptions;

    use super::*;

    fn schedule_zip() -> Vec<u8> {
        schedule_zip_with_comment("")
    }

    fn schedule_zip_with_comment(comment: &str) -> Vec<u8> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        writer.set_comment(comment).unwrap();
        let tables = [
            (
                "trips.txt",
                "route_id,service_id,trip_id\nr,s,t\nr,weekday,weekday-trip\n",
            ),
            (
                "stop_times.txt",
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nt,08:00:00,08:00:00,stop-1,1\n",
            ),
            (
                "calendar.txt",
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\ns,1,1,1,1,1,1,1,20260101,20260131\nweekday,1,1,1,1,1,0,0,20260101,20260131\n",
            ),
            (
                "calendar_dates.txt",
                "service_id,date,exception_type\ns,20251231,2\ns,20260102,2\ns,20260201,1\n",
            ),
            (
                "feed_info.txt",
                "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\nExample Transit,https://example.invalid,en,January\n",
            ),
        ];
        for (name, data) in tables {
            writer
                .start_file(
                    name,
                    SimpleFileOptions::default()
                        .compression_method(zip::CompressionMethod::Deflated),
                )
                .unwrap();
            writer.write_all(data.as_bytes()).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    fn loopback_clients() -> Clients {
        Clients {
            public: Client::builder().no_proxy().build().unwrap(),
            authenticated: Client::builder().no_proxy().build().unwrap(),
            history: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        }
    }

    #[tokio::test]
    async fn configured_backfill_retries_invalid_body_and_skips_completed_snapshot() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let historical_zip = schedule_zip_with_comment("historical");
            let historical_hash = sha256(&historical_zip);
            let live_zip = schedule_zip();
            let live_hash = sha256(&live_zip);
            let server = tokio::spawn(async move {
                for (path, body) in [
                    ("/history", b"wrong zip".as_slice()),
                    ("/live", live_zip.as_slice()),
                    ("/history", historical_zip.as_slice()),
                    ("/live", live_zip.as_slice()),
                    ("/live", live_zip.as_slice()),
                ] {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                    assert!(request.starts_with(&format!("get {path} ")));
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                }
            });
            let data = tempfile::tempdir()?;
            let mut config = Config::from_toml(include_str!("../config/feeds.toml"))?;
            for agency in &mut config.agencies {
                agency.enabled = agency.id == "cta";
                if agency.enabled {
                    agency.static_gtfs.url = format!("http://{address}/live");
                    agency.static_gtfs.backfill = vec![crate::config::StaticBackfill {
                        url: format!("http://{address}/history"),
                        retrieved_at: "2025-12-01T12:00:00Z".parse()?,
                        sha256: historical_hash.clone(),
                    }];
                }
            }
            let history_staged = Notify::new();
            let fetch = || async {
                fetch_batch(
                    &config,
                    data.path(),
                    &loopback_clients(),
                    true,
                    &CancellationToken::new(),
                    &history_staged,
                )
                .await
            };
            let versions = data.path().join("outbox/static/cta/versions");
            fetch().await?;
            assert!(versions.join(&live_hash).join("feed.zip").is_file());
            assert!(!versions.join(&historical_hash).exists());
            fetch().await?;
            history_staged.notified().await;
            let imports = versions.join(&historical_hash).join("imports");
            assert_eq!(fs::read_dir(&imports)?.count(), 1);
            fetch().await?;
            assert_eq!(fs::read_dir(imports)?.count(), 1);
            server.await?;
            anyhow::Ok(())
        })
        .await?
    }

    #[test]
    fn static_zip_records_calendar_and_feed_info_with_expansion_limit() {
        let data = tempfile::tempdir().unwrap();
        let zip = data.path().join("feed.zip");
        fs::write(&zip, schedule_zip()).unwrap();

        let summary = inspect_zip(&zip, 10_000).unwrap();
        assert_eq!(summary.members, 5);
        assert_eq!(
            summary.calendar_start_date,
            NaiveDate::from_ymd_opt(2026, 1, 1)
        );
        assert_eq!(
            summary.calendar_end_date,
            NaiveDate::from_ymd_opt(2026, 2, 1)
        );
        assert_eq!(
            summary.feed_info[0].feed_version.as_deref(),
            Some("January")
        );
        assert!(summary.metadata_issues.is_empty());
        assert!(inspect_zip(&zip, 128).is_err());
    }

    #[test]
    fn schedule_lookup_matches_trip_calendar_exceptions_and_stop_references() {
        let data = tempfile::tempdir().unwrap();
        let zip = data.path().join("feed.zip");
        fs::write(&zip, schedule_zip()).unwrap();

        let added = lookup_schedule(
            &zip,
            NaiveDate::from_ymd_opt(2026, 2, 1).unwrap(),
            "t",
            &["stop-1", "missing"],
        )
        .unwrap();
        assert_eq!(added.trip_service, TripService::Active);
        assert_eq!(added.unresolved_stop_ids, ["missing"]);

        let removed =
            lookup_schedule(&zip, NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(), "t", &[]).unwrap();
        assert_eq!(removed.trip_service, TripService::Inactive);

        let missing = lookup_schedule(
            &zip,
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            "missing",
            &["stop-1"],
        )
        .unwrap();
        assert_eq!(missing.trip_service, TripService::TripMissing);
        assert_eq!(missing.unresolved_stop_ids, ["stop-1"]);
    }

    #[test]
    fn static_check_recovery_records_one_interrupted_attempt() {
        let data = tempfile::tempdir().unwrap();
        let config = Config::from_toml(include_str!("../config/feeds.toml")).unwrap();
        let agency = config.active_agencies().next().unwrap();
        let paths = AgencyPaths::prepare(data.path(), &agency.id)
            .unwrap()
            .unwrap();
        let check = Check::new(agency, &config.version, Utc::now());
        write_json(&paths.pending_path(), &check).unwrap();
        let completed = paths.check_path(&check);
        drop(paths);

        for _ in 0..2 {
            AgencyPaths::prepare(data.path(), &agency.id)
                .unwrap()
                .unwrap();
        }
        let recovered: Check = serde_json::from_reader(File::open(&completed).unwrap()).unwrap();
        assert_eq!(recovered.check_id, check.check_id);
        assert_eq!(recovered.status, CheckStatus::Interrupted);
        assert_eq!(
            fs::read_dir(completed.parent().unwrap()).unwrap().count(),
            1
        );
    }

    #[test]
    fn historical_import_verifies_the_hash_and_stages_one_version() -> Result<()> {
        let data = tempfile::tempdir()?;
        let config = Config::from_toml(include_str!("../config/feeds.toml"))?;
        let payload = schedule_zip();
        let hash = sha256(&payload);
        let zip = data.path().join("historic.zip");
        fs::write(&zip, &payload)?;
        let retrieved_at = "2025-12-01T14:06:19Z".parse::<DateTime<Utc>>()?;
        let url = "https://example.test/historical.zip";

        let invalid = import_static(
            &config,
            data.path(),
            "cta",
            url,
            retrieved_at,
            &zip,
            Some("wrong sha256"),
        );
        assert!(
            invalid
                .unwrap_err()
                .to_string()
                .contains("SHA-256 mismatch")
        );
        assert!(!data.path().join("outbox").exists());

        let imported = import_static(
            &config,
            data.path(),
            "cta",
            url,
            retrieved_at,
            &zip,
            Some(&hash),
        )?;
        assert!(imported.archived);
        let outbox = data.path().join("outbox");
        let directory = outbox.join(format!("static/cta/versions/{hash}"));
        assert_eq!(fs::read(directory.join("feed.zip"))?, payload);
        let version: serde_json::Value =
            serde_json::from_reader(File::open(directory.join("metadata.json"))?)?;
        assert_eq!(version["retrieved_at"], serde_json::to_value(retrieved_at)?);
        assert_eq!(
            version["source_url"],
            "https://www.transitchicago.com/downloads/sch_data/google_transit.zip"
        );
        let path = outbox.join(&imported.receipt_key);
        let receipt = fs::read(&path)?;
        let again = import_static(&config, data.path(), "cta", url, retrieved_at, &zip, None)?;
        assert!(!again.archived);
        assert_eq!(again.receipt_key, imported.receipt_key);
        assert_eq!(fs::read(path)?, receipt);
        assert!(!data.path().join("static-state/cta/current.json").exists());
        Ok(())
    }

    #[tokio::test]
    async fn static_archival_reuses_identical_bodies_and_records_304_and_failure() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let payload = schedule_zip();
            let hash = sha256(&payload);
            let server = tokio::spawn(async move {
                for (index, status) in [
                    "200 OK",
                    "304 Not Modified",
                    "503 Service Unavailable",
                    "200 OK",
                ]
                .into_iter()
                .enumerate()
                {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                    assert_eq!(request.contains("if-none-match: \"v1\""), index > 0);
                    let body = if status == "200 OK" { payload.as_slice() } else { b"" };
                    let headers = format!(
                        "HTTP/1.1 {status}\r\nConnection: close\r\nETag: \"v1\"\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    socket.write_all(headers.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                }
            });

            let data = tempfile::tempdir().unwrap();
            let mut config = Config::from_toml(include_str!("../config/feeds.toml")).unwrap();
            for agency in &mut config.agencies {
                agency.enabled = agency.id == "mbta";
                if agency.enabled {
                    agency.static_gtfs.url = format!("http://{address}/static");
                }
            }
            let clients = loopback_clients();
            let history_staged = Notify::new();
            for _ in 0..4 {
                fetch_batch(
                    &config,
                    data.path(),
                    &clients,
                    true,
                    &CancellationToken::new(),
                    &history_staged,
                )
                .await
                .unwrap();
            }
            server.await.unwrap();

            let agency = data.path().join("outbox/static/mbta");
            let versions = agency.join("versions");
            assert_eq!(fs::read_dir(&versions).unwrap().count(), 1);
            assert_eq!(
                sha256(&fs::read(versions.join(&hash).join("feed.zip")).unwrap()),
                hash
            );
            let checks: Vec<serde_json::Value> = fs::read_dir(agency.join("checks"))
                .unwrap()
                .map(|file| serde_json::from_slice(&fs::read(file.unwrap().path()).unwrap()).unwrap())
                .collect();
            assert_eq!(checks.len(), 4);
            for status in ["archived", "not_modified", "unchanged", "http_error"] {
                let check = checks.iter().find(|check| check["status"] == status).unwrap();
                if status == "http_error" {
                    assert_eq!(check["http_status"], 503);
                    assert!(check["version_sha256"].is_null());
                } else {
                    assert_eq!(check["version_sha256"], hash);
                }
            }
        })
        .await
        .unwrap();
    }
}
