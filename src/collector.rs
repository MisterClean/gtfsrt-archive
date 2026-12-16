mod priority;

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, ensure};
use chrono::Utc;
use flate2::read::{MultiGzDecoder, ZlibDecoder};
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, ETAG, HeaderMap, HeaderName, HeaderValue,
    IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, RETRY_AFTER,
};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{Instant, sleep, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::{CollectorConfig, Config, publisher_client, redirect_policy};
use crate::journal::{Journal, create_directory};
use crate::model::{Capture, SCHEMA_VERSION, inspect_feed, sha256};
use crate::poll_pressure::Signal;
use priority::{Queue, Work};

const MAX_START_DELAY_MS: i64 = 5_000;
const PRESSURE_AFTER_MS: i64 = 750;
const MAX_BACKOFF_MS: i64 = 15 * 60_000;
const RATE_LIMIT_BACKOFF_MS: i64 = 60_000;
const GAP_BATCH_SIZE: usize = 512;
const RECOVERY_BATCH_SIZE: usize = 64;
const RECOVERY_BATCH_MARGIN_BYTES: u64 = 256 * 1024;
const MIN_JOURNAL_RESERVE_BYTES: u64 = 64 * 1024 * 1024;

type SharedJournal = Arc<CollectorJournal>;

struct CollectorJournal {
    journal: Mutex<Journal>,
    queue: Queue,
    pressure: Signal,
    _lock: File,
}

pub async fn collect(
    config: Config,
    data_dir: PathBuf,
    cancellation: CancellationToken,
) -> Result<()> {
    let boot_at = now_ms();
    let cancellation = cancellation.child_token();
    let journal = spawn_blocking(move || -> Result<_> {
        create_directory(&data_dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(data_dir.join("collector.lock"))
            .context("open collector lock")?;
        fs2::FileExt::try_lock_exclusive(&lock).context("lock archive for exclusive collection")?;
        let mut journal = Journal::open(&data_dir).context("open collector journal at startup")?;
        journal
            .recover_spool()
            .context("recover collector payload spool")?;
        journal
            .recover_pending(boot_at)
            .context("recover collector pending attempts")?;
        Ok(Arc::new(CollectorJournal {
            journal: Mutex::new(journal),
            queue: Queue::default(),
            pressure: Signal::new(&data_dir),
            _lock: lock,
        }))
    })
    .await
    .context("join collector startup")??;

    let standard_client = client(&config.collector, redirect_policy(Vec::new()))?;
    let query_auth_client = client(&config.collector, reqwest::redirect::Policy::none())?;
    let max_response_bytes = usize::try_from(config.collector.max_response_bytes)?;
    let global = Arc::new(Semaphore::new(config.collector.max_concurrent_requests));
    let mut hosts = HashMap::new();
    let mut endpoints = Vec::new();
    let version: Arc<str> = Arc::from(config.version.as_str());
    for (agency, feed) in config.active_feeds() {
        let url =
            Url::parse(&feed.url).with_context(|| format!("parse URL for feed {}", feed.id))?;
        let hostname = url.host_str().context("feed URL has no hostname")?;
        let host = hosts
            .entry(hostname.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(config.collector.max_requests_per_host)));
        let request_url = match feed.request_url(url) {
            Ok(url) => url,
            Err(error) => {
                tracing::warn!(feed = %feed.id, %error, "skipping feed without query credentials");
                continue;
            }
        };
        let mut headers = feed.request_headers()?;
        headers
            .entry(ACCEPT_ENCODING)
            .or_insert(HeaderValue::from_static("gzip, deflate, br, zstd"));
        let interval_ms = i64::try_from(feed.interval_seconds)?
            .checked_mul(1_000)
            .context("feed schedule interval exceeds supported range")?;
        ensure!(interval_ms > 0, "feed interval must be positive");
        let endpoint = Endpoint {
            agency_id: agency.id.clone(),
            feed_id: feed.id.clone(),
            offset_ms: stable_offset(&feed.id, interval_ms),
            interval_ms,
            config_version: Arc::clone(&version),
            url: request_url,
            headers,
            conditional: feed.conditional,
            host: Arc::clone(host),
        };
        let client = if feed.query_from_env.is_empty() {
            &standard_client
        } else {
            // Keep query credentials on the configured request, even on same-origin redirects.
            &query_auth_client
        };
        endpoints.push((endpoint, client.clone()));
    }

    let max_in_flight = endpoints
        .len()
        .min(config.collector.max_concurrent_requests);
    let spool_capacity = with_journal(&journal, |journal| journal.spool_capacity()).await?;
    let minimum_free_bytes = minimum_spool_space(spool_capacity, max_response_bytes, max_in_flight);
    let mut tasks = JoinSet::new();
    tasks.spawn(run_recovery(
        Arc::clone(&journal),
        cancellation.clone(),
        minimum_free_bytes,
    ));
    for (endpoint, client) in endpoints {
        let runtime = Runtime {
            boot_at,
            client,
            global: Arc::clone(&global),
            journal: Arc::clone(&journal),
            cancellation: cancellation.clone(),
            max_response_bytes,
            minimum_free_bytes,
        };
        tasks.spawn(async move {
            let result = run_endpoint(&endpoint, &runtime).await;
            result.with_context(|| format!("collect feed {}", endpoint.feed_id))
        });
    }

    let mut failure = None;
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result
            .context("join collector endpoint")
            .and_then(|value| value)
        {
            if failure.is_none() {
                failure = Some(error);
            }
            cancellation.cancel();
        }
    }
    failure.map_or(Ok(()), Err)
}

fn minimum_spool_space(capacity: u64, max_response_bytes: usize, max_in_flight: usize) -> u64 {
    let journal_reserve = (capacity / 100).max(MIN_JOURNAL_RESERVE_BYTES);
    // Reserve room for every outstanding response, including incompressible payloads.
    let max_blob =
        (zstd::zstd_safe::compress_bound(max_response_bytes) as u64).saturating_add(4096);
    journal_reserve.saturating_add(max_blob.saturating_mul(max_in_flight as u64))
}

fn client(config: &CollectorConfig, redirects: reqwest::redirect::Policy) -> Result<Client> {
    publisher_client()
        .connect_timeout(Duration::from_secs(config.connect_timeout_seconds))
        .timeout(Duration::from_secs(config.request_timeout_seconds))
        .user_agent(&config.user_agent)
        // The origin's hostname owns the request permit and any configured credentials.
        .redirect(redirects)
        .retry(reqwest::retry::never())
        .no_gzip()
        .no_deflate()
        .no_brotli()
        .no_zstd()
        .build()
        .context("build collector HTTP client")
}

#[derive(Clone)]
struct Endpoint {
    agency_id: String,
    feed_id: String,
    config_version: Arc<str>,
    url: Url,
    headers: HeaderMap,
    conditional: bool,
    offset_ms: i64,
    interval_ms: i64,
    host: Arc<Semaphore>,
}

struct Runtime {
    boot_at: i64,
    client: Client,
    global: Arc<Semaphore>,
    journal: SharedJournal,
    cancellation: CancellationToken,
    max_response_bytes: usize,
    minimum_free_bytes: u64,
}

#[derive(Default, Deserialize, Serialize)]
struct Progress {
    #[serde(flatten)]
    requests: RequestProgress,
    snapshot: Option<ConditionalSnapshot>,
    last_valid: Option<ObservationHealth>,
}

/// Durable request history. Flattened in collector progress to preserve existing journals.
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct RequestProgress {
    consecutive_failures: u32,
    retry_at: Option<i64>,
}

/// Request eligibility derived from the last committed attempt, not process
/// liveness or publisher freshness. A ready feed may never have been observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RequestState {
    Ready,
    Backoff { until_ms: i64 },
    Retrying,
}

impl RequestProgress {
    /// Evaluate against a scheduled slot for collection, or the observation time
    /// for status. The first slot at the retry deadline is eligible again.
    pub fn state_at(&self, at_ms: i64) -> RequestState {
        if let Some(until_ms) = self.retry_at.filter(|retry_at| at_ms < *retry_at) {
            RequestState::Backoff { until_ms }
        } else if self.consecutive_failures > 0 {
            RequestState::Retrying
        } else {
            RequestState::Ready
        }
    }
}

#[derive(Deserialize, Serialize)]
struct ObservationHealth {
    scheduled_at: i64,
    completed_at: i64,
    feed_timestamp: Option<u64>,
    entity_count: Option<u64>,
    vehicle_timestamps: Option<VehicleTimestamps>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct VehicleTimestamps {
    oldest: u64,
    newest: u64,
    count: u64,
}

fn record_feed_summary(capture: &mut Capture, bytes: &[u8]) -> Result<Option<VehicleTimestamps>> {
    let mut timestamps = None;
    let (header, count) = inspect_feed(bytes, |entity| {
        if let Some(time) = entity
            .vehicle
            .as_ref()
            .and_then(|vehicle| vehicle.timestamp)
        {
            let values = timestamps.get_or_insert(VehicleTimestamps {
                oldest: time,
                newest: time,
                count: 0,
            });
            values.oldest = values.oldest.min(time);
            values.newest = values.newest.max(time);
            values.count += 1;
        }
    })?;
    capture.feed_timestamp = header.timestamp;
    capture.gtfs_rt_version = header.gtfs_realtime_version;
    capture.incrementality = header.incrementality.map(|value| value.value());
    capture.entity_count = Some(count);
    Ok(timestamps)
}

#[derive(Deserialize, Serialize)]
struct ConditionalSnapshot {
    config_version: String,
    etag: Option<String>,
    last_modified: Option<String>,
    feed_timestamp: Option<u64>,
    gtfs_rt_version: Option<String>,
    incrementality: Option<i32>,
    payload_length: u64,
    payload_sha256: String,
    entity_count: Option<u64>,
}

impl ConditionalSnapshot {
    fn from_capture(capture: &Capture) -> Result<Self> {
        Ok(Self {
            config_version: capture.config_version.clone(),
            etag: capture.etag.clone(),
            last_modified: capture.last_modified.clone(),
            feed_timestamp: capture.feed_timestamp,
            gtfs_rt_version: capture.gtfs_rt_version.clone(),
            incrementality: capture.incrementality,
            payload_length: capture
                .payload_length
                .context("valid capture has no payload length")?,
            payload_sha256: capture
                .payload_sha256
                .clone()
                .context("valid capture has no payload hash")?,
            entity_count: capture.entity_count,
        })
    }

    fn mark_unchanged(&self, capture: &mut Capture) {
        capture.outcome = "unchanged".to_owned();
        capture.validation_status = "valid".to_owned();
        capture.feed_timestamp = self.feed_timestamp;
        capture.gtfs_rt_version.clone_from(&self.gtfs_rt_version);
        capture.incrementality = self.incrementality;
        capture.payload_length = Some(self.payload_length);
        capture.payload_sha256 = Some(self.payload_sha256.clone());
        capture.entity_count = self.entity_count;
    }

    fn request_validator(&self, headers: &mut HeaderMap) -> bool {
        for (name, value) in [
            (IF_NONE_MATCH, &self.etag),
            (IF_MODIFIED_SINCE, &self.last_modified),
        ] {
            if let Some(value) = value.as_deref().filter(|value| value.is_ascii())
                && let Ok(header) = HeaderValue::from_str(value)
            {
                headers.insert(name, header);
            }
        }
        headers.contains_key(IF_NONE_MATCH) || headers.contains_key(IF_MODIFIED_SINCE)
    }
}

impl Endpoint {
    fn pending_capture(&self, slot: i64) -> Capture {
        pending_capture(&self.agency_id, &self.feed_id, &self.config_version, slot)
    }

    fn gap(&self, slot: i64, category: &str) -> Capture {
        let mut capture = self.pending_capture(slot);
        mark_gap(&mut capture, category);
        capture
    }

    fn first_slot_at_or_after(&self, time: i64) -> i64 {
        time.saturating_add(
            (self.offset_ms - time.rem_euclid(self.interval_ms)).rem_euclid(self.interval_ms),
        )
    }

    fn max_delay_ms(&self) -> i64 {
        MAX_START_DELAY_MS.min(self.interval_ms - 1)
    }
}

fn pending_capture(agency: &str, feed: &str, version: &str, slot: i64) -> Capture {
    Capture {
        attempt_id: Uuid::new_v4().to_string(),
        agency_id: agency.to_owned(),
        feed_id: feed.to_owned(),
        config_version: version.to_owned(),
        scheduled_at: slot,
        started_at: None,
        completed_at: now_ms(),
        outcome: "failed".to_owned(),
        http_status: None,
        error_category: None,
        validation_status: "not_attempted".to_owned(),
        feed_timestamp: None,
        gtfs_rt_version: None,
        incrementality: None,
        etag: None,
        last_modified: None,
        content_type: None,
        content_encoding: None,
        payload_length: None,
        payload_sha256: None,
        entity_count: None,
        collector_version: env!("CARGO_PKG_VERSION").to_owned(),
        schema_version: SCHEMA_VERSION,
    }
}

fn mark_gap(capture: &mut Capture, category: &str) {
    capture.completed_at = now_ms();
    capture.outcome = "skipped".to_owned();
    capture.error_category = Some(category.to_owned());
}

async fn run_endpoint(endpoint: &Endpoint, runtime: &Runtime) -> Result<()> {
    let origin_key = format!("collector.origin.{}", endpoint.feed_id);
    let progress_key = format!("collector.progress.{}", endpoint.feed_id);
    let (mut slot, mut progress) = with_journal(&runtime.journal, {
        let endpoint = endpoint.clone();
        let boot_at = runtime.boot_at;
        let progress_key = progress_key.clone();
        move |journal| {
            let last = journal.last_scheduled(&endpoint.feed_id)?;
            let origin = match journal.get_state(&origin_key)? {
                Some(value) => value.parse().context("invalid collector schedule origin")?,
                None => {
                    journal.set_state(&origin_key, &boot_at.to_string())?;
                    boot_at
                }
            };
            let progress = match journal.get_state(&progress_key)? {
                Some(record) => {
                    serde_json::from_str(&record).context("invalid collector progress")?
                }
                None => Progress::default(),
            };
            let first_live = plan_recovery(journal, &endpoint, last, origin, boot_at)?;
            Ok((first_live, progress))
        }
    })
    .await?;
    if progress
        .snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.config_version != *endpoint.config_version)
        || !endpoint.conditional
    {
        progress.snapshot = None;
    }
    loop {
        if runtime.cancellation.is_cancelled() {
            return Ok(());
        }
        let now = now_ms();
        let (gap_batch, next) = due_gaps(endpoint, &progress, slot, now);
        if !gap_batch.is_empty() {
            if gap_batch
                .iter()
                .any(|gap| gap.error_category.as_deref() == Some("scheduler_delay"))
            {
                runtime.journal.pressure.notify();
            }
            with_journal(&runtime.journal, move |journal| {
                journal.commit_gaps(&gap_batch, None)
            })
            .await?;
            slot = next;
            continue;
        }
        if now < slot {
            let wait = Duration::from_millis((slot - now).min(1_000) as u64);
            tokio::select! {
                _ = runtime.cancellation.cancelled() => return Ok(()),
                _ = sleep(wait) => continue,
            }
        }

        let deadline_ms = slot.saturating_add(endpoint.max_delay_ms());
        let permits = acquire_permits(endpoint, runtime, deadline_ms);
        if let Some((host, _global)) =
            watch_poll_start(&runtime.journal.pressure, slot, permits).await?
        {
            // Keep a global permit through validation and commit to bound resident payload bytes.
            poll_slot(
                endpoint,
                runtime,
                &mut progress,
                &progress_key,
                slot,
                deadline_ms,
                host,
            )
            .await?;
        } else if runtime.cancellation.is_cancelled() {
            return Ok(());
        } else {
            runtime.journal.pressure.notify();
            let capture = endpoint.gap(slot, "scheduler_delay");
            with_journal(&runtime.journal, move |journal| {
                journal.commit(&capture, None)
            })
            .await?;
        }
        slot = next_slot(endpoint, slot)?;
    }
}

// Keep the same position in the permit and journal queues. Cancelling or
// retrying a blocking SQLite insert could leave an unaccounted reservation.
async fn watch_poll_start<T>(signal: &Signal, slot: i64, operation: impl Future<Output = T>) -> T {
    tokio::pin!(operation);
    let threshold = slot.saturating_add(PRESSURE_AFTER_MS);
    let mut wait = Duration::from_millis(threshold.saturating_sub(now_ms()).max(0) as u64);
    loop {
        if let Ok(result) = tokio::time::timeout(wait, &mut operation).await {
            if now_ms() >= threshold {
                signal.notify();
            }
            return result;
        }
        signal.notify();
        wait = Duration::from_secs(1);
    }
}

async fn poll_slot(
    endpoint: &Endpoint,
    runtime: &Runtime,
    progress: &mut Progress,
    progress_key: &str,
    slot: i64,
    deadline_ms: i64,
    host: OwnedSemaphorePermit,
) -> Result<()> {
    let mut capture = endpoint.pending_capture(slot);
    let reservation = capture.clone();
    let minimum_free_bytes = runtime.minimum_free_bytes;
    let reserve = journal_operation(&runtime.journal, Work::Reserve, move |journal| {
        reserve_slot(journal, reservation, minimum_free_bytes)
    });
    let reserved = watch_poll_start(&runtime.journal.pressure, slot, reserve).await?;
    if !reserved {
        return Ok(());
    }
    let category = if runtime.cancellation.is_cancelled() {
        Some("shutdown")
    } else if now_ms() > deadline_ms {
        Some("scheduler_delay")
    } else {
        None
    };
    if let Some(category) = category {
        drop(host);
        mark_gap(&mut capture, category);
        return with_journal(&runtime.journal, move |journal| {
            journal.commit(&capture, None)
        })
        .await;
    }

    let response = fetch(endpoint, runtime, &mut capture, progress.snapshot.as_ref()).await;
    drop(host);

    let (capture, payload, timestamps) = match response.body {
        Some(body) => {
            let max_bytes = runtime.max_response_bytes;
            spawn_blocking(move || {
                let (body, timestamps) = validate_body(&mut capture, body, max_bytes);
                (capture, Some(body), timestamps)
            })
            .await?
        }
        None => (capture, None, None),
    };
    update_progress(endpoint, &capture, response.retry_at, timestamps, progress)?;
    let state = serde_json::to_string(progress)?;
    let key = progress_key.to_owned();
    with_journal(&runtime.journal, move |journal| {
        journal.commit_with_state(&capture, payload.as_deref(), Some((&key, &state)))
    })
    .await
}

fn reserve_slot(
    journal: &mut Journal,
    mut capture: Capture,
    minimum_free_bytes: u64,
) -> Result<bool> {
    if journal.spool_available()? < minimum_free_bytes {
        mark_gap(&mut capture, "disk_pressure");
        journal.commit(&capture, None)?;
        return Ok(false);
    }
    journal.reserve_attempt(&capture)?;
    Ok(true)
}

fn next_slot(endpoint: &Endpoint, slot: i64) -> Result<i64> {
    slot.checked_add(endpoint.interval_ms)
        .context("feed schedule exceeds supported range")
}

#[derive(Deserialize, Serialize)]
struct RecoveryRange {
    agency_id: String,
    feed_id: String,
    config_version: String,
    interval_ms: i64,
    next_at: i64,
    end_at: i64,
}

fn decode_recovery(encoded: &str) -> Result<VecDeque<RecoveryRange>> {
    let ranges: VecDeque<RecoveryRange> =
        serde_json::from_str(encoded).context("decode outstanding offline slots")?;
    ensure!(
        ranges
            .iter()
            .all(|range| range.interval_ms > 0 && range.next_at < range.end_at),
        "invalid offline recovery range"
    );
    Ok(ranges)
}

fn plan_recovery(
    journal: &Journal,
    endpoint: &Endpoint,
    last: Option<i64>,
    origin: i64,
    boot_at: i64,
) -> Result<i64> {
    let key = format!("collector.recovery.{}", endpoint.feed_id);
    let mut ranges = match journal.get_state(&key)? {
        Some(encoded) => decode_recovery(&encoded)?,
        None => VecDeque::new(),
    };
    let last_slot_end = last.map_or(origin, |time| time.saturating_add(1));
    let planned_until = ranges
        .back()
        .map_or(last_slot_end, |range| range.end_at.max(last_slot_end));
    let first_unaccounted = endpoint.first_slot_at_or_after(planned_until);
    if first_unaccounted < boot_at {
        if let Some(previous) = ranges.back_mut().filter(|range| {
            range.interval_ms == endpoint.interval_ms
                && range.agency_id == endpoint.agency_id
                && range.config_version == *endpoint.config_version
                && endpoint.first_slot_at_or_after(range.end_at) == first_unaccounted
        }) {
            previous.end_at = boot_at;
        } else {
            ranges.push_back(RecoveryRange {
                agency_id: endpoint.agency_id.clone(),
                feed_id: endpoint.feed_id.clone(),
                config_version: endpoint.config_version.to_string(),
                interval_ms: endpoint.interval_ms,
                next_at: first_unaccounted,
                end_at: boot_at,
            });
        }
        // Persist the historical interval before a live capture can advance
        // this feed's schedule watermark beyond those slots.
        journal.set_state(&key, &serde_json::to_string(&ranges)?)?;
    }
    Ok(endpoint.first_slot_at_or_after(boot_at.max(planned_until)))
}

enum RecoveryStep {
    Idle,
    DiskPressure,
    Committed(String),
}

fn recover_gap_batch(
    journal: &mut Journal,
    after: &str,
    minimum_free: u64,
) -> Result<RecoveryStep> {
    let (key, encoded) = match journal.next_recovery_state(after)? {
        Some(next) => next,
        None if !after.is_empty() => match journal.next_recovery_state("")? {
            Some(first) => first,
            None => return Ok(RecoveryStep::Idle),
        },
        None => return Ok(RecoveryStep::Idle),
    };
    if journal.spool_available()? < minimum_free {
        return Ok(RecoveryStep::DiskPressure);
    }
    let mut ranges = decode_recovery(&encoded)?;
    let range = ranges
        .front_mut()
        .context("missing queued offline interval")?;
    let mut captures = Vec::with_capacity(RECOVERY_BATCH_SIZE);
    while range.next_at < range.end_at && captures.len() < RECOVERY_BATCH_SIZE {
        let mut capture = pending_capture(
            &range.agency_id,
            &range.feed_id,
            &range.config_version,
            range.next_at,
        );
        mark_gap(&mut capture, "offline");
        captures.push(capture);
        range.next_at = range
            .next_at
            .checked_add(range.interval_ms)
            .context("offline schedule overflow")?;
    }
    if range.next_at >= range.end_at {
        ranges.pop_front();
    }
    let encoded = serde_json::to_string(&ranges)?;
    journal.commit_gaps(&captures, Some((&key, &encoded)))?;
    Ok(RecoveryStep::Committed(key))
}

async fn run_recovery(
    journal: SharedJournal,
    cancellation: CancellationToken,
    minimum_free: u64,
) -> Result<()> {
    let mut after = String::new();
    let minimum_free = minimum_free.saturating_add(RECOVERY_BATCH_MARGIN_BYTES);
    while !cancellation.is_cancelled() {
        let cursor = after.clone();
        let step = with_journal(&journal, move |journal| {
            recover_gap_batch(journal, &cursor, minimum_free)
        })
        .await?;
        let delay = match step {
            RecoveryStep::Idle => Duration::from_secs(1),
            RecoveryStep::DiskPressure => Duration::from_secs(5),
            RecoveryStep::Committed(key) => {
                after = key;
                Duration::from_millis(50)
            }
        };
        tokio::select! {
            _ = cancellation.cancelled() => break,
            _ = sleep(delay) => {}
        }
    }
    Ok(())
}

fn due_gaps(
    endpoint: &Endpoint,
    progress: &Progress,
    mut slot: i64,
    now: i64,
) -> (Vec<Capture>, i64) {
    let mut captures = Vec::new();
    while slot <= now && captures.len() < GAP_BATCH_SIZE {
        let category = if matches!(
            progress.requests.state_at(slot),
            RequestState::Backoff { .. }
        ) {
            "backoff"
        } else if now > slot.saturating_add(endpoint.max_delay_ms()) {
            "scheduler_delay"
        } else {
            break;
        };
        captures.push(endpoint.gap(slot, category));
        slot = slot.saturating_add(endpoint.interval_ms);
    }
    (captures, slot)
}

async fn acquire_permits(
    endpoint: &Endpoint,
    runtime: &Runtime,
    deadline_ms: i64,
) -> Result<Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>> {
    let remaining_ms = deadline_ms.saturating_sub(now_ms());
    if remaining_ms < 0 {
        return Ok(None);
    }
    let deadline = Instant::now() + Duration::from_millis(remaining_ms as u64);
    let acquire = async {
        let host = Arc::clone(&endpoint.host).acquire_owned().await?;
        let global = Arc::clone(&runtime.global).acquire_owned().await?;
        Ok::<_, tokio::sync::AcquireError>((host, global))
    };
    tokio::select! {
        biased;
        _ = runtime.cancellation.cancelled() => Ok(None),
        permits = timeout_at(deadline, acquire) => match permits {
            Ok(result) => result.map(Some).context("acquire collector request permit"),
            Err(_) => Ok(None),
        }
    }
}

struct FetchResult {
    body: Option<Vec<u8>>,
    retry_at: Option<i64>,
}

async fn fetch(
    endpoint: &Endpoint,
    runtime: &Runtime,
    capture: &mut Capture,
    snapshot: Option<&ConditionalSnapshot>,
) -> FetchResult {
    let mut headers = endpoint.headers.clone();
    let sent_validator = snapshot.is_some_and(|snapshot| snapshot.request_validator(&mut headers));
    capture.started_at = Some(now_ms());
    let mut result = FetchResult {
        body: None,
        retry_at: None,
    };
    let response = runtime
        .client
        .get(endpoint.url.clone())
        .headers(headers)
        .send()
        .await;
    capture.completed_at = now_ms();
    let mut response = match response {
        Ok(response) => response,
        Err(error) => {
            capture.error_category = Some(request_error_category(&error).to_owned());
            return result;
        }
    };

    let status = response.status();
    let headers = response.headers();
    capture.http_status = Some(status.as_u16());
    capture.etag = header_value(headers, ETAG);
    capture.last_modified = header_value(headers, LAST_MODIFIED);
    capture.content_type = header_value(headers, CONTENT_TYPE);
    capture.content_encoding = joined_header_values(headers, CONTENT_ENCODING);
    result.retry_at = headers
        .get(RETRY_AFTER)
        .and_then(|header| header.to_str().ok())
        .and_then(|value| retry_after(value, capture.completed_at));

    if status == StatusCode::NOT_MODIFIED {
        if let Some(snapshot) = snapshot.filter(|_| sent_validator) {
            snapshot.mark_unchanged(capture);
        } else {
            capture.error_category = Some("unexpected_not_modified".to_owned());
        }
        return result;
    }
    if !status.is_success() {
        capture.error_category = Some("http_status".to_owned());
        return result;
    }

    let body = read_response_body(&mut response, runtime.max_response_bytes).await;
    capture.completed_at = now_ms();
    match body {
        Ok(body) => result.body = Some(body),
        Err(category) => capture.error_category = Some(category.to_owned()),
    }
    result
}

async fn read_response_body(
    response: &mut reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, &'static str> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err("payload_too_large");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| request_error_category(&error))?
    {
        if chunk.len() > limit - body.len() {
            return Err("payload_too_large");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn header_value(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
}

fn joined_header_values(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    let mut values = headers.get_all(name).iter();
    let mut result = String::from_utf8_lossy(values.next()?.as_bytes()).into_owned();
    for value in values {
        result.push_str(", ");
        result.push_str(&String::from_utf8_lossy(value.as_bytes()));
    }
    Some(result)
}

fn request_error_category(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_body() || error.is_decode() {
        "body_read"
    } else if error.is_redirect() {
        "redirect"
    } else {
        "request"
    }
}

fn validate_body(
    capture: &mut Capture,
    wire_body: Vec<u8>,
    limit: usize,
) -> (Vec<u8>, Option<VehicleTimestamps>) {
    let decoded = decode_content(wire_body, capture.content_encoding.as_deref(), limit);
    let mut timestamps = None;
    let body = match decoded {
        Ok(body) if capture.http_status == Some(StatusCode::PARTIAL_CONTENT.as_u16()) => {
            capture.validation_status = "invalid".to_owned();
            capture.error_category = Some("partial_content".to_owned());
            body
        }
        Ok(body) => {
            match record_feed_summary(capture, &body) {
                Ok(vehicle_timestamps) => {
                    capture.outcome = "success".to_owned();
                    capture.validation_status = "valid".to_owned();
                    timestamps = vehicle_timestamps;
                }
                Err(_) => {
                    capture.validation_status = "invalid".to_owned();
                    capture.error_category = Some("invalid_protobuf".to_owned());
                }
            }
            body
        }
        Err(error) => {
            capture.validation_status = "invalid".to_owned();
            capture.error_category = Some(error.category.to_owned());
            error.wire_body
        }
    };
    capture.payload_length = Some(body.len() as u64);
    capture.payload_sha256 = Some(sha256(&body));
    (body, timestamps)
}

struct DecodeError {
    category: &'static str,
    wire_body: Vec<u8>,
}

fn decode_content(
    wire_body: Vec<u8>,
    encoding: Option<&str>,
    limit: usize,
) -> Result<Vec<u8>, DecodeError> {
    let Some(encoding) = encoding else {
        return Ok(wire_body);
    };
    const MAX_CODINGS: usize = 4;
    let codings = encoding.rsplit(',').map(str::trim);
    if codings.clone().take(MAX_CODINGS + 1).count() > MAX_CODINGS {
        return Err(DecodeError {
            category: "invalid_content_encoding",
            wire_body,
        });
    }
    let mut decoded = None;
    let mut work_budget = limit.saturating_mul(2);
    for coding in codings {
        if coding.eq_ignore_ascii_case("identity") {
            continue;
        }
        match decode_layer(
            coding,
            decoded.as_deref().unwrap_or(&wire_body),
            limit.min(work_budget),
        ) {
            Ok(Some(next)) => {
                work_budget -= next.len();
                decoded = Some(next);
            }
            Ok(None) => {
                return Err(DecodeError {
                    category: "payload_too_large",
                    wire_body,
                });
            }
            Err(_) => {
                return Err(DecodeError {
                    category: "invalid_content_encoding",
                    wire_body,
                });
            }
        }
    }
    Ok(decoded.unwrap_or(wire_body))
}

fn decode_layer(coding: &str, body: &[u8], limit: usize) -> io::Result<Option<Vec<u8>>> {
    let decoder: Box<dyn Read> = match coding.to_ascii_lowercase().as_str() {
        "gzip" | "x-gzip" => Box::new(MultiGzDecoder::new(body)),
        "deflate" => Box::new(ZlibDecoder::new(body)),
        "br" => Box::new(brotli::Decompressor::new(body, 8_192)),
        "zstd" => {
            let mut decoder = zstd::stream::read::Decoder::new(body)?;
            decoder.window_log_max(23)?;
            Box::new(decoder)
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported HTTP content coding",
            ));
        }
    };
    let mut result = Vec::new();
    decoder
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut result)?;
    Ok((result.len() <= limit).then_some(result))
}

fn update_progress(
    endpoint: &Endpoint,
    capture: &Capture,
    server_retry_at: Option<i64>,
    timestamps: Option<VehicleTimestamps>,
    progress: &mut Progress,
) -> Result<()> {
    if capture.is_valid() {
        if progress.requests.consecutive_failures >= 3 {
            tracing::info!(feed_id = endpoint.feed_id, "feed recovered");
        }
        progress.requests.consecutive_failures = 0;
        progress.requests.retry_at = None;
        let vehicle_timestamps = if capture.outcome == "unchanged" {
            progress
                .last_valid
                .as_ref()
                .and_then(|last| last.vehicle_timestamps)
        } else {
            timestamps
        };
        progress.last_valid = Some(ObservationHealth {
            scheduled_at: capture.scheduled_at,
            completed_at: capture.completed_at,
            feed_timestamp: capture.feed_timestamp,
            entity_count: capture.entity_count,
            vehicle_timestamps,
        });
        if endpoint.conditional {
            if capture.outcome == "unchanged" {
                if let Some(snapshot) = progress.snapshot.as_mut() {
                    if capture.etag.is_some() {
                        snapshot.etag.clone_from(&capture.etag);
                    }
                    if capture.last_modified.is_some() {
                        snapshot.last_modified.clone_from(&capture.last_modified);
                    }
                }
            } else {
                progress.snapshot = Some(ConditionalSnapshot::from_capture(capture)?);
            }
        }
    } else {
        progress.requests.consecutive_failures =
            progress.requests.consecutive_failures.saturating_add(1);
        if progress.requests.consecutive_failures == 3 {
            tracing::warn!(
                feed_id = endpoint.feed_id,
                status = capture.http_status,
                category = capture.error_category,
                "feed failed three consecutive requests"
            );
        }
        let local_delay = failure_backoff(
            endpoint.interval_ms,
            progress.requests.consecutive_failures,
            capture.http_status == Some(StatusCode::TOO_MANY_REQUESTS.as_u16()),
        );
        let local_retry = local_delay.map(|delay| capture.completed_at.saturating_add(delay));
        progress.requests.retry_at = local_retry.max(server_retry_at);
    }
    Ok(())
}

fn failure_backoff(interval_ms: i64, failures: u32, rate_limited: bool) -> Option<i64> {
    let repeated = (failures >= 3).then(|| {
        let multiplier = 2_i64.pow((failures - 2).min(10));
        interval_ms.saturating_mul(multiplier).min(MAX_BACKOFF_MS)
    });
    let rate_limit = rate_limited.then_some(RATE_LIMIT_BACKOFF_MS);
    repeated.max(rate_limit)
}

fn retry_after(value: &str, completed_at: i64) -> Option<i64> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        let seconds = value.parse::<i64>().unwrap_or(i64::MAX);
        return Some(completed_at.saturating_add(seconds.saturating_mul(1_000)));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    system_time_ms(date)
}

fn system_time_ms(time: SystemTime) -> Option<i64> {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_millis()).ok(),
        Err(error) => i64::try_from(error.duration().as_millis())
            .ok()
            .map(|value| -value),
    }
}

fn stable_offset(feed_id: &str, interval_ms: i64) -> i64 {
    use sha2::{Digest, Sha256};

    let digest = Sha256::digest(feed_id);
    let bytes = std::array::from_fn(|index| digest[index]);
    (u64::from_be_bytes(bytes) % interval_ms as u64) as i64
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

async fn with_journal<T: Send + 'static>(
    journal: &SharedJournal,
    operation: impl FnOnce(&mut Journal) -> Result<T> + Send + 'static,
) -> Result<T> {
    journal_operation(journal, Work::Regular, operation).await
}

async fn journal_operation<T: Send + 'static>(
    journal: &SharedJournal,
    work: Work,
    operation: impl FnOnce(&mut Journal) -> Result<T> + Send + 'static,
) -> Result<T> {
    let journal = Arc::clone(journal);
    let queued = Instant::now();
    spawn_blocking(move || {
        let started;
        let result = {
            let _turn = journal.queue.enter(work);
            let mut journal = journal
                .journal
                .lock()
                .map_err(|_| anyhow!("archive journal lock poisoned"))?;
            started = Instant::now();
            operation(&mut journal)
        };
        if queued.elapsed() >= Duration::from_millis(PRESSURE_AFTER_MS as u64) {
            tracing::warn!(
                ?work,
                queue_ms = (started - queued).as_millis() as u64,
                operation_ms = started.elapsed().as_millis() as u64,
                "slow collector journal operation"
            );
        }
        result
    })
    .await?
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::SocketAddr;
    use std::path::Path;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use protobuf::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    fn endpoint() -> Endpoint {
        Endpoint {
            agency_id: "test-agency".to_owned(),
            feed_id: "test-feed".to_owned(),
            config_version: Arc::from("test"),
            url: Url::parse("http://localhost/test").unwrap(),
            headers: HeaderMap::new(),
            conditional: false,
            offset_ms: 2_500,
            interval_ms: 30_000,
            host: Arc::new(Semaphore::new(1)),
        }
    }

    #[test]
    fn schedule_stays_utc_anchored_and_records_offline_slots() -> Result<()> {
        let endpoint = endpoint();
        let first = endpoint.first_slot_at_or_after(3_000);
        assert_eq!(first, 32_500);
        assert_eq!(endpoint.first_slot_at_or_after(first), first);
        assert_eq!(endpoint.first_slot_at_or_after(0), 2_500);
        let boot = 95_000;
        let dir = tempfile::tempdir()?;
        let mut journal = Journal::open(dir.path())?;
        let next = plan_recovery(&journal, &endpoint, None, 3_000, boot)?;
        assert!(matches!(
            recover_gap_batch(&mut journal, "", 0)?,
            RecoveryStep::Committed(_)
        ));
        let gaps = journal.captures(0, boot)?;
        assert_eq!(
            gaps.iter().map(|gap| gap.scheduled_at).collect::<Vec<_>>(),
            [32_500, 62_500, 92_500]
        );
        assert!(gaps.iter().all(|gap| {
            gap.error_category.as_deref() == Some("offline") && gap.started_at.is_none()
        }));
        assert_eq!(next, 122_500);
        Ok(())
    }

    #[test]
    fn multi_day_recovery_defers_on_disk_pressure_and_keeps_cursor_across_live_restarts()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut journal = Journal::open(dir.path())?;
        let endpoint = endpoint();
        let boot = 7 * 86_400_000;
        let first_live = plan_recovery(&journal, &endpoint, None, 0, boot)?;
        assert_eq!(first_live, boot + 2_500);
        assert!(journal.offline_recovery_pending(0, boot)?);
        assert_eq!(journal.latest_sequence()?, 0);
        journal.commit(&endpoint.gap(first_live, "scheduler_delay"), None)?;

        assert!(matches!(
            recover_gap_batch(&mut journal, "", u64::MAX)?,
            RecoveryStep::DiskPressure
        ));
        assert_eq!(journal.latest_sequence()?, 1);
        assert!(matches!(
            recover_gap_batch(&mut journal, "", 0)?,
            RecoveryStep::Committed(_)
        ));
        assert_eq!(journal.latest_sequence()?, 1 + RECOVERY_BATCH_SIZE as i64);
        drop(journal);

        let mut reopened = Journal::open(dir.path())?;
        let later_boot = boot + 70_000;
        let last = reopened.last_scheduled(&endpoint.feed_id)?;
        assert_eq!(last, Some(first_live));
        let resumed_live = plan_recovery(&reopened, &endpoint, last, 0, later_boot)?;
        assert_eq!(resumed_live, boot + 92_500);
        let key = format!("collector.recovery.{}", endpoint.feed_id);
        let ranges = decode_recovery(
            &reopened
                .get_state(&key)?
                .context("missing durable recovery state")?,
        )?;
        assert_eq!(ranges.len(), 2);
        assert_eq!(
            ranges[0].next_at,
            2_500 + RECOVERY_BATCH_SIZE as i64 * endpoint.interval_ms
        );
        assert_eq!(ranges[0].end_at, boot);
        assert_eq!(ranges[1].next_at, first_live + endpoint.interval_ms);
        assert_eq!(ranges[1].end_at, later_boot);
        assert!(matches!(
            recover_gap_batch(&mut reopened, "", 0)?,
            RecoveryStep::Committed(_)
        ));
        let history = reopened.captures(0, boot)?;
        assert_eq!(history.len(), 2 * RECOVERY_BATCH_SIZE);
        assert!(history.iter().enumerate().all(|(index, capture)| {
            capture.scheduled_at == 2_500 + index as i64 * endpoint.interval_ms
                && capture.started_at.is_none()
                && capture.error_category.as_deref() == Some("offline")
        }));
        assert!(reopened.offline_recovery_pending(0, boot)?);
        assert!(!reopened.offline_recovery_pending(later_boot, later_boot + 1)?);
        Ok(())
    }

    #[test]
    fn low_spool_space_records_gap_without_reserving_an_http_attempt() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let endpoint = endpoint();
        let skipped = endpoint.pending_capture(2_500);
        assert!(!reserve_slot(&mut journal, skipped, u64::MAX)?);
        let gap = &journal.captures_after(0, 1)?[0].1;
        assert_eq!(gap.scheduled_at, 2_500);
        assert_eq!(gap.outcome, "skipped");
        assert_eq!(gap.error_category.as_deref(), Some("disk_pressure"));
        assert_eq!(gap.started_at, None);
        journal.recover_pending(3_000)?;
        assert_eq!(journal.latest_sequence()?, 1);

        let next = endpoint.pending_capture(32_500);
        assert!(reserve_slot(&mut journal, next.clone(), 0)?);
        journal.recover_pending(33_000)?;
        let resumed = &journal.captures_after(1, 1)?[0].1;
        assert_eq!(resumed.attempt_id, next.attempt_id);
        assert_eq!(resumed.error_category.as_deref(), Some("interrupted"));
        Ok(())
    }

    #[test]
    fn spool_reserve_includes_journal_headroom_and_all_inflight_bodies() {
        assert_eq!(
            minimum_spool_space(1_000_000_000, 0, 0),
            MIN_JOURNAL_RESERVE_BYTES
        );
        assert_eq!(minimum_spool_space(10_000_000_000, 0, 0), 100_000_000);
        let payload_limit = 16 * 1024 * 1024;
        assert!(
            minimum_spool_space(10_000_000_000, payload_limit, 12)
                > 100_000_000 + 12 * payload_limit as u64
        );
    }

    #[test]
    fn retry_after_skips_every_due_slot_until_publisher_allows_requests() {
        let endpoint = endpoint();
        let retry_at = retry_after("60", 2_500);
        let progress = Progress {
            requests: RequestProgress {
                retry_at,
                ..RequestProgress::default()
            },
            ..Progress::default()
        };
        let (gaps, next) = due_gaps(&endpoint, &progress, 32_500, 62_500);
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].scheduled_at, 32_500);
        assert_eq!(gaps[0].error_category.as_deref(), Some("backoff"));
        assert_eq!(next, 62_500);
        assert_eq!(
            retry_after("Thu, 01 Jan 1970 00:00:10 GMT", 0),
            Some(10_000)
        );
        assert_eq!(retry_after("invalid", 0), None);
        assert_eq!(failure_backoff(30_000, 1, false), None);
        assert_eq!(failure_backoff(30_000, 1, true), Some(60_000));
        assert_eq!(failure_backoff(30_000, 3, false), Some(60_000));
        assert_eq!(failure_backoff(30_000, 30, false), Some(MAX_BACKOFF_MS));
    }

    #[test]
    fn request_states_follow_failures_deadlines_and_recovery_without_changing_journal_shape()
    -> Result<()> {
        let legacy = serde_json::json!({
            "consecutive_failures": 2,
            "retry_at": null,
            "snapshot": null,
            "last_valid": null
        });
        let mut progress: Progress = serde_json::from_value(legacy.clone())?;
        assert_eq!(serde_json::to_value(&progress)?, legacy);
        assert_eq!(RequestProgress::default().state_at(0), RequestState::Ready);
        assert_eq!(progress.requests.state_at(0), RequestState::Retrying);

        let endpoint = endpoint();
        let failed = endpoint.pending_capture(2_500);
        update_progress(&endpoint, &failed, None, None, &mut progress)?;
        let deadline = failed.completed_at + 60_000;
        assert_eq!(
            progress.requests.state_at(deadline - 1),
            RequestState::Backoff { until_ms: deadline }
        );
        // Expiry permits another attempt; it is not evidence of feed recovery.
        assert_eq!(progress.requests.state_at(deadline), RequestState::Retrying);
        let restored: Progress = serde_json::from_str(&serde_json::to_string(&progress)?)?;
        assert_eq!(
            restored.requests.state_at(deadline - 1),
            progress.requests.state_at(deadline - 1)
        );

        let mut recovered = endpoint.pending_capture(deadline);
        let (_, timestamps) = validate_body(&mut recovered, b"\x0a\x05\x0a\x032.0".to_vec(), 1024);
        update_progress(&endpoint, &recovered, None, timestamps, &mut progress)?;
        assert_eq!(progress.requests.state_at(deadline), RequestState::Ready);
        assert_eq!(progress.requests.retry_at, None);
        assert_eq!(progress.requests.consecutive_failures, 0);
        Ok(())
    }

    #[test]
    fn expired_backoff_still_classifies_historical_slots_before_scheduler_delay() {
        let endpoint = endpoint();
        let progress = Progress {
            requests: RequestProgress {
                consecutive_failures: 3,
                retry_at: Some(62_500),
            },
            ..Progress::default()
        };
        let (gaps, next) = due_gaps(&endpoint, &progress, 32_500, 92_500);
        assert_eq!(gaps.len(), 2);
        assert_eq!(gaps[0].error_category.as_deref(), Some("backoff"));
        assert_eq!(gaps[1].error_category.as_deref(), Some("scheduler_delay"));
        assert_eq!(next, 92_500);
    }

    #[test]
    fn empty_gzip_feed_is_valid_and_original_protobuf_bytes_are_retained() {
        let mut capture = endpoint().pending_capture(2_500);
        capture.content_encoding = Some("gzip".to_owned());
        let feed = [0x0a, 0x05, 0x0a, 0x03, b'2', b'.', b'0', 0x80, 0x08, 0x01];
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&feed).unwrap();
        let (body, timestamps) = validate_body(&mut capture, encoder.finish().unwrap(), 1_024);
        assert_eq!(capture.content_encoding.as_deref(), Some("gzip"));
        assert_eq!(capture.gtfs_rt_version.as_deref(), Some("2.0"));
        assert_eq!(capture.entity_count, Some(0));
        assert_eq!(capture.payload_sha256, Some(sha256(&feed)));
        assert!(capture.is_valid());
        assert_eq!(body, feed);
        assert!(timestamps.is_none());
    }

    #[test]
    fn required_fields_are_validated_and_malformed_bytes_remain_available() {
        let malformed = [0x0a, 0x05, 0x0a, 0x03, b'2', b'.', b'0', 0x12, 0x00];
        let mut capture = endpoint().pending_capture(2_500);
        let (body, _) = validate_body(&mut capture, malformed.to_vec(), 1_024);
        assert_eq!(capture.validation_status, "invalid");
        assert_eq!(capture.error_category.as_deref(), Some("invalid_protobuf"));
        assert_eq!(body, malformed);
    }

    #[test]
    fn oversized_decompressed_body_is_rejected_before_parsing() {
        let mut capture = endpoint().pending_capture(2_500);
        capture.content_encoding = Some("gzip".to_owned());
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&[0; 2_048]).unwrap();
        let wire = encoder.finish().unwrap();
        let (body, _) = validate_body(&mut capture, wire.clone(), 64);
        assert_eq!(capture.error_category.as_deref(), Some("payload_too_large"));
        assert_eq!(body, wire);
    }

    #[test]
    fn conditional_capture_uses_prior_body_when_server_confirms_not_modified() {
        let endpoint = endpoint();
        let feed = [0x0a, 0x05, 0x0a, 0x03, b'2', b'.', b'0'];
        let mut original = endpoint.pending_capture(2_500);
        original.etag = Some("\"test-tag\"".to_owned());
        validate_body(&mut original, feed.to_vec(), 64);
        let snapshot = ConditionalSnapshot::from_capture(&original).unwrap();
        let mut headers = HeaderMap::new();
        assert!(snapshot.request_validator(&mut headers));
        assert_eq!(headers.get(IF_NONE_MATCH).unwrap(), "\"test-tag\"");
        let mut unchanged = endpoint.pending_capture(32_500);
        snapshot.mark_unchanged(&mut unchanged);
        assert_eq!(unchanged.outcome, "unchanged");
        assert!(unchanged.is_valid());
        assert_eq!(unchanged.payload_sha256, Some(sha256(&feed)));
        assert_eq!(unchanged.entity_count, Some(0));
        assert_eq!(unchanged.etag, None);
    }

    #[test]
    fn observation_health_distinguishes_vehicle_age_from_feed_header_age() {
        use crate::proto::gtfs_realtime::{FeedEntity, FeedMessage};

        let mut feed = FeedMessage::new();
        let header = feed.header.mut_or_insert_default();
        header.set_gtfs_realtime_version("2.0".to_owned());
        header.timestamp = Some(300);
        for (index, timestamp) in [Some(100), None, Some(200)].into_iter().enumerate() {
            let mut entity = FeedEntity::new();
            entity.set_id(index.to_string());
            entity.vehicle.mut_or_insert_default().timestamp = timestamp;
            feed.entity.push(entity);
        }
        let endpoint = endpoint();
        let mut capture = endpoint.pending_capture(300_000);
        let (_, timestamps) = validate_body(&mut capture, feed.write_to_bytes().unwrap(), 1_024);
        let mut progress = Progress::default();
        update_progress(&endpoint, &capture, None, timestamps, &mut progress).unwrap();
        let health = progress.last_valid.unwrap();
        assert_eq!(health.feed_timestamp, Some(300));
        assert_eq!(health.entity_count, Some(3));
        let timestamps = health.vehicle_timestamps.unwrap();
        assert_eq!(
            (timestamps.oldest, timestamps.newest, timestamps.count),
            (100, 200, 2)
        );
    }

    #[tokio::test]
    async fn response_body_timeout_is_a_durable_failed_attempt() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let data = tempfile::tempdir()?;
        let (endpoint, runtime) = loopback_runtime(
            data.path(),
            listener.local_addr()?,
            Duration::from_millis(500),
        )?;
        let (release, hold_open) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            read_loopback_request(&mut socket).await?;
            socket.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 64\r\nContent-Type: application/x-protobuf\r\n\r\n\x0a\x05\x0a\x032.0",
            ).await?;
            let _ = hold_open.await;
            Ok::<_, anyhow::Error>(())
        });
        let result = poll_loopback_slot(&endpoint, &runtime).await;
        let _ = release.send(());
        tokio::time::timeout(Duration::from_secs(3), server).await???;

        let (capture, progress) = result?;
        assert!(capture.started_at.is_some());
        assert_eq!(capture.http_status, Some(200));
        assert_eq!(capture.error_category.as_deref(), Some("timeout"));
        assert_eq!(capture.outcome, "failed");
        assert_eq!(capture.validation_status, "not_attempted");
        assert_eq!(capture.payload_sha256, None);
        assert_eq!(progress.requests.consecutive_failures, 1);
        assert!(progress.last_valid.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn rate_limit_response_persists_retry_after_and_skips_the_next_three_slots() -> Result<()>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let data = tempfile::tempdir()?;
        let (endpoint, runtime) =
            loopback_runtime(data.path(), listener.local_addr()?, Duration::from_secs(2))?;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            read_loopback_request(&mut socket).await?;
            socket.write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 95\r\nContent-Length: 7\r\nConnection: close\r\n\r\n\x0a\x05\x0a\x032.0",
            ).await?;
            Ok::<_, anyhow::Error>(())
        });
        let (capture, progress) = poll_loopback_slot(&endpoint, &runtime).await?;
        tokio::time::timeout(Duration::from_secs(3), server).await???;

        assert!(capture.started_at.is_some());
        assert_eq!(capture.http_status, Some(429));
        assert_eq!(capture.outcome, "failed");
        assert_eq!(capture.error_category.as_deref(), Some("http_status"));
        assert!(!capture.is_valid());
        assert_eq!(capture.payload_sha256, None);
        assert_eq!(
            progress.requests.retry_at,
            Some(capture.completed_at + 95_000)
        );
        let first_skipped = capture.scheduled_at + 30_000;
        let last_skipped = capture.scheduled_at + 90_000;
        let (gaps, next) = due_gaps(&endpoint, &progress, first_skipped, last_skipped);
        assert_eq!(gaps.len(), 3);
        assert!(gaps.iter().all(|gap| {
            gap.started_at.is_none() && gap.error_category.as_deref() == Some("backoff")
        }));
        assert_eq!(next, capture.scheduled_at + 120_000);
        assert!(due_gaps(&endpoint, &progress, next, next).0.is_empty());
        with_journal(&runtime.journal, move |journal| {
            journal.commit_gaps(&gaps, None)?;
            assert_eq!(journal.latest_sequence()?, 4);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn delayed_reservation_signals_the_worker_without_restarting_the_poll() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let data = tempfile::tempdir()?;
        let (endpoint, runtime) =
            loopback_runtime(data.path(), listener.local_addr()?, Duration::from_secs(5))?;
        let busy = runtime.journal.queue.enter(Work::Regular);
        let respond = async {
            while !crate::poll_pressure::active(data.path()) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            drop(busy);
            let (mut socket, _) = listener.accept().await?;
            read_loopback_request(&mut socket).await?;
            socket.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n\x0a\x05\x0a\x032.0",
            ).await?;
            Ok::<_, anyhow::Error>(())
        };
        let ((capture, _), ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::try_join!(poll_loopback_slot(&endpoint, &runtime), respond)
        })
        .await??;
        assert!(capture.is_valid());
        Ok(())
    }

    #[tokio::test]
    async fn live_http_request_survives_the_bundle_switch() -> Result<()> {
        use crate::{raw, storage};
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let data = tempfile::tempdir()?;
        let (endpoint, runtime) =
            loopback_runtime(data.path(), listener.local_addr()?, Duration::from_secs(10))?;
        let (destination, _) = storage::memory_destination();
        let worker = Journal::open(data.path())?;
        let outbox = data.path().join("outbox");
        let key = format!("collector.progress.{}", endpoint.feed_id);
        let mut progress = Progress::default();
        for n in 1..=4 {
            let host = Arc::clone(&endpoint.host).acquire_owned().await?;
            let slot = now_ms();
            let poll = poll_slot(
                &endpoint,
                &runtime,
                &mut progress,
                &key,
                slot,
                slot + MAX_START_DELAY_MS,
                host,
            );
            let respond = async {
                let (mut socket, _) = listener.accept().await?;
                read_loopback_request(&mut socket).await?;
                if n == 3 {
                    // The third attempt is reserved and its HTTP request has
                    // started. Switch the exporter before delivering its body.
                    raw::request_bundles(data.path())?;
                    assert_eq!(raw::export_page(&worker, &outbox)?, 1);
                    assert_eq!(raw::bundle_boundary(&worker)?, Some(1));
                }
                socket.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n\x0a\x05\x0a\x032.0",
                ).await?;
                Ok::<_, anyhow::Error>(())
            };
            tokio::time::timeout(Duration::from_secs(12), async {
                tokio::try_join!(poll, respond)
            })
            .await??;
            assert_eq!(worker.latest_sequence()?, n);
            if n == 1 || n == 4 {
                raw::export_page(&worker, &outbox)?;
                storage::upload_outbox(data.path(), Arc::clone(&destination)).await?;
            }
        }
        let rows = worker.captures_after(0, 5)?;
        assert_eq!(rows.len(), 4);
        assert!(
            rows.iter()
                .all(|(_, row)| row.is_valid() && row.started_at.is_some())
        );
        assert_eq!(
            worker.get_state("raw_uploaded_sequence")?.as_deref(),
            Some("4")
        );
        assert_eq!(raw::list_files(&outbox.join("manifests/raw/v1"))?.len(), 1);
        assert_eq!(raw::list_files(&outbox.join("manifests/raw/v2"))?.len(), 2);
        Ok(())
    }

    fn loopback_runtime(
        data: &Path,
        address: SocketAddr,
        timeout: Duration,
    ) -> Result<(Endpoint, Runtime)> {
        let mut endpoint = endpoint();
        endpoint.url = Url::parse(&format!("http://{address}/test"))?;
        let lock = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(data.join("collector.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let runtime = Runtime {
            boot_at: now_ms(),
            client: Client::builder()
                .no_proxy()
                .retry(reqwest::retry::never())
                .timeout(timeout)
                .build()?,
            global: Arc::new(Semaphore::new(1)),
            journal: Arc::new(CollectorJournal {
                journal: Mutex::new(Journal::open(data)?),
                queue: Queue::default(),
                pressure: Signal::new(data),
                _lock: lock,
            }),
            cancellation: CancellationToken::new(),
            max_response_bytes: 1_024,
            minimum_free_bytes: 0,
        };
        Ok((endpoint, runtime))
    }

    async fn read_loopback_request(socket: &mut TcpStream) -> Result<()> {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            ensure!(request.len() < 4_096, "unexpected loopback request length");
            request.push(socket.read_u8().await?);
        }
        ensure!(
            request.starts_with(b"GET /test HTTP/1.1\r\n"),
            "unexpected loopback request"
        );
        Ok(())
    }

    async fn poll_loopback_slot(
        endpoint: &Endpoint,
        runtime: &Runtime,
    ) -> Result<(Capture, Progress)> {
        let mut progress = Progress::default();
        let progress_key = format!("collector.progress.{}", endpoint.feed_id);
        let slot = now_ms();
        let host = Arc::clone(&endpoint.host).acquire_owned().await?;
        poll_slot(
            endpoint,
            runtime,
            &mut progress,
            &progress_key,
            slot,
            slot + MAX_START_DELAY_MS,
            host,
        )
        .await?;
        with_journal(&runtime.journal, move |journal| {
            journal.recover_pending(now_ms())?;
            let mut captures = journal.captures_after(0, 2)?;
            assert_eq!(
                captures.len(),
                1,
                "completed attempt must be recorded exactly once"
            );
            let capture = captures.pop().context("missing loopback capture")?.1;
            assert_eq!(capture.scheduled_at, slot);
            let progress = journal
                .get_state(&progress_key)?
                .context("missing loopback progress")?;
            Ok((capture, serde_json::from_str(&progress)?))
        })
        .await
    }
}
