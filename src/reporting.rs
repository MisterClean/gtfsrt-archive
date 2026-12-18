//! Closed UTC-day collection and archive accounting.
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::{NaiveDate, Utc};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use tokio::task::spawn_blocking;

use crate::archive::schedule::parquet_deadline_ms;
use crate::archive::{self, ArchiveManifest};
use crate::config::{Config, FeedKind};
use crate::journal::{CaptureHealth, Journal, RESTORING_SEQUENCES};
use crate::model::{Capture, sha256};
use crate::proto::gtfs_realtime::FeedMessage;
use crate::raw;
use crate::static_gtfs::{self, StaticLinkageReport};
use crate::storage::{self, UploadDestination, UploadReceipt};

const REPORT_VERSION: u32 = 1;
const REPORT_PREFIX: &str = "validation/reports/daily/v1";
const DESTINATION_BINDING: &str = "upload_destination_sha256_v1";
const HEADER_STALE_SECONDS: u64 = 120;
const VEHICLE_STALE_SECONDS: u64 = 180;
const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
const EGRESS_PER_GB: f64 = 0.05;
const STORAGE_PER_GB_MONTH: f64 = 0.00695;
const BYTES_PER_GB: f64 = 1_000_000_000.0;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Coverage {
    attempts: u64,
    last_sequence: i64,
}

#[derive(Deserialize, Serialize)]
struct ReportMarker {
    coverage: Coverage,
    source_set_sha256: String,
    key: String,
}

struct ClosedDay {
    date: NaiveDate,
    agencies: BTreeMap<String, Coverage>,
}

impl ClosedDay {
    fn coverage(&self) -> Coverage {
        self.agencies
            .values()
            .fold(Coverage::default(), |a, b| Coverage {
                attempts: a.attempts + b.attempts,
                last_sequence: a.last_sequence.max(b.last_sequence),
            })
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ParquetSource {
    pub agency: String,
    pub generation: String,
    pub manifest_key: String,
    pub manifest_sha256: String,
    pub capture_count: u64,
    pub first_sequence: i64,
    pub last_sequence: i64,
    pub verified_at: i64,
    pub manifest_bytes: u64,
}

pub(crate) fn source_digest(
    date: NaiveDate,
    attempts: u64,
    last_sequence: i64,
    sources: &[&ParquetSource],
) -> Result<String> {
    let coverage = Coverage {
        attempts,
        last_sequence,
    };
    Ok(sha256(&serde_json::to_vec(&(date, coverage, sources))?))
}

struct Partition {
    path: PathBuf,
    manifest: ArchiveManifest,
    source: ParquetSource,
}

#[derive(Default, Serialize)]
struct AgeSummary {
    timestamped: u64,
    missing: u64,
    future: u64,
    stale: u64,
    min_nonnegative_seconds: Option<u64>,
    max_nonnegative_seconds: Option<u64>,
}

impl AgeSummary {
    fn record(&mut self, observed_ms: i64, published_seconds: Option<u64>, threshold: u64) {
        let Some(published) = published_seconds else {
            self.missing += 1;
            return;
        };
        self.timestamped += 1;
        let age = i128::from(observed_ms.div_euclid(1_000)) - i128::from(published);
        let Ok(age) = u64::try_from(age) else {
            self.future += 1;
            return;
        };
        self.stale += u64::from(age > threshold);
        self.min_nonnegative_seconds =
            Some(self.min_nonnegative_seconds.map_or(age, |n| n.min(age)));
        self.max_nonnegative_seconds =
            Some(self.max_nonnegative_seconds.map_or(age, |n| n.max(age)));
    }
}

#[derive(Default, Serialize)]
struct FeedReport {
    agency: String,
    config_versions: BTreeSet<String>,
    attempts: u64,
    outcomes: BTreeMap<String, u64>,
    gap_categories: BTreeMap<String, u64>,
    request_starts: u64,
    on_time_starts: u64,
    late_starts: u64,
    empty_valid_observations: u64,
    valid_observed_payload_bytes: u64,
    quarantined_observed_payload_bytes: u64,
    header_age: AgeSummary,
    vehicle_observation_age: AgeSummary,
    expected_slots: Option<u64>,
    accounted_slots: u64,
    duplicate_slots: u64,
    outside_configured_schedule: u64,
}

struct Schedule {
    agency: String,
    track_vehicles: bool,
    first: i64,
    interval_ms: i64,
    slots: Vec<bool>,
}

impl Schedule {
    fn new(
        agency: &str,
        feed: &str,
        interval_seconds: u64,
        track_vehicles: bool,
        start: i64,
        end: i64,
    ) -> Result<Self> {
        let interval_ms = i64::try_from(interval_seconds)?
            .checked_mul(1_000)
            .context("feed interval overflow")?;
        ensure!(interval_ms > 0, "feed interval must be positive");
        // Match the collector's UTC staggering by the first eight SHA-256 bytes.
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(feed);
        let prefix = u64::from_be_bytes(digest[..8].try_into()?);
        let offset = (prefix % interval_ms as u64) as i64;
        let first =
            start.saturating_add((offset - start.rem_euclid(interval_ms)).rem_euclid(interval_ms));
        let count = if first < end {
            (end - 1 - first) / interval_ms + 1
        } else {
            0
        };
        Ok(Self {
            agency: agency.to_owned(),
            track_vehicles,
            first,
            interval_ms,
            slots: vec![false; usize::try_from(count)?],
        })
    }

    fn record(&mut self, capture: &Capture, feed: &mut FeedReport, versions: &Versions) {
        let offset = capture.scheduled_at.saturating_sub(self.first);
        if !versions.matches(capture)
            || capture.agency_id != self.agency
            || offset < 0
            || offset % self.interval_ms != 0
        {
            feed.outside_configured_schedule += 1;
            return;
        }
        match usize::try_from(offset / self.interval_ms)
            .ok()
            .and_then(|index| self.slots.get_mut(index))
        {
            Some(true) => feed.duplicate_slots += 1,
            Some(slot) => {
                *slot = true;
                feed.accounted_slots += 1;
            }
            None => feed.outside_configured_schedule += 1,
        }
    }
}

struct Versions {
    current: String,
    // Each boundary names the version immediately before it.
    changes: Vec<(i64, String)>,
}

impl Versions {
    fn at_index(&self, index: usize) -> &str {
        self.changes
            .get(index)
            .map_or(&self.current, |(_, previous)| previous)
    }

    fn matches(&self, capture: &Capture) -> bool {
        let index = self
            .changes
            .partition_point(|(at, _)| *at <= capture.scheduled_at);
        if capture.config_version == self.at_index(index) {
            return true;
        }
        // plan_recovery records missed slots under the restarting version.
        // Only a payload-free offline gap can cross that boundary.
        capture.outcome == "skipped"
            && capture.error_category.as_deref() == Some("offline")
            && capture.started_at.is_none()
            && capture.http_status.is_none()
            && capture.payload_sha256.is_none()
            && capture.payload_length.is_none()
            && self
                .changes
                .get(index)
                .is_some_and(|(at, _)| capture.completed_at >= *at)
            && capture.config_version == self.at_index(index + 1)
    }
}

struct Observations {
    versions: Versions,
    schedules: BTreeMap<String, Schedule>,
    feeds: BTreeMap<String, FeedReport>,
}

impl Observations {
    fn new(config: &Config, start: i64, end: i64) -> Result<Self> {
        let mut schedules = BTreeMap::new();
        let mut feeds = BTreeMap::new();
        let mut changes = Vec::new();
        let mut origins = BTreeMap::new();
        for change in &config.feed_additions {
            if let Some(at) = change.activated_at_ms {
                changes.push((at, change.previous_version.clone()));
                for id in &change.feeds {
                    origins.insert(id, at);
                }
            }
        }
        for (agency, feed) in config.active_feeds() {
            let schedule = Schedule::new(
                &agency.id,
                &feed.id,
                feed.interval_seconds,
                feed.kind == FeedKind::VehiclePositions,
                origins.get(&feed.id).copied().unwrap_or(start).max(start),
                end,
            )?;
            feeds.insert(
                feed.id.clone(),
                FeedReport {
                    agency: agency.id.clone(),
                    expected_slots: Some(schedule.slots.len() as u64),
                    ..FeedReport::default()
                },
            );
            schedules.insert(feed.id.clone(), schedule);
        }
        Ok(Self {
            versions: Versions {
                current: config.version.clone(),
                changes,
            },
            schedules,
            feeds,
        })
    }

    fn record(&mut self, capture: &Capture, payload: Option<&FeedMessage>) -> Result<()> {
        let feed = self
            .feeds
            .entry(capture.feed_id.clone())
            .or_insert_with(|| FeedReport {
                agency: capture.agency_id.clone(),
                ..FeedReport::default()
            });
        feed.config_versions.insert(capture.config_version.clone());
        feed.attempts += 1;
        *feed.outcomes.entry(capture.outcome.clone()).or_default() += 1;
        if capture.outcome == "skipped"
            && let Some(category) = &capture.error_category
        {
            *feed.gap_categories.entry(category.clone()).or_default() += 1;
        }
        if let Some(started) = capture.started_at {
            let delay = started.saturating_sub(capture.scheduled_at);
            feed.request_starts += 1;
            feed.on_time_starts += u64::from((0..=5_000).contains(&delay));
            feed.late_starts += u64::from(delay > 5_000);
        }
        let mut vehicle_feed = true;
        if let Some(schedule) = self.schedules.get_mut(&capture.feed_id) {
            vehicle_feed = schedule.track_vehicles;
            schedule.record(capture, feed, &self.versions);
        } else {
            feed.outside_configured_schedule += 1;
        }
        if let Some(payload) = payload {
            feed.empty_valid_observations += u64::from(capture.entity_count == Some(0));
            feed.valid_observed_payload_bytes += capture
                .payload_length
                .context("verified payload length missing")?;
            feed.header_age.record(
                capture.completed_at,
                capture.feed_timestamp,
                HEADER_STALE_SECONDS,
            );
            if vehicle_feed {
                for entity in &payload.entity {
                    if let Some(vehicle) = entity.vehicle.as_ref() {
                        feed.vehicle_observation_age.record(
                            capture.completed_at,
                            vehicle.timestamp,
                            VEHICLE_STALE_SECONDS,
                        );
                    }
                }
            }
        } else {
            feed.quarantined_observed_payload_bytes += capture.payload_length.unwrap_or_default();
        }
        Ok(())
    }

    fn full_schedule(&self) -> bool {
        !self.feeds.is_empty()
            && self.feeds.values().all(|feed| {
                feed.expected_slots == Some(feed.accounted_slots)
                    && feed.duplicate_slots == 0
                    && feed.outside_configured_schedule == 0
            })
    }
}

#[derive(Default, Serialize)]
struct StorageFootprint {
    raw_pack_bytes: u64,
    quarantine_pack_bytes: u64,
    raw_pack_bytes_by_feed: BTreeMap<String, u64>,
    quarantine_pack_bytes_by_feed: BTreeMap<String, u64>,
    parquet_bytes_by_table: BTreeMap<String, u64>,
    parquet_manifest_bytes: u64,
    total_canonical_capture_day_bytes: u64,
    valid_bytes_per_raw_pack_byte: Option<f64>,
    valid_bytes_per_parquet_byte: Option<f64>,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct UploadDay {
    verified_object_bytes: u64,
    verified_object_count: u64,
    verified_bytes_without_known_put_time: u64,
    recorded_successful_put_bytes: u64,
    recorded_successful_put_count: u64,
    verified_bytes_by_kind: BTreeMap<String, u64>,
}

#[derive(Serialize)]
struct Costs {
    railway_outbound_usd_per_decimal_gb: f64,
    b2_usd_per_decimal_gb_month: f64,
    rates_as_of: &'static str,
    rate_sources: [&'static str; 2],
    recorded_put_egress_estimate_usd: f64,
    recorded_growth_held_one_month_estimate_usd: f64,
    canonical_capture_day_held_one_month_estimate_usd: f64,
    projection_repeating_capture_day_30_times: Option<Projection>,
    usage_scope: &'static str,
}

#[derive(Serialize)]
struct Projection {
    outbound_object_bytes: u64,
    outbound_object_egress_estimate_usd: f64,
    resulting_storage_gb: f64,
    resulting_storage_monthly_run_rate_usd: f64,
}

impl Costs {
    fn new(uploads: &UploadDay, canonical_bytes: u64, full_schedule: bool) -> Self {
        let projection_repeating_capture_day_30_times = full_schedule.then(|| {
            let bytes = canonical_bytes.saturating_mul(30);
            let gb = bytes as f64 / BYTES_PER_GB;
            Projection {
                outbound_object_bytes: bytes,
                outbound_object_egress_estimate_usd: gb * EGRESS_PER_GB,
                resulting_storage_gb: gb,
                resulting_storage_monthly_run_rate_usd: gb * STORAGE_PER_GB_MONTH,
            }
        });
        Self {
            railway_outbound_usd_per_decimal_gb: EGRESS_PER_GB,
            b2_usd_per_decimal_gb_month: STORAGE_PER_GB_MONTH,
            rates_as_of: "2026-11-14",
            rate_sources: [
                "https://docs.railway.com/pricing/plans",
                "https://www.backblaze.com/cloud-storage/pricing",
            ],
            recorded_put_egress_estimate_usd: uploads.recorded_successful_put_bytes as f64
                / BYTES_PER_GB
                * EGRESS_PER_GB,
            recorded_growth_held_one_month_estimate_usd: uploads.recorded_successful_put_bytes
                as f64
                / BYTES_PER_GB
                * STORAGE_PER_GB_MONTH,
            canonical_capture_day_held_one_month_estimate_usd: canonical_bytes as f64
                / BYTES_PER_GB
                * STORAGE_PER_GB_MONTH,
            projection_repeating_capture_day_30_times,
            usage_scope: "Object bytes at list rates before allowances. Railway billed CPU, RAM, volume and transport usage are unavailable here. PUT counts exclude retries, protocol overhead and objects whose first upload could not be recovered. The repeated-day scenario holds that day's data mix constant.",
        }
    }
}

#[derive(Default, Eq, PartialEq, Serialize)]
struct DayMetrics {
    attempts: u64,
    request_starts: u64,
    on_time_starts: u64,
    late_starts: u64,
    empty_feeds: u64,
    observed_payload_bytes: u64,
    outcomes: BTreeMap<String, u64>,
    gap_categories: BTreeMap<String, u64>,
}

impl DayMetrics {
    fn from_feeds(feeds: &BTreeMap<String, FeedReport>) -> Self {
        let mut metrics = Self::default();
        for feed in feeds.values() {
            metrics.attempts += feed.attempts;
            metrics.request_starts += feed.request_starts;
            metrics.on_time_starts += feed.on_time_starts;
            metrics.late_starts += feed.late_starts;
            metrics.empty_feeds += feed.empty_valid_observations;
            metrics.observed_payload_bytes +=
                feed.valid_observed_payload_bytes + feed.quarantined_observed_payload_bytes;
            for (outcome, count) in &feed.outcomes {
                *metrics.outcomes.entry(outcome.clone()).or_default() += count;
            }
            for (category, count) in &feed.gap_categories {
                *metrics.gap_categories.entry(category.clone()).or_default() += count;
            }
        }
        metrics
    }
}

impl From<CaptureHealth> for DayMetrics {
    fn from(health: CaptureHealth) -> Self {
        Self {
            attempts: health.attempts,
            request_starts: health.request_starts,
            on_time_starts: health.on_time_starts,
            late_starts: health.late_starts,
            empty_feeds: health.empty_feeds,
            observed_payload_bytes: health.observed_payload_bytes,
            outcomes: health.outcomes,
            gap_categories: health.gap_categories,
        }
    }
}

#[derive(Serialize)]
struct DailyReport {
    schema_version: u32,
    capture_date_utc: NaiveDate,
    start_ms: i64,
    end_exclusive_ms: i64,
    parquet_deadline_ms: i64,
    parquet_coverage_verified_ms: i64,
    parquet_deadline_met: bool,
    source_set_sha256: String,
    config_version_for_schedule_proof: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    feed_additions: Vec<crate::config::FeedAddition>,
    schedule_coverage: &'static str,
    header_stale_after_seconds: u64,
    vehicle_stale_after_seconds: u64,
    journal_metrics: DayMetrics,
    feeds: BTreeMap<String, FeedReport>,
    storage_by_capture_date: StorageFootprint,
    uploads_by_receipt_date: UploadDay,
    costs: Costs,
    parquet_sources: Vec<ParquetSource>,
    static_linkage: BTreeMap<String, Option<StaticLinkageReport>>,
}

#[cfg(test)]
pub(crate) fn needs_daily_reports(data_dir: &Path) -> Result<bool> {
    if !data_dir.join("archive.sqlite").is_file() {
        return Ok(false);
    }
    Ok(!pending_days(data_dir)?.is_empty())
}

pub async fn write_daily_report(
    data_dir: &Path,
    config: &Config,
    destination: Option<&UploadDestination>,
    date: NaiveDate,
) -> Result<Option<PathBuf>> {
    ensure!(
        date < Utc::now().date_naive(),
        "daily report needs a closed UTC day"
    );
    let Some((lock, plan)) = spawn_blocking({
        let dir = data_dir.to_owned();
        move || plan_day(&dir, date)
    })
    .await??
    else {
        return Ok(None);
    };
    let mut plan = match plan {
        PlannedDay::Ready(plan) => *plan,
        PlannedDay::Published(path) => return Ok(Some(path)),
        PlannedDay::Held => return Ok(None),
    };

    let mut observations = Observations::new(config, plan.start, plan.end)?;
    let mut linkage = BTreeMap::new();
    for partition in &plan.partitions {
        let scratch = Scratch::create(data_dir)?;
        let prepared =
            archive::prepare_snapshot_input(&partition.path, &scratch.0, destination).await?;
        let agency = partition.manifest.agency.clone();
        let data = data_dir.to_owned();
        let worker_lock = lock.try_clone()?;
        let (scanned, static_report) = spawn_blocking(move || {
            let _lock = worker_lock;
            let mut scanned = 0_u64;
            let visited = archive::visit_parsed_snapshots(&prepared, |_, capture, feed| {
                if scanned.is_multiple_of(64) {
                    crate::poll_pressure::yield_to_polls(&data);
                }
                scanned += 1;
                observations.record(capture, feed)
            })?;
            let static_report = match static_gtfs::report_static_linkage(&data, &prepared) {
                Ok(report) => Some(report),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), %agency, %date, "static linkage unavailable for daily report");
                    None
                }
            };
            // Static linkage rereads the same shards immediately after observations.
            visited.release_replay_cache(&prepared);
            drop(scratch);
            Ok::<_, anyhow::Error>((observations, static_report))
        }).await??;
        observations = scanned;
        linkage.insert(partition.manifest.agency.clone(), static_report);
    }

    let journal_metrics = DayMetrics::from(plan.health);
    ensure!(
        journal_metrics == DayMetrics::from_feeds(&observations.feeds),
        "verified Parquet observations do not reconcile with the daily journal metrics"
    );
    let full_schedule = observations.full_schedule();
    let valid_bytes: u64 = observations
        .feeds
        .values()
        .map(|feed| feed.valid_observed_payload_bytes)
        .sum();
    let parquet_bytes: u64 = plan.footprint.parquet_bytes_by_table.values().sum();
    plan.footprint.valid_bytes_per_raw_pack_byte =
        ratio(valid_bytes, plan.footprint.raw_pack_bytes);
    plan.footprint.valid_bytes_per_parquet_byte = ratio(valid_bytes, parquet_bytes);
    let costs = Costs::new(
        &plan.uploads,
        plan.footprint.total_canonical_capture_day_bytes,
        full_schedule,
    );
    let verified_at = plan
        .partitions
        .iter()
        .map(|p| p.source.verified_at)
        .max()
        .context("missing Parquet coverage")?;
    let report = DailyReport {
        schema_version: REPORT_VERSION,
        capture_date_utc: date,
        start_ms: plan.start,
        end_exclusive_ms: plan.end,
        parquet_deadline_ms: plan.parquet_deadline_ms,
        parquet_coverage_verified_ms: verified_at,
        parquet_deadline_met: verified_at <= plan.parquet_deadline_ms,
        source_set_sha256: plan.marker.source_set_sha256.clone(),
        config_version_for_schedule_proof: config.version.clone(),
        feed_additions: config
            .feed_additions
            .iter()
            .filter(|change| {
                change
                    .activated_at_ms
                    .is_some_and(|at| (plan.start..plan.end).contains(&at))
            })
            .cloned()
            .collect(),
        schedule_coverage: if full_schedule {
            "complete"
        } else {
            "partial_or_unproven"
        },
        header_stale_after_seconds: HEADER_STALE_SECONDS,
        vehicle_stale_after_seconds: VEHICLE_STALE_SECONDS,
        journal_metrics,
        feeds: observations.feeds,
        storage_by_capture_date: plan.footprint,
        uploads_by_receipt_date: plan.uploads,
        costs,
        parquet_sources: plan
            .partitions
            .into_iter()
            .map(|part| part.source)
            .collect(),
        static_linkage: linkage,
    };
    let dir = data_dir.to_owned();
    spawn_blocking(move || {
        let _lock = lock;
        publish_day(&dir, date, &plan.marker, &report)
    })
    .await?
}

struct DayPlan {
    start: i64,
    end: i64,
    parquet_deadline_ms: i64,
    marker: ReportMarker,
    health: CaptureHealth,
    partitions: Vec<Partition>,
    footprint: StorageFootprint,
    uploads: UploadDay,
}

enum PlannedDay {
    Ready(Box<DayPlan>),
    Published(PathBuf),
    Held,
}

/// Check each configured slot, even when duplicate attempts make the totals match.
pub(crate) fn check_slots(journal: &Journal, config: &Config, date: NaiveDate) -> Result<()> {
    let (start, end) = bounds(date)?;
    let mut observations = Observations::new(config, start, end)?;
    let mut after = 0;
    loop {
        let page = journal.captures_in_range_after(start, end, None, after, archive::PAGE_ROWS)?;
        if page.is_empty() {
            break;
        }
        for (seq, capture) in page {
            observations.record(&capture, None)?;
            after = seq;
        }
    }
    ensure!(
        !observations.schedules.is_empty(),
        "no active feeds on {date}"
    );
    for (id, feed) in &observations.feeds {
        ensure!(
            feed.expected_slots == Some(feed.accounted_slots)
                && feed.outside_configured_schedule == 0,
            "unaccounted feed slots on {date} for {id}: expected {:?}, accounted {}, outside {}",
            feed.expected_slots,
            feed.accounted_slots,
            feed.outside_configured_schedule
        );
    }
    Ok(())
}

pub(crate) fn bounds(date: NaiveDate) -> Result<(i64, i64)> {
    let midnight = |day: NaiveDate| {
        day.and_hms_opt(0, 0, 0)
            .context("invalid UTC day")
            .map(|value| value.and_utc().timestamp_millis())
    };
    Ok((
        midnight(date)?,
        midnight(date.succ_opt().context("invalid next UTC date")?)?,
    ))
}

fn readonly(data: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(
        data.join("archive.sqlite"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(db)
}

fn closed_days(data: &Path) -> Result<BTreeMap<NaiveDate, ClosedDay>> {
    let db = readonly(data)?;
    let today = Utc::now().date_naive();
    let (cutoff, _) = bounds(today)?;
    let mut statement = db.prepare(&format!(
        "SELECT day, agency, SUM(attempts), MAX(last_sequence)
         FROM (
             SELECT date(c.scheduled_at / 1000.0, 'unixepoch') AS day,
                    c.agency_id AS agency, COUNT(*) AS attempts, MAX(c.sequence) AS last_sequence
             FROM captures AS c WHERE c.scheduled_at < ?1
               AND c.sequence NOT IN ({RESTORING_SEQUENCES})
             GROUP BY day, agency
             UNION ALL
             SELECT date, agency, capture_count, last_sequence
             FROM evicted_partitions WHERE start_at < ?1
         ) GROUP BY day, agency ORDER BY day, agency",
    ))?;
    let mut rows = statement.query([cutoff])?;
    let mut days = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let date = row.get::<_, String>(0)?.parse::<NaiveDate>()?;
        days.entry(date)
            .or_insert_with(|| ClosedDay {
                date,
                agencies: BTreeMap::new(),
            })
            .agencies
            .insert(
                row.get(1)?,
                Coverage {
                    attempts: u64::try_from(row.get::<_, i64>(2)?)?,
                    last_sequence: row.get(3)?,
                },
            );
    }
    Ok(days)
}

fn report_state_key(date: NaiveDate) -> String {
    format!("report.daily.v{REPORT_VERSION}.{date}")
}

fn existing_report(
    journal: &Journal,
    data: &Path,
    date: NaiveDate,
    coverage: Coverage,
) -> Result<Option<PathBuf>> {
    let marker = journal
        .get_state(&report_state_key(date))?
        .map(|value| serde_json::from_str::<ReportMarker>(&value))
        .transpose()?;
    let Some(marker) = marker.filter(|marker| marker.coverage == coverage) else {
        return Ok(None);
    };
    let name = format!(
        "{REPORT_PREFIX}/date={date}/{}.json",
        marker.source_set_sha256
    );
    ensure!(marker.key == name, "invalid daily report state path");
    let path = data.join("outbox").join(name);
    Ok(path.try_exists()?.then_some(path))
}

#[cfg(test)]
fn pending_days(data: &Path) -> Result<Vec<ClosedDay>> {
    let journal = Journal::open_readonly(data)?;
    let mut pending = Vec::new();
    for day in closed_days(data)?.into_values() {
        if existing_report(&journal, data, day.date, day.coverage())?.is_none() {
            pending.push(day);
        }
    }
    Ok(pending)
}

fn plan_day(data: &Path, date: NaiveDate) -> Result<Option<(File, PlannedDay)>> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(data.join(".daily-report.lock"))?;
    match fs2::FileExt::try_lock_exclusive(&lock) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(None),
        Err(error) => return Err(error).context("lock daily report generation"),
    }
    let journal = Journal::open(data)?;
    let (start, end) = bounds(date)?;
    let deadline = parquet_deadline_ms(date)?;
    let Some(day) = closed_days(data)?.remove(&date) else {
        hold(
            &journal,
            date,
            deadline,
            Coverage::default(),
            "No durable capture coverage",
        )?;
        return Ok(Some((lock, PlannedDay::Held)));
    };
    let coverage = day.coverage();
    if journal.offline_recovery_pending(start, end)? {
        hold(
            &journal,
            date,
            deadline,
            coverage,
            "Durable offline slots are still being recovered",
        )?;
        return Ok(Some((lock, PlannedDay::Held)));
    }
    if let Some(path) = existing_report(&journal, data, date, coverage)? {
        return Ok(Some((lock, PlannedDay::Published(path))));
    }

    let outbox = data.join("outbox");
    let Some(partitions) = exact_partitions(&journal, &outbox, &day)? else {
        hold(
            &journal,
            date,
            deadline,
            coverage,
            "Complete Parquet generation or matching upload receipts pending",
        )?;
        return Ok(Some((lock, PlannedDay::Held)));
    };
    let health = journal.capture_health_range(start, end)?;
    if health.attempts != coverage.attempts {
        return Ok(Some((lock, PlannedDay::Held)));
    }
    let Some(mut footprint) =
        archived_raw_footprint(&journal, &outbox, &partitions, coverage, start, end)?
    else {
        hold(
            &journal,
            date,
            deadline,
            coverage,
            "Complete verified raw archive coverage pending",
        )?;
        return Ok(Some((lock, PlannedDay::Held)));
    };
    for partition in &partitions {
        footprint.parquet_manifest_bytes += partition.source.manifest_bytes;
        for file in &partition.manifest.files {
            *footprint
                .parquet_bytes_by_table
                .entry(file.table.clone())
                .or_default() += file.bytes;
        }
    }
    footprint.total_canonical_capture_day_bytes = footprint.raw_pack_bytes
        + footprint.quarantine_pack_bytes
        + footprint.parquet_manifest_bytes
        + footprint.parquet_bytes_by_table.values().sum::<u64>();
    let sources: Vec<&ParquetSource> = partitions
        .iter()
        .map(|partition| &partition.source)
        .collect();
    let source_set_sha256 =
        source_digest(date, coverage.attempts, coverage.last_sequence, &sources)?;
    let key = format!("{REPORT_PREFIX}/date={date}/{source_set_sha256}.json");
    let marker = ReportMarker {
        coverage,
        source_set_sha256,
        key,
    };
    let path = outbox.join(&marker.key);
    if path.try_exists()? {
        let proof: serde_json::Value = serde_json::from_slice(&bounded_file(&path)?)?;
        ensure!(
            proof["source_set_sha256"].as_str() == Some(&marker.source_set_sha256),
            "durable daily report disagrees with source revision"
        );
        journal.set_state(&report_state_key(date), &serde_json::to_string(&marker)?)?;
        return Ok(Some((lock, PlannedDay::Published(path))));
    }
    let uploads = match journal.get_state(&format!("nightly.upload_day.{date}"))? {
        Some(totals) => serde_json::from_str(&totals)?,
        None => upload_day(data, start, end)?,
    };
    Ok(Some((
        lock,
        PlannedDay::Ready(Box::new(DayPlan {
            start,
            end,
            parquet_deadline_ms: deadline,
            marker,
            health,
            partitions,
            footprint,
            uploads,
        })),
    )))
}

fn hold(
    journal: &Journal,
    date: NaiveDate,
    deadline: i64,
    coverage: Coverage,
    reason: &str,
) -> Result<()> {
    if Utc::now().timestamp_millis() < deadline {
        return Ok(());
    }
    let key = format!("report.daily.hold.v{REPORT_VERSION}.{date}");
    let record = serde_json::json!({"date": date, "parquet_deadline_ms": deadline, "coverage": coverage, "reason": reason});
    let encoded = serde_json::to_string(&record)?;
    if journal.get_state(&key)?.as_deref() == Some(&encoded) {
        return Ok(());
    }
    journal.set_state(&key, &encoded)?;
    tracing::warn!(%date, reason, deadline_ms = deadline, attempts = coverage.attempts, "daily report held after Parquet coverage deadline");
    Ok(())
}

fn read_receipt(journal: &Journal, key: &str) -> Result<Option<UploadReceipt>> {
    journal
        .get_state(&format!("uploaded:{key}"))?
        .map(|value| {
            let receipt: UploadReceipt = serde_json::from_str(&value)?;
            ensure!(receipt.key == key, "upload receipt key mismatch for {key}");
            Ok(receipt)
        })
        .transpose()
}

fn exact_partitions(
    journal: &Journal,
    outbox: &Path,
    day: &ClosedDay,
) -> Result<Option<Vec<Partition>>> {
    if journal.get_state(DESTINATION_BINDING)?.is_none() {
        return Ok(None);
    }
    let mut partitions = Vec::new();
    for (agency, coverage) in &day.agencies {
        ensure!(
            !agency.is_empty()
                && agency
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
            "invalid agency in journal"
        );
        let directory = format!("manifests/parquet/v1/agency={agency}/date={}", day.date);
        let mut selected: Option<Partition> = None;
        for path in raw::list_files(&outbox.join(&directory))? {
            let manifest = archive::read_manifest_metadata(&path)?;
            if manifest.capture_count != coverage.attempts
                || manifest.last_sequence != coverage.last_sequence
            {
                continue;
            }
            let key = format!("{directory}/{}.json", manifest.generation);
            ensure!(
                manifest.agency == *agency
                    && manifest.date == day.date
                    && path == outbox.join(&key),
                "Parquet manifest path differs from declared coverage"
            );
            let bytes = bounded_file(&path)?;
            let hash = sha256(&bytes);
            if !storage::parquet_generation_uploaded(
                journal,
                (&key, bytes.len() as u64, &hash),
                &manifest.files,
            )? {
                continue;
            }
            let verified_at = read_receipt(journal, &key)?
                .context("Parquet receipt disappeared")?
                .verified_at;
            let mut complete_verified_at = verified_at;
            for file in &manifest.files {
                let receipt = read_receipt(journal, &file.path)?
                    .context("Parquet shard receipt disappeared")?;
                complete_verified_at = complete_verified_at.max(receipt.verified_at);
            }
            if selected.as_ref().is_some_and(|old| {
                (old.source.verified_at, old.source.manifest_key.as_str())
                    <= (complete_verified_at, key.as_str())
            }) {
                continue;
            }
            selected = Some(Partition {
                path,
                source: ParquetSource {
                    agency: agency.clone(),
                    generation: manifest.generation.clone(),
                    manifest_key: key,
                    manifest_sha256: hash,
                    capture_count: manifest.capture_count,
                    first_sequence: manifest.first_sequence,
                    last_sequence: manifest.last_sequence,
                    verified_at: complete_verified_at,
                    manifest_bytes: bytes.len() as u64,
                },
                manifest,
            });
        }
        let Some(partition) = selected else {
            return Ok(None);
        };
        partitions.push(partition);
    }
    Ok(Some(partitions))
}

fn archived_raw_footprint(
    journal: &Journal,
    outbox: &Path,
    partitions: &[Partition],
    coverage: Coverage,
    start: i64,
    end: i64,
) -> Result<Option<StorageFootprint>> {
    let raw_uploaded = journal
        .get_state("raw_uploaded_sequence")?
        .map(|value| value.parse::<i64>())
        .transpose()?
        .unwrap_or_default();
    if raw_uploaded < coverage.last_sequence {
        return Ok(None);
    }
    let first = partitions
        .iter()
        .map(|p| p.source.first_sequence)
        .min()
        .context("missing daily partitions")?;
    let date = chrono::DateTime::from_timestamp_millis(start)
        .context("invalid UTC day")?
        .date_naive();
    let path_segment = format!("/date={date}/");
    let mut footprint = StorageFootprint::default();
    let mut previous_last = 0;
    let mut day_count = 0;
    let mut known_packs = BTreeSet::new();
    for path in raw::list_files(&outbox.join("manifests/raw"))? {
        let key = path
            .strip_prefix(outbox)?
            .to_str()
            .context("invalid raw manifest path")?;
        let range = raw::ManifestRange::parse(key.to_owned())?;
        if range.last < first || range.first > coverage.last_sequence {
            continue;
        }
        let compressed = bounded_file(&path)?;
        let Some(receipt) = read_receipt(journal, key)? else {
            return Ok(None);
        };
        ensure!(
            receipt.bytes == compressed.len() as u64 && receipt.sha256 == sha256(&compressed),
            "raw manifest differs from upload receipt"
        );
        let manifest = raw::decode_manifest(compressed.as_slice())?;
        ensure!(
            manifest.key(&receipt.sha256) == key && range.first > previous_last,
            "raw manifest capture range conflicts with daily coverage"
        );
        previous_last = range.last;
        let in_day = manifest
            .captures
            .iter()
            .filter(|capture| (start..end).contains(&capture.scheduled_at))
            .count();
        if in_day == 0 {
            continue;
        }
        day_count += in_day as u64;
        for file in &manifest.files {
            if !file.path.contains(&path_segment) || !known_packs.insert(file.path.clone()) {
                continue;
            }
            let Some(receipt) = read_receipt(journal, &file.path)? else {
                return Ok(None);
            };
            ensure!(
                receipt.bytes == file.bytes && receipt.sha256 == file.sha256,
                "raw pack differs from upload receipt"
            );
            let per_feed = if file.path.starts_with("raw/") {
                footprint.raw_pack_bytes += file.bytes;
                &mut footprint.raw_pack_bytes_by_feed
            } else if file.path.starts_with("quarantine/") {
                footprint.quarantine_pack_bytes += file.bytes;
                &mut footprint.quarantine_pack_bytes_by_feed
            } else {
                anyhow::bail!("invalid daily raw pack path");
            };
            if manifest.schema_version == 1 {
                let (_, pack) = file
                    .path
                    .split_once("/v1/feed=")
                    .context("invalid daily raw pack path")?;
                let (feed, _) = pack
                    .split_once(&path_segment)
                    .context("raw pack does not name its feed/date")?;
                *per_feed.entry(feed.to_owned()).or_default() += file.bytes;
            } else {
                for block in &file.blocks {
                    *per_feed.entry(block.feed_id.clone()).or_default() += block.bytes;
                }
            }
        }
    }
    Ok((day_count == coverage.attempts).then_some(footprint))
}

pub(crate) fn upload_day(data: &Path, start: i64, end: i64) -> Result<UploadDay> {
    let db = readonly(data)?;
    let mut statement = db.prepare(
        "SELECT value FROM state WHERE key GLOB 'uploaded:*' AND (
             (json_extract(value,'$.verified_at') >= ?1 AND json_extract(value,'$.verified_at') < ?2)
             OR (json_extract(value,'$.uploaded_at') >= ?1 AND json_extract(value,'$.uploaded_at') < ?2)
         )",
    )?;
    let mut totals = UploadDay::default();
    let mut rows = statement.query(params![start, end])?;
    while let Some(row) = rows.next()? {
        let receipt: UploadReceipt = serde_json::from_str(&row.get::<_, String>(0)?)?;
        record_upload(&mut totals, &receipt, start, end);
    }
    Ok(totals)
}

fn record_upload(totals: &mut UploadDay, receipt: &UploadReceipt, start: i64, end: i64) {
    if (start..end).contains(&receipt.verified_at) {
        totals.verified_object_bytes += receipt.bytes;
        totals.verified_object_count += 1;
        if receipt.uploaded_at.is_none() {
            totals.verified_bytes_without_known_put_time += receipt.bytes;
        }
        let category = if receipt.key.starts_with("manifests/") {
            "manifests"
        } else {
            receipt.key.split('/').next().unwrap_or("other")
        };
        *totals
            .verified_bytes_by_kind
            .entry(category.to_owned())
            .or_default() += receipt.bytes;
    }
    if receipt
        .uploaded_at
        .is_some_and(|uploaded| (start..end).contains(&uploaded))
    {
        totals.recorded_successful_put_bytes += receipt.bytes;
        totals.recorded_successful_put_count += 1;
    }
}

fn publish_day(
    data: &Path,
    date: NaiveDate,
    marker: &ReportMarker,
    report: &DailyReport,
) -> Result<Option<PathBuf>> {
    let journal = Journal::open(data)?;
    let actual = closed_days(data)?.remove(&date).map(|day| day.coverage());
    if actual != Some(marker.coverage)
        || journal.offline_recovery_pending(report.start_ms, report.end_exclusive_ms)?
    {
        return Ok(None);
    }
    let path = data.join("outbox").join(&marker.key);
    raw::durable_write(&path, &serde_json::to_vec_pretty(report)?)?;
    journal.set_state(&report_state_key(date), &serde_json::to_string(marker)?)?;
    if !report.parquet_deadline_met {
        tracing::warn!(%date, deadline_ms = report.parquet_deadline_ms, verified_ms = report.parquet_coverage_verified_ms, "daily Parquet coverage verified after deadline");
    }
    let mut static_resolutions = BTreeMap::new();
    for linkage in report.static_linkage.values().flatten() {
        for (resolution, count) in &linkage.resolution_counts {
            *static_resolutions.entry(*resolution).or_insert(0_u64) += count;
        }
    }
    tracing::info!(
        %date,
        report_key = marker.key,
        schedule_coverage = report.schedule_coverage,
        attempts = report.journal_metrics.attempts,
        on_time = report.journal_metrics.on_time_starts,
        empty = report.journal_metrics.empty_feeds,
        parquet_deadline_met = report.parquet_deadline_met,
        raw_bytes = report.storage_by_capture_date.raw_pack_bytes,
        quarantine_bytes = report.storage_by_capture_date.quarantine_pack_bytes,
        put_bytes = report.uploads_by_receipt_date.recorded_successful_put_bytes,
        static_resolutions = ?static_resolutions,
        "daily archive report published"
    );
    Ok(Some(path))
}

fn bounded_file(path: &Path) -> Result<Vec<u8>> {
    let mut input = File::open(path)
        .with_context(|| format!("open manifest {}", path.display()))?
        .take(MAX_MANIFEST_BYTES + 1);
    let mut bytes = Vec::new();
    input.read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "manifest exceeds daily report size limit"
    );
    Ok(bytes)
}

fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator != 0).then(|| numerator as f64 / denominator as f64)
}

struct Scratch(PathBuf);

impl Scratch {
    fn create(data: &Path) -> Result<Self> {
        let path = data.join(".daily-report-stage");
        match fs::remove_dir_all(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("remove interrupted daily report scratch"),
        }
        fs::create_dir(&path).context("create daily report scratch")?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, "remove daily report scratch");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::EvictedPartition;
    use crate::model::SCHEMA_VERSION;
    use protobuf::Message;

    const HOUR_MS: i64 = 3_600_000;
    const DAY_MS: i64 = 24 * HOUR_MS;
    const EMPTY_FEED: &[u8] = b"\x0a\x05\x0a\x032.0";

    fn config() -> Result<Config> {
        let mut config = Config::from_toml(include_str!("../config/feeds.toml"))?;
        config.agencies.truncate(1);
        config.agencies[0].feeds.truncate(1);
        config.agencies[0].feeds[0].interval_seconds = 3_600;
        Ok(config)
    }

    fn observation(
        config: &Config,
        id: &str,
        scheduled_at: i64,
        payload: Option<&[u8]>,
    ) -> Capture {
        let (agency, feed) = config.active_feeds().next().unwrap();
        Capture {
            attempt_id: id.to_owned(),
            agency_id: agency.id.clone(),
            feed_id: feed.id.clone(),
            config_version: config.version.clone(),
            scheduled_at,
            started_at: Some(scheduled_at),
            completed_at: scheduled_at + 1,
            outcome: "success".to_owned(),
            http_status: Some(200),
            error_category: None,
            validation_status: "valid".to_owned(),
            feed_timestamp: None,
            gtfs_rt_version: Some("2.0".to_owned()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: payload.map(|body| body.len() as u64),
            payload_sha256: payload.map(sha256),
            entity_count: Some(0),
            collector_version: "test".to_owned(),
            schema_version: SCHEMA_VERSION,
        }
    }

    #[test]
    fn transition_counts_only_active_slots_and_preserves_offline_recovery() -> Result<()> {
        let mut config = Config::from_toml(include_str!("../config/feeds.toml"))?;
        config.profile = crate::config::Profile::All;
        let (start, end) = bounds("2026-12-17".parse()?)?;
        let boot = start + 80_427_712;
        config.feed_additions[0].activated_at_ms = Some(boot);
        let mut day = Observations::new(&config, start, end)?;
        let slots =
            |obs: &Observations| obs.schedules.values().map(|s| s.slots.len()).sum::<usize>();
        assert_eq!(slots(&day), 67 * 2_880 + 3 * 199);
        assert_eq!(
            slots(&Observations::new(&config, end, end + DAY_MS)?),
            70 * 2_880
        );

        let first = day.schedules["decatur-il-vp"].first;
        let mut row = observation(&config, "fixture", first - 30_000, None);
        row.agency_id = "decatur-il".into();
        row.feed_id = "decatur-il-vp".into();
        day.record(&row, None)?;
        assert_eq!(day.feeds["decatur-il-vp"].outside_configured_schedule, 1);
        row.scheduled_at = first;
        day.record(&row, None)?;
        assert_eq!(day.feeds["decatur-il-vp"].accounted_slots, 1);

        let mut gap = observation(&config, "restart", boot - 1, None);
        assert!(!day.versions.matches(&gap));
        gap.started_at = None;
        gap.http_status = None;
        gap.outcome = "skipped".into();
        gap.error_category = Some("offline".into());
        gap.completed_at = boot - 1;
        assert!(!day.versions.matches(&gap));
        gap.completed_at = boot;
        assert!(day.versions.matches(&gap));
        gap.config_version = "unknown".into();
        assert!(!day.versions.matches(&gap));
        gap.config_version
            .clone_from(&config.feed_additions[0].previous_version);
        assert!(day.versions.matches(&gap));
        gap.scheduled_at = boot;
        assert!(!day.versions.matches(&gap));
        Ok(())
    }

    #[test]
    fn projections_require_exact_configured_slot_coverage() -> Result<()> {
        let config = config()?;
        let (_, feed) = config.active_feeds().next().unwrap();
        let mut observations = Observations::new(&config, 0, DAY_MS)?;
        let first = observations.schedules[&feed.id].first;
        for hour in 0..24 {
            let mut capture = observation(&config, "fixture", first + hour * HOUR_MS, None);
            capture.outcome = "skipped".to_owned();
            capture.started_at = None;
            capture.error_category = Some("offline".to_owned());
            observations.record(&capture, None)?;
            assert_eq!(observations.full_schedule(), hour == 23);
        }
        assert_eq!(observations.feeds[&feed.id].gap_categories["offline"], 24);
        let mut conflicting = observation(&config, "duplicate", first, Some(EMPTY_FEED));
        conflicting.config_version = "different".to_owned();
        observations.record(
            &conflicting,
            Some(&FeedMessage::parse_from_bytes(EMPTY_FEED)?),
        )?;
        assert!(!observations.full_schedule());
        assert_eq!(observations.feeds[&feed.id].outside_configured_schedule, 1);
        assert!(
            Costs::new(&UploadDay::default(), 1, false)
                .projection_repeating_capture_day_30_times
                .is_none()
        );
        assert!(
            Costs::new(&UploadDay::default(), 1, true)
                .projection_repeating_capture_day_30_times
                .is_some()
        );
        Ok(())
    }

    #[test]
    fn receipts_distinguish_actual_put_from_verification_across_midnight() {
        let mut totals = UploadDay::default();
        for (bytes, verified_at, uploaded_at) in [
            (100, 10, None),
            (200, 30, Some(-1)),
            (300, DAY_MS + 1, Some(200)),
            (400, DAY_MS, Some(DAY_MS)),
        ] {
            record_upload(
                &mut totals,
                &UploadReceipt {
                    key: "raw/v1/example".to_owned(),
                    sha256: String::new(),
                    bytes,
                    verified_at,
                    uploaded_at,
                },
                0,
                DAY_MS,
            );
        }
        assert_eq!(totals.verified_object_bytes, 300);
        assert_eq!(totals.verified_object_count, 2);
        assert_eq!(totals.verified_bytes_without_known_put_time, 100);
        assert_eq!(totals.recorded_successful_put_bytes, 300);
        assert_eq!(totals.recorded_successful_put_count, 1);
        let costs = Costs::new(&totals, 500, false);
        assert_eq!(
            costs.recorded_put_egress_estimate_usd,
            (300.0 / BYTES_PER_GB) * EGRESS_PER_GB
        );
        assert_eq!(
            costs.canonical_capture_day_held_one_month_estimate_usd,
            (500.0 / BYTES_PER_GB) * STORAGE_PER_GB_MONTH
        );
    }

    #[test]
    fn age_counts_distinguish_missing_future_and_stale_timestamps() {
        let mut ages = AgeSummary::default();
        for timestamp in [None, Some(2_001), Some(1_880), Some(1_879)] {
            ages.record(2_000_009, timestamp, HEADER_STALE_SECONDS);
        }
        assert_eq!(
            (ages.timestamped, ages.missing, ages.future, ages.stale),
            (3, 1, 1, 1)
        );
        assert_eq!(ages.min_nonnegative_seconds, Some(120));
        assert_eq!(ages.max_nonnegative_seconds, Some(121));
    }

    #[tokio::test]
    async fn reports_require_receipts_preserve_evicted_counts_and_update_late_generation()
    -> Result<()> {
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let config = config()?;
        let date = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let mut journal = Journal::open(data.path())?;
        let first = observation(&config, "first", 1_000, Some(EMPTY_FEED));
        journal.commit(&first, Some(EMPTY_FEED))?;
        let malformed = b"invalid GTFS protocol buffer";
        let mut invalid = observation(&config, "invalid", 31_000, Some(malformed));
        invalid.outcome = "failed".to_owned();
        invalid.validation_status = "invalid".to_owned();
        invalid.error_category = Some("invalid_protobuf".to_owned());
        invalid.entity_count = None;
        invalid.gtfs_rt_version = None;
        journal.commit(&invalid, Some(malformed))?;
        assert_eq!(raw::export_page(&journal, &outbox)?, 2);
        let generations = archive::compact_test_day(&journal, &outbox, date)?;
        let source = &generations[0];
        assert!(needs_daily_reports(data.path())?);
        assert!(
            write_daily_report(data.path(), &config, None, date)
                .await?
                .is_none()
        );
        assert!(
            journal
                .get_state(&format!("report.daily.hold.v1.{date}"))?
                .is_some()
        );
        assert!(!outbox.join(REPORT_PREFIX).exists());

        let verified_at = DAY_MS + 11 * HOUR_MS;
        seed_receipts(&journal, &outbox, verified_at)?;
        journal.set_state("raw_uploaded_sequence", "2")?;
        let partition = EvictedPartition {
            agency: first.agency_id.clone(),
            date,
            manifest_key: source.strip_prefix(&outbox)?.to_str().unwrap().to_owned(),
            manifest_sha256: sha256(&fs::read(source)?),
            last_sequence: 2,
            capture_count: 2,
        };
        assert!(journal.evict_partition(&partition)?);
        assert_eq!(journal.collect_payload_garbage(8)?, 2);

        let report_path = write_daily_report(data.path(), &config, None, date)
            .await?
            .context("ready report absent")?;
        let report: serde_json::Value = serde_json::from_slice(&fs::read(&report_path)?)?;
        assert_eq!(report["journal_metrics"]["attempts"], 2);
        assert_eq!(report["schedule_coverage"], "partial_or_unproven");
        assert_eq!(report["parquet_deadline_ms"], DAY_MS + 10 * HOUR_MS);
        assert_eq!(report["parquet_deadline_met"], false);
        assert_eq!(report["parquet_coverage_verified_ms"], verified_at);
        assert_eq!(
            report["feeds"][&first.feed_id]["valid_observed_payload_bytes"],
            EMPTY_FEED.len()
        );
        assert_eq!(
            report["feeds"][&first.feed_id]["quarantined_observed_payload_bytes"],
            malformed.len()
        );
        assert_eq!(
            report["uploads_by_receipt_date"]["recorded_successful_put_bytes"],
            0
        );
        assert!(
            report["storage_by_capture_date"]["quarantine_pack_bytes"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert!(report["costs"]["projection_repeating_capture_day_30_times"].is_null());
        assert!(!needs_daily_reports(data.path())?);

        journal.allow_test_restore_space();
        archive::rehydrate_partition(&mut journal, &partition, source)?;
        let mut gap = observation(&config, "late-gap", 61_000, None);
        gap.outcome = "skipped".to_owned();
        gap.validation_status = "not_attempted".to_owned();
        gap.error_category = Some("offline".to_owned());
        gap.started_at = None;
        gap.entity_count = None;
        gap.gtfs_rt_version = None;
        journal.commit(&gap, None)?;
        assert!(needs_daily_reports(data.path())?);
        assert!(
            write_daily_report(data.path(), &config, None, date)
                .await?
                .is_none()
        );
        assert_eq!(raw::export_page(&journal, &outbox)?, 1);
        archive::compact_test_day(&journal, &outbox, date)?;
        seed_receipts(&journal, &outbox, verified_at + HOUR_MS)?;
        journal.set_state("raw_uploaded_sequence", "3")?;
        let revised = write_daily_report(data.path(), &config, None, date)
            .await?
            .context("late revision absent")?;
        assert_ne!(revised, report_path);
        assert!(report_path.is_file());
        let report: serde_json::Value = serde_json::from_slice(&fs::read(revised)?)?;
        assert_eq!(report["journal_metrics"]["attempts"], 3);
        assert_eq!(
            report["feeds"][&first.feed_id]["gap_categories"]["offline"],
            1
        );
        assert!(!needs_daily_reports(data.path())?);
        Ok(())
    }

    fn seed_receipts(journal: &Journal, outbox: &Path, when: i64) -> Result<()> {
        journal.set_state(DESTINATION_BINDING, "test-destination")?;
        for path in raw::list_files(outbox)? {
            let key = path.strip_prefix(outbox)?.to_str().unwrap();
            if !(key.starts_with("parquet/")
                || key.starts_with("raw/")
                || key.starts_with("quarantine/")
                || key.starts_with("manifests/parquet/")
                || key.starts_with("manifests/raw/"))
                || read_receipt(journal, key)?.is_some()
            {
                continue;
            }
            let bytes = fs::read(&path)?;
            let receipt = UploadReceipt {
                key: key.to_owned(),
                sha256: sha256(&bytes),
                bytes: bytes.len() as u64,
                verified_at: when,
                uploaded_at: Some(when - 1),
            };
            journal.set_state(
                &format!("uploaded:{key}"),
                &serde_json::to_string(&receipt)?,
            )?;
        }
        Ok(())
    }
}
