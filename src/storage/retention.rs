//! Read-only object retention planning from verified journal evidence.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Days, NaiveDate, TimeDelta, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Serialize;

use crate::archive::{self, ArchiveManifest};
use crate::journal::EvictedPartition;
use crate::raw;

use super::cache::{raw_pack_partition, read_local_manifest, read_raw_manifest};
use super::{DESTINATION_STATE, ParquetRestore, RESTORE_AUDIT_STATE, RestoreAudit, UploadReceipt};

const RAW_DAYS: u32 = 30;
const PAGE_LIMIT: usize = 4096;
const DEFAULT_LIMIT: usize = 256;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct RetentionPolicy {
    pub quarantine_days: u32,
    pub operational_log_days: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            quarantine_days: 30,
            operational_log_days: 14,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RetentionReport {
    pub schema_version: u32,
    pub deletion_enabled: bool,
    pub evaluated_at: DateTime<Utc>,
    pub policy: RetentionPolicy,
    pub raw_minimum_days: u32,
    pub raw_cutoff: DateTime<Utc>,
    pub quarantine_cutoff: DateTime<Utc>,
    pub operational_log_cutoff: DateTime<Utc>,
    pub next_after: Option<String>,
    pub verified_destination_binding: bool,
    pub raw_restore_sample_verified: bool,
    pub parquet_restore_sample_verified: bool,
    pub quarantine_restore_sample_verified: bool,
    pub eligible_after_review: usize,
    pub held: usize,
    pub permanent: usize,
    pub objects: Vec<ObjectPlan>,
    pub required_execution_gates: [&'static str; 3],
}

#[derive(Debug, Serialize)]
pub struct ObjectPlan {
    pub key: String,
    pub sha256: String,
    pub bytes: u64,
    pub policy: ObjectPolicy,
    pub status: ObjectStatus,
    pub uploaded_at: Option<DateTime<Utc>>,
    pub verified_at: DateTime<Utc>,
    pub latest_capture_at: Option<DateTime<Utc>>,
    pub minimum_retain_until: Option<DateTime<Utc>>,
    pub raw_manifest_count: usize,
    pub parquet_coverage: Vec<ParquetCoverage>,
    pub holds: BTreeSet<Hold>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectPolicy {
    Raw,
    Quarantine,
    DetailedOperationalLog,
    PermanentHistory,
    Unknown,
}

impl ObjectPolicy {
    fn classify(key: &str) -> Self {
        if key.starts_with("raw/") {
            Self::Raw
        } else if key.starts_with("quarantine/") {
            Self::Quarantine
        } else if key.starts_with("validation/health/") {
            Self::DetailedOperationalLog
        } else if [
            "manifests/",
            "static/",
            "parquet/",
            "schemas/",
            "validation/",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
        {
            Self::PermanentHistory
        } else {
            Self::Unknown
        }
    }

    fn days(self, policy: RetentionPolicy) -> Option<u32> {
        match self {
            Self::Raw => Some(RAW_DAYS),
            Self::Quarantine => Some(policy.quarantine_days),
            Self::DetailedOperationalLog => Some(policy.operational_log_days),
            Self::PermanentHistory | Self::Unknown => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStatus {
    EligibleAfterReview,
    Held,
    Permanent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Hold {
    NoVerifiedDestinationBinding,
    UnrecognizedObjectPolicy,
    MinimumAgeNotMet,
    RawManifestEvidenceIncomplete,
    RawManifestNotCommitted,
    MissingRawManifest,
    RawManifestDependencyConflict,
    CaptureMembershipUnverifiable,
    RawUploadWatermarkBehind,
    UtcPartitionStillOpen,
    LatestPartitionCoverageIncomplete,
    MissingCommittedParquetCoverage,
    ParquetCoverageUnverifiable,
    CaptureOutsideParquetCoverage,
    RawRestoreSampleMissing,
    ParquetRestoreSampleMissing,
    QuarantineRestoreSampleMissing,
}

#[derive(Clone, Debug, Serialize)]
pub struct ParquetCoverage {
    pub agency: String,
    pub date: NaiveDate,
    pub manifest_key: String,
    pub manifest_sha256: String,
    pub capture_count: u64,
    pub first_sequence: i64,
    pub last_sequence: i64,
}

#[derive(Clone, Debug)]
enum Coverage {
    Verified(ParquetCoverage),
    Held(Hold),
}

#[derive(Default)]
struct RestoreEvidence {
    raw: bool,
    parquet: bool,
    quarantine: bool,
}

#[derive(Default)]
struct PackEvidence {
    committed_parents: usize,
    latest_capture_ms: Option<i64>,
    ranges: BTreeMap<(String, NaiveDate), SequenceRange>,
    holds: BTreeSet<Hold>,
}

#[derive(Clone, Copy)]
struct SequenceRange {
    lower: i64,
    upper: i64,
}

struct PlanInput {
    receipt: UploadReceipt,
    policy: ObjectPolicy,
    pack: Option<PackEvidence>,
}

struct EvidenceDb(Connection);

impl EvidenceDb {
    fn open(path: &Path) -> Result<Option<Self>> {
        if !path.try_exists()? {
            return Ok(None);
        }
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("BEGIN")?;
        Ok(Some(Self(db)))
    }

    fn state(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .0
            .query_row("SELECT value FROM state WHERE key = ?1", [key], |row| {
                row.get(0)
            })
            .optional()?)
    }

    fn receipt(&self, key: &str) -> Result<Option<UploadReceipt>> {
        self.state(&format!("uploaded:{key}"))?
            .map(|value| parse_receipt(key, &value))
            .transpose()
    }

    fn receipts_after(&self, after: Option<&str>, limit: usize) -> Result<Vec<UploadReceipt>> {
        let mut stmt = self.0.prepare(
            "SELECT key,value FROM state WHERE key GLOB 'uploaded:*' AND key > ?1 ORDER BY key LIMIT ?2",
        )?;
        let rows = stmt.query_map(
            params![
                format!("uploaded:{}", after.unwrap_or_default()),
                i64::try_from(limit)?
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?;
        rows.map(|row| {
            let (key, value) = row?;
            parse_receipt(
                key.strip_prefix("uploaded:")
                    .context("invalid upload receipt namespace")?,
                &value,
            )
        })
        .collect()
    }
}

fn parse_receipt(key: &str, value: &str) -> Result<UploadReceipt> {
    let receipt: UploadReceipt = serde_json::from_str(value)?;
    ensure!(
        receipt.key == key
            && receipt.sha256.len() == 64
            && receipt
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')),
        "invalid upload receipt"
    );
    Ok(receipt)
}

/// Reports the first page with the default retention policy.
pub fn retention_report(data_dir: &Path) -> Result<RetentionReport> {
    retention_report_page(data_dir, None, DEFAULT_LIMIT)
}

/// Reports a deterministic page of known remote objects. This never mutates the archive.
pub fn retention_report_page(
    data_dir: &Path,
    after: Option<&str>,
    limit: usize,
) -> Result<RetentionReport> {
    retention_report_with_policy(data_dir, after, limit, RetentionPolicy::default())
}

pub fn retention_report_with_policy(
    data_dir: &Path,
    after: Option<&str>,
    limit: usize,
    policy: RetentionPolicy,
) -> Result<RetentionReport> {
    report(data_dir, after, limit, policy, Utc::now())
}

fn report(
    data_dir: &Path,
    after: Option<&str>,
    limit: usize,
    policy: RetentionPolicy,
    now: DateTime<Utc>,
) -> Result<RetentionReport> {
    ensure!(
        (1..=PAGE_LIMIT).contains(&limit),
        "retention page limit must be between 1 and {PAGE_LIMIT}"
    );
    ensure!(
        policy.quarantine_days > 0 && policy.operational_log_days > 0,
        "retention periods must be positive"
    );
    let cutoff = |days: u32| -> Result<_> {
        now.checked_sub_days(Days::new(u64::from(days)))
            .context("retention cutoff exceeds supported date range")
    };
    let mut report = RetentionReport {
        schema_version: 1,
        deletion_enabled: false,
        evaluated_at: now,
        policy,
        raw_minimum_days: RAW_DAYS,
        raw_cutoff: cutoff(RAW_DAYS)?,
        quarantine_cutoff: cutoff(policy.quarantine_days)?,
        operational_log_cutoff: cutoff(policy.operational_log_days)?,
        next_after: None,
        verified_destination_binding: false,
        raw_restore_sample_verified: false,
        parquet_restore_sample_verified: false,
        quarantine_restore_sample_verified: false,
        eligible_after_review: 0,
        held: 0,
        permanent: 0,
        objects: Vec::new(),
        required_execution_gates: [
            "seven-day measurements and production retention approval",
            "verified committed object coverage and current restore evidence",
            "separate restricted deletion credentials",
        ],
    };
    let Some(db) = EvidenceDb::open(&data_dir.join("archive.sqlite"))? else {
        return Ok(report);
    };
    let mut receipts = db.receipts_after(after, limit + 1)?;
    if receipts.len() > limit {
        receipts.truncate(limit);
        report.next_after = receipts.last().map(|receipt| receipt.key.clone());
    }
    report.verified_destination_binding = db.state(DESTINATION_STATE)?.is_some();
    let audit = if report.verified_destination_binding {
        restore_evidence(&db, now)?
    } else {
        RestoreEvidence::default()
    };
    report.raw_restore_sample_verified = audit.raw;
    report.parquet_restore_sample_verified = audit.parquet;
    report.quarantine_restore_sample_verified = audit.quarantine;

    let outbox = data_dir.join("outbox");
    let mut input = BTreeMap::new();
    for receipt in receipts {
        let policy = ObjectPolicy::classify(&receipt.key);
        let pack = matches!(policy, ObjectPolicy::Raw | ObjectPolicy::Quarantine)
            .then(PackEvidence::default);
        input.insert(
            receipt.key.clone(),
            PlanInput {
                receipt,
                policy,
                pack,
            },
        );
    }
    if input.values().any(|input| input.pack.is_some()) {
        collect_raw_evidence(&db, &outbox, &mut input)?;
    }
    let mut coverage = BTreeMap::new();
    for object in input.into_values() {
        let row = plan_object(&db, &outbox, &report, &audit, &mut coverage, object)?;
        match row.status {
            ObjectStatus::EligibleAfterReview => report.eligible_after_review += 1,
            ObjectStatus::Held => report.held += 1,
            ObjectStatus::Permanent => report.permanent += 1,
        }
        report.objects.push(row);
    }
    Ok(report)
}

fn restore_evidence(db: &EvidenceDb, now: DateTime<Utc>) -> Result<RestoreEvidence> {
    let Some(state) = db.state(RESTORE_AUDIT_STATE)? else {
        return Ok(RestoreEvidence::default());
    };
    let audit: RestoreAudit = serde_json::from_str(&state)?;
    if audit.schema_version != 1 || audit.date > now.date_naive() || audit.completed_at > now {
        return Ok(RestoreEvidence::default());
    }
    let manifest = matches_digest(db, &audit.raw_manifest_key, &audit.raw_manifest_sha256)?;
    let mut evidence = RestoreEvidence::default();
    if manifest {
        for sample in &audit.raw_samples {
            if matches_digest(db, &sample.pack_key, &sample.pack_sha256)? {
                evidence.raw |= sample.valid_capture
                    && sample.protobuf_valid
                    && sample.pack_key.starts_with("raw/");
                evidence.quarantine |=
                    !sample.valid_capture && sample.pack_key.starts_with("quarantine/");
            }
        }
    }
    if let ParquetRestore::Verified {
        manifest_key,
        manifest_sha256,
        verified_shards,
        ..
    } = &audit.parquet
    {
        evidence.parquet =
            *verified_shards > 0 && matches_digest(db, manifest_key, manifest_sha256)?;
    }
    Ok(evidence)
}

fn matches_digest(db: &EvidenceDb, key: &str, digest: &str) -> Result<bool> {
    Ok(db
        .receipt(key)?
        .is_some_and(|receipt| receipt.sha256 == digest))
}

fn collect_raw_evidence(
    db: &EvidenceDb,
    outbox: &Path,
    input: &mut BTreeMap<String, PlanInput>,
) -> Result<()> {
    let dirs = raw::list_files(&outbox.join("manifests/raw"))?;
    let verified_count: i64 = db.0.query_row(
        "SELECT COUNT(*) FROM state WHERE key GLOB 'uploaded:manifests/raw/v[12]/*'",
        [],
        |row| row.get(0),
    )?;
    let watermark = db
        .state("raw_uploaded_sequence")?
        .map(|value| value.parse::<i64>())
        .transpose()?
        .unwrap_or(0);
    let mut local_verified = 0_i64;
    let mut failed_scan = false;
    for path in dirs {
        let key = path
            .strip_prefix(outbox)?
            .to_str()
            .context("non-UTF8 raw manifest path")?;
        let verified = db.receipt(key)?;
        local_verified += i64::from(verified.is_some());
        let pending;
        let receipt = match verified.as_ref() {
            Some(receipt) => receipt,
            None => {
                let hash = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix(".json.zst"))
                    .and_then(|name| name.rsplit_once('-'))
                    .map(|(_, hash)| hash);
                let Some(hash) = hash else {
                    failed_scan = true;
                    continue;
                };
                pending = UploadReceipt {
                    key: key.to_owned(),
                    sha256: hash.to_owned(),
                    bytes: path.metadata()?.len(),
                    verified_at: 0,
                    uploaded_at: None,
                };
                &pending
            }
        };
        let manifest = match read_raw_manifest(&path, receipt) {
            Ok(manifest) => manifest,
            Err(_) => {
                failed_scan = true;
                continue;
            }
        };
        let mut seen = BTreeSet::new();
        for file in &manifest.files {
            let Some(target) = input.get_mut(&file.path) else {
                continue;
            };
            let Some(pack) = target.pack.as_mut() else {
                continue;
            };
            if !seen.insert(file.path.as_str())
                || file.sha256 != target.receipt.sha256
                || file.bytes != target.receipt.bytes
            {
                pack.holds.insert(Hold::RawManifestDependencyConflict);
                continue;
            }
            if verified.is_some() {
                pack.committed_parents += 1;
            } else {
                pack.holds.insert(Hold::RawManifestNotCommitted);
            }
            if manifest.last_sequence > watermark {
                pack.holds.insert(Hold::RawUploadWatermarkBehind);
            }
            let Ok((day, feed, valid)) = raw_pack_partition(&file.path) else {
                pack.holds.insert(Hold::CaptureMembershipUnverifiable);
                continue;
            };
            accumulate_captures(pack, &manifest, day, feed, valid)?;
        }
    }
    if local_verified != verified_count || failed_scan {
        for entry in input.values_mut() {
            if let Some(pack) = entry.pack.as_mut() {
                pack.holds.insert(Hold::RawManifestEvidenceIncomplete);
            }
        }
    }
    Ok(())
}

fn accumulate_captures(
    pack: &mut PackEvidence,
    manifest: &raw::RawManifest,
    day: NaiveDate,
    feed: Option<&str>,
    valid: bool,
) -> Result<()> {
    let mut found = false;
    let width = i64::try_from(manifest.captures.len())?;
    for (index, capture) in manifest.captures.iter().enumerate() {
        if feed.is_some_and(|id| capture.feed_id != id)
            || capture.is_valid() != valid
            || capture.payload_sha256.is_none()
        {
            continue;
        }
        let Some(scheduled) = DateTime::from_timestamp_millis(capture.scheduled_at) else {
            pack.holds.insert(Hold::CaptureMembershipUnverifiable);
            continue;
        };
        if scheduled.date_naive() != day {
            continue;
        }
        found = true;
        let latest = capture.scheduled_at.max(capture.completed_at);
        pack.latest_capture_ms = Some(pack.latest_capture_ms.map_or(latest, |old| old.max(latest)));
        let index = i64::try_from(index)?;
        // The raw page orders records by sequence, even when a page has gaps.
        let lower = manifest
            .first_sequence
            .checked_add(index)
            .context("capture sequence overflow")?;
        let upper = manifest
            .last_sequence
            .checked_sub(width - index - 1)
            .context("capture sequence underflow")?;
        pack.ranges
            .entry((capture.agency_id.clone(), day))
            .and_modify(|range| {
                range.lower = range.lower.min(lower);
                range.upper = range.upper.max(upper);
            })
            .or_insert(SequenceRange { lower, upper });
    }
    if !found {
        pack.holds.insert(Hold::CaptureMembershipUnverifiable);
    }
    Ok(())
}

fn plan_object(
    db: &EvidenceDb,
    outbox: &Path,
    report: &RetentionReport,
    audit: &RestoreEvidence,
    coverages: &mut BTreeMap<(String, NaiveDate), Coverage>,
    input: PlanInput,
) -> Result<ObjectPlan> {
    let now = report.evaluated_at;
    let mut plan = ObjectPlan {
        key: input.receipt.key,
        sha256: input.receipt.sha256,
        bytes: input.receipt.bytes,
        policy: input.policy,
        status: ObjectStatus::Held,
        uploaded_at: input.receipt.uploaded_at.map(timestamp).transpose()?,
        verified_at: timestamp(input.receipt.verified_at)?,
        latest_capture_at: None,
        minimum_retain_until: None,
        raw_manifest_count: 0,
        parquet_coverage: Vec::new(),
        holds: BTreeSet::new(),
    };
    if input.policy == ObjectPolicy::PermanentHistory {
        plan.status = ObjectStatus::Permanent;
        return Ok(plan);
    }
    if !report.verified_destination_binding {
        plan.holds.insert(Hold::NoVerifiedDestinationBinding);
    }
    if input.policy == ObjectPolicy::Unknown {
        plan.holds.insert(Hold::UnrecognizedObjectPolicy);
    }
    if let Some(pack) = input.pack {
        plan.raw_manifest_count = pack.committed_parents;
        plan.holds.extend(pack.holds);
        if pack.committed_parents == 0 {
            plan.holds.insert(Hold::MissingRawManifest);
        }
        if !audit.raw {
            plan.holds.insert(Hold::RawRestoreSampleMissing);
        }
        if !audit.parquet {
            plan.holds.insert(Hold::ParquetRestoreSampleMissing);
        }
        if input.policy == ObjectPolicy::Quarantine && !audit.quarantine {
            plan.holds.insert(Hold::QuarantineRestoreSampleMissing);
        }
        plan.latest_capture_at = pack.latest_capture_ms.map(timestamp).transpose()?;
        for ((agency, date), range) in pack.ranges {
            if date >= now.date_naive() {
                plan.holds.insert(Hold::UtcPartitionStillOpen);
                continue;
            }
            let lookup = (agency, date);
            let coverage = coverages.entry(lookup.clone()).or_insert_with(|| {
                partition_coverage(db, outbox, &lookup.0, lookup.1)
                    .unwrap_or(Coverage::Held(Hold::ParquetCoverageUnverifiable))
            });
            match coverage {
                Coverage::Held(reason) => {
                    plan.holds.insert(*reason);
                }
                Coverage::Verified(coverage) => {
                    if range.lower < coverage.first_sequence || range.upper > coverage.last_sequence
                    {
                        plan.holds.insert(Hold::CaptureOutsideParquetCoverage);
                    }
                    plan.parquet_coverage.push(coverage.clone());
                }
            }
        }
    }
    if let Some(days) = input.policy.days(report.policy) {
        let upload_reference = plan.uploaded_at.unwrap_or(plan.verified_at);
        let age_from = plan
            .latest_capture_at
            .map_or(upload_reference, |capture| upload_reference.max(capture));
        let until = age_from
            .checked_add_signed(TimeDelta::days(i64::from(days)))
            .context("object retention date out of range")?;
        plan.minimum_retain_until = Some(until);
        if now < until {
            plan.holds.insert(Hold::MinimumAgeNotMet);
        }
    }
    if plan.holds.is_empty() {
        plan.status = ObjectStatus::EligibleAfterReview;
    }
    Ok(plan)
}

fn timestamp(timestamp: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(timestamp).context("invalid retention timestamp")
}

fn partition_coverage(
    db: &EvidenceDb,
    outbox: &Path,
    agency: &str,
    day: NaiveDate,
) -> Result<Coverage> {
    let bounds = |day: NaiveDate| -> Result<_> {
        Ok(day
            .and_hms_opt(0, 0, 0)
            .context("invalid archive date")?
            .and_utc()
            .timestamp_millis())
    };
    let start = bounds(day)?;
    let end = bounds(day.succ_opt().context("invalid next archive day")?)?;
    let (count, first, last): (i64, Option<i64>, Option<i64>) = db.0.query_row(
        "SELECT COUNT(*), MIN(sequence), MAX(sequence) FROM captures
         WHERE agency_id = ?1 AND scheduled_at >= ?2 AND scheduled_at < ?3",
        params![agency, start, end],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let marker: Option<String> =
        db.0.query_row(
            "SELECT record FROM evicted_partitions WHERE agency = ?1 AND date = ?2",
            params![agency, day.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(marker) = marker {
        if count != 0 {
            return Ok(Coverage::Held(Hold::LatestPartitionCoverageIncomplete));
        }
        let marker: EvictedPartition = serde_json::from_str(&marker)?;
        let path = outbox.join(&marker.manifest_key);
        let Some((manifest, receipt)) = committed_parquet(db, outbox, &path)? else {
            return Ok(Coverage::Held(Hold::MissingCommittedParquetCoverage));
        };
        ensure!(
            manifest.agency == agency
                && manifest.date == day
                && manifest.capture_count == marker.capture_count
                && manifest.last_sequence == marker.last_sequence
                && receipt.sha256 == marker.manifest_sha256,
            "eviction marker disagrees with retained Parquet generation"
        );
        let validation = db.state(&format!("local_cache_validated:{}", receipt.key))?;
        if validation.as_deref() != Some(receipt.sha256.as_str()) {
            return Ok(Coverage::Held(Hold::ParquetCoverageUnverifiable));
        }
        return Ok(Coverage::Verified(parquet_coverage(manifest, receipt)));
    }
    if count == 0 {
        return Ok(Coverage::Held(Hold::MissingCommittedParquetCoverage));
    }

    ensure!(
        !agency.is_empty()
            && agency
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "invalid retention agency"
    );
    let directory = outbox.join(format!("manifests/parquet/v1/agency={agency}/date={day}"));
    for path in raw::list_files(&directory)? {
        let Some((manifest, receipt)) = committed_parquet(db, outbox, &path)? else {
            continue;
        };
        ensure!(
            manifest.agency == agency && manifest.date == day,
            "Parquet manifest partition mismatch"
        );
        if manifest.capture_count != u64::try_from(count)?
            || Some(manifest.first_sequence) != first
            || Some(manifest.last_sequence) != last
        {
            continue;
        }
        let validation = db.state(&format!("local_cache_validated:{}", receipt.key))?;
        if validation.as_deref() != Some(receipt.sha256.as_str()) {
            archive::validate(&path)?;
        }
        return Ok(Coverage::Verified(parquet_coverage(manifest, receipt)));
    }
    Ok(Coverage::Held(Hold::LatestPartitionCoverageIncomplete))
}

fn committed_parquet(
    db: &EvidenceDb,
    outbox: &Path,
    path: &Path,
) -> Result<Option<(ArchiveManifest, UploadReceipt)>> {
    let relative = path.strip_prefix(outbox)?;
    ensure!(
        relative
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_))),
        "unsafe Parquet manifest path"
    );
    let key = path
        .strip_prefix(outbox)?
        .to_str()
        .context("invalid Parquet manifest key")?;
    if !key.starts_with("manifests/parquet/v1/") || !path.try_exists()? {
        return Ok(None);
    }
    let Some(receipt) = db.receipt(key)? else {
        return Ok(None);
    };
    read_local_manifest(path, &receipt)?;
    let manifest = archive::read_manifest_metadata(path)?;
    for file in &manifest.files {
        let Some(verified) = db.receipt(&file.path)? else {
            return Ok(None);
        };
        ensure!(
            verified.sha256 == file.sha256 && verified.bytes == file.bytes,
            "Parquet shard receipt disagrees with committed manifest"
        );
    }
    Ok(Some((manifest, receipt)))
}

fn parquet_coverage(manifest: ArchiveManifest, receipt: UploadReceipt) -> ParquetCoverage {
    ParquetCoverage {
        agency: manifest.agency,
        date: manifest.date,
        manifest_key: receipt.key,
        manifest_sha256: receipt.sha256,
        capture_count: manifest.capture_count,
        first_sequence: manifest.first_sequence,
        last_sequence: manifest.last_sequence,
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::Arc};

    use object_store::{ObjectStoreExt, memory::InMemory, path::Path as ObjectPath};

    use super::*;
    use crate::journal::Journal;
    use crate::model::{Capture, sha256};
    use crate::storage::{UploadDestination, audit::audit_for_day, upload_fixture};

    const VALID: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x01";
    const INVALID: &[u8] = b"\x0a\x07\x0a";

    fn capture(id: &str, scheduled_at: i64, valid: bool) -> Capture {
        let payload = if valid { VALID } else { INVALID };
        Capture {
            attempt_id: id.to_owned(),
            agency_id: "sample".to_owned(),
            feed_id: "sample-alerts".to_owned(),
            config_version: "test".to_owned(),
            scheduled_at,
            started_at: Some(scheduled_at),
            completed_at: scheduled_at + 1,
            outcome: if valid { "success" } else { "failed" }.to_owned(),
            http_status: Some(200),
            error_category: (!valid).then(|| "invalid_protobuf".to_owned()),
            validation_status: if valid { "valid" } else { "invalid" }.to_owned(),
            feed_timestamp: valid.then_some(1),
            gtfs_rt_version: valid.then(|| "2.0".to_owned()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: Some(payload.len() as u64),
            payload_sha256: Some(sha256(payload)),
            entity_count: valid.then_some(0),
            collector_version: "test".to_owned(),
            schema_version: 1,
        }
    }

    #[tokio::test]
    async fn dry_run_requires_minimum_age_complete_latest_coverage_and_restore_evidence()
    -> Result<()> {
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let store = InMemory::new();
        let destination = Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: sha256(b"retention-fixture-destination"),
        });
        let mut journal = Journal::open(data.path())?;
        journal.commit(&capture("good", 1000, true), Some(VALID))?;
        journal.commit(&capture("quarantined", 1001, false), Some(INVALID))?;
        raw::export_page(&journal, &outbox)?;
        let generation =
            archive::compact_test_day(&journal, &outbox, DateTime::UNIX_EPOCH.date_naive())?
                .pop()
                .context("fixture needs a committed generation")?;
        let manifest_bytes = fs::read(&generation)?;
        let manifest_key = generation.strip_prefix(&outbox)?.to_str().unwrap();
        raw::durable_write(
            &outbox.join("validation/health/fixture.json"),
            b"{\"health\":true}",
        )?;
        raw::durable_write(
            &outbox.join("validation/reports/daily/v1/fixture.json"),
            &serde_json::to_vec(&serde_json::json!({
                "parquet_sources": [{
                    "agency": "sample",
                    "manifest_key": manifest_key,
                    "manifest_sha256": sha256(&manifest_bytes),
                    "manifest_bytes": manifest_bytes.len(),
                }],
                "static_linkage": {"sample": null},
            }))?,
        )?;
        upload_fixture(data.path(), Arc::clone(&destination)).await?;

        let now = Utc::now();
        let mature = now + TimeDelta::days(31);
        let held = report(data.path(), None, 256, RetentionPolicy::default(), mature)?;
        for raw in held
            .objects
            .iter()
            .filter(|row| matches!(row.policy, ObjectPolicy::Raw | ObjectPolicy::Quarantine))
        {
            assert!(raw.holds.contains(&Hold::RawRestoreSampleMissing));
            assert!(raw.holds.contains(&Hold::ParquetRestoreSampleMissing));
        }

        assert!(
            audit_for_day(data.path(), &destination, now.date_naive(), |_| Ok(0))
                .await?
                .is_some()
        );
        let fresh = report(
            data.path(),
            None,
            256,
            RetentionPolicy::default(),
            Utc::now(),
        )?;
        assert!(
            fresh.raw_restore_sample_verified
                && fresh.parquet_restore_sample_verified
                && fresh.quarantine_restore_sample_verified
        );
        let fresh_raw = fresh
            .objects
            .iter()
            .find(|row| row.policy == ObjectPolicy::Raw)
            .unwrap();
        assert_eq!(fresh_raw.status, ObjectStatus::Held);
        assert!(fresh_raw.holds.contains(&Hold::MinimumAgeNotMet));
        assert_eq!(fresh_raw.parquet_coverage.len(), 1);
        assert_eq!(fresh_raw.parquet_coverage[0].capture_count, 2);

        let ready = report(data.path(), None, 256, RetentionPolicy::default(), mature)?;
        assert!(!ready.deletion_enabled);
        assert!(
            ready
                .objects
                .iter()
                .any(|row| row.policy == ObjectPolicy::Raw
                    && row.status == ObjectStatus::EligibleAfterReview)
        );
        assert!(
            ready
                .objects
                .iter()
                .any(|row| row.policy == ObjectPolicy::Quarantine
                    && row.status == ObjectStatus::EligibleAfterReview)
        );
        assert!(
            ready
                .objects
                .iter()
                .any(|row| row.policy == ObjectPolicy::DetailedOperationalLog
                    && row.status == ObjectStatus::EligibleAfterReview)
        );
        assert!(
            ready
                .objects
                .iter()
                .any(|row| row.key.starts_with("validation/reports/daily/")
                    && row.status == ObjectStatus::Permanent)
        );
        let customized = report(
            data.path(),
            None,
            256,
            RetentionPolicy {
                quarantine_days: 60,
                ..RetentionPolicy::default()
            },
            mature,
        )?;
        let quarantine = customized
            .objects
            .iter()
            .find(|row| row.policy == ObjectPolicy::Quarantine)
            .unwrap();
        assert!(quarantine.holds.contains(&Hold::MinimumAgeNotMet));

        let page = report(data.path(), None, 1, RetentionPolicy::default(), mature)?;
        let next = report(
            data.path(),
            page.next_after.as_deref(),
            1,
            RetentionPolicy::default(),
            mature,
        )?;
        assert_eq!(page.objects.len(), 1);
        assert_eq!(next.objects.len(), 1);
        assert!(page.objects[0].key < next.objects[0].key);

        journal.commit(&capture("late", 2000, true), Some(VALID))?;
        let stale = report(data.path(), None, 256, RetentionPolicy::default(), mature)?;
        let raw = stale
            .objects
            .iter()
            .find(|row| row.policy == ObjectPolicy::Raw)
            .unwrap();
        assert!(raw.holds.contains(&Hold::LatestPartitionCoverageIncomplete));
        assert_eq!(raw.status, ObjectStatus::Held);
        assert!(outbox.join(&raw.key).is_file());
        assert!(store.head(&ObjectPath::parse(&raw.key)?).await.is_ok());

        let manifest = raw::list_files(&outbox.join("manifests/raw/v2"))?
            .pop()
            .unwrap();
        fs::remove_file(manifest)?;
        let incomplete = report(data.path(), None, 256, RetentionPolicy::default(), mature)?;
        let raw = incomplete
            .objects
            .iter()
            .find(|row| row.policy == ObjectPolicy::Raw)
            .unwrap();
        assert!(raw.holds.contains(&Hold::RawManifestEvidenceIncomplete));
        assert!(raw.holds.contains(&Hold::MissingRawManifest));
        Ok(())
    }

    #[test]
    fn retention_policy_and_page_limits_are_validated() -> Result<()> {
        assert_eq!(
            ObjectPolicy::classify("schemas/v1/captures.json"),
            ObjectPolicy::PermanentHistory
        );
        let data = tempfile::tempdir()?;
        assert!(retention_report_page(data.path(), None, 0).is_err());
        assert!(
            retention_report_with_policy(
                data.path(),
                None,
                20,
                RetentionPolicy {
                    quarantine_days: 0,
                    ..RetentionPolicy::default()
                }
            )
            .is_err()
        );
        assert!(retention_report(data.path())?.objects.is_empty());
        assert!(!data.path().join("archive.sqlite").exists());
        Ok(())
    }
}
