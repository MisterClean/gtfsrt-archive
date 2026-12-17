use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use fs2::FileExt;
use futures_util::StreamExt;
use protobuf::Message;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::archive::{self, ArchiveManifest};
use crate::journal::Journal;
use crate::model::{Capture, sha256};
use crate::proto::gtfs_realtime::FeedMessage;
use crate::raw::{self, RawManifest};

use super::{DESTINATION_STATE, MAX_MANIFEST_BYTES, UploadDestination, UploadReceipt, receipt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};

pub const RESTORE_AUDIT_STATE: &str = "last_remote_restore_audit";

const MAX_PACKS_PER_AUDIT: usize = 12;
const MAX_PARQUET_SAMPLE_BYTES: u64 = 512 * 1024 * 1024;
const RAW_MANIFEST_RECEIPTS: &str = "uploaded:manifests/raw/v[12]/*";
const PARQUET_MANIFEST_RECEIPTS: &str = "uploaded:manifests/parquet/v1/*";

#[derive(Debug, Serialize, Deserialize)]
pub struct RestoreAudit {
    pub schema_version: u32,
    pub date: NaiveDate,
    pub completed_at: DateTime<Utc>,
    pub raw_manifest_key: String,
    pub raw_manifest_sha256: String,
    pub raw_samples: Vec<RawRestoreSample>,
    pub parquet: ParquetRestore,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RawRestoreSample {
    pub attempt_id: String,
    pub feed_id: String,
    pub pack_key: String,
    pub pack_sha256: String,
    pub payload_sha256: String,
    pub payload_bytes: u64,
    pub valid_capture: bool,
    pub protobuf_valid: bool,
    pub entity_count: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ParquetRestore {
    NoCommittedManifest,
    NoSampleWithValidCaptures,
    NoSampleWithinDiskLimit,
    Verified {
        manifest_key: String,
        manifest_sha256: String,
        attempt_id: String,
        payload_sha256: String,
        payload_bytes: u64,
        verified_shards: usize,
    },
}

struct AuditWork {
    data_dir: PathBuf,
    scratch: PathBuf,
    reserve_bytes: u64,
    raw_receipts: Vec<UploadReceipt>,
    parquet_receipts: Vec<UploadReceipt>,
    raw_report: Option<RestoreAudit>,
    _lock: File,
}

impl AuditWork {
    fn has_space(&self, bytes: u64) -> Result<bool> {
        Ok(fs2::available_space(&self.scratch)? >= self.reserve_bytes.saturating_add(bytes))
    }

    fn check_space(&self, bytes: u64) -> Result<()> {
        ensure!(
            self.has_space(bytes)?,
            "disk pressure: restore audit paused to protect the 15% volume reserve"
        );
        Ok(())
    }
}

impl Drop for AuditWork {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.scratch)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "could not clean restore audit staging directory");
        }
    }
}

/// Restores committed remote samples once per UTC date and records successful evidence.
/// Returns None when the date is already verified or no committed valid raw sample is available.
pub async fn audit_remote_restore(
    data_dir: &Path,
    destination: &UploadDestination,
) -> Result<Option<RestoreAudit>> {
    audit_for_day(data_dir, destination, Utc::now().date_naive(), |path| {
        Ok(fs2::total_space(path)?.saturating_mul(15).div_ceil(100))
    })
    .await
}

pub(super) async fn audit_for_day(
    data_dir: &Path,
    destination: &UploadDestination,
    date: NaiveDate,
    disk_reserve: fn(&Path) -> io::Result<u64>,
) -> Result<Option<RestoreAudit>> {
    let data = data_dir.to_path_buf();
    let fingerprint = destination.fingerprint.clone();
    let Some(mut work) =
        tokio::task::spawn_blocking(move || prepare(data, date, &fingerprint, disk_reserve))
            .await??
    else {
        return Ok(None);
    };

    let store = destination.store.as_ref();
    let upgrading = work.raw_report.is_some();
    let (raw_manifest_key, raw_manifest_sha256, raw_samples) = match work.raw_report.take() {
        Some(report) => (
            report.raw_manifest_key,
            report.raw_manifest_sha256,
            report.raw_samples,
        ),
        None => {
            let Some((manifest, samples)) = restore_raw_samples(&work, store).await? else {
                return Ok(None);
            };
            (manifest.key.clone(), manifest.sha256.clone(), samples)
        }
    };
    let parquet = restore_parquet_sample(&work, store).await?;
    if upgrading && !matches!(parquet, ParquetRestore::Verified { .. }) {
        return Ok(None);
    }
    let report = RestoreAudit {
        schema_version: 1,
        date,
        completed_at: Utc::now(),
        raw_manifest_key,
        raw_manifest_sha256,
        raw_samples,
        parquet,
    };
    let report = tokio::task::spawn_blocking(move || -> Result<_> {
        let serialized = serde_json::to_string(&report)?;
        let path = if upgrading {
            parquet_report_path(&work.data_dir, date)
        } else {
            report_path(&work.data_dir, date)
        };
        raw::durable_write(&path, serialized.as_bytes())?;
        Journal::open(&work.data_dir)?.set_state(RESTORE_AUDIT_STATE, &serialized)?;
        Ok(report)
    })
    .await??;
    Ok(Some(report))
}

fn prepare(
    data_dir: PathBuf,
    date: NaiveDate,
    fingerprint: &str,
    disk_reserve: fn(&Path) -> io::Result<u64>,
) -> Result<Option<AuditWork>> {
    let journal = Journal::open(&data_dir)?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(data_dir.join("restore-audit.lock"))?;
    lock.try_lock_exclusive()
        .context("another remote restore audit is running")?;

    let Some(bound) = journal.get_state(DESTINATION_STATE)? else {
        return Ok(None);
    };
    ensure!(
        bound == fingerprint,
        "restore audit destination differs from journal binding"
    );
    let mut raw_report = None;
    if let Some(value) = journal.get_state(RESTORE_AUDIT_STATE)? {
        let previous: RestoreAudit = serde_json::from_str(&value)?;
        if previous.date > date {
            return Ok(None);
        }
        if previous.date == date {
            if matches!(previous.parquet, ParquetRestore::Verified { .. }) {
                return Ok(None);
            }
            raw_report = Some(previous);
        }
    }
    // A crash after the immutable report write can leave only the cursor behind.
    if let Some((report, serialized)) = read_report(&parquet_report_path(&data_dir, date), date)? {
        ensure!(
            matches!(report.parquet, ParquetRestore::Verified { .. }),
            "invalid supplemental restore audit report"
        );
        journal.set_state(RESTORE_AUDIT_STATE, &serialized)?;
        return Ok(None);
    }
    if raw_report.is_none()
        && let Some((report, serialized)) = read_report(&report_path(&data_dir, date), date)?
    {
        journal.set_state(RESTORE_AUDIT_STATE, &serialized)?;
        if matches!(report.parquet, ParquetRestore::Verified { .. }) {
            return Ok(None);
        }
        raw_report = Some(report);
    }
    let db = open_readonly(&data_dir)?;
    let parquet_receipts = recent_receipts(&db, PARQUET_MANIFEST_RECEIPTS)?;
    let raw_receipts = if raw_report.is_some() {
        if parquet_receipts.is_empty() {
            return Ok(None);
        }
        Vec::new()
    } else {
        let receipts = recent_receipts(&db, RAW_MANIFEST_RECEIPTS)?;
        if receipts.is_empty() {
            return Ok(None);
        }
        receipts
    };

    let scratch = data_dir.join(".restore-audit");
    match fs::remove_dir_all(&scratch) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let reserve_bytes = disk_reserve(&data_dir)?;
    fs::create_dir(&scratch)?;
    Ok(Some(AuditWork {
        data_dir,
        scratch,
        reserve_bytes,
        raw_receipts,
        parquet_receipts,
        raw_report,
        _lock: lock,
    }))
}

fn report_path(data_dir: &Path, date: NaiveDate) -> PathBuf {
    data_dir.join(format!("outbox/validation/restore/{date}.json"))
}

fn parquet_report_path(data_dir: &Path, date: NaiveDate) -> PathBuf {
    data_dir.join(format!("outbox/validation/restore/{date}-parquet.json"))
}

fn read_report(path: &Path, date: NaiveDate) -> Result<Option<(RestoreAudit, String)>> {
    let serialized = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let report: RestoreAudit = serde_json::from_str(&serialized)?;
    ensure!(
        report.date == date
            && report
                .raw_samples
                .iter()
                .any(|sample| sample.valid_capture && sample.protobuf_valid),
        "invalid committed restore audit report"
    );
    Ok(Some((report, serialized)))
}

fn open_readonly(data_dir: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(
        data_dir.join("archive.sqlite"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(db)
}

fn recent_receipts(db: &Connection, pattern: &str) -> Result<Vec<UploadReceipt>> {
    let mut statement = db.prepare(
        "SELECT key, value FROM state WHERE key GLOB ?1
         ORDER BY json_extract(value, '$.verified_at') DESC, key DESC LIMIT 8",
    )?;
    let rows = statement.query_map([pattern], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    rows.map(|row| {
        let (key, encoded) = row?;
        let receipt: UploadReceipt = serde_json::from_str(&encoded)?;
        ensure!(
            key.strip_prefix("uploaded:") == Some(&receipt.key),
            "invalid upload receipt key"
        );
        Ok(receipt)
    })
    .collect()
}

async fn fetch_verified(
    store: &dyn ObjectStore,
    work: &AuditWork,
    receipt: &UploadReceipt,
    max_bytes: u64,
) -> Result<PathBuf> {
    ensure!(
        receipt.bytes <= max_bytes,
        "restore sample exceeds size limit"
    );
    work.check_space(receipt.bytes)?;
    let key = ObjectPath::parse(&receipt.key)?;
    ensure!(
        key.as_ref() == receipt.key,
        "unexpected restore object path"
    );
    let local = Path::new(&receipt.key);
    ensure!(
        local
            .components()
            .all(|component| matches!(component, Component::Normal(_))),
        "unsafe restore object path"
    );
    let path = work.scratch.join(local);
    let response = store
        .get(&key)
        .await
        .with_context(|| format!("download verified restore sample {key}"))?;
    ensure!(
        response.meta.size == receipt.bytes,
        "restore size mismatch for {key}"
    );

    let parent = path.parent().context("restore path has no parent")?;
    tokio::fs::create_dir_all(parent).await?;
    let mut output = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    let mut stream = response.into_stream();
    let mut hash = Sha256::new();
    let mut bytes = 0_u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        bytes = bytes
            .checked_add(chunk.len() as u64)
            .context("restore object length overflow")?;
        ensure!(
            bytes <= receipt.bytes,
            "restore received excess bytes for {key}"
        );
        work.check_space(chunk.len() as u64)?;
        hash.update(&chunk);
        output.write_all(&chunk).await?;
    }
    ensure!(
        bytes == receipt.bytes && hex::encode(hash.finalize()) == receipt.sha256,
        "restore checksum mismatch for {key}"
    );
    output.flush().await?;
    Ok(path)
}

async fn restore_raw_samples<'work>(
    work: &'work AuditWork,
    store: &dyn ObjectStore,
) -> Result<Option<(&'work UploadReceipt, Vec<RawRestoreSample>)>> {
    for manifest_receipt in &work.raw_receipts {
        let path = fetch_verified(store, work, manifest_receipt, MAX_MANIFEST_BYTES).await?;
        let manifest = tokio::task::spawn_blocking(move || -> Result<RawManifest> {
            let manifest = raw::decode_manifest(File::open(&path)?)?;
            fs::remove_file(path)?;
            Ok(manifest)
        })
        .await??;
        ensure!(
            manifest.key(&manifest_receipt.sha256) == manifest_receipt.key,
            "invalid restored raw manifest"
        );
        let mut targets = select_raw_targets(&manifest)?;
        if !targets.iter().any(|target| target.capture.is_valid()) {
            continue;
        }

        let mut samples = Vec::new();
        let mut pack_count = 0;
        for artifact in &manifest.files {
            let selected: Vec<_> = targets
                .iter()
                .filter(|target| artifact.path.starts_with(&target.pack_prefix))
                .cloned()
                .collect();
            if selected.is_empty() {
                continue;
            }
            pack_count += 1;
            ensure!(
                pack_count <= MAX_PACKS_PER_AUDIT,
                "raw restore pack sample limit exceeded"
            );
            let artifact_receipt =
                dependency_receipt(work, &artifact.path, &artifact.sha256, artifact.bytes)?;
            let path = fetch_verified(store, work, &artifact_receipt, raw::MAX_PACK_BYTES).await?;
            let results =
                tokio::task::spawn_blocking(move || scan_pack(path, artifact_receipt, selected))
                    .await??;
            targets.retain(|target| {
                !results
                    .iter()
                    .any(|sample| sample.attempt_id == target.capture.attempt_id)
            });
            samples.extend(results);
            if targets.is_empty() {
                return Ok(Some((manifest_receipt, samples)));
            }
        }
        anyhow::bail!("raw restore could not find selected payloads in manifest packs");
    }
    Ok(None)
}

#[derive(Clone)]
struct RawTarget {
    capture: Capture,
    pack_prefix: String,
    block: Option<raw::Block>,
}

fn select_raw_targets(manifest: &RawManifest) -> Result<Vec<RawTarget>> {
    let captures = &manifest.captures;
    let empty = captures
        .iter()
        .enumerate()
        .find(|(_, capture)| capture.is_valid() && capture.entity_count == Some(0));
    let nonempty = captures
        .iter()
        .enumerate()
        .find(|(_, capture)| capture.is_valid() && capture.entity_count != Some(0));
    let quarantine = captures
        .iter()
        .enumerate()
        .find(|(_, capture)| !capture.is_valid() && capture.payload_sha256.is_some());
    [empty, nonempty, quarantine]
        .into_iter()
        .flatten()
        .map(|(index, capture)| {
            if manifest.schema_version == 2 {
                let sequence = manifest.sequences[index];
                let (path, block) = manifest
                    .files
                    .iter()
                    .find_map(|file| {
                        file.blocks
                            .iter()
                            .find(|block| block.sequences.contains(&sequence))
                            .map(|block| (&file.path, block))
                    })
                    .context("restore target has no indexed frame")?;
                return Ok(RawTarget {
                    capture: capture.clone(),
                    pack_prefix: path.clone(),
                    block: Some(block.clone()),
                });
            }
            let prefix = if capture.is_valid() {
                "raw"
            } else {
                "quarantine"
            };
            let date = DateTime::from_timestamp_millis(capture.scheduled_at)
                .context("invalid raw capture timestamp")?
                .date_naive();
            Ok(RawTarget {
                capture: capture.clone(),
                block: None,
                pack_prefix: format!("{prefix}/v1/feed={}/date={date}/", capture.feed_id),
            })
        })
        .collect()
}

fn scan_pack(
    path: PathBuf,
    receipt: UploadReceipt,
    targets: Vec<RawTarget>,
) -> Result<Vec<RawRestoreSample>> {
    let mut results: Vec<RawRestoreSample> = Vec::new();
    let mut file = File::open(&path)?;
    if targets.iter().any(|t| t.block.is_some()) {
        for target in &targets {
            let block = target
                .block
                .as_ref()
                .context("restore requires indexed frames")?;
            file.seek(SeekFrom::Start(block.offset))?;
            let mut frame = vec![0; usize::try_from(block.bytes)?];
            file.read_exact(&mut frame)?;
            block.validate_frame(&frame)?;
            scan_samples(
                frame.as_slice(),
                &receipt,
                std::slice::from_ref(target),
                &mut results,
            )?;
        }
    } else {
        scan_samples(BufReader::new(file), &receipt, &targets, &mut results)?;
    }
    fs::remove_file(path)?;
    Ok(results)
}

fn scan_samples(
    reader: impl Read,
    receipt: &UploadReceipt,
    targets: &[RawTarget],
    results: &mut Vec<RawRestoreSample>,
) -> Result<()> {
    raw::visit_blocks(reader, |hash, body| {
        for target in targets {
            let capture = &target.capture;
            if capture.payload_sha256.as_deref() != Some(hash)
                || results
                    .iter()
                    .any(|sample| sample.attempt_id == capture.attempt_id)
            {
                continue;
            }
            ensure!(
                capture.payload_length == Some(body.len() as u64),
                "raw restore capture length mismatch"
            );
            let (protobuf_valid, entity_count) = verify_feed(capture, body)?;
            results.push(RawRestoreSample {
                attempt_id: capture.attempt_id.clone(),
                feed_id: capture.feed_id.clone(),
                pack_key: receipt.key.clone(),
                pack_sha256: receipt.sha256.clone(),
                payload_sha256: hash.to_owned(),
                payload_bytes: body.len() as u64,
                valid_capture: capture.is_valid(),
                protobuf_valid,
                entity_count,
            });
        }
        Ok(())
    })
}

fn verify_feed(capture: &Capture, body: &[u8]) -> Result<(bool, Option<u64>)> {
    let parsed = FeedMessage::parse_from_bytes(body);
    if capture.is_valid() {
        let message = parsed.context("valid restored GTFS Realtime payload must decode")?;
        let count = message.entity.len() as u64;
        ensure!(
            capture.entity_count == Some(count)
                && capture.feed_timestamp == message.header.timestamp
                && capture.gtfs_rt_version.as_deref()
                    == Some(message.header.gtfs_realtime_version())
                && capture.incrementality
                    == message.header.incrementality.map(|value| value.value()),
            "restored GTFS Realtime metadata differs from capture"
        );
        return Ok((true, Some(count)));
    }
    let error = capture
        .error_category
        .as_deref()
        .context("quarantine capture lacks failure reason")?;
    ensure!(
        error != "invalid_protobuf" || parsed.is_err(),
        "quarantine payload unexpectedly decoded as valid GTFS Realtime"
    );
    Ok((
        parsed.is_ok(),
        parsed.ok().map(|message| message.entity.len() as u64),
    ))
}

fn dependency_receipt(
    work: &AuditWork,
    key: &str,
    sha256: &str,
    bytes: u64,
) -> Result<UploadReceipt> {
    let verified = receipt(&Journal::open(&work.data_dir)?, key)?
        .context("restore dependency has no upload receipt")?;
    ensure!(
        verified.key == key && verified.sha256 == sha256 && verified.bytes == bytes,
        "restore dependency conflicts with upload receipt"
    );
    Ok(verified)
}

async fn restore_parquet_sample(
    work: &AuditWork,
    store: &dyn ObjectStore,
) -> Result<ParquetRestore> {
    if work.parquet_receipts.is_empty() {
        return Ok(ParquetRestore::NoCommittedManifest);
    }
    let mut exceeded_limit = false;
    for manifest_receipt in &work.parquet_receipts {
        let path = fetch_verified(store, work, manifest_receipt, MAX_MANIFEST_BYTES).await?;
        let manifest: ArchiveManifest =
            serde_json::from_reader(BufReader::new(File::open(&path)?))?;
        if manifest.valid_capture_count == 0 {
            tokio::fs::remove_file(path).await?;
            continue;
        }
        let capture = parquet_capture(&work.data_dir, &manifest)?;
        if capture.is_none() {
            let evicted = Journal::open(&work.data_dir)?.evicted_partitions(manifest.date)?;
            ensure!(
                evicted
                    .iter()
                    .any(|partition| partition.agency == manifest.agency
                        && partition.manifest_key == manifest_receipt.key
                        && partition.manifest_sha256 == manifest_receipt.sha256),
                "no source journal capture or eviction marker for committed Parquet generation"
            );
        }
        let files: Vec<_> = manifest
            .files
            .iter()
            .filter(|file| matches!(file.table.as_str(), "captures" | "snapshot_bodies"))
            .collect();
        let total = files
            .iter()
            .try_fold(0_u64, |sum, file| sum.checked_add(file.bytes))
            .context("Parquet sample size overflow")?;
        if total > MAX_PARQUET_SAMPLE_BYTES || !work.has_space(total)? {
            exceeded_limit = true;
            tokio::fs::remove_file(path).await?;
            continue;
        }
        for file in &files {
            let verified = dependency_receipt(work, &file.path, &file.sha256, file.bytes)?;
            fetch_verified(store, work, &verified, 256 * 1024 * 1024).await?;
        }
        let (attempt_id, payload_hash, payload_bytes) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                let capture = match capture {
                    Some(capture) => capture,
                    None => archive::sample_capture(&path)?
                        .context("evicted Parquet manifest has no valid capture")?,
                };
                let restored = archive::reconstruct(&path, &capture.attempt_id)?;
                let hash = sha256(&restored);
                let bytes = restored.len() as u64;
                ensure!(
                    capture.payload_sha256.as_deref() == Some(hash.as_str())
                        && capture.payload_length == Some(bytes),
                    "restored Parquet payload differs from source capture"
                );
                verify_feed(&capture, &restored)?;
                Ok((capture.attempt_id, hash, bytes))
            })
            .await??;
        return Ok(ParquetRestore::Verified {
            manifest_key: manifest_receipt.key.clone(),
            manifest_sha256: manifest_receipt.sha256.clone(),
            attempt_id,
            payload_sha256: payload_hash,
            payload_bytes,
            verified_shards: files.len(),
        });
    }
    Ok(if exceeded_limit {
        ParquetRestore::NoSampleWithinDiskLimit
    } else {
        ParquetRestore::NoSampleWithValidCaptures
    })
}

fn parquet_capture(data_dir: &Path, manifest: &ArchiveManifest) -> Result<Option<Capture>> {
    let start = manifest
        .date
        .and_hms_opt(0, 0, 0)
        .context("invalid archive day")?
        .and_utc()
        .timestamp_millis();
    let end = manifest
        .date
        .succ_opt()
        .and_then(|day| day.and_hms_opt(0, 0, 0))
        .context("invalid archive day end")?
        .and_utc()
        .timestamp_millis();
    let db = open_readonly(data_dir)?;
    let record: Option<i64> = db
        .query_row(
            "SELECT sequence FROM captures WHERE agency_id = ?1
         AND scheduled_at >= ?2 AND scheduled_at < ?3
         AND sequence >= ?4 AND sequence <= ?5
         AND json_extract(record, '$.validation_status') = 'valid'
         ORDER BY sequence LIMIT 1",
            params![
                manifest.agency,
                start,
                end,
                manifest.first_sequence,
                manifest.last_sequence
            ],
            |row| row.get(0),
        )
        .optional()?;
    record
        .map(|seq| {
            let (actual, row) = Journal::open_readonly(data_dir)?
                .captures_after(seq - 1, 1)?
                .pop()
                .context("missing audit capture")?;
            ensure!(actual == seq, "wrong audit sequence");
            Ok(row)
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::path::Path as Key;

    use super::*;
    use crate::storage::upload_fixture;

    const EMPTY_FEED: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x01";
    const MALFORMED_FEED: &[u8] = b"\x0a\x07\x0a";

    async fn audit_fixture(
        path: &Path,
        destination: &UploadDestination,
    ) -> Result<Option<RestoreAudit>> {
        audit_for_day(path, destination, Utc::now().date_naive(), |_| Ok(0)).await
    }

    fn mock_destination() -> (InMemory, Arc<UploadDestination>) {
        let store = InMemory::new();
        let destination = Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: sha256(b"mock-restore-destination"),
        });
        (store, destination)
    }

    fn capture(attempt_id: &str, body: &[u8], valid: bool) -> Capture {
        Capture {
            attempt_id: attempt_id.to_owned(),
            agency_id: "sample".to_owned(),
            feed_id: "sample-alerts".to_owned(),
            config_version: "test".to_owned(),
            scheduled_at: 1_000,
            started_at: Some(1_000),
            completed_at: 1_001,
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
            payload_length: Some(body.len() as u64),
            payload_sha256: Some(sha256(body)),
            entity_count: valid.then_some(0),
            collector_version: "test".to_owned(),
            schema_version: 1,
        }
    }

    #[tokio::test]
    async fn audit_restores_raw_and_parquet_from_remote_and_recovers_report_commit_gap()
    -> Result<()> {
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let (store, destination) = mock_destination();
        let mut journal = Journal::open(data.path())?;
        journal.commit(&capture("empty-feed", EMPTY_FEED, true), Some(EMPTY_FEED))?;
        journal.commit(
            &capture("invalid-feed", MALFORMED_FEED, false),
            Some(MALFORMED_FEED),
        )?;
        raw::export_page(&journal, &outbox)?;
        archive::compact_test_day(&journal, &outbox, DateTime::UNIX_EPOCH.date_naive())?;
        assert!(upload_fixture(data.path(), Arc::clone(&destination)).await? > 0);
        // Remove only synthetic test fixtures. The audit must read the mock remote bytes.
        fs::remove_dir_all(&outbox)?;

        let report = audit_fixture(data.path(), &destination)
            .await?
            .context("expected audit report")?;
        assert_eq!(report.raw_samples.len(), 2);
        assert!(report.raw_samples.iter().any(|sample| {
            sample.attempt_id == "empty-feed"
                && sample.protobuf_valid
                && sample.entity_count == Some(0)
        }));
        assert!(report.raw_samples.iter().any(|sample| {
            sample.attempt_id == "invalid-feed" && !sample.protobuf_valid && !sample.valid_capture
        }));
        assert!(
            matches!(&report.parquet, ParquetRestore::Verified { attempt_id, .. } if attempt_id == "empty-feed")
        );

        let report_path = report_path(data.path(), report.date);
        let immutable = fs::read(&report_path)?;
        assert!(journal.get_state(RESTORE_AUDIT_STATE)?.is_some());
        assert!(audit_fixture(data.path(), &destination).await?.is_none());

        let db = Connection::open(data.path().join("archive.sqlite"))?;
        db.execute("DELETE FROM state WHERE key = ?1", [RESTORE_AUDIT_STATE])?;
        store
            .delete(&Key::from(report.raw_manifest_key.as_str()))
            .await?;
        assert!(audit_fixture(data.path(), &destination).await?.is_none());
        assert_eq!(fs::read(report_path)?, immutable);
        assert!(journal.get_state(RESTORE_AUDIT_STATE)?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn audit_failure_keeps_state_empty_for_missing_or_corrupt_remote_objects() -> Result<()> {
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let (store, destination) = mock_destination();
        let mut journal = Journal::open(data.path())?;
        journal.commit(&capture("empty-feed", EMPTY_FEED, true), Some(EMPTY_FEED))?;
        raw::export_page(&journal, &outbox)?;
        upload_fixture(data.path(), Arc::clone(&destination)).await?;
        let local_pack = raw::list_files(&outbox.join("raw"))?
            .pop()
            .context("no raw pack")?;
        let remote_pack = Key::parse(
            local_pack
                .strip_prefix(&outbox)?
                .to_str()
                .context("invalid fixture path")?,
        )?;
        let original = fs::read(&local_pack)?;

        store.delete(&remote_pack).await?;
        assert!(audit_fixture(data.path(), &destination).await.is_err());
        let mut corrupted = original.clone();
        corrupted[0] ^= 1;
        store.put(&remote_pack, corrupted.into()).await?;
        let error = audit_fixture(data.path(), &destination).await.unwrap_err();
        assert!(error.to_string().contains("restore checksum mismatch"));
        assert!(journal.get_state(RESTORE_AUDIT_STATE)?.is_none());
        assert!(!report_path(data.path(), Utc::now().date_naive()).exists());
        assert_eq!(fs::read(local_pack)?, original);

        store.put(&remote_pack, original.into()).await?;
        let report = audit_fixture(data.path(), &destination)
            .await?
            .context("expected recovery audit")?;
        assert!(matches!(
            report.parquet,
            ParquetRestore::NoCommittedManifest
        ));
        Ok(())
    }

    #[tokio::test]
    async fn audit_validates_protobuf_even_when_remote_checksums_match() -> Result<()> {
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let (_, destination) = mock_destination();
        let mut journal = Journal::open(data.path())?;
        journal.commit(
            &capture("false-valid", MALFORMED_FEED, true),
            Some(MALFORMED_FEED),
        )?;
        raw::export_page(&journal, &outbox)?;
        upload_fixture(data.path(), Arc::clone(&destination)).await?;
        let error = audit_fixture(data.path(), &destination).await.unwrap_err();
        assert!(error.to_string().contains("must decode"));
        assert!(journal.get_state(RESTORE_AUDIT_STATE)?.is_none());
        Ok(())
    }
}
