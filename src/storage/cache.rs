//! Eviction and exact rehydration of verified local archive replicas.
use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{self, BufReader, Read};
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Days, NaiveDate, Utc};
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, path::Path as ObjectPath};
use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::archive::{self, ArchiveManifest};
use crate::journal::{EvictedPartition, Journal, sync_directory};
use crate::raw::{self, RawManifest};

use super::{
    DESTINATION_STATE, MAX_MANIFEST_BYTES, ParquetRestore, RESTORE_AUDIT_STATE, RestoreAudit,
    UploadDestination, UploadReceipt, lock_uploader, parquet_generation_uploaded, receipt,
};

const MAX_OBJECT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_RESTORE_BYTES: u64 = 1024 * 1024 * 1024;
const PRUNE_PARTITION_LIMIT: usize = 8;
const RAW_MANIFEST_LIMIT: usize = 32;
const GC_LIMIT: usize = 4096;
const PENDING_PARTITION: &str = "pending_cache_partition_eviction";
const RAW_PRUNE_CURSOR: &str = "raw_cache_prune_cursor";
const LOCAL_CACHE_DAYS: &str = "ARCHIVE_LOCAL_CACHE_DAYS";
const LOCAL_RAW_DAYS: &str = "ARCHIVE_LOCAL_RAW_DAYS";
const DEFAULT_CACHE_DAYS: u64 = 1;
const DEFAULT_RAW_DAYS: u64 = 7;

#[derive(Debug, Default, Serialize)]
pub struct CachePrune {
    pub evicted_partitions: usize,
    pub evicted_rows: u64,
    pub evicted_files: usize,
    pub evicted_bytes: u64,
    pub spool_objects: usize,
    pub remaining_work: bool,
}

struct Stage {
    root: PathBuf,
    reserve: u64,
}

impl Stage {
    fn create(data_dir: &Path, reserve: u64) -> Result<Self> {
        let root = data_dir.join(".cache-hydrate");
        match fs::remove_dir_all(&root) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir(&root)?;
        Ok(Self { root, reserve })
    }

    fn check_space(&self, bytes: u64) -> Result<()> {
        ensure!(
            fs2::available_space(&self.root)? >= self.reserve.saturating_add(bytes),
            "disk pressure: insufficient space to rehydrate partition while preserving the volume reserve"
        );
        Ok(())
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.root)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "could not remove cache hydration staging directory");
        }
    }
}

/// Restores evicted partitions required for compaction. Caller holds the maintenance lock.
pub async fn hydrate_for_compaction(
    data_dir: &Path,
    destination: &UploadDestination,
    date: Option<NaiveDate>,
) -> Result<usize> {
    hydrate(
        data_dir,
        destination,
        date,
        None,
        Journal::open,
        hydration_reserve,
    )
    .await
}

/// Restores dirty evicted partitions eligible for the automatic batch.
/// The caller holds the maintenance lock.
pub async fn hydrate_pending_compactions(
    data_dir: &Path,
    destination: &UploadDestination,
    compact_before: NaiveDate,
) -> Result<usize> {
    hydrate(
        data_dir,
        destination,
        None,
        Some(compact_before),
        Journal::open,
        hydration_reserve,
    )
    .await
}

fn hydration_reserve(path: &Path) -> io::Result<u64> {
    Ok((u128::from(fs2::total_space(path)?) * 15).div_ceil(100) as u64)
}

async fn hydrate(
    data_dir: &Path,
    destination: &UploadDestination,
    date: Option<NaiveDate>,
    compact_before: Option<NaiveDate>,
    open_journal: fn(&Path) -> Result<Journal>,
    disk_reserve: fn(&Path) -> io::Result<u64>,
) -> Result<usize> {
    let _upload_lock = lock_uploader(data_dir)?;
    let journal = Journal::open(data_dir)?;
    let mut targets = journal.evicted_partitions_needing_restore(date)?;
    if let Some(cutoff) = compact_before {
        targets.retain(|partition| partition.date < cutoff);
    }
    if targets.is_empty() {
        return Ok(0);
    }
    ensure_bound(&journal, destination)?;
    drop(journal);

    let mut count = 0;
    let reserve = disk_reserve(data_dir)?;
    for partition in targets {
        let stage = Stage::create(data_dir, reserve)?;
        let manifest_receipt = required_receipt(data_dir, &partition.manifest_key)?;
        ensure!(
            manifest_receipt.sha256 == partition.manifest_sha256,
            "restore manifest receipt differs from eviction marker"
        );
        let path = transfer(
            destination,
            &manifest_receipt,
            Some(&stage),
            MAX_MANIFEST_BYTES,
        )
        .await?
        .context("manifest download path missing")?;
        let manifest: ArchiveManifest =
            serde_json::from_reader(BufReader::new(File::open(&path)?))?;
        let shards: Vec<_> = manifest
            .files
            .iter()
            .filter(|file| matches!(file.table.as_str(), "captures" | "snapshot_bodies"))
            .collect();
        let bytes = replay_bytes(&manifest)?;
        ensure!(
            bytes <= MAX_RESTORE_BYTES,
            "partition exceeds restore staging limit"
        );
        stage.check_space(bytes)?;
        for file in shards {
            let artifact = required_receipt(data_dir, &file.path)?;
            ensure_receipt(&artifact, &file.path, file.bytes, &file.sha256)?;
            transfer(destination, &artifact, Some(&stage), MAX_OBJECT_BYTES).await?;
        }

        let data = data_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let mut journal = open_journal(&data)?;
            let result = archive::rehydrate_partition(&mut journal, &partition, &path);
            drop(stage);
            result
        })
        .await??;
        count += 1;
    }
    Ok(count)
}

fn ensure_bound(journal: &Journal, destination: &UploadDestination) -> Result<()> {
    ensure!(
        journal.get_state(DESTINATION_STATE)?.as_deref() == Some(destination.fingerprint.as_str()),
        "local cache requires a matching verified upload destination"
    );
    Ok(())
}

fn required_receipt(data_dir: &Path, key: &str) -> Result<UploadReceipt> {
    let found = receipt(&Journal::open(data_dir)?, key)?
        .with_context(|| format!("missing verified upload receipt for {key}"))?;
    ensure!(found.key == key, "invalid receipt key");
    Ok(found)
}

fn ensure_receipt(receipt: &UploadReceipt, key: &str, bytes: u64, digest: &str) -> Result<()> {
    ensure!(
        receipt.key == key && receipt.bytes == bytes && receipt.sha256 == digest,
        "local cache receipt conflicts with committed artifact {key}"
    );
    Ok(())
}

async fn transfer(
    destination: &UploadDestination,
    verified: &UploadReceipt,
    stage: Option<&Stage>,
    max_bytes: u64,
) -> Result<Option<PathBuf>> {
    ensure!(
        verified.bytes <= max_bytes,
        "cache object exceeds size limit"
    );
    let key = canonical_key(&verified.key)?;
    if let Some(stage) = stage {
        stage.check_space(verified.bytes)?;
    }
    let response = destination
        .store
        .get(&key)
        .await
        .with_context(|| format!("read back archive object {key}"))?;
    ensure!(
        response.meta.size == verified.bytes,
        "archive object length mismatch for {key}"
    );

    let mut output = if let Some(stage) = stage {
        let path = stage.root.join(&verified.key);
        let parent = path
            .parent()
            .context("cache object has no parent directory")?;
        tokio::fs::create_dir_all(parent).await?;
        Some((
            path.clone(),
            tokio::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(path)
                .await?,
        ))
    } else {
        None
    };
    let mut bytes = 0_u64;
    let mut hash = Sha256::new();
    let mut stream = response.into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        bytes = bytes
            .checked_add(chunk.len() as u64)
            .context("cache object size overflow")?;
        ensure!(
            bytes <= verified.bytes,
            "archive object size exceeds receipt for {key}"
        );
        hash.update(&chunk);
        if let (Some(stage), Some((_, file))) = (stage, output.as_mut()) {
            stage.check_space(chunk.len() as u64)?;
            file.write_all(&chunk).await?;
        }
    }
    ensure!(
        bytes == verified.bytes && hex::encode(hash.finalize()) == verified.sha256,
        "archive object checksum mismatch for {key}"
    );
    let path = if let Some((path, mut file)) = output {
        file.flush().await?;
        Some(path)
    } else {
        None
    };
    Ok(path)
}

fn canonical_key(key: &str) -> Result<ObjectPath> {
    let object = ObjectPath::parse(key)?;
    ensure!(
        object.as_ref() == key
            && Path::new(key)
                .components()
                .all(|component| matches!(component, Component::Normal(_))),
        "unsafe cache object path"
    );
    Ok(object)
}

#[derive(Clone, Copy)]
struct RetentionCutoffs {
    cache_before: NaiveDate,
    raw_before: NaiveDate,
}

impl RetentionCutoffs {
    fn new(today: NaiveDate, cache_days: u64, raw_days: u64) -> Result<Self> {
        let cutoff = |name, days| {
            ensure!(
                (1..=365).contains(&days),
                "{name} must be between 1 and 365"
            );
            today
                .checked_sub_days(Days::new(days))
                .context("local retention cutoff out of range")
        };
        Ok(Self {
            cache_before: cutoff(LOCAL_CACHE_DAYS, cache_days)?,
            raw_before: cutoff(LOCAL_RAW_DAYS, raw_days)?,
        })
    }

    fn from_env(today: NaiveDate) -> Result<Self> {
        let days = |name, default| match env::var(name) {
            Ok(value) => value.parse().with_context(|| format!("parse {name}")),
            Err(env::VarError::NotPresent) => Ok(default),
            Err(error) => Err(error).with_context(|| format!("read {name}")),
        };
        Self::new(
            today,
            days(LOCAL_CACHE_DAYS, DEFAULT_CACHE_DAYS)?,
            days(LOCAL_RAW_DAYS, DEFAULT_RAW_DAYS)?,
        )
    }
}

/// Prunes aged local replicas after remote coverage checks. Caller holds the maintenance lock.
pub async fn prune_local_cache(
    data_dir: &Path,
    destination: &UploadDestination,
) -> Result<CachePrune> {
    let cutoffs = RetentionCutoffs::from_env(Utc::now().date_naive())?;
    prune(data_dir, destination, cutoffs).await
}

async fn prune(
    data_dir: &Path,
    destination: &UploadDestination,
    cutoffs: RetentionCutoffs,
) -> Result<CachePrune> {
    let _upload_lock = lock_uploader(data_dir)?;
    let mut journal = Journal::open(data_dir)?;
    let mut report = CachePrune::default();
    let Some(evidence) = journal.get_state(RESTORE_AUDIT_STATE)? else {
        return Ok(report);
    };
    ensure_bound(&journal, destination)?;
    let evidence: RestoreAudit = serde_json::from_str(&evidence)?;
    if !evidence
        .raw_samples
        .iter()
        .any(|sample| sample.valid_capture && sample.protobuf_valid)
        || !matches!(evidence.parquet, ParquetRestore::Verified { .. })
    {
        return Ok(report);
    }

    if let Some(pending) = journal
        .get_state(PENDING_PARTITION)?
        .filter(|value| !value.is_empty())
    {
        let partition: EvictedPartition = serde_json::from_str(&pending)?;
        // A retention increase can temporarily make an interrupted eviction too
        // recent. Keep the checkpoint so a new partition cannot overwrite it.
        if partition.date >= cutoffs.cache_before {
            report.remaining_work = true;
            return Ok(report);
        }
        finish_partition(
            data_dir,
            destination,
            &mut journal,
            &partition,
            cutoffs.cache_before,
            &mut report,
        )
        .await?;
        if report.remaining_work {
            return Ok(report);
        }
    }
    for candidate in closed_candidates(data_dir, &journal, cutoffs.cache_before)? {
        if report.evicted_partitions >= PRUNE_PARTITION_LIMIT
            || crate::poll_pressure::active(data_dir)
        {
            report.remaining_work = true;
            break;
        }
        let directory = data_dir.to_path_buf();
        let Some(partition) =
            tokio::task::spawn_blocking(move || plan_partition(&directory, candidate)).await??
        else {
            continue;
        };
        finish_partition(
            data_dir,
            destination,
            &mut journal,
            &partition,
            cutoffs.cache_before,
            &mut report,
        )
        .await?;
        if report.remaining_work {
            return Ok(report);
        }
    }

    if crate::poll_pressure::active(data_dir) {
        report.remaining_work = true;
        return Ok(report);
    }
    prune_raw_replicas(
        data_dir,
        destination,
        &mut journal,
        cutoffs.raw_before,
        &mut report,
    )
    .await?;
    report.spool_objects = journal.collect_payload_garbage(GC_LIMIT)?;
    report.remaining_work |= report.spool_objects == GC_LIMIT;
    Ok(report)
}

struct CaptureRange {
    agency: String,
    date: NaiveDate,
    count: u64,
    first: i64,
    last: i64,
}

fn open_readonly(data_dir: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(
        data_dir.join("archive.sqlite"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(db)
}

fn closed_candidates(
    data_dir: &Path,
    journal: &Journal,
    cache_before: NaiveDate,
) -> Result<Vec<CaptureRange>> {
    let cursor = journal
        .get_state("raw_uploaded_sequence")?
        .map(|value| value.parse::<i64>())
        .transpose()?
        .unwrap_or(0);
    let upper = cache_before
        .and_hms_opt(0, 0, 0)
        .context("invalid local cache cutoff")?
        .and_utc()
        .timestamp_millis();
    let db = open_readonly(data_dir)?;
    let mut statement = db.prepare(
        "SELECT agency_id, date(scheduled_at/1000.0, 'unixepoch') AS day,
                COUNT(*), MIN(sequence), MAX(sequence)
         FROM captures WHERE scheduled_at < ?1
         GROUP BY agency_id, day HAVING MAX(sequence) <= ?2
         ORDER BY day, agency_id LIMIT ?3",
    )?;
    let rows = statement.query_map(
        rusqlite::params![upper, cursor, PRUNE_PARTITION_LIMIT as i64 * 4],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        },
    )?;
    rows.map(|row| {
        let (agency, date, count, first, last) = row?;
        Ok(CaptureRange {
            agency,
            date: date.parse()?,
            count: u64::try_from(count)?,
            first,
            last,
        })
    })
    .collect()
}

fn plan_partition(data_dir: &Path, candidate: CaptureRange) -> Result<Option<EvictedPartition>> {
    let journal = Journal::open(data_dir)?;
    if !compatibility_covered(&journal, &candidate.agency, candidate.date, candidate.last)? {
        return Ok(None);
    }
    if journal
        .evicted_partitions(candidate.date)?
        .iter()
        .any(|part| part.agency == candidate.agency)
    {
        return Ok(None);
    }
    let outbox = data_dir.join("outbox");
    let prefixes = format!(
        "manifests/parquet/v1/agency={}/date={}",
        candidate.agency, candidate.date
    );
    canonical_key(&prefixes)?;
    let mut paths = raw::list_files(&outbox.join(prefixes))?;
    while let Some(path) = paths.pop() {
        let key = outbox_key(&outbox, &path)?;
        let Some(verified) = receipt(&journal, &key)? else {
            continue;
        };
        let data = read_local_manifest(&path, &verified)?;
        let manifest: ArchiveManifest = serde_json::from_slice(&data)?;
        if manifest.date != candidate.date
            || manifest.agency != candidate.agency
            || manifest.capture_count != candidate.count
            || manifest.first_sequence != candidate.first
            || manifest.last_sequence != candidate.last
        {
            continue;
        }
        if !parquet_generation_uploaded(
            &journal,
            (&key, verified.bytes, &verified.sha256),
            &manifest.files,
        )? {
            continue;
        }
        if replay_bytes(&manifest)? > MAX_RESTORE_BYTES {
            tracing::warn!(agency = %candidate.agency, date = %candidate.date, "retaining local partition above rehydration staging limit");
            continue;
        }
        // A previously evicted, unchanged peer may have been rehydrated for
        // a late capture in a different agency on the same day.
        if journal.get_state(&local_validation_key(&key))?.as_deref()
            != Some(verified.sha256.as_str())
        {
            archive::validate(&path)?;
        }
        return Ok(Some(EvictedPartition {
            agency: candidate.agency,
            date: candidate.date,
            manifest_key: key,
            manifest_sha256: verified.sha256,
            last_sequence: candidate.last,
            capture_count: candidate.count,
        }));
    }
    Ok(None)
}

fn compatibility_covered(
    journal: &Journal,
    agency: &str,
    date: NaiveDate,
    last_sequence: i64,
) -> Result<bool> {
    if journal.get_state("compat_enabled")?.as_deref() != Some("1") {
        return Ok(true);
    }
    let watermark = journal.get_state(&format!("compat_published_source:{agency}:{date}"))?;
    Ok(watermark == Some(last_sequence.to_string()))
}

async fn finish_partition(
    data_dir: &Path,
    destination: &UploadDestination,
    journal: &mut Journal,
    partition: &EvictedPartition,
    cache_before: NaiveDate,
    report: &mut CachePrune,
) -> Result<()> {
    ensure!(
        partition.date < cache_before,
        "cache partition has not reached its minimum age"
    );
    let marked = journal
        .evicted_partitions(partition.date)?
        .iter()
        .any(|entry| entry == partition);
    if !marked
        && !compatibility_covered(
            journal,
            &partition.agency,
            partition.date,
            partition.last_sequence,
        )?
    {
        // A checkpoint from an interrupted maintenance pass can become stale.
        journal.set_state(PENDING_PARTITION, "")?;
        return Ok(());
    }
    let outbox = data_dir.join("outbox");
    canonical_key(&partition.manifest_key)?;
    let verified = required_receipt(data_dir, &partition.manifest_key)?;
    ensure!(
        verified.sha256 == partition.manifest_sha256,
        "eviction marker manifest checksum mismatch"
    );
    let local_manifest = outbox.join(&partition.manifest_key);
    let manifest: ArchiveManifest =
        serde_json::from_slice(&read_local_manifest(&local_manifest, &verified)?)?;
    ensure!(
        replay_bytes(&manifest)? <= MAX_RESTORE_BYTES,
        "cache eviction would exceed the partition rehydration staging limit"
    );
    ensure!(
        manifest.agency == partition.agency
            && manifest.date == partition.date
            && manifest.capture_count == partition.capture_count
            && manifest.last_sequence == partition.last_sequence,
        "cache eviction marker differs from manifest coverage"
    );
    ensure!(
        parquet_generation_uploaded(
            journal,
            (&verified.key, verified.bytes, &verified.sha256),
            &manifest.files
        )?,
        "cache eviction requires receipts for full committed Parquet coverage"
    );
    transfer(destination, &verified, None, MAX_MANIFEST_BYTES).await?;
    let mut files = Vec::new();
    for entry in &manifest.files {
        canonical_key(&entry.path)?;
        let verified = required_receipt(data_dir, &entry.path)?;
        let path = outbox.join(&entry.path);
        if path.try_exists()? {
            verify_local(&path, &verified)?;
            files.push((path, verified));
        } else {
            // Recheck even an evicted shard since the reference is still needed for exact replay.
            transfer(destination, &verified, None, MAX_OBJECT_BYTES).await?;
        }
    }
    for (_, verified) in &files {
        transfer(destination, verified, None, MAX_OBJECT_BYTES).await?;
    }

    journal.set_state(&local_validation_key(&verified.key), &verified.sha256)?;
    journal.set_state(PENDING_PARTITION, &serde_json::to_string(partition)?)?;
    if !marked || journal.eviction_in_progress(partition)? {
        if !journal.evict_partition(partition)? {
            if journal.eviction_in_progress(partition)? {
                report.remaining_work = true;
            } else {
                journal.set_state(PENDING_PARTITION, "")?;
            }
            return Ok(());
        }
        report.evicted_partitions += 1;
        report.evicted_rows += partition.capture_count;
    }
    for (path, verified) in files {
        remove_replica(&path, &verified, report)?;
    }
    journal.set_state(PENDING_PARTITION, "")?;
    Ok(())
}

pub(super) fn local_validation_key(manifest: &str) -> String {
    format!("local_cache_validated:{manifest}")
}

/// The independent publisher leaves no local replay shards. Read one agency
/// back into private scratch before accepting its receipts for local eviction.
pub(super) async fn validate_remote_partition(
    data: &Path,
    destination: &UploadDestination,
    receipts: &[&UploadReceipt],
) -> Result<()> {
    let (manifest, shards) = receipts.split_first().context("missing replay manifest")?;
    let root = tempfile::Builder::new()
        .prefix(".replay-")
        .tempdir_in(data)?;
    let stage = Stage {
        root: root.keep(),
        reserve: if cfg!(test) {
            0
        } else {
            hydration_reserve(data)?
        },
    };
    let path = transfer(destination, manifest, Some(&stage), MAX_MANIFEST_BYTES)
        .await?
        .context("missing restored manifest")?;
    let size = shards
        .iter()
        .try_fold(0_u64, |n, r| n.checked_add(r.bytes))
        .context("replay size overflow")?;
    ensure!(size <= MAX_RESTORE_BYTES, "replay exceeds staging limit");
    stage.check_space(size)?;
    for shard in shards {
        transfer(destination, shard, Some(&stage), MAX_OBJECT_BYTES).await?;
    }
    tokio::task::spawn_blocking(move || {
        let _guard = stage;
        archive::validate(&path).map(|_| ())
    })
    .await?
}

fn replay_bytes(manifest: &ArchiveManifest) -> Result<u64> {
    manifest
        .files
        .iter()
        .filter(|file| matches!(file.table.as_str(), "captures" | "snapshot_bodies"))
        .try_fold(0_u64, |total, file| total.checked_add(file.bytes))
        .context("restore size overflow")
}

fn outbox_key(outbox: &Path, path: &Path) -> Result<String> {
    let key = path
        .strip_prefix(outbox)?
        .to_str()
        .context("non-UTF8 cache artifact path")?;
    canonical_key(key)?;
    Ok(key.to_owned())
}

pub(super) fn read_local_manifest(path: &Path, verified: &UploadReceipt) -> Result<Vec<u8>> {
    ensure!(
        verified.bytes <= MAX_MANIFEST_BYTES,
        "cache manifest exceeds size limit"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 == verified.bytes && crate::model::sha256(&bytes) == verified.sha256,
        "local manifest conflicts with verified receipt"
    );
    Ok(bytes)
}

fn verify_local(path: &Path, verified: &UploadReceipt) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_file()
            && metadata.len() == verified.bytes
            && verified.bytes <= MAX_OBJECT_BYTES,
        "local file length or type differs from receipt"
    );
    let mut hash = Sha256::new();
    let length = io::copy(&mut File::open(path)?.take(verified.bytes + 1), &mut hash)?;
    ensure!(
        length == verified.bytes && hex::encode(hash.finalize()) == verified.sha256,
        "local file checksum differs from receipt"
    );
    Ok(())
}

fn remove_replica(path: &Path, verified: &UploadReceipt, report: &mut CachePrune) -> Result<()> {
    fs::remove_file(path)?;
    sync_directory(
        path.parent()
            .context("cache artifact has no parent directory")?,
    )?;
    report.evicted_files += 1;
    report.evicted_bytes += verified.bytes;
    Ok(())
}

async fn prune_raw_replicas(
    data_dir: &Path,
    destination: &UploadDestination,
    journal: &mut Journal,
    raw_before: NaiveDate,
    report: &mut CachePrune,
) -> Result<()> {
    let cursor = journal.get_state(RAW_PRUNE_CURSOR)?.unwrap_or_default();
    let receipts = raw_receipts_after(data_dir, &cursor)?;
    let outbox = data_dir.join("outbox");
    let mut markers = BTreeMap::new();
    let mut advance = true;
    report.remaining_work |= receipts.len() == RAW_MANIFEST_LIMIT;
    for manifest_receipt in receipts {
        canonical_key(&manifest_receipt.key)?;
        let path = outbox.join(&manifest_receipt.key);
        let manifest = read_raw_manifest(&path, &manifest_receipt)?;
        let mut removable = Vec::new();
        for artifact in &manifest.files {
            canonical_key(&artifact.path)?;
            let path = outbox.join(&artifact.path);
            if !path.try_exists()? {
                continue;
            }
            let (day, feed, valid) = raw_pack_partition(&artifact.path)?;
            if day >= raw_before {
                advance = false;
                report.remaining_work = true;
                continue;
            }
            if let std::collections::btree_map::Entry::Vacant(entry) = markers.entry(day) {
                let mut published = Vec::new();
                for marker in journal.evicted_partitions(day)? {
                    if compatibility_covered(journal, &marker.agency, day, marker.last_sequence)? {
                        published.push(marker);
                    }
                }
                entry.insert(published);
            }
            if !captures_covered(&manifest, &markers[&day], day, feed, valid)? {
                advance = false;
                report.remaining_work = true;
                continue;
            }
            let verified = required_receipt(data_dir, &artifact.path)?;
            ensure_receipt(&verified, &artifact.path, artifact.bytes, &artifact.sha256)?;
            verify_local(&path, &verified)?;
            removable.push((path, verified));
        }
        if !removable.is_empty() {
            transfer(destination, &manifest_receipt, None, MAX_MANIFEST_BYTES).await?;
            for (_, verified) in &removable {
                transfer(destination, verified, None, MAX_OBJECT_BYTES).await?;
            }
            for (path, verified) in removable {
                remove_replica(&path, &verified, report)?;
            }
        }
        if advance {
            journal.set_state(RAW_PRUNE_CURSOR, &manifest_receipt.key)?;
        }
    }
    Ok(())
}

fn raw_receipts_after(data_dir: &Path, cursor: &str) -> Result<Vec<UploadReceipt>> {
    let db = open_readonly(data_dir)?;
    let mut statement = db.prepare(
        "SELECT key,value FROM state WHERE key GLOB 'uploaded:manifests/raw/v[12]/*' AND key > ?1
         ORDER BY key LIMIT ?2",
    )?;
    let rows = statement.query_map(
        rusqlite::params![format!("uploaded:{cursor}"), RAW_MANIFEST_LIMIT as i64],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    rows.map(|row| {
        let (key, value) = row?;
        let verified: UploadReceipt = serde_json::from_str(&value)?;
        ensure!(
            key.strip_prefix("uploaded:") == Some(&verified.key),
            "invalid raw manifest receipt key"
        );
        Ok(verified)
    })
    .collect()
}

pub(super) fn read_raw_manifest(path: &Path, verified: &UploadReceipt) -> Result<RawManifest> {
    let compressed = read_local_manifest(path, verified)?;
    let page = raw::decode_manifest(compressed.as_slice())?;
    ensure!(
        verified.key == page.key(&verified.sha256),
        "raw receipt key disagrees with manifest"
    );
    Ok(page)
}

pub(super) fn raw_pack_partition(path: &str) -> Result<(NaiveDate, Option<&str>, bool)> {
    let mut components = path.split('/');
    let valid = match components.next() {
        Some("raw") => true,
        Some("quarantine") => false,
        _ => anyhow::bail!("unexpected raw pack prefix"),
    };
    let feed = match components.next() {
        Some("v1") => Some(
            components
                .next()
                .and_then(|value| value.strip_prefix("feed="))
                .filter(|feed| !feed.is_empty())
                .context("raw pack feed is missing")?,
        ),
        Some("v2") => None,
        _ => anyhow::bail!("unsupported raw pack version"),
    };
    let date = components
        .next()
        .and_then(|component| component.strip_prefix("date="))
        .context("raw pack date is missing")?;
    ensure!(
        components
            .next()
            .is_some_and(|name| name.ends_with(".gtfr.zst"))
            && components.next().is_none(),
        "invalid raw pack object name"
    );
    Ok((date.parse()?, feed, valid))
}

fn captures_covered(
    manifest: &RawManifest,
    markers: &[EvictedPartition],
    day: NaiveDate,
    feed: Option<&str>,
    valid: bool,
) -> Result<bool> {
    let mut found = false;
    for (index, capture) in manifest.captures.iter().enumerate() {
        if feed.is_some_and(|id| capture.feed_id != id)
            || capture.is_valid() != valid
            || capture.payload_sha256.is_none()
        {
            continue;
        }
        let date = DateTime::from_timestamp_millis(capture.scheduled_at)
            .context("invalid raw capture timestamp")?
            .date_naive();
        if date != day {
            continue;
        }
        found = true;
        // A raw manifest orders captures by sequence. Its remaining entries
        // provide an upper bound for this capture even if its sequence has gaps.
        let upper = manifest.last_sequence - (manifest.captures.len() - index - 1) as i64;
        if !markers
            .iter()
            .any(|marker| marker.agency == capture.agency_id && marker.last_sequence >= upper)
        {
            return Ok(false);
        }
    }
    ensure!(
        found,
        "raw pack has no corresponding captures in its committed manifest"
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;
    use crate::model::{Capture, sha256};
    use crate::storage::{audit::audit_for_day, upload_fixture};

    const ORIGINAL: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x01";
    const LATE: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x02";
    const CURRENT: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x03";

    fn sample_capture(attempt: &str, scheduled: i64, timestamp: u64, body: &[u8]) -> Capture {
        Capture {
            attempt_id: attempt.to_owned(),
            agency_id: "sample".to_owned(),
            feed_id: "sample-alerts".to_owned(),
            config_version: "test".to_owned(),
            scheduled_at: scheduled,
            started_at: Some(scheduled),
            completed_at: scheduled + 1,
            outcome: "success".to_owned(),
            http_status: Some(200),
            error_category: None,
            validation_status: "valid".to_owned(),
            feed_timestamp: Some(timestamp),
            gtfs_rt_version: Some("2.0".to_owned()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: Some(body.len() as u64),
            payload_sha256: Some(sha256(body)),
            entity_count: Some(0),
            collector_version: "test".to_owned(),
            schema_version: 1,
        }
    }

    async fn hydrate_fixture(
        data: &Path,
        destination: &UploadDestination,
        date: Option<NaiveDate>,
    ) -> Result<usize> {
        hydrate(
            data,
            destination,
            date,
            None,
            |path| {
                let mut journal = Journal::open(path)?;
                journal.allow_test_restore_space();
                Ok(journal)
            },
            |_| Ok(0),
        )
        .await
    }

    #[tokio::test]
    async fn verified_cache_eviction_survives_restart_and_restores_late_capture_coverage()
    -> Result<()> {
        let data = tempfile::tempdir()?;
        let data = data.path();
        let outbox = data.join("outbox");
        let store = InMemory::new();
        let destination = Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: sha256(b"cache-test-destination"),
        });
        let mut journal = Journal::open(data)?;
        let date = DateTime::UNIX_EPOCH.date_naive();
        let today = date.succ_opt().unwrap();
        let cutoffs = RetentionCutoffs::new(today.succ_opt().unwrap(), 1, 1)?;
        let original = sample_capture("original", 1_000, 1, ORIGINAL);
        let late = sample_capture("late", 31_000, 2, LATE);
        let current = sample_capture("current", 86_401_000, 3, CURRENT);
        journal.commit(&original, Some(ORIGINAL))?;
        journal.commit(&current, Some(CURRENT))?;
        raw::export_page(&journal, &outbox)?;
        upload_fixture(data, Arc::clone(&destination)).await?;

        let raw_report = audit_for_day(data, &destination, today, |_| Ok(0))
            .await?
            .unwrap();
        assert!(matches!(
            raw_report.parquet,
            ParquetRestore::NoCommittedManifest
        ));
        let raw_report_path = outbox.join(format!("validation/restore/{today}.json"));
        let raw_report_bytes = fs::read(&raw_report_path)?;
        let manifest_path = archive::compact_test_day(&journal, &outbox, date)?
            .pop()
            .unwrap();
        let archive = archive::validate(&manifest_path)?;
        journal.set_state(&format!("compacted:{date}"), "1")?;
        upload_fixture(data, Arc::clone(&destination)).await?;
        let upgraded = audit_for_day(data, &destination, today, |_| Ok(0))
            .await?
            .unwrap();
        assert!(matches!(upgraded.parquet, ParquetRestore::Verified { .. }));
        assert_eq!(fs::read(raw_report_path)?, raw_report_bytes);
        assert!(
            outbox
                .join(format!("validation/restore/{today}-parquet.json"))
                .exists()
        );

        let body_shard = archive
            .files
            .iter()
            .find(|file| file.table == "snapshot_bodies")
            .unwrap();
        let remote_shard = canonical_key(&body_shard.path)?;
        let body_bytes = fs::read(outbox.join(&body_shard.path))?;
        store.delete(&remote_shard).await?;
        assert!(prune(data, &destination, cutoffs).await.is_err());
        assert!(journal.evicted_partitions(date)?.is_empty());
        assert_eq!(fs::read(outbox.join(&body_shard.path))?, body_bytes);
        let mut damaged = body_bytes.clone();
        damaged[0] ^= 1;
        store.put(&remote_shard, damaged.into()).await?;
        assert!(prune(data, &destination, cutoffs).await.is_err());
        assert!(journal.evicted_partitions(date)?.is_empty());
        assert_eq!(fs::read(outbox.join(&body_shard.path))?, body_bytes);
        assert_eq!(journal.read_payload(&sha256(ORIGINAL))?, ORIGINAL);
        store.put(&remote_shard, body_bytes.clone().into()).await?;

        let pruned = prune(data, &destination, cutoffs).await?;
        assert_eq!(pruned.evicted_partitions, 1);
        assert_eq!(pruned.evicted_rows, 1);
        assert!(pruned.evicted_files > 1 && pruned.evicted_bytes > 0);
        assert!(manifest_path.is_file());
        assert!(!outbox.join(&body_shard.path).exists());
        assert!(journal.read_payload(&sha256(ORIGINAL)).is_err());
        assert_eq!(journal.read_payload(&sha256(CURRENT))?, CURRENT);
        assert_eq!(raw::list_files(&outbox.join("raw"))?.len(), 1);
        assert_eq!(prune(data, &destination, cutoffs).await?.evicted_files, 0);
        drop(journal);

        // An audit still reconstructs verified remote Parquet after source rows are evicted.
        let following_day = today.succ_opt().unwrap();
        let audit = audit_for_day(data, &destination, following_day, |_| Ok(0))
            .await?
            .unwrap();
        assert!(
            matches!(audit.parquet, ParquetRestore::Verified { attempt_id, .. } if attempt_id == "original")
        );
        assert_eq!(hydrate_fixture(data, &destination, None).await?, 0);
        assert_eq!(hydrate_fixture(data, &destination, Some(date)).await?, 1);
        // A forced hydration of an unchanged peer does not recreate its
        // evicted shards. The earlier validation proof is still sufficient.
        assert_eq!(
            prune(data, &destination, cutoffs).await?.evicted_partitions,
            1
        );

        let mut reopened = Journal::open(data)?;
        reopened.commit(&late, Some(LATE))?;
        assert_eq!(reopened.evicted_partitions(date)?.len(), 1);
        store.delete(&remote_shard).await?;
        assert!(hydrate_fixture(data, &destination, None).await.is_err());
        assert_eq!(reopened.evicted_partitions(date)?.len(), 1);
        assert!(archive::compact_test_day(&reopened, &outbox, date).is_err());

        store.put(&remote_shard, body_bytes.into()).await?;
        assert_eq!(hydrate_fixture(data, &destination, None).await?, 1);
        assert!(reopened.evicted_partitions(date)?.is_empty());
        assert_eq!(hydrate_fixture(data, &destination, None).await?, 0);
        let replacement = archive::compact_test_day(&reopened, &outbox, date)?
            .pop()
            .unwrap();
        assert_ne!(replacement, manifest_path);
        assert_eq!(archive::validate(&replacement)?.capture_count, 2);
        assert_eq!(archive::reconstruct(&replacement, "original")?, ORIGINAL);
        assert_eq!(archive::reconstruct(&replacement, "late")?, LATE);
        Ok(())
    }

    #[tokio::test]
    async fn packed_sources_outlive_cache_and_require_verified_compatible_coverage() -> Result<()> {
        check_pack_retention(false).await
    }

    #[tokio::test]
    async fn bundle_requires_verified_compatible_coverage_and_restore_evidence() -> Result<()> {
        check_pack_retention(true).await
    }

    async fn check_pack_retention(bundles: bool) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let data = dir.path();
        let outbox = data.join("outbox");
        let store = InMemory::new();
        let destination = Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: sha256(b"local-retention-fixture"),
        });
        let mut journal = Journal::open(data)?;
        let day = DateTime::UNIX_EPOCH.date_naive();
        let day_after = |days| day.checked_add_days(Days::new(days)).unwrap();
        let cutoffs = |days| RetentionCutoffs::new(day_after(days), 1, 7);
        journal.commit(
            &sample_capture("original", 1_000, 1, ORIGINAL),
            Some(ORIGINAL),
        )?;
        if bundles {
            raw::export_page(&journal, &outbox)?;
        } else {
            raw::historical_fixture(&journal, &outbox)?;
        }
        let raw_pack = raw::list_files(&outbox.join("raw"))?.pop().unwrap();
        let raw_key = canonical_key(&outbox_key(&outbox, &raw_pack)?)?;
        let raw_bytes = fs::read(&raw_pack)?;
        let manifest_path = archive::compact_test_day(&journal, &outbox, day)?
            .pop()
            .unwrap();
        let manifest = archive::read_manifest_metadata(&manifest_path)?;
        upload_fixture(data, Arc::clone(&destination)).await?;
        let evidence = audit_for_day(data, &destination, day_after(2), |_| Ok(0)).await?;
        assert!(matches!(
            evidence.map(|report| report.parquet),
            Some(ParquetRestore::Verified { .. })
        ));

        journal.set_state("compat_enabled", "1")?;
        let coverage_key = format!("compat_published_source:sample:{day}");
        journal.set_state(&coverage_key, &manifest.last_sequence.to_string())?;
        assert_eq!(
            prune(data, &destination, cutoffs(1)?).await?.evicted_rows,
            0
        );
        let stale_watermark = (manifest.last_sequence - 1).to_string();
        journal.set_state(&coverage_key, &stale_watermark)?;
        assert_eq!(
            prune(data, &destination, cutoffs(2)?).await?.evicted_rows,
            0
        );
        assert_eq!(journal.read_payload(&sha256(ORIGINAL))?, ORIGINAL);
        journal.set_state(&coverage_key, &manifest.last_sequence.to_string())?;
        assert_eq!(
            prune(data, &destination, cutoffs(2)?).await?.evicted_rows,
            1
        );
        assert!(journal.read_payload(&sha256(ORIGINAL)).is_err());

        assert!(raw_pack.is_file());
        assert_eq!(
            prune(data, &destination, cutoffs(7)?).await?.evicted_files,
            0
        );
        journal.set_state(&coverage_key, &stale_watermark)?;
        assert_eq!(
            prune(data, &destination, cutoffs(8)?).await?.evicted_files,
            0
        );
        journal.set_state(&coverage_key, &manifest.last_sequence.to_string())?;
        store.put(&raw_key, b"damaged".to_vec().into()).await?;
        assert!(prune(data, &destination, cutoffs(8)?).await.is_err());
        assert_eq!(fs::read(&raw_pack)?, raw_bytes);

        store.put(&raw_key, raw_bytes.clone().into()).await?;
        assert_eq!(
            prune(data, &destination, cutoffs(8)?).await?.evicted_files,
            1
        );
        assert!(!raw_pack.exists());
        assert_eq!(
            store.get(&raw_key).await?.bytes().await?.as_ref(),
            raw_bytes
        );
        Ok(())
    }

    #[test]
    fn retention_ages_must_be_positive_and_bounded() {
        let today = DateTime::UNIX_EPOCH.date_naive();
        assert!(RetentionCutoffs::new(today, 0, 7).is_err());
        assert!(RetentionCutoffs::new(today, 1, 366).is_err());
        assert!(RetentionCutoffs::new(today, 365, 365).is_ok());
    }
}
