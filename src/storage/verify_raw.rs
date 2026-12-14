//! Read-only proof that raw v1 packs reproduce a published replay generation.
//! Only raw data enters the scratch index. The daily report and published shards
//! are independent comparison targets, never a source of missing rows or bodies.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::{DAILY_REPORT_PREFIX, MAX_MANIFEST_BYTES, UploadDestination, cache, remote_hash};
use crate::archive::{self, ArchiveLayout, ArchiveManifest, CaptureSource, DiskReserve};
use crate::model::{Capture, sha256};
use crate::raw::{self, Artifact, RawManifest};
use crate::reporting::{ParquetSource, source_digest};

const RAW_PREFIX: &str = "manifests/raw/v1";
const PARALLEL_READS: usize = 4;
const MAX_PACK_BYTES: u64 = 129 * 1024 * 1024;

// Leave headroom for the live uploader. Share a clock across requests and
// cool down the whole scan if the S3 client's own retries exhaust the quota.
struct Reader<'a> {
    store: &'a dyn ObjectStore,
    clock: tokio::sync::Mutex<tokio::time::Interval>,
}

impl<'a> Reader<'a> {
    fn new(store: &'a dyn ObjectStore) -> Self {
        let mut clock = tokio::time::interval(std::time::Duration::from_millis(100));
        clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Self {
            store,
            clock: tokio::sync::Mutex::new(clock),
        }
    }

    async fn read(&self, key: &str, limit: u64) -> Result<bytes::Bytes> {
        let mut cooldowns = [15, 30, 60, 120].into_iter();
        loop {
            self.clock.lock().await.tick().await;
            match read(self.store, key, limit).await {
                Err(err)
                    if matches!(
                        err.downcast_ref::<object_store::Error>(),
                        Some(object_store::Error::Generic { .. })
                    ) =>
                {
                    let Some(seconds) = cooldowns.next() else {
                        return Err(err);
                    };
                    tracing::warn!(
                        seconds,
                        "B2 request failed after client retries, pausing reads"
                    );
                    self.clock
                        .lock()
                        .await
                        .reset_after(std::time::Duration::from_secs(seconds));
                }
                result => return result,
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RawVerification {
    pub date: NaiveDate,
    pub source_set_sha256: String,
    pub agencies: usize,
    pub first_sequence: i64,
    pub last_sequence: i64,
    pub attempts: u64,
    pub outcomes: BTreeMap<String, u64>,
    pub valid_bodies: u64,
    pub quarantined_bodies: u64,
    pub raw_manifests: usize,
    pub packs_checked: u64,
    pub parquet_shards: usize,
    pub parquet_bytes: u64,
}

#[derive(Deserialize)]
struct Report {
    schema_version: u32,
    capture_date_utc: NaiveDate,
    source_set_sha256: String,
    parquet_sources: Vec<ParquetSource>,
}

async fn list(store: &dyn ObjectStore, prefix: &str) -> Result<Vec<String>> {
    let mut keys: Vec<_> = store
        .list(Some(&ObjectPath::from(prefix)))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await?;
    keys.sort_unstable();
    ensure!(!keys.is_empty(), "no objects under {prefix}");
    Ok(keys)
}

async fn read(store: &dyn ObjectStore, key: &str, limit: u64) -> Result<bytes::Bytes> {
    let result = store
        .get(&ObjectPath::parse(key)?)
        .await
        .with_context(|| format!("GET {key}"))?;
    ensure!(result.meta.size <= limit, "oversized object {key}");
    Ok(result.bytes().await?)
}

impl Report {
    fn check(&self, date: NaiveDate, key: &str) -> Result<i64> {
        let mut attempts = 0_u64;
        let mut last = 0;
        let mut agencies = BTreeSet::new();
        for source in &self.parquet_sources {
            ensure!(
                agencies.insert(&source.agency)
                    && source.capture_count > 0
                    && source.first_sequence > 0
                    && source.last_sequence >= source.first_sequence,
                "invalid or duplicate agency coverage in {key}"
            );
            attempts = attempts
                .checked_add(source.capture_count)
                .context("attempt count overflow")?;
            last = last.max(source.last_sequence);
        }
        let digest = source_digest(
            date,
            attempts,
            last,
            &self.parquet_sources.iter().collect::<Vec<_>>(),
        )?;
        ensure!(
            self.schema_version == 1
                && self.capture_date_utc == date
                && attempts > 0
                && self.source_set_sha256 == digest
                && key == format!("{DAILY_REPORT_PREFIX}date={date}/{digest}.json"),
            "daily source set mismatch for {key}"
        );
        Ok(last)
    }
}

async fn reference(store: &dyn ObjectStore, date: NaiveDate) -> Result<Report> {
    let mut revisions = BTreeMap::new();
    for key in list(store, &format!("{DAILY_REPORT_PREFIX}date={date}")).await? {
        let report: Report = serde_json::from_slice(&read(store, &key, MAX_MANIFEST_BYTES).await?)?;
        let last = report.check(date, &key)?;
        ensure!(
            revisions.insert(last, report).is_none(),
            "ambiguous reports through {last} on {date}"
        );
    }
    let (_, report) = revisions.pop_last().context("no daily report")?;
    Ok(report)
}

#[derive(Clone)]
struct Range {
    key: String,
    first: i64,
    last: i64,
    digest: String,
}

impl Range {
    fn parse(key: String) -> Result<Self> {
        let bad = || format!("invalid raw manifest key {key}");
        let name = key
            .strip_prefix("manifests/raw/v1/")
            .and_then(|s| s.strip_suffix(".json.zst"))
            .with_context(bad)?;
        let mut parts = name.split('-');
        let first = parts.next().with_context(bad)?.parse::<i64>()?;
        let last = parts.next().with_context(bad)?.parse::<i64>()?;
        let digest = parts.next().with_context(bad)?.to_owned();
        ensure!(
            first > 0
                && last >= first
                && digest.len() == 64
                && digest.bytes().all(|b| b.is_ascii_hexdigit())
                && key == format!("{RAW_PREFIX}/{first:020}-{last:020}-{digest}.json.zst"),
            "{}",
            bad()
        );
        Ok(Self {
            key,
            first,
            last,
            digest,
        })
    }

    fn decode(&self, bytes: &[u8]) -> Result<RawManifest> {
        ensure!(
            sha256(bytes) == self.digest,
            "raw manifest checksum mismatch: {}",
            self.key
        );
        let page = cache::decode_raw_manifest(bytes)?;
        ensure!(
            page.first_sequence == self.first
                && page.last_sequence == self.last
                && self.last - self.first + 1 == i64::try_from(page.captures.len())?,
            "ambiguous v1 sequence mapping: {}",
            self.key
        );
        Ok(page)
    }
}

fn scheduled_day(capture: &Capture) -> Result<NaiveDate> {
    Ok(DateTime::from_timestamp_millis(capture.scheduled_at)
        .context("invalid scheduled time")?
        .date_naive())
}

// Validate the entire sequence chain by key. Read pages starting at the
// earliest attempt in the requested source sets, including the full boundary
// page and ALL subsequent pages, so later backfills cannot escape comparison.
async fn index_days(
    reader: &Reader<'_>,
    root: &Path,
    reserve: &DiskReserve,
    dates: &BTreeSet<NaiveDate>,
    first_attempt: i64,
) -> Result<BTreeMap<NaiveDate, Vec<Range>>> {
    let keys = list(reader.store, RAW_PREFIX).await?;
    let mut previous = 0_i64;
    let mut ranges = Vec::with_capacity(keys.len());
    for key in keys {
        let range = Range::parse(key)?;
        ensure!(
            previous.checked_add(1) == Some(range.first),
            "gap or overlap after sequence {previous} at {}",
            range.key
        );
        previous = range.last;
        if range.last >= first_attempt {
            ranges.push(range);
        }
    }
    tracing::info!(
        pages = ranges.len(),
        through = previous,
        "scanning B2 raw manifests"
    );
    let mut pages = stream::iter(ranges)
        .map(|range| async move {
            let bytes = reader.read(&range.key, MAX_MANIFEST_BYTES).await?;
            Ok::<_, anyhow::Error>((range, bytes))
        })
        .buffered(PARALLEL_READS);
    let mut scanned = 0;
    let mut by_day = BTreeMap::<_, Vec<_>>::new();
    while let Some((range, bytes)) = pages.try_next().await? {
        let page = range.decode(&bytes)?;
        scanned += 1;
        if scanned % 250 == 0 {
            tracing::info!(scanned, "verified manifest checksums");
        }
        let mut selected = BTreeSet::new();
        for capture in &page.captures {
            let date = scheduled_day(capture)?;
            if dates.contains(&date) {
                selected.insert(date);
            }
        }
        if !selected.is_empty() {
            reserve.check(bytes.len() as u64)?;
            fs::write(root.join(&range.digest), &bytes)?;
            for date in selected {
                by_day.entry(date).or_default().push(range.clone());
            }
        }
    }
    Ok(by_day)
}

/// Scratch rows are disposable and private to a single invocation. This index
/// deliberately has no live journal schema, triggers, cursors or upload receipts.
struct Scratch(Connection);

impl Scratch {
    fn create(root: &Path) -> Result<Self> {
        let db = Connection::open(root.join("input.sqlite"))?;
        db.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
            PRAGMA cache_size=-8192;
            CREATE TABLE attempts(seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
                agency TEXT NOT NULL, record BLOB NOT NULL);
            CREATE INDEX agency_seq ON attempts(agency,seq);
            CREATE TABLE bodies(seq INTEGER PRIMARY KEY, body BLOB NOT NULL);",
        )?;
        Ok(Self(db))
    }
}

impl CaptureSource for Scratch {
    fn high_water(&self) -> Result<i64> {
        Ok(self
            .0
            .query_row("SELECT MAX(seq) FROM attempts", [], |row| row.get(0))?)
    }

    // index_days and stage_page only admit rows from this one scheduled date.
    fn page(
        &self,
        _start: i64,
        _end: i64,
        agency: Option<&str>,
        after: i64,
    ) -> Result<Vec<(i64, Capture)>> {
        let sql = if agency.is_some() {
            "SELECT seq,record FROM attempts WHERE seq>?1 AND agency=?3 ORDER BY seq LIMIT ?2"
        } else {
            "SELECT seq,record FROM attempts WHERE seq>?1 ORDER BY seq LIMIT ?2"
        };
        let mut stmt = self.0.prepare_cached(sql)?;
        let mut rows = if let Some(agency) = agency {
            stmt.query(params![after, archive::PAGE_ROWS as i64, agency])?
        } else {
            stmt.query(params![after, archive::PAGE_ROWS as i64])?
        };
        let mut page = Vec::new();
        while let Some(row) = rows.next()? {
            page.push((
                row.get(0)?,
                serde_json::from_slice(row.get_ref(1)?.as_blob()?)?,
            ));
        }
        Ok(page)
    }

    fn body(&self, sequence: i64, hash: &str) -> Result<Vec<u8>> {
        let compressed: Vec<u8> = self
            .0
            .prepare_cached("SELECT body FROM bodies WHERE seq=?1")?
            .query_row([sequence], |row| row.get(0))?;
        let body = zstd::stream::decode_all(compressed.as_slice())?;
        ensure!(
            sha256(&body) == hash,
            "scratch payload mismatch for sequence {sequence}"
        );
        Ok(body)
    }
}

struct BodyRef {
    sequences: Vec<i64>,
    hash: String,
    length: u64,
}

type Groups = BTreeMap<(String, bool), VecDeque<BodyRef>>;

fn stage_page(
    db: &Connection,
    captures: Vec<Capture>,
    first: i64,
    stats: &mut RawVerification,
) -> Result<Groups> {
    let mut groups = Groups::new();
    let mut block_positions = BTreeMap::new();
    let mut insert = db.prepare_cached("INSERT INTO attempts VALUES(?1,?2,?3,?4)")?;
    for (i, capture) in captures.into_iter().enumerate() {
        if scheduled_day(&capture)? != stats.date {
            continue;
        }
        let seq = first
            .checked_add(i64::try_from(i)?)
            .context("sequence overflow")?;
        insert
            .execute(params![
                seq,
                capture.attempt_id,
                capture.agency_id,
                serde_json::to_vec(&capture)?
            ])
            .with_context(|| format!("insert unique attempt at sequence {seq}"))?;
        stats.first_sequence = stats.first_sequence.min(seq);
        stats.last_sequence = seq;
        stats.attempts += 1;
        *stats.outcomes.entry(capture.outcome.clone()).or_default() += 1;
        let valid = capture.is_valid();
        if let Some(hash) = capture.payload_sha256 {
            let length = capture.payload_length.context("body length missing")?;
            let key = (capture.feed_id, valid);
            let (offset, start) = block_positions.entry(key.clone()).or_insert((0, 0));
            let group = groups.entry(key).or_default();
            // compress_block emits each hash only on its first appearance
            // within this group of four. Retain all positions including 304s.
            if *offset == 0 {
                *start = group.len();
            }
            *offset = (*offset + 1) % 4;
            if let Some(previous) = group.range_mut(*start..).find(|r| r.hash == hash) {
                ensure!(
                    previous.length == length,
                    "inconsistent length for repeated body"
                );
                previous.sequences.push(seq);
            } else {
                group.push_back(BodyRef {
                    sequences: vec![seq],
                    hash,
                    length,
                });
            }
        } else {
            ensure!(
                !valid && capture.payload_length.is_none(),
                "incomplete payload reference for sequence {seq}"
            );
        }
    }
    Ok(groups)
}

// Export groups by feed, validity and UTC day, preserving occurrence order
// within a group even when the raw body hash repeats or a pack splits.
fn check_pack(
    db: &Connection,
    groups: &mut Groups,
    file: &Artifact,
    bytes: &[u8],
    stats: &mut RawVerification,
    reserve: &DiskReserve,
) -> Result<()> {
    let (date, feed, valid) = cache::raw_pack_partition(&file.path)?;
    ensure!(
        date == stats.date
            && bytes.len() as u64 == file.bytes
            && sha256(bytes) == file.sha256
            && file.path.ends_with(&format!("/{}.gtfr.zst", file.sha256)),
        "raw pack identity mismatch: {}",
        file.path
    );
    let expected = groups
        .get_mut(&(feed.to_owned(), valid))
        .context("unexpected raw pack")?;
    let before = expected.len();
    let mut insert = db.prepare_cached("INSERT INTO bodies VALUES(?1,?2)")?;
    raw::visit_blocks(bytes, |hash, body| {
        let item = expected.pop_front().context("extra body in pack")?;
        ensure!(
            item.hash == hash && item.length == body.len() as u64,
            "body hash or length mismatch for sequence {}",
            item.sequences[0]
        );
        if valid {
            let compressed = zstd::bulk::compress(body, 1)?;
            if compressed.len() > 1024 * 1024 {
                reserve.check(compressed.len() as u64)?;
            }
            for seq in item.sequences {
                insert.execute(params![seq, compressed])?;
                stats.valid_bodies += 1;
            }
        } else {
            stats.quarantined_bodies += item.sequences.len() as u64;
        }
        Ok(())
    })
    .with_context(|| format!("verify {}", file.path))?;
    ensure!(expected.len() < before, "empty raw pack");
    stats.packs_checked += 1;
    Ok(())
}

async fn stage(
    reader: &Reader<'_>,
    root: &Path,
    scratch: &mut Scratch,
    ranges: &[Range],
    stats: &mut RawVerification,
    reserve: &DiskReserve,
) -> Result<()> {
    for (i, range) in ranges.iter().enumerate() {
        reserve.check(32 * 1024 * 1024)?;
        let manifest = range.decode(&fs::read(root.join(&range.digest))?)?;
        let mut files = Vec::new();
        for file in manifest.files {
            if cache::raw_pack_partition(&file.path)?.0 == stats.date {
                ensure!(
                    file.bytes > 0 && file.bytes <= MAX_PACK_BYTES,
                    "invalid pack size"
                );
                files.push(file);
            }
        }
        let tx = scratch.0.transaction()?;
        let mut groups = stage_page(&tx, manifest.captures, range.first, stats)?;
        // Process responses in manifest order, bounding simultaneous large GETs.
        let largest = files.iter().map(|f| f.bytes).max().unwrap_or(1);
        let concurrency = ((64 * 1024 * 1024 / largest) as usize).clamp(1, PARALLEL_READS);
        let mut reads = stream::iter(files)
            .map(|file| async move {
                let bytes = reader.read(&file.path, file.bytes).await?;
                Ok::<_, anyhow::Error>((file, bytes))
            })
            .buffered(concurrency);
        while let Some((file, bytes)) = reads.try_next().await? {
            check_pack(&tx, &mut groups, &file, &bytes, stats, reserve)?;
        }
        ensure!(
            groups.values().all(VecDeque::is_empty),
            "missing bodies in {}",
            range.key
        );
        tx.commit()?;
        if (i + 1) % 25 == 0 || i + 1 == ranges.len() {
            tracing::info!(date=%stats.date,pages=i+1,total=ranges.len(),attempts=stats.attempts,"verified raw input");
        }
    }
    Ok(())
}

async fn compare(
    store: &dyn ObjectStore,
    scratch: &Scratch,
    report: &Report,
    root: &Path,
    stats: &mut RawVerification,
    reserve: &Arc<DiskReserve>,
) -> Result<()> {
    let plans = archive::plan_partitions(scratch, stats.date, ArchiveLayout::ReplayOnly)?;
    ensure!(
        plans.len() == report.parquet_sources.len(),
        "agency set differs from published replay"
    );
    for mut plan in plans {
        let source = report
            .parquet_sources
            .iter()
            .find(|s| s.agency == plan.agency)
            .with_context(|| format!("agency {} absent from daily report", plan.agency))?;
        // The generation digest binds each sequence and the complete serialized
        // Capture in order. In particular it checks our inferred v1 ordinals.
        ensure!(
            plan.first_sequence == source.first_sequence
                && plan.last_sequence == source.last_sequence
                && plan.capture_count == source.capture_count
                && plan.generation == source.generation
                && archive::manifest_path(&plan) == source.manifest_key,
            "raw identity, metadata or coverage differs for {} on {}",
            plan.agency,
            stats.date
        );
        let bytes = read(store, &source.manifest_key, MAX_MANIFEST_BYTES).await?;
        ensure!(
            bytes.len() as u64 == source.manifest_bytes && sha256(&bytes) == source.manifest_sha256,
            "published manifest checksum mismatch for {}",
            plan.agency
        );
        let published: ArchiveManifest = serde_json::from_slice(&bytes)?;
        let output = tempfile::tempdir_in(root)?;
        archive::write_generation(scratch, &mut plan, output.path(), reserve)
            .with_context(|| format!("rebuild {} on {}", plan.agency, stats.date))?;
        ensure!(
            plan == published,
            "regenerated Parquet differs from {}",
            source.manifest_key
        );
        for file in &plan.files {
            let (hash, bytes) = remote_hash(store, &ObjectPath::parse(&file.path)?).await?;
            ensure!(
                file.sha256 == hash && file.bytes == bytes,
                "published shard mismatch: {}",
                file.path
            );
            stats.parquet_shards += 1;
            stats.parquet_bytes += bytes;
        }
        stats.agencies += 1;
    }
    Ok(())
}

/// Reproduce the report-pinned replay-only Parquet for each selected UTC day.
/// No collector directory, maintenance lock or remote write is involved.
pub async fn verify_raw(
    destination: &UploadDestination,
    dates: &[NaiveDate],
) -> Result<Vec<RawVerification>> {
    let dates: BTreeSet<_> = dates.iter().copied().collect();
    ensure!(
        !dates.is_empty() && dates.iter().all(|d| *d < Utc::now().date_naive()),
        "verify-raw requires closed UTC dates"
    );
    let store = destination.store.as_ref();
    let mut reports = Vec::new();
    for date in &dates {
        reports.push(reference(store, *date).await?);
    }
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let temp = builder.prefix("gtfsrt-verify-").tempdir()?;
    let root = temp.path();
    let reserve = Arc::new(DiskReserve::for_verification(root)?);
    let reader = Reader::new(store);
    let first_attempt = reports
        .iter()
        .flat_map(|r| &r.parquet_sources)
        .map(|s| s.first_sequence)
        .min()
        .context("empty source set")?;
    let mut index = index_days(&reader, root, &reserve, &dates, first_attempt).await?;
    let mut results = Vec::new();
    for report in reports {
        let date = report.capture_date_utc;
        let ranges = index
            .remove(&date)
            .with_context(|| format!("no raw captures on {date}"))?;
        let mut stats = RawVerification {
            date,
            source_set_sha256: report.source_set_sha256.clone(),
            agencies: 0,
            first_sequence: i64::MAX,
            last_sequence: 0,
            attempts: 0,
            outcomes: BTreeMap::new(),
            valid_bodies: 0,
            quarantined_bodies: 0,
            raw_manifests: ranges.len(),
            packs_checked: 0,
            parquet_shards: 0,
            parquet_bytes: 0,
        };
        let work = tempfile::tempdir_in(root)?;
        let mut scratch = Scratch::create(work.path())?;
        stage(&reader, root, &mut scratch, &ranges, &mut stats, &reserve).await?;
        compare(store, &scratch, &report, work.path(), &mut stats, &reserve).await?;
        ensure!(
            reference(store, date).await?.source_set_sha256 == stats.source_set_sha256,
            "published generation changed during verification of {date}"
        );
        tracing::info!(date=%date,proof=%serde_json::to_string(&stats)?,"reproduced published Parquet");
        results.push(stats);
    }
    temp.close()?;
    Ok(results)
}

#[cfg(test)]
mod tests;
