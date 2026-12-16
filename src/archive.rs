//! Daily Parquet generations and exact replay of valid observations.

mod benchmark;
mod encode;
mod live_benchmark;
pub mod schedule;
mod schema;
mod verify;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    journal::Journal,
    model::{Capture, SCHEMA_VERSION},
};

use encode::{INPUT_BATCH_BYTES, INPUT_BATCH_ROWS, Input, Layout};
use schema::{ColumnEncoding, Shard, Table, Tables};

pub use benchmark::benchmark;
pub use live_benchmark::{
    benchmark_live, benchmark_live_range, benchmark_trial, prepare_benchmark_input,
    prepare_snapshot_input,
};
pub use verify::{
    read_manifest_metadata, reconstruct, rehydrate_partition, validate, visit_snapshots,
};
pub(crate) use verify::{sample_capture, visit_parsed_snapshots};

const COMPRESSION_LEVEL: i32 = 3;
pub(crate) const PAGE_ROWS: usize = 512;
const LEGACY_FORMAT_ID: &[u8] = b"gtfsrt-archive/parquet/v1/sorted-distinct-stops-zstd3-plain";
const REPLAY_FORMAT_ID: &[u8] = b"gtfsrt-archive/parquet/v1/replay-only-zstd3-plain";

pub(crate) struct DiskReserve {
    available: Box<dyn Fn() -> io::Result<u64> + Send + Sync>,
    minimum: u64,
    allocation_block: u64,
}

impl DiskReserve {
    /// A disposable verifier may use at most 15% of the space free when it started.
    /// The live collector's volume policy remains independent of this scratch budget.
    pub(crate) fn for_verification(path: &Path) -> Result<Self> {
        let mut reserve = Self::for_path(path)?;
        let free = (reserve.available)()?;
        reserve.minimum = (free - free / 100 * 15).max(1024 * 1024 * 1024);
        reserve.check(0)?;
        Ok(reserve)
    }

    pub(crate) fn for_path(path: &Path) -> Result<Self> {
        let stats = fs2::statvfs(path).context("read compaction volume capacity")?;
        let path = path.to_owned();
        Ok(Self {
            available: Box::new(move || fs2::available_space(&path)),
            minimum: (u128::from(stats.total_space()) * 15).div_ceil(100) as u64,
            allocation_block: stats.allocation_granularity(),
        })
    }

    pub(crate) fn check(&self, pending_bytes: u64) -> io::Result<()> {
        let free = (self.available)()?;
        // Account for a partly used filesystem block and file metadata.
        let needed = self
            .minimum
            .saturating_add(self.allocation_block)
            .saturating_add(pending_bytes);
        if free < needed {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                format!(
                    "disk pressure: compaction paused to protect the 15% volume reserve \
                     ({free} bytes available, {needed} required)"
                ),
            ));
        }
        Ok(())
    }
}

pub(crate) struct StageFile {
    file: File,
    reserve: Option<Arc<DiskReserve>>,
}

impl StageFile {
    pub(crate) fn create(path: &Path, reserve: Option<&Arc<DiskReserve>>) -> Result<Self> {
        if let Some(reserve) = reserve {
            reserve.check(0)?;
        }
        let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
        Ok(Self {
            file,
            reserve: reserve.cloned(),
        })
    }
}

impl Write for StageFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(reserve) = &self.reserve {
            reserve.check(bytes.len() as u64)?;
        }
        self.file.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveFile {
    pub table: String,
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub rows: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveManifest {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "ArchiveLayout::is_legacy_full")]
    pub layout: ArchiveLayout,
    pub agency: String,
    pub date: NaiveDate,
    pub generation: String,
    pub first_sequence: i64,
    pub last_sequence: i64,
    pub capture_count: u64,
    pub valid_capture_count: u64,
    pub files: Vec<ArchiveFile>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveLayout {
    #[default]
    LegacyFull,
    ReplayOnly,
}

impl ArchiveLayout {
    fn is_legacy_full(&self) -> bool {
        *self == Self::LegacyFull
    }

    fn tables(self) -> &'static [Table] {
        match self {
            Self::LegacyFull => Table::ALL,
            Self::ReplayOnly => &[Table::Captures, Table::Bodies],
        }
    }

    fn format_id(self) -> &'static [u8] {
        match self {
            Self::LegacyFull => LEGACY_FORMAT_ID,
            Self::ReplayOnly => REPLAY_FORMAT_ID,
        }
    }
}

struct Partition {
    digest: Sha256,
    first_sequence: i64,
    last_sequence: i64,
    captures: u64,
    valid_captures: u64,
}

impl Partition {
    fn new(sequence: i64, agency: &str, date: NaiveDate, layout: ArchiveLayout) -> Self {
        let mut digest = Sha256::new();
        digest.update(layout.format_id());
        digest.update(date.to_string());
        digest.update(agency);
        Self {
            digest,
            first_sequence: sequence,
            last_sequence: sequence,
            captures: 0,
            valid_captures: 0,
        }
    }
}

/// Compact a UTC scheduled date at a fixed journal high-water mark.
///
/// When late captures arrive, a subsequent pass creates a cumulative generation.
/// Readers select the generation with the greatest last sequence per agency/date.
pub fn compact_day(journal: &Journal, outbox: &Path, date: NaiveDate) -> Result<Vec<PathBuf>> {
    fs::create_dir_all(outbox)?;
    let reserve = Arc::new(DiskReserve::for_path(outbox)?);
    compact_day_with_reserve(journal, outbox, date, &reserve, ArchiveLayout::ReplayOnly)
}

fn compact_day_with_reserve(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
    reserve: &Arc<DiskReserve>,
    layout: ArchiveLayout,
) -> Result<Vec<PathBuf>> {
    let parent = outbox
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let stage = parent.join(".compact-stage");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(parent.join(".compact.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another compactor holds the staging lock")?;
    remove_stage(&stage)?;
    ensure!(
        journal.evicted_partitions(date)?.is_empty(),
        "restore all evicted agency partitions before compacting {date}"
    );
    reserve.check(0)?;
    fs::create_dir(&stage)?;

    let result = compact_partitions(journal, outbox, &stage, date, reserve, layout);
    let cleanup = remove_stage(&stage);
    fs2::FileExt::unlock(&lock)?;
    let manifests = result?;
    cleanup?;
    Ok(manifests)
}

fn remove_stage(stage: &Path) -> Result<()> {
    match fs::remove_dir_all(stage) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", stage.display())),
    }
}

fn day_bounds(date: NaiveDate) -> Result<(i64, i64)> {
    let start = date
        .and_hms_opt(0, 0, 0)
        .context("invalid UTC date")?
        .and_utc()
        .timestamp_millis();
    let end = date
        .succ_opt()
        .and_then(|next| next.and_hms_opt(0, 0, 0))
        .context("invalid next UTC date")?
        .and_utc()
        .timestamp_millis();
    Ok((start, end))
}

fn compact_partitions(
    journal: &Journal,
    outbox: &Path,
    stage: &Path,
    date: NaiveDate,
    reserve: &Arc<DiskReserve>,
    layout: ArchiveLayout,
) -> Result<Vec<PathBuf>> {
    let mut manifests = Vec::new();
    for mut manifest in plan_partitions(journal, date, layout)? {
        if let Some(data) = outbox.parent() {
            crate::poll_pressure::yield_to_polls(data);
        }
        let manifest_path = outbox.join(manifest_path(&manifest));
        if manifest_path.exists() {
            verify::validate_local_or_uploaded(journal, &manifest_path, &manifest)?;
        } else {
            write_generation(journal, &mut manifest, stage, reserve)?;
            let staged_manifest = stage.join("manifest.json");
            let mut bytes = serde_json::to_vec_pretty(&manifest)?;
            bytes.push(b'\n');
            let mut file = StageFile::create(&staged_manifest, Some(reserve))?;
            file.write_all(&bytes)?;
            file.file.sync_all()?;
            let hash = crate::model::sha256(&bytes);
            // Hard links reuse the data blocks. Budget a block for each potential
            // directory level and link before exposing any of this generation.
            let publication_blocks = (manifest.files.len() as u64 + 1).saturating_mul(8);
            reserve.check(publication_blocks.saturating_mul(reserve.allocation_block))?;
            for file in &manifest.files {
                install_immutable(
                    &stage.join(&file.path),
                    &outbox.join(&file.path),
                    &file.sha256,
                )?;
            }
            install_immutable(&staged_manifest, &manifest_path, &hash)?;
            fs::remove_file(staged_manifest)?;
        }
        manifests.push(manifest_path);
    }
    Ok(manifests)
}

/// Ordered input shared by live compaction and the isolated raw verifier.
pub(crate) trait CaptureSource {
    fn high_water(&self) -> Result<i64>;
    fn page(
        &self,
        start: i64,
        end: i64,
        agency: Option<&str>,
        after: i64,
    ) -> Result<Vec<(i64, Capture)>>;
    fn body(&self, sequence: i64, hash: &str) -> Result<Vec<u8>>;
}

impl CaptureSource for Journal {
    fn high_water(&self) -> Result<i64> {
        self.latest_sequence()
    }
    fn page(
        &self,
        start: i64,
        end: i64,
        agency: Option<&str>,
        after: i64,
    ) -> Result<Vec<(i64, Capture)>> {
        self.captures_in_range_after(start, end, agency, after, PAGE_ROWS)
    }
    fn body(&self, _sequence: i64, hash: &str) -> Result<Vec<u8>> {
        self.read_payload_for_export(hash)
    }
}

pub(crate) fn plan_partitions(
    source: &impl CaptureSource,
    date: NaiveDate,
    layout: ArchiveLayout,
) -> Result<Vec<ArchiveManifest>> {
    let (start, end) = day_bounds(date)?;
    let high_water = source.high_water()?;
    let mut after = 0;
    let mut partitions = BTreeMap::new();
    loop {
        let page = source.page(start, end, None, after)?;
        if page.is_empty() {
            break;
        }
        for (sequence, capture) in page {
            after = sequence;
            if sequence > high_water {
                break;
            }
            ensure!(
                valid_agency(&capture.agency_id),
                "invalid agency identifier"
            );
            let partition = partitions
                .entry(capture.agency_id.clone())
                .or_insert_with(|| Partition::new(sequence, &capture.agency_id, date, layout));
            let bytes = serde_json::to_vec(&capture)?;
            partition.digest.update(sequence.to_be_bytes());
            partition.digest.update((bytes.len() as u64).to_be_bytes());
            partition.digest.update(bytes);
            partition.last_sequence = sequence;
            partition.captures += 1;
            partition.valid_captures += u64::from(capture.is_valid());
        }
        if after >= high_water {
            break;
        }
    }

    let mut manifests = Vec::new();
    for (agency, partition) in partitions {
        let manifest = ArchiveManifest {
            schema_version: SCHEMA_VERSION,
            layout,
            agency,
            date,
            generation: hex::encode(partition.digest.finalize()),
            first_sequence: partition.first_sequence,
            last_sequence: partition.last_sequence,
            capture_count: partition.captures,
            valid_capture_count: partition.valid_captures,
            files: Vec::new(),
        };
        manifests.push(manifest);
    }
    Ok(manifests)
}

pub(crate) fn write_generation(
    source: &impl CaptureSource,
    manifest: &mut ArchiveManifest,
    stage: &Path,
    reserve: &Arc<DiskReserve>,
) -> Result<()> {
    let (start, end) = day_bounds(manifest.date)?;
    let paths = table_paths(stage, manifest);
    let mut tables = Tables::open(
        &paths,
        COMPRESSION_LEVEL,
        ColumnEncoding::Plain,
        Some(reserve),
    )?;
    write_partition(source, manifest, start, end, &mut tables)?;
    manifest.files = collect_files(stage, tables.finish()?)?;
    verify::validate_files(stage, manifest)
}

fn write_partition(
    source: &impl CaptureSource,
    manifest: &ArchiveManifest,
    start: i64,
    end: i64,
    tables: &mut Tables,
) -> Result<()> {
    let mut after = manifest.first_sequence - 1;
    let mut batch = Vec::<Input>::with_capacity(INPUT_BATCH_ROWS);
    let mut batch_bytes = 0;
    let mut next_state = 1;
    let mut write_batch = |tables: &mut Tables, inputs: &[Input]| match manifest.layout {
        ArchiveLayout::ReplayOnly => encode::write_replay_inputs(tables, inputs),
        ArchiveLayout::LegacyFull => {
            encode::write_inputs(tables, inputs, &mut next_state, Layout::PRODUCTION)
        }
    };
    while after < manifest.last_sequence {
        let page = source.page(start, end, Some(&manifest.agency), after)?;
        ensure!(
            !page.is_empty(),
            "journal partition changed during compaction"
        );
        for (sequence, capture) in page {
            after = sequence;
            if sequence > manifest.last_sequence {
                break;
            }
            let payload = if capture.is_valid() {
                let hash = capture
                    .payload_sha256
                    .as_deref()
                    .context("valid capture has no hash")?;
                Some(
                    source
                        .body(sequence, hash)
                        .with_context(|| format!("read valid capture {}", capture.attempt_id))?,
                )
            } else {
                None
            };
            let length = payload.as_ref().map_or(0, Vec::len);
            if batch.len() == INPUT_BATCH_ROWS
                || (!batch.is_empty() && batch_bytes + length > INPUT_BATCH_BYTES)
            {
                write_batch(tables, &batch)?;
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes += length;
            batch.push(Input {
                sequence,
                capture,
                payload,
            });
        }
    }
    write_batch(tables, &batch)
}

fn valid_agency(agency: &str) -> bool {
    !agency.is_empty()
        && agency
            .as_bytes()
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) fn manifest_path(manifest: &ArchiveManifest) -> String {
    format!(
        "manifests/parquet/v{}/agency={}/date={}/{}.json",
        manifest.schema_version, manifest.agency, manifest.date, manifest.generation
    )
}

fn collect_files(root: &Path, shards: Vec<Shard>) -> Result<Vec<ArchiveFile>> {
    shards
        .into_iter()
        .map(|Shard { table, path, rows }| {
            let relative = path
                .strip_prefix(root)?
                .to_str()
                .context("non-UTF8 archive path")?;
            let (bytes, sha256) = hash_file(&path)?;
            ensure!(
                bytes <= 256 * 1024 * 1024,
                "Parquet shard exceeds upload limit"
            );
            Ok(ArchiveFile {
                table: table.name().into(),
                path: relative.into(),
                sha256,
                bytes,
                rows,
            })
        })
        .collect()
}

fn table_base(manifest: &ArchiveManifest, table: Table) -> String {
    format!(
        "parquet/v{}/{}/agency={}/date={}/{}",
        manifest.schema_version,
        table.name(),
        manifest.agency,
        manifest.date,
        manifest.generation
    )
}

fn table_paths(root: &Path, manifest: &ArchiveManifest) -> BTreeMap<Table, PathBuf> {
    manifest
        .layout
        .tables()
        .iter()
        .map(|&table| (table, root.join(table_base(manifest, table))))
        .collect()
}

pub(crate) fn hash_file(path: &Path) -> Result<(u64, String)> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hash = Sha256::new();
    let bytes = std::io::copy(&mut file, &mut hash)?;
    Ok((bytes, hex::encode(hash.finalize())))
}

fn sync_directories(mut path: &Path) -> Result<()> {
    while !path.as_os_str().is_empty() {
        File::open(path)?.sync_all()?;
        let Some(parent) = path.parent() else {
            break;
        };
        path = parent;
    }
    Ok(())
}

fn install_immutable(source: &Path, destination: &Path, hash: &str) -> Result<()> {
    let parent = destination
        .parent()
        .context("archive destination has no parent")?;
    fs::create_dir_all(parent)?;
    match fs::hard_link(source, destination) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            ensure!(
                hash_file(destination)?.1 == hash,
                "immutable archive file differs from rebuilt {}",
                destination.display()
            );
        }
        Err(error) => {
            return Err(error).with_context(|| format!("install {}", destination.display()));
        }
    }
    sync_directories(parent)
}

#[cfg(test)]
pub(crate) fn compact_test_day(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
) -> Result<Vec<PathBuf>> {
    compact_test_day_with_layout(journal, outbox, date, ArchiveLayout::ReplayOnly)
}

#[cfg(test)]
fn compact_test_day_with_layout(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
    layout: ArchiveLayout,
) -> Result<Vec<PathBuf>> {
    fs::create_dir_all(outbox)?;
    let reserve = Arc::new(DiskReserve {
        available: Box::new(|| Ok(1_000_000_000)),
        minimum: 150_000_000,
        allocation_block: 4_096,
    });
    compact_day_with_reserve(journal, outbox, date, &reserve, layout)
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::{Array, BooleanArray, StringArray, UInt64Array};
    use protobuf::{Message, MessageField};

    use crate::{
        model::{Capture, sha256},
        proto::gtfs_realtime::{FeedEntity, FeedHeader, FeedMessage, VehiclePosition},
    };

    fn fixture_feed(entity: Vec<FeedEntity>) -> Vec<u8> {
        let message = FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".into()),
                timestamp: Some(0),
                ..Default::default()
            }),
            entity,
            ..Default::default()
        };
        // An unknown varint before the header, encoded in more bytes than necessary.
        let mut bytes = vec![0xa0, 0x06, 0x87, 0x00];
        message.write_to_vec(&mut bytes).unwrap();
        bytes
    }

    fn capture(id: &str, time: i64, body: Option<&[u8]>) -> Capture {
        let feed = body.map(|bytes| encode::parse_body(bytes).unwrap());
        Capture {
            attempt_id: id.into(),
            agency_id: "test_agency".into(),
            feed_id: "vehicles".into(),
            config_version: "test".into(),
            scheduled_at: time,
            started_at: Some(time),
            completed_at: time,
            outcome: if feed.is_some() {
                "response"
            } else {
                "timeout"
            }
            .into(),
            http_status: feed.as_ref().map(|_| 200),
            error_category: None,
            validation_status: if feed.is_some() {
                "valid"
            } else {
                "not_checked"
            }
            .into(),
            feed_timestamp: feed.as_ref().and_then(|feed| feed.header.timestamp),
            gtfs_rt_version: feed
                .as_ref()
                .and_then(|feed| feed.header.gtfs_realtime_version.clone()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: body.map(|body| body.len() as u64),
            payload_sha256: body.map(sha256),
            entity_count: feed.map(|feed| feed.entity.len() as u64),
            collector_version: "test".into(),
            schema_version: SCHEMA_VERSION,
        }
    }

    fn table_file(manifest: &ArchiveManifest, table: Table) -> &ArchiveFile {
        manifest
            .files
            .iter()
            .find(|file| file.table == table.name())
            .unwrap()
    }

    #[test]
    fn exact_replay_preserves_presence_disappearance_and_empty_observations() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let (start, _) = day_bounds(date)?;
        let mut first = FeedEntity {
            id: Some("first".into()),
            is_deleted: Some(false),
            vehicle: MessageField::some(VehiclePosition {
                timestamp: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        };
        first.special_fields.mut_unknown_fields().add_varint(555, 2);
        let second = FeedEntity {
            id: Some("second".into()),
            vehicle: MessageField::some(VehiclePosition::new()),
            ..Default::default()
        };
        let full = fixture_feed(vec![first, second.clone()]);
        let reduced = fixture_feed(vec![second]);
        let empty = fixture_feed(Vec::new());

        journal.commit(&capture("full", start, Some(&full)), Some(&full))?;
        let mut unchanged = capture("unchanged", start + 30_000, Some(&full));
        unchanged.http_status = Some(304);
        unchanged.outcome = "unchanged".into();
        journal.commit(&unchanged, None)?;
        journal.commit(&capture("repeat", start + 60_000, Some(&full)), Some(&full))?;
        journal.commit(
            &capture("reduced", start + 90_000, Some(&reduced)),
            Some(&reduced),
        )?;
        journal.commit(
            &capture("empty", start + 120_000, Some(&empty)),
            Some(&empty),
        )?;
        journal.commit(&capture("failed", start + 150_000, None), None)?;

        let legacy_outbox = dir.path().join("legacy");
        let paths = compact_test_day_with_layout(
            &journal,
            &legacy_outbox,
            date,
            ArchiveLayout::LegacyFull,
        )?;
        let manifest = validate(&paths[0])?;
        assert_eq!(manifest.layout, ArchiveLayout::LegacyFull);
        let legacy_json: serde_json::Value = serde_json::from_slice(&fs::read(&paths[0])?)?;
        assert!(legacy_json.get("layout").is_none());
        assert_eq!(manifest.capture_count, 6);
        assert_eq!(manifest.valid_capture_count, 5);
        assert_eq!(table_file(&manifest, Table::Membership).rows, 7);
        assert_eq!(table_file(&manifest, Table::States).rows, 2);
        assert_eq!(table_file(&manifest, Table::Bodies).rows, 3);

        let states_path = legacy_outbox.join(&table_file(&manifest, Table::States).path);
        let mut reader = schema::reader(&states_path, Table::States, 2)?;
        let states = reader.next().unwrap()?;
        let deletion = states
            .column_by_name("is_deleted")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(deletion.iter().collect::<Vec<_>>(), vec![Some(false), None]);

        let vehicle_path = legacy_outbox.join(&table_file(&manifest, Table::Vehicles).path);
        let mut reader = schema::reader(&vehicle_path, Table::Vehicles, 2)?;
        let vehicles = reader.next().unwrap()?;
        let ids = vehicles
            .column_by_name("entity_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let timestamps = vehicles
            .column_by_name("timestamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(
            ids.iter().zip(timestamps.iter()).collect::<Vec<_>>(),
            vec![(Some("first"), Some(0)), (Some("second"), None)]
        );
        let replay_paths = compact_test_day(&journal, &outbox, date)?;
        let replay = validate(&replay_paths[0])?;
        assert_eq!(replay.layout, ArchiveLayout::ReplayOnly);
        let replay_json: serde_json::Value = serde_json::from_slice(&fs::read(&replay_paths[0])?)?;
        assert_eq!(replay_json["layout"], "replay_only");
        assert_ne!(replay.generation, manifest.generation);
        assert_eq!(replay.capture_count, 6);
        assert_eq!(replay.valid_capture_count, 5);
        assert_eq!(replay.files.len(), 2);
        for table in [Table::Captures, Table::Bodies] {
            assert_eq!(
                table_file(&replay, table).sha256,
                table_file(&manifest, table).sha256
            );
        }
        for path in [&paths[0], &replay_paths[0]] {
            for (attempt, expected) in [
                ("full", &full),
                ("unchanged", &full),
                ("repeat", &full),
                ("reduced", &reduced),
                ("empty", &empty),
            ] {
                assert_eq!(&reconstruct(path, attempt)?, expected);
            }
            assert!(reconstruct(path, "failed").is_err());
        }
        assert_eq!(compact_test_day(&journal, &outbox, date)?, replay_paths);
        Ok(())
    }

    #[test]
    fn replay_compaction_rejects_a_malformed_body_marked_valid() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let (start, _) = day_bounds(date)?;
        let empty = fixture_feed(Vec::new());
        let malformed = b"invalid protobuf";
        let mut record = capture("malformed", start, Some(&empty));
        record.payload_length = Some(malformed.len() as u64);
        record.payload_sha256 = Some(sha256(malformed));
        journal.commit(&record, Some(malformed))?;

        let error = compact_test_day(&journal, &outbox, date).unwrap_err();
        assert!(format!("{error:#}").contains("parse valid capture malformed"));
        assert!(crate::raw::list_files(&outbox)?.is_empty());
        assert_eq!(journal.read_payload(&sha256(malformed))?, malformed);
        Ok(())
    }

    #[test]
    fn disk_pressure_discards_unpublished_stage_and_preserves_committed_generation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let stage = dir.path().join(".compact-stage");
        let mut journal = Journal::open(dir.path())?;
        let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let (start, _) = day_bounds(date)?;
        let empty = fixture_feed(Vec::new());
        journal.commit(&capture("first", start, Some(&empty)), Some(&empty))?;
        let published = compact_test_day(&journal, &outbox, date)?;
        let published_files = crate::raw::list_files(&outbox)?;
        journal.commit(&capture("late", start + 30_000, Some(&empty)), Some(&empty))?;

        let stage_to_measure = stage.clone();
        let minimum = 150_000_000;
        let allocation_block = 4_096;
        let reserve = Arc::new(DiskReserve {
            available: Box::new(move || {
                let staged = crate::raw::list_files(&stage_to_measure).map_err(io::Error::other)?;
                for path in staged {
                    if path.metadata()?.len() > 0 {
                        // At least one write landed. There is room for metadata
                        // but no room for the next data write above the floor.
                        return Ok(minimum + allocation_block);
                    }
                }
                Ok(1_000_000_000)
            }),
            minimum,
            allocation_block,
        });

        for _ in 0..2 {
            let error = compact_day_with_reserve(
                &journal,
                &outbox,
                date,
                &reserve,
                ArchiveLayout::ReplayOnly,
            )
            .unwrap_err();
            assert!(format!("{error:#}").contains("15% volume reserve"));
            assert!(!stage.exists());
            assert_eq!(crate::raw::list_files(&outbox)?, published_files);
        }
        assert_eq!(reconstruct(&published[0], "first")?, empty);
        assert_eq!(journal.read_payload(&sha256(&empty))?, empty);

        let retried = compact_test_day(&journal, &outbox, date)?;
        assert_ne!(retried, published);
        assert_eq!(validate(&retried[0])?.capture_count, 2);
        assert_eq!(reconstruct(&retried[0], "late")?, empty);
        Ok(())
    }

    #[test]
    fn restores_evicted_captures_and_builds_a_cumulative_generation_for_late_data() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let restored = dir.path().join("restored");
        let mut journal = Journal::open(dir.path())?;
        journal.allow_test_restore_space();
        let date = chrono::Utc::now().date_naive().pred_opt().unwrap();
        let (start, end) = day_bounds(date)?;
        let empty = fixture_feed(Vec::new());
        let malformed = b"invalid protobuf";
        let mut first = capture("first", start, Some(&empty));
        first.etag = Some("sample-etag".into());
        first.last_modified = Some("Sat, 14 Nov 2026 00:00:00 GMT".into());
        first.content_type = Some("application/x-protobuf".into());
        first.content_encoding = Some("gzip".into());
        journal.commit(&first, Some(&empty))?;
        let mut repeated = capture("repeat", start + 30_000, Some(&empty));
        repeated.http_status = Some(304);
        repeated.outcome = "unchanged".into();
        journal.commit(&repeated, None)?;
        let mut invalid = capture("invalid", start + 60_000, None);
        invalid.outcome = "failed".into();
        invalid.validation_status = "invalid".into();
        invalid.error_category = Some("invalid_protobuf".into());
        invalid.payload_length = Some(malformed.len() as u64);
        invalid.payload_sha256 = Some(sha256(malformed));
        journal.commit(&invalid, Some(malformed))?;

        let source_rows = journal.captures_in_range_after(start, end, None, 0, 10)?;
        let published = compact_test_day(&journal, &outbox, date)?;
        let original = validate(&published[0])?;
        let marker = crate::journal::EvictedPartition {
            agency: original.agency.clone(),
            date,
            manifest_key: manifest_path(&original),
            manifest_sha256: hash_file(&published[0])?.1,
            last_sequence: original.last_sequence,
            capture_count: original.capture_count,
        };
        let restored_manifest = restored.join(&marker.manifest_key);
        fs::create_dir_all(restored_manifest.parent().unwrap())?;
        fs::copy(&published[0], &restored_manifest)?;
        for file in &original.files {
            if matches!(file.table.as_str(), "captures" | "snapshot_bodies") {
                let destination = restored.join(&file.path);
                fs::create_dir_all(destination.parent().unwrap())?;
                fs::copy(outbox.join(&file.path), destination)?;
            }
        }

        let high_water = marker.last_sequence.to_string();
        journal.set_state("raw_export_sequence", &high_water)?;
        journal.set_state("raw_uploaded_sequence", &high_water)?;
        assert!(journal.evict_partition(&marker)?);
        journal.collect_payload_garbage(128)?;
        assert!(journal.read_payload(&sha256(&empty)).is_err());
        assert!(
            journal
                .captures_in_range_after(start, end, None, 0, 10)?
                .is_empty()
        );

        let late = fixture_feed(vec![FeedEntity {
            id: Some("new".into()),
            ..Default::default()
        }]);
        journal.commit(&capture("late", start + 90_000, Some(&late)), Some(&late))?;
        assert!(
            compact_test_day(&journal, &outbox, date)
                .unwrap_err()
                .to_string()
                .contains("restore all evicted")
        );

        // An interrupted attempt may have restored an earlier row even if a shard
        // is missing or corrupt when maintenance retries.
        journal.rehydrate_capture(&marker, source_rows[2].0, &invalid, None)?;
        let body_file = table_file(&original, Table::Bodies);
        let restored_body = restored.join(&body_file.path);
        fs::remove_file(&restored_body)?;
        assert!(rehydrate_partition(&mut journal, &marker, &restored_manifest).is_err());
        assert_eq!(journal.evicted_partitions(date)?, vec![marker.clone()]);
        fs::write(&restored_body, b"damaged")?;
        let error = rehydrate_partition(&mut journal, &marker, &restored_manifest).unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        assert_eq!(journal.evicted_partitions(date)?, vec![marker.clone()]);
        assert!(compact_test_day(&journal, &outbox, date).is_err());

        fs::copy(outbox.join(&body_file.path), &restored_body)?;
        rehydrate_partition(&mut journal, &marker, &restored_manifest)?;
        assert!(journal.evicted_partitions(date)?.is_empty());
        assert_eq!(journal.read_payload(&sha256(&empty))?, empty);
        assert!(journal.read_payload(&sha256(malformed)).is_err());
        let rows = journal.captures_in_range_after(start, end, None, 0, 10)?;
        assert_eq!(
            serde_json::to_value(&rows[..3])?,
            serde_json::to_value(&source_rows)?
        );
        assert!(rows[3].0 > marker.last_sequence);

        let cumulative = compact_test_day(&journal, &outbox, date)?;
        assert_ne!(cumulative, published);
        let replacement = validate(&cumulative[0])?;
        assert_eq!(replacement.capture_count, 4);
        assert_eq!(replacement.valid_capture_count, 3);
        assert_eq!(replacement.last_sequence, rows[3].0);
        assert_eq!(reconstruct(&cumulative[0], "repeat")?, empty);
        assert_eq!(reconstruct(&cumulative[0], "late")?, late);
        assert_eq!(validate(&published[0])?.capture_count, 3);
        Ok(())
    }

    #[test]
    fn reuses_locally_pruned_generation_only_with_complete_upload_receipts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let (start, _) = day_bounds(date)?;
        let body = fixture_feed(Vec::new());
        journal.commit(&capture("first", start, Some(&body)), Some(&body))?;
        let published = compact_test_day(&journal, &outbox, date)?;
        let manifest = validate(&published[0])?;
        let key = manifest_path(&manifest);
        let (bytes, hash) = hash_file(&published[0])?;
        let missing = outbox.join(&manifest.files[0].path);
        fs::remove_file(&missing)?;

        journal.set_state("upload_destination_sha256_v1", &sha256(b"test bucket"))?;
        let persist = |key: &str, bytes: u64, hash: &str| -> Result<()> {
            let receipt = crate::storage::UploadReceipt {
                key: key.into(),
                sha256: hash.into(),
                bytes,
                verified_at: 1,
                uploaded_at: None,
            };
            journal.set_state(
                &format!("uploaded:{key}"),
                &serde_json::to_string(&receipt)?,
            )
        };
        persist(&key, bytes, &hash)?;
        for file in &manifest.files[1..] {
            persist(&file.path, file.bytes, &file.sha256)?;
        }
        let error = compact_test_day(&journal, &outbox, date).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("without verified upload receipts")
        );

        let missing_file = &manifest.files[0];
        persist(&missing_file.path, missing_file.bytes, &missing_file.sha256)?;
        assert_eq!(compact_test_day(&journal, &outbox, date)?, published);
        assert!(!missing.exists());
        Ok(())
    }

    #[test]
    fn retries_partial_publication_and_versions_late_captures() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let (start, _) = day_bounds(date)?;
        let empty = fixture_feed(Vec::new());
        journal.commit(&capture("first", start, Some(&empty)), Some(&empty))?;
        let published = compact_test_day(&journal, &outbox, date)?;
        let expected = fs::read(&published[0])?;
        let original = validate(&published[0])?;

        // Simulate a crash after some of the immutable files were linked.
        fs::remove_file(&published[0])?;
        fs::remove_file(outbox.join(&original.files[0].path))?;
        let stage = dir.path().join(".compact-stage");
        fs::create_dir(&stage)?;
        fs::write(stage.join("interrupted-data"), b"partial")?;

        assert_eq!(compact_test_day(&journal, &outbox, date)?, published);
        assert_eq!(fs::read(&published[0])?, expected);
        assert!(!stage.exists());

        journal.commit(&capture("late", start + 30_000, Some(&empty)), Some(&empty))?;
        let superseding = compact_test_day(&journal, &outbox, date)?;
        assert_ne!(superseding, published);
        assert_eq!(validate(&published[0])?.capture_count, 1);
        assert_eq!(validate(&superseding[0])?.capture_count, 2);
        assert_eq!(reconstruct(&superseding[0], "late")?, empty);
        assert_eq!(reconstruct(&superseding[0], "first")?, empty);

        fs::write(outbox.join(&original.files[0].path), b"damaged")?;
        assert!(validate(&published[0]).is_err());
        assert_eq!(validate(&superseding[0])?.capture_count, 2);
        Ok(())
    }
}
