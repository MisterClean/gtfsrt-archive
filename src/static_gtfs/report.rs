//! Bulk schedule linkage for a verified agency/day realtime generation.
mod index;
mod refs;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use arrow_array::{
    Date32Array, RecordBatch, StringArray, TimestampMillisecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, NaiveDate, Utc};
use fs2::FileExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::archive;
use crate::journal::{create_directory, sync_directory};
use crate::model::sha256;
use crate::raw::durable_write;

use self::index::{Index, IndexedVersion};
use self::refs::Reference;
pub use self::refs::Resolution;
use super::FeedInfo;

const REPORT_SCHEMA_VERSION: u32 = 1;
const MAX_INDEX_BYTES: u64 = 3 * 1024 * 1024 * 1024;
const MAX_ARTIFACT_BYTES: u64 = 256 * 1024 * 1024;
const STATIC_METADATA_LIMIT: u64 = 20 * 1024 * 1024;

#[derive(Debug, Serialize)]
pub struct StaticLinkageReport {
    pub schema_version: u32,
    pub agency: String,
    pub date: NaiveDate,
    pub realtime_generation: String,
    pub realtime_manifest_sha256: String,
    pub manifest_key: String,
    pub static_versions: u64,
    pub unique_references: u64,
    pub observations: u64,
    pub resolution_counts: BTreeMap<Resolution, u64>,
    pub files: Vec<LinkageArtifact>,
}

#[derive(Debug, Serialize)]
pub struct LinkageArtifact {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub rows: u64,
}

#[derive(Deserialize, Serialize)]
struct VersionInventory {
    schema_version: u32,
    agency_id: String,
    source_url: String,
    config_version: String,
    collector_version: String,
    retrieved_at: DateTime<Utc>,
    sha256: String,
    bytes: u64,
    zip_key: String,
    schedule: ScheduleInventory,
}

#[derive(Deserialize, Serialize)]
struct ScheduleInventory {
    calendar_start_date: Option<NaiveDate>,
    calendar_end_date: Option<NaiveDate>,
    feed_info: Vec<FeedInfo>,
    metadata_issues: Vec<String>,
}

struct Workspace {
    stage: PathBuf,
    reserve: u64,
    _lock: File,
}

impl Workspace {
    fn open(data_dir: &Path, reserve: u64) -> Result<Self> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(data_dir.join("static-linkage.lock"))?;
        lock.try_lock_exclusive()
            .context("another static linkage report is running")?;
        let stage = data_dir.join(".static-linkage");
        match fs::remove_dir_all(&stage) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir(&stage)?;
        let workspace = Self {
            stage,
            reserve,
            _lock: lock,
        };
        workspace.check_space(0)?;
        Ok(workspace)
    }

    fn check_space(&self, bytes: u64) -> io::Result<()> {
        if fs2::available_space(&self.stage)? < self.reserve.saturating_add(bytes) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "static linkage report reached volume reserve",
            ));
        }
        Ok(())
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.stage)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "could not clean static linkage staging");
        }
    }
}

struct BoundedArtifact<'a> {
    file: File,
    workspace: &'a Workspace,
    bytes: u64,
}

impl Write for BoundedArtifact<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.bytes.saturating_add(data.len() as u64) > MAX_ARTIFACT_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "static linkage artifact exceeds size limit",
            ));
        }
        self.workspace.check_space(data.len() as u64)?;
        let written = self.file.write(data)?;
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

type RowsWriter<'a> = zstd::stream::write::Encoder<'static, BoundedArtifact<'a>>;

fn writer<'a>(workspace: &'a Workspace, path: &Path) -> Result<RowsWriter<'a>> {
    let file = File::create(path)?;
    Ok(zstd::stream::write::Encoder::new(
        BoundedArtifact {
            file,
            workspace,
            bytes: 0,
        },
        3,
    )?)
}

fn write_row(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    Ok(())
}

struct InventoryParquet<'a> {
    schema: Arc<Schema>,
    writer: ArrowWriter<BoundedArtifact<'a>>,
}

fn parquet_writer<'a>(workspace: &'a Workspace, path: &Path) -> Result<InventoryParquet<'a>> {
    let schema = Schema::new(vec![
        Field::new("schema_version", DataType::UInt32, false),
        Field::new("agency_id", DataType::Utf8, false),
        Field::new("sha256", DataType::Utf8, false),
        Field::new("bytes", DataType::UInt64, false),
        Field::new("source_url", DataType::Utf8, false),
        Field::new("zip_key", DataType::Utf8, false),
        Field::new(
            "retrieved_at",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        Field::new("config_version", DataType::Utf8, false),
        Field::new("collector_version", DataType::Utf8, false),
        Field::new("calendar_start_date", DataType::Date32, true),
        Field::new("calendar_end_date", DataType::Date32, true),
        Field::new("feed_info_json", DataType::Utf8, false),
        Field::new("metadata_issues_json", DataType::Utf8, false),
    ]);
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let file = File::create(path)?;
    let schema = Arc::new(schema);
    let writer = ArrowWriter::try_new(
        BoundedArtifact {
            file,
            workspace,
            bytes: 0,
        },
        Arc::clone(&schema),
        Some(properties),
    )?;
    Ok(InventoryParquet { schema, writer })
}

fn write_inventory_parquet(
    inventory: &mut InventoryParquet<'_>,
    row: &VersionInventory,
) -> Result<()> {
    let strings = |value: &str| Arc::new(StringArray::from(vec![value]));
    let dates = |value: Option<NaiveDate>| -> Result<_> {
        let days = value
            .map(|date| i32::try_from((date - DateTime::UNIX_EPOCH.date_naive()).num_days()))
            .transpose()?;
        Ok(Arc::new(Date32Array::from(vec![days])))
    };
    let batch = RecordBatch::try_new(
        Arc::clone(&inventory.schema),
        vec![
            Arc::new(UInt32Array::from(vec![row.schema_version])),
            strings(&row.agency_id),
            strings(&row.sha256),
            Arc::new(UInt64Array::from(vec![row.bytes])),
            strings(&row.source_url),
            strings(&row.zip_key),
            Arc::new(
                TimestampMillisecondArray::from(vec![row.retrieved_at.timestamp_millis()])
                    .with_timezone("UTC"),
            ),
            strings(&row.config_version),
            strings(&row.collector_version),
            dates(row.schedule.calendar_start_date)?,
            dates(row.schedule.calendar_end_date)?,
            strings(&serde_json::to_string(&row.schedule.feed_info)?),
            strings(&serde_json::to_string(&row.schedule.metadata_issues)?),
        ],
    )?;
    inventory.writer.write(&batch)?;
    inventory.writer.flush()?;
    Ok(())
}

/// Builds a durable linkage dataset using local verified realtime manifest shards and static ZIPs.
pub fn report_static_linkage(data_dir: &Path, manifest_path: &Path) -> Result<StaticLinkageReport> {
    create_directory(data_dir)?;
    let reserve = (u128::from(fs2::total_space(data_dir)?) * 15).div_ceil(100) as u64;
    report(data_dir, manifest_path, reserve)
}

fn report(data_dir: &Path, manifest_path: &Path, reserve: u64) -> Result<StaticLinkageReport> {
    let manifest = archive::read_manifest_metadata(manifest_path)?;
    let manifest_hash = hash_file(manifest_path, 32 * 1024 * 1024)?.1;
    ensure!(
        !manifest.agency.is_empty()
            && manifest
                .agency
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "invalid agency on realtime manifest"
    );
    let workspace = Workspace::open(data_dir, reserve)?;
    let connection = Connection::open(workspace.stage.join("linkage.sqlite"))?;
    let mut index = Index::new(connection, MAX_INDEX_BYTES)?;
    {
        let mut take = index.references()?;
        let mut groups = refs::Modifications::default();
        let mut scanned = 0_u64;
        let mut insert = |reference, observation: &Observed| {
            scanned += 1;
            if scanned.is_multiple_of(8192) {
                crate::poll_pressure::yield_to_polls(data_dir);
                workspace.check_space(0)?;
            }
            take.insert(reference, observation)
        };
        archive::visit_parsed_snapshots(manifest_path, |sequence, capture, feed| {
            if let Some(feed) = feed {
                groups.visit(capture, sequence, feed, &mut insert)?;
            }
            Ok(())
        })?;
        groups.flush(insert)?;
        take.commit()?;
    }

    let outbox = data_dir.join("outbox");
    let stage_inventory = workspace.stage.join("static_versions.jsonl.zst");
    let stage_references = workspace.stage.join("references.jsonl.zst");
    let stage_parquet = workspace.stage.join("static_versions.parquet");
    let mut inventory_writer = writer(&workspace, &stage_inventory)?;
    let mut inventory_parquet = parquet_writer(&workspace, &stage_parquet)?;
    let versions = index_archives(&outbox, &manifest.agency, &workspace, &mut index, |row| {
        write_row(&mut inventory_writer, row)?;
        write_inventory_parquet(&mut inventory_parquet, row)
    })?;
    inventory_writer.finish()?.file.sync_all()?;
    inventory_parquet.writer.close()?;
    File::open(&stage_parquet)?.sync_all()?;

    let mut references_writer = writer(&workspace, &stage_references)?;
    let mut unique_references = 0_u64;
    let mut observations = 0_u64;
    let mut resolution_counts = BTreeMap::new();
    index.report(|reference, observed| {
        if unique_references.is_multiple_of(8192) {
            crate::poll_pressure::yield_to_polls(data_dir);
        }
        let evaluation = evaluate(&index, &versions, reference, observed)?;
        *resolution_counts.entry(evaluation.resolution).or_default() += 1;
        unique_references += 1;
        observations += evaluation.observed.occurrences;
        write_row(&mut references_writer, &evaluation)
    })?;
    references_writer.finish()?.file.sync_all()?;

    let (inventory_bytes, inventory_hash) = hash_file(&stage_inventory, MAX_ARTIFACT_BYTES)?;
    let (references_bytes, references_hash) = hash_file(&stage_references, MAX_ARTIFACT_BYTES)?;
    let (parquet_bytes, parquet_hash) = hash_file(&stage_parquet, MAX_ARTIFACT_BYTES)?;
    let generation = sha256(
        format!("{manifest_hash}:{inventory_hash}:{references_hash}:{parquet_hash}").as_bytes(),
    );
    let prefix = format!(
        "v1/agency={}/date={}/{}",
        manifest.agency, manifest.date, generation
    );
    let artifacts = vec![
        LinkageArtifact {
            path: format!("validation/static-linkage/{prefix}/static_versions.jsonl.zst"),
            sha256: inventory_hash,
            bytes: inventory_bytes,
            rows: versions.len() as u64,
        },
        LinkageArtifact {
            path: format!("validation/static-linkage/{prefix}/references.jsonl.zst"),
            sha256: references_hash,
            bytes: references_bytes,
            rows: unique_references,
        },
        LinkageArtifact {
            path: format!("validation/static-linkage/{prefix}/static_versions.parquet"),
            sha256: parquet_hash,
            bytes: parquet_bytes,
            rows: versions.len() as u64,
        },
    ];
    for (source, item) in [stage_inventory, stage_references, stage_parquet]
        .iter()
        .zip(&artifacts)
    {
        publish(source, &outbox.join(&item.path), item)?;
    }

    let report = StaticLinkageReport {
        schema_version: REPORT_SCHEMA_VERSION,
        agency: manifest.agency,
        date: manifest.date,
        realtime_generation: manifest.generation,
        realtime_manifest_sha256: manifest_hash,
        manifest_key: format!("manifests/static-linkage/{prefix}.json"),
        static_versions: versions.len() as u64,
        unique_references,
        observations,
        resolution_counts,
        files: artifacts,
    };
    durable_write(
        &outbox.join(&report.manifest_key),
        &serde_json::to_vec(&report)?,
    )?;
    Ok(report)
}

fn index_archives(
    outbox: &Path,
    agency: &str,
    workspace: &Workspace,
    index: &mut Index,
    mut output: impl FnMut(&VersionInventory) -> Result<()>,
) -> Result<Vec<IndexedVersion>> {
    let root = outbox.join(format!("static/{agency}/versions"));
    let entries = match fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            paths.push(entry.path());
        }
    }
    paths.sort();

    let mut result = Vec::new();
    for directory in paths {
        workspace.check_space(0)?;
        let hash = directory
            .file_name()
            .and_then(|name| name.to_str())
            .context("invalid static version directory")?;
        ensure!(
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')),
            "invalid static version hash"
        );
        let metadata_path = directory.join("metadata.json");
        ensure!(
            metadata_path.metadata()?.len() <= STATIC_METADATA_LIMIT,
            "static metadata exceeds size limit"
        );
        let inventory: VersionInventory = serde_json::from_reader(BufReader::new(
            File::open(metadata_path)?.take(STATIC_METADATA_LIMIT + 1),
        ))?;
        let zip = directory.join("feed.zip");
        let (bytes, digest) = hash_file(&zip, 256 * 1024 * 1024)?;
        ensure!(
            inventory.sha256 == hash
                && inventory.sha256 == digest
                && inventory.bytes == bytes
                && inventory.agency_id == agency
                && inventory.zip_key == format!("static/{agency}/versions/{hash}/feed.zip"),
            "static archive conflicts with version provenance"
        );

        let id = i64::try_from(result.len())?;
        let skip_calendar = inventory
            .schedule
            .metadata_issues
            .iter()
            .any(|issue| issue == "invalid_calendar");
        let skip_exceptions = inventory
            .schedule
            .metadata_issues
            .iter()
            .any(|issue| issue == "invalid_calendar_dates");
        index
            .load_version(id, &zip, skip_calendar, skip_exceptions, || {
                crate::poll_pressure::yield_to_polls(outbox.parent().unwrap_or(outbox));
                workspace.check_space(0)
            })
            .with_context(|| format!("index static schedule {hash}"))?;
        output(&inventory)?;
        result.push(IndexedVersion {
            id,
            sha256: digest,
            retrieved_at: inventory.retrieved_at,
            calendar_incomplete: skip_calendar || skip_exceptions,
        });
    }
    Ok(result)
}

type Observed = refs::Observed;

#[derive(Serialize)]
struct Candidate<'a> {
    sha256: &'a str,
    retrieved_at: DateTime<Utc>,
    timing: Timing,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Timing {
    #[serde(rename = "available_for_all_observations")]
    AvailableThroughout,
    #[serde(rename = "retrieved_after_some_observations")]
    LaterForSome,
    #[serde(rename = "retrieved_after_all_observations")]
    LaterForAll,
}

#[derive(Serialize)]
struct Evaluation<'a> {
    reference: Reference,
    observed: Observed,
    resolution: Resolution,
    missing_trip_id: bool,
    missing_service_date: bool,
    invalid_service_date: bool,
    realtime_change: bool,
    candidates: Vec<Candidate<'a>>,
    active_trip_versions: u64,
    inactive_trip_versions: u64,
    unknown_calendar_versions: u64,
    missing_trip_versions: u64,
    unresolved_stop_versions: u64,
}

fn evaluate<'a>(
    index: &Index,
    versions: &'a [IndexedVersion],
    reference: Reference,
    observed: Observed,
) -> Result<Evaluation<'a>> {
    let trip = reference
        .trip_id
        .as_deref()
        .filter(|value| !value.is_empty());
    let raw_date = reference
        .service_date
        .as_deref()
        .filter(|value| !value.is_empty());
    let date = raw_date.and_then(|date| super::parse_date(date).ok());
    let realtime_change = reference.realtime_change();
    let mut result = Evaluation {
        missing_trip_id: trip.is_none(),
        missing_service_date: raw_date.is_none(),
        invalid_service_date: raw_date.is_some() && date.is_none(),
        realtime_change,
        reference,
        observed,
        resolution: Resolution::MissingIdentity,
        candidates: Vec::new(),
        active_trip_versions: 0,
        inactive_trip_versions: 0,
        unknown_calendar_versions: 0,
        missing_trip_versions: 0,
        unresolved_stop_versions: 0,
    };
    let Some((trip, date)) = result
        .reference
        .trip_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .zip(date)
    else {
        return Ok(result);
    };
    for version in versions {
        match index.match_reference(version, trip, date, &result.reference)? {
            index::Match::MissingTrip => result.missing_trip_versions += 1,
            index::Match::Inactive => result.inactive_trip_versions += 1,
            index::Match::UnknownCalendar => result.unknown_calendar_versions += 1,
            index::Match::MissingStop => {
                result.active_trip_versions += 1;
                result.unresolved_stop_versions += 1;
            }
            index::Match::Compatible => {
                result.active_trip_versions += 1;
                let retrieved = version.retrieved_at.timestamp_millis();
                let timing = if retrieved > result.observed.last_at {
                    Timing::LaterForAll
                } else if retrieved > result.observed.first_at {
                    Timing::LaterForSome
                } else {
                    Timing::AvailableThroughout
                };
                result.candidates.push(Candidate {
                    sha256: &version.sha256,
                    retrieved_at: version.retrieved_at,
                    timing,
                });
            }
        }
    }
    result.resolution = match result.candidates.as_slice() {
        _ if realtime_change => Resolution::RealtimeChange,
        _ if versions.is_empty() => Resolution::NoStaticVersions,
        [_, _, ..] => Resolution::Ambiguous,
        [candidate] if !matches!(candidate.timing, Timing::AvailableThroughout) => {
            Resolution::LaterRetrievedCandidate
        }
        [_] if result.unknown_calendar_versions > 0 => Resolution::CalendarUncertain,
        [_] => Resolution::Compatible,
        [] if result.unknown_calendar_versions > 0 => Resolution::CalendarUncertain,
        [] if result.unresolved_stop_versions > 0 => Resolution::StopUnresolved,
        [] => Resolution::TripUnresolved,
    };
    Ok(result)
}

fn hash_file(path: &Path, max_bytes: u64) -> Result<(u64, String)> {
    let mut file = File::open(path)?.take(max_bytes + 1);
    let mut hash = Sha256::new();
    let bytes = io::copy(&mut file, &mut hash)?;
    ensure!(bytes <= max_bytes, "input file exceeds linkage size limit");
    Ok((bytes, hex::encode(hash.finalize())))
}

fn publish(source: &Path, path: &Path, artifact: &LinkageArtifact) -> Result<()> {
    let parent = path.parent().context("linkage output has no parent")?;
    create_directory(parent)?;
    match fs::hard_link(source, path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let (bytes, hash) = hash_file(path, MAX_ARTIFACT_BYTES)?;
            ensure!(
                bytes == artifact.bytes && hash == artifact.sha256,
                "immutable linkage artifact conflict"
            );
        }
        Err(error) => return Err(error.into()),
    }
    sync_directory(parent)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use protobuf::{EnumOrUnknown, Message, MessageField};
    use serde_json::json;
    use zip::{ZipWriter, write::SimpleFileOptions};

    use crate::journal::Journal;
    use crate::model::Capture;
    use crate::proto::gtfs_realtime::{
        FeedEntity, FeedHeader, FeedMessage, TripDescriptor, TripModifications, TripUpdate,
        trip_descriptor::ScheduleRelationship, trip_modifications::SelectedTrips,
        trip_update::StopTimeUpdate,
    };

    use super::*;

    fn archive_version(
        data: &Path,
        sequence: u32,
        retrieved: &str,
        exceptions: &str,
    ) -> Result<String> {
        let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
        let stops = format!("trip_id,stop_id,stop_sequence\nT,S,{sequence}\n");
        for (name, contents) in [
            ("trips.txt", "trip_id,service_id\nT,service\n"),
            ("stop_times.txt", stops.as_str()),
            (
                "calendar.txt",
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nservice,1,1,1,1,1,1,1,20261101,20261130\n",
            ),
            ("calendar_dates.txt", exceptions),
        ] {
            zip.start_file(name, SimpleFileOptions::default())?;
            zip.write_all(contents.as_bytes())?;
        }
        let zip = zip.finish()?.into_inner();
        let hash = sha256(&zip);
        let dir = format!("static/sample/versions/{hash}");
        let zip_key = format!("{dir}/feed.zip");
        let metadata = json!({
            "schema_version": 1, "agency_id": "sample",
            "source_url": "https://example.invalid/gtfs.zip",
            "config_version": "test", "collector_version": "test",
            "retrieved_at": retrieved, "sha256": hash, "bytes": zip.len(),
            "zip_key": zip_key,
            "schedule": {
                "calendar_start_date": "2026-11-01",
                "calendar_end_date": "2026-12-03",
                "feed_info": [{"feed_version": "test-v1"}],
                "metadata_issues": [],
            },
        });
        let outbox = data.join("outbox");
        durable_write(&outbox.join(&zip_key), &zip)?;
        durable_write(
            &outbox.join(dir).join("metadata.json"),
            &serde_json::to_vec(&metadata)?,
        )?;
        Ok(hash)
    }

    fn trip(
        entity: &str,
        trip_id: Option<&str>,
        service_date: Option<&str>,
        relationship: Option<ScheduleRelationship>,
        stops: &[(Option<&str>, Option<u32>)],
    ) -> FeedEntity {
        FeedEntity {
            id: Some(entity.to_owned()),
            trip_update: MessageField::some(TripUpdate {
                trip: MessageField::some(TripDescriptor {
                    trip_id: trip_id.map(str::to_owned),
                    start_date: service_date.map(str::to_owned),
                    schedule_relationship: relationship.map(EnumOrUnknown::new),
                    ..TripDescriptor::default()
                }),
                stop_time_update: stops
                    .iter()
                    .map(|(stop, sequence)| StopTimeUpdate {
                        stop_id: stop.map(str::to_owned),
                        stop_sequence: *sequence,
                        ..StopTimeUpdate::default()
                    })
                    .collect(),
                ..TripUpdate::default()
            }),
            ..FeedEntity::default()
        }
    }

    fn save_capture(
        journal: &mut Journal,
        at: i64,
        attempt_id: &str,
        feed: &FeedMessage,
    ) -> Result<()> {
        let body = feed.write_to_bytes()?;
        journal.commit(
            &Capture {
                attempt_id: attempt_id.to_owned(),
                agency_id: "sample".to_owned(),
                feed_id: "sample-trips".to_owned(),
                config_version: "test".to_owned(),
                scheduled_at: at,
                started_at: Some(at),
                completed_at: at + 1,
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
                payload_length: Some(body.len() as u64),
                payload_sha256: Some(sha256(&body)),
                entity_count: Some(feed.entity.len() as u64),
                collector_version: "test".to_owned(),
                schema_version: 1,
            },
            Some(&body),
        )
    }

    fn modified_feed(trips: usize, dates: usize) -> FeedMessage {
        FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".to_owned()),
                ..FeedHeader::default()
            }),
            entity: vec![FeedEntity {
                id: Some("detour".into()),
                trip_modifications: MessageField::some(TripModifications {
                    selected_trips: vec![SelectedTrips {
                        trip_ids: (0..trips).map(|i| i.to_string()).collect(),
                        ..Default::default()
                    }],
                    service_dates: (0..dates).map(|i| (20261101 + i).to_string()).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn repeated_modifications_keep_counts_and_attempt_order_across_flushes() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let feed = modified_feed(2, 1);
        save_capture(&mut journal, 2000, "later", &feed)?;
        save_capture(&mut journal, 1000, "first", &feed)?;
        save_capture(&mut journal, 2000, "last", &feed)?;
        let rows = journal.captures_after(0, 3)?;
        let mut index = Index::new(Connection::open_in_memory()?, MAX_INDEX_BYTES)?;
        for batch in rows.chunks(2) {
            let mut take = index.references()?;
            let mut groups = refs::Modifications::default();
            for (sequence, capture) in batch {
                groups.visit(capture, *sequence, &feed, |_, _| unreachable!())?;
            }
            let mut expanded = 0;
            groups.flush(|reference, observed| {
                expanded += 1;
                assert_eq!(observed.occurrences, batch.len() as u64);
                take.insert(reference, observed)
            })?;
            assert_eq!(expanded, 2);
            take.commit()?;
        }
        let mut unique = 0;
        index.report(|reference, observed| {
            unique += 1;
            assert_eq!(reference.modification_id.as_deref(), Some("detour"));
            assert_eq!(observed.occurrences, 3);
            assert_eq!(observed.first_sequence, 2);
            assert_eq!(observed.first_attempt_id, "first");
            assert_eq!(observed.last_sequence, 3);
            assert_eq!(observed.last_attempt_id, "last");
            Ok(())
        })?;
        assert_eq!(unique, 2);
        Ok(())
    }

    #[test]
    fn large_modifications_are_counted_without_truncation_and_excess_work_is_rejected() -> Result<()>
    {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let feed = modified_feed(10_001, 20);
        save_capture(&mut journal, 1000, "large", &feed)?;
        let capture = &journal.captures_after(0, 1)?[0].1;
        let mut groups = refs::Modifications::default();
        groups.visit(capture, 1, &feed, |_, _| unreachable!())?;
        let mut count = 0;
        groups.flush(|_, _| {
            count += 1;
            Ok(())
        })?;
        assert_eq!(count, 200_020);
        assert!(
            groups
                .visit(
                    capture,
                    2,
                    &modified_feed(10_001, 200),
                    |_, _| unreachable!()
                )
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn reports_candidate_ambiguity_explicit_missing_identity_and_calendar_exceptions() -> Result<()>
    {
        let data = tempfile::tempdir()?;
        let data = data.path();
        let outbox = data.join("outbox");
        let early = archive_version(
            data,
            1,
            "2026-11-01T00:00:00Z",
            "service_id,date,exception_type\nservice,20261114,2\nservice,20261203,1\n",
        )?;
        let late = archive_version(
            data,
            9,
            "2026-11-15T00:00:00Z",
            "service_id,date,exception_type\n",
        )?;
        let day = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
        let at = day
            .and_hms_opt(12, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_millis();
        let feed = FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".to_owned()),
                ..FeedHeader::default()
            }),
            entity: vec![
                trip(
                    "ambiguous",
                    Some("T"),
                    Some("20261113"),
                    None,
                    &[
                        (Some("S"), Some(1)),
                        (Some("S"), Some(9)),
                        (Some("missing"), None),
                        (None, Some(1)),
                    ],
                ),
                trip("exception_removed", Some("T"), Some("20261114"), None, &[]),
                trip("exception_added", Some("T"), Some("20261203"), None, &[]),
                trip("missing_date", Some("T"), None, None, &[(Some("S"), None)]),
                trip("invalid_date", Some("T"), Some("20261145"), None, &[]),
                trip(
                    "missing_trip",
                    None,
                    Some("20261113"),
                    None,
                    &[(Some("S"), None)],
                ),
                trip("unknown_trip", Some("absent"), Some("20261113"), None, &[]),
                trip(
                    "realtime_only",
                    Some("T"),
                    Some("20261113"),
                    Some(ScheduleRelationship::NEW),
                    &[],
                ),
            ],
            ..FeedMessage::default()
        };
        let mut journal = Journal::open(data)?;
        save_capture(&mut journal, at, "first", &feed)?;
        save_capture(&mut journal, at + 30_000, "last", &feed)?;
        let source = archive::compact_test_day(&journal, &outbox, day)?
            .pop()
            .unwrap();
        let result = report(data, &source, 0)?;
        assert_eq!(result.static_versions, 2);
        assert_eq!(result.unique_references, 14);
        assert_eq!(result.observations, 28);
        assert_eq!(result.files.len(), 3);
        assert!(outbox.join(&result.manifest_key).is_file());

        let artifact = result
            .files
            .iter()
            .find(|file| file.path.ends_with("/references.jsonl.zst"))
            .unwrap();
        let decoder = zstd::stream::read::Decoder::new(File::open(outbox.join(&artifact.path))?)?;
        let rows: Vec<serde_json::Value> = std::io::BufRead::lines(BufReader::new(decoder))
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .collect();
        let find = |entity, source| {
            rows.iter()
                .find(|row| {
                    row["reference"]["entity_id"] == entity && row["reference"]["source"] == source
                })
                .unwrap()
        };
        let ambiguous = find("ambiguous", "trip_update");
        assert_eq!(ambiguous["resolution"], "ambiguous");
        assert_eq!(ambiguous["candidates"].as_array().unwrap().len(), 2);
        assert!(
            ambiguous["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|candidate| {
                    candidate["sha256"] == late
                        && candidate["timing"] == "retrieved_after_all_observations"
                })
        );
        assert_eq!(ambiguous["observed"]["occurrences"], 2);
        assert_eq!(ambiguous["observed"]["first_attempt_id"], "first");
        assert_eq!(ambiguous["observed"]["last_attempt_id"], "last");
        assert_eq!(
            find("exception_removed", "trip_update")["resolution"],
            "later_retrieved_candidate"
        );
        assert_eq!(
            find("exception_removed", "trip_update")["inactive_trip_versions"],
            1
        );
        assert_eq!(
            find("exception_added", "trip_update")["candidates"][0]["sha256"],
            early
        );
        assert_eq!(
            find("invalid_date", "trip_update")["invalid_service_date"],
            true
        );
        assert_eq!(
            find("missing_date", "trip_update_stop")["missing_service_date"],
            true
        );
        assert_eq!(
            find("missing_trip", "trip_update_stop")["missing_trip_id"],
            true
        );
        assert_eq!(
            find("unknown_trip", "trip_update")["resolution"],
            "trip_unresolved"
        );
        assert_eq!(
            find("realtime_only", "trip_update")["resolution"],
            "realtime_change"
        );
        assert!(
            rows.iter()
                .any(|row| row["reference"]["stop_id"] == "missing"
                    && row["resolution"] == "stop_unresolved")
        );
        assert!(rows.iter().any(|row| row["reference"]["stop_sequence"] == 1
            && row["reference"]["stop_id"].is_null()
            && row["resolution"] == "compatible"));

        let parquet = result
            .files
            .iter()
            .find(|file| file.path.ends_with("/static_versions.parquet"))
            .unwrap();
        let inventory =
            ParquetRecordBatchReaderBuilder::try_new(File::open(outbox.join(&parquet.path))?)?;
        assert_eq!(inventory.metadata().file_metadata().num_rows(), 2);
        assert_eq!(
            inventory
                .schema()
                .field_with_name("calendar_start_date")?
                .data_type(),
            &DataType::Date32
        );
        assert_eq!(report(data, &source, 0)?.manifest_key, result.manifest_key);
        Ok(())
    }
}
