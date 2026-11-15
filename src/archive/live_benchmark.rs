//! Measure committed capture bodies with one agency/day of scratch data at a time.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use arrow_array::{Int32Array, Int64Array, LargeBinaryArray, UInt32Array, UInt64Array};
use chrono::NaiveDate;
use protobuf::CodedInputStream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    model::{Capture, sha256},
    proto::gtfs_realtime::trip_update::StopTimeUpdate,
    raw, storage,
};

use super::{
    ArchiveLayout, ArchiveManifest, DiskReserve,
    benchmark::{PARQUET_TRIALS, ParquetTrial, projected_scan, projected_scan_with_size},
    collect_files,
    encode::{INPUT_BATCH_BYTES, INPUT_BATCH_ROWS, Input, write_inputs},
    hash_file, manifest_path, read_manifest_metadata,
    schema::{Table, Tables},
    table_paths,
    verify::validate_with_stops,
    visit_snapshots,
};

const RAW_LEVELS: [i32; 3] = [3, 9, 19];
const MAX_RAW_BLOCK_BYTES: u64 = 128 * 1024 * 1024;
const QUERY_ATTEMPTS: usize = 8;
const QUERY_ENTITIES: u32 = 2_048;
const TRIAL_RESULT: &str = "trial.json";

#[derive(Clone, Copy)]
enum Trial {
    Parquet(ParquetTrial),
    Raw(i32),
}

impl Trial {
    fn all() -> impl Iterator<Item = Self> {
        PARQUET_TRIALS
            .iter()
            .copied()
            .map(Self::Parquet)
            .chain(RAW_LEVELS.into_iter().map(Self::Raw))
    }

    fn id(self) -> String {
        match self {
            Self::Parquet(trial) => trial.id.into(),
            Self::Raw(level) => format!("raw-zstd-{level}"),
        }
    }

    fn config(self) -> Value {
        match self {
            Self::Raw(level) => json!({"format": "raw", "zstd_level": level}),
            Self::Parquet(trial) => json!({
                "format": "parquet",
                "layout": trial.layout_name,
                "zstd_level": trial.level,
                "encoding": trial.encoding.name(),
            }),
        }
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn create(parent: &Path, name: &str) -> Result<Self> {
        let path = parent.join(format!(".benchmark-{name}-{}", Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, path = %self.0.display(), "remove benchmark scratch");
        }
    }
}

struct Source {
    path: PathBuf,
    key: String,
    manifest: ArchiveManifest,
}

fn sources(root: &Path, dates: Option<(NaiveDate, NaiveDate)>) -> Result<Vec<Source>> {
    let mut selected = BTreeMap::<(NaiveDate, String), Source>::new();
    for path in raw::list_files(&root.join("manifests/parquet/v1"))? {
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let manifest = read_manifest_metadata(&path)?;
        if dates.is_some_and(|(start, end)| !(start..end).contains(&manifest.date)) {
            continue;
        }
        let key = manifest_path(&manifest);
        ensure!(
            path == root.join(&key),
            "unexpected archive root for {}",
            path.display()
        );
        let entry = selected.entry((manifest.date, manifest.agency.clone()));
        match entry {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(Source {
                    path,
                    key,
                    manifest,
                });
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let previous = &entry.get().manifest;
                ensure!(
                    previous.last_sequence != manifest.last_sequence
                        || previous.generation == manifest.generation,
                    "two committed generations have the same coverage endpoint for {} on {}",
                    manifest.agency,
                    manifest.date
                );
                if manifest.last_sequence > previous.last_sequence {
                    entry.insert(Source {
                        path,
                        key,
                        manifest,
                    });
                }
            }
        }
    }
    ensure!(
        !selected.is_empty(),
        "no committed Parquet manifests found under {}",
        root.display()
    );
    Ok(selected.into_values().collect())
}

fn replay_inputs(manifest: &ArchiveManifest) -> impl Iterator<Item = &super::ArchiveFile> {
    manifest
        .files
        .iter()
        .filter(|file| matches!(file.table.as_str(), "captures" | "snapshot_bodies"))
}

struct PreparedSnapshot {
    path: PathBuf,
    fetched_bytes: u64,
    fetched_replay_shards: u64,
}

/// Pin one manifest and its replay shards in the caller's scratch archive key tree.
/// Local inputs are hard-linked when possible. Absent shards are fetched and
/// checksum-verified against the committed manifest. The caller owns cleanup.
pub async fn prepare_snapshot_input(
    manifest_path_on_disk: &Path,
    scratch: &Path,
    destination: Option<&storage::UploadDestination>,
) -> Result<PathBuf> {
    Ok(
        prepare_snapshot(manifest_path_on_disk, scratch, destination)
            .await?
            .path,
    )
}

async fn prepare_snapshot(
    manifest_path_on_disk: &Path,
    scratch: &Path,
    destination: Option<&storage::UploadDestination>,
) -> Result<PreparedSnapshot> {
    let manifest = read_manifest_metadata(manifest_path_on_disk)?;
    let key = manifest_path(&manifest);
    let input_root = manifest_path_on_disk
        .ancestors()
        .nth(Path::new(&key).components().count())
        .context("manifest has no archive root")?;
    ensure!(
        input_root != scratch,
        "snapshot scratch must be separate from its source"
    );
    fs::create_dir_all(scratch)?;
    let reserve = DiskReserve::for_path(scratch)?;
    let restored = scratch.join(&key);
    let (manifest_bytes, manifest_hash) = hash_file(manifest_path_on_disk)?;
    let mut fetched_bytes: u64 = 0;
    let mut fetched_replay_shards = 0;
    let missing = replay_inputs(&manifest).any(|file| !input_root.join(&file.path).is_file());
    if missing {
        let destination = destination.context(
            "restore capture/body shards or configure the archive bucket for snapshot input",
        )?;
        reserve.check(manifest_bytes)?;
        storage::restore(destination, &key, &manifest_hash, &restored).await?;
        fetched_bytes += manifest_bytes;
    } else {
        pin_file(manifest_path_on_disk, &restored, manifest_bytes, &reserve)?;
    }
    for file in replay_inputs(&manifest) {
        let path = scratch.join(&file.path);
        let local = input_root.join(&file.path);
        if local.is_file() {
            match pin_file(&local, &path, file.bytes, &reserve) {
                Ok(()) => continue,
                Err(error) if !local.is_file() && destination.is_some() => {
                    tracing::debug!(%error, "snapshot shard was evicted during preparation");
                }
                Err(error) => return Err(error),
            }
        }
        let destination = destination.context("snapshot replay shard is missing locally")?;
        reserve.check(file.bytes)?;
        storage::restore(destination, &file.path, &file.sha256, &path).await?;
        ensure!(
            fs::metadata(&path)?.len() == file.bytes,
            "restored shard size mismatch"
        );
        fetched_bytes = fetched_bytes
            .checked_add(file.bytes)
            .context("benchmark preparation bytes overflow")?;
        fetched_replay_shards += 1;
    }
    Ok(PreparedSnapshot {
        path: restored,
        fetched_bytes,
        fetched_replay_shards,
    })
}

fn pin_file(source: &Path, destination: &Path, bytes: u64, reserve: &DiskReserve) -> Result<()> {
    fs::create_dir_all(
        destination
            .parent()
            .context("snapshot input has no parent")?,
    )?;
    match fs::hard_link(source, destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {
            reserve.check(bytes)?;
            let mut input = File::open(source)?;
            let mut output = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(destination)?;
            let copied = io::copy(&mut input, &mut output)?;
            ensure!(copied == bytes, "snapshot input changed while copying");
            Ok(())
        }
        Err(error) => {
            Err(error).with_context(|| format!("pin snapshot input {}", source.display()))
        }
    }
}

/// Download an explicit date range's replay inputs to a separate workspace for offline runs.
pub async fn prepare_benchmark_input(
    input_root: &Path,
    output_root: &Path,
    destination: &storage::UploadDestination,
    start: NaiveDate,
    end_exclusive: NaiveDate,
) -> Result<usize> {
    ensure!(start < end_exclusive, "benchmark date range is empty");
    ensure!(
        input_root != output_root,
        "select a separate benchmark input workspace"
    );
    fs::create_dir_all(output_root)?;
    let selected = sources(input_root, Some((start, end_exclusive)))?;
    let reserve = DiskReserve::for_path(output_root)?;
    for source in &selected {
        let (size, hash) = hash_file(&source.path)?;
        reserve.check(size)?;
        storage::restore(
            destination,
            &source.key,
            &hash,
            &output_root.join(&source.key),
        )
        .await?;
        for file in replay_inputs(&source.manifest) {
            reserve.check(file.bytes)?;
            let path = output_root.join(&file.path);
            storage::restore(destination, &file.path, &file.sha256, &path).await?;
            ensure!(
                fs::metadata(&path)?.len() == file.bytes,
                "restored shard size mismatch"
            );
        }
    }
    Ok(selected.len())
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Activity {
    attempts: u64,
    valid: u64,
    empty: u64,
    input_bytes: u64,
    memberships: u64,
}

impl Activity {
    fn count(&mut self, capture: &Capture, body: Option<&[u8]>) {
        self.attempts += 1;
        if let Some(body) = body {
            self.valid += 1;
            self.empty += u64::from(capture.entity_count == Some(0));
            self.input_bytes += body.len() as u64;
            self.memberships += capture.entity_count.unwrap_or_default();
        }
    }

    fn merge(&mut self, other: &Self) {
        self.attempts += other.attempts;
        self.valid += other.valid;
        self.empty += other.empty;
        self.input_bytes += other.input_bytes;
        self.memberships += other.memberships;
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct QueryResult {
    sampled_attempts: u64,
    sampled_memberships: u64,
    typed_observations: u64,
    arrival_predictions: u64,
    arrival_delay_sum_seconds: i64,
}

impl QueryResult {
    fn delay(&mut self, delay: i32, observations: u64) -> Result<()> {
        self.arrival_predictions += observations;
        self.arrival_delay_sum_seconds += i64::from(delay) * i64::try_from(observations)?;
        Ok(())
    }

    fn merge(&mut self, other: &Self) {
        self.sampled_attempts += other.sampled_attempts;
        self.sampled_memberships += other.sampled_memberships;
        self.typed_observations += other.typed_observations;
        self.arrival_predictions += other.arrival_predictions;
        self.arrival_delay_sum_seconds += other.arrival_delay_sum_seconds;
    }
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct FeedResult {
    activity: Activity,
    output_bytes: u64,
    physical_rows: u64,
    query_seconds: f64,
    write_seconds: f64,
    validation_seconds: f64,
    query: QueryResult,
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct Measures {
    activity: Activity,
    feed_types: BTreeMap<String, FeedResult>,
    bytes_by_table: BTreeMap<String, u64>,
    rows_by_table: BTreeMap<String, u64>,
    bytes: u64,
    shared_parquet_bytes: u64,
    files: u64,
    raw_blocks: u64,
    source_seconds: f64,
    write_seconds: f64,
    validation_seconds: f64,
    query_seconds: f64,
    wall_seconds: f64,
    user_cpu_seconds: f64,
    system_cpu_seconds: f64,
    peak_rss_bytes: u64,
    peak_address_space_bytes: Option<u64>,
    address_space_limit_bytes: Option<u64>,
}

impl Measures {
    fn merge(&mut self, other: &Self) {
        self.activity.merge(&other.activity);
        self.bytes += other.bytes;
        self.shared_parquet_bytes += other.shared_parquet_bytes;
        self.files += other.files;
        self.raw_blocks += other.raw_blocks;
        self.source_seconds += other.source_seconds;
        self.write_seconds += other.write_seconds;
        self.validation_seconds += other.validation_seconds;
        self.query_seconds += other.query_seconds;
        self.wall_seconds += other.wall_seconds;
        self.user_cpu_seconds += other.user_cpu_seconds;
        self.system_cpu_seconds += other.system_cpu_seconds;
        self.peak_rss_bytes = self.peak_rss_bytes.max(other.peak_rss_bytes);
        self.peak_address_space_bytes = self
            .peak_address_space_bytes
            .max(other.peak_address_space_bytes);
        self.address_space_limit_bytes = [
            self.address_space_limit_bytes,
            other.address_space_limit_bytes,
        ]
        .into_iter()
        .flatten()
        .min();
        for (key, bytes) in &other.bytes_by_table {
            *self.bytes_by_table.entry(key.clone()).or_default() += bytes;
        }
        for (key, rows) in &other.rows_by_table {
            *self.rows_by_table.entry(key.clone()).or_default() += rows;
        }
        for (kind, source) in &other.feed_types {
            let total = self.feed_types.entry(kind.clone()).or_default();
            total.activity.merge(&source.activity);
            total.output_bytes += source.output_bytes;
            total.physical_rows += source.physical_rows;
            total.query_seconds += source.query_seconds;
            total.write_seconds += source.write_seconds;
            total.validation_seconds += source.validation_seconds;
            total.query.merge(&source.query);
        }
    }
}

#[derive(Serialize, Deserialize)]
struct PartitionResult {
    trial: String,
    agency: String,
    date: NaiveDate,
    generation: String,
    source_sha256: String,
    fidelity_verified: bool,
    child_pid: u32,
    measures: Measures,
}

#[derive(Default)]
struct InputSummary {
    measures: Measures,
    digest: Sha256,
    sample_sequences: BTreeMap<&'static str, Vec<i64>>,
}

impl InputSummary {
    fn observe(&mut self, sequence: i64, capture: &Capture, body: Option<&[u8]>) -> Result<()> {
        let kind = feed_type(&capture.feed_id);
        self.measures.activity.count(capture, body);
        self.measures
            .feed_types
            .entry(kind.into())
            .or_default()
            .activity
            .count(capture, body);
        if body.is_some() {
            let sequences = self.sample_sequences.entry(kind).or_default();
            if sequences.len() < QUERY_ATTEMPTS {
                sequences.push(sequence);
            }
        }
        digest_capture(&mut self.digest, sequence, capture)?;
        Ok(())
    }
}

/// Hash references as well as rows. The snapshot visitor verifies each reference
/// against the wire bytes for valid snapshots. Failed bodies stay in quarantine.
fn digest_capture(digest: &mut Sha256, sequence: i64, capture: &Capture) -> Result<()> {
    let metadata = serde_json::to_vec(capture)?;
    digest.update(sequence.to_be_bytes());
    digest.update((metadata.len() as u64).to_be_bytes());
    digest.update(metadata);
    Ok(())
}

fn feed_type(feed: &str) -> &'static str {
    match feed.rsplit(['-', '_', ':']).next() {
        Some("vp") => "vehicle_positions",
        Some("tu") => "trip_updates",
        Some("alerts") => "alerts",
        _ => "other",
    }
}

fn table_feed_type(table: &str) -> Option<&'static str> {
    match table {
        "vehicle_positions" | "vehicle_carriages" => Some("vehicle_positions"),
        "trip_updates" | "stop_time_updates" => Some("trip_updates"),
        "alerts" | "alert_periods" | "alert_selectors" | "alert_translations" | "alert_images" => {
            Some("alerts")
        }
        _ => None,
    }
}

fn parquet_trial(
    path: &Path,
    output: &Path,
    config: ParquetTrial,
    reserve: Option<&Arc<DiskReserve>>,
) -> Result<(Measures, String)> {
    let mut trial_manifest = ArchiveManifest {
        layout: ArchiveLayout::LegacyFull,
        files: Vec::new(),
        ..read_manifest_metadata(path)?
    };
    let mut summary = InputSummary::default();
    let mut tables = Tables::open(
        &table_paths(output, &trial_manifest),
        config.level,
        config.encoding,
        reserve,
    )?;
    let mut batch = Vec::with_capacity(INPUT_BATCH_ROWS);
    let mut batch_bytes = 0;
    let mut next_state = 1;
    let mut write_seconds = 0.0;
    let source_timer = Instant::now();
    visit_snapshots(path, |sequence, capture, payload| {
        summary.observe(sequence, capture, payload)?;
        let len = payload.map_or(0, <[u8]>::len);
        if batch.len() == INPUT_BATCH_ROWS
            || (!batch.is_empty() && batch_bytes + len > INPUT_BATCH_BYTES)
        {
            let timer = Instant::now();
            write_inputs(&mut tables, &batch, &mut next_state, config.layout)?;
            write_seconds += timer.elapsed().as_secs_f64();
            batch.clear();
            batch_bytes = 0;
        }
        batch.push(Input {
            sequence,
            capture: capture.clone(),
            payload: payload.map(<[u8]>::to_vec),
        });
        batch_bytes += len;
        Ok(())
    })?;
    summary.measures.source_seconds =
        (source_timer.elapsed().as_secs_f64() - write_seconds).max(0.0);
    let timer = Instant::now();
    write_inputs(&mut tables, &batch, &mut next_state, config.layout)?;
    drop(batch);
    trial_manifest.files = collect_files(output, tables.finish()?)?;
    summary.measures.write_seconds = write_seconds + timer.elapsed().as_secs_f64();

    let timer = Instant::now();
    let source_sha256 = hex::encode(summary.digest.finalize());
    validate_with_stops(output, &trial_manifest, config.layout.separate_stops)?;
    let local_manifest = output.join(manifest_path(&trial_manifest));
    let bytes = serde_json::to_vec(&trial_manifest)?;
    if let Some(reserve) = reserve {
        reserve.check(bytes.len() as u64)?;
    }
    raw::durable_write(&local_manifest, &bytes)?;
    let mut output_digest = Sha256::new();
    visit_snapshots(&local_manifest, |sequence, capture, _| {
        digest_capture(&mut output_digest, sequence, capture)
    })?;
    ensure!(
        hex::encode(output_digest.finalize()) == source_sha256,
        "trial capture identity or payload digest differs from source"
    );
    summary.measures.validation_seconds = timer.elapsed().as_secs_f64();

    let measures = &mut summary.measures;
    for file in &trial_manifest.files {
        measures.files += 1;
        measures.bytes += file.bytes;
        *measures
            .bytes_by_table
            .entry(file.table.clone())
            .or_default() += file.bytes;
        *measures
            .rows_by_table
            .entry(file.table.clone())
            .or_default() += file.rows;
        if let Some(kind) = table_feed_type(&file.table) {
            let feed = measures.feed_types.entry(kind.into()).or_default();
            feed.output_bytes += file.bytes;
            feed.physical_rows += file.rows;
        } else {
            measures.shared_parquet_bytes += file.bytes;
        }
    }
    for (kind, sequences) in &summary.sample_sequences {
        let timer = Instant::now();
        let result = sampled_query(
            output,
            &trial_manifest,
            kind,
            sequences,
            config.layout.separate_stops,
        )?;
        let feed = measures.feed_types.entry((*kind).into()).or_default();
        feed.query_seconds = timer.elapsed().as_secs_f64();
        feed.query = result;
        measures.query_seconds += feed.query_seconds;
    }
    Ok((summary.measures, source_sha256))
}

fn sampled_query(
    root: &Path,
    manifest: &ArchiveManifest,
    kind: &str,
    sequences: &[i64],
    separate_stops: bool,
) -> Result<QueryResult> {
    let mut result = QueryResult {
        sampled_attempts: sequences.len() as u64,
        ..QueryResult::default()
    };
    let mut observations = BTreeMap::<u64, u64>::new();
    for file in manifest
        .files
        .iter()
        .filter(|file| file.table == Table::Membership.name())
    {
        for batch in projected_scan(&root.join(&file.path), &[0, 1, 2])? {
            let batch = batch?;
            let capture = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("capture sequence type")?;
            let ordinal = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .context("entity ordinal type")?;
            let states = batch
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("state ID type")?;
            for ((seq, ordinal), state) in capture
                .values()
                .iter()
                .zip(ordinal.values())
                .zip(states.values())
            {
                if sequences.contains(seq) && *ordinal < QUERY_ENTITIES {
                    *observations.entry(*state).or_default() += 1;
                    result.sampled_memberships += 1;
                }
            }
        }
    }
    let (table, count_table) = match kind {
        "vehicle_positions" => (Table::Vehicles, Table::Vehicles),
        "alerts" => (Table::Alerts, Table::Alerts),
        "trip_updates" if separate_stops => (Table::Stops, Table::Trips),
        "trip_updates" => (Table::Trips, Table::Trips),
        _ => return Ok(result),
    };
    for file in &manifest.files {
        if file.table == count_table.name() {
            for batch in projected_scan(&root.join(&file.path), &[0])? {
                let batch = batch?;
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .context("typed state ID")?;
                result.typed_observations += ids
                    .values()
                    .iter()
                    .filter_map(|id| observations.get(id))
                    .sum::<u64>();
            }
        }
        if kind != "trip_updates" || file.table != table.name() {
            continue;
        }
        let column = if separate_stops { 10 } else { 22 };
        // Framed stop rows carry their whole protobuf list. Keep this projection
        // to one row at a time even when an agency publishes a large list.
        let batch_size = if separate_stops { 512 } else { 1 };
        for batch in projected_scan_with_size(&root.join(&file.path), &[0, column], batch_size)? {
            let batch = batch?;
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("trip state ID")?;
            if separate_stops {
                let delays = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .context("arrival delay type")?;
                for (id, delay) in ids.values().iter().zip(delays.iter()) {
                    if let (Some(&count), Some(delay)) = (observations.get(id), delay) {
                        result.delay(delay, count)?;
                    }
                }
            } else {
                let frames = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .context("framed stop type")?;
                for (id, frame) in ids.values().iter().zip(frames.iter()) {
                    let Some(&count) = observations.get(id) else {
                        continue;
                    };
                    let mut encoded =
                        CodedInputStream::from_bytes(frame.context("missing stop frames")?);
                    while !encoded.eof()? {
                        let stop: StopTimeUpdate = encoded.read_message()?;
                        if let Some(delay) = stop.arrival.as_ref().and_then(|event| event.delay) {
                            result.delay(delay, count)?;
                        }
                    }
                }
            }
        }
    }
    Ok(result)
}

struct RawGroup {
    path: PathBuf,
    attempts: u32,
    bytes: u64,
    records: BTreeMap<String, (u64, usize)>,
}

impl RawGroup {
    fn add(&mut self, body: &[u8], hash: &str, reserve: Option<&Arc<DiskReserve>>) -> Result<()> {
        self.attempts += 1;
        if let Some(&(offset, size)) = self.records.get(hash) {
            ensure!(size == body.len(), "raw SHA-256 collision length");
            let mut previous = File::open(&self.path)?;
            previous.seek(SeekFrom::Start(offset))?;
            bytes_match(previous.take(size as u64), body)?;
            return Ok(());
        }
        let pending = body.len() as u64 + 40;
        let new_len = self.bytes + pending;
        ensure!(
            new_len <= MAX_RAW_BLOCK_BYTES,
            "raw benchmark block exceeds production bound"
        );
        if let Some(reserve) = reserve {
            reserve.check(pending)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        file.write_all(&hex::decode(hash)?)?;
        file.write_all(&(body.len() as u64).to_le_bytes())?;
        file.write_all(body)?;
        self.records
            .insert(hash.into(), (self.bytes + 40, body.len()));
        self.bytes = new_len;
        Ok(())
    }

    fn finish(&mut self, level: i32, metrics: &mut Measures, kind: &str) -> Result<()> {
        if self.attempts == 0 {
            return Ok(());
        }
        let timer = Instant::now();
        let encoded = zstd::stream::encode_all(File::open(&self.path)?, level)?;
        let write_seconds = timer.elapsed().as_secs_f64();
        let timer = Instant::now();
        let decoded = zstd::stream::read::Decoder::new(encoded.as_slice())?;
        bytes_match(File::open(&self.path)?, decoded)?;
        let validation_seconds = timer.elapsed().as_secs_f64();
        let bytes = encoded.len() as u64 + 24;
        metrics.bytes += bytes;
        metrics.raw_blocks += 1;
        metrics.write_seconds += write_seconds;
        metrics.validation_seconds += validation_seconds;
        let feed = metrics.feed_types.entry(kind.into()).or_default();
        feed.output_bytes += bytes;
        feed.physical_rows += self.records.len() as u64;
        feed.write_seconds += write_seconds;
        feed.validation_seconds += validation_seconds;
        fs::remove_file(&self.path)?;
        self.attempts = 0;
        self.bytes = 0;
        self.records.clear();
        Ok(())
    }
}

fn bytes_match(mut original: impl Read, mut roundtrip: impl Read) -> Result<()> {
    let mut expected = [0; 16_384];
    let mut actual = [0; 16_384];
    loop {
        let length = original.read(&mut expected)?;
        if length == 0 {
            ensure!(
                roundtrip.read(&mut actual[..1])? == 0,
                "raw benchmark length changed"
            );
            return Ok(());
        }
        roundtrip.read_exact(&mut actual[..length])?;
        ensure!(
            actual[..length] == expected[..length],
            "raw benchmark bytes changed"
        );
    }
}

fn raw_trial(
    path: &Path,
    scratch: &Path,
    level: i32,
    reserve: Option<&Arc<DiskReserve>>,
) -> Result<(Measures, String)> {
    let timer = Instant::now();
    let mut summary = InputSummary::default();
    let mut packs = BTreeMap::<String, RawGroup>::new();
    visit_snapshots(path, |sequence, capture, payload| {
        summary.observe(sequence, capture, payload)?;
        if let Some(body) = payload {
            let pack = packs
                .entry(capture.feed_id.clone())
                .or_insert_with(|| RawGroup {
                    path: scratch.join(sha256(capture.feed_id.as_bytes())),
                    attempts: 0,
                    bytes: 0,
                    records: BTreeMap::new(),
                });
            pack.add(
                body,
                capture
                    .payload_sha256
                    .as_deref()
                    .context("valid capture hash")?,
                reserve,
            )?;
            if pack.attempts == 4 {
                pack.finish(level, &mut summary.measures, feed_type(&capture.feed_id))?;
            }
        }
        Ok(())
    })?;
    for (feed, mut pack) in packs {
        pack.finish(level, &mut summary.measures, feed_type(&feed))?;
    }
    let metrics = &mut summary.measures;
    metrics.source_seconds =
        (timer.elapsed().as_secs_f64() - metrics.write_seconds - metrics.validation_seconds)
            .max(0.0);
    Ok((summary.measures, hex::encode(summary.digest.finalize())))
}

fn usage(metrics: &mut Measures) -> Result<()> {
    #[cfg(unix)]
    {
        use nix::sys::resource::{UsageWho, getrusage};
        use nix::sys::time::TimeVal;
        let seconds = |time: TimeVal| time.tv_sec() as f64 + time.tv_usec() as f64 * 0.000_001;
        let sample = getrusage(UsageWho::RUSAGE_SELF)?;
        metrics.user_cpu_seconds = seconds(sample.user_time());
        metrics.system_cpu_seconds = seconds(sample.system_time());
        let rss = u64::try_from(sample.max_rss())?;
        metrics.peak_rss_bytes = if cfg!(target_vendor = "apple") {
            rss
        } else {
            rss * 1_024
        };
        #[cfg(target_os = "linux")]
        {
            use nix::sys::resource::{RLIM_INFINITY, Resource, getrlimit};
            let (soft, _) = getrlimit(Resource::RLIMIT_AS)?;
            if soft != RLIM_INFINITY {
                metrics.address_space_limit_bytes = Some(u64::try_from(u128::from(soft))?);
            }
            metrics.peak_address_space_bytes = fs::read_to_string("/proc/self/status")
                .ok()
                .and_then(|status| {
                    status
                        .lines()
                        .find_map(|line| line.strip_prefix("VmPeak:"))
                        .and_then(|size| size.split_whitespace().next())
                        .and_then(|size| size.parse::<u64>().ok())
                        .and_then(|size| size.checked_mul(1024))
                });
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = metrics;
        anyhow::bail!("live benchmark resource measurement requires a Unix host")
    }
}

fn run_trial(
    path: &Path,
    work: &Path,
    trial: Trial,
    reserve: Option<&Arc<DiskReserve>>,
) -> Result<PartitionResult> {
    let source = read_manifest_metadata(path)?;
    let scratch = Scratch::create(work, trial.id().as_str())?;
    let timer = Instant::now();
    let (mut measures, source_sha256) = match trial {
        Trial::Parquet(config) => parquet_trial(path, &scratch.0, config, reserve)?,
        Trial::Raw(level) => raw_trial(path, &scratch.0, level, reserve)?,
    };
    measures.wall_seconds = timer.elapsed().as_secs_f64();
    Ok(PartitionResult {
        trial: trial.id(),
        agency: source.agency,
        date: source.date,
        generation: source.generation,
        source_sha256,
        fidelity_verified: true,
        child_pid: std::process::id(),
        measures,
    })
}

/// Run one partition and configuration in a dedicated process for CPU/RSS measurement.
pub fn benchmark_trial(manifest_path: &Path, work_dir: &Path, trial: &str) -> Result<()> {
    let trial = Trial::all()
        .find(|candidate| candidate.id() == trial)
        .context("unknown benchmark trial")?;
    let reserve = Arc::new(DiskReserve::for_path(work_dir)?);
    let mut result = run_trial(manifest_path, work_dir, trial, Some(&reserve))?;
    usage(&mut result.measures)?;
    let bytes = serde_json::to_vec(&result)?;
    raw::durable_write(&work_dir.join(TRIAL_RESULT), &bytes)
}

#[derive(Default, Serialize)]
struct TrialTotals {
    config: Value,
    totals: Measures,
    partitions: Vec<PartitionResult>,
}

impl TrialTotals {
    fn push(&mut self, result: PartitionResult) {
        self.totals.merge(&result.measures);
        self.partitions.push(result);
    }
}

fn check_result(
    source: &Source,
    trial: Trial,
    result: &PartitionResult,
    reference: &mut Option<(String, Activity)>,
    expected_query: &mut Option<BTreeMap<String, QueryResult>>,
) -> Result<()> {
    ensure!(
        result.trial == trial.id()
            && result.agency == source.manifest.agency
            && result.date == source.manifest.date
            && result.generation == source.manifest.generation
            && result.measures.activity.attempts == source.manifest.capture_count
            && result.measures.activity.valid == source.manifest.valid_capture_count
            && result.fidelity_verified,
        "child benchmark result differs from source manifest"
    );
    let identity = (
        result.source_sha256.clone(),
        result.measures.activity.clone(),
    );
    if let Some(previous) = reference {
        ensure!(*previous == identity, "trial source identities differ");
    } else {
        *reference = Some(identity);
    }
    if matches!(trial, Trial::Parquet(_)) {
        let query = result
            .measures
            .feed_types
            .iter()
            .map(|(kind, metric)| (kind.clone(), metric.query.clone()))
            .collect();
        if let Some(expected) = expected_query {
            ensure!(
                *expected == query,
                "sampled query results differ between Parquet trials"
            );
        } else {
            *expected_query = Some(query);
        }
    }
    Ok(())
}

/// Benchmark latest committed agency/day generations from a local archive key tree.
/// Missing replay shards are downloaded from the configured private bucket, one partition at a time.
pub async fn benchmark_live(input_root: &Path, output_dir: &Path) -> Result<Value> {
    benchmark_live_range(input_root, output_dir, None).await
}

/// Restrict a live benchmark to an inclusive start and exclusive end UTC date.
pub async fn benchmark_live_range(
    input_root: &Path,
    output_dir: &Path,
    dates: Option<(NaiveDate, NaiveDate)>,
) -> Result<Value> {
    ensure!(
        dates.is_none_or(|(start, end)| start < end),
        "benchmark date range is empty"
    );
    fs::create_dir_all(output_dir)?;
    let sources = sources(input_root, dates)?;
    let mut totals = BTreeMap::<String, TrialTotals>::new();
    let exe = std::env::current_exe()?;
    let mut destination = None;
    let mut remote_prepared_partitions = 0;
    let mut remote_preparation_bytes = 0_u64;
    let mut remote_replay_shards = 0_u64;
    for source in &sources {
        let scratch = Scratch::create(output_dir, "partition")?;
        if !replay_inputs(&source.manifest).all(|file| input_root.join(&file.path).is_file())
            && destination.is_none()
        {
            destination = storage::from_env()?;
        }
        let prepared = prepare_snapshot(&source.path, &scratch.0, destination.as_deref()).await?;
        if prepared.fetched_replay_shards > 0 {
            remote_prepared_partitions += 1;
            remote_replay_shards += prepared.fetched_replay_shards;
        }
        if prepared.fetched_bytes > 0 {
            remote_preparation_bytes = remote_preparation_bytes
                .checked_add(prepared.fetched_bytes)
                .context("benchmark preparation bytes overflow")?;
        }
        let path = prepared.path;
        let mut reference = None;
        let mut expected_query = None;
        for trial in Trial::all() {
            let status = tokio::process::Command::new(&exe)
                .arg("benchmark-trial")
                .arg(&path)
                .arg(&scratch.0)
                .arg(trial.id())
                .kill_on_drop(true)
                .status()
                .await
                .context("run isolated benchmark child")?;
            ensure!(
                status.success(),
                "benchmark trial {} failed for {} on {} ({status})",
                trial.id(),
                source.manifest.agency,
                source.manifest.date
            );
            let result_path = scratch.0.join(TRIAL_RESULT);
            let result: PartitionResult = serde_json::from_reader(File::open(&result_path)?)?;
            fs::remove_file(result_path)?;
            check_result(source, trial, &result, &mut reference, &mut expected_query)?;
            totals
                .entry(trial.id())
                .or_insert_with(|| TrialTotals {
                    config: trial.config(),
                    ..TrialTotals::default()
                })
                .push(result);
        }
    }
    let dates: std::collections::BTreeSet<_> =
        sources.iter().map(|source| source.manifest.date).collect();
    let agencies: std::collections::BTreeSet<_> = sources
        .iter()
        .map(|source| &source.manifest.agency)
        .collect();
    let report = json!({
        "mode": if cfg!(debug_assertions) { "debug" } else { "release" },
        "dates": dates,
        "agencies": agencies,
        "committed_partitions": sources.len(),
        "remote_prepared_partitions": remote_prepared_partitions,
        "remote_preparation_bytes": remote_preparation_bytes,
        "remote_replay_shards": remote_replay_shards,
        "trials": totals,
        "notes": [
            "Each partition and variant uses a fresh process. Variant CPU is the sum across children and peak RSS is the largest child peak. Linux additionally reports peak virtual address space and any inherited address-space cap.",
            "Input verification and staging I/O are included in child totals. Remote preparation is outside timed child trials.",
            "Raw measures valid bodies only, with production 40-byte hash/length record framing and 24-byte block headers. Four-observation blocks align to the source partition and exclude upload containers, manifest bytes, and quarantine.",
            "Parquet bytes are physical shard bytes. Shared capture, wire replay, membership and entity-state bytes are reported separately from typed feed bytes.",
            "Feed activity uses the configured feed ID suffix conventions vp, tu, and alerts; other feed IDs retain their own category.",
            "Queries scan projected fields for the first eight valid captures per feed type and first 2,048 entities per capture per agency and day."
        ]
    });
    let stage = Scratch::create(output_dir, "report")?;
    let path = stage.0.join("benchmark-live.json");
    fs::write(&path, serde_json::to_vec_pretty(&report)?)?;
    fs::rename(path, output_dir.join("benchmark-live.json"))?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::{DateTime, Days};
    use protobuf::{Message, MessageField};

    use crate::{
        archive::compact_test_day,
        journal::Journal,
        model::SCHEMA_VERSION,
        proto::gtfs_realtime::{
            FeedEntity, FeedHeader, FeedMessage, TripDescriptor, TripUpdate, trip_update,
        },
    };

    fn captured(attempt: &str, scheduled_at: i64, delay: i32) -> Result<(Capture, Vec<u8>)> {
        let message = FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".into()),
                timestamp: Some(0),
                ..Default::default()
            }),
            entity: vec![FeedEntity {
                id: Some("trip".into()),
                trip_update: MessageField::some(TripUpdate {
                    trip: MessageField::some(TripDescriptor {
                        trip_id: Some("t".into()),
                        ..Default::default()
                    }),
                    stop_time_update: vec![trip_update::StopTimeUpdate {
                        stop_sequence: Some(0),
                        arrival: MessageField::some(trip_update::StopTimeEvent {
                            delay: Some(delay),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        // An unknown header-adjacent tag with an overlong varint survives exact replay.
        let mut body = vec![0xa0, 0x06, 0x87, 0x00];
        message.write_to_vec(&mut body)?;
        let capture = Capture {
            attempt_id: attempt.into(),
            agency_id: "test".into(),
            feed_id: "test-tu".into(),
            config_version: "test".into(),
            scheduled_at,
            started_at: Some(scheduled_at),
            completed_at: scheduled_at,
            outcome: "success".into(),
            http_status: Some(200),
            error_category: None,
            validation_status: "valid".into(),
            feed_timestamp: Some(0),
            gtfs_rt_version: Some("2.0".into()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: Some(body.len() as u64),
            payload_sha256: Some(sha256(&body)),
            entity_count: Some(1),
            collector_version: "test".into(),
            schema_version: SCHEMA_VERSION,
        };
        Ok((capture, body))
    }

    #[tokio::test]
    async fn measures_two_days_without_retaining_trial_inputs_or_outputs() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let source = temp.path().join("outbox");
        let output = temp.path().join("workspace");
        fs::create_dir(&output)?;
        let mut journal = Journal::open(temp.path())?;
        let first = DateTime::UNIX_EPOCH.date_naive();
        let second = first.checked_add_days(Days::new(1)).unwrap();
        let (a, body) = captured("first", 1, 0)?;
        journal.commit(&a, Some(&body))?;
        let superseded = compact_test_day(&journal, &source, first)?;
        let mut repeat = a.clone();
        repeat.attempt_id = "repeat".to_owned();
        repeat.scheduled_at += 30_000;
        repeat.http_status = Some(304);
        repeat.outcome = "unchanged".to_owned();
        journal.commit(&repeat, None)?;
        let latest = compact_test_day(&journal, &source, first)?;
        assert_ne!(latest, superseded);
        let (b, revised) = captured("second", 86_400_001, 15)?;
        journal.commit(&b, Some(&revised))?;
        compact_test_day(&journal, &source, second)?;

        let partitions = sources(&source, None)?;
        assert_eq!(partitions.len(), 2);
        assert_eq!(partitions[0].path, latest[0]);
        assert_eq!(partitions[0].manifest.date, first);
        assert_eq!(partitions[1].manifest.date, second);
        let mut reports = BTreeMap::<String, TrialTotals>::new();
        for partition in &partitions {
            let scratch = Scratch::create(&output, "test-partition")?;
            let pinned = prepare_snapshot_input(&partition.path, &scratch.0, None).await?;
            let mut ids = Vec::new();
            visit_snapshots(&pinned, |seq, capture, actual| {
                let expected = if capture.attempt_id == "second" {
                    &revised
                } else {
                    &body
                };
                assert_eq!(actual, Some(expected.as_slice()));
                ids.push((seq, capture.attempt_id.clone()));
                Ok(())
            })?;
            assert_eq!(ids.len() as u64, partition.manifest.capture_count);
            let original_inputs = raw::list_files(&scratch.0)?;
            assert_eq!(original_inputs.len(), 3);
            let mut identity = None;
            let mut expected_query = None;
            for trial in Trial::all() {
                let measurement = run_trial(&pinned, &scratch.0, trial, None)?;
                check_result(
                    partition,
                    trial,
                    &measurement,
                    &mut identity,
                    &mut expected_query,
                )?;
                assert_eq!(raw::list_files(&scratch.0)?, original_inputs);
                assert!(fs::read_dir(&scratch.0)?.all(|entry| {
                    !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".benchmark-")
                }));
                reports.entry(trial.id()).or_default().push(measurement);
            }
            let replay = replay_inputs(&partition.manifest)
                .find(|file| file.table == Table::Bodies.name())
                .unwrap();
            let corrupt = scratch.0.join(&replay.path);
            fs::remove_file(&corrupt)?;
            fs::write(&corrupt, b"corrupt saved body shard")?;
            let error = run_trial(&pinned, &scratch.0, Trial::Raw(3), None)
                .err()
                .expect("corrupt input should fail trial validation");
            assert!(error.to_string().contains("checksum mismatch"));
            assert!(fs::read_dir(&scratch.0)?.all(|entry| {
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".benchmark-")
            }));
            drop(scratch);
            assert!(fs::read_dir(&output)?.next().is_none());
        }

        assert_eq!(reports.len(), PARQUET_TRIALS.len() + RAW_LEVELS.len());
        for (id, report) in reports {
            assert_eq!(report.partitions.len(), 2);
            assert_eq!(report.totals.activity.attempts, 3);
            assert_eq!(report.totals.activity.valid, 3);
            assert_eq!(report.totals.activity.memberships, 3);
            assert_eq!(
                report.totals.activity.input_bytes,
                (body.len() * 2 + revised.len()) as u64
            );
            let trip = &report.totals.feed_types["trip_updates"];
            assert_eq!(trip.activity.attempts, 3);
            assert!(trip.output_bytes > 0);
            if id.starts_with("raw-") {
                assert_eq!(report.totals.raw_blocks, 2);
                assert_eq!(trip.physical_rows, 2);
            } else {
                assert_eq!(trip.query.typed_observations, 3);
                assert_eq!(trip.query.arrival_predictions, 3);
                assert_eq!(trip.query.arrival_delay_sum_seconds, 15);
            }
        }
        Ok(())
    }
}
