use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::BufReader,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, LargeBinaryArray, PrimitiveArray, RecordBatch,
    StringArray, UInt32Array,
    types::{Int32Type, Int64Type, UInt16Type, UInt32Type, UInt64Type},
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use protobuf::Message;

use crate::{
    journal::{EvictedPartition, Journal},
    model::{Capture, SCHEMA_VERSION, sha256},
    proto::gtfs_realtime::{Alert, FeedEntity, FeedMessage},
};

use super::{
    ArchiveFile, ArchiveManifest, day_bounds,
    encode::{INPUT_BATCH_BYTES, INPUT_BATCH_ROWS, ReplayFeed, ReplayHeader},
    hash_file, manifest_path,
    schema::{Table, reader, shard_path},
    table_base, valid_agency,
};

struct Rows {
    files: std::vec::IntoIter<(PathBuf, u64)>,
    reader: Option<ParquetRecordBatchReader>,
    table: Table,
    batch: Option<RecordBatch>,
    row: usize,
    count: u64,
}

impl Rows {
    fn open(root: &Path, files: &[&ArchiveFile], table: Table) -> Self {
        let files: Vec<_> = files
            .iter()
            .map(|file| (root.join(&file.path), file.rows))
            .collect();
        Self {
            files: files.into_iter(),
            reader: None,
            table,
            batch: None,
            row: 0,
            count: 0,
        }
    }

    fn next(&mut self) -> Result<bool> {
        if let Some(batch) = &self.batch {
            self.row += 1;
            if self.row < batch.num_rows() {
                self.count += 1;
                return Ok(true);
            }
        }
        self.batch = None;
        loop {
            if let Some(reader) = &mut self.reader {
                for batch in reader {
                    let batch = batch?;
                    if batch.num_rows() != 0 {
                        self.batch = Some(batch);
                        self.row = 0;
                        self.count += 1;
                        return Ok(true);
                    }
                }
            }
            let Some((path, rows)) = self.files.next() else {
                return Ok(false);
            };
            self.reader = Some(reader(&path, self.table, rows)?);
        }
    }

    fn column<T: Array + 'static>(&self, name: &str) -> Result<&T> {
        self.batch
            .as_ref()
            .and_then(|batch| batch.column_by_name(name))
            .and_then(|column| column.as_any().downcast_ref::<T>())
            .with_context(|| format!("missing or incorrectly typed column {name}"))
    }

    fn number<T: ArrowPrimitiveType>(&self, name: &str) -> Result<Option<T::Native>> {
        let c = self.column::<PrimitiveArray<T>>(name)?;
        Ok(c.is_valid(self.row).then(|| c.value(self.row)))
    }

    fn int(&self, name: &str) -> Result<Option<i64>> {
        self.number::<Int64Type>(name)
    }

    fn unsigned(&self, name: &str) -> Result<Option<u64>> {
        self.number::<UInt64Type>(name)
    }

    fn text(&self, name: &str) -> Result<Option<&str>> {
        let c = self.column::<StringArray>(name)?;
        Ok(c.is_valid(self.row).then(|| c.value(self.row)))
    }

    fn required_text(&self, name: &str) -> Result<String> {
        Ok(self
            .text(name)?
            .with_context(|| format!("missing {name}"))?
            .to_owned())
    }

    fn capture(&self) -> Result<Capture> {
        Ok(Capture {
            attempt_id: self.required_text("attempt_id")?,
            agency_id: self.required_text("agency_id")?,
            feed_id: self.required_text("feed_id")?,
            config_version: self.required_text("config_version")?,
            scheduled_at: self
                .int("scheduled_at")?
                .context("missing scheduled time")?,
            started_at: self.int("started_at")?,
            completed_at: self
                .int("completed_at")?
                .context("missing completion time")?,
            outcome: self.required_text("outcome")?,
            http_status: self.number::<UInt16Type>("http_status")?,
            error_category: self.text("error_category")?.map(str::to_owned),
            validation_status: self.required_text("validation_status")?,
            feed_timestamp: self.unsigned("feed_timestamp")?,
            gtfs_rt_version: self.text("gtfs_rt_version")?.map(str::to_owned),
            incrementality: self.number::<Int32Type>("incrementality")?,
            etag: self.text("etag")?.map(str::to_owned),
            last_modified: self.text("last_modified")?.map(str::to_owned),
            content_type: self.text("content_type")?.map(str::to_owned),
            content_encoding: self.text("content_encoding")?.map(str::to_owned),
            payload_length: self.unsigned("payload_length")?,
            payload_sha256: self.text("payload_sha256")?.map(str::to_owned),
            entity_count: self.unsigned("entity_count")?,
            collector_version: self.required_text("collector_version")?,
            schema_version: self
                .number::<UInt32Type>("schema_version")?
                .context("missing capture schema version")?,
        })
    }

    fn bytes(&self, name: &str) -> Result<&[u8]> {
        let c = self.column::<LargeBinaryArray>(name)?;
        ensure!(c.is_valid(self.row), "missing bytes in {name}");
        Ok(c.value(self.row))
    }
}

fn read_manifest(path: &Path) -> Result<(&Path, ArchiveManifest)> {
    let manifest: ArchiveManifest = serde_json::from_reader(BufReader::new(
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    ))?;
    let expected = Path::new(&manifest_path(&manifest)).to_owned();
    ensure!(
        path.ends_with(&expected),
        "manifest must retain its archive-relative path {}",
        expected.display()
    );
    let root = path
        .ancestors()
        .nth(expected.components().count())
        .context("manifest has no archive root")?;
    Ok((root, manifest))
}

fn file_index(manifest: &ArchiveManifest) -> Result<BTreeMap<Table, Vec<&ArchiveFile>>> {
    ensure!(
        manifest.schema_version == SCHEMA_VERSION,
        "unsupported archive schema version"
    );
    ensure!(valid_agency(&manifest.agency), "invalid archive agency");
    ensure!(
        manifest.generation.len() == 64
            && manifest.generation.bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid archive generation"
    );
    ensure!(
        manifest.first_sequence > 0
            && manifest.first_sequence <= manifest.last_sequence
            && manifest.capture_count > 0
            && manifest.valid_capture_count <= manifest.capture_count,
        "invalid archive coverage"
    );
    let mut index = BTreeMap::new();
    for &table in manifest.layout.tables() {
        let entries: Vec<_> = manifest
            .files
            .iter()
            .filter(|entry| entry.table == table.name())
            .collect();
        ensure!(!entries.is_empty(), "missing {} file", table.name());
        let base = table_base(manifest, table);
        for (part, file) in entries.iter().enumerate() {
            ensure!(
                Path::new(&file.path) == shard_path(Path::new(&base), part),
                "invalid {} shard path",
                table.name()
            );
        }
        index.insert(table, entries);
    }
    ensure!(
        index.values().map(Vec::len).sum::<usize>() == manifest.files.len(),
        "table outside the archive layout"
    );
    Ok(index)
}

fn check_hash(root: &Path, file: &ArchiveFile) -> Result<()> {
    let (bytes, sha256) = hash_file(&root.join(&file.path))?;
    ensure!(
        bytes == file.bytes && sha256 == file.sha256,
        "checksum mismatch for {}",
        file.path
    );
    Ok(())
}

struct Snapshot<'a, M> {
    sequence: i64,
    batch_id: i64,
    capture: Capture,
    payload: Option<&'a [u8]>,
    feed: Option<M>,
}

struct Snapshots<'a> {
    manifest: &'a ArchiveManifest,
    scheduled_range: std::ops::Range<i64>,
    captures: Rows,
    bodies: Rows,
    // The body reader yields one row per batch. Keep its Arrow buffer for repeat references.
    body_cache: HashMap<i64, LargeBinaryArray>,
    batch_id: i64,
    batch_rows: usize,
    batch_bytes: usize,
    last_sequence: i64,
    valid: u64,
}

impl<'a> Snapshots<'a> {
    fn open(
        root: &Path,
        manifest: &'a ArchiveManifest,
        files: &BTreeMap<Table, Vec<&ArchiveFile>>,
    ) -> Result<Self> {
        let (start, end) = day_bounds(manifest.date)?;
        Ok(Self {
            manifest,
            scheduled_range: start..end,
            captures: Rows::open(root, &files[&Table::Captures], Table::Captures),
            bodies: Rows::open(root, &files[&Table::Bodies], Table::Bodies),
            body_cache: HashMap::new(),
            batch_id: 0,
            batch_rows: 0,
            batch_bytes: 0,
            last_sequence: 0,
            valid: 0,
        })
    }

    fn next<M: ReplayFeed>(&mut self) -> Result<Option<Snapshot<'_, M>>> {
        if !self.captures.next()? {
            ensure!(!self.bodies.next()?, "unreferenced body rows");
            ensure!(
                self.last_sequence == self.manifest.last_sequence
                    && self.captures.count == self.manifest.capture_count
                    && self.valid == self.manifest.valid_capture_count,
                "capture coverage differs from manifest"
            );
            return Ok(None);
        }
        let capture = self.captures.capture()?;
        let sequence = self
            .captures
            .int("sequence")?
            .context("missing capture sequence")?;
        ensure!(
            sequence > self.last_sequence && sequence <= self.manifest.last_sequence,
            "capture sequence outside manifest order or range"
        );
        ensure!(
            self.scheduled_range.contains(&capture.scheduled_at)
                && capture.agency_id == self.manifest.agency,
            "capture outside archive partition"
        );
        if self.last_sequence == 0 {
            ensure!(
                sequence == self.manifest.first_sequence,
                "first capture sequence mismatch"
            );
        }
        self.last_sequence = sequence;
        let batch_id = self.captures.int("batch_id")?.context("missing batch ID")?;
        if batch_id != self.batch_id {
            ensure!(batch_id == sequence, "invalid new batch ID");
            self.batch_id = batch_id;
            self.batch_rows = 0;
            self.batch_bytes = 0;
            self.body_cache.clear();
        }
        self.batch_rows += 1;
        ensure!(
            self.batch_rows <= INPUT_BATCH_ROWS,
            "archive batch exceeds row limit"
        );

        let mut snapshot = Snapshot {
            sequence,
            batch_id,
            capture,
            payload: None,
            feed: None,
        };
        let body_id = self.captures.int("body_id")?;
        ensure!(
            body_id.is_some() == snapshot.capture.is_valid(),
            "body availability differs from validation status for sequence {sequence}"
        );
        let Some(body_id) = body_id else {
            return Ok(Some(snapshot));
        };
        self.valid += 1;
        if body_id == sequence {
            ensure!(self.bodies.next()?, "missing body {body_id}");
            ensure!(
                self.bodies.int("body_id")? == Some(body_id),
                "out-of-order body {body_id}"
            );
            let column = self.bodies.column::<LargeBinaryArray>("payload")?;
            ensure!(column.is_valid(self.bodies.row), "missing bytes in payload");
            let body = column.slice(self.bodies.row, 1);
            ensure!(
                self.batch_rows == 1
                    || self.batch_bytes.saturating_add(body.value(0).len()) <= INPUT_BATCH_BYTES,
                "archive batch exceeds byte limit"
            );
            self.body_cache.insert(body_id, body);
        }
        let payload = self
            .body_cache
            .get(&body_id)
            .with_context(|| format!("invalid body reference {body_id}"))?
            .value(0);
        self.batch_bytes += payload.len();
        ensure!(
            self.batch_rows == 1 || self.batch_bytes <= INPUT_BATCH_BYTES,
            "archive batch exceeds byte limit"
        );
        let hash = verify_payload(&self.captures, payload)?;
        let feed = M::decode(payload).with_context(|| format!("parse archived body {hash}"))?;
        let (header, entity_count) = feed.header_and_count();
        let capture = &snapshot.capture;
        ensure!(
            capture.entity_count == Some(entity_count)
                && capture.feed_timestamp == header.timestamp
                && capture.gtfs_rt_version.as_deref() == header.gtfs_realtime_version.as_deref()
                && self.captures.text("feed_version")? == header.feed_version.as_deref()
                && capture.incrementality == header.incrementality.map(|v| v.value()),
            "capture metadata differs from replay at sequence {sequence}"
        );
        snapshot.payload = Some(payload);
        snapshot.feed = Some(feed);
        Ok(Some(snapshot))
    }

    fn check_row_counts(&self, files: &BTreeMap<Table, Vec<&ArchiveFile>>) -> Result<()> {
        for (table, count) in [
            (Table::Captures, self.captures.count),
            (Table::Bodies, self.bodies.count),
        ] {
            let expected = files[&table].iter().map(|file| file.rows).sum::<u64>();
            ensure!(expected == count, "{} row count mismatch", table.name());
        }
        Ok(())
    }
}

/// Read a committed generation's metadata without opening its Parquet shards.
pub fn read_manifest_metadata(path: &Path) -> Result<ArchiveManifest> {
    let (_, manifest) = read_manifest(path)?;
    file_index(&manifest)?;
    Ok(manifest)
}

impl ArchiveManifest {
    /// Staging uses hard links. Removing the scratch tree leaves the same
    /// pages cached on the outbox inode after a full replay scan.
    pub(crate) fn release_replay_cache(&self, path: &Path) {
        if !cfg!(target_os = "linux") {
            return;
        }
        let depth = Path::new(&manifest_path(self)).components().count();
        let Some(root) = path.ancestors().nth(depth) else {
            return;
        };
        for shard in &self.files {
            if matches!(shard.table.as_str(), "captures" | "snapshot_bodies")
                && let Ok(file) = File::open(root.join(&shard.path))
            {
                crate::release_file_cache(&file);
            }
        }
    }
}

/// Visit captures in journal sequence order, with the exact body for valid observations.
///
/// Only capture and snapshot-body shards are needed. Their hashes and schemas,
/// ordered coverage, and each valid body's protobuf metadata are verified.
pub fn visit_snapshots(
    path: &Path,
    mut visit: impl FnMut(i64, &Capture, Option<&[u8]>) -> Result<()>,
) -> Result<ArchiveManifest> {
    visit_verified::<ReplayHeader>(path, |snapshot| {
        visit(snapshot.sequence, &snapshot.capture, snapshot.payload)
    })
}

/// Visit the same verified captures with their already-decoded protobuf messages.
pub(crate) fn visit_parsed_snapshots(
    path: &Path,
    mut visit: impl FnMut(i64, &Capture, Option<&FeedMessage>) -> Result<()>,
) -> Result<ArchiveManifest> {
    visit_verified(path, |snapshot| {
        visit(snapshot.sequence, &snapshot.capture, snapshot.feed.as_ref())
    })
}

fn visit_verified<M: ReplayFeed>(
    path: &Path,
    mut visit: impl FnMut(Snapshot<'_, M>) -> Result<()>,
) -> Result<ArchiveManifest> {
    let (root, manifest) = read_manifest(path)?;
    let files = file_index(&manifest)?;
    for file in files[&Table::Captures].iter().chain(&files[&Table::Bodies]) {
        check_hash(root, file)?;
    }
    let mut snapshots = Snapshots::open(root, &manifest, &files)?;
    while let Some(snapshot) = snapshots.next::<M>()? {
        visit(snapshot)?;
    }
    snapshots.check_row_counts(&files)?;
    Ok(manifest)
}

/// Rehydrate local journal rows and valid payloads from a trusted committed generation.
///
/// The caller holds the maintenance lock across restore and compaction. Missing or
/// corrupt dependencies leave the partition marked evicted, including after a retryable
/// partial restore. Only the capture and snapshot-body shards need to be materialized.
pub fn rehydrate_partition(
    journal: &mut Journal,
    partition: &EvictedPartition,
    manifest: &Path,
) -> Result<()> {
    let (_, actual_hash) = hash_file(manifest)?;
    ensure!(
        actual_hash == partition.manifest_sha256,
        "rehydration manifest checksum mismatch"
    );
    let (root, manifest) = read_manifest(manifest)?;
    ensure!(
        manifest.agency == partition.agency
            && manifest.date == partition.date
            && manifest.last_sequence == partition.last_sequence
            && manifest.capture_count == partition.capture_count
            && manifest_path(&manifest) == partition.manifest_key,
        "rehydration manifest does not match evicted partition"
    );
    let files = file_index(&manifest)?;
    for file in files[&Table::Captures].iter().chain(&files[&Table::Bodies]) {
        check_hash(root, file)?;
    }
    let mut snapshots = Snapshots::open(root, &manifest, &files)?;
    while let Some(snapshot) = snapshots.next::<ReplayHeader>()? {
        journal.rehydrate_capture(
            partition,
            snapshot.sequence,
            &snapshot.capture,
            snapshot.payload,
        )?;
    }
    snapshots.check_row_counts(&files)?;
    journal.finish_rehydrating(partition)
}

#[cfg(test)]
pub(super) fn validate_local_or_uploaded(
    journal: &Journal,
    path: &Path,
    expected: &ArchiveManifest,
) -> Result<()> {
    let (root, manifest) = read_manifest(path)?;
    file_index(&manifest)?;
    ensure!(
        manifest.agency == expected.agency
            && manifest.date == expected.date
            && manifest.generation == expected.generation
            && manifest.layout == expected.layout
            && manifest.first_sequence == expected.first_sequence
            && manifest.last_sequence == expected.last_sequence
            && manifest.capture_count == expected.capture_count
            && manifest.valid_capture_count == expected.valid_capture_count,
        "existing archive coverage differs from current journal"
    );
    if manifest
        .files
        .iter()
        .all(|file| root.join(&file.path).is_file())
    {
        return validate_files(root, &manifest);
    }
    let (bytes, hash) = hash_file(path)?;
    let key = manifest_path(&manifest);
    ensure!(
        crate::storage::parquet_generation_uploaded(
            journal,
            (&key, bytes, &hash),
            &manifest.files
        )?,
        "archive generation has missing local shards without verified upload receipts"
    );
    Ok(())
}

/// Verify file integrity, schemas, attempt counts, exact payload hashes and ordered membership.
pub fn validate(manifest_path: &Path) -> Result<ArchiveManifest> {
    let (root, manifest) = read_manifest(manifest_path)?;
    validate_files(root, &manifest)?;
    Ok(manifest)
}

pub(super) fn validate_files(root: &Path, manifest: &ArchiveManifest) -> Result<()> {
    validate_with_stops(root, manifest, true)
}

pub(super) fn validate_with_stops(
    root: &Path,
    manifest: &ArchiveManifest,
    separate_stops: bool,
) -> Result<()> {
    let files = file_index(manifest)?;
    for file in &manifest.files {
        check_hash(root, file)?;
    }
    let mut snapshots = Snapshots::open(root, manifest, &files)?;
    if !manifest.layout.is_legacy_full() {
        while snapshots.next::<ReplayHeader>()?.is_some() {}
        return snapshots.check_row_counts(&files);
    }
    let mut membership = Rows::open(root, &files[&Table::Membership], Table::Membership);
    let mut states = Rows::open(root, &files[&Table::States], Table::States);
    let mut state_cache = HashMap::<u64, Vec<u8>>::new();
    let mut expected_typed_rows = BTreeMap::new();
    let mut current_batch = 0;

    while let Some(snapshot) = snapshots.next::<FeedMessage>()? {
        let sequence = snapshot.sequence;
        if snapshot.batch_id != current_batch {
            current_batch = snapshot.batch_id;
            state_cache.clear();
        }
        let Some(feed) = snapshot.feed else {
            continue;
        };

        for (ordinal, entity) in feed.entity.iter().enumerate() {
            ensure!(
                membership.next()?,
                "missing membership at sequence {sequence}"
            );
            let row_ordinal = membership
                .column::<UInt32Array>("ordinal")?
                .value(membership.row);
            ensure!(
                membership.int("capture_sequence")? == Some(sequence)
                    && row_ordinal == u32::try_from(ordinal)?
                    && membership.text("entity_id")? == Some(entity.id()),
                "incorrect entity membership at sequence {sequence}, ordinal {ordinal}"
            );
            let state_id = membership
                .unsigned("state_id")?
                .context("missing state ID")?;
            if let std::collections::hash_map::Entry::Vacant(entry) = state_cache.entry(state_id) {
                ensure!(states.next()?, "missing state {state_id}");
                let deleted = states.column::<BooleanArray>("is_deleted")?;
                let stored_deleted = deleted
                    .is_valid(states.row)
                    .then(|| deleted.value(states.row));
                ensure!(
                    states.unsigned("state_id")? == Some(state_id)
                        && state_id == states.count
                        && states.int("first_capture_sequence")? == Some(sequence)
                        && states.text("entity_id")? == Some(entity.id())
                        && stored_deleted == entity.is_deleted,
                    "incorrect state {state_id} at sequence {sequence}"
                );
                entry.insert(states.bytes("entity_proto")?.to_vec());
                count_typed(entity, &mut expected_typed_rows);
            }
            ensure!(
                state_cache.get(&state_id) == Some(&entity.write_to_bytes()?),
                "state {state_id} differs from replay at sequence {sequence}"
            );
        }
    }
    ensure!(
        !membership.next()? && !states.next()?,
        "unreferenced membership or state rows"
    );
    snapshots.check_row_counts(&files)?;
    for (table, count) in [
        (Table::Membership, membership.count),
        (Table::States, states.count),
    ] {
        let expected = files[&table].iter().map(|file| file.rows).sum::<u64>();
        ensure!(expected == count, "{} row count mismatch", table.name());
    }
    for (&table, table_files) in &files {
        if matches!(
            table,
            Table::Captures | Table::Bodies | Table::Membership | Table::States
        ) {
            continue;
        }
        let mut rows = Rows::open(root, table_files, table);
        while rows.next()? {
            let id = rows.unsigned("state_id")?;
            ensure!(
                id.is_some_and(|id| id > 0 && id <= states.count),
                "{} has invalid state reference",
                table.name()
            );
        }
        let expected = if table == Table::Stops && !separate_stops {
            0
        } else {
            *expected_typed_rows.get(&table).unwrap_or(&0)
        };
        ensure!(
            rows.count == table_files.iter().map(|file| file.rows).sum::<u64>()
                && rows.count == expected,
            "{} row count differs from replay",
            table.name()
        );
    }
    Ok(())
}

fn count_typed(entity: &FeedEntity, counts: &mut BTreeMap<Table, u64>) {
    if let Some(vehicle) = entity.vehicle.as_ref() {
        *counts.entry(Table::Vehicles).or_default() += 1;
        *counts.entry(Table::Carriages).or_default() += vehicle.multi_carriage_details.len() as u64;
    }
    if let Some(trip) = entity.trip_update.as_ref() {
        *counts.entry(Table::Trips).or_default() += 1;
        *counts.entry(Table::Stops).or_default() += trip.stop_time_update.len() as u64;
    }
    if let Some(alert) = entity.alert.as_ref() {
        let Alert {
            active_period,
            communication_period,
            impact_period,
            ..
        } = alert;
        *counts.entry(Table::Alerts).or_default() += 1;
        *counts.entry(Table::AlertPeriods).or_default() +=
            (active_period.len() + communication_period.len() + impact_period.len()) as u64;
        *counts.entry(Table::AlertSelectors).or_default() += alert.informed_entity.len() as u64;
        *counts.entry(Table::AlertTranslations).or_default() += [
            &alert.url,
            &alert.header_text,
            &alert.description_text,
            &alert.tts_header_text,
            &alert.tts_description_text,
            &alert.image_alternative_text,
            &alert.cause_detail,
            &alert.effect_detail,
        ]
        .iter()
        .filter_map(|field| field.as_ref())
        .map(|field| field.translation.len() as u64)
        .sum::<u64>();
        *counts.entry(Table::AlertImages).or_default() += alert
            .image
            .as_ref()
            .map_or(0, |image| image.localized_image.len())
            as u64;
    }
}

fn verify_payload(captures: &Rows, payload: &[u8]) -> Result<String> {
    let hash = sha256(payload);
    ensure!(
        captures.unsigned("payload_length")? == Some(payload.len() as u64)
            && captures.text("payload_sha256")? == Some(&hash),
        "archived payload differs from capture metadata"
    );
    Ok(hash)
}

pub(crate) fn sample_capture(manifest_path: &Path) -> Result<Option<Capture>> {
    let (root, manifest) = read_manifest(manifest_path)?;
    let files = file_index(&manifest)?;
    for file in &files[&Table::Captures] {
        check_hash(root, file)?;
    }
    let mut captures = Rows::open(root, &files[&Table::Captures], Table::Captures);
    while captures.next()? {
        if captures.text("validation_status")? == Some("valid") {
            return Ok(Some(captures.capture()?));
        }
    }
    Ok(None)
}

/// Read the exact decoded HTTP response body for a valid attempt in a committed generation.
pub fn reconstruct(manifest_path: &Path, attempt_id: &str) -> Result<Vec<u8>> {
    let (root, manifest) = read_manifest(manifest_path)?;
    let files = file_index(&manifest)?;
    for file in &files[&Table::Captures] {
        check_hash(root, file)?;
    }
    let mut captures = Rows::open(root, &files[&Table::Captures], Table::Captures);
    while captures.next()? {
        if captures.text("attempt_id")? == Some(attempt_id) {
            let body_id = captures
                .int("body_id")?
                .with_context(|| format!("capture {attempt_id} has no valid snapshot body"))?;
            for file in &files[&Table::Bodies] {
                check_hash(root, file)?;
            }
            let mut bodies = Rows::open(root, &files[&Table::Bodies], Table::Bodies);
            while bodies.next()? {
                if bodies.int("body_id")? == Some(body_id) {
                    let payload = bodies.bytes("payload")?;
                    verify_payload(&captures, payload)?;
                    return Ok(payload.to_vec());
                }
            }
            anyhow::bail!("missing body {body_id} for capture {attempt_id}");
        }
    }
    anyhow::bail!("attempt {attempt_id} is absent from archive manifest");
}
