use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, BooleanArray, Int32Array, Int64Array, LargeBinaryArray, RecordBatch, StringArray,
    UInt32Array, UInt64Array,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use protobuf::Message;

use crate::{
    model::{SCHEMA_VERSION, sha256},
    proto::gtfs_realtime::{Alert, FeedEntity},
};

use super::{
    ArchiveFile, ArchiveManifest, day_bounds,
    encode::{INPUT_BATCH_BYTES, INPUT_BATCH_ROWS, parse_body},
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

    fn int(&self, name: &str) -> Result<Option<i64>> {
        let c = self.column::<Int64Array>(name)?;
        Ok(c.is_valid(self.row).then(|| c.value(self.row)))
    }

    fn unsigned(&self, name: &str) -> Result<Option<u64>> {
        let c = self.column::<UInt64Array>(name)?;
        Ok(c.is_valid(self.row).then(|| c.value(self.row)))
    }

    fn text(&self, name: &str) -> Result<Option<&str>> {
        let c = self.column::<StringArray>(name)?;
        Ok(c.is_valid(self.row).then(|| c.value(self.row)))
    }

    fn bytes(&self, name: &str) -> Result<&[u8]> {
        let c = self.column::<LargeBinaryArray>(name)?;
        ensure!(c.is_valid(self.row), "missing bytes in {name}");
        Ok(c.value(self.row))
    }
}

fn read_manifest(path: &Path) -> Result<(&Path, ArchiveManifest)> {
    let manifest: ArchiveManifest = serde_json::from_reader(
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    )?;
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
    for &table in Table::ALL {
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
        "unknown archive table"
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
    let (start, end) = day_bounds(manifest.date)?;
    let mut captures = Rows::open(root, &files[&Table::Captures], Table::Captures);
    let mut bodies = Rows::open(root, &files[&Table::Bodies], Table::Bodies);
    let mut membership = Rows::open(root, &files[&Table::Membership], Table::Membership);
    let mut states = Rows::open(root, &files[&Table::States], Table::States);
    let mut body_cache = HashMap::<i64, Vec<u8>>::new();
    let mut state_cache = HashMap::<u64, Vec<u8>>::new();
    let mut expected_typed_rows = BTreeMap::new();
    let mut current_batch = 0;
    let mut batch_rows = 0;
    let mut batch_bytes = 0;
    let mut last_sequence = 0;
    let mut valid = 0;

    while captures.next()? {
        let sequence = captures
            .int("sequence")?
            .context("missing capture sequence")?;
        let batch_id = captures.int("batch_id")?.context("missing batch ID")?;
        let scheduled = captures
            .int("scheduled_at")?
            .context("missing scheduled time")?;
        ensure!(
            sequence > last_sequence,
            "capture sequences are out of order"
        );
        ensure!(
            (start..end).contains(&scheduled)
                && captures.text("agency_id")? == Some(&manifest.agency),
            "capture outside archive partition"
        );
        if last_sequence == 0 {
            ensure!(
                sequence == manifest.first_sequence,
                "first capture sequence mismatch"
            );
        }
        last_sequence = sequence;
        if batch_id != current_batch {
            ensure!(batch_id == sequence, "invalid new batch ID");
            current_batch = batch_id;
            batch_rows = 0;
            batch_bytes = 0;
            body_cache.clear();
            state_cache.clear();
        }
        batch_rows += 1;
        ensure!(
            batch_rows <= INPUT_BATCH_ROWS,
            "archive batch exceeds row limit"
        );

        let body_id = captures.int("body_id")?;
        ensure!(
            body_id.is_some() == (captures.text("validation_status")? == Some("valid")),
            "body availability differs from validation status for sequence {sequence}"
        );
        let Some(body_id) = body_id else {
            continue;
        };
        valid += 1;
        if body_id == sequence {
            ensure!(bodies.next()?, "missing body {body_id}");
            ensure!(
                bodies.int("body_id")? == Some(body_id),
                "out-of-order body {body_id}"
            );
            body_cache.insert(body_id, bodies.bytes("payload")?.to_vec());
        }
        let payload = body_cache
            .get(&body_id)
            .with_context(|| format!("invalid body reference {body_id}"))?;
        batch_bytes += payload.len();
        ensure!(
            batch_rows == 1 || batch_bytes <= INPUT_BATCH_BYTES,
            "archive batch exceeds byte limit"
        );
        let hash = verify_payload(&captures, payload)?;
        let feed = parse_body(payload).with_context(|| format!("parse archived body {hash}"))?;
        let incrementality = captures.column::<Int32Array>("incrementality")?;
        let stored_incrementality = incrementality
            .is_valid(captures.row)
            .then(|| incrementality.value(captures.row));
        ensure!(
            captures.unsigned("entity_count")? == Some(feed.entity.len() as u64)
                && captures.unsigned("feed_timestamp")? == feed.header.timestamp
                && captures.text("gtfs_rt_version")?
                    == feed.header.gtfs_realtime_version.as_deref()
                && captures.text("feed_version")? == feed.header.feed_version.as_deref()
                && stored_incrementality == feed.header.incrementality.map(|v| v.value()),
            "capture metadata differs from replay at sequence {sequence}"
        );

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
        !bodies.next()? && !membership.next()? && !states.next()?,
        "unreferenced body, membership, or state rows"
    );
    ensure!(
        last_sequence == manifest.last_sequence
            && captures.count == manifest.capture_count
            && valid == manifest.valid_capture_count,
        "capture coverage differs from manifest"
    );
    for (table, count) in [
        (Table::Captures, captures.count),
        (Table::Bodies, bodies.count),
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
