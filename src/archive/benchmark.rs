use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::Cursor,
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Int32Array, LargeBinaryArray, UInt64Array};
use chrono::DateTime;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use protobuf::CodedInputStream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    model::{Capture, SCHEMA_VERSION, sha256},
    proto::gtfs_realtime::trip_update::StopTimeUpdate,
};

use super::{
    ArchiveLayout, ArchiveManifest, collect_files,
    encode::{INPUT_BATCH_BYTES, INPUT_BATCH_ROWS, Input, Layout, parse_body, write_inputs},
    schema::{ColumnEncoding, Table, Tables},
    table_paths,
    verify::validate_with_stops,
};

#[derive(Deserialize)]
struct FixtureResults {
    endpoints: Vec<FixtureEndpoint>,
}

#[derive(Deserialize)]
struct FixtureEndpoint {
    agency: String,
    id: String,
    polls: Vec<FixturePoll>,
}

#[derive(Deserialize)]
struct FixturePoll {
    attempt: u32,
    start_utc: String,
    elapsed_seconds: Option<f64>,
    #[serde(alias = "http_status")]
    status: Option<u16>,
    success: bool,
    bytes: Option<u64>,
    sha256: Option<String>,
    content_type: Option<String>,
    content_encoding: Option<String>,
    error: Option<String>,
    #[serde(alias = "payload_file")]
    payload_path: Option<PathBuf>,
}

fn fixture_sets(input_dir: &Path) -> Result<Vec<PathBuf>> {
    let direct = input_dir.join("results.json");
    if direct.is_file() {
        return Ok(vec![direct]);
    }
    if input_dir.file_name().is_some_and(|name| name == "payloads") {
        let results = input_dir.with_file_name("results.json");
        if results.is_file() {
            return Ok(vec![results]);
        }
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(input_dir)? {
        let path = entry?.path().join("results.json");
        if path.is_file() {
            found.push(path);
        }
    }
    found.sort();
    ensure!(
        !found.is_empty(),
        "no fixture results.json found below {}",
        input_dir.display()
    );
    Ok(found)
}

fn slug(value: &str) -> String {
    value
        .to_ascii_lowercase()
        .replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "_")
}

fn load_fixtures(root: &Path) -> Result<Vec<Input>> {
    let mut fixtures = Vec::new();
    for path in fixture_sets(root)? {
        let set: FixtureResults = serde_json::from_reader(File::open(&path)?)?;
        let directory = path.parent().context("fixture results have no parent")?;
        for endpoint in set.endpoints {
            let feed_agency = slug(&endpoint.agency);
            let agency = if matches!(feed_agency.as_str(), "pittsburgh_bus" | "pittsburgh_train") {
                "pittsburgh".to_owned()
            } else {
                feed_agency.clone()
            };
            let feed_id = format!("{}:{}", feed_agency, endpoint.id);
            for poll in endpoint.polls {
                let scheduled_at =
                    DateTime::parse_from_rfc3339(&poll.start_utc)?.timestamp_millis();
                let completed_at =
                    scheduled_at + (poll.elapsed_seconds.unwrap_or_default() * 1000.0) as i64;
                let mut capture = Capture {
                    attempt_id: format!("{feed_id}:{}", poll.attempt),
                    agency_id: agency.clone(),
                    feed_id: feed_id.clone(),
                    config_version: "offline-fixtures".into(),
                    scheduled_at,
                    started_at: Some(scheduled_at),
                    completed_at,
                    outcome: if poll.success {
                        "response"
                    } else {
                        "request_error"
                    }
                    .into(),
                    http_status: poll.status,
                    error_category: poll.error,
                    validation_status: "not_checked".into(),
                    feed_timestamp: None,
                    gtfs_rt_version: None,
                    incrementality: None,
                    etag: None,
                    last_modified: None,
                    content_type: poll.content_type,
                    content_encoding: poll.content_encoding,
                    payload_length: poll.bytes,
                    payload_sha256: poll.sha256,
                    entity_count: None,
                    collector_version: env!("CARGO_PKG_VERSION").into(),
                    schema_version: SCHEMA_VERSION,
                };
                let mut body = None;
                if let Some(path) = &poll.payload_path {
                    let filename = path
                        .file_name()
                        .context("fixture has no payload filename")?;
                    let payload = fs::read(directory.join("payloads").join(filename))?;
                    let hash = sha256(&payload);
                    ensure!(
                        capture.payload_length == Some(payload.len() as u64)
                            && capture.payload_sha256.as_deref() == Some(hash.as_str()),
                        "fixture differs from evidence: {filename:?}"
                    );
                    match parse_body(&payload) {
                        Ok(feed) => {
                            capture.validation_status = "valid".into();
                            capture.feed_timestamp = feed.header.timestamp;
                            capture.gtfs_rt_version = feed.header.gtfs_realtime_version.clone();
                            capture.incrementality =
                                feed.header.incrementality.map(|value| value.value());
                            capture.entity_count = Some(feed.entity.len() as u64);
                            body = Some(payload);
                        }
                        Err(error) => {
                            tracing::warn!(?filename, %error, "fixture excluded from valid-data measurements");
                            capture.validation_status = "malformed".into();
                        }
                    }
                }
                fixtures.push(Input {
                    sequence: 0,
                    capture,
                    payload: body,
                });
            }
        }
    }
    fixtures.sort_unstable_by(|a, b| {
        (
            &a.capture.agency_id,
            a.capture.scheduled_at,
            &a.capture.attempt_id,
        )
            .cmp(&(
                &b.capture.agency_id,
                b.capture.scheduled_at,
                &b.capture.attempt_id,
            ))
    });
    for (index, fixture) in fixtures.iter_mut().enumerate() {
        fixture.sequence = i64::try_from(index + 1)?;
    }
    Ok(fixtures)
}

fn raw_benchmark(fixtures: &[Input]) -> Result<Vec<Value>> {
    let mut feeds = BTreeMap::<(&str, i64), Vec<&[u8]>>::new();
    for fixture in fixtures {
        if let Some(payload) = fixture.payload.as_deref() {
            feeds
                .entry((
                    &fixture.capture.feed_id,
                    utc_day(fixture.capture.scheduled_at),
                ))
                .or_default()
                .push(payload);
        }
    }
    let mut report = Vec::new();
    for level in [3, 9, 19] {
        let mut bytes_by_feed_type = BTreeMap::<&str, u64>::new();
        let mut block_count = 0;
        let mut compressed_bytes = 0;
        let mut encode_seconds = 0.0;
        let mut decode_seconds = 0.0;
        for (&(feed_id, _), payloads) in &feeds {
            let raw_type = feed_id
                .rsplit([':', '_'])
                .next()
                .context("missing fixture feed type")?;
            for group in payloads.chunks(4) {
                let mut block = Vec::new();
                for payload in group {
                    block.extend_from_slice(&(payload.len() as u64).to_be_bytes());
                    block.extend_from_slice(payload);
                }
                let started = Instant::now();
                let encoded = zstd::stream::encode_all(Cursor::new(&block), level)?;
                encode_seconds += started.elapsed().as_secs_f64();
                let started = Instant::now();
                let decoded = zstd::stream::decode_all(Cursor::new(&encoded))?;
                decode_seconds += started.elapsed().as_secs_f64();
                ensure!(decoded == block, "raw benchmark round-trip failed");
                compressed_bytes += encoded.len() as u64;
                *bytes_by_feed_type.entry(raw_type).or_default() += encoded.len() as u64;
                block_count += 1;
            }
        }
        report.push(json!({
            "zstd_level": level,
            "framed_blocks": block_count,
            "compressed_bytes": compressed_bytes,
            "compressed_bytes_by_feed_type": bytes_by_feed_type,
            "encode_seconds": encode_seconds,
            "decode_seconds": decode_seconds,
        }));
    }
    Ok(report)
}

#[derive(Default, Deserialize, Eq, PartialEq, Serialize)]
struct Query {
    memberships: u64,
    observed_vehicle_positions: u64,
    observed_alerts: u64,
    observed_arrival_delays: u64,
    observed_arrival_delay_seconds_sum: i64,
}

impl Query {
    fn add_delay(&mut self, delay: i32, observations: u64) -> Result<()> {
        self.observed_arrival_delays += observations;
        self.observed_arrival_delay_seconds_sum += i64::from(delay) * i64::try_from(observations)?;
        Ok(())
    }
}

pub(super) fn projected_scan(
    path: &Path,
    column_indices: &[usize],
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    projected_scan_with_size(path, column_indices, 512)
}

pub(super) fn projected_scan_with_size(
    path: &Path,
    column_indices: &[usize],
    batch_size: usize,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let projection =
        ProjectionMask::roots(builder.parquet_schema(), column_indices.iter().copied());
    Ok(builder
        .with_projection(projection)
        .with_batch_size(batch_size)
        .build()?)
}

fn representative_query(
    root: &Path,
    manifest: &ArchiveManifest,
    separate_stops: bool,
    result: &mut Query,
) -> Result<()> {
    let mut observations = HashMap::new();
    for file in manifest
        .files
        .iter()
        .filter(|file| file.table == Table::Membership.name())
    {
        for batch in projected_scan(&root.join(&file.path), &[2])? {
            let batch = batch?;
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("membership state type")?;
            result.memberships += ids.len() as u64;
            for id in ids.values() {
                *observations.entry(*id).or_insert(0_u64) += 1;
            }
        }
    }
    let trips = if separate_stops {
        Table::Stops
    } else {
        Table::Trips
    };
    for file in &manifest.files {
        let path = root.join(&file.path);
        if file.table == Table::Vehicles.name() || file.table == Table::Alerts.name() {
            let aggregate = if file.table == Table::Vehicles.name() {
                &mut result.observed_vehicle_positions
            } else {
                &mut result.observed_alerts
            };
            for batch in projected_scan(&path, &[0])? {
                let batch = batch?;
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .context("state ID type")?;
                for id in ids.values() {
                    *aggregate += observations.get(id).copied().context("unobserved state")?;
                }
            }
        } else if file.table == trips.name() {
            let projected = if separate_stops { [0, 10] } else { [0, 22] };
            for batch in projected_scan(&path, &projected)? {
                let batch = batch?;
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .context("state ID type")?;
                if separate_stops {
                    let delays = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .context("arrival delay type")?;
                    for (id, delay) in ids.values().iter().zip(delays.iter()) {
                        if let Some(delay) = delay {
                            result.add_delay(
                                delay,
                                observations.get(id).copied().context("unobserved state")?,
                            )?;
                        }
                    }
                } else {
                    let framed = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .context("stop frame type")?;
                    for (id, bytes) in ids.values().iter().zip(framed.iter()) {
                        let mut input =
                            CodedInputStream::from_bytes(bytes.context("missing stop frames")?);
                        while !input.eof()? {
                            let stop: StopTimeUpdate = input.read_message()?;
                            if let Some(delay) = stop.arrival.as_ref().and_then(|event| event.delay)
                            {
                                result.add_delay(
                                    delay,
                                    observations.get(id).copied().context("unobserved state")?,
                                )?;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn write_fixture_partition(
    root: &Path,
    inputs: &[Input],
    layout: Layout,
    level: i32,
    encoding: ColumnEncoding,
) -> Result<ArchiveManifest> {
    let first = inputs.first().context("empty fixture partition")?;
    let last = inputs.last().context("empty fixture partition")?;
    let date = DateTime::from_timestamp_millis(first.capture.scheduled_at)
        .context("invalid fixture time")?
        .date_naive();
    let mut manifest = ArchiveManifest {
        schema_version: SCHEMA_VERSION,
        layout: ArchiveLayout::LegacyFull,
        agency: first.capture.agency_id.clone(),
        date,
        generation: sha256(format!("fixture-v1-{level}-{}", first.capture.agency_id).as_bytes()),
        first_sequence: first.sequence,
        last_sequence: last.sequence,
        capture_count: inputs.len() as u64,
        valid_capture_count: inputs
            .iter()
            .filter(|entry| entry.payload.is_some())
            .count() as u64,
        files: Vec::new(),
    };
    let mut tables = Tables::open(&table_paths(root, &manifest), level, encoding, None)?;
    let mut start = 0;
    let mut batch_bytes = 0;
    let mut next_state = 1;
    for (index, input) in inputs.iter().enumerate() {
        let length = input.payload.as_ref().map_or(0, Vec::len);
        if index - start == INPUT_BATCH_ROWS
            || (index > start && batch_bytes + length > INPUT_BATCH_BYTES)
        {
            write_inputs(&mut tables, &inputs[start..index], &mut next_state, layout)?;
            start = index;
            batch_bytes = 0;
        }
        batch_bytes += length;
    }
    write_inputs(&mut tables, &inputs[start..], &mut next_state, layout)?;
    manifest.files = collect_files(root, tables.finish()?)?;
    Ok(manifest)
}

#[derive(Clone, Copy)]
pub(super) struct ParquetTrial {
    pub(super) id: &'static str,
    pub(super) layout_name: &'static str,
    pub(super) layout: Layout,
    pub(super) level: i32,
    pub(super) encoding: ColumnEncoding,
}

const BASELINE: Layout = Layout {
    sorted: false,
    distinct_states: false,
    separate_stops: false,
};
const SORTED: Layout = Layout {
    sorted: true,
    ..BASELINE
};
const DISTINCT: Layout = Layout {
    distinct_states: true,
    ..SORTED
};

pub(super) const PARQUET_TRIALS: &[ParquetTrial] = &[
    ParquetTrial {
        id: "observations",
        layout_name: "observations",
        layout: BASELINE,
        level: 3,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "sorted",
        layout_name: "observations_sorted",
        layout: SORTED,
        level: 3,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "distinct",
        layout_name: "distinct_sorted",
        layout: DISTINCT,
        level: 3,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "typed-stops-dictionary-3",
        layout_name: "distinct_sorted_separate_stops",
        layout: Layout::PRODUCTION,
        level: 3,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "typed-stops-dictionary-9",
        layout_name: "distinct_sorted_separate_stops",
        layout: Layout::PRODUCTION,
        level: 9,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "typed-stops-dictionary-19",
        layout_name: "distinct_sorted_separate_stops",
        layout: Layout::PRODUCTION,
        level: 19,
        encoding: ColumnEncoding::Dictionary,
    },
    ParquetTrial {
        id: "typed-stops-plain-3",
        layout_name: "distinct_sorted_separate_stops",
        layout: Layout::PRODUCTION,
        level: 3,
        encoding: ColumnEncoding::Plain,
    },
    ParquetTrial {
        id: "typed-stops-delta-3",
        layout_name: "distinct_sorted_separate_stops",
        layout: Layout::PRODUCTION,
        level: 3,
        encoding: ColumnEncoding::Delta,
    },
];

fn utc_day(millis: i64) -> i64 {
    millis.div_euclid(86_400_000)
}

/// Benchmark existing offline fixtures. No endpoint requests are made.
pub fn benchmark(input_dir: &Path, output_dir: &Path) -> Result<Value> {
    let fixtures = load_fixtures(input_dir)?;
    ensure!(!fixtures.is_empty(), "no fixture captures");
    fs::create_dir_all(output_dir)?;
    let raw = raw_benchmark(&fixtures)?;
    let mut variants = Vec::new();
    let mut baseline_query = None;
    for &ParquetTrial {
        layout_name: name,
        layout,
        level,
        encoding,
        ..
    } in PARQUET_TRIALS
    {
        let encoding_name = encoding.name();
        let root = output_dir.join(format!("{name}-zstd{level}-{encoding_name}"));
        let timer = Instant::now();
        let mut manifests = Vec::new();
        for group in fixtures.chunk_by(|a, b| {
            a.capture.agency_id == b.capture.agency_id
                && utc_day(a.capture.scheduled_at) == utc_day(b.capture.scheduled_at)
        }) {
            let manifest = write_fixture_partition(&root, group, layout, level, encoding)?;
            manifests.push(manifest);
        }
        let write_seconds = timer.elapsed().as_secs_f64();
        let timer = Instant::now();
        let mut query = Query::default();
        for manifest in &manifests {
            representative_query(&root, manifest, layout.separate_stops, &mut query)?;
        }
        let query_seconds = timer.elapsed().as_secs_f64();
        if let Some(baseline) = &baseline_query {
            ensure!(baseline == &query, "observation query differs for {name}");
        } else {
            baseline_query = Some(query);
        }
        let timer = Instant::now();
        for manifest in &manifests {
            validate_with_stops(&root, manifest, layout.separate_stops)?;
        }
        let validate_seconds = timer.elapsed().as_secs_f64();
        let mut bytes_by_table = BTreeMap::new();
        let mut rows_by_table = BTreeMap::new();
        let mut files = 0;
        for manifest in &manifests {
            for file in &manifest.files {
                *bytes_by_table.entry(&file.table).or_insert(0) += file.bytes;
                *rows_by_table.entry(&file.table).or_insert(0) += file.rows;
                files += 1;
            }
        }
        variants.push(json!({
            "layout": name,
            "zstd_level": level,
            "encoding": encoding_name,
            "files": files,
            "bytes": bytes_by_table.values().sum::<u64>(),
            "bytes_by_table": bytes_by_table,
            "rows_by_table": rows_by_table,
            "write_and_hash_seconds": write_seconds,
            "observations_query_seconds": query_seconds,
            "validation_seconds": validate_seconds,
        }));
    }
    let feeds: std::collections::BTreeSet<_> = fixtures
        .iter()
        .map(|input| &input.capture.feed_id)
        .collect();
    let agencies: std::collections::BTreeSet<_> = fixtures
        .iter()
        .map(|input| &input.capture.agency_id)
        .collect();
    let report = json!({
        "mode": if cfg!(debug_assertions) { "debug" } else { "release" },
        "attempts": fixtures.len(),
        "agencies": agencies.len(),
        "feeds": feeds.len(),
        "valid_payloads": fixtures.iter().filter(|input| input.payload.is_some()).count(),
        "valid_empty_feeds": fixtures.iter().filter(|input| input.capture.entity_count == Some(0)).count(),
        "valid_input_bytes": fixtures.iter().filter_map(|input| input.payload.as_ref()).map(Vec::len).sum::<usize>(),
        "raw_zstd": raw,
        "parquet": variants,
        "observations_query": baseline_query,
        "notes": [
            "One offline pass per configuration. Timing is elapsed wall-clock; filesystem cache is warm.",
            "Raw totals include 8-byte frame lengths but exclude capture metadata and five-minute upload containers.",
            "Parquet totals include per-agency schemas, capture metadata, exact replay bodies and state fallback but exclude manifests.",
            "Observation query scans projected Arrow columns and joins membership to states; it decodes nested stop frames where applicable.",
            "These measurements cover only the input fixture window. Use benchmark-live for committed production days."
        ]
    });
    serde_json::to_writer_pretty(File::create(output_dir.join("benchmark.json"))?, &report)?;
    Ok(report)
}
