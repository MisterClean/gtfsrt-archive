//! Analytical exports compatible with the published gtfsrt.io replay tables.
//!
//! This independent Rust projection targets the published data contract of
//! Jarvus Innovations' [AGPL-3.0 archive](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/LICENSE.md):
//! [schemas](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/src/dagster_pipeline/defs/assets/schemas.py)
//! and [semantics](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/specs/behaviors/compaction.md).
//! The lossless capture archive remains the source for original protobuf.

mod reduced;
mod rows;
mod schema;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::{BTreeMap, btree_map::Entry};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::archive::{DiskReserve, read_manifest_metadata, visit_parsed_snapshots};
use crate::config::{AgencyConfig, Config, FeedConfig, FeedKind};
use reduced::Reducer;
use rows::{Row, project};
use schema::Table;
use writer::{Cell, Writer};

pub(crate) use reduced::FORMAT_ID as REDUCED_TRIP_UPDATES_FORMAT;
pub(crate) use schema::REDUCED_TRIP_UPDATE_TABLES;

const ROOT: &str = "compat/v1";
const SCHEMA_VERSION: u32 = 1;
// Includes writer configuration because changes can alter bytes under immutable keys.
const FORMAT_ID: &[u8] = b"gtfsrt-archive/compat/v1/rowgroups64k-8mib";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompatFeed {
    pub feed_id: String,
    pub feed_name: String,
    pub feed_type: String,
    pub agency_id: String,
    pub agency_name: String,
    pub system_id: Option<String>,
    pub system_name: Option<String>,
    pub url: String,
    pub base64url: String,
    pub interval_seconds: i32,
    pub schedule_url: Option<String>,
}

impl CompatFeed {
    fn new(agency: &AgencyConfig, feed: &FeedConfig) -> Result<Self> {
        let feed_type = match feed.kind {
            FeedKind::VehiclePositions => "vehicle_positions",
            FeedKind::TripUpdates => "trip_updates",
            FeedKind::Alerts => "service_alerts",
        };
        Ok(Self {
            feed_id: feed.id.clone(),
            feed_name: feed.id.clone(),
            feed_type: feed_type.to_owned(),
            agency_id: agency.id.clone(),
            agency_name: agency.name.clone(),
            system_id: None,
            system_name: None,
            url: feed.url.clone(),
            base64url: base64url(&feed.url),
            interval_seconds: i32::try_from(feed.interval_seconds)
                .context("interval is outside compatibility catalog's integer range")?,
            schedule_url: Some(agency.static_gtfs.url.clone()),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompatSource {
    pub date: NaiveDate,
    pub generation: String,
    pub last_sequence: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompatFile {
    pub table: String,
    pub feed_id: String,
    /// UTC day of actual fetch starts.
    pub date: NaiveDate,
    /// Local path relative to the export root.
    pub path: String,
    pub key: String,
    /// Public lookup path written by a publisher, not by the exporter.
    pub canonical_key: String,
    pub bytes: u64,
    pub sha256: String,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompatManifest {
    pub schema_version: u32,
    pub agency: String,
    pub date: NaiveDate,
    pub generation: String,
    pub last_sequence: i64,
    pub sources: Vec<CompatSource>,
    pub feeds: Vec<CompatFeed>,
    pub files: Vec<CompatFile>,
}

impl CompatManifest {
    /// Stable JSON encoding shared by production, fixture exports, and retries.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(self)?)
    }
}

/// Projects all successful snapshots fetched on `date` for `agency`.
///
/// Supply at most one generation for each scheduled day; the caller selects
/// the latest cumulative generation. Include the preceding scheduled day
/// because a poll can start after midnight. A feed ID must retain its configured
/// URL and kind across source generations; use a new ID when changing them.
/// Catalog URLs are published verbatim, so configure credentials separately.
/// No canonical aliases are written. The caller publishes them from the
/// returned immutable paths after verifying completeness of its inputs.
/// Serialize exports to a given directory with the archive maintenance lock;
/// an export removes any staging directories left by an interrupted export.
///
/// When `config` enables reduced trip updates for the agency on `date`, each
/// trip update feed gets the four reduced tables instead of `trip_updates`.
/// Its other tables (trip modifications, shapes, stops) are unchanged.
pub fn export_manifests(
    inputs: &[PathBuf],
    config: &Config,
    out_dir: &Path,
    date: NaiveDate,
    agency: &str,
) -> Result<CompatManifest> {
    fs::create_dir_all(out_dir)?;
    let reserve = disk_reserve(out_dir)?;
    export_with_reserve(inputs, config, out_dir, date, agency, reserve.as_ref())
}

fn export_with_reserve(
    inputs: &[PathBuf],
    config: &Config,
    out_dir: &Path,
    date: NaiveDate,
    agency: &str,
    reserve: Option<&Arc<DiskReserve>>,
) -> Result<CompatManifest> {
    let agency_config = config
        .agencies
        .iter()
        .find(|config| config.id == agency)
        .with_context(|| format!("compatibility catalog has no agency {agency}"))?;
    let feeds_by_id = agency_config
        .feeds
        .iter()
        .map(|feed| {
            Ok((
                feed.id.as_str(),
                (feed.kind, CompatFeed::new(agency_config, feed)?),
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let feeds = feeds_by_id
        .values()
        .map(|(_, feed)| feed.clone())
        .collect::<Vec<_>>();

    let mut by_day = BTreeMap::new();
    for input in inputs {
        let manifest = read_manifest_metadata(input)?;
        ensure!(
            manifest.agency == agency,
            "compatibility input belongs to a different agency"
        );
        let source = CompatSource {
            date: manifest.date,
            generation: manifest.generation,
            last_sequence: manifest.last_sequence,
        };
        ensure!(
            by_day.insert(source.date, (input, source)).is_none(),
            "multiple compatibility inputs for same scheduled day"
        );
    }
    let sources: Vec<_> = by_day.values().map(|(_, source)| source.clone()).collect();
    let last_sequence = sources
        .iter()
        .map(|source| source.last_sequence)
        .max()
        .unwrap_or(0);

    // Unambiguous, deterministic fingerprint of the semantic inputs and format.
    // Full exports keep their original fingerprint; reduced ones add their format.
    let reduce = config.reduced_trip_updates(agency, date);
    let mut digest = Sha256::new();
    digest.update(FORMAT_ID);
    if reduce {
        digest.update(REDUCED_TRIP_UPDATES_FORMAT);
    }
    digest.update(serde_json::to_vec(&(agency, date, &sources, &feeds))?);
    let generation = hex::encode(digest.finalize());
    let generation_key = format!("{ROOT}/generations/{generation}");
    let stage = Stage::new(out_dir)?;
    let mut writers = BTreeMap::<(Table, &str), Writer>::new();
    let mut reducers = BTreeMap::<&str, Reducer>::new();

    for (input, source) in by_day.into_values() {
        let visited = visit_parsed_snapshots(input, |seq, capture, message| {
            let Some(message) = message else {
                return Ok(());
            };
            let fetch = capture
                .started_at
                .and_then(DateTime::from_timestamp_millis)
                .with_context(|| format!("missing or invalid fetch start for capture {seq}"))?;
            if fetch.date_naive() != date {
                return Ok(());
            }
            let (kind, feed) = feeds_by_id.get(capture.feed_id.as_str()).with_context(|| {
                format!("capture {seq} has unconfigured feed {}", capture.feed_id)
            })?;
            let source_file = source_file(feed, fetch);
            let reduced = reduce && *kind == FeedKind::TripUpdates;
            if reduced {
                let reducer = match reducers.entry(feed.feed_id.as_str()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let path =
                            stage
                                .root
                                .join(relative_path(Table::TripUpdateSnapshots, date, feed));
                        entry.insert(Reducer::new(&path, reserve)?)
                    }
                };
                reducer
                    .push(fetch.timestamp_micros(), message)
                    .with_context(|| format!("reduce trip updates from capture {seq}"))?;
            }
            project(*kind, message, |table, row: Row<'_>| {
                if reduced && table == Table::TripUpdates {
                    return Ok(());
                }
                let writer = match writers.entry((table, feed.feed_id.as_str())) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let path = stage.root.join(relative_path(table, date, feed));
                        entry.insert(Writer::new(&path, table.schema(), reserve)?)
                    }
                };
                writer
                    .push(row.cells(&source_file, &feed.url, fetch.timestamp_micros()))
                    .with_context(|| format!("project {} rows from capture {seq}", table.name()))
            })
        })?;
        ensure!(
            visited.date == source.date
                && visited.agency == agency
                && visited.generation == source.generation
                && visited.last_sequence == source.last_sequence,
            "compatibility input manifest changed during export"
        );
    }

    let mut outputs = BTreeMap::new();
    for ((table, feed_id), writer) in writers {
        let rows = writer
            .close()
            .with_context(|| format!("finalize {} projection for feed {feed_id}", table.name()))?;
        outputs.insert((table, feed_id), rows);
    }
    for (feed_id, reducer) in reducers {
        let (_, feed) = feeds_by_id
            .get(feed_id)
            .context("reduced trip updates lost their configured feed")?;
        let tables = reducer
            .close(|table| stage.root.join(relative_path(table, date, feed)))
            .with_context(|| format!("finalize reduced trip updates for feed {feed_id}"))?;
        for (table, rows) in tables {
            outputs.insert((table, feed_id), rows);
        }
    }
    let mut files = Vec::new();
    for ((table, feed_id), rows) in outputs {
        let (_, feed) = feeds_by_id
            .get(feed_id)
            .context("compatibility writer lost its configured feed")?;
        let relative = relative_path(table, date, feed);
        let staged_path = stage.root.join(&relative);
        let (bytes, sha256) = hash_file(&staged_path)?;
        sync_parents(&staged_path, &stage.root)?;
        let key = format!("{generation_key}/{relative}");
        files.push(CompatFile {
            table: table.name().to_owned(),
            feed_id: feed_id.to_owned(),
            date,
            path: key.clone(),
            key,
            canonical_key: format!("{ROOT}/{relative}"),
            bytes,
            sha256,
            rows,
        });
    }
    let dest = out_dir.join(generation_key);
    fs::create_dir_all(
        dest.parent()
            .context("compatibility generation path's parent")?,
    )?;
    if let Err(err) = fs::rename(&stage.root, &dest) {
        if !dest.is_dir() {
            return Err(err).context("install immutable compatibility generation");
        }
        // Re-running the same inputs may find the generation already installed.
        // Check byte identity rather than replacing an immutable generation.
        for file in &files {
            let (bytes, sha256) = hash_file(&out_dir.join(&file.path))?;
            ensure!(
                bytes == file.bytes && sha256 == file.sha256,
                "immutable compatibility file {} already exists with different bytes",
                file.path
            );
        }
    }
    sync_parents(&dest, out_dir)?;

    Ok(CompatManifest {
        schema_version: SCHEMA_VERSION,
        agency: agency.to_owned(),
        date,
        generation,
        last_sequence,
        sources,
        feeds,
        files,
    })
}

/// Writes the upstream `feeds.parquet` catalog schema from all configured
/// feeds, including disabled feeds. The caller chooses a private staging path.
pub fn write_feed_catalog(config: &Config, path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let reserve = disk_reserve(parent)?;
    write_feed_catalog_with_reserve(config, path, reserve.as_ref())
}

#[cfg(not(test))]
fn disk_reserve(path: &Path) -> Result<Option<Arc<DiskReserve>>> {
    Ok(Some(Arc::new(DiskReserve::for_path(path)?)))
}

#[cfg(test)]
fn disk_reserve(_: &Path) -> Result<Option<Arc<DiskReserve>>> {
    // Tests use synthetic archives in temporary directories—even when their
    // host disk is below the normal production volume reserve.
    Ok(None)
}

fn write_feed_catalog_with_reserve(
    config: &Config,
    path: &Path,
    reserve: Option<&Arc<DiskReserve>>,
) -> Result<()> {
    use DataType::{Int32, Utf8};
    let schema = Schema::new(vec![
        Field::new("base64url", Utf8, false),
        Field::new("url", Utf8, false),
        Field::new("feed_type", Utf8, false),
        Field::new("feed_id", Utf8, false),
        Field::new("feed_name", Utf8, false),
        Field::new("agency_id", Utf8, false),
        Field::new("agency_name", Utf8, false),
        Field::new("system_id", Utf8, true),
        Field::new("system_name", Utf8, true),
        Field::new("interval_seconds", Int32, false),
        Field::new("schedule_url", Utf8, true),
        Field::new("schedule_urls", Utf8, true),
    ]);
    let mut writer = Writer::new(path, Arc::new(schema), reserve)?;
    for agency in &config.agencies {
        for feed in &agency.feeds {
            let feed = CompatFeed::new(agency, feed)?;
            writer.push([
                feed.base64url.as_str().into(),
                feed.url.as_str().into(),
                feed.feed_type.as_str().into(),
                feed.feed_id.as_str().into(),
                feed.feed_name.as_str().into(),
                feed.agency_id.as_str().into(),
                feed.agency_name.as_str().into(),
                feed.system_id.as_deref().into(),
                feed.system_name.as_deref().into(),
                Cell::I32(feed.interval_seconds),
                feed.schedule_url.as_deref().into(),
                Cell::Null,
            ])?;
        }
    }
    if writer.close()? == 0 {
        bail!("compatibility feed catalog has no configured feeds");
    }
    Ok(())
}

fn relative_path(table: Table, date: NaiveDate, feed: &CompatFeed) -> String {
    format!(
        "{}/date={date}/base64url={}/data.parquet",
        table.name(),
        feed.base64url
    )
}

// The value identifies an observation using upstream's logical raw path. The
// actual bytes are replayable from the lossless archive, not at this public key.
fn source_file(feed: &CompatFeed, fetch: DateTime<Utc>) -> String {
    format!(
        "{}/date={}/hour={}/base64url={}/{}.pb",
        feed.feed_type,
        fetch.date_naive(),
        fetch.format("%Y-%m-%dT%H:00:00Z"),
        feed.base64url,
        fetch.to_rfc3339_opts(SecondsFormat::Millis, true),
    )
}

pub(crate) fn base64url(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut encoded = String::with_capacity((text.len() * 4).div_ceil(3));
    for chunk in text.as_bytes().chunks(3) {
        let a = chunk[0];
        let b = chunk.get(1).copied().unwrap_or(0);
        let c = chunk.get(2).copied().unwrap_or(0);
        encoded.push(char::from(ALPHABET[usize::from(a >> 2)]));
        encoded.push(char::from(ALPHABET[usize::from((a & 3) << 4 | b >> 4)]));
        if chunk.len() >= 2 {
            encoded.push(char::from(ALPHABET[usize::from((b & 15) << 2 | c >> 6)]));
        }
        if chunk.len() == 3 {
            encoded.push(char::from(ALPHABET[usize::from(c & 63)]));
        }
    }
    encoded
}

fn hash_file(path: &Path) -> Result<(u64, String)> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut digest = Sha256::new();
    let bytes = std::io::copy(&mut file, &mut digest)?;
    Ok((bytes, hex::encode(digest.finalize())))
}

fn sync_parents(path: &Path, root: &Path) -> Result<()> {
    for parent in path.ancestors().skip(1) {
        if !parent.starts_with(root) || parent.as_os_str().is_empty() {
            break;
        }
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

struct Stage {
    root: PathBuf,
}

impl Stage {
    fn new(base: &Path) -> Result<Self> {
        fs::create_dir_all(base)?;
        const PREFIX: &str = ".compat-stage-";
        for entry in fs::read_dir(base)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_str()
                .and_then(|name| name.strip_prefix(PREFIX))
                .is_some_and(|suffix| Uuid::parse_str(suffix).is_ok())
                && entry.file_type()?.is_dir()
            {
                fs::remove_dir_all(entry.path()).with_context(|| {
                    format!(
                        "remove stale compatibility stage {}",
                        entry.path().display()
                    )
                })?;
            }
        }
        let root = base.join(format!("{PREFIX}{}", Uuid::new_v4()));
        fs::create_dir(&root)?;
        Ok(Self { root })
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Err(err) = fs::remove_dir_all(&self.root)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %self.root.display(), %err, "could not clear compatibility staging directory");
        }
    }
}
