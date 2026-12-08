//! Publish one immutable Parquet projection for each captured static GTFS ZIP.

use super::{UploadDestination, publication::replace_bytes, upload_verified};
use crate::{
    compat::base64url,
    config::{Config, validate_id},
    model::sha256,
    static_gtfs::{ImportReceipt, open_gtfs_zip},
};
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, RecordBatch, builder::StringBuilder};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, NaiveDate, Utc};
use fs2::FileExt;
use futures_util::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read},
    path::Path,
    sync::Arc,
};
use tokio::io::AsyncWriteExt;

pub(super) const SCHEDULE_TABLES: [&str; 8] = [
    "agency",
    "routes",
    "stops",
    "shapes",
    "calendar",
    "calendar_dates",
    "trips",
    "stop_times",
];
const REQUIRED_TABLES: [&str; 5] = ["agency", "routes", "stops", "trips", "stop_times"];
const CATALOG_KEY: &str = "compat/v1/schedules.json";
const JSON_LIMIT: u64 = 8 * 1024 * 1024;
const ZIP_LIMIT: u64 = 256 * 1024 * 1024;
const EXPANDED_LIMIT: u64 = 1024 * 1024 * 1024;
// Keep this in sync with Almanac's per-table download limit.
const TABLE_LIMIT: u64 = 64 * 1024 * 1024;
const BATCH_ROWS: usize = 8192;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
const CSV_ROW_BYTES: usize = 256 * 1024;
const CSV_FIELD_BYTES: usize = 64 * 1024;
const CSV_COLUMNS: usize = 128;

#[derive(Debug, Default, Serialize)]
pub struct SchedulePublication {
    pub checked_versions: usize,
    pub published_versions: usize,
    pub reused_versions: usize,
    pub catalog_sources: usize,
    pub catalog_versions: usize,
    pub failed_versions: usize,
}

#[derive(Deserialize)]
struct ArchiveVersion {
    schema_version: u32,
    agency_id: String,
    source_url: String,
    retrieved_at: DateTime<Utc>,
    sha256: String,
    bytes: u64,
    zip_key: String,
    schedule: Coverage,
}

#[derive(Deserialize)]
struct Coverage {
    calendar_start_date: Option<NaiveDate>,
    calendar_end_date: Option<NaiveDate>,
    #[serde(default)]
    feed_info: Vec<FeedInfo>,
}

#[derive(Deserialize)]
struct FeedInfo {
    feed_start_date: Option<String>,
    feed_end_date: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct ScheduleVersion {
    #[serde(rename = "_feed_digest")]
    digest: String,
    date_retrieved: DateTime<Utc>,
    feed_start_date: Option<String>,
    feed_end_date: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ScheduleCatalog {
    schedule_url: String,
    base64url: String,
    versions: Vec<ScheduleVersion>,
}

#[derive(Serialize, Deserialize)]
struct ScheduleCommit {
    schema_version: u32,
    schedule_url: String,
    zip_sha256: String,
    #[serde(flatten)]
    version: ScheduleVersion,
    tables: Vec<TableReceipt>,
}

#[derive(Serialize, Deserialize)]
struct TableReceipt {
    key: String,
    sha256: String,
    bytes: u64,
}

fn is_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl ArchiveVersion {
    fn validate(&self, key: &ObjectPath) -> Result<()> {
        validate_id(&self.agency_id)?;
        ensure!(
            self.schema_version == 1,
            "unknown archive schedule metadata version"
        );
        ensure!(is_hash(&self.sha256), "invalid archived ZIP digest");
        ensure!(
            (1..=ZIP_LIMIT).contains(&self.bytes),
            "archived ZIP exceeds size limit"
        );
        let prefix = format!("static/{}/versions/{}", self.agency_id, self.sha256);
        ensure!(
            key.as_ref() == format!("{prefix}/metadata.json")
                && self.zip_key == format!("{prefix}/feed.zip"),
            "static metadata refers to a different archive path"
        );
        let url = reqwest::Url::parse(&self.source_url)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && self.source_url.len() <= 1536,
            "invalid static schedule identity"
        );
        Ok(())
    }

    fn catalog_version(&self) -> Result<ScheduleVersion> {
        fn date(advertised: Option<&str>, calendar: Option<NaiveDate>) -> Option<String> {
            let ordered =
                advertised.and_then(|date| NaiveDate::parse_from_str(date, "%Y%m%d").ok());
            ordered
                .or(calendar)
                .map(|date| date.format("%Y%m%d").to_string())
        }

        let feed = self
            .schedule
            .feed_info
            .first()
            .filter(|_| self.schedule.feed_info.len() == 1);
        let feed_start_date = date(
            feed.and_then(|feed| feed.feed_start_date.as_deref()),
            self.schedule.calendar_start_date,
        );
        let feed_end_date = date(
            feed.and_then(|feed| feed.feed_end_date.as_deref()),
            self.schedule.calendar_end_date,
        );
        if let (Some(start), Some(end)) = (&feed_start_date, &feed_end_date) {
            ensure!(start <= end, "static schedule coverage dates are reversed");
        }
        // The identifier binds the ZIP and this projection format. Format changes
        // get a new fingerprint instead of replacing live Parquet objects.
        let digest =
            sha256(format!("gtfsrt-archive schedule-parquet v1\n{}", self.sha256).as_bytes());
        Ok(ScheduleVersion {
            digest: format!("v1:{digest}"),
            date_retrieved: self.retrieved_at,
            feed_start_date,
            feed_end_date,
        })
    }
}

#[derive(Default)]
struct ArchiveKeys {
    version_metadata: Vec<ObjectPath>,
    import_receipts: BTreeMap<ObjectPath, Vec<ObjectPath>>,
}

async fn archive_keys(store: &dyn ObjectStore, config: Option<&Config>) -> Result<ArchiveKeys> {
    let prefix = ObjectPath::from("static");
    let agencies = store.list_with_delimiter(Some(&prefix)).await?;
    let mut keys = ArchiveKeys::default();
    for agency in agencies.common_prefixes {
        let Some(id) = agency.as_ref().strip_prefix("static/") else {
            continue;
        };
        if validate_id(id).is_err()
            || config.is_some_and(|config| !config.agencies.iter().any(|agency| agency.id == id))
        {
            continue;
        }
        let versions = agency.join("versions");
        let mut objects = store.list(Some(&versions));
        while let Some(object) = objects.try_next().await? {
            let key = object.location;
            if key.as_ref().ends_with("/metadata.json") {
                keys.version_metadata.push(key);
            } else if let Some((version, receipt)) = key.as_ref().rsplit_once("/imports/")
                && receipt.strip_suffix(".json").is_some_and(is_hash)
            {
                keys.import_receipts
                    .entry(ObjectPath::parse(format!("{version}/metadata.json"))?)
                    .or_default()
                    .push(key);
            }
        }
    }
    keys.version_metadata.sort();
    Ok(keys)
}

async fn read_json<T: DeserializeOwned>(
    store: &dyn ObjectStore,
    key: &ObjectPath,
) -> Result<Option<T>> {
    let object = match store.get(key).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        object.meta.size <= JSON_LIMIT,
        "schedule metadata exceeds size limit"
    );
    let bytes = object.bytes().await?;
    ensure!(
        bytes.len() as u64 <= JSON_LIMIT,
        "schedule metadata exceeds size limit"
    );
    Ok(Some(serde_json::from_slice(&bytes)?))
}

async fn download_zip(
    source: &dyn ObjectStore,
    meta: &ArchiveVersion,
    output: &Path,
) -> Result<()> {
    let object = source.get(&ObjectPath::parse(&meta.zip_key)?).await?;
    ensure!(
        object.meta.size == meta.bytes,
        "archived ZIP size differs from its metadata"
    );
    let mut stream = object.into_stream();
    let mut file = tokio::fs::File::create(output).await?;
    let mut digest = Sha256::new();
    let mut bytes = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        bytes += chunk.len() as u64;
        ensure!(
            bytes <= meta.bytes,
            "archived ZIP exceeds its verified size"
        );
        digest.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    ensure!(
        bytes == meta.bytes && hex::encode(digest.finalize()) == meta.sha256,
        "archived schedule ZIP failed checksum verification"
    );
    Ok(())
}

struct ScheduleCsv<R> {
    input: BufReader<R>,
    reader: csv_core::Reader,
    bytes: Vec<u8>,
    ends: [usize; CSV_COLUMNS + 1],
}

impl<R: Read> ScheduleCsv<R> {
    fn new(input: R) -> Self {
        Self {
            input: BufReader::new(input),
            reader: csv_core::Reader::new(),
            bytes: vec![0; CSV_ROW_BYTES + 1],
            ends: [0; CSV_COLUMNS + 1],
        }
    }

    fn record(&mut self) -> Result<Option<Vec<&str>>> {
        use csv_core::ReadRecordResult::{End, InputEmpty, OutputEndsFull, OutputFull, Record};
        let (mut wire, mut written, mut columns) = (0, 0, 0);
        loop {
            let (result, read, bytes, ends) = self.reader.read_record(
                self.input.fill_buf()?,
                &mut self.bytes[written..],
                &mut self.ends[columns..],
            );
            self.input.consume(read);
            wire += read;
            written += bytes;
            columns += ends;
            ensure!(wire <= CSV_ROW_BYTES, "schedule CSV row exceeds byte limit");
            match result {
                InputEmpty => continue,
                End => return Ok(None),
                OutputFull => anyhow::bail!("schedule CSV row exceeds byte limit"),
                OutputEndsFull => anyhow::bail!("schedule CSV has too many columns"),
                Record => {
                    ensure!(columns <= CSV_COLUMNS, "schedule CSV has too many columns");
                    let mut start = 0;
                    let mut fields = Vec::with_capacity(columns);
                    for &end in &self.ends[..columns] {
                        ensure!(
                            end - start <= CSV_FIELD_BYTES,
                            "schedule CSV field exceeds byte limit"
                        );
                        fields.push(std::str::from_utf8(&self.bytes[start..end])?);
                        start = end;
                    }
                    return Ok(Some(fields));
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TableEncoding {
    Standard,
    Compact,
}

fn write_table_within_limit(
    input: impl Read,
    output: &Path,
    encoding: TableEncoding,
    limit: u64,
) -> Result<bool> {
    let mut csv = ScheduleCsv::new(input);
    let headers = csv.record()?.context("schedule CSV has no headers")?;
    let fields: BTreeSet<_> = headers.iter().copied().collect();
    ensure!(
        !headers.is_empty() && !fields.contains("") && fields.len() == headers.len(),
        "schedule CSV has missing or duplicate headers"
    );
    let schema = Arc::new(Schema::new(
        headers
            .iter()
            .map(|column| Field::new(*column, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let properties = match encoding {
        TableEncoding::Standard => WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(Some(BATCH_ROWS)),
        TableEncoding::Compact => WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(12)?))
            .set_max_row_group_row_count(Some(65_536))
            .set_max_row_group_bytes(Some(8 * 1024 * 1024)),
    }
    .build();
    let mut writer = ArrowWriter::try_new(File::create(output)?, schema.clone(), Some(properties))?;
    let mut columns: Vec<_> = (0..fields.len()).map(|_| StringBuilder::new()).collect();
    let mut buffered = 0;
    let mut batch_bytes = 0;
    while let Some(row) = csv.record()? {
        ensure!(
            row.len() == columns.len(),
            "schedule CSV row does not match the header"
        );
        batch_bytes += row.iter().map(|field| field.len()).sum::<usize>();
        for (column, value) in columns.iter_mut().zip(row) {
            column.append_value(value);
        }
        buffered += 1;
        if buffered == BATCH_ROWS || batch_bytes >= BATCH_BYTES {
            write_batch(&mut writer, &schema, &mut columns)?;
            if encoding == TableEncoding::Standard || writer.memory_size() >= 24 * 1024 * 1024 {
                writer.flush()?;
            }
            if writer.bytes_written() as u64 > limit {
                return Ok(false);
            }
            buffered = 0;
            batch_bytes = 0;
        }
    }
    if buffered != 0 {
        write_batch(&mut writer, &schema, &mut columns)?;
    }
    writer.close()?;
    Ok(output.metadata()?.len() <= limit)
}

fn write_batch(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    columns: &mut [StringBuilder],
) -> Result<()> {
    let arrays = columns
        .iter_mut()
        .map(|column| Arc::new(column.finish()) as ArrayRef)
        .collect();
    writer.write(&RecordBatch::try_new(schema.clone(), arrays)?)?;
    Ok(())
}

fn project_zip(zip: &Path, output: &Path) -> Result<Vec<&'static str>> {
    let mut archive = open_gtfs_zip(zip)?;
    let mut produced = Vec::new();
    let mut expanded = 0;
    for table in SCHEDULE_TABLES {
        let member = format!("{table}.txt");
        let Some(index) = archive.index_for_name(&member) else {
            ensure!(
                !REQUIRED_TABLES.contains(&table),
                "missing schedule table {member}"
            );
            continue;
        };
        let file = archive.by_index(index)?;
        ensure!(
            !file.is_symlink() && file.is_file(),
            "invalid schedule table {member}"
        );
        let length = file.size();
        ensure!(
            length <= EXPANDED_LIMIT - expanded,
            "expanded schedule tables exceed size limit"
        );
        expanded += length;
        let destination = output.join(format!("{table}.parquet"));
        let fits = write_table_within_limit(
            file.take(length.saturating_add(1)),
            &destination,
            TableEncoding::Standard,
            TABLE_LIMIT,
        )
        .with_context(|| format!("project {member}"))?;
        if !fits {
            // This table has never fit the published format. Retry with larger dictionaries
            // and stronger compression, preserving every row, column, and existing receipt.
            let file = archive.by_index(index)?;
            ensure!(
                write_table_within_limit(
                    file.take(length.saturating_add(1)),
                    &destination,
                    TableEncoding::Compact,
                    TABLE_LIMIT,
                )
                .with_context(|| format!("compress {member}"))?,
                "{member} exceeds Almanac's 64 MiB table limit after compression"
            );
        }
        produced.push(table);
    }
    ensure!(
        produced.contains(&"calendar") || produced.contains(&"calendar_dates"),
        "schedule has no service calendar"
    );
    Ok(produced)
}

async fn publish_version(
    source: &UploadDestination,
    destination: &UploadDestination,
    staging: &Path,
    key: &ObjectPath,
    import_receipts: &[ObjectPath],
) -> Result<(String, ScheduleVersion, bool)> {
    let meta: ArchiveVersion = read_json(source.store.as_ref(), key)
        .await?
        .context("archived schedule metadata disappeared during publication")?;
    meta.validate(key)?;
    let version = meta.catalog_version()?;
    let mut date_retrieved = version.date_retrieved;
    for receipt_key in import_receipts {
        let receipt: ImportReceipt = read_json(source.store.as_ref(), receipt_key)
            .await?
            .context("historical static receipt disappeared during publication")?;
        receipt.validate(
            receipt_key.as_ref(),
            key.as_ref(),
            &meta.zip_key,
            &meta.source_url,
            &meta.sha256,
        )?;
        date_retrieved = date_retrieved.min(receipt.retrieved_at);
    }
    let encoded = base64url(&meta.source_url);
    let prefix = format!(
        "compat/v1/schedules/base64url={encoded}/_feed_digest={}",
        version.digest
    );
    let commit_key = format!("{prefix}/metadata.json");
    let commit_path = ObjectPath::parse(&commit_key)?;
    if let Some(commit) =
        read_json::<ScheduleCommit>(destination.store.as_ref(), &commit_path).await?
    {
        ensure!(
            commit.schema_version == 1
                && commit.schedule_url == meta.source_url
                && commit.zip_sha256 == meta.sha256
                && commit.version.digest == version.digest,
            "published schedule version conflicts with the archived ZIP"
        );
        return Ok((
            meta.source_url,
            ScheduleVersion {
                date_retrieved,
                ..version
            },
            false,
        ));
    }

    let work = tempfile::tempdir_in(staging)?;
    let zip = work.path().join("feed.zip");
    download_zip(source.store.as_ref(), &meta, &zip).await?;
    let dir = work.path().to_path_buf();
    let tables = tokio::task::spawn_blocking(move || project_zip(&zip, &dir)).await??;
    let mut receipts = Vec::with_capacity(tables.len());
    for table in tables {
        let filename = format!("{table}.parquet");
        let table_key = format!("{prefix}/{filename}");
        let receipt = upload_verified(
            destination.store.as_ref(),
            &table_key,
            &work.path().join(filename),
        )
        .await?;
        receipts.push(TableReceipt {
            key: receipt.key,
            sha256: receipt.sha256,
            bytes: receipt.bytes,
        });
    }
    let commit = ScheduleCommit {
        schema_version: 1,
        schedule_url: meta.source_url.clone(),
        zip_sha256: meta.sha256,
        version,
        tables: receipts,
    };
    let local = work.path().join("metadata.json");
    fs::write(&local, serde_json::to_vec(&commit)?)?;
    upload_verified(destination.store.as_ref(), &commit_key, &local).await?;
    Ok((
        meta.source_url,
        ScheduleVersion {
            date_retrieved,
            ..commit.version
        },
        true,
    ))
}

/// Publish from a read-only view of static history, using one writer for the
/// schedule namespace. An incomplete version cannot enter the mutable catalog.
pub async fn publish_compatible_schedules(
    staging: &Path,
    source: &UploadDestination,
    destination: &UploadDestination,
) -> Result<SchedulePublication> {
    publish_schedules(staging, source, destination, None).await
}

/// Refresh the service catalog using only schedule sources in the feed manifest.
pub async fn publish_configured_schedules(
    staging: &Path,
    source: &UploadDestination,
    destination: &UploadDestination,
    config: &Config,
) -> Result<SchedulePublication> {
    publish_schedules(staging, source, destination, Some(config)).await
}

async fn publish_schedules(
    staging: &Path,
    source: &UploadDestination,
    destination: &UploadDestination,
    config: Option<&Config>,
) -> Result<SchedulePublication> {
    fs::create_dir_all(staging)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(staging.join(".compatible-schedules.lock"))?;
    FileExt::try_lock_exclusive(&lock)
        .context("another schedule publisher holds this staging directory")?;

    let keys = archive_keys(source.store.as_ref(), config).await?;
    let previous = read_json::<Vec<ScheduleCatalog>>(
        destination.store.as_ref(),
        &ObjectPath::from(CATALOG_KEY),
    )
    .await?
    .unwrap_or_default();
    let mut catalogs: BTreeMap<_, BTreeMap<_, _>> = previous
        .into_iter()
        .filter(|catalog| {
            config.is_none_or(|config| {
                config
                    .agencies
                    .iter()
                    .any(|agency| agency.static_gtfs.url == catalog.schedule_url)
            })
        })
        .map(|catalog| {
            (
                catalog.schedule_url,
                catalog
                    .versions
                    .into_iter()
                    .map(|version| (version.digest.clone(), version))
                    .collect(),
            )
        })
        .collect();
    let mut summary = SchedulePublication {
        checked_versions: keys.version_metadata.len(),
        ..Default::default()
    };
    for key in keys.version_metadata {
        let receipts = keys
            .import_receipts
            .get(&key)
            .map_or(&[][..], Vec::as_slice);
        match publish_version(source, destination, staging, &key, receipts).await {
            Ok((url, version, published)) => {
                if published {
                    summary.published_versions += 1;
                } else {
                    summary.reused_versions += 1;
                }
                let versions = catalogs.entry(url).or_default();
                let digest = version.digest.clone();
                if versions
                    .get(&digest)
                    .is_none_or(|old| version.date_retrieved <= old.date_retrieved)
                {
                    versions.insert(digest, version);
                }
            }
            Err(error) => {
                summary.failed_versions += 1;
                tracing::error!(archive_version = %key, reason = %format!("{error:#}"), "schedule version failed to publish");
            }
        }
    }

    let catalog: Vec<_> = catalogs
        .into_iter()
        .map(|(schedule_url, versions)| {
            let mut versions: Vec<_> = versions.into_values().collect();
            versions.sort_by(|left, right| {
                (&left.date_retrieved, &left.digest).cmp(&(&right.date_retrieved, &right.digest))
            });
            ScheduleCatalog {
                base64url: base64url(&schedule_url),
                schedule_url,
                versions,
            }
        })
        .collect();
    summary.catalog_sources = catalog.len();
    summary.catalog_versions = catalog.iter().map(|record| record.versions.len()).sum();
    let bytes = serde_json::to_vec(&catalog)?;
    ensure!(
        bytes.len() as u64 <= JSON_LIMIT,
        "schedule catalog exceeds Almanac's metadata limit"
    );
    replace_bytes(destination, CATALOG_KEY, bytes).await?;
    Ok(summary)
}

#[cfg(test)]
mod tests;
