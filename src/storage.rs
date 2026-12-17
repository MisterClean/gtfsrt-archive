//! Single-writer S3-compatible upload with SHA-256 read-back verification.
mod audit;
mod verify_raw;
pub use verify_raw::nightly::{
    NightlyMode, import_nightly, nightly, nightly_start, prepare_nightly_inputs,
};
pub use verify_raw::{RawVerification, verify_boundary, verify_raw};
mod cache;
mod checkpoint;
pub use checkpoint::Checkpoint;
mod gateway;
#[cfg(test)]
mod outage_test;
mod publication;
mod retention;
mod schedule_publication;

pub use gateway::serve_compatible;
pub use schedule_publication::{
    SchedulePublication, publish_compatible_schedules, publish_configured_schedules,
};

pub use publication::enable_compatibility;
use publication::publish_compatibility;

pub use audit::{
    ParquetRestore, RESTORE_AUDIT_STATE, RawRestoreSample, RestoreAudit, audit_remote_restore,
};
pub use cache::{
    CachePrune, hydrate_for_compaction, hydrate_pending_compactions, prune_local_cache,
};
pub use retention::{
    RetentionPolicy, RetentionReport, retention_report, retention_report_page,
    retention_report_with_policy,
};

use crate::{journal::Journal, model::sha256, raw};
use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use futures_util::StreamExt;
use object_store::{ObjectStore, ObjectStoreExt, aws::AmazonS3Builder, path::Path as ObjectPath};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io::Read, path::Path, sync::Arc};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const DESTINATION_STATE: &str = "upload_destination_sha256_v1";
const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
const UPLOAD_PART_BYTES: u64 = 8 * 1024 * 1024;
const DAILY_REPORT_PREFIX: &str = "validation/reports/daily/v1/";
const PARQUET_MANIFEST_PREFIX: &str = "manifests/parquet/v1/";
const STATIC_LINKAGE_MANIFEST_PREFIX: &str = "manifests/static-linkage/v1/";

pub struct UploadDestination {
    store: Box<dyn ObjectStore>,
    fingerprint: String,
}

#[cfg(test)]
pub(crate) fn memory_destination() -> (Arc<UploadDestination>, object_store::memory::InMemory) {
    let store = object_store::memory::InMemory::new();
    let destination = Arc::new(UploadDestination {
        store: Box::new(store.clone()),
        fingerprint: sha256(b"bundle-fixture"),
    });
    (destination, store)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UploadReceipt {
    pub key: String,
    pub sha256: String,
    pub bytes: u64,
    pub verified_at: i64,
    #[serde(default)]
    pub uploaded_at: Option<i64>,
}

pub fn from_env() -> Result<Option<Arc<UploadDestination>>> {
    destination_from_env("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
}

/// A dedicated schedule reader can be scoped to the archived static ZIPs.
pub fn static_read_destination() -> Result<Option<Arc<UploadDestination>>> {
    const KEY_ID: &str = "ARCHIVE_STATIC_READ_ACCESS_KEY_ID";
    const SECRET: &str = "ARCHIVE_STATIC_READ_SECRET_ACCESS_KEY";
    if std::env::var_os(KEY_ID).is_none() && std::env::var_os(SECRET).is_none() {
        return Ok(None);
    }
    destination_from_env(KEY_ID, SECRET)
}

fn destination_from_env(key_id: &str, secret: &str) -> Result<Option<Arc<UploadDestination>>> {
    let Ok(bucket) = std::env::var("ARCHIVE_S3_BUCKET") else {
        return Ok(None);
    };
    let endpoint = std::env::var("ARCHIVE_S3_ENDPOINT").context("ARCHIVE_S3_ENDPOINT required")?;
    let region = std::env::var("ARCHIVE_S3_REGION").context("ARCHIVE_S3_REGION required")?;
    let endpoint = reqwest::Url::parse(&endpoint).context("invalid object storage endpoint")?;
    ensure!(
        endpoint.scheme() == "https"
            && endpoint.host().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none(),
        "object storage requires an HTTPS endpoint without credentials, query, or fragment"
    );
    let fingerprint = destination_fingerprint(&bucket, endpoint.as_str(), &region)?;
    let store = AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_endpoint(endpoint.as_str())
        .with_region(region)
        .with_access_key_id(std::env::var(key_id).with_context(|| format!("{key_id} required"))?)
        .with_secret_access_key(
            std::env::var(secret).with_context(|| format!("{secret} required"))?,
        )
        .with_virtual_hosted_style_request(false)
        .build()
        .map_err(|_| {
            anyhow::anyhow!("cannot construct S3 client; check destination configuration")
        })?;
    Ok(Some(Arc::new(UploadDestination {
        store: Box::new(store),
        fingerprint,
    })))
}

fn destination_fingerprint(bucket: &str, endpoint: &str, region: &str) -> Result<String> {
    Ok(sha256(&serde_json::to_vec(&(bucket, endpoint, region))?))
}

fn bind_destination(data_dir: &Path, fingerprint: &str) -> Result<()> {
    let journal = Journal::open(data_dir)?;
    if let Some(previous) = journal.get_state(DESTINATION_STATE)? {
        ensure!(
            previous == fingerprint,
            "upload destination differs from the journal binding; local files retained"
        );
        return Ok(());
    }

    // Receipts from releases that did not bind a destination cannot establish
    // which bucket owns the objects they describe.
    let db = rusqlite::Connection::open_with_flags(
        data_dir.join("archive.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let has_legacy_receipts: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM state WHERE key GLOB 'uploaded:*' OR key = 'raw_uploaded_sequence')",
        [],
        |row| row.get(0),
    )?;
    ensure!(
        !has_legacy_receipts,
        "journal contains upload receipts without a destination binding; verify the legacy receipts before migration"
    );
    journal.set_state(DESTINATION_STATE, fingerprint)
}

async fn remote_hash(store: &dyn ObjectStore, key: &ObjectPath) -> Result<(String, u64)> {
    let mut stream = store.get(key).await?.into_stream();
    let mut hash = Sha256::new();
    let mut size = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        hash.update(&chunk);
        size += chunk.len() as u64;
    }
    Ok((hex::encode(hash.finalize()), size))
}

/// Refuses to overwrite a conflicting existing object. Only one uploader may
/// operate on a bucket prefix: B2 does not promise S3 conditional-write semantics.
async fn upload_verified(
    store: &dyn ObjectStore,
    key: &str,
    source: &Path,
) -> Result<UploadReceipt> {
    let path = ObjectPath::parse(key)?;
    let mut file = File::open(source)
        .await
        .context("open local upload artifact")?;
    let (expected, size) = local_hash(&mut file).await?;
    let uploaded_at = match store.head(&path).await {
        Ok(_) => None,
        Err(object_store::Error::NotFound { .. }) => {
            file.rewind()
                .await
                .context("rewind local upload artifact")?;
            put_file(store, &path, &mut file, size).await?;
            Some(chrono::Utc::now().timestamp_millis())
        }
        Err(error) => return Err(error.into()),
    };
    crate::release_file_cache(&file);
    let (actual, actual_size) = remote_hash(store, &path)
        .await
        .context("read back uploaded object")?;
    ensure!(
        actual == expected && actual_size == size,
        "remote object conflict or corruption at {key}"
    );
    Ok(UploadReceipt {
        key: key.into(),
        sha256: expected,
        bytes: size,
        verified_at: chrono::Utc::now().timestamp_millis(),
        uploaded_at,
    })
}

async fn local_hash(file: &mut File) -> Result<(String, u64)> {
    let mut hash = Sha256::new();
    let mut size = 0;
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .await
            .context("hash local upload artifact")?;
        if count == 0 {
            return Ok((hex::encode(hash.finalize()), size));
        }
        hash.update(&buffer[..count]);
        size += count as u64;
    }
}

async fn put_file(
    store: &dyn ObjectStore,
    key: &ObjectPath,
    file: &mut File,
    size: u64,
) -> Result<()> {
    if size <= UPLOAD_PART_BYTES {
        let mut buffer = vec![0; size as usize];
        file.read_exact(&mut buffer)
            .await
            .context("read local upload artifact")?;
        store
            .put(key, buffer.into())
            .await
            .context("upload object")?;
        return Ok(());
    }

    let mut upload = store
        .put_multipart(key)
        .await
        .context("start multipart upload")?;
    let result = async {
        let mut remaining = size;
        while remaining > 0 {
            let part_bytes = remaining.min(UPLOAD_PART_BYTES);
            let mut part = vec![0; part_bytes as usize];
            file.read_exact(&mut part)
                .await
                .context("read local upload part")?;
            upload
                .put_part(part.into())
                .await
                .context("upload object part")?;
            remaining -= part_bytes;
        }
        upload
            .complete()
            .await
            .context("complete multipart upload")?;
        Ok(())
    }
    .await;
    if result.is_err()
        && let Err(error) = upload.abort().await
    {
        tracing::warn!(%key, %error, "could not abort multipart upload");
    }
    result
}

fn receipt(journal: &Journal, key: &str) -> Result<Option<UploadReceipt>> {
    journal
        .get_state(&format!("uploaded:{key}"))?
        .map(|s| serde_json::from_str(&s).context("parse upload receipt"))
        .transpose()
}

pub(crate) fn parquet_generation_uploaded(
    journal: &Journal,
    manifest: (&str, u64, &str),
    files: &[crate::archive::ArchiveFile],
) -> Result<bool> {
    if journal.get_state(DESTINATION_STATE)?.is_none() {
        return Ok(false);
    }
    checks_match(
        journal,
        std::iter::once(manifest).chain(
            files
                .iter()
                .map(|file| (file.path.as_str(), file.bytes, file.sha256.as_str())),
        ),
    )
}

fn checks_match<'a>(
    journal: &Journal,
    expected: impl Iterator<Item = (&'a str, u64, &'a str)>,
) -> Result<bool> {
    for (key, bytes, sha256) in expected {
        let Some(verified) = receipt(journal, key)? else {
            return Ok(false);
        };
        ensure!(
            verified.key == key && verified.bytes == bytes && verified.sha256 == sha256,
            "archive receipt conflicts with committed object {key}"
        );
    }
    Ok(true)
}

struct UploaderLock(std::fs::File);

impl Drop for UploaderLock {
    fn drop(&mut self) {
        // A concurrent fork can temporarily retain a copy of this file
        // descriptor until exec. Release the flock before closing our copy.
        if let Err(error) = FileExt::unlock(&self.0) {
            tracing::warn!(%error, "could not explicitly release uploader lock");
        }
    }
}

fn lock_uploader(data: &Path) -> Result<UploaderLock> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(data.join("uploader.lock"))?;
    lock.try_lock_exclusive()
        .context("another uploader is already running")?;
    Ok(UploaderLock(lock))
}

fn check_manifest_dependencies(
    journal: &Journal,
    bytes: &[u8],
    object_key: &str,
) -> Result<Option<i64>> {
    if object_key.starts_with("manifests/raw/") {
        let page = raw::decode_manifest(bytes)?;
        ensure!(
            checks_match(
                journal,
                page.files.iter().map(|file| (
                    file.path.as_str(),
                    file.bytes,
                    file.sha256.as_str()
                ))
            )?,
            "raw dependency not uploaded"
        );
        ensure!(
            page.key(&sha256(bytes)) == object_key,
            "invalid raw manifest identity"
        );
        if page.schema_version == 2 {
            let previous = journal
                .get_state("raw_uploaded_sequence")?
                .map(|s| s.parse::<i64>())
                .transpose()?
                .unwrap_or(0);
            ensure!(
                previous.checked_add(1) == Some(page.first_sequence),
                "raw bundle upload out of order after {previous}"
            );
        }
        return Ok(Some(page.last_sequence));
    }
    let value: serde_json::Value = if object_key.ends_with(".zst") {
        let mut decoded = Vec::new();
        zstd::stream::read::Decoder::new(bytes)?
            .take(MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut decoded)?;
        ensure!(
            decoded.len() as u64 <= MAX_MANIFEST_BYTES,
            "manifest exceeds size limit"
        );
        serde_json::from_slice(&decoded)?
    } else {
        ensure!(
            bytes.len() as u64 <= MAX_MANIFEST_BYTES,
            "manifest exceeds size limit"
        );
        serde_json::from_slice(bytes)?
    };
    if object_key.starts_with("manifests/") {
        let files = value["files"]
            .as_array()
            .context("manifest files array missing")?;
        for file in files {
            let key = file["path"]
                .as_str()
                .context("manifest file path missing")?;
            let expected = file["sha256"].as_str().context("manifest hash missing")?;
            let uploaded = receipt(journal, key)?
                .with_context(|| format!("dependency not uploaded: {key}"))?;
            ensure!(
                uploaded.sha256 == expected,
                "manifest dependency hash mismatch"
            );
        }
    }
    for field in ["zip_key", "version_zip_key", "version_metadata_key"] {
        if let Some(key) = value.get(field).and_then(|v| v.as_str()) {
            let uploaded = receipt(journal, key)?
                .with_context(|| format!("static dependency not uploaded: {key}"))?;
            let expected = if field == "zip_key" {
                value.get("sha256")
            } else if field == "version_zip_key" {
                value.get("version_sha256")
            } else {
                None
            };
            if let Some(expected) = expected.and_then(|v| v.as_str()) {
                ensure!(
                    uploaded.sha256 == expected,
                    "static dependency hash mismatch"
                );
            }
        }
    }
    Ok(None)
}

fn check_daily_report_dependencies(journal: &Journal, outbox: &Path, bytes: &[u8]) -> Result<()> {
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "daily report exceeds size limit"
    );
    let report: serde_json::Value = serde_json::from_slice(bytes)?;
    let sources = report["parquet_sources"]
        .as_array()
        .filter(|sources| !sources.is_empty())
        .context("daily report requires committed Parquet sources")?;
    let mut source_hashes = std::collections::BTreeMap::new();
    for source in sources {
        let agency = source["agency"]
            .as_str()
            .context("daily report Parquet source agency missing")?;
        let key = manifest_key(source, PARQUET_MANIFEST_PREFIX)?;
        let hash = source["manifest_sha256"]
            .as_str()
            .context("daily report Parquet manifest hash missing")?;
        let bytes = source["manifest_bytes"]
            .as_u64()
            .context("daily report Parquet manifest size missing")?;
        ensure!(
            checks_match(journal, std::iter::once((key, bytes, hash)))?,
            "daily report Parquet manifest has no verified upload receipt: {key}"
        );
        ensure!(
            source_hashes.insert(agency, hash).is_none(),
            "duplicate daily report Parquet source"
        );
    }

    let static_linkage = report
        .get("static_linkage")
        .context("daily report static linkage state missing")?;
    if static_linkage.is_null() {
        return Ok(());
    }
    let summaries = static_linkage
        .as_object()
        .context("invalid daily report static linkage state")?;
    for (agency, summary) in summaries {
        if summary.is_null() {
            continue;
        }
        let sha256 = source_hashes
            .get(agency.as_str())
            .context("daily report static linkage has no Parquet source")?;
        ensure!(
            summary["agency"].as_str() == Some(agency.as_str())
                && summary["realtime_manifest_sha256"].as_str() == Some(*sha256),
            "daily report static linkage differs from its Parquet source"
        );
        let key = manifest_key(summary, STATIC_LINKAGE_MANIFEST_PREFIX)?;
        let verified = receipt(journal, key)?.with_context(|| {
            format!("daily report static linkage manifest has no verified upload receipt: {key}")
        })?;
        ensure!(
            verified.key == key,
            "invalid static linkage manifest upload receipt"
        );
        let committed: serde_json::Value =
            serde_json::from_slice(&cache::read_local_manifest(&outbox.join(key), &verified)?)?;
        ensure!(
            &committed == summary,
            "daily report static linkage differs from the verified manifest"
        );
        let files = committed["files"]
            .as_array()
            .filter(|files| !files.is_empty())
            .context("static linkage manifest has no output files")?;
        for file in files {
            let path = file["path"]
                .as_str()
                .context("static linkage output path missing")?;
            let hash = file["sha256"]
                .as_str()
                .context("static linkage output hash missing")?;
            let bytes = file["bytes"]
                .as_u64()
                .context("static linkage output size missing")?;
            ensure!(
                checks_match(journal, std::iter::once((path, bytes, hash)))?,
                "daily report static linkage output has no verified upload receipt: {path}"
            );
        }
    }
    Ok(())
}

fn manifest_key<'value>(value: &'value serde_json::Value, prefix: &str) -> Result<&'value str> {
    let key = value["manifest_key"]
        .as_str()
        .context("daily report manifest key missing")?;
    ensure!(
        key.starts_with(prefix)
            && ObjectPath::parse(key)?.as_ref() == key
            && Path::new(key)
                .components()
                .all(|component| matches!(component, std::path::Component::Normal(_))),
        "invalid daily report manifest key"
    );
    Ok(key)
}

#[derive(Clone, Copy)]
enum UploadScope {
    Collector,
    Nightly,
    #[cfg(test)]
    Fixture,
}

impl UploadScope {
    fn includes(self, key: &str, directory: bool) -> bool {
        use verify_raw::nightly::control::{DERIVED, derived};
        match self {
            Self::Collector => !derived(key),
            Self::Nightly => {
                derived(key) || (directory && DERIVED.iter().any(|prefix| prefix.starts_with(key)))
            }
            #[cfg(test)]
            Self::Fixture => true,
        }
    }
}

pub async fn upload_outbox(data_dir: &Path, destination: Arc<UploadDestination>) -> Result<usize> {
    upload_scoped(data_dir, destination, UploadScope::Collector).await
}

async fn upload_nightly_outbox(
    data_dir: &Path,
    destination: Arc<UploadDestination>,
) -> Result<usize> {
    upload_scoped(data_dir, destination, UploadScope::Nightly).await
}

#[cfg(test)]
pub(crate) async fn upload_fixture(
    data_dir: &Path,
    destination: Arc<UploadDestination>,
) -> Result<usize> {
    upload_scoped(data_dir, destination, UploadScope::Fixture).await
}

async fn upload_scoped(
    data_dir: &Path,
    destination: Arc<UploadDestination>,
    scope: UploadScope,
) -> Result<usize> {
    let data = data_dir.to_path_buf();
    let fingerprint = destination.fingerprint.clone();
    let (lock, mut files) = tokio::task::spawn_blocking(move || -> Result<_> {
        let lock = lock_uploader(&data)?;
        bind_destination(&data, &fingerprint)?;
        let journal = Journal::open_readonly(&data)?;
        let scratch = journal.get_state("nightly.scratch")?.is_some();
        let fenced = journal.get_state(verify_raw::nightly::FENCE)?.is_some();
        match scope {
            UploadScope::Collector => ensure!(!scratch, "collector cannot upload scratch data"),
            UploadScope::Nightly => {
                ensure!(scratch && !fenced, "nightly requires a scratch journal")
            }
            #[cfg(test)]
            UploadScope::Fixture => {
                ensure!(!scratch && !fenced, "fixture requires an unowned journal")
            }
        }
        Ok((lock, pending_uploads(&data, &journal, scope)?))
    })
    .await??;
    // Capture the directory listing once: manifests discovered after this scan
    // wait for the next upload pass and cannot race ahead of their dependencies.
    files.sort_unstable_by(|(a, _), (b, _)| (upload_priority(a), a).cmp(&(upload_priority(b), b)));
    let mut count = 0;
    for (key, path) in files {
        let data = data_dir.to_path_buf();
        let object_key = key.clone();
        let (path, raw_sequence) = tokio::task::spawn_blocking(move || -> Result<_> {
            let raw_sequence = if object_key.starts_with(checkpoint::PREFIX) {
                checkpoint::verify(
                    &Journal::open(&data)?,
                    &object_key,
                    &read_upload_metadata(&path)?,
                )?;
                None
            } else if object_key.starts_with(DAILY_REPORT_PREFIX) {
                check_daily_report_dependencies(
                    &Journal::open(&data)?,
                    &data.join("outbox"),
                    &read_upload_metadata(&path)?,
                )?;
                None
            } else if object_key.starts_with("manifests/")
                || (object_key.starts_with("static/") && object_key.ends_with(".json"))
            {
                check_manifest_dependencies(
                    &Journal::open(&data)?,
                    &read_upload_metadata(&path)?,
                    &object_key,
                )?
            } else {
                None
            };
            Ok((path, raw_sequence))
        })
        .await??;
        let uploaded = upload_verified(destination.store.as_ref(), &key, &path).await?;
        let data = data_dir.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<()> {
            Journal::open(&data)?.commit_upload(&uploaded, raw_sequence)
        })
        .await??;
        count += 1;
    }
    drop(lock);
    Ok(count)
}

fn read_upload_metadata(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "upload metadata exceeds size limit"
    );
    Ok(bytes)
}

fn historical_prefix_uploaded(journal: &Journal) -> Result<bool> {
    let Some(boundary) = raw::bundle_boundary(journal)?.filter(|&n| n > 0) else {
        return Ok(false);
    };
    let uploaded = journal
        .get_state("raw_uploaded_sequence")?
        .map(|value| value.parse::<i64>())
        .transpose()?;
    Ok(uploaded.is_some_and(|last| last >= boundary))
}

fn pending_uploads(
    data: &Path,
    journal: &Journal,
    scope: UploadScope,
) -> Result<Vec<(String, std::path::PathBuf)>> {
    let connection = journal.connection();
    // Old per-feed packs and manifests are immutable. Only bypass their
    // directories once the verified upload cursor covers the whole prefix.
    let history_verified =
        matches!(scope, UploadScope::Collector) && historical_prefix_uploaded(journal)?;
    let include = |key: &str, directory: bool| {
        if history_verified
            && directory
            && matches!(key, "raw/v1/" | "quarantine/v1/" | "manifests/raw/v1/")
        {
            return false;
        }
        scope.includes(key, directory)
    };
    let mut contains = connection.prepare("SELECT EXISTS(SELECT 1 FROM state WHERE key = ?1)")?;
    let outbox = data.join("outbox");
    let mut pending = Vec::new();
    collect_pending(&outbox, &outbox, &include, &mut contains, &mut pending)?;
    Ok(pending)
}

fn collect_pending(
    outbox: &Path,
    directory: &Path,
    include: &impl Fn(&str, bool) -> bool,
    contains: &mut rusqlite::Statement<'_>,
    pending: &mut Vec<(String, std::path::PathBuf)>,
) -> Result<()> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if directory == outbox && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().context("invalid outbox object name")?;
        if name.starts_with('.') || name.ends_with(".tmp") {
            continue;
        }
        let path = entry.path();
        let object = entry.file_type()?;
        let key = path
            .strip_prefix(outbox)?
            .to_str()
            .context("invalid outbox object path")?;
        // Skip the other service's subtrees before any file-level receipt queries.
        if object.is_dir() {
            if include(&format!("{key}/"), true) {
                collect_pending(outbox, &path, include, contains, pending)?;
            }
        } else if object.is_file() && include(key, false) {
            let known: bool = contains.query_row([format!("uploaded:{key}")], |row| row.get(0))?;
            if !known {
                pending.push((key.to_owned(), path));
            }
        }
    }
    Ok(())
}

fn upload_priority(key: &str) -> u8 {
    if key.starts_with(checkpoint::PREFIX) {
        5
    } else if key.starts_with(DAILY_REPORT_PREFIX) {
        4
    } else if key.starts_with("manifests/") {
        3
    } else if key.contains("/checks/") || (key.starts_with("static/") && key.contains("/imports/"))
    {
        2
    } else if key.ends_with("metadata.json") {
        1
    } else {
        0
    }
}

/// Fetches a named artifact and checks an application-supplied SHA-256.
pub async fn restore(
    destination: &UploadDestination,
    key: &str,
    expected: &str,
    output: &Path,
) -> Result<()> {
    restore_object(destination.store.as_ref(), key, expected, output).await
}

async fn restore_object(
    store: &dyn ObjectStore,
    key: &str,
    expected: &str,
    output: &Path,
) -> Result<()> {
    let path = ObjectPath::parse(key)?;
    let result = store.get(&path).await?;
    ensure!(
        result.meta.size <= 256 * 1024 * 1024,
        "restore exceeds bounded object size"
    );
    let bytes = result.bytes().await?;
    ensure!(sha256(&bytes) == expected, "restore checksum mismatch");
    raw::durable_write(output, &bytes)
}

pub fn require_store() -> Result<Arc<UploadDestination>> {
    match from_env()? {
        Some(store) => Ok(store),
        None => bail!(
            "set ARCHIVE_S3_BUCKET, ARCHIVE_S3_ENDPOINT, ARCHIVE_S3_REGION, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    const MANIFEST: &str = "manifests/parquet/example.json";

    #[test]
    fn skip_historical_subtrees_only_after_the_verified_boundary() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let data = dir.path();
        let journal = Journal::open(data)?;
        let scan = || pending_uploads(data, &journal, UploadScope::Collector);
        for key in [
            "raw/v1/body",
            "quarantine/v1/bad",
            "manifests/raw/v1/m",
            "manifests/raw/v2/new",
        ] {
            raw::durable_write(&data.join("outbox").join(key), b"fixture")?;
        }
        assert_eq!(scan()?.len(), 4);
        journal.set_state("raw_bundles_after_sequence", "123")?;
        journal.set_state("raw_uploaded_sequence", "122")?;
        assert_eq!(scan()?.len(), 4);
        journal.set_state("raw_uploaded_sequence", "123")?;
        let remaining = scan()?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].0, "manifests/raw/v2/new");
        Ok(())
    }

    #[tokio::test]
    async fn each_uploader_only_visits_its_own_outputs() -> Result<()> {
        let (dest, _) = memory_destination();
        let dir = tempfile::tempdir()?;
        let data = dir.path();
        let journal = Journal::open(data)?;
        let outbox = data.join("outbox");
        for key in [
            "raw/v2/pack",
            "parquet/v1/shard",
            MANIFEST,
            "validation/reports/daily/v1/report.json",
        ] {
            raw::durable_write(&outbox.join(key), b"test")?;
        }
        // Unowned collectors can stage raw data but cannot publish derived files.
        assert_eq!(upload_outbox(data, dest.clone()).await?, 1);
        assert_eq!(
            pending_uploads(data, &journal, UploadScope::Nightly)?.len(),
            3
        );
        assert!(upload_nightly_outbox(data, dest.clone()).await.is_err());
        journal.set_state(verify_raw::nightly::FENCE, "2026-12-16")?;
        assert_eq!(upload_outbox(data, dest.clone()).await?, 0);
        journal.set_state("nightly.scratch", "1")?;
        assert!(upload_outbox(data, dest.clone()).await.is_err());
        assert!(upload_nightly_outbox(data, dest).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn daily_report_waits_for_verified_parquet_and_static_linkage() -> Result<()> {
        use serde_json::json;

        const PARQUET: &str = "manifests/parquet/v1/example.json";
        const STATIC: &str = "manifests/static-linkage/v1/example.json";
        const REFERENCES: &str = "validation/static-linkage/v1/example.jsonl.zst";
        const REPORT: &str = "validation/reports/daily/v1/report.json";
        const WITHOUT_LINKAGE: &str = "validation/reports/daily/v1/without-linkage.json";
        const MISMATCH: &str = "validation/reports/daily/v1/mismatch.json";

        let store = InMemory::new();
        let data = tempfile::tempdir()?;
        let outbox = data.path().join("outbox");
        let parquet = b"{\"files\":[]}";
        let references = b"fixture references";
        let source = json!({
            "agency": "sample",
            "manifest_key": PARQUET,
            "manifest_bytes": parquet.len(),
            "manifest_sha256": sha256(parquet),
        });
        let static_manifest = json!({
            "agency": "sample",
            "manifest_key": STATIC,
            "realtime_manifest_sha256": sha256(parquet),
            "unique_references": 1,
            "files": [{
                "path": REFERENCES,
                "sha256": sha256(references),
                "bytes": references.len(),
            }],
        });
        let report = json!({
            "parquet_sources": [source.clone()],
            "static_linkage": { "sample": static_manifest.clone() }
        });
        raw::durable_write(&outbox.join(REPORT), &serde_json::to_vec(&report)?)?;
        let first = upload_fixture(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(
            first
                .to_string()
                .contains("Parquet manifest has no verified upload receipt")
        );
        assert!(matches!(
            store.head(&ObjectPath::parse(REPORT)?).await,
            Err(object_store::Error::NotFound { .. })
        ));

        raw::durable_write(&outbox.join(PARQUET), parquet)?;
        let second = upload_fixture(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(
            second
                .to_string()
                .contains("static linkage manifest has no verified upload receipt")
        );
        assert!(matches!(
            store.head(&ObjectPath::parse(REPORT)?).await,
            Err(object_store::Error::NotFound { .. })
        ));

        raw::durable_write(&outbox.join(REFERENCES), references)?;
        raw::durable_write(&outbox.join(STATIC), &serde_json::to_vec(&static_manifest)?)?;
        raw::durable_write(
            &outbox.join(WITHOUT_LINKAGE),
            &serde_json::to_vec(&json!({
                "parquet_sources": [source],
                "static_linkage": {"sample": null},
            }))?,
        )?;
        assert_eq!(
            upload_fixture(data.path(), destination("bucket", &store)).await?,
            4
        );
        assert!(store.head(&ObjectPath::parse(REPORT)?).await.is_ok());
        assert!(
            store
                .head(&ObjectPath::parse(WITHOUT_LINKAGE)?)
                .await
                .is_ok()
        );

        let mut mismatch = report;
        mismatch["static_linkage"]["sample"]["unique_references"] = json!(2);
        raw::durable_write(&outbox.join(MISMATCH), &serde_json::to_vec(&mismatch)?)?;
        let error = upload_fixture(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("differs from the verified manifest")
        );
        assert!(matches!(
            store.head(&ObjectPath::parse(MISMATCH)?).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(outbox.join(MISMATCH).is_file());
        Ok(())
    }

    fn destination(bucket: &str, store: &InMemory) -> Arc<UploadDestination> {
        Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: destination_fingerprint(bucket, "https://storage.invalid/", "test")
                .unwrap(),
        })
    }

    fn write_manifest(data: &Path, files: &[(&str, &[u8])]) -> Vec<u8> {
        let files: Vec<_> = files
            .iter()
            .map(|(path, content)| {
                serde_json::json!({
                    "path": path,
                    "sha256": sha256(content)
                })
            })
            .collect();
        let manifest = serde_json::to_vec(&serde_json::json!({ "files": files })).unwrap();
        raw::durable_write(&data.join("outbox").join(MANIFEST), &manifest).unwrap();
        manifest
    }

    async fn assert_no_manifest(store: &InMemory) {
        assert!(matches!(
            store.head(&ObjectPath::from(MANIFEST)).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn manifest_waits_for_missing_files_and_restarts_idempotently() {
        let store = InMemory::new();
        let data = tempfile::tempdir().unwrap();
        let outbox = data.path().join("outbox");
        let first = "parquet/first.parquet";
        let second = "parquet/second.parquet";
        let manifest = write_manifest(data.path(), &[(first, b"first"), (second, b"second")]);
        raw::durable_write(&outbox.join(first), b"first").unwrap();

        let error = upload_fixture(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("dependency not uploaded"));
        assert_no_manifest(&store).await;
        assert!(outbox.join(first).is_file());
        assert!(outbox.join(MANIFEST).is_file());

        raw::durable_write(&outbox.join(second), b"second").unwrap();
        assert_eq!(
            upload_fixture(data.path(), destination("bucket", &store))
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            upload_fixture(data.path(), destination("bucket", &store))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            remote_hash(&store, &ObjectPath::from(MANIFEST))
                .await
                .unwrap()
                .0,
            sha256(&manifest)
        );
    }

    #[tokio::test]
    async fn corrupt_manifest_dependency_keeps_artifacts_and_blocks_publication() {
        let store = InMemory::new();
        let data = tempfile::tempdir().unwrap();
        let outbox = data.path().join("outbox");
        let dependency = "parquet/data.parquet";
        let manifest = write_manifest(data.path(), &[(dependency, b"expected")]);
        raw::durable_write(&outbox.join(dependency), b"corrupt").unwrap();

        let error = upload_fixture(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("manifest dependency hash mismatch")
        );
        assert_no_manifest(&store).await;
        assert_eq!(std::fs::read(outbox.join(dependency)).unwrap(), b"corrupt");
        assert_eq!(std::fs::read(outbox.join(MANIFEST)).unwrap(), manifest);
    }

    #[tokio::test]
    async fn journal_rejects_upload_to_a_changed_destination() {
        let initial_store = InMemory::new();
        let replacement_store = InMemory::new();
        let data = tempfile::tempdir().unwrap();
        let file = data.path().join("outbox").join("raw/object");
        raw::durable_write(&file, b"original").unwrap();

        assert_eq!(
            upload_outbox(data.path(), destination("initial-bucket", &initial_store))
                .await
                .unwrap(),
            1
        );
        let changed = destination("replacement-bucket", &replacement_store);
        let error = upload_outbox(data.path(), changed).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("destination differs"), "{error}");
        assert!(!error.contains("initial-bucket") && !error.contains("replacement-bucket"));
        assert!(matches!(
            replacement_store
                .head(&ObjectPath::from("raw/object"))
                .await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(file.is_file());

        let journal = Journal::open(data.path()).unwrap();
        let binding = journal.get_state(DESTINATION_STATE).unwrap().unwrap();
        assert_eq!(binding.len(), 64);
        assert_eq!(
            binding,
            destination("initial-bucket", &initial_store).fingerprint,
        );
    }

    #[test]
    fn journal_refuses_to_bind_legacy_receipts_to_an_unverified_destination() {
        let data = tempfile::tempdir().unwrap();
        let journal = Journal::open(data.path()).unwrap();
        journal.set_state("uploaded:raw/object", "{}").unwrap();
        let fingerprint =
            destination_fingerprint("bucket", "https://storage.invalid/", "test").unwrap();
        let error = bind_destination(data.path(), &fingerprint).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("receipts without a destination binding")
        );
        assert!(journal.get_state(DESTINATION_STATE).unwrap().is_none());
    }

    #[tokio::test]
    async fn duplicate_upload_is_idempotent_and_conflicts_are_rejected() -> Result<()> {
        let store = InMemory::new();
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("example");
        std::fs::write(&path, b"original")?;
        let newly_uploaded = upload_verified(&store, "raw/example", &path).await?;
        assert!(newly_uploaded.uploaded_at.is_some());
        let reverified = upload_verified(&store, "raw/example", &path).await?;
        assert_eq!(reverified.uploaded_at, None);
        std::fs::write(&path, b"different")?;
        assert!(upload_verified(&store, "raw/example", &path).await.is_err());
        assert_eq!(
            store
                .get(&ObjectPath::from("raw/example"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"original"
        );
        Ok(())
    }

    #[tokio::test]
    async fn multipart_outbox_upload_checks_entire_file_and_retains_conflicting_source()
    -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = InMemory::new();
        let file_key = "raw/multipart";
        let path = directory.path().join("outbox").join(file_key);
        let mut body = vec![21; UPLOAD_PART_BYTES as usize];
        body.extend_from_slice(b"last part");
        raw::durable_write(&path, &body)?;
        let digest = sha256(&body);

        body[UPLOAD_PART_BYTES as usize] ^= 1;
        let remote_key = ObjectPath::parse(file_key)?;
        store.put(&remote_key, body.clone().into()).await?;
        assert!(
            upload_outbox(directory.path(), destination("bucket", &store))
                .await
                .is_err()
        );
        let journal = Journal::open(directory.path())?;
        assert!(receipt(&journal, file_key)?.is_none());
        assert!(path.is_file());

        store.delete(&remote_key).await?;
        assert_eq!(
            upload_outbox(directory.path(), destination("bucket", &store)).await?,
            1
        );
        let uploaded = receipt(&journal, file_key)?.context("missing multipart upload receipt")?;
        assert_eq!(uploaded.bytes, body.len() as u64);
        assert_eq!(uploaded.sha256, digest);
        assert_eq!(
            remote_hash(&store, &remote_key).await?,
            (digest, uploaded.bytes)
        );
        Ok(())
    }

    #[tokio::test]
    async fn multipart_read_failure_leaves_no_partial_object() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = InMemory::new();
        let key = "raw/truncated";
        let path = directory.path().join("truncated");
        let file = std::fs::File::create(&path)?;
        file.set_len(UPLOAD_PART_BYTES)?;
        let mut upload_file = File::open(&path).await?;
        let remote_key = ObjectPath::parse(key)?;
        let expected_size = UPLOAD_PART_BYTES + 1;

        let error = put_file(&store, &remote_key, &mut upload_file, expected_size)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("read local upload part"));
        assert!(matches!(
            store.head(&remote_key).await,
            Err(object_store::Error::NotFound { .. })
        ));

        file.set_len(expected_size)?;
        let uploaded = upload_verified(&store, key, &path).await?;
        assert_eq!(uploaded.bytes, expected_size);
        assert!(uploaded.uploaded_at.is_some());
        Ok(())
    }

    #[test]
    fn legacy_upload_receipt_has_no_put_timestamp() {
        let receipt: UploadReceipt = serde_json::from_value(serde_json::json!({
            "key": "raw/example",
            "sha256": sha256(b"original"),
            "bytes": 8,
            "verified_at": 123,
        }))
        .unwrap();
        assert_eq!(receipt.verified_at, 123);
        assert_eq!(receipt.uploaded_at, None);
    }

    #[test]
    fn uploader_releases_lock_when_a_duplicate_descriptor_is_still_open() -> Result<()> {
        let data = tempfile::tempdir()?;
        let active = lock_uploader(data.path())?;
        let duplicate = active.0.try_clone()?;
        assert!(lock_uploader(data.path()).is_err());
        drop(active);
        let next = lock_uploader(data.path()).context("released uploader lock remains held")?;
        drop(duplicate);
        assert!(lock_uploader(data.path()).is_err());
        drop(next);
        Ok(())
    }
    #[tokio::test]
    async fn corrupt_restore_does_not_publish_a_file() {
        let store = InMemory::new();
        store
            .put(&ObjectPath::from("test"), b"content".to_vec().into())
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("restore");
        assert!(
            restore_object(&store, "test", &sha256(b"other"), &output)
                .await
                .is_err()
        );
        assert!(!output.exists());
    }
}
