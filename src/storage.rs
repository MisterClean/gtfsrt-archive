//! Single-writer S3-compatible upload with SHA-256 read-back verification.
mod audit;
mod cache;

pub use audit::{
    ParquetRestore, RESTORE_AUDIT_STATE, RawRestoreSample, RestoreAudit, audit_remote_restore,
};
pub use cache::{CachePrune, hydrate_for_compaction, prune_local_cache};

use crate::{journal::Journal, model::sha256, raw};
use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use futures_util::StreamExt;
use object_store::{ObjectStore, ObjectStoreExt, aws::AmazonS3Builder, path::Path as ObjectPath};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io::Read, path::Path, sync::Arc};

const DESTINATION_STATE: &str = "upload_destination_sha256_v1";
const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;

pub struct UploadDestination {
    store: Box<dyn ObjectStore>,
    fingerprint: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UploadReceipt {
    pub key: String,
    pub sha256: String,
    pub bytes: u64,
    pub verified_at: i64,
}

pub fn from_env() -> Result<Option<Arc<UploadDestination>>> {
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
        .with_access_key_id(
            std::env::var("AWS_ACCESS_KEY_ID").context("AWS_ACCESS_KEY_ID required")?,
        )
        .with_secret_access_key(
            std::env::var("AWS_SECRET_ACCESS_KEY").context("AWS_SECRET_ACCESS_KEY required")?,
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
    bytes: Vec<u8>,
) -> Result<UploadReceipt> {
    let path = ObjectPath::parse(key)?;
    let expected = sha256(&bytes);
    let size = bytes.len() as u64;
    match store.head(&path).await {
        Ok(_) => {}
        Err(object_store::Error::NotFound { .. }) => {
            store
                .put(&path, bytes.into())
                .await
                .context("upload object")?;
        }
        Err(error) => return Err(error.into()),
    }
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
    })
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

fn lock_uploader(data: &Path) -> Result<std::fs::File> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(data.join("uploader.lock"))?;
    lock.try_lock_exclusive()
        .context("another uploader is already running")?;
    Ok(lock)
}

fn check_manifest_dependencies(
    journal: &Journal,
    bytes: &[u8],
    object_key: &str,
) -> Result<Option<i64>> {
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
    if object_key.starts_with("manifests/raw/") {
        return Ok(Some(
            serde_json::from_value::<raw::RawManifest>(value)?.last_sequence,
        ));
    }
    Ok(None)
}

pub async fn upload_outbox(data_dir: &Path, destination: Arc<UploadDestination>) -> Result<usize> {
    let data = data_dir.to_path_buf();
    let fingerprint = destination.fingerprint.clone();
    let (lock, mut files) = tokio::task::spawn_blocking(move || -> Result<_> {
        let lock = lock_uploader(&data)?;
        bind_destination(&data, &fingerprint)?;
        Ok((lock, raw::list_files(&data.join("outbox"))?))
    })
    .await??;
    let outbox = data_dir.join("outbox");
    // Capture the directory listing once: manifests discovered after this scan
    // wait for the next upload pass and cannot race ahead of their dependencies.
    files.sort_by_key(|p| {
        let key = p.strip_prefix(&outbox).unwrap_or(p).to_string_lossy();
        let priority = if key.starts_with("manifests/") {
            3
        } else if key.contains("/checks/") {
            2
        } else if key.ends_with("metadata.json") {
            1
        } else {
            0
        };
        (priority, p.clone())
    });
    let mut count = 0;
    for path in files {
        let key = path
            .strip_prefix(&outbox)?
            .to_string_lossy()
            .replace('\\', "/");
        let data = data_dir.to_path_buf();
        let lookup = key.clone();
        let done =
            tokio::task::spawn_blocking(move || receipt(&Journal::open(&data)?, &lookup)).await??;
        if done.is_some() {
            continue;
        }
        let input = path.clone();
        let bytes = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            ensure!(
                input.metadata()?.len() <= 256 * 1024 * 1024,
                "artifact too large for bounded uploader"
            );
            Ok(std::fs::read(input)?)
        })
        .await??;
        let raw_sequence = if key.starts_with("manifests/")
            || (key.starts_with("static/") && key.ends_with(".json"))
        {
            let data = data_dir.to_path_buf();
            let content = bytes.clone();
            let object_key = key.clone();
            tokio::task::spawn_blocking(move || {
                check_manifest_dependencies(&Journal::open(&data)?, &content, &object_key)
            })
            .await??
        } else {
            None
        };
        let uploaded = upload_verified(destination.store.as_ref(), &key, bytes).await?;
        let data = data_dir.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let journal = Journal::open(&data)?;
            if let Some(sequence) = raw_sequence {
                let previous = journal
                    .get_state("raw_uploaded_sequence")?
                    .map(|value| value.parse::<i64>())
                    .transpose()?
                    .unwrap_or(0);
                if sequence > previous {
                    journal.set_state("raw_uploaded_sequence", &sequence.to_string())?;
                }
            }
            journal.set_state(
                &format!("uploaded:{}", uploaded.key),
                &serde_json::to_string(&uploaded)?,
            )?;
            Ok(())
        })
        .await??;
        count += 1;
    }
    drop(lock);
    Ok(count)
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

pub fn retention_report(data_dir: &Path) -> Result<serde_json::Value> {
    let files = raw::list_files(&data_dir.join("outbox"))?;
    Ok(
        serde_json::json!({"deletion_enabled":false,"reason":"Remote raw deletion is deliberately fail-closed until the seven-day validation and restore gate is signed off.","local_artifact_count":files.len(),"required_gates":["committed Parquet coverage for every capture","exact snapshot reconstruction including unknown fields","remote sample restore","30-day minimum age","separate scoped deletion credentials"]}),
    )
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

        let error = upload_outbox(data.path(), destination("bucket", &store))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("dependency not uploaded"));
        assert_no_manifest(&store).await;
        assert!(outbox.join(first).is_file());
        assert!(outbox.join(MANIFEST).is_file());

        raw::durable_write(&outbox.join(second), b"second").unwrap();
        assert_eq!(
            upload_outbox(data.path(), destination("bucket", &store))
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            upload_outbox(data.path(), destination("bucket", &store))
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

        let error = upload_outbox(data.path(), destination("bucket", &store))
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
        let error = upload_outbox(data.path(), changed)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("destination differs"));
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
    async fn duplicate_upload_is_idempotent_and_conflicts_are_rejected() {
        let store = InMemory::new();
        upload_verified(&store, "raw/example", b"original".to_vec())
            .await
            .unwrap();
        upload_verified(&store, "raw/example", b"original".to_vec())
            .await
            .unwrap();
        assert!(
            upload_verified(&store, "raw/example", b"different".to_vec())
                .await
                .is_err()
        );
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
