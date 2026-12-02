use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::config::{AgencyConfig, Config, StaticBackfill, validate_static_archive_url};
use crate::model::sha256;

use super::{AgencyPaths, STATIC_SCHEMA_VERSION, Version, inspect_zip, write_json};

#[derive(Debug, Serialize)]
pub struct StaticImport {
    pub version_sha256: String,
    pub archived: bool,
    pub receipt_key: String,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ImportReceipt {
    schema_version: u32,
    schedule_url: String,
    archive_url: String,
    pub(crate) retrieved_at: DateTime<Utc>,
    version_sha256: String,
    version_zip_key: String,
    version_metadata_key: String,
}

impl ImportReceipt {
    fn new(
        agency: &AgencyConfig,
        archive_url: &str,
        retrieved_at: DateTime<Utc>,
        sha256: String,
    ) -> Self {
        let prefix = format!("static/{}/versions/{sha256}", agency.id);
        Self {
            schema_version: STATIC_SCHEMA_VERSION,
            schedule_url: agency.static_gtfs.url.clone(),
            archive_url: archive_url.to_owned(),
            retrieved_at,
            version_sha256: sha256,
            version_zip_key: format!("{prefix}/feed.zip"),
            version_metadata_key: format!("{prefix}/metadata.json"),
        }
    }

    fn filename(&self) -> Result<String> {
        let id = sha256(&serde_json::to_vec(self)?);
        Ok(format!("{id}.json"))
    }

    fn local_path(&self, paths: &AgencyPaths) -> Result<PathBuf> {
        Ok(paths
            .version_dir(&self.version_sha256)
            .join("imports")
            .join(self.filename()?))
    }

    fn key(&self) -> Result<String> {
        let prefix = self
            .version_metadata_key
            .strip_suffix("/metadata.json")
            .context("historical static receipt has an invalid version path")?;
        Ok(format!("{prefix}/imports/{}", self.filename()?))
    }

    pub(crate) fn validate(
        &self,
        key: &str,
        version_key: &str,
        zip_key: &str,
        schedule_url: &str,
        sha256: &str,
    ) -> Result<()> {
        ensure!(
            self.schema_version == STATIC_SCHEMA_VERSION
                && self.version_metadata_key == version_key
                && self.version_zip_key == zip_key
                && self.schedule_url == schedule_url
                && self.version_sha256 == sha256
                && self.key()? == key,
            "historical static receipt conflicts with its archived ZIP"
        );
        Ok(())
    }
}

/// Stage a historical static ZIP and its provenance for the archive uploader.
/// The publisher's current ZIP and conditional request state are independent.
pub fn import_static(
    config: &Config,
    data_dir: &Path,
    agency_id: &str,
    archive_url: &str,
    retrieved_at: DateTime<Utc>,
    input: &Path,
    expected_sha256: Option<&str>,
) -> Result<StaticImport> {
    let agency = config
        .active_agencies()
        .find(|agency| agency.id == agency_id && agency.static_gtfs.enabled)
        .with_context(|| format!("static source {agency_id} is disabled or unconfigured"))?;
    let source = &agency.static_gtfs;
    validate_static_archive_url(archive_url)?;
    ensure!(
        retrieved_at <= Utc::now(),
        "historical static retrieval time cannot be in the future"
    );
    let paths = AgencyPaths::prepare(data_dir, agency_id)?
        .with_context(|| format!("static source {agency_id} is busy; retry the import"))?;
    fs::create_dir(&paths.staging)?;
    let result = (|| {
        let zip = paths.staging.join("feed.zip");
        let (bytes, hash) = stage_zip(input, &zip, source.max_download_bytes)?;
        if let Some(expected) = expected_sha256 {
            ensure!(hash == expected, "historical static ZIP SHA-256 mismatch");
        }
        let receipt = ImportReceipt::new(agency, archive_url, retrieved_at, hash);
        commit_import(&paths, agency, &config.version, receipt, Some(bytes))
    })();
    if paths.staging.exists() {
        fs::remove_dir_all(&paths.staging).context("clean up historical static staging")?;
    }
    result
}

fn commit_import(
    paths: &AgencyPaths,
    agency: &AgencyConfig,
    config_version: &str,
    receipt: ImportReceipt,
    downloaded_bytes: Option<u64>,
) -> Result<StaticImport> {
    let archived = !paths.version_is_published(&receipt.version_sha256)?;
    if archived {
        let bytes = downloaded_bytes.context("historical static ZIP is missing")?;
        let schedule = inspect_zip(
            &paths.staging.join("feed.zip"),
            agency.static_gtfs.max_expanded_bytes,
        )
        .context("validate historical static ZIP")?;
        paths.publish_version(&Version {
            schema_version: STATIC_SCHEMA_VERSION,
            collector_version: env!("CARGO_PKG_VERSION"),
            config_version,
            agency_id: &agency.id,
            source_url: &receipt.schedule_url,
            retrieved_at: receipt.retrieved_at,
            sha256: &receipt.version_sha256,
            bytes,
            zip_key: receipt.version_zip_key.clone(),
            schedule,
        })?;
    }
    write_json(&receipt.local_path(paths)?, &receipt)?;
    Ok(StaticImport {
        receipt_key: receipt.key()?,
        version_sha256: receipt.version_sha256,
        archived,
    })
}

pub(super) async fn check_backfill(
    agency: &AgencyConfig,
    config_version: &str,
    paths: &Arc<AgencyPaths>,
    client: &Client,
) -> bool {
    let mut imported = false;
    for snapshot in &agency.static_gtfs.backfill {
        match fetch_backfill(agency, config_version, paths, client, snapshot).await {
            Ok(Some(result)) => {
                imported = true;
                tracing::info!(agency = %agency.id, sha256 = %result.version_sha256, "historical static schedule queued");
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(agency = %agency.id, url = %snapshot.url, error = %format!("{error:#}"), "historical static schedule import failed");
            }
        }
    }
    imported
}

async fn fetch_backfill(
    agency: &AgencyConfig,
    config_version: &str,
    paths: &Arc<AgencyPaths>,
    client: &Client,
    snapshot: &StaticBackfill,
) -> Result<Option<StaticImport>> {
    let receipt = ImportReceipt::new(
        agency,
        &snapshot.url,
        snapshot.retrieved_at,
        snapshot.sha256.clone(),
    );
    // The immutable, atomically written outbox receipt is also the restart marker.
    if tokio::fs::try_exists(receipt.local_path(paths)?).await? {
        return Ok(None);
    }
    ensure!(
        snapshot.retrieved_at <= Utc::now(),
        "historical static retrieval time cannot be in the future"
    );
    let bytes = if paths.version_is_published(&snapshot.sha256)? {
        None
    } else {
        tokio::fs::create_dir(&paths.staging).await?;
        match download_backfill(
            client,
            snapshot,
            paths,
            agency.static_gtfs.max_download_bytes,
        )
        .await
        {
            Ok(bytes) => Some(bytes),
            Err(error) => {
                clean_staging(paths).await?;
                return Err(error);
            }
        }
    };
    let result = tokio::task::spawn_blocking({
        let paths = Arc::clone(paths);
        let agency = agency.clone();
        let config_version = config_version.to_owned();
        move || commit_import(&paths, &agency, &config_version, receipt, bytes)
    })
    .await;
    clean_staging(paths).await?;
    Ok(Some(result??))
}

async fn clean_staging(paths: &AgencyPaths) -> Result<()> {
    match tokio::fs::remove_dir_all(&paths.staging).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("clean up historical static staging"),
    }
}

async fn download_backfill(
    client: &Client,
    snapshot: &StaticBackfill,
    paths: &AgencyPaths,
    limit: u64,
) -> Result<u64> {
    let mut response = client.get(&snapshot.url).send().await?;
    ensure!(
        response.status() == StatusCode::OK,
        "historical static server returned {}",
        response.status()
    );
    ensure!(
        response.content_length().is_none_or(|bytes| bytes <= limit),
        "historical static ZIP exceeds download limit"
    );
    let mut output = tokio::fs::File::create_new(paths.staging.join("feed.zip")).await?;
    let mut digest = Sha256::new();
    let mut bytes = 0;
    while let Some(chunk) = response.chunk().await? {
        bytes += chunk.len() as u64;
        ensure!(
            bytes <= limit,
            "historical static ZIP exceeds download limit"
        );
        output.write_all(&chunk).await?;
        digest.update(&chunk);
    }
    ensure!(
        hex::encode(digest.finalize()) == snapshot.sha256,
        "historical static ZIP SHA-256 mismatch"
    );
    output.sync_all().await?;
    Ok(bytes)
}

fn stage_zip(input: &Path, output: &Path, limit: u64) -> Result<(u64, String)> {
    ensure!(input.metadata()?.is_file(), "static input must be a file");
    let mut input = BufReader::new(File::open(input)?).take(limit + 1);
    let mut output = File::create_new(output)?;
    let mut digest = Sha256::new();
    let mut bytes = 0;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = input.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        bytes += count as u64;
        ensure!(
            bytes <= limit,
            "historical static ZIP exceeds download limit"
        );
        output.write_all(&buffer[..count])?;
        digest.update(&buffer[..count]);
    }
    output.sync_all()?;
    Ok((bytes, hex::encode(digest.finalize())))
}
