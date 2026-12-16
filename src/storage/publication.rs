//! Publish compatible query files after their immutable dependencies are verified.
//!
//! Canonical Parquet names are convenient aliases, not a multi-object transaction.
//! Readers requiring a pinned generation use the agency/day commit's immutable paths.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use chrono::{NaiveDate, Utc};
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, path::Path as ObjectPath};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::archive;
use crate::compat::{self, CompatManifest};
use crate::config::Config;
use crate::journal::Journal;
use crate::model::sha256;
use crate::raw;

use super::{UploadDestination, bind_destination, lock_uploader, receipt, remote_hash};

const JOB_PREFIX: &str = "compat_export:";
const PUBLISHED_PREFIX: &str = "compat_published:";
const FORMAT: &str = "jarvus-projection-v1";
const MAX_COPY_BYTES: u64 = 5_000_000_000;

#[derive(Deserialize, Serialize)]
struct ExportJob {
    signature: String,
    manifest_key: String,
}

struct Source {
    path: PathBuf,
    generation: String,
    last_sequence: i64,
    hash: String,
}

struct PublishedDay {
    generation: String,
    sources: Vec<compat::CompatSource>,
    cleanup_key: String,
}

impl From<CompatManifest> for PublishedDay {
    fn from(manifest: CompatManifest) -> Self {
        Self {
            generation: manifest.generation,
            sources: manifest.sources,
            cleanup_key: format!("compat_cleaned:{}:{}", manifest.agency, manifest.date),
        }
    }
}

/// Old local preparations used compact JSON while fixture exports used pretty
/// JSON. Only an uncommitted local metadata replica may be normalized. Remote
/// objects and existing checksum receipts are never rewritten by this repair.
fn normalize_unuploaded_manifest(data: &Path, key: &str) -> Result<bool> {
    let path = data.join("outbox").join(key);
    ensure!(
        fs::metadata(&path)?.len() <= super::MAX_MANIFEST_BYTES,
        "compatible manifest exceeds size limit"
    );
    let bytes = fs::read(&path)?;
    let manifest: CompatManifest = serde_json::from_slice(&bytes)?;
    let canonical = manifest.to_bytes()?;
    if bytes == canonical {
        return Ok(false);
    }
    // A scan of canonical, immutable manifests must not contend with raw
    // uploads. Serialize actual repairs and recheck the file under the lock.
    let _lock = lock_uploader(data)?;
    ensure!(
        fs::read(&path)? == bytes,
        "compatible manifest changed before repair"
    );
    if let Some(verified) = receipt(&Journal::open(data)?, key)? {
        ensure!(
            verified.sha256 == sha256(&bytes) && verified.bytes == bytes.len() as u64,
            "cannot normalize a compatible manifest that differs from its committed upload receipt"
        );
        return Ok(false);
    }
    let parent = path
        .parent()
        .context("compatible manifest parent missing")?;
    let temporary = parent.join(format!(".compat-manifest-{}.tmp", uuid::Uuid::new_v4()));
    raw::durable_write(&temporary, &canonical)?;
    fs::rename(&temporary, &path)?;
    crate::journal::sync_directory(parent)?;
    Ok(true)
}

struct SourceStage(PathBuf);

impl SourceStage {
    fn new(data: &Path) -> Result<Self> {
        let root = data.join(".compat-restore");
        match fs::remove_dir_all(&root) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir_all(&root)?;
        Ok(Self(root))
    }

    fn check_space(&self, bytes: u64) -> Result<()> {
        #[cfg(not(test))]
        let reserve = (u128::from(fs2::total_space(&self.0)?) * 15).div_ceil(100) as u64;
        #[cfg(test)]
        let reserve = 0_u64;
        ensure!(
            fs2::available_space(&self.0)? >= reserve.saturating_add(bytes),
            "disk pressure: compatible restore preserves the 15% volume reserve"
        );
        Ok(())
    }

    async fn input(
        &self,
        data: &Path,
        source: &Source,
        destination: Option<&UploadDestination>,
    ) -> Result<PathBuf> {
        let outbox = data.join("outbox");
        let target = self.0.join(source.path.strip_prefix(&outbox)?);
        fs::create_dir_all(target.parent().context("source manifest parent missing")?)?;
        fs::copy(&source.path, &target)?;
        ensure!(
            archive::hash_file(&target)?.1 == source.hash,
            "staged source manifest differs from the export signature"
        );
        let manifest = archive::read_manifest_metadata(&target)?;
        let journal = Journal::open(data)?;
        for file in manifest
            .files
            .iter()
            .filter(|file| matches!(file.table.as_str(), "captures" | "snapshot_bodies"))
        {
            let path = self.0.join(&file.path);
            fs::create_dir_all(path.parent().context("source shard parent missing")?)?;
            let original = outbox.join(&file.path);
            if original.is_file() {
                fs::hard_link(original, path)?;
                continue;
            }
            let destination =
                destination.context("B2 is required to project an evicted source day")?;
            let verified =
                receipt(&journal, &file.path)?.context("source has no verified upload receipt")?;
            ensure!(
                verified.sha256 == file.sha256 && verified.bytes == file.bytes,
                "source receipt mismatch"
            );
            self.check_space(file.bytes)?;
            let object = destination
                .store
                .get(&ObjectPath::parse(&file.path)?)
                .await?;
            ensure!(object.meta.size == file.bytes, "source shard size mismatch");
            let mut stream = object.into_stream();
            let mut output = tokio::fs::File::create(path).await?;
            let mut hash = Sha256::new();
            let mut bytes = 0_u64;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                bytes = bytes
                    .checked_add(chunk.len() as u64)
                    .context("source length overflow")?;
                ensure!(bytes <= file.bytes, "source shard exceeds committed size");
                self.check_space(chunk.len() as u64)?;
                output.write_all(&chunk).await?;
                hash.update(&chunk);
            }
            output.sync_all().await?;
            ensure!(
                bytes == file.bytes && hex::encode(hash.finalize()) == file.sha256,
                "source shard checksum mismatch"
            );
        }
        Ok(target)
    }
}

impl Drop for SourceStage {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, "could not remove compatible restore staging");
        }
    }
}

fn readonly(data: &Path) -> Result<rusqlite::Connection> {
    let db = rusqlite::Connection::open_with_flags(
        data.join("archive.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(db)
}

fn visit_state(
    data: &Path,
    prefix: &str,
    mut visit: impl FnMut(&str, &str) -> Result<()>,
) -> Result<()> {
    let db = readonly(data)?;
    let mut statement = db.prepare("SELECT key,value FROM state WHERE key GLOB ?1 ORDER BY key")?;
    let mut rows = statement.query([format!("{prefix}*")])?;
    while let Some(row) = rows.next()? {
        visit(row.get_ref(0)?.as_str()?, row.get_ref(1)?.as_str()?)?;
    }
    Ok(())
}

fn latest_sources(data: &Path) -> Result<BTreeMap<(String, NaiveDate), Source>> {
    let mut result: BTreeMap<(String, NaiveDate), Source> = BTreeMap::new();
    for path in raw::list_files(&data.join("outbox/manifests/parquet/v1"))? {
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let manifest = archive::read_manifest_metadata(&path)?;
        let key = (manifest.agency.clone(), manifest.date);
        if result
            .get(&key)
            .is_some_and(|old| old.last_sequence >= manifest.last_sequence)
        {
            continue;
        }
        let (_, hash) = archive::hash_file(&path)?;
        result.insert(
            key,
            Source {
                path,
                generation: manifest.generation,
                last_sequence: manifest.last_sequence,
                hash,
            },
        );
    }
    Ok(result)
}

pub(super) fn config_signature(config: &Config, agency_id: Option<&str>) -> Result<String> {
    let feeds: Vec<_> = config
        .agencies
        .iter()
        .filter(|agency| agency_id.is_none_or(|id| agency.id == id))
        .flat_map(|agency| {
            agency.feeds.iter().map(move |feed| {
                serde_json::json!({
                    "agency": agency.id, "agency_name": agency.name,
                    "id": feed.id, "url": feed.url, "kind": format!("{:?}", feed.kind),
                    "interval": feed.interval_seconds, "schedule": agency.static_gtfs.url,
                })
            })
        })
        .collect();
    Ok(sha256(&serde_json::to_vec(&(FORMAT, feeds))?))
}

/// Enable the retention gate before any maintenance can remove source material.
pub fn enable_compatibility(data: &Path, config: &Config) -> Result<()> {
    let journal = Journal::open(data)?;
    if journal.get_state("compat_enabled")?.as_deref() != Some("1") {
        journal.set_state("compat_enabled", "1")?;
    }
    // A feed ID identifies a stable source URL. Authentication belongs in headers.
    // Reusing an ID for another URL would silently relabel historical captures.
    for agency in &config.agencies {
        for feed in &agency.feeds {
            let key = format!("compat_source_identity:{}", feed.id);
            let identity = serde_json::to_string(&(&feed.url, format!("{:?}", feed.kind)))?;
            if let Some(previous) = journal.get_state(&key)? {
                ensure!(
                    previous == identity,
                    "feed {} changed URL or type; assign a new feed ID to preserve historical provenance",
                    feed.id
                );
            } else {
                journal.set_state(&key, &identity)?;
            }
        }
    }
    Ok(())
}

/// Prepare at most one agency/fetch-day per pass, without blocking live collection.
/// The caller must serialize this with compaction and local cache eviction.
pub async fn prepare_compatibility(
    data: &Path,
    config: &Config,
    destination: Option<&UploadDestination>,
) -> Result<bool> {
    prepare_compatibility_before(data, config, destination, Utc::now().date_naive()).await
}

/// Prepare one eligible UTC fetch day. A day becomes eligible together with
/// its scheduled-day source so the previous day's spillover cannot publish alone.
pub async fn prepare_compatibility_before(
    data: &Path,
    config: &Config,
    destination: Option<&UploadDestination>,
    compact_before: NaiveDate,
) -> Result<bool> {
    prepare_between(data, config, destination, NaiveDate::MIN, compact_before).await
}

pub(super) async fn prepare_between(
    data: &Path,
    config: &Config,
    destination: Option<&UploadDestination>,
    from: NaiveDate,
    compact_before: NaiveDate,
) -> Result<bool> {
    enable_compatibility(data, config)?;
    let sources = latest_sources(data)?;
    let mut targets = BTreeSet::new();
    for (agency, date) in sources.keys() {
        if !config
            .agencies
            .iter()
            .any(|configured| configured.id == *agency)
        {
            continue;
        }
        if *date < compact_before {
            targets.insert((agency.clone(), *date));
        }
        if let Some(next) = date.succ_opt().filter(|next| *next < compact_before) {
            targets.insert((agency.clone(), next));
        }
    }
    let mut last_error = None;
    for (agency, date) in targets {
        if crate::poll_pressure::active(data) {
            return Ok(false);
        }
        if date < from {
            continue;
        }
        let result: Result<bool> = async {
        let journal = Journal::open(data)?;
        let configuration = config_signature(config, Some(&agency))?;
        let previous = date.pred_opt().context("fetch date underflow")?;
        let inputs: Vec<_> = [previous, date]
            .into_iter()
            .filter_map(|day| sources.get(&(agency.clone(), day)))
            .collect();
        let signature = sha256(&serde_json::to_vec(&(
            &configuration,
            date,
            inputs.iter().map(|input| &input.hash).collect::<Vec<_>>(),
        ))?);
        let state_key = format!("{JOB_PREFIX}{agency}:{date}");
        if let Some(value) = journal.get_state(&state_key)? {
            let job: ExportJob = serde_json::from_str(&value)?;
            if job.signature == signature && data.join("outbox").join(&job.manifest_key).is_file() {
                if normalize_unuploaded_manifest(data, &job.manifest_key)? {
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        let stage = SourceStage::new(data)?;
        let mut paths = Vec::new();
        for source in &inputs {
            paths.push(stage.input(data, source, destination).await?);
        }
        let outbox = data.join("outbox");
        let export_config = config.clone();
        let export_agency = agency.clone();
        let exported = tokio::task::spawn_blocking(move || {
            let _stage = stage;
            compat::export_manifests(&paths, &export_config, &outbox, date, &export_agency)
        }).await?;
        let manifest = exported?;
        let key = format!("manifests/compat/v1/agency={agency}/date={date}/{}.json", manifest.generation);
        let path = data.join("outbox").join(&key);
        if path.is_file() {
            let existing: CompatManifest = serde_json::from_slice(&fs::read(&path)?)?;
            ensure!(existing == manifest, "existing compatible manifest has different semantic content");
            normalize_unuploaded_manifest(data, &key)?;
        } else {
            raw::durable_write(&path, &manifest.to_bytes()?)?;
        }
        journal.set_state(&state_key, &serde_json::to_string(&ExportJob { signature, manifest_key: key })?)?;
        tracing::info!(%agency, %date, files = manifest.files.len(), "compatible Parquet prepared");
        Ok(true)
        }.await;
        match result {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(error) => {
                tracing::error!(%agency, %date, error=%format!("{error:#}"), "compatible export failed; retaining sources and continuing other agencies");
                last_error = Some(error);
            }
        }
    }
    if let Some(error) = last_error {
        return Err(error);
    }
    Ok(false)
}

pub(super) async fn replace_bytes(
    destination: &UploadDestination,
    key: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let expected = sha256(&bytes);
    let size = bytes.len() as u64;
    let path = ObjectPath::parse(key)?;
    match remote_hash(destination.store.as_ref(), &path).await {
        Ok((hash, len)) if hash == expected && len == size => return Ok(()),
        Ok(_) => {}
        Err(error)
            if error
                .downcast_ref::<object_store::Error>()
                .is_some_and(|error| matches!(error, object_store::Error::NotFound { .. })) => {}
        Err(error) => return Err(error),
    }
    destination.store.put(&path, bytes.into()).await?;
    let (hash, len) = remote_hash(destination.store.as_ref(), &path).await?;
    ensure!(
        hash == expected && len == size,
        "published object failed read-back verification: {key}"
    );
    Ok(())
}

async fn canonical_copy(destination: &UploadDestination, file: &compat::CompatFile) -> Result<()> {
    ensure!(
        file.bytes <= MAX_COPY_BYTES,
        "compatible file exceeds single-copy limit; retain immutable generation and split the source feed"
    );
    ensure!(
        file.path.starts_with("compat/v1/generations/")
            && file.canonical_key.starts_with("compat/v1/"),
        "invalid compatibility namespace"
    );
    let canonical = ObjectPath::parse(&file.canonical_key)?;
    destination
        .store
        .copy(&ObjectPath::parse(&file.path)?, &canonical)
        .await?;
    let (hash, bytes) = remote_hash(destination.store.as_ref(), &canonical).await?;
    ensure!(
        hash == file.sha256 && bytes == file.bytes,
        "canonical Parquet failed read-back verification"
    );
    Ok(())
}

fn add_to_inventory(
    entries: &mut BTreeMap<String, serde_json::Value>,
    manifest: &CompatManifest,
) -> Result<()> {
    for feed in &manifest.feeds {
        let files: Vec<_> = manifest
            .files
            .iter()
            .filter(|file| file.feed_id == feed.feed_id && file.table == feed.feed_type)
            .collect();
        if files.is_empty() {
            continue;
        }
        let entry = entries.entry(feed.url.clone()).or_insert_with(|| {
            serde_json::json!({
                "url": feed.url, "base64url": feed.base64url,
                "agency_id": feed.agency_id, "agency_name": feed.agency_name,
                "system_id": feed.system_id, "system_name": feed.system_name,
                "feed_type": feed.feed_type, "date_min": manifest.date,
                "date_max": manifest.date, "total_records": 0_u64, "total_bytes": 0_u64,
            })
        });
        let day = manifest.date.to_string();
        for field in ["date_min", "date_max"] {
            let old = entry[field].as_str().context("invalid inventory date")?;
            if (field == "date_min" && day.as_str() < old)
                || (field == "date_max" && day.as_str() > old)
            {
                entry[field] = day.clone().into();
            }
        }
        for (field, amount) in [
            (
                "total_records",
                files.iter().map(|file| file.rows).sum::<u64>(),
            ),
            (
                "total_bytes",
                files.iter().map(|file| file.bytes).sum::<u64>(),
            ),
        ] {
            let total = entry[field]
                .as_u64()
                .context("invalid inventory count")?
                .checked_add(amount)
                .context("inventory count overflow")?;
            entry[field] = total.into();
        }
    }
    Ok(())
}

fn read_inventory(
    data: &Path,
    config: &Config,
    candidate: Option<(&str, &str)>,
) -> Result<Vec<serde_json::Value>> {
    let db = readonly(data)?;
    // Fold in the candidate in the original commit-key order. Its journal state
    // can advance only after the replacement inventory is verified remotely.
    let mut query = db.prepare(
        "SELECT key,value FROM state WHERE key GLOB ?1 AND key != ?2
         UNION ALL SELECT ?2,?3 WHERE ?3 IS NOT NULL ORDER BY 1",
    )?;
    let (key, value) = candidate.map_or(("", None), |(key, value)| (key, Some(value)));
    let mut rows = query.query([
        Some(format!("{PUBLISHED_PREFIX}*").as_str()),
        Some(key),
        value,
    ])?;
    let mut entries = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let manifest: CompatManifest = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
        if config
            .agencies
            .iter()
            .any(|agency| agency.id == manifest.agency)
        {
            add_to_inventory(&mut entries, &manifest)?;
        }
    }
    Ok(entries.into_values().collect())
}

fn published_manifest(journal: &Journal, key: &str) -> Result<CompatManifest> {
    let value = journal
        .get_state(key)?
        .context("published generation missing")?;
    Ok(serde_json::from_str(&value)?)
}

/// Copy verified immutable files to familiar upstream names, then commit discovery.
/// A failed publish retains all inputs and is safe to retry after a restart.
pub async fn publish_compatibility(
    data: &Path,
    config: &Config,
    destination: Arc<UploadDestination>,
) -> Result<usize> {
    let _lock = lock_uploader(data)?;
    enable_compatibility(data, config)?;
    bind_destination(data, &destination.fingerprint)?;
    let journal = Journal::open(data)?;
    ensure!(
        journal
            .get_state(super::verify_raw::nightly::FENCE)?
            .is_none(),
        "collector is fenced from publication"
    );
    let catalog_signature = config_signature(config, None)?;
    if journal.get_state("compat_catalog_signature")?.as_deref() != Some(catalog_signature.as_str())
    {
        let path = data.join(".compat-feeds.parquet");
        compat::write_feed_catalog(config, &path)?;
        replace_bytes(&destination, "compat/v1/feeds.parquet", fs::read(&path)?).await?;
        fs::remove_file(path)?;
        let inventory = read_inventory(data, config, None)?;
        replace_bytes(
            &destination,
            "compat/v1/inventory.json",
            serde_json::to_vec(&inventory)?,
        )
        .await?;
        journal.set_state("compat_catalog_signature", &catalog_signature)?;
    }
    let mut published = BTreeMap::new();
    visit_state(data, PUBLISHED_PREFIX, |key, value| {
        let manifest = serde_json::from_str::<CompatManifest>(value)?;
        published.insert(key.to_owned(), PublishedDay::from(manifest));
        Ok(())
    })?;
    let mut count = 0;
    let sources = latest_sources(data)?;
    let mut last_error = None;
    let mut jobs = Vec::new();
    visit_state(data, JOB_PREFIX, |key, value| {
        let (agency, _) = key[JOB_PREFIX.len()..]
            .split_once(':')
            .context("invalid compatibility job key")?;
        if config
            .agencies
            .iter()
            .any(|configured| configured.id == agency)
        {
            jobs.push(value.to_owned());
        }
        Ok(())
    })?;
    for value in jobs {
        let result: Result<bool> = async {
            let job: ExportJob = serde_json::from_str(&value)?;
            let path = data.join("outbox").join(&job.manifest_key);
            let bytes = fs::read(&path)?;
            let manifest: CompatManifest = serde_json::from_slice(&bytes)?;
            let key = format!("{PUBLISHED_PREFIX}{}:{}", manifest.agency, manifest.date);
            if published
                .get(&key)
                .is_some_and(|old| old.generation == manifest.generation)
            {
                return Ok(false);
            }
            if !super::checks_match(
                &journal,
                std::iter::once((
                    job.manifest_key.as_str(),
                    bytes.len() as u64,
                    sha256(&bytes).as_str(),
                )),
            )? {
                return Ok(false);
            }
            let ready = super::checks_match(
                &journal,
                manifest
                    .files
                    .iter()
                    .map(|file| (file.path.as_str(), file.bytes, file.sha256.as_str())),
            )?;
            if !ready {
                return Ok(false);
            }
            let previous_day = manifest.date.pred_opt().context("fetch date underflow")?;
            let required: Vec<_> = [previous_day, manifest.date]
                .into_iter()
                .filter_map(|date| {
                    let source = sources.get(&(manifest.agency.clone(), date))?;
                    Some(compat::CompatSource {
                        date,
                        generation: source.generation.clone(),
                        last_sequence: source.last_sequence,
                    })
                })
                .collect();
            if required.is_empty() || manifest.sources != required {
                return Ok(false);
            }
            let mut source_ready = true;
            for source in &manifest.sources {
                let Some(current) = sources.get(&(manifest.agency.clone(), source.date)) else {
                    source_ready = false;
                    break;
                };
                if current.generation != source.generation
                    || current.last_sequence != source.last_sequence
                {
                    source_ready = false;
                    break;
                }
                let source_key = current
                    .path
                    .strip_prefix(data.join("outbox"))?
                    .to_str()
                    .context("invalid source path")?;
                source_ready &= super::checks_match(
                    &journal,
                    std::iter::once((
                        source_key,
                        fs::metadata(&current.path)?.len(),
                        current.hash.as_str(),
                    )),
                )?;
            }
            if !source_ready {
                return Ok(false);
            }
            for file in &manifest.files {
                canonical_copy(&destination, file).await?;
            }
            if published.contains_key(&key) {
                let old = published_manifest(&journal, &key)?;
                for old_file in &old.files {
                    if manifest
                        .files
                        .iter()
                        .any(|file| file.canonical_key == old_file.canonical_key)
                    {
                        continue;
                    }
                    ensure!(
                        old_file.canonical_key.starts_with(&format!(
                            "compat/v1/{}/date={}/base64url=",
                            old_file.table, old.date
                        )) && old_file.canonical_key.ends_with("/data.parquet"),
                        "invalid stale canonical alias"
                    );
                    // Only mutable query aliases are removed. All immutable source,
                    // generation, and commit history remain available for replay.
                    destination
                        .store
                        .delete(&ObjectPath::parse(&old_file.canonical_key)?)
                        .await?;
                }
            }
            let commit = format!(
                "compat/v1/commits/agency={}/date={}/manifest.json",
                manifest.agency, manifest.date
            );
            replace_bytes(&destination, &commit, bytes).await?;
            let serialized = serde_json::to_string(&manifest)?;
            let inventory = read_inventory(data, config, Some((&key, &serialized)))?;
            replace_bytes(
                &destination,
                "compat/v1/inventory.json",
                serde_json::to_vec(&inventory)?,
            )
            .await?;
            journal.set_state(&key, &serialized)?;
            published.insert(key, PublishedDay::from(manifest));
            Ok(true)
        }
        .await;
        match result {
            Ok(true) => count += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::error!(error=%format!("{error:#}"), "compatible publication failed; continuing other agency days");
                last_error = Some(error);
            }
        }
    }
    // A scheduled day's very last request can start on the next UTC day. Both
    // fetch-day commits must include the exact source generation before eviction.
    for ((agency, source_date), source) in sources {
        let next = source_date.succ_opt().context("source date overflow")?;
        let covered = [source_date, next].into_iter().all(|date| {
            published
                .get(&format!("{PUBLISHED_PREFIX}{agency}:{date}"))
                .is_some_and(|manifest| {
                    manifest.sources.iter().any(|input| {
                        input.date == source_date
                            && input.generation == source.generation
                            && input.last_sequence == source.last_sequence
                    })
                })
        });
        if covered {
            let key = format!("compat_published_source:{agency}:{source_date}");
            let value = source.last_sequence.to_string();
            if journal.get_state(&key)?.as_deref() != Some(value.as_str()) {
                journal.set_state(&key, &value)?;
            }
        }
    }
    // Export files are reproducible replicas. Keep commit metadata for discovery,
    // but free local generations once both immutable and canonical copies verify.
    for (key, day) in published {
        if journal.get_state(&day.cleanup_key)?.as_deref() == Some(day.generation.as_str()) {
            continue;
        }
        let manifest = published_manifest(&journal, &key)?;
        for file in &manifest.files {
            let path = data.join("outbox").join(&file.path);
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        journal.set_state(&day.cleanup_key, &manifest.generation)?;
    }
    if count == 0
        && let Some(error) = last_error
    {
        return Err(error);
    }
    Ok(count)
}
