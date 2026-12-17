use super::*;
use crate::compat::CompatManifest;

#[derive(Serialize, Deserialize)]
pub(super) struct Completion {
    pub input: String,
    date: NaiveDate,
    report: UploadReceipt,
    replay: Vec<UploadReceipt>,
    compat: BTreeMap<String, String>,
}

async fn optional(input: &UploadDestination, key: &str) -> Result<Option<bytes::Bytes>> {
    match read(input.store.as_ref(), key, MAX_MANIFEST_BYTES).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error)
            if matches!(
                error.downcast_ref::<object_store::Error>(),
                Some(object_store::Error::NotFound { .. })
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn completion(input: &UploadDestination, key: &str) -> Result<Option<Completion>> {
    optional(input, key)
        .await?
        .map(|bytes| serde_json::from_slice(&bytes).context("bad completion receipt"))
        .transpose()
}

async fn commit_json(
    data: &Path,
    output: &UploadDestination,
    key: &str,
    value: &impl Serialize,
) -> Result<()> {
    let path = safe_path(&data.join("proofs"), key)?;
    raw::durable_write(&path, &serde_json::to_vec(value)?)?;
    storage::upload_verified(output.store.as_ref(), key, &path).await?;
    Ok(())
}

fn replay_receipts(journal: &Journal) -> Result<Vec<UploadReceipt>> {
    let mut items = control::receipts(journal, "uploaded:manifests/parquet/v1/*")?;
    items.extend(control::receipts(journal, "uploaded:parquet/v1/*")?);
    Ok(items)
}

/// The report identity includes original verification times. Freeze them
/// independently of disposable scratch so a retry produces the same report.
pub(super) async fn pin_receipts(
    data: &Path,
    day: &Day,
    key: &str,
    input: &UploadDestination,
    output: &UploadDestination,
) -> Result<()> {
    let path = format!(
        "control/v2/receipts/replay/date={}/{}.json",
        day.date,
        sha256(key.as_bytes())
    );
    let journal = Journal::open(data)?;
    let current = replay_receipts(&journal)?;
    if let Some(bytes) = optional(input, &path).await? {
        let receipts: Vec<UploadReceipt> = serde_json::from_slice(&bytes)?;
        ensure!(
            receipts.len() == current.len(),
            "incomplete replay receipt set"
        );
        for (old, new) in receipts.iter().zip(&current) {
            ensure!(
                old.key == new.key && old.sha256 == new.sha256 && old.bytes == new.bytes,
                "conflicting replay receipt"
            );
            save_receipt(&journal, old)?;
        }
    } else {
        commit_json(data, output, &path, &current).await?;
    }
    Ok(())
}

fn verified(key: &str, bytes: u64, hash: &str) -> UploadReceipt {
    UploadReceipt {
        key: key.into(),
        sha256: hash.into(),
        bytes,
        verified_at: Utc::now().timestamp_millis(),
        uploaded_at: None,
    }
}

async fn seed_previous(data: &Path, reader: &Reader<'_>, previous: &Report) -> Result<()> {
    let journal = Journal::open(data)?;
    let outbox = data.join("outbox");
    for source in &previous.parquet_sources {
        let bytes = reader
            .read(&source.manifest_key, MAX_MANIFEST_BYTES)
            .await?;
        ensure!(
            sha256(&bytes) == source.manifest_sha256 && bytes.len() as u64 == source.manifest_bytes,
            "predecessor manifest conflict"
        );
        let manifest: ArchiveManifest = serde_json::from_slice(&bytes)?;
        ensure!(
            manifest.date == previous.capture_date_utc
                && manifest.agency == source.agency
                && manifest.generation == source.generation
                && archive::manifest_path(&manifest) == source.manifest_key,
            "wrong predecessor"
        );
        raw::durable_write(&safe_path(&outbox, &source.manifest_key)?, &bytes)?;
        save_receipt(
            &journal,
            &verified(
                &source.manifest_key,
                source.manifest_bytes,
                &source.manifest_sha256,
            ),
        )?;
        for file in manifest.files {
            ensure!(
                file.path.starts_with("parquet/v1/"),
                "unexpected source shard"
            );
            let bytes = reader
                .read(&file.path, file.bytes.min(256 * 1024 * 1024))
                .await?;
            ensure!(
                sha256(&bytes) == file.sha256 && bytes.len() as u64 == file.bytes,
                "predecessor shard mismatch"
            );
            raw::durable_write(&safe_path(&outbox, &file.path)?, &bytes)?;
            save_receipt(&journal, &verified(&file.path, file.bytes, &file.sha256))?;
        }
    }
    Ok(())
}

pub(super) async fn check_replay(data: &Path, report: &Report, reader: &Reader<'_>) -> Result<()> {
    let journal = Journal::open(data)?;
    let outbox = data.join("outbox");
    let expected = raw::list_files(&outbox.join("manifests/parquet/v1"))?;
    ensure!(
        expected.len() == report.parquet_sources.len(),
        "shadow agency set mismatch"
    );
    for source in &report.parquet_sources {
        let path = safe_path(&outbox, &source.manifest_key)?;
        ensure!(expected.contains(&path), "shadow replay revision differs");
        let bytes = reader
            .read(&source.manifest_key, MAX_MANIFEST_BYTES)
            .await?;
        ensure!(
            sha256(&bytes) == source.manifest_sha256 && bytes.as_ref() == fs::read(&path)?,
            "shadow manifest differs"
        );
        let manifest: ArchiveManifest = serde_json::from_slice(&bytes)?;
        for file in manifest.files {
            let (hash, size) = remote_hash(reader.store, &ObjectPath::parse(&file.path)?).await?;
            ensure!(
                hash == file.sha256 && size == file.bytes,
                "published shard differs"
            );
            // The report hashes the latest verification time per generation.
            // Model that original time only in this read-only scratch journal.
            let mut receipt = verified(&file.path, size, &hash);
            receipt.verified_at = source.verified_at;
            save_receipt(&journal, &receipt)?;
        }
        let mut receipt = verified(
            &source.manifest_key,
            source.manifest_bytes,
            &source.manifest_sha256,
        );
        receipt.verified_at = source.verified_at;
        save_receipt(&journal, &receipt)?;
    }
    Ok(())
}

pub(super) async fn prepare(
    data: &Path,
    config: &Config,
    reader: &Reader<'_>,
    day: &Day,
    previous: &Report,
) -> Result<()> {
    seed_previous(data, reader, previous).await?;
    let journal = Journal::open(data)?;
    let outbox = data.join("outbox");
    for receipt in &day.versions {
        ensure!(
            receipt.key.starts_with("static/") && receipt.key.contains("/versions/"),
            "unexpected static input"
        );
        let bytes = reader
            .read(&receipt.key, receipt.bytes.min(256 * 1024 * 1024))
            .await?;
        ensure!(
            sha256(&bytes) == receipt.sha256 && bytes.len() as u64 == receipt.bytes,
            "static input mismatch"
        );
        raw::durable_write(&safe_path(&outbox, &receipt.key)?, &bytes)?;
        save_receipt(&journal, receipt)?;
    }
    let next = day.date.succ_opt().context("date overflow")?;
    while publication::prepare_between(data, config, None, day.date, next).await? {}
    crate::reporting::write_daily_report(data, config, None, day.date)
        .await?
        .context("nightly report held")?;
    Ok(())
}

fn commit_path(agency: &str, date: NaiveDate) -> String {
    format!("compat/v1/commits/agency={agency}/date={date}/manifest.json")
}

pub(super) async fn compare_compat(
    data: &Path,
    reader: &Reader<'_>,
    day: &Day,
) -> Result<BTreeMap<String, String>> {
    let mut matched = BTreeMap::new();
    for plan in &day.plans {
        let key = commit_path(&plan.agency, day.date);
        let bytes = reader.read(&key, MAX_MANIFEST_BYTES).await?;
        let published: CompatManifest = serde_json::from_slice(&bytes)?;
        let local = safe_path(
            &data.join("outbox"),
            &format!(
                "manifests/compat/v1/agency={}/date={}/{}.json",
                plan.agency, day.date, published.generation
            ),
        )?;
        let built: CompatManifest = serde_json::from_slice(&fs::read(local)?)?;
        ensure!(
            built == published
                && built
                    .sources
                    .iter()
                    .any(|s| s.date == day.date && s.generation == plan.generation),
            "compatible generation mismatch"
        );
        matched.insert(key, sha256(&bytes));
    }
    Ok(matched)
}

async fn seed_inventory(data: &Path, input: &UploadDestination) -> Result<()> {
    // Start from all current commit records. Rebuilding the inventory from
    // only the two scheduled days in scratch would discard historical feeds.
    let journal = Journal::open(data)?;
    let reader = Reader::new(input.store.as_ref());
    for key in list(reader.store, "compat/v1/commits").await? {
        let bytes = reader.read(&key, MAX_MANIFEST_BYTES).await?;
        let manifest: CompatManifest = serde_json::from_slice(&bytes)?;
        ensure!(
            key == commit_path(&manifest.agency, manifest.date),
            "invalid remote compatible key"
        );
        journal.set_state(
            &format!("compat_published:{}:{}", manifest.agency, manifest.date),
            &serde_json::to_string(&manifest)?,
        )?;
    }
    Ok(())
}

pub(super) async fn finish(
    data: &Path,
    config: &Config,
    input: &UploadDestination,
    output: &Arc<UploadDestination>,
    day: &Day,
    key: &str,
    done: &str,
) -> Result<()> {
    seed_inventory(data, input).await?;
    control::check_current(input, key, day.date).await?;
    storage::upload_nightly_outbox(data, Arc::clone(output)).await?;
    control::check_current(input, key, day.date).await?;
    storage::publish_compatibility(data, config, Arc::clone(output)).await?;
    let commits = compare_compat(data, &Reader::new(input.store.as_ref()), day).await?;
    let journal = Journal::open(data)?;
    let reports = control::receipts(
        &journal,
        &format!("uploaded:{DAILY_REPORT_PREFIX}date={}/*", day.date),
    )?;
    ensure!(reports.len() == 1, "expected one verified report");
    let report = reports.into_iter().next().context("no report")?;
    let actual = reference(input.store.as_ref(), day.date).await?;
    ensure!(
        report
            .key
            .ends_with(&format!("/{}.json", actual.source_set_sha256)),
        "published report changed"
    );
    control::check_current(input, key, day.date).await?;
    let proof = Completion {
        input: key.into(),
        date: day.date,
        report,
        compat: commits,
        replay: replay_receipts(&journal)?
            .into_iter()
            .filter(|r| r.key.contains(&format!("/date={}/", day.date)))
            .collect(),
    };
    commit_json(data, output, done, &proof).await
}

/// Import one verified completion per pass. No interrupted import authorizes
/// cleanup. Both fetch-day commits are necessary for each source watermark.
pub async fn import_nightly(data: &Path, input: &UploadDestination) -> Result<()> {
    let journal = Journal::open(data)?;
    let Some(fence) = journal.get_state(FENCE)? else {
        return Ok(());
    };
    ensure!(
        journal.get_state(storage::DESTINATION_STATE)?.as_deref() == Some(&input.fingerprint),
        "wrong completion destination"
    );
    let mut date = fence.parse::<NaiveDate>()?;
    let cutoff = archive::schedule::compaction_date_cutoff(Utc::now())?;
    while date < cutoff {
        let Some(state) = journal.get_state(&format!("nightly.input.{date}"))? else {
            return Ok(());
        };
        let (_, key) = state.split_once('|').context("bad input state")?;
        let imported = format!("nightly.imported.{date}");
        if journal.get_state(&imported)?.as_deref() != Some(key) {
            let previous = date.pred_opt().context("date underflow")?;
            let prior = reference(input.store.as_ref(), previous).await?;
            let revision = sha256(&serde_json::to_vec(&(key, &prior.source_set_sha256))?);
            let done = format!("{COMPLETE}/date={date}/{revision}.json");
            let Some(proof) = completion(input, &done).await? else {
                if Utc::now().timestamp_millis() > archive::schedule::parquet_deadline_ms(date)? {
                    tracing::error!(%date,"nightly completion overdue, local capture cache retained");
                }
                return Ok(());
            };
            let (latest, day) = control::latest(input, date)
                .await?
                .context("unavailable input")?;
            ensure!(
                proof.date == date && proof.input == key && latest == key && day.owner == "nightly",
                "stale completion"
            );
            let reader = Reader::new(input.store.as_ref());
            let report_bytes = reader.read(&proof.report.key, MAX_MANIFEST_BYTES).await?;
            ensure!(
                sha256(&report_bytes) == proof.report.sha256
                    && report_bytes.len() as u64 == proof.report.bytes,
                "wrong report evidence"
            );
            let report: Report = serde_json::from_slice(&report_bytes)?;
            ensure!(
                report.check(date, &proof.report.key)? == day.last()?
                    && report.parquet_sources.len() == day.plans.len(),
                "wrong report coverage"
            );
            let outbox = data.join("outbox");
            let mut imports = Vec::new();
            let mut pending = Vec::new();
            for plan in &day.plans {
                let manifest_key = archive::manifest_path(plan);
                let source = report
                    .parquet_sources
                    .iter()
                    .find(|s| s.manifest_key == manifest_key)
                    .context("missing agency")?;
                let bytes = reader.read(&manifest_key, MAX_MANIFEST_BYTES).await?;
                ensure!(
                    source.manifest_sha256 == sha256(&bytes)
                        && source.manifest_bytes == bytes.len() as u64,
                    "bad replay proof"
                );
                let mut manifest: ArchiveManifest = serde_json::from_slice(&bytes)?;
                let files = std::mem::take(&mut manifest.files);
                ensure!(
                    &manifest == plan && !files.is_empty(),
                    "wrong published replay"
                );
                let verified = |k: &str, hash: &str, size: u64| {
                    proof
                        .replay
                        .iter()
                        .find(|r| r.key == k && r.sha256 == hash && r.bytes == size)
                        .context("missing nightly receipt")
                };
                let start = imports.len();
                imports.push(verified(
                    &manifest_key,
                    &source.manifest_sha256,
                    source.manifest_bytes,
                )?);
                for file in &files {
                    ensure!(file.path.starts_with("parquet/v1/"), "invalid replay key");
                    imports.push(verified(&file.path, &file.sha256, file.bytes)?);
                }
                cache::validate_remote_partition(data, input, &imports[start..]).await?;
                pending.push((
                    cache::local_validation_key(&manifest_key),
                    source.manifest_sha256.clone(),
                ));
                raw::durable_write(&safe_path(&outbox, &manifest_key)?, &bytes)?;
                let commit = commit_path(&plan.agency, date);
                let bytes = reader.read(&commit, MAX_MANIFEST_BYTES).await?;
                ensure!(
                    proof.compat.get(&commit) == Some(&sha256(&bytes)),
                    "compatible receipt mismatch"
                );
                let compat: CompatManifest = serde_json::from_slice(&bytes)?;
                ensure!(
                    compat.date == date
                        && compat.agency == plan.agency
                        && compat.sources.iter().any(|s| s.date == date
                            && s.generation == plan.generation
                            && s.last_sequence == plan.last_sequence),
                    "wrong compatible source"
                );
                if let Some(old) =
                    journal.get_state(&format!("compat_published:{}:{previous}", plan.agency))?
                {
                    let prior: CompatManifest = serde_json::from_str(&old)?;
                    if let Some(s) = compat
                        .sources
                        .iter()
                        .find(|s| s.date == previous && prior.sources.contains(s))
                    {
                        pending.push((
                            format!("compat_published_source:{}:{previous}", plan.agency),
                            s.last_sequence.to_string(),
                        ));
                    }
                }
                pending.push((
                    format!("compat_published:{}:{date}", plan.agency),
                    serde_json::to_string(&compat)?,
                ));
            }
            ensure!(
                imports.len() == proof.replay.len() && proof.compat.len() == day.plans.len(),
                "unexpected completion receipts"
            );
            control::check_current(input, key, date).await?;
            ensure!(
                reference(input.store.as_ref(), previous)
                    .await?
                    .source_set_sha256
                    == prior.source_set_sha256,
                "predecessor changed during import"
            );
            raw::durable_write(&safe_path(&outbox, &proof.report.key)?, &report_bytes)?;
            let tx = journal.connection().unchecked_transaction()?;
            ensure!(
                journal
                    .get_state(&format!("nightly.input.{date}"))?
                    .as_deref()
                    == Some(&state),
                "local input changed during import"
            );
            for (name, value) in pending {
                journal.set_state(&name, &value)?;
            }
            for item in imports {
                save_receipt(&journal, item)?;
            }
            save_receipt(&journal, &proof.report)?;
            let last = day.last()?;
            let marker = serde_json::json!({"coverage":{"attempts":day.plans.iter().map(|p|p.capture_count).sum::<u64>(),"last_sequence":last},"key":proof.report.key,"source_set_sha256":report.source_set_sha256});
            journal.set_state(&format!("report.daily.v1.{date}"), &marker.to_string())?;
            journal.set_state(&format!("compacted:{date}"), &last.to_string())?;
            // Replay D also supplies compatible fetch day D+1. Force a fresh
            // proof for its new predecessor when D is revised.
            if journal.get_state(&imported)?.is_some() {
                let next = date.succ_opt().context("date overflow")?;
                tx.execute(
                    "DELETE FROM state WHERE key=?1",
                    [format!("nightly.imported.{next}")],
                )?;
            }
            journal.set_state(&imported, key)?;
            tx.commit()?;
            tracing::info!(%date,last,"nightly completion imported");
            return Ok(());
        }
        date = date.succ_opt().context("date overflow")?;
    }
    Ok(())
}
