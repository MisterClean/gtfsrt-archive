//! The collector seals an input revision. Only a separate, locked process
//! may publish that revision. Its scratch database is always reconstructible.
pub(crate) mod control;
mod publish;

use std::{fs::OpenOptions, path::PathBuf, time::Duration};

use super::*;
use crate::{
    config::Config,
    journal::Journal,
    storage::{self, UploadReceipt, publication},
};
use serde::Serialize;

pub use control::{collector_is_fenced, prepare_nightly_inputs};
pub use publish::import_nightly;

const INPUTS: &str = "control/v2/days";
const COMPLETE: &str = "control/v2/complete";
pub(crate) const FENCE: &str = "nightly.owner.v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NightlyMode {
    Shadow,
    Rehearse,
    Publish,
}

#[derive(Serialize, Deserialize)]
struct Day {
    schema: u32,
    date: NaiveDate,
    destination: String,
    config: String,
    owner: String,
    // These plans contain no files yet. Each generation is a digest over
    // the original sequence and all capture metadata, including body hashes.
    plans: Vec<ArchiveManifest>,
    manifests: Vec<UploadReceipt>,
    versions: Vec<UploadReceipt>,
    uploads: crate::reporting::UploadDay,
}

impl Day {
    fn first(&self) -> Result<i64> {
        self.plans
            .iter()
            .map(|p| p.first_sequence)
            .min()
            .context("no input agencies")
    }
    fn last(&self) -> Result<i64> {
        self.plans
            .iter()
            .map(|p| p.last_sequence)
            .max()
            .context("no input agencies")
    }
    fn key(&self, digest: &str) -> Result<String> {
        Ok(format!(
            "{INPUTS}/date={}/{:020}-{digest}.json.zst",
            self.date,
            self.last()?
        ))
    }
}

fn signature(config: &Config) -> Result<String> {
    let feeds: Vec<_> = config.active_feeds().map(|(a, f)| (&a.id, &f.id)).collect();
    Ok(sha256(&serde_json::to_vec(&(
        &config.version,
        feeds,
        publication::config_signature(config, None)?,
    ))?))
}

fn lock_work(path: &Path) -> Result<std::fs::File> {
    ensure!(
        path.is_dir()
            && !path.join("archive.sqlite").try_exists()?
            && !path.join("collector.lock").try_exists()?
            && !path.join("payloads").try_exists()?,
        "nightly requires a separate scratch volume"
    );
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join(".nightly.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another nightly run is active")?;
    Ok(lock)
}

/// Run once, including any revisions missed by a previous invocation.
pub async fn nightly(
    work: &Path,
    config: &Config,
    mode: NightlyMode,
    from: NaiveDate,
) -> Result<()> {
    ensure!(
        work == Path::new("/work") && work.canonicalize()? == work,
        "nightly requires /work"
    );
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            fs::metadata(work)?.dev() != fs::metadata("/")?.dev()
                && std::env::var("RAILWAY_VOLUME_MOUNT_PATH").as_deref() == Ok("/work"),
            "missing nightly volume"
        );
    }
    let _lock = lock_work(work)?;
    let cutoff = archive::schedule::compaction_date_cutoff(Utc::now())?;
    if from >= cutoff {
        tracing::info!(%from, %cutoff, ?mode, "no eligible nightly capture dates");
        return Ok(());
    }
    let input = storage::destination_from_env("ARCHIVE_READ_KEY_ID", "ARCHIVE_READ_SECRET")?
        .context("missing private archive reader")?;
    let writer = match mode {
        NightlyMode::Shadow | NightlyMode::Rehearse => {
            ensure!(
                std::env::var_os("AWS_SECRET_ACCESS_KEY").is_none(),
                "remove write credentials from shadow"
            );
            None
        }
        NightlyMode::Publish => {
            let dest = storage::require_store()?;
            ensure!(
                input.fingerprint == dest.fingerprint,
                "nightly destination mismatch"
            );
            Some(dest)
        }
    };
    tokio::time::timeout(Duration::from_secs(90 * 60), async {
        process(work, config, &input, writer.as_ref(), from, cutoff).await?;
        if mode == NightlyMode::Rehearse {
            rehearse(work, config, &input, from).await?;
        }
        Ok(())
    })
    .await
    .context("nightly processing exceeded 90 minutes")?
}

fn revision_id(key: &str, prior_source: &str) -> Result<String> {
    Ok(sha256(&serde_json::to_vec(&(key, prior_source))?))
}

// Use the same read-only checks and an independent success marker. A retry
// can neither replace the original proof nor count as a second shadow date.
async fn rehearse(
    work: &Path,
    config: &Config,
    input: &UploadDestination,
    date: NaiveDate,
) -> Result<()> {
    let (key, day) = control::latest(input, date)
        .await?
        .context("retry requires certified input")?;
    ensure!(
        day.config == signature(config)?,
        "configuration changed for {date}"
    );
    let prior = reference(
        input.store.as_ref(),
        date.pred_opt().context("no previous UTC date")?,
    )
    .await?;
    let revision = revision_id(&key, &prior.source_set_sha256)?;
    let name = format!("verified-{date}-{revision}.json");
    let original =
        fs::read(work.join(&name)).context("retry requires an existing certified shadow proof")?;
    let marker = work.join(format!("rehearsed-{date}-{revision}.json"));
    if marker.try_exists()? {
        ensure!(fs::read(marker)? == original, "saved retry proof differs");
        return Ok(());
    }
    let retry = workspace(work)?;
    tracing::info!(%date, %revision, "starting empty scratch shadow retry");
    run_day(retry.path(), config, input, None, &key, &day).await?;
    ensure!(
        fs::read(retry.path().join(name))? == original,
        "empty scratch shadow proof differs"
    );
    raw::durable_write(&marker, &original)?;
    tracing::info!(%date, %revision, "empty scratch shadow retry passed");
    Ok(())
}

async fn process(
    work: &Path,
    config: &Config,
    input: &UploadDestination,
    writer: Option<&Arc<UploadDestination>>,
    from: NaiveDate,
    cutoff: NaiveDate,
) -> Result<()> {
    let mut date = from;
    while date < cutoff {
        if writer.is_none()
            && Utc::now().timestamp_millis() < archive::schedule::parquet_deadline_ms(date)?
            && optional_reference(input.store.as_ref(), date)
                .await?
                .is_none()
        {
            tracing::info!(%date, "waiting for collector report before shadow replay");
            return Ok(());
        }
        if let Some((key, day)) = control::latest(input, date).await? {
            ensure!(
                day.config == signature(config)?,
                "configuration changed for {date}"
            );
            run_day(work, config, input, writer, &key, &day).await?;
        } else if writer.is_some() {
            anyhow::bail!("missing certified input for {date}");
        } else {
            // The bridge may still own publication. Verify the first complete
            // report from each day without ever granting shadow write access.
            shadow_legacy(work, input, date).await?;
        }
        date = date.succ_opt().context("nightly date overflow")?;
    }
    Ok(())
}

fn workspace(work: &Path) -> Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix("nightly-")
        .tempdir_in(work)
        .context("create private nightly workspace")
}

async fn shadow_legacy(work: &Path, input: &UploadDestination, date: NaiveDate) -> Result<()> {
    let store = input.store.as_ref();
    let report = reference(store, date).await?;
    let marker = work.join(format!("verified-{date}-{}.json", report.source_set_sha256));
    if marker.is_file() {
        return Ok(());
    }
    let temp = workspace(work)?;
    let root = temp.path();
    let reserve = Arc::new(DiskReserve::for_path(root)?);
    let reader = Reader::new(store);
    let first = report
        .parquet_sources
        .iter()
        .map(|p| p.first_sequence)
        .min()
        .context("empty report")?;
    let ranges = index_days(&reader, root, &reserve, &BTreeSet::from([date]), first)
        .await?
        .remove(&date)
        .context("missing raw day")?;
    let mut scratch = Scratch::create(root)?;
    let mut stats = metrics(date, ranges.len());
    stats
        .source_set_sha256
        .clone_from(&report.source_set_sha256);
    stage(&reader, root, &mut scratch, &ranges, &mut stats, &reserve).await?;
    compare(store, &scratch, &report, root, &mut stats, &reserve).await?;
    ensure!(
        reference(store, date).await?.source_set_sha256 == report.source_set_sha256,
        "shadow input changed"
    );
    raw::durable_write(&marker, &serde_json::to_vec(&stats)?)?;
    tracing::info!(%date,proof=%serde_json::to_string(&stats)?, "nightly shadow replay matched");
    Ok(())
}

pub(super) fn metrics(date: NaiveDate, raw_manifests: usize) -> RawVerification {
    RawVerification {
        date,
        source_set_sha256: String::new(),
        agencies: 0,
        first_sequence: i64::MAX,
        last_sequence: 0,
        attempts: 0,
        outcomes: BTreeMap::new(),
        valid_bodies: 0,
        quarantined_bodies: 0,
        raw_manifests,
        packs_checked: 0,
        parquet_shards: 0,
        parquet_bytes: 0,
    }
}

fn save_receipt(journal: &Journal, receipt: &UploadReceipt) -> Result<()> {
    journal.set_state(
        &format!("uploaded:{}", receipt.key),
        &serde_json::to_string(receipt)?,
    )
}

fn safe_path(root: &Path, key: &str) -> Result<PathBuf> {
    ensure!(
        !key.is_empty()
            && ObjectPath::parse(key)?.as_ref() == key
            && Path::new(key)
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_))),
        "invalid archive path"
    );
    Ok(root.join(key))
}

async fn rebuild(
    data: &Path,
    reader: &Reader<'_>,
    day: &Day,
    stats: &mut RawVerification,
) -> Result<()> {
    #[cfg(not(test))]
    let reserve = Arc::new(DiskReserve::for_path(data)?);
    #[cfg(test)]
    let reserve = Arc::new(DiskReserve::for_verification(data)?);
    let mut scratch = Scratch::create(data)?;
    let journal = Journal::open(data)?;
    journal.set_state(storage::DESTINATION_STATE, &day.destination)?;
    journal.set_state("nightly.scratch", "1")?;
    journal.set_state(
        &format!("nightly.upload_day.{}", day.date),
        &serde_json::to_string(&day.uploads)?,
    )?;
    let outbox = data.join("outbox");
    let mut ranges = Vec::new();
    let mut previous = None;
    let first = day.first()?;
    let last = day.last()?;
    for receipt in &day.manifests {
        let range = ManifestRange::parse(receipt.key.clone())?;
        ensure!(
            range.digest == receipt.sha256
                && range.first <= last
                && range.last >= first
                && previous.map_or(range.first <= first, |n: i64| n.checked_add(1)
                    == Some(range.first)),
            "unproven day range"
        );
        previous = Some(range.last);
        let bytes = reader.read(&range.key, MAX_MANIFEST_BYTES).await?;
        ensure!(
            bytes.len() as u64 == receipt.bytes,
            "raw manifest length mismatch"
        );
        let page = range.decode(&bytes)?;
        fs::write(data.join(&range.digest), &bytes)?;
        // Only a disposable journal gets these read-only dependency records.
        // stage() below independently verifies every selected payload.
        let tx = journal.connection().unchecked_transaction()?;
        for file in &page.files {
            let (date, _, _) = cache::raw_pack_partition(&file.path)?;
            if date == day.date {
                save_receipt(
                    &journal,
                    &UploadReceipt {
                        key: file.path.clone(),
                        bytes: file.bytes,
                        sha256: file.sha256.clone(),
                        verified_at: receipt.verified_at,
                        uploaded_at: None,
                    },
                )?;
            }
        }
        save_receipt(&journal, receipt)?;
        tx.commit()?;
        raw::durable_write(&safe_path(&outbox, &range.key)?, &bytes)?;
        ranges.push(range);
    }
    ensure!(previous.is_some_and(|n| n >= last), "unverified end of day");
    stage(reader, data, &mut scratch, &ranges, stats, &reserve).await?;
    let plans = archive::plan_partitions(&scratch, day.date, ArchiveLayout::ReplayOnly)?;
    ensure!(
        plans == day.plans,
        "raw reconstruction differs from sealed collector attempts"
    );
    // Copy metadata in one bounded SQLite operation. Payloads stay in the
    // scratch index and never enter the collector's spool.
    drop(scratch);
    let db = journal.connection();
    db.execute(
        "ATTACH DATABASE ?1 AS raw_input",
        [data
            .join("input.sqlite")
            .to_str()
            .context("invalid workspace")?],
    )?;
    db.execute_batch("INSERT INTO captures(sequence,attempt_id,agency_id,feed_id,scheduled_at,record)
        SELECT seq,id,agency,json_extract(CAST(record AS TEXT),'$.feed_id'),json_extract(CAST(record AS TEXT),'$.scheduled_at'),CAST(record AS TEXT)
        FROM raw_input.attempts ORDER BY seq;
        DETACH DATABASE raw_input;")?;
    journal.set_state("raw_uploaded_sequence", &last.to_string())?;
    let scratch = Scratch(Connection::open(data.join("input.sqlite"))?);
    for mut plan in plans {
        archive::write_generation(&scratch, &mut plan, &outbox, &reserve)?;
        let mut bytes = serde_json::to_vec_pretty(&plan)?;
        bytes.push(b'\n');
        raw::durable_write(&outbox.join(archive::manifest_path(&plan)), &bytes)?;
        stats.parquet_shards += plan.files.len();
        stats.parquet_bytes += plan.files.iter().map(|f| f.bytes).sum::<u64>();
        stats.agencies += 1;
    }
    Ok(())
}

async fn run_day(
    work: &Path,
    config: &Config,
    input: &UploadDestination,
    writer: Option<&Arc<UploadDestination>>,
    key: &str,
    day: &Day,
) -> Result<()> {
    let date = day.date;
    let previous = date.pred_opt().context("no previous UTC date")?;
    let prior = reference(input.store.as_ref(), previous).await?;
    let revision = revision_id(key, &prior.source_set_sha256)?;
    let marker = work.join(format!("verified-{date}-{revision}.json"));
    let done = format!("{COMPLETE}/date={date}/{revision}.json");
    if writer.is_some() {
        ensure!(day.owner == "nightly", "collector still owns {date}");
        if let Some(proof) = publish::completion(input, &done).await? {
            ensure!(proof.input == key, "completion input conflict");
            return Ok(());
        }
    } else if marker.is_file() {
        return Ok(());
    }
    let temp = workspace(work)?;
    let data = temp.path();
    let reader = Reader::new(input.store.as_ref());
    let mut stats = metrics(date, day.manifests.len());
    rebuild(data, &reader, day, &mut stats).await?;
    crate::reporting::check_slots(&Journal::open(data)?, config, date)?;
    control::check_current(input, key, date).await?;
    if let Some(output) = writer {
        storage::upload_outbox(data, Arc::clone(output)).await?;
        publish::pin_receipts(data, day, key, input, output).await?;
    } else {
        let report = reference(input.store.as_ref(), date).await?;
        publish::check_replay(data, &report, &reader).await?;
        stats.source_set_sha256 = report.source_set_sha256;
    }
    publish::prepare(data, config, &reader, day, &prior).await?;
    control::check_current(input, key, date).await?;
    ensure!(
        reference(input.store.as_ref(), previous)
            .await?
            .source_set_sha256
            == prior.source_set_sha256,
        "previous day changed"
    );
    if let Some(output) = writer {
        publish::finish(data, config, input, output, day, key, &done).await?;
    } else {
        publish::compare_compat(data, &reader, day).await?;
        let report_key = format!(
            "{DAILY_REPORT_PREFIX}date={date}/{}.json",
            stats.source_set_sha256
        );
        let published = reader.read(&report_key, MAX_MANIFEST_BYTES).await?;
        ensure!(
            published.as_ref() == fs::read(safe_path(&data.join("outbox"), &report_key)?)?,
            "shadow daily report differs"
        );
        ensure!(
            reference(input.store.as_ref(), date)
                .await?
                .source_set_sha256
                == stats.source_set_sha256,
            "report changed during shadow replay"
        );
        raw::durable_write(&marker, &serde_json::to_vec(&stats)?)?;
    }
    tracing::info!(%date,shadow=writer.is_none(),proof=%serde_json::to_string(&stats)?,"verified nightly generation");
    Ok(())
}

#[cfg(test)]
mod tests;
