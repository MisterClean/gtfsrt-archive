use super::super::tests::{EMPTY, capture};
use super::*;
use crate::{config::Profile, reporting};
use sha2::{Digest, Sha256};

#[test]
fn work_volume_is_exclusive_and_refuses_collector_state() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let lock = lock_work(temp.path())?;
    assert!(lock_work(temp.path()).is_err());
    drop(lock);
    Journal::open(temp.path())?;
    assert!(lock_work(temp.path()).is_err());
    Ok(())
}

fn config() -> Result<Config> {
    let mut config = Config::from_toml(include_str!("../../../../config/feeds.toml"))?;
    config.profile = Profile::All;
    config.feed_additions.clear();
    config.agencies.truncate(1);
    let agency = &mut config.agencies[0];
    agency.enabled = true;
    agency.feeds.truncate(1);
    agency.feeds[0].interval_seconds = 86_400;
    agency.feeds[0].enabled = true;
    Ok(config)
}

fn row(config: &Config, id: &str, date: NaiveDate) -> Result<Capture> {
    let (a, f) = config.active_feeds().next().context("no test feed")?;
    let digest = Sha256::digest(&f.id);
    let offset = (u64::from_be_bytes(digest[..8].try_into()?) % 86_400_000) as i64;
    let mut row = capture(id, reporting::bounds(date)?.0 + offset, Some(EMPTY));
    row.agency_id.clone_from(&a.id);
    row.feed_id.clone_from(&f.id);
    row.config_version.clone_from(&config.version);
    Ok(row)
}

#[test]
fn duplicated_slots_cannot_mask_a_missing_poll() -> Result<()> {
    let mut config = config()?;
    config.agencies[0].feeds[0].interval_seconds = 43_200;
    let source = tempfile::tempdir()?;
    let mut journal = Journal::open(source.path())?;
    let date = "2026-10-02".parse()?;
    journal.commit(&row(&config, "first", date)?, Some(EMPTY))?;
    journal.commit(&row(&config, "second", date)?, Some(EMPTY))?;
    assert!(reporting::check_slots(&journal, &config, date).is_err());
    Ok(())
}

#[tokio::test]
async fn checkpoint_is_frozen_before_export_and_requires_verified_coverage() -> Result<()> {
    let config = config()?;
    let source = tempfile::tempdir()?;
    let data = source.path();
    let outbox = data.join("outbox");
    let mut j = Journal::open(data)?;
    let date = "2026-10-02".parse()?;
    let (dest, store) = storage::memory_destination();
    j.commit(&row(&config, "first", date)?, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    storage::upload_outbox(data, dest.clone()).await?;
    j.commit(&row(&config, "second", date)?, Some(EMPTY))?;
    let pending = row(&config, "pending", date)?;
    j.reserve_attempt(&pending)?;
    j.set_state("unrelated", "excluded")?;
    j.set_state("collector.origin.fixture", "123")?;
    let (through, snapshot) = storage::Checkpoint::snapshot(&j, &config.version)?;
    assert_eq!(through, 2);
    j.set_state("collector.origin.fixture", "456")?;
    j.commit(&pending, Some(EMPTY))?;
    raw::export_through(&j, &outbox, through)?;
    snapshot.context("no snapshot")?.stage(&j, &outbox)?;
    let folder = storage::checkpoint::PREFIX;
    let file = raw::list_files(&outbox.join(folder))?
        .pop()
        .context("no checkpoint")?;
    let key = file
        .strip_prefix(&outbox)?
        .to_str()
        .context("invalid key")?;
    let bytes = fs::read(&file)?;
    assert!(storage::checkpoint::verify(&j, key, &bytes).is_err());
    storage::upload_outbox(data, dest).await?;
    storage::checkpoint::verify(&j, key, &bytes)?;
    let object = store.get(&ObjectPath::parse(key)?).await?.bytes().await?;
    let value: serde_json::Value =
        serde_json::from_slice(&zstd::stream::decode_all(object.as_ref())?)?;
    assert_eq!(value["through"], 2);
    assert_eq!(value["scheduler"]["collector.origin.fixture"], "123");
    assert!(value["scheduler"].get("unrelated").is_none());
    assert!(value["pending"].get("pending").is_some());
    assert_eq!(j.latest_sequence()?, 3);
    Ok(())
}

#[tokio::test]
async fn missing_input_waits_until_the_deadline_and_never_publishes() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let (dest, store) = storage::memory_destination();
    let config = config()?;
    let today = Utc::now().date_naive();
    process(
        scratch.path(),
        &config,
        &dest,
        Some(&dest),
        today,
        today.succ_opt().unwrap(),
    )
    .await?;
    let overdue = today - chrono::Duration::days(2);
    let error = process(scratch.path(), &config, &dest, Some(&dest), overdue, today)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing certified input"));
    assert!(list_optional(&store, COMPLETE).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn missing_manifest_or_conflicting_revision_holds_publication() -> Result<()> {
    let config = config()?;
    let source = tempfile::tempdir()?;
    let data = source.path();
    let mut journal = Journal::open(data)?;
    let date = "2026-10-02".parse()?;
    let (dest, store) = storage::memory_destination();
    journal.commit(&row(&config, "only", date)?, Some(EMPTY))?;
    raw::export_page(&journal, &data.join("outbox"))?;
    storage::upload_outbox(data, dest.clone()).await?;
    journal.set_state(FENCE, &date.to_string())?;
    prepare_nightly_inputs(data, &config, date, date.succ_opt().unwrap())?;
    storage::upload_outbox(data, dest.clone()).await?;
    let (_, mut day) = control::latest(&dest, date).await?.context("missing day")?;
    store
        .delete(&ObjectPath::parse(&day.manifests[0].key)?)
        .await?;
    let scratch = tempfile::tempdir()?;
    let reader = Reader::new(dest.store.as_ref());
    assert!(
        rebuild(scratch.path(), &reader, &day, &mut metrics(date, 1))
            .await
            .is_err()
    );
    day.owner = "collector".into();
    let bytes = zstd::stream::encode_all(serde_json::to_vec(&day)?.as_slice(), 3)?;
    let fork = ObjectPath::parse(day.key(&sha256(&bytes))?)?;
    store.put(&fork, bytes.into()).await?;
    assert!(control::latest(&dest, date).await.is_err());
    assert!(
        list_optional(dest.store.as_ref(), COMPLETE)
            .await?
            .is_empty()
    );
    assert!(
        optional_reference(dest.store.as_ref(), date)
            .await?
            .is_none()
    );
    Ok(())
}

async fn seed_predecessor(
    data: &Path,
    config: &Config,
    dest: &Arc<UploadDestination>,
    prior: NaiveDate,
) -> Result<()> {
    let outbox = data.join("outbox");
    let mut j = Journal::open(data)?;
    let date = prior.succ_opt().unwrap();
    j.commit(&row(config, "yesterday", prior)?, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    archive::compact_test_day(&j, &outbox, prior)?;
    storage::upload_fixture(data, dest.clone()).await?;
    reporting::write_daily_report(data, config, None, prior)
        .await?
        .context("no previous report")?;
    while publication::prepare_between(data, config, None, prior, date).await? {}
    storage::upload_fixture(data, dest.clone()).await?;
    storage::publish_compatibility(data, config, dest.clone()).await?;
    Ok(())
}

#[tokio::test]
async fn independent_nightly_rebuild_publish_retry_shadow_and_import() -> Result<()> {
    let config = config()?;
    let source = tempfile::tempdir()?;
    let data = source.path();
    let outbox = data.join("outbox");
    let (dest, store) = storage::memory_destination();
    let prior: NaiveDate = "2026-10-01".parse()?;
    let date = prior.succ_opt().unwrap();
    let next = date.succ_opt().unwrap();
    seed_predecessor(data, &config, &dest, prior).await?;
    let mut j = Journal::open(data)?;
    j.commit(&row(&config, "today", date)?, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    storage::upload_outbox(data, dest.clone()).await?;
    assert!(prepare_nightly_inputs(data, &config, date, next).is_err());
    j.set_state(FENCE, &date.to_string())?;
    assert_eq!(nightly_start(data, None)?, Some(date));
    assert!(nightly_start(data, Some(next)).is_err());
    assert!(prepare_nightly_inputs(data, &config, prior, next).is_err());
    assert!(
        storage::publish_compatibility(data, &config, dest.clone())
            .await
            .is_err()
    );
    assert!(prepare_nightly_inputs(data, &config, date, next)?);
    assert!(!prepare_nightly_inputs(data, &config, date, next)?);
    storage::upload_outbox(data, dest.clone()).await?;
    let (key, day) = control::latest(&dest, date)
        .await?
        .context("missing sealed input")?;
    assert_eq!(day.owner, "nightly");
    assert_eq!(day.last()?, 2);
    assert_eq!(day.manifests.len(), 1);
    assert!(day.manifests[0].key.starts_with("manifests/raw/v2/"));
    assert_eq!(j.compact_verified_pages()?, 0);
    let original = j.captures_after(0, 2)?;
    let health = j.capture_health(0)?;
    storage::audit::audit_for_day(data, &dest, Utc::now().date_naive(), |_| Ok(0))
        .await?
        .context("missing restore proof")?;
    assert_eq!(j.compact_verified_pages()?, 2);
    assert_eq!(j.compact_verified_pages()?, 0);
    let reopened = Journal::open_readonly(data)?;
    let small: String =
        j.connection()
            .query_row("SELECT record FROM captures WHERE sequence=2", [], |r| {
                r.get(0)
            })?;
    assert!(small.len() < serde_json::to_vec(&original[1].1)?.len());
    assert_eq!(
        serde_json::to_vec(&reopened.captures_after(0, 2)?)?,
        serde_json::to_vec(&original)?
    );
    assert_eq!(
        serde_json::to_vec(&reopened.capture_health(0)?)?,
        serde_json::to_vec(&health)?
    );
    assert_eq!(reopened.captures(0, i64::MAX)?.len(), 2);
    assert_eq!(
        archive::plan_partitions(&reopened, date, ArchiveLayout::ReplayOnly)?,
        day.plans
    );
    let workspace = tempfile::tempdir()?;
    run_day(workspace.path(), &config, &dest, Some(&dest), &key, &day).await?;
    let before = store
        .list(None)
        .map_ok(|m| (m.location, m.e_tag))
        .try_collect::<Vec<_>>()
        .await?;
    drop(workspace);
    let clean = tempfile::tempdir()?;
    run_day(clean.path(), &config, &dest, Some(&dest), &key, &day).await?;
    assert!(rehearse(clean.path(), &config, &dest, date).await.is_err());
    run_day(clean.path(), &config, &dest, None, &key, &day).await?;
    rehearse(clean.path(), &config, &dest, date).await?;
    rehearse(clean.path(), &config, &dest, date).await?;
    let retry = fs::read_dir(clean.path())?
        .filter_map(Result::ok)
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("rehearsed-")
        })
        .context("missing independent proof")?;
    fs::write(retry.path(), b"bad proof")?;
    assert!(rehearse(clean.path(), &config, &dest, date).await.is_err());
    let after = store
        .list(None)
        .map_ok(|m| (m.location, m.e_tag))
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(before, after);
    let stats = verify_raw(&dest, &[date]).await?;
    assert_eq!(stats[0].attempts, 1);
    assert_eq!(stats[0].first_sequence, 2);
    let agency = &config.agencies[0].id;
    let shard = list(dest.store.as_ref(), "parquet/v1")
        .await?
        .into_iter()
        .find(|s| s.contains(&format!("/date={date}/")))
        .context("missing replay shard")?;
    let path = ObjectPath::parse(shard)?;
    let saved = store.get(&path).await?.bytes().await?;
    store
        .put(&path, bytes::Bytes::from_static(b"bad shard").into())
        .await?;
    assert!(import_nightly(data, &dest).await.is_err());
    assert!(j.get_state(&format!("nightly.imported.{date}"))?.is_none());
    assert!(
        j.get_state(&format!("compat_published_source:{agency}:{prior}"))?
            .is_none()
    );
    store.put(&path, saved.into()).await?;
    import_nightly(data, &dest).await?;
    assert_eq!(j.get_state(&format!("nightly.imported.{date}"))?, Some(key));
    assert_eq!(
        j.get_state(&format!("compacted:{date}"))?.as_deref(),
        Some("2")
    );
    assert!(!reporting::needs_daily_reports(data)?);
    let manifest_key = archive::manifest_path(&day.plans[0]);
    assert!(
        j.get_state(&cache::local_validation_key(&manifest_key))?
            .is_some()
    );
    assert_eq!(
        j.get_state(&format!("compat_published_source:{agency}:{prior}"))?
            .as_deref(),
        Some("1")
    );
    assert!(
        j.get_state(&format!("compat_published_source:{agency}:{date}"))?
            .is_none()
    );
    fs::write(outbox.join(&day.manifests[0].key), b"bad locator")?;
    assert!(reopened.captures_after(1, 2).is_err());
    Ok(())
}

#[test]
fn decatur_history_preserves_the_certified_predecessor() -> Result<()> {
    let mut config = Config::from_toml(include_str!("../../../../config/feeds.toml"))?;
    let tmp = tempfile::tempdir()?;
    let j = Journal::open(tmp.path())?;
    let (start, end) = reporting::bounds("2026-12-17".parse()?)?;
    // Decatur is absent from the canary scheduler.
    assert!(history::origins(&j, &config, end)?.is_empty());
    assert_eq!(
        history::resolve(&config, &[], end)?.active_feeds().count(),
        11
    );
    config.profile = Profile::All;
    assert!(history::origins(&j, &config, end).is_err());
    let origin = start + 80_427_712;
    for id in &config.feed_additions[0].feeds {
        j.set_state(&format!("collector.origin.{id}"), &origin.to_string())?;
    }
    assert!(history::origins(&j, &config, start)?.is_empty());
    let old = history::resolve(&config, &[], start)?;
    assert_eq!(old.active_feeds().count(), 67);
    // Digest of the original 2026-12-16 v2 certificate, before feed history.
    assert_eq!(
        history::signature(&old)?,
        "86517b2dd34841aea3ee5822eb0581b6f90893b10d387035d9742dbcbab65a0e"
    );
    assert_eq!(history::origins(&j, &config, end)?, [origin]);
    let active = history::resolve(&config, &[origin], end)?;
    assert_eq!(active.active_feeds().count(), 70);
    assert!(history::resolve(&config, &[end], end).is_err());
    j.set_state("collector.origin.decatur-il-vp", &(origin + 1).to_string())?;
    assert!(history::origins(&j, &config, end).is_err());
    Ok(())
}

#[tokio::test]
async fn fixed_start_replays_old_and_mixed_days_without_republishing() -> Result<()> {
    let old = config()?;
    let source = tempfile::tempdir()?;
    let data = source.path();
    let work = tempfile::tempdir()?;
    let outbox = data.join("outbox");
    let (dest, store) = storage::memory_destination();
    let prior: NaiveDate = "2026-10-01".parse()?;
    let first = prior.succ_opt().unwrap();
    let date = first.succ_opt().unwrap();
    let cutoff = date.succ_opt().unwrap();
    seed_predecessor(data, &old, &dest, prior).await?;
    let mut j = Journal::open(data)?;
    j.set_state(FENCE, &first.to_string())?;
    j.commit(&row(&old, "first", first)?, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    storage::upload_outbox(data, dest.clone()).await?;
    assert!(prepare_nightly_inputs(data, &old, first, date)?);
    storage::upload_outbox(data, dest.clone()).await?;
    process(work.path(), &old, &dest, Some(&dest), first, date).await?;
    import_nightly(data, &dest).await?;
    let previous = list(&store, COMPLETE)
        .await?
        .pop()
        .context("missing proof")?;
    let etag = store.head(&ObjectPath::parse(&previous)?).await?.e_tag;

    // Existing feed polls once before the release. The new feed has two
    // daily slots, one before activation and one after.
    let mut new = old.clone();
    new.version = "next".into();
    let mut added = Config::from_toml(include_str!("../../../../config/feeds.toml"))?
        .agencies
        .remove(1);
    added.feeds.truncate(1);
    added.feeds[0].interval_seconds = 43_200;
    let id = added.feeds[0].id.clone();
    new.feed_additions.push(crate::config::FeedAddition {
        previous_version: old.version.clone(),
        feeds: vec![id.clone()],
        activated_at_ms: None,
    });
    new.agencies.push(added);
    let origin = reporting::bounds(date)?.0 + 54_000_000;
    j.set_state(&format!("collector.origin.{id}"), &origin.to_string())?;
    let morning = row(&old, "before", date)?;
    assert!(morning.scheduled_at < origin);
    j.commit(&morning, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    storage::upload_outbox(data, dest.clone()).await?;
    let err = prepare_nightly_inputs(data, &new, first, cutoff).unwrap_err();
    assert!(err.to_string().contains(&id));
    assert!(j.get_state(&format!("nightly.input.{date}"))?.is_none());

    let mut only_added = new.clone();
    only_added.agencies.remove(0);
    let evening = row(&only_added, "after", date)?;
    assert!(evening.scheduled_at >= origin);
    j.commit(&evening, Some(EMPTY))?;
    raw::export_page(&j, &outbox)?;
    storage::upload_outbox(data, dest.clone()).await?;
    assert!(prepare_nightly_inputs(data, &new, first, cutoff)?);
    storage::upload_outbox(data, dest.clone()).await?;
    let (key, mut day) = control::latest(&dest, date)
        .await?
        .context("missing input")?;
    assert_eq!(day.activations, [origin]);
    assert!(day.verified_config(&old).is_err());
    day.activations[0] += 1;
    assert!(day.verified_config(&new).is_err());
    process(work.path(), &new, &dest, Some(&dest), first, cutoff).await?;
    process(work.path(), &new, &dest, Some(&dest), first, cutoff).await?;
    assert_eq!(list(&store, COMPLETE).await?.len(), 2);
    assert_eq!(
        store.head(&ObjectPath::parse(&previous)?).await?.e_tag,
        etag
    );
    import_nightly(data, &dest).await?;
    assert_eq!(j.get_state(&format!("nightly.imported.{date}"))?, Some(key));
    let report = reference(&store, date).await?;
    let path = format!(
        "{DAILY_REPORT_PREFIX}date={date}/{}.json",
        report.source_set_sha256
    );
    let report: serde_json::Value =
        serde_json::from_slice(&read(&store, &path, MAX_MANIFEST_BYTES).await?)?;
    assert_eq!(report["schedule_coverage"], "complete");
    assert_eq!(report["feed_additions"][0]["activated_at_ms"], origin);
    assert_eq!(report["feeds"][&id]["expected_slots"], 1);
    assert_eq!(report["journal_metrics"]["attempts"], 2);
    assert_eq!(report["parquet_sources"].as_array().unwrap().len(), 2);
    process(work.path(), &new, &dest, None, first, cutoff).await?;
    Ok(())
}
