use super::*;
use crate::config::Config;
use crate::journal::Journal;
use crate::reporting;
use crate::storage::upload_outbox;
use object_store::memory::InMemory;

// Unknown field 100 encoded with a non-canonical varint, followed by an
// empty feed. Re-encoding it would silently change the original wire bytes.
pub(super) const EMPTY: &[u8] = b"\xa0\x06\x87\x00\x0a\x05\x0a\x032.0";
const INVALID: &[u8] = b"invalid";
const DAY: i64 = 86_400_000;

pub(super) fn capture(id: &str, time: i64, body: Option<&[u8]>) -> Capture {
    let valid = body.is_some_and(|bytes| bytes != INVALID);
    Capture {
        attempt_id: id.into(),
        agency_id: "fixture".into(),
        feed_id: "test".into(),
        config_version: "old".into(),
        scheduled_at: time,
        started_at: body.map(|_| time + 1),
        completed_at: time + 10,
        outcome: match body {
            Some(_) if valid => "success",
            Some(_) => "failed",
            None => "skipped",
        }
        .into(),
        http_status: body.map(|_| 200),
        error_category: (!valid).then(|| "test".into()),
        validation_status: if valid { "valid" } else { "invalid" }.into(),
        feed_timestamp: None,
        gtfs_rt_version: valid.then(|| "2.0".into()),
        incrementality: None,
        etag: None,
        last_modified: None,
        content_type: None,
        content_encoding: None,
        payload_length: body.map(|b| b.len() as u64),
        payload_sha256: body.map(sha256),
        entity_count: valid.then_some(0),
        collector_version: "test".into(),
        schema_version: 1,
    }
}

async fn fixture() -> Result<(Arc<UploadDestination>, InMemory)> {
    let data = tempfile::tempdir()?;
    let store = InMemory::new();
    let destination = Arc::new(UploadDestination {
        store: Box::new(store.clone()),
        fingerprint: sha256(b"read-only-fixture"),
    });
    let date = DateTime::UNIX_EPOCH.date_naive();
    let config = Config::from_toml(include_str!("../../../config/feeds.toml"))?;
    let outbox = data.path().join("outbox");
    let mut journal = Journal::open(data.path())?;
    journal.commit(&capture("before", DAY - 1, Some(EMPTY)), Some(EMPTY))?;
    let mut unchanged = capture("after", DAY, Some(EMPTY));
    unchanged.http_status = Some(304);
    unchanged.outcome = "unchanged".into();
    journal.commit(&unchanged, None)?;
    journal.commit(&capture("invalid", 200, Some(INVALID)), Some(INVALID))?;
    journal.commit(&capture("gap", 300, None), None)?;
    // A second attempt at the original slot is a distinct observation.
    journal.commit(&capture("duplicate slot", DAY - 1, Some(EMPTY)), None)?;
    raw::export_page(&journal, &outbox)?;
    for d in [date, date.succ_opt().unwrap()] {
        archive::compact_test_day(&journal, &outbox, d)?;
    }
    upload_outbox(data.path(), destination.clone()).await?;
    for d in [date, date.succ_opt().unwrap()] {
        reporting::write_daily_report(data.path(), &config, None, d)
            .await?
            .context("missing fixture report")?;
    }
    upload_outbox(data.path(), destination.clone()).await?;
    // Drop the entire original journal and outbox before running the verifier.
    Ok((destination, store))
}

#[tokio::test]
async fn reconstructs_mixed_midnight_page_from_remote_objects_only() -> Result<()> {
    let (destination, store) = fixture().await?;
    let first = DateTime::UNIX_EPOCH.date_naive();
    let second = first.succ_opt().unwrap();
    let before = store
        .list(None)
        .map_ok(|m| (m.location, m.e_tag))
        .try_collect::<Vec<_>>()
        .await?;
    let stats = verify_raw(&destination, &[second, first, first]).await?;
    assert_eq!(stats.len(), 2);
    assert_eq!(stats[0].attempts, 4);
    assert_eq!(stats[0].first_sequence, 1);
    assert_eq!(stats[0].last_sequence, 5);
    assert_eq!(stats[0].valid_bodies, 2);
    assert_eq!(stats[0].quarantined_bodies, 1);
    assert_eq!(stats[0].outcomes["skipped"], 1);
    assert_eq!(stats[1].outcomes["unchanged"], 1);
    assert_eq!(stats[1].first_sequence, 2);
    assert_eq!(stats[1].valid_bodies, 1);
    assert_eq!(stats[1].parquet_shards, 2);
    let after = store
        .list(None)
        .map_ok(|m| (m.location, m.e_tag))
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(before, after);
    Ok(())
}

#[tokio::test]
async fn rejects_corrupt_pack_or_published_shard() -> Result<()> {
    let (destination, store) = fixture().await?;
    for (prefix, expected) in [
        ("raw/v1", "raw pack identity"),
        ("quarantine/v1", "raw pack identity"),
        ("parquet/v1", "published shard mismatch"),
    ] {
        let key = list(&store, prefix)
            .await?
            .into_iter()
            .find(|key| key.contains("/date=1970-01-01/"))
            .unwrap();
        let path = ObjectPath::from(key);
        let original = store.get(&path).await?.bytes().await?;
        store.put(&path, vec![0; original.len()].into()).await?;
        let error = verify_raw(&destination, &[DateTime::UNIX_EPOCH.date_naive()])
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains(expected), "{error:#}");
        store.put(&path, original.into()).await?;
    }
    Ok(())
}

/// Replace one page with a self-consistent object. A valid content hash alone
/// cannot establish a sequence mapping or prove all attempts survived.
async fn replace_page(store: &InMemory, edit: impl FnOnce(&mut RawManifest)) -> Result<()> {
    let key = list(store, RAW_PREFIX).await?.remove(0);
    let path = ObjectPath::from(key);
    let mut page = raw::decode_manifest(store.get(&path).await?.bytes().await?.as_ref())?;
    edit(&mut page);
    let bytes = zstd::stream::encode_all(serde_json::to_vec(&page)?.as_slice(), 3)?;
    let replacement = ObjectPath::from(format!(
        "{RAW_PREFIX}/v1/{:020}-{:020}-{}.json.zst",
        page.first_sequence,
        page.last_sequence,
        sha256(&bytes)
    ));
    store.delete(&path).await?;
    store.put(&replacement, bytes.into()).await?;
    Ok(())
}

#[tokio::test]
async fn rejects_same_count_with_wrong_ids_or_metadata() -> Result<()> {
    let (destination, store) = fixture().await?;
    let date = DateTime::UNIX_EPOCH.date_naive();
    replace_page(&store, |p| p.captures.swap(0, 4)).await?;
    let err = verify_raw(&destination, &[date]).await.unwrap_err();
    assert!(err.to_string().contains("raw identity"), "{err:#}");
    replace_page(&store, |p| {
        p.captures[0].attempt_id = p.captures[4].attempt_id.clone()
    })
    .await?;
    let err = verify_raw(&destination, &[date]).await.unwrap_err();
    assert!(err.to_string().contains("unique attempt"), "{err:#}");
    Ok(())
}

#[tokio::test]
async fn rejects_missing_pack_and_unproven_ordinals() -> Result<()> {
    let (destination, store) = fixture().await?;
    let date = DateTime::UNIX_EPOCH.date_naive();
    replace_page(&store, |p| {
        p.files.retain(|f| !f.path.starts_with("quarantine/"))
    })
    .await?;
    let err = verify_raw(&destination, &[date]).await.unwrap_err();
    assert!(err.to_string().contains("missing bodies"), "{err:#}");
    replace_page(&store, |p| p.last_sequence += 1).await?;
    let err = verify_raw(&destination, &[date]).await.unwrap_err();
    assert!(
        err.to_string().contains("ambiguous raw sequence"),
        "{err:#}"
    );
    Ok(())
}

#[tokio::test]
async fn refuses_to_overlook_a_later_raw_page_for_a_closed_day() -> Result<()> {
    let (destination, store) = fixture().await?;
    let day = DateTime::UNIX_EPOCH.date_naive();
    let late = RawManifest {
        sequences: vec![],
        schema_version: 1,
        first_sequence: 6,
        last_sequence: 6,
        captures: vec![capture("late gap", 500, None)],
        files: vec![],
    };
    let bytes = zstd::stream::encode_all(serde_json::to_vec(&late)?.as_slice(), 3)?;
    let path = ObjectPath::from(format!(
        "{RAW_PREFIX}/v1/{:020}-{:020}-{}.json.zst",
        6,
        6,
        sha256(&bytes)
    ));
    store.put(&path, bytes.into()).await?;
    let err = verify_raw(&destination, &[day]).await.unwrap_err();
    assert!(err.to_string().contains("raw identity"), "{err:#}");
    // The other scheduled date still has complete, independently verified coverage.
    verify_raw(&destination, &[day.succ_opt().unwrap()]).await?;
    Ok(())
}

#[tokio::test]
async fn rejects_a_missing_prefix_or_overlap_before_using_inferred_sequences() -> Result<()> {
    let (destination, store) = fixture().await?;
    let date = DateTime::UNIX_EPOCH.date_naive();
    let key = list(&store, RAW_PREFIX).await?.remove(0);
    let overlap = key.replacen("00000000000000000001-", "00000000000000000002-", 1);
    let duplicate = store
        .get(&ObjectPath::from(key.clone()))
        .await?
        .bytes()
        .await?;
    store
        .put(&ObjectPath::from(overlap), duplicate.into())
        .await?;
    for _ in 0..2 {
        let err = verify_raw(&destination, &[date]).await.unwrap_err();
        assert!(err.to_string().contains("gap or overlap"), "{err:#}");
        store.delete(&ObjectPath::from(key.clone())).await?;
    }
    Ok(())
}

#[tokio::test]
async fn checks_unique_body_per_block_and_keeps_all_references() -> Result<()> {
    let data = tempfile::tempdir()?;
    let store = InMemory::new();
    let destination = Arc::new(UploadDestination {
        store: Box::new(store),
        fingerprint: sha256(b"deduplication-fixture"),
    });
    let mut journal = Journal::open(data.path())?;
    let outbox = data.path().join("outbox");
    let config = Config::from_toml(include_str!("../../../config/feeds.toml"))?;
    let date = DateTime::UNIX_EPOCH.date_naive();
    // Equal-length bodies with different unknown fields, interleaved and
    // repeated within a block, across blocks, and across two manifest pages.
    let other = b"\xa0\x06\x88\x00\x0a\x05\x0a\x032.0";
    for page in 0..2 {
        for slot in 0..10 {
            let body: &[u8] = if slot % 2 == 0 { EMPTY } else { other };
            let n = page * 10 + slot;
            journal.commit(
                &capture(&format!("slot-{n}"), n * 30000, Some(body)),
                Some(body),
            )?;
        }
        raw::export_page(&journal, &outbox)?;
        archive::compact_test_day(&journal, &outbox, date)?;
        upload_outbox(data.path(), destination.clone()).await?;
        reporting::write_daily_report(data.path(), &config, None, date)
            .await?
            .context("missing revision")?;
        upload_outbox(data.path(), destination.clone()).await?;
    }
    let result = verify_raw(&destination, &[date]).await?;
    assert_eq!(result[0].attempts, 20);
    assert_eq!(result[0].valid_bodies, 20);
    assert_eq!(result[0].raw_manifests, 2);
    assert_eq!(result[0].packs_checked, 2);
    assert_eq!(result[0].last_sequence, 20);
    Ok(())
}

#[tokio::test]
async fn rejects_untrusted_report_or_manifest_content() -> Result<()> {
    for (prefix, expected) in [
        (
            "validation/reports/daily/v1/date=1970-01-01",
            "source set mismatch",
        ),
        ("manifests/raw/v1", "raw manifest checksum mismatch"),
        (
            "manifests/parquet/v1",
            "published manifest checksum mismatch",
        ),
    ] {
        let (destination, store) = fixture().await?;
        let key = ObjectPath::from(list(&store, prefix).await?.remove(0));
        let bytes = store.get(&key).await?.bytes().await?;
        let mut changed = bytes.to_vec();
        if prefix.starts_with("validation/") {
            let mut report: serde_json::Value = serde_json::from_slice(&bytes)?;
            report["parquet_sources"][0]["capture_count"] = 42.into();
            changed = serde_json::to_vec(&report)?;
        } else {
            changed[0] ^= 1;
        }
        store.put(&key, changed.into()).await?;
        let err = verify_raw(&destination, &[DateTime::UNIX_EPOCH.date_naive()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{err:#}");
    }
    Ok(())
}

#[tokio::test]
async fn live_cutover_preserves_every_attempt_and_rebuilds_identical_shards() -> Result<()> {
    let data = tempfile::tempdir()?;
    let (destination, store) = crate::storage::memory_destination();
    let outbox = data.path().join("outbox");
    let config = Config::from_toml(include_str!("../../../config/feeds.toml"))?;
    let day = DateTime::UNIX_EPOCH.date_naive();
    let mut collector = Journal::open(data.path())?;
    let worker = Journal::open(data.path())?;
    collector.commit(&capture("legacy", 1, Some(EMPTY)), Some(EMPTY))?;
    raw::export_page(&worker, &outbox)?;
    raw::request_bundles(data.path())?;
    // A request during a v1 upload backlog must leave that writer active.
    collector.commit(&capture("pre-drain", 2, None), None)?;
    raw::export_page(&worker, &outbox)?;
    assert_eq!(raw::bundle_boundary(&worker)?, None);
    upload_outbox(data.path(), destination.clone()).await?;
    assert_eq!(list(&store, "manifests/raw/v1").await?.len(), 2);

    // A five-minute window at the current polling cadence. Bodies are all
    // identical on purpose. 304s and matches across feeds must not erase slots.
    for slot in 0..10 {
        for feed in 0..67 {
            let mut row = capture(&format!("{slot}-{feed}"), 30_000 * (slot + 1), Some(EMPTY));
            row.feed_id = format!("feed-{feed:02}");
            if slot > 0 {
                row.outcome = "unchanged".into();
                row.http_status = Some(304);
            }
            collector.commit(&row, None)?;
        }
    }
    let through = worker.latest_sequence()?;
    collector.commit(&capture("in-flight", DAY - 1, Some(INVALID)), Some(INVALID))?;
    assert_eq!(raw::export_through(&worker, &outbox, through)?, 670);
    assert_eq!(raw::bundle_boundary(&worker)?, Some(2));
    assert_eq!(raw::export_through(&worker, &outbox, through)?, 0);
    upload_outbox(data.path(), destination.clone()).await?;
    assert_eq!(list(&store, "raw/v2").await?.len(), 1);
    let key = list(&store, "manifests/raw/v2").await?.remove(0);
    let manifest = raw::decode_manifest(read(&store, &key, MAX_MANIFEST_BYTES).await?.as_ref())?;
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(manifest.files[0].blocks.len(), 201);
    assert_eq!(manifest.sequences, (3..=672).collect::<Vec<_>>());

    // A late response from the previous day arrives after UTC midnight.
    collector.commit(&capture("midnight", DAY, Some(EMPTY)), None)?;
    collector.commit(&capture("late", DAY - 2, Some(EMPTY)), None)?;
    collector.commit(&capture("skipped", DAY - 3, None), None)?;
    assert_eq!(raw::export_page(&worker, &outbox)?, 4);
    for date in [day, day.succ_opt().unwrap()] {
        archive::compact_test_day(&worker, &outbox, date)?;
    }
    upload_outbox(data.path(), destination.clone()).await?;
    assert_eq!(list(&store, "raw/v2").await?.len(), 3);
    assert_eq!(list(&store, "quarantine/v2").await?.len(), 1);
    assert_eq!(
        worker.get_state("raw_uploaded_sequence")?.as_deref(),
        Some("676")
    );
    let audit = crate::storage::audit::audit_for_day(data.path(), &destination, day, |_| Ok(0))
        .await?
        .context("expected restore proof")?;
    assert!(audit.raw_manifest_key.starts_with("manifests/raw/v2/"));
    assert_eq!(audit.raw_samples.len(), 2);
    for date in [day, day.succ_opt().unwrap()] {
        reporting::write_daily_report(data.path(), &config, None, date)
            .await?
            .context("missing daily report")?;
    }
    upload_outbox(data.path(), destination.clone()).await?;
    let report = list(&store, &format!("{DAILY_REPORT_PREFIX}date={day}"))
        .await?
        .remove(0);
    let report: serde_json::Value =
        serde_json::from_slice(&read(&store, &report, MAX_MANIFEST_BYTES).await?)?;
    let footprint = &report["storage_by_capture_date"];
    let per_feed = footprint["raw_pack_bytes_by_feed"]
        .as_object()
        .context("missing per-feed footprint")?;
    assert_eq!(per_feed.len(), 68);
    assert_eq!(
        footprint["raw_pack_bytes"].as_u64(),
        Some(per_feed.values().map(|n| n.as_u64().unwrap()).sum::<u64>())
    );
    drop((collector, worker, data));
    let boundary = verify_boundary(&destination).await?;
    assert_eq!(boundary["last_v1"], 2);
    assert_eq!(boundary["verified_attempts"], 675);
    let stats = verify_raw(&destination, &[day, day.succ_opt().unwrap()]).await?;
    assert_eq!(stats[0].attempts, 675);
    assert_eq!(stats[0].valid_bodies, 672);
    assert_eq!(stats[0].quarantined_bodies, 1);
    assert_eq!(stats[0].outcomes["skipped"], 2);
    assert_eq!(stats[0].outcomes["unchanged"], 603);
    assert_eq!(stats[1].attempts, 1);
    assert_eq!(stats[1].first_sequence, 674);
    Ok(())
}

#[tokio::test]
async fn missing_bundle_manifest_blocks_a_later_commit_until_repair() -> Result<()> {
    let data = tempfile::tempdir()?;
    let outbox = data.path().join("outbox");
    let (destination, store) = crate::storage::memory_destination();
    let mut journal = Journal::open(data.path())?;
    raw::request_bundles(data.path())?;
    for slot in 1..=2 {
        journal.commit(
            &capture(&slot.to_string(), slot * 30_000, Some(EMPTY)),
            Some(EMPTY),
        )?;
        raw::export_page(&journal, &outbox)?;
    }
    let original = raw::list_files(&outbox.join("manifests/raw/v2"))?.remove(0);
    let parked = data.path().join("parked");
    fs::rename(&original, &parked)?;
    let error = upload_outbox(data.path(), destination.clone())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("out of order"), "{error:#}");
    assert_eq!(journal.get_state("raw_uploaded_sequence")?, None);
    assert!(
        store
            .list(Some(&ObjectPath::from(RAW_PREFIX)))
            .try_next()
            .await?
            .is_none()
    );
    fs::rename(&parked, &original)?;
    assert_eq!(upload_outbox(data.path(), destination.clone()).await?, 2);
    assert_eq!(
        journal.get_state("raw_uploaded_sequence")?.as_deref(),
        Some("2")
    );
    assert_eq!(upload_outbox(data.path(), destination).await?, 0);
    Ok(())
}
