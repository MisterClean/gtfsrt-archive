use super::*;

use object_store::memory::InMemory;
use parquet::file::reader::{FileReader, SerializedFileReader};
use protobuf::{Message, MessageField};

use crate::archive::ArchiveManifest;
use crate::model::{Capture, SCHEMA_VERSION};
use crate::proto::gtfs_realtime::{FeedEntity, FeedHeader, FeedMessage, VehiclePosition};
use crate::storage::{UploadReceipt, require_store, upload_outbox};

const AGENCY: &str = "sample";
const FEED: &str = "sample-vehicle";
const DAY_MS: i64 = 86_400_000;

#[tokio::test]
async fn nightly_projection_waits_for_the_fetch_days_scheduled_source() -> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.capture("spillover", DAY_MS - 1, DAY_MS)?;
    fixture.compact()?;
    let scheduled_day = fixture.day;
    let fetch_day = scheduled_day.succ_opt().unwrap();
    let next_day = fetch_day.succ_opt().unwrap();
    fixture.prepare(scheduled_day).await?;
    fixture.capture("same-day", DAY_MS + 30_000, DAY_MS + 30_000)?;

    assert!(
        !prepare_compatibility_before(
            fixture.data(),
            &fixture.config,
            Some(fixture.destination.as_ref()),
            fetch_day,
        )
        .await?
    );
    assert!(
        fixture
            .journal
            .get_state(&format!("{JOB_PREFIX}{AGENCY}:{fetch_day}"))?
            .is_none()
    );

    fixture.day = fetch_day;
    fixture.compact()?;
    assert!(
        prepare_compatibility_before(
            fixture.data(),
            &fixture.config,
            Some(fixture.destination.as_ref()),
            next_day,
        )
        .await?
    );
    let value = fixture
        .journal
        .get_state(&format!("{JOB_PREFIX}{AGENCY}:{fetch_day}"))?
        .context("projection job missing after the nightly batch")?;
    let job: ExportJob = serde_json::from_str(&value)?;
    let manifest: CompatManifest = serde_json::from_slice(&fs::read(
        fixture.data().join("outbox").join(job.manifest_key),
    )?)?;
    let source_dates: Vec<_> = manifest.sources.iter().map(|source| source.date).collect();
    assert_eq!(source_dates, [scheduled_day, fetch_day]);
    Ok(())
}

struct Fixture {
    directory: tempfile::TempDir,
    config: Config,
    journal: Journal,
    store: InMemory,
    destination: Arc<UploadDestination>,
    day: NaiveDate,
}

impl Fixture {
    fn new() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let journal = Journal::open(directory.path())?;
        let config = Config::from_toml(
            r#"
version = "test"
[expected]
agencies = 1
vehicle_positions = 1
trip_updates = 0
alerts = 0
[collector]
user_agent = "test"
connect_timeout_seconds = 1
request_timeout_seconds = 2
max_concurrent_requests = 1
max_requests_per_host = 1
max_response_bytes = 16384
[[agencies]]
id = "sample"
name = "Sample Transit"
canary = true
[agencies.static_gtfs]
url = "https://test.example/schedule.zip"
[[agencies.feeds]]
id = "sample-vehicle"
kind = "vehicle_positions"
url = "https://test.example/positions"
interval_seconds = 30
"#,
        )?;
        let store = InMemory::new();
        let destination = Arc::new(UploadDestination {
            store: Box::new(store.clone()),
            fingerprint: sha256(b"compat-publication-fixture"),
        });
        Ok(Self {
            directory,
            config,
            journal,
            store,
            destination,
            day: chrono::DateTime::UNIX_EPOCH.date_naive(),
        })
    }

    fn data(&self) -> &Path {
        self.directory.path()
    }

    fn capture(&mut self, id: &str, slot: i64, fetch: i64) -> Result<()> {
        let body = FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".into()),
                timestamp: Some(0),
                ..Default::default()
            }),
            entity: vec![FeedEntity {
                id: Some("vehicle-without-position".into()),
                vehicle: MessageField::some(VehiclePosition::new()),
                ..Default::default()
            }],
            ..Default::default()
        }
        .write_to_bytes()?;
        self.journal.commit(
            &Capture {
                attempt_id: id.to_owned(),
                agency_id: AGENCY.to_owned(),
                feed_id: FEED.to_owned(),
                config_version: self.config.version.clone(),
                scheduled_at: slot,
                started_at: Some(fetch),
                completed_at: fetch + 1,
                outcome: "success".to_owned(),
                http_status: Some(200),
                error_category: None,
                validation_status: "valid".to_owned(),
                feed_timestamp: Some(0),
                gtfs_rt_version: Some("2.0".to_owned()),
                incrementality: None,
                etag: None,
                last_modified: None,
                content_type: None,
                content_encoding: None,
                payload_length: Some(body.len() as u64),
                payload_sha256: Some(sha256(&body)),
                entity_count: Some(1),
                collector_version: "test".to_owned(),
                schema_version: SCHEMA_VERSION,
            },
            Some(&body),
        )
    }

    fn compact(&self) -> Result<ArchiveManifest> {
        let manifests =
            archive::compact_test_day(&self.journal, &self.data().join("outbox"), self.day)?;
        assert_eq!(manifests.len(), 1);
        archive::read_manifest_metadata(&manifests[0])
    }

    async fn prepare(&self, date: NaiveDate) -> Result<(ExportJob, CompatManifest)> {
        assert!(
            prepare_compatibility(self.data(), &self.config, Some(self.destination.as_ref()))
                .await?
        );
        let job = self
            .journal
            .get_state(&format!("{JOB_PREFIX}{AGENCY}:{date}"))?
            .context("projection job missing")?;
        let job: ExportJob = serde_json::from_str(&job)?;
        let manifest: CompatManifest = serde_json::from_slice(&fs::read(
            self.data().join("outbox").join(&job.manifest_key),
        )?)?;
        assert_eq!(manifest.date, date);
        Ok((job, manifest))
    }

    async fn upload(&self) -> Result<usize> {
        upload_outbox(self.data(), Arc::clone(&self.destination)).await
    }

    async fn publish(&self) -> Result<usize> {
        publish_compatibility(self.data(), &self.config, Arc::clone(&self.destination)).await
    }

    fn watermark(&self) -> Result<Option<String>> {
        self.journal
            .get_state(&format!("compat_published_source:{AGENCY}:{}", self.day))
    }

    fn commit_key(&self, date: NaiveDate) -> String {
        format!("compat/v1/commits/agency={AGENCY}/date={date}/manifest.json")
    }

    async fn assert_missing(&self, key: &str) -> Result<()> {
        let head = self.store.head(&ObjectPath::parse(key)?).await;
        assert!(
            matches!(head, Err(object_store::Error::NotFound { .. })),
            "expected {key} to be absent, got {head:?}"
        );
        Ok(())
    }

    async fn committed(&self, date: NaiveDate) -> Result<CompatManifest> {
        let key = ObjectPath::parse(self.commit_key(date))?;
        let bytes = self.store.get(&key).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn inventory(&self) -> Result<Vec<serde_json::Value>> {
        let key = ObjectPath::from("compat/v1/inventory.json");
        let bytes = self.store.get(&key).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}

#[tokio::test]
async fn requires_verified_immutable_receipts_then_publishes_query_files_idempotently() -> Result<()>
{
    let mut fixture = Fixture::new()?;
    fixture.capture("position", 1_000, 1_001)?;
    fixture.compact()?;
    let (job, manifest) = fixture.prepare(fixture.day).await?;
    let [file] = manifest.files.as_slice() else {
        panic!("expected one compatible vehicle file");
    };
    let commit_key = fixture.commit_key(fixture.day);
    assert_eq!(fixture.publish().await?, 0);
    fixture.assert_missing(&file.canonical_key).await?;
    fixture.assert_missing(&commit_key).await?;

    fixture.upload().await?;
    let receipt_key = format!("uploaded:{}", file.path);
    let original = fixture
        .journal
        .get_state(&receipt_key)?
        .context("immutable file receipt missing")?;
    let mut conflicting: UploadReceipt = serde_json::from_str(&original)?;
    conflicting.sha256 = sha256(b"wrong object");
    for bad in ["{", &serde_json::to_string(&conflicting)?] {
        fixture.journal.set_state(&receipt_key, bad)?;
        assert!(fixture.publish().await.is_err());
        fixture.assert_missing(&file.canonical_key).await?;
        fixture.assert_missing(&commit_key).await?;
        fixture.assert_missing("compat/v1/inventory.json").await?;
    }
    fixture.journal.set_state(&receipt_key, &original)?;

    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.committed(fixture.day).await?, manifest);
    let catalog = fixture
        .store
        .get(&ObjectPath::from("compat/v1/feeds.parquet"))
        .await?
        .bytes()
        .await?;
    let catalog = SerializedFileReader::new(catalog)?;
    assert_eq!(catalog.metadata().file_metadata().num_rows(), 1);
    let canonical = ObjectPath::parse(&file.canonical_key)?;
    let snapshot = fixture.store.get(&canonical).await?.bytes().await?;
    assert_eq!(sha256(&snapshot), file.sha256);
    let snapshot = SerializedFileReader::new(snapshot)?;
    assert_eq!(snapshot.metadata().file_metadata().num_rows(), 1);
    let inventory = fixture.inventory().await?;
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0]["url"], manifest.feeds[0].url);
    assert_eq!(inventory[0]["total_records"], file.rows);
    assert_eq!(inventory[0]["total_bytes"], file.bytes);
    assert_eq!(inventory[0]["date_min"], fixture.day.to_string());

    let remote_manifest = ObjectPath::parse(&job.manifest_key)?;
    let local_file = fixture.data().join("outbox").join(&file.path);
    assert!(!local_file.exists());
    // Simulate a restart after remote publication but before its local checkpoint.
    let db = rusqlite::Connection::open(fixture.data().join("archive.sqlite"))?;
    db.execute(
        "DELETE FROM state WHERE key = ?1",
        [format!("{PUBLISHED_PREFIX}{AGENCY}:{}", fixture.day)],
    )?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.publish().await?, 0);
    assert_eq!(fixture.committed(fixture.day).await?, manifest);
    assert_eq!(fixture.inventory().await?, inventory);
    assert!(fixture.store.head(&remote_manifest).await.is_ok());
    Ok(())
}

#[tokio::test]
async fn repairs_unuploaded_manifest_encoding_and_preserves_receipted_bytes() -> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.capture("position", 1_000, 1_001)?;
    fixture.compact()?;
    let (job, manifest) = fixture.prepare(fixture.day).await?;
    fixture.prepare(fixture.day.succ_opt().unwrap()).await?;

    let path = fixture.data().join("outbox").join(&job.manifest_key);
    let pretty = serde_json::to_vec_pretty(&manifest)?;
    let compact = serde_json::to_vec(&manifest)?;
    assert_ne!(pretty, compact);
    assert_eq!(fs::read(&path)?, pretty);

    // The same immutable key may already have been written by an earlier
    // publisher even though this journal has no local receipt for it.
    let remote = ObjectPath::parse(&job.manifest_key)?;
    fixture.store.put(&remote, pretty.clone().into()).await?;
    assert!(receipt(&fixture.journal, &job.manifest_key)?.is_none());
    fs::write(&path, &compact)?;
    assert!(
        prepare_compatibility(
            fixture.data(),
            &fixture.config,
            Some(fixture.destination.as_ref()),
        )
        .await?
    );
    assert_eq!(fs::read(&path)?, pretty);

    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 2);
    assert_eq!(fixture.committed(fixture.day).await?, manifest);
    for file in &manifest.files {
        let key = ObjectPath::parse(&file.canonical_key)?;
        let hash_and_size = remote_hash(&fixture.store, &key).await?;
        assert_eq!(hash_and_size, (file.sha256.clone(), file.bytes));
    }
    assert!(
        !prepare_compatibility(
            fixture.data(),
            &fixture.config,
            Some(fixture.destination.as_ref()),
        )
        .await?
    );

    let verified =
        receipt(&fixture.journal, &job.manifest_key)?.context("manifest upload receipt missing")?;
    assert_eq!(verified.sha256, sha256(&pretty));
    fs::write(&path, &compact)?;
    assert!(
        prepare_compatibility(
            fixture.data(),
            &fixture.config,
            Some(fixture.destination.as_ref()),
        )
        .await
        .is_err()
    );
    assert_eq!(fs::read(&path)?, compact);
    let replayed = receipt(&fixture.journal, &job.manifest_key)?
        .context("repair removed the original receipt")?;
    assert_eq!(replayed.sha256, verified.sha256);
    assert_eq!(
        fixture.store.get(&remote).await?.bytes().await?.as_ref(),
        pretty
    );
    Ok(())
}

#[tokio::test]
async fn replacement_inventory_preserves_commit_order_and_counts_each_day_once() -> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.capture("position", 1_000, 1_001)?;
    fixture.compact()?;
    let (_, mut first) = fixture.prepare(fixture.day).await?;
    let mut later = first.clone();
    later.date = first.date.succ_opt().unwrap();
    later.feeds[0].agency_name = "Later name".into();
    later.files[0].rows = 10;

    let key = format!("{PUBLISHED_PREFIX}{AGENCY}:{}", first.date);
    let later_key = format!("{PUBLISHED_PREFIX}{AGENCY}:{}", later.date);
    fixture
        .journal
        .set_state(&key, &serde_json::to_string(&first)?)?;
    fixture
        .journal
        .set_state(&later_key, &serde_json::to_string(&later)?)?;

    first.feeds[0].agency_name = "Earliest name".into();
    first.files[0].rows = 20;
    let rows = inventory_with_commit(fixture.data(), &key, &serde_json::to_string(&first)?)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["agency_name"], "Earliest name");
    assert_eq!(rows[0]["date_min"], first.date.to_string());
    assert_eq!(rows[0]["date_max"], later.date.to_string());
    assert_eq!(rows[0]["total_records"], 30);
    Ok(())
}

#[tokio::test]
async fn empty_replacement_removes_the_stale_alias_and_preserves_the_immutable_generation()
-> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.capture("position", 1_000, 1_001)?;
    fixture.compact()?;
    let (old_job, old) = fixture.prepare(fixture.day).await?;
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.inventory().await?.len(), 1);
    let [old_file] = old.files.as_slice() else {
        panic!("expected one compatible vehicle file");
    };

    // A new projection version can leave an older alias without a replacement.
    let mut replacement = old.clone();
    replacement.files.clear();
    replacement.generation = sha256(b"new empty projection");
    let manifest_key = format!(
        "manifests/compat/v1/agency={AGENCY}/date={}/{}.json",
        fixture.day, replacement.generation
    );
    raw::durable_write(
        &fixture.data().join("outbox").join(&manifest_key),
        &serde_json::to_vec(&replacement)?,
    )?;
    fixture.journal.set_state(
        &format!("{JOB_PREFIX}{AGENCY}:{}", fixture.day),
        &serde_json::to_string(&ExportJob {
            signature: replacement.generation.clone(),
            manifest_key,
        })?,
    )?;
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.committed(fixture.day).await?, replacement);
    fixture.assert_missing(&old_file.canonical_key).await?;
    assert!(fixture.inventory().await?.is_empty());

    let immutable_file = ObjectPath::parse(&old_file.path)?;
    let bytes = fixture.store.get(&immutable_file).await?.bytes().await?;
    assert_eq!(sha256(&bytes), old_file.sha256);
    let immutable_manifest = ObjectPath::parse(&old_job.manifest_key)?;
    let bytes = fixture
        .store
        .get(&immutable_manifest)
        .await?
        .bytes()
        .await?;
    assert_eq!(serde_json::from_slice::<CompatManifest>(&bytes)?, old);
    assert_eq!(fixture.publish().await?, 0);
    Ok(())
}

#[tokio::test]
async fn corrupt_source_shard_and_wrong_source_sequence_do_not_publish() -> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.capture("position", 1_000, 1_001)?;
    let source = fixture.compact()?;
    fixture.upload().await?;
    let body_shard = source
        .files
        .iter()
        .find(|file| file.table == "snapshot_bodies")
        .context("source body shard missing")?;
    let body_path = fixture.data().join("outbox").join(&body_shard.path);
    let body_key = ObjectPath::parse(&body_shard.path)?;
    let body_bytes = fs::read(&body_path)?;
    let mut corrupt_bytes = body_bytes.clone();
    corrupt_bytes[0] ^= 1;
    fs::remove_file(&body_path)?;
    fixture.store.put(&body_key, corrupt_bytes.into()).await?;
    let error = prepare_compatibility(
        fixture.data(),
        &fixture.config,
        Some(fixture.destination.as_ref()),
    )
    .await
    .unwrap_err();
    assert!(format!("{error:#}").contains("source shard checksum mismatch"));
    assert!(!fixture.data().join(".compat-restore").exists());
    fixture
        .assert_missing(&fixture.commit_key(fixture.day))
        .await?;
    assert_eq!(fixture.watermark()?, None);

    fixture.store.put(&body_key, body_bytes.into()).await?;
    let (job, mut projection) = fixture.prepare(fixture.day).await?;
    let [file] = projection.files.as_slice() else {
        panic!("expected one compatible vehicle file");
    };
    projection.sources[0].last_sequence += 1;
    fs::write(
        fixture.data().join("outbox").join(&job.manifest_key),
        serde_json::to_vec(&projection)?,
    )?;
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 0);
    fixture.assert_missing(&file.canonical_key).await?;
    fixture
        .assert_missing(&fixture.commit_key(fixture.day))
        .await?;
    assert_eq!(fixture.watermark()?, None);
    Ok(())
}

#[tokio::test]
async fn holds_stale_projection_and_advances_watermark_after_both_fetch_days_commit() -> Result<()>
{
    let mut fixture = Fixture::new()?;
    let next = fixture.day.succ_opt().unwrap();
    fixture.capture("cross-midnight", DAY_MS - 2, DAY_MS)?;
    let original = fixture.compact()?;
    fixture.prepare(fixture.day).await?;
    fixture.upload().await?;

    fixture.capture("late", DAY_MS - 1, DAY_MS + 1)?;
    let corrected = fixture.compact()?;
    assert_ne!(corrected.generation, original.generation);
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 0);
    fixture
        .assert_missing(&fixture.commit_key(fixture.day))
        .await?;
    assert_eq!(fixture.watermark()?, None);

    let (_, current) = fixture.prepare(fixture.day).await?;
    assert!(current.files.is_empty());
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.committed(fixture.day).await?, current);
    assert_eq!(fixture.watermark()?, None);

    let (_, tomorrow) = fixture.prepare(next).await?;
    let [file] = tomorrow.files.as_slice() else {
        panic!("expected one file for the next fetch day");
    };
    assert_eq!(file.rows, 2);
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.committed(next).await?, tomorrow);
    assert_eq!(
        fixture.watermark()?,
        Some(corrected.last_sequence.to_string())
    );

    fixture.capture("next-generation", 1_000, 1_001)?;
    let latest = fixture.compact()?;
    fixture.prepare(fixture.day).await?;
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(
        fixture.watermark()?,
        Some(corrected.last_sequence.to_string())
    );

    fixture.prepare(next).await?;
    fixture.upload().await?;
    assert_eq!(fixture.publish().await?, 1);
    assert_eq!(fixture.watermark()?, Some(latest.last_sequence.to_string()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires explicit live B2 opt-in, an isolated source outbox and B2 credentials"]
async fn live_b2_publication() -> Result<()> {
    ensure!(
        std::env::var("GTFSRT_COMPAT_LIVE_B2").as_deref() == Ok("1"),
        "set GTFSRT_COMPAT_LIVE_B2=1 to opt in to live B2 writes"
    );
    let outbox = fs::canonicalize(
        std::env::var_os("GTFSRT_COMPAT_LIVE_SOURCE_ROOT")
            .context("GTFSRT_COMPAT_LIVE_SOURCE_ROOT must name the fixture outbox")?,
    )?;
    ensure!(
        outbox.file_name().is_some_and(|name| name == "outbox"),
        "live fixture must name an outbox directory"
    );
    let data = outbox
        .parent()
        .context("fixture outbox must have a parent")?;
    let report = PathBuf::from(
        std::env::var_os("GTFSRT_COMPAT_LIVE_REPORT")
            .context("GTFSRT_COMPAT_LIVE_REPORT must specify a local report path")?,
    );
    let config = Config::from_toml(include_str!("../../../config/feeds.toml"))?;
    let destination = require_store()?;
    let mut manifests = BTreeMap::new();
    let mut manifests_by_commit = BTreeMap::new();
    for path in raw::list_files(&outbox.join("manifests/compat/v1"))? {
        let manifest: CompatManifest = serde_json::from_slice(&fs::read(&path)?)?;
        let manifest_key = path
            .strip_prefix(&outbox)?
            .to_str()
            .context("fixture manifest key must be UTF-8")?;
        let key = format!("{JOB_PREFIX}{}:{}", manifest.agency, manifest.date);
        let job = ExportJob {
            signature: "live-test".into(),
            manifest_key: manifest_key.into(),
        };
        let commit = format!(
            "compat/v1/commits/agency={}/date={}/manifest.json",
            manifest.agency, manifest.date
        );
        ensure!(
            manifests.insert(key, job).is_none(),
            "fixture must have one compatible manifest per agency and fetch day"
        );
        manifests_by_commit.insert(commit, manifest);
    }
    ensure!(
        manifests_by_commit
            .values()
            .any(|manifest| !manifest.files.is_empty()),
        "live fixture must include at least one compatible Parquet file"
    );

    let prefix = ObjectPath::from("compat/v1/commits");
    let mut existing_commits = destination.store.list(Some(&prefix));
    while let Some(object) = existing_commits.next().await {
        let object = object?;
        ensure!(
            manifests_by_commit.contains_key(object.location.as_ref()),
            "fixture does not cover an existing B2 commit"
        );
    }
    let journal = Journal::open(data)?;
    let mut expected_new = 0;
    for manifest in manifests_by_commit.values() {
        let key = format!("{PUBLISHED_PREFIX}{}:{}", manifest.agency, manifest.date);
        let previous = journal
            .get_state(&key)?
            .map(|value| serde_json::from_str::<CompatManifest>(&value))
            .transpose()?;
        if previous.as_ref() != Some(manifest) {
            expected_new += 1;
        }
    }
    for (key, job) in manifests {
        journal.set_state(&key, &serde_json::to_string(&job)?)?;
    }

    let upload_receipts = upload_outbox(data, Arc::clone(&destination)).await?;
    let newly_published = publish_compatibility(data, &config, Arc::clone(&destination)).await?;
    assert_eq!(newly_published, expected_new);
    let mut verified_files = 0;
    let mut verified_bytes = 0;
    for (key, expected) in &manifests_by_commit {
        let path = ObjectPath::parse(key)?;
        let commit = destination.store.get(&path).await?.bytes().await?;
        assert_eq!(
            &serde_json::from_slice::<CompatManifest>(&commit)?,
            expected
        );
        for file in &expected.files {
            let canonical = ObjectPath::parse(&file.canonical_key)?;
            let (digest, bytes) = remote_hash(destination.store.as_ref(), &canonical).await?;
            assert_eq!(digest, file.sha256);
            assert_eq!(bytes, file.bytes);
            verified_bytes += bytes;
            verified_files += 1;
        }
    }
    let key = ObjectPath::from("compat/v1/inventory.json");
    let bytes = destination.store.get(&key).await?.bytes().await?;
    let remote_inventory: Vec<serde_json::Value> = serde_json::from_slice(&bytes)?;
    let mut expected_inventory = BTreeMap::new();
    for manifest in manifests_by_commit.values() {
        add_to_inventory(&mut expected_inventory, manifest)?;
    }
    assert_eq!(
        remote_inventory,
        expected_inventory.into_values().collect::<Vec<_>>()
    );
    let key = ObjectPath::from("compat/v1/feeds.parquet");
    let bytes = destination.store.get(&key).await?.bytes().await?;
    let catalog = SerializedFileReader::new(bytes)?;
    let catalog_rows = catalog.metadata().file_metadata().num_rows();
    let expected_feeds: usize = config
        .agencies
        .iter()
        .map(|agency| agency.feeds.len())
        .sum();
    assert_eq!(catalog_rows, i64::try_from(expected_feeds)?);
    assert_eq!(publish_compatibility(data, &config, destination).await?, 0);
    let evidence = serde_json::json!({
        "completed_at": Utc::now(),
        "committed_partitions_checked": manifests_by_commit.len(),
        "newly_published_partitions": newly_published,
        "upload_receipts_written": upload_receipts,
        "canonical_files_verified": verified_files,
        "canonical_bytes_verified": verified_bytes,
        "inventory_rows_verified": remote_inventory.len(),
        "feed_catalog_rows_verified": catalog_rows,
        "idempotent_repeat": true
    });
    raw::durable_write(&report, &serde_json::to_vec_pretty(&evidence)?)?;
    Ok(())
}

#[test]
fn reduced_trip_update_days_extend_coverage_without_counting_toward_totals() -> Result<()> {
    let feed = compat::CompatFeed {
        feed_id: "sample-trips".into(),
        feed_name: "Trips".into(),
        feed_type: "trip_updates".into(),
        agency_id: AGENCY.into(),
        agency_name: "Sample".into(),
        system_id: None,
        system_name: None,
        url: "https://example.test/trips.pb".into(),
        base64url: "aHR0cHM6Ly9leGFtcGxlLnRlc3QvdHJpcHMucGI".into(),
        interval_seconds: 30,
        schedule_url: None,
    };
    let file = |date: NaiveDate, table: &str, rows: u64| compat::CompatFile {
        table: table.into(),
        feed_id: feed.feed_id.clone(),
        date,
        path: format!("{table}/{date}.parquet"),
        key: format!("generations/g/{table}/{date}"),
        canonical_key: format!("compat/v1/{table}/{date}"),
        bytes: rows * 10,
        sha256: "0".repeat(64),
        rows,
    };
    let manifest = |date: NaiveDate, files: Vec<compat::CompatFile>| CompatManifest {
        schema_version: 1,
        agency: AGENCY.into(),
        date,
        generation: "g".into(),
        last_sequence: 1,
        sources: Vec::new(),
        feeds: vec![feed.clone()],
        files,
    };
    let full = NaiveDate::from_ymd_opt(2026, 12, 8).unwrap();
    let reduced = full.succ_opt().unwrap();
    let mut entries = BTreeMap::new();
    add_to_inventory(
        &mut entries,
        &manifest(full, vec![file(full, "trip_updates", 7)]),
    )?;
    add_to_inventory(
        &mut entries,
        &manifest(
            reduced,
            compat::REDUCED_TRIP_UPDATE_TABLES
                .iter()
                .map(|table| file(reduced, table, 100))
                .collect(),
        ),
    )?;
    // A day with no trip update files at all does not count.
    add_to_inventory(
        &mut entries,
        &manifest(reduced.succ_opt().unwrap(), Vec::new()),
    )?;
    let rows: Vec<_> = entries.into_values().collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["date_min"], full.to_string());
    assert_eq!(rows[0]["date_max"], reduced.to_string());
    assert_eq!(rows[0]["total_records"], 7);
    assert_eq!(rows[0]["total_bytes"], 70);
    Ok(())
}
