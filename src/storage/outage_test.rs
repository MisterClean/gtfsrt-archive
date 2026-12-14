use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::TryStreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
};
use tokio::sync::Notify;
use tokio::time::timeout;

use super::*;
use crate::model::Capture;

type StoreFuture<'a, T> = BoxFuture<'a, object_store::Result<T>>;
type StoreStream<T> = BoxStream<'static, object_store::Result<T>>;

#[derive(Debug, Default)]
struct OutageStore {
    memory: InMemory,
    available: AtomicBool,
    write_blocked: Notify,
    release_write: Notify,
    successful_writes: Mutex<Vec<ObjectPath>>,
}

impl fmt::Display for OutageStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("outage fixture")
    }
}

impl ObjectStore for OutageStore {
    fn put_opts<'a, 'b, 'work>(
        &'a self,
        path: &'b ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreFuture<'work, PutResult>
    where
        'a: 'work,
        'b: 'work,
        Self: 'work,
    {
        Box::pin(async move {
            if !self.available.load(Ordering::SeqCst) {
                self.write_blocked.notify_one();
                self.release_write.notified().await;
                return Err(object_store::Error::Generic {
                    store: "outage fixture",
                    source: io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "injected storage outage",
                    )
                    .into(),
                });
            }
            let result = self.memory.put_opts(path, payload, options).await?;
            self.successful_writes.lock().unwrap().push(path.clone());
            Ok(result)
        })
    }

    fn put_multipart_opts<'a, 'b, 'work>(
        &'a self,
        path: &'b ObjectPath,
        options: PutMultipartOptions,
    ) -> StoreFuture<'work, Box<dyn MultipartUpload>>
    where
        'a: 'work,
        'b: 'work,
        Self: 'work,
    {
        self.memory.put_multipart_opts(path, options)
    }

    fn get_opts<'a, 'b, 'work>(
        &'a self,
        path: &'b ObjectPath,
        options: GetOptions,
    ) -> StoreFuture<'work, GetResult>
    where
        'a: 'work,
        'b: 'work,
        Self: 'work,
    {
        self.memory.get_opts(path, options)
    }

    fn delete_stream(&self, locations: StoreStream<ObjectPath>) -> StoreStream<ObjectPath> {
        self.memory.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> StoreStream<ObjectMeta> {
        self.memory.list(prefix)
    }

    fn list_with_delimiter<'a, 'b, 'work>(
        &'a self,
        prefix: Option<&'b ObjectPath>,
    ) -> StoreFuture<'work, ListResult>
    where
        'a: 'work,
        'b: 'work,
        Self: 'work,
    {
        self.memory.list_with_delimiter(prefix)
    }

    fn copy_opts<'a, 'b, 'c, 'work>(
        &'a self,
        from: &'b ObjectPath,
        to: &'c ObjectPath,
        options: CopyOptions,
    ) -> StoreFuture<'work, ()>
    where
        'a: 'work,
        'b: 'work,
        'c: 'work,
        Self: 'work,
    {
        self.memory.copy_opts(from, to, options)
    }
}

const FIRST_BODY: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x01";
const SECOND_BODY: &[u8] = b"\x0a\x07\x0a\x032.0\x18\x02";

fn record(attempt: &str, scheduled: i64, timestamp: u64, payload: &[u8]) -> Capture {
    Capture {
        attempt_id: attempt.to_owned(),
        agency_id: "sample".to_owned(),
        feed_id: "sample-alerts".to_owned(),
        config_version: "test".to_owned(),
        scheduled_at: scheduled,
        started_at: Some(scheduled),
        completed_at: scheduled + 1,
        outcome: "success".to_owned(),
        http_status: Some(200),
        error_category: None,
        validation_status: "valid".to_owned(),
        feed_timestamp: Some(timestamp),
        gtfs_rt_version: Some("2.0".to_owned()),
        incrementality: None,
        etag: None,
        last_modified: None,
        content_type: None,
        content_encoding: None,
        payload_length: Some(payload.len() as u64),
        payload_sha256: Some(sha256(payload)),
        entity_count: Some(0),
        collector_version: "test".to_owned(),
        schema_version: 1,
    }
}

#[tokio::test]
async fn storage_outage_keeps_collection_durable_and_upload_recovers_exactly_once() -> Result<()> {
    check_outage(false).await
}

#[tokio::test]
async fn bundle_outage_allows_live_commits_and_resumes_in_sequence() -> Result<()> {
    check_outage(true).await
}

async fn check_outage(bundles: bool) -> Result<()> {
    let data = tempfile::tempdir()?;
    let outbox = data.path().join("outbox");
    let store = Arc::new(OutageStore::default());
    let destination = Arc::new(UploadDestination {
        store: Box::new(Arc::clone(&store)),
        fingerprint: sha256(b"outage-fixture-destination"),
    });
    let mut journal = Journal::open(data.path())?;
    if bundles {
        raw::request_bundles(data.path())?;
    }
    let first = record("first", 1_000, 1, FIRST_BODY);
    journal.commit(&first, Some(FIRST_BODY))?;
    assert_eq!(raw::export_page(&journal, &outbox)?, 1);
    let first_page = raw::list_files(&outbox)?;
    assert_eq!(first_page.len(), 2);

    let uploader = tokio::spawn({
        let path = data.path().to_owned();
        let destination = Arc::clone(&destination);
        async move { upload_outbox(&path, destination).await }
    });
    timeout(Duration::from_secs(10), store.write_blocked.notified()).await?;
    let second = record("second", 31_000, 2, SECOND_BODY);
    let mut unchanged = record("unchanged", 61_000, 2, SECOND_BODY);
    unchanged.outcome = "unchanged".to_owned();
    unchanged.http_status = Some(304);
    journal.commit(&second, Some(SECOND_BODY))?;
    journal.commit(&unchanged, None)?;
    assert_eq!(journal.captures_after(0, 4)?.len(), 3);
    assert!(journal.get_state("raw_uploaded_sequence")?.is_none());
    assert!(
        store
            .memory
            .list(None)
            .try_collect::<Vec<_>>()
            .await?
            .is_empty()
    );
    store.release_write.notify_one();
    let error = timeout(Duration::from_secs(10), uploader)
        .await??
        .unwrap_err();
    assert!(format!("{error:#}").contains("injected storage outage"));
    assert!(journal.get_state("raw_uploaded_sequence")?.is_none());
    for file in first_page {
        let key = file
            .strip_prefix(&outbox)?
            .to_str()
            .context("invalid fixture path")?;
        assert!(receipt(&journal, key)?.is_none());
        assert!(file.is_file());
    }

    drop(journal);
    let journal = Journal::open(data.path())?;
    assert_eq!(journal.captures_after(0, 4)?.len(), 3);
    assert_eq!(raw::export_page(&journal, &outbox)?, 2);
    assert_eq!(raw::export_page(&journal, &outbox)?, 0);
    store.available.store(true, Ordering::SeqCst);
    assert_eq!(
        upload_outbox(data.path(), Arc::clone(&destination)).await?,
        4
    );
    assert_eq!(upload_outbox(data.path(), destination).await?, 0);
    assert_eq!(
        journal.get_state("raw_uploaded_sequence")?.as_deref(),
        Some("3")
    );

    let writes = store.successful_writes.lock().unwrap().clone();
    assert_eq!(writes.len(), 4);
    assert_eq!(writes.iter().collect::<BTreeSet<_>>().len(), writes.len());

    let mut restored = BTreeMap::new();
    let prefix = ObjectPath::from(if bundles {
        "manifests/raw/v2"
    } else {
        "manifests/raw/v1"
    });
    for item in store
        .memory
        .list(Some(&prefix))
        .try_collect::<Vec<_>>()
        .await?
    {
        let bytes = store.memory.get(&item.location).await?.bytes().await?;
        let verified =
            receipt(&journal, item.location.as_ref())?.context("manifest receipt missing")?;
        assert_eq!(verified.sha256, sha256(&bytes));
        let manifest: raw::RawManifest =
            serde_json::from_reader(zstd::stream::read::Decoder::new(bytes.as_ref())?)?;
        let mut payloads = BTreeMap::new();
        for file in manifest.files {
            let key = ObjectPath::parse(file.path)?;
            assert!(
                writes.iter().position(|write| write == &key).unwrap()
                    < writes
                        .iter()
                        .position(|write| write == &item.location)
                        .unwrap()
            );
            let bytes = store.memory.get(&key).await?.bytes().await?;
            assert_eq!(sha256(&bytes), file.sha256);
            assert_eq!(bytes.len() as u64, file.bytes);
            payloads.extend(raw::decode(&bytes)?);
        }
        for capture in manifest.captures {
            let hash = capture
                .payload_sha256
                .as_deref()
                .context("capture hash missing")?;
            let body = payloads
                .get(hash)
                .context("capture body missing from committed pack")?;
            assert_eq!(capture.payload_length, Some(body.len() as u64));
            if capture.attempt_id == "unchanged" {
                assert_eq!(capture.outcome, "unchanged");
                assert_eq!(capture.http_status, Some(304));
            }
            assert!(restored.insert(capture.attempt_id, body.clone()).is_none());
        }
    }
    assert_eq!(
        restored,
        BTreeMap::from([
            ("first".to_owned(), FIRST_BODY.to_vec()),
            ("second".to_owned(), SECOND_BODY.to_vec()),
            ("unchanged".to_owned(), SECOND_BODY.to_vec()),
        ])
    );
    Ok(())
}
