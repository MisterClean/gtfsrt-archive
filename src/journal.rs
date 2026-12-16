mod compact;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use chrono::{NaiveDate, Utc};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::{Capture, sha256};
use crate::monitoring::Shard;

#[cfg(all(test, unix))]
mod crash_tests;

const JOURNAL_SCHEMA_VERSION: i64 = 1;
const BUSY_TIMEOUT: Duration = Duration::from_secs(10);
const WAL_LOCK_POLL: Duration = Duration::from_millis(50);
const MAX_GC_BATCH: usize = 16;
const EVICTION_BATCH: i64 = 64;
const CLEANUP_PAUSE: Duration = Duration::from_millis(5);
const ACTIVE_EVICTION: &str = "cache.active_eviction";
const MAX_GC_QUEUE: i64 = 100_000;
const MINUTE_MS: i64 = 60_000;
const HEALTH_GROUPS: &str = "
    json_extract(record, '$.outcome') AS outcome,
    COALESCE(CASE WHEN json_extract(record, '$.outcome') = 'skipped'
                  THEN json_extract(record, '$.error_category') END, '') AS gap";
const HEALTH_COUNTS: &str = "
    1 AS attempts,
    json_extract(record, '$.started_at') IS NOT NULL AS starts,
    CASE WHEN json_extract(record, '$.started_at') - scheduled_at BETWEEN 0 AND 5000 THEN 1 ELSE 0 END AS on_time,
    CASE WHEN json_extract(record, '$.started_at') - scheduled_at > 5000 THEN 1 ELSE 0 END AS late,
    CASE WHEN json_extract(record, '$.validation_status') = 'valid'
          AND json_extract(record, '$.entity_count') = 0 THEN 1 ELSE 0 END AS empty,
    COALESCE(json_extract(record, '$.payload_length'), 0) AS payload_bytes";
// During a partial eviction or restore, the rollup owns the original sequences.
// Drive this lookup from the small marker table. Normally every probe of
// captures_agency_scheduled is empty. Late arrivals have higher sequences.
pub(crate) const RESTORING_SEQUENCES: &str = "
    SELECT restored.sequence FROM evicted_partitions AS marker
    CROSS JOIN captures AS restored
    WHERE restored.agency_id = marker.agency
      AND restored.scheduled_at >= marker.start_at AND restored.scheduled_at < marker.end_at
      AND restored.sequence <= marker.last_sequence";

// SQLite matches expression indexes syntactically. Keep the index and the
// aggregate in sync, including the sentinel for a malformed receipt. Bad
// receipts must fail health checks without preventing journal startup.
const RECEIPT_BYTES: &str =
    "CASE WHEN json_valid(value) THEN json_extract(value, '$.bytes') ELSE -1 END";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EvictedPartition {
    pub agency: String,
    pub date: NaiveDate,
    pub manifest_key: String,
    pub manifest_sha256: String,
    pub last_sequence: i64,
    pub capture_count: u64,
}

#[derive(Debug, Default, Serialize)]
pub struct CaptureHealth {
    pub total_captures: u64,
    pub last_scheduled_at: Option<i64>,
    pub attempts: u64,
    pub request_starts: u64,
    pub on_time_starts: u64,
    pub late_starts: u64,
    pub empty_feeds: u64,
    pub observed_payload_bytes: u64,
    pub outcomes: BTreeMap<String, u64>,
    pub gap_categories: BTreeMap<String, u64>,
}

pub struct Journal {
    db: Connection,
    spool: PathBuf,
    #[cfg(test)]
    allow_test_restore_space: bool,
    #[cfg(all(test, unix))]
    crash_boundary: Option<crash_tests::Boundary>,
}

fn enable_wal(db: &Connection, wait: Duration) -> Result<()> {
    let started = Instant::now();
    db.busy_timeout(WAL_LOCK_POLL)
        .context("configure SQLite WAL bootstrap lock wait")?;
    loop {
        let mode = (|| {
            let mode: String = db.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
            if mode == "wal" {
                return Ok(mode);
            }
            db.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get::<_, String>(0))
        })();
        match mode {
            Ok(mode) => {
                ensure!(
                    mode == "wal",
                    "SQLite retained {mode} journal mode instead of WAL"
                );
                break;
            }
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                // Changing modes can fail immediately if another opener holds a
                // rollback-mode lock. Reread the mode in case that process won.
                let remaining = wait.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return Err(error)
                        .context("establish SQLite WAL mode before the startup deadline");
                }
                std::thread::sleep(WAL_LOCK_POLL.min(remaining));
            }
            Err(error) => return Err(error).context("establish SQLite WAL mode"),
        }
    }
    db.busy_timeout(BUSY_TIMEOUT)
        .context("configure archive journal transaction lock wait")?;
    Ok(())
}

fn initialize_schema(db: &mut Connection) -> Result<()> {
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == JOURNAL_SCHEMA_VERSION {
        return Ok(());
    }
    let transaction = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .context("begin archive journal schema migration")?;
    let version: i64 = transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        version == 0 || version == JOURNAL_SCHEMA_VERSION,
        "unsupported journal schema version {version}"
    );
    if version == 0 {
        transaction.execute_batch(
            "CREATE TABLE IF NOT EXISTS captures (
                 sequence INTEGER PRIMARY KEY,
                 attempt_id TEXT NOT NULL UNIQUE,
                 agency_id TEXT NOT NULL,
                 feed_id TEXT NOT NULL,
                 scheduled_at INTEGER NOT NULL,
                 record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS captures_scheduled ON captures(scheduled_at, sequence);
             CREATE INDEX IF NOT EXISTS captures_agency_scheduled
                 ON captures(agency_id, scheduled_at, sequence);
             CREATE INDEX IF NOT EXISTS captures_feed_scheduled ON captures(feed_id, scheduled_at);
             CREATE TABLE IF NOT EXISTS pending_attempts (
                 feed_id TEXT PRIMARY KEY,
                 attempt_id TEXT NOT NULL UNIQUE,
                 record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE INDEX captures_payload_hash ON captures(json_extract(record, '$.payload_sha256'))
                 WHERE json_extract(record, '$.payload_sha256') IS NOT NULL;
             CREATE TABLE capture_sequence (
                 singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                 high_water INTEGER NOT NULL CHECK(high_water >= 0)
             );
             INSERT INTO capture_sequence
                 SELECT 1, MAX(COALESCE((SELECT MAX(sequence) FROM captures), 0),
                               COALESCE((SELECT MAX(CAST(value AS INTEGER)) FROM state
                                         WHERE key IN ('raw_export_sequence', 'raw_uploaded_sequence')), 0));
             CREATE TABLE feed_schedule_watermarks (
                 feed_id TEXT PRIMARY KEY,
                 scheduled_at INTEGER NOT NULL
             );
             INSERT INTO feed_schedule_watermarks
                 SELECT feed_id, MAX(scheduled_at) FROM captures GROUP BY feed_id;
             CREATE TRIGGER captures_update_watermarks AFTER INSERT ON captures BEGIN
                 UPDATE capture_sequence SET high_water = MAX(high_water, NEW.sequence)
                     WHERE singleton = 1;
                 INSERT INTO feed_schedule_watermarks(feed_id, scheduled_at)
                     VALUES (NEW.feed_id, NEW.scheduled_at)
                     ON CONFLICT(feed_id) DO UPDATE
                         SET scheduled_at = MAX(scheduled_at, excluded.scheduled_at);
             END;
             CREATE TABLE evicted_partitions (
                 date TEXT NOT NULL,
                 agency TEXT NOT NULL,
                 start_at INTEGER NOT NULL,
                 end_at INTEGER NOT NULL,
                 last_sequence INTEGER NOT NULL,
                 capture_count INTEGER NOT NULL,
                 record TEXT NOT NULL,
                 PRIMARY KEY (date, agency)
             );
             CREATE INDEX evicted_agency ON evicted_partitions(agency, start_at);
             CREATE TABLE evicted_health (
                 date TEXT NOT NULL,
                 agency TEXT NOT NULL,
                 minute_at INTEGER NOT NULL,
                 outcome TEXT NOT NULL,
                 gap TEXT NOT NULL,
                 attempts INTEGER NOT NULL,
                 starts INTEGER NOT NULL,
                 on_time INTEGER NOT NULL,
                 late INTEGER NOT NULL,
                 empty INTEGER NOT NULL,
                 payload_bytes INTEGER NOT NULL,
                 PRIMARY KEY (date, agency, minute_at, outcome, gap)
             );
             CREATE INDEX health_minute ON evicted_health(minute_at);
             CREATE TABLE payload_gc (hash TEXT NOT NULL UNIQUE);",
        )?;
        transaction.pragma_update(None, "user_version", JOURNAL_SCHEMA_VERSION)?;
    }
    transaction
        .commit()
        .context("initialize archive journal schema")
}

impl Journal {
    /// Build optional covering indexes before starting the collector. These
    /// are additive so read-only tools and older v1 journals still work.
    pub fn prepare_health_indexes(&self) -> Result<()> {
        self.db
            .execute_batch(&format!(
                "CREATE INDEX IF NOT EXISTS captures_health ON captures(
                scheduled_at, agency_id,
                json_extract(record, '$.outcome'), json_extract(record, '$.error_category'),
                json_extract(record, '$.started_at'), json_extract(record, '$.validation_status'),
                json_extract(record, '$.entity_count'), json_extract(record, '$.payload_length')
             );
             CREATE INDEX IF NOT EXISTS uploaded_health ON state({RECEIPT_BYTES})
                WHERE key LIKE 'uploaded:%';"
            ))
            .context("index capture and upload health fields")
    }

    pub fn uploaded_bytes(&self) -> Result<u64> {
        let (total, minimum): (i64, Option<i64>) = self.db.query_row(
            &format!(
                "SELECT COALESCE(SUM({RECEIPT_BYTES}), 0), MIN({RECEIPT_BYTES})
                      FROM state WHERE key LIKE 'uploaded:%'"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        ensure!(
            minimum.is_none_or(|bytes| bytes >= 0),
            "invalid upload receipt"
        );
        Ok(u64::try_from(total)?)
    }

    pub fn open(data_dir: &Path) -> Result<Self> {
        create_directory(data_dir)?;
        let spool = data_dir.join("payloads");
        create_directory(&spool)?;
        let mut db =
            Connection::open(data_dir.join("archive.sqlite")).context("open archive journal")?;
        enable_wal(&db, BUSY_TIMEOUT)?;
        db.pragma_update(None, "cache_size", -1024)?;
        db.pragma_update(None, "synchronous", "FULL")
            .context("configure full durability for archive journal")?;
        initialize_schema(&mut db).context("prepare archive journal schema")?;
        sync_directory(data_dir)?;
        Ok(Self {
            db,
            spool,
            #[cfg(test)]
            allow_test_restore_space: false,
            #[cfg(all(test, unix))]
            crash_boundary: None,
        })
    }

    pub fn open_readonly(data_dir: &Path) -> Result<Self> {
        let db = Connection::open_with_flags(
            data_dir.join("archive.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .context("open read-only archive journal")?;
        let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        ensure!(
            version == JOURNAL_SCHEMA_VERSION,
            "archive journal schema is not ready"
        );
        Ok(Self {
            db,
            spool: data_dir.join("payloads"),
            #[cfg(test)]
            allow_test_restore_space: false,
            #[cfg(all(test, unix))]
            crash_boundary: None,
        })
    }

    pub(crate) fn spool_capacity(&self) -> Result<u64> {
        fs2::total_space(&self.spool).context("query local spool capacity")
    }

    pub(crate) fn spool_available(&self) -> Result<u64> {
        fs2::available_space(&self.spool).context("query available local spool space")
    }

    /// Delete unfinished staging files after acquiring the exclusive collector lock.
    /// A fully published orphan remains available for reuse by its content hash.
    pub(crate) fn recover_spool(&self) -> Result<()> {
        let _lock = self.exclusive_cache_lock()?;
        let staging = self.spool.join(".staging");
        create_directory(&staging)?;
        let mut removed = 0;
        for entry in fs::read_dir(&staging).context("list unfinished spool writes")? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                fs::remove_file(entry.path()).context("remove unfinished spool write")?;
                removed += 1;
            }
        }
        if removed > 0 {
            sync_directory(&staging)?;
            tracing::warn!(removed, "removed unfinished payload staging files");
        }
        Ok(())
    }

    pub fn commit(&mut self, capture: &Capture, payload: Option<&[u8]>) -> Result<()> {
        self.commit_with_state(capture, payload, None)
    }

    /// Persist an attempt's identity so a crash cannot erase the record of a possible request.
    pub(crate) fn reserve_attempt(&self, capture: &Capture) -> Result<()> {
        // Queue behind partition eviction before SQLite's busy timer starts.
        // The collector checks the slot deadline again after reservation.
        let started = Instant::now();
        let lock = self.shared_cache_lock()?;
        let waited = started.elapsed();
        let record = serde_json::to_string(capture)?;
        self.db
            .execute(
                "INSERT INTO pending_attempts (feed_id, attempt_id, record) VALUES (?1, ?2, ?3)",
                params![capture.feed_id, capture.attempt_id, record],
            )
            .context("reserve capture attempt")?;
        drop(lock);
        if started.elapsed() >= Duration::from_millis(250) {
            tracing::warn!(
                feed = %capture.feed_id,
                lock_wait_ms = waited.as_millis() as u64,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "slow capture reservation"
            );
        }
        Ok(())
    }

    pub(crate) fn recover_pending(&mut self, recovered_at: i64) -> Result<()> {
        // Reserve the writer before reading pending attempts. A deferred read
        // upgraded to a write can return SQLITE_BUSY without honoring the timeout.
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("begin pending-attempt recovery transaction")?;
        let records = {
            let mut statement = transaction
                .prepare("SELECT record FROM pending_attempts")
                .context("prepare pending-attempt recovery query")?;
            let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .context("read pending attempts for recovery")?
        };
        for record in &records {
            let mut capture = decode_capture(record)?;
            capture.completed_at = recovered_at;
            capture.error_category = Some("interrupted".to_owned());
            insert_capture(&transaction, &capture).context("record interrupted attempt")?;
        }
        if !records.is_empty() {
            transaction
                .execute("DELETE FROM pending_attempts", [])
                .context("clear recovered attempts")?;
        }
        transaction
            .commit()
            .context("commit interrupted attempts")?;
        if !records.is_empty() {
            tracing::warn!(
                count = records.len(),
                "recorded interrupted capture attempts"
            );
        }
        Ok(())
    }

    pub(crate) fn commit_with_state(
        &mut self,
        capture: &Capture,
        payload: Option<&[u8]>,
        state: Option<(&str, &str)>,
    ) -> Result<()> {
        let _lock = self.publication_lock(payload.is_some())?;
        let added = match (&capture.payload_sha256, capture.payload_length, payload) {
            (Some(hash), Some(length), Some(payload)) => {
                self.store_verified_payload(hash, length, payload)?
            }
            (Some(hash), Some(length), None) => {
                let body = self.read_payload(hash)?;
                ensure!(
                    body.len() as u64 == length,
                    "referenced payload length mismatch"
                );
                None
            }
            (None, None, None) => None,
            _ => anyhow::bail!("incomplete capture payload metadata"),
        };
        let transaction = self.db.transaction()?;
        insert_capture(&transaction, capture)?;
        save_allocation(&transaction, added)?;
        transaction.execute(
            "DELETE FROM pending_attempts WHERE attempt_id = ?1",
            [&capture.attempt_id],
        )?;
        if let Some((key, value)) = state {
            write_state(&transaction, key, value)?;
        }
        #[cfg(all(test, unix))]
        if self.crash_boundary == Some(crash_tests::Boundary::BeforeJournalCommit) {
            crash_tests::pause_at_boundary()?;
        }
        transaction
            .commit()
            .context("commit capture to archive journal")?;
        #[cfg(all(test, unix))]
        if self.crash_boundary == Some(crash_tests::Boundary::AfterJournalCommit) {
            crash_tests::pause_at_boundary()?;
        }
        Ok(())
    }

    fn open_cache_lock(&self) -> Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.spool.join(".cache.lock"))
            .context("open local cache lock")
    }

    pub(crate) fn shared_cache_lock(&self) -> Result<File> {
        let lock = self.open_cache_lock()?;
        fs2::FileExt::lock_shared(&lock).context("lock local cache for payload publication")?;
        Ok(lock)
    }

    fn exclusive_cache_lock(&self) -> Result<File> {
        let lock = self.open_cache_lock()?;
        fs2::FileExt::lock_exclusive(&lock).context("lock local cache for cleanup")?;
        Ok(lock)
    }

    // Serialize directory changes with inventory and cleanup. Operations
    // that only reference an existing body can still proceed concurrently.
    fn publication_lock(&self, writes_payload: bool) -> Result<File> {
        if writes_payload {
            self.exclusive_cache_lock()
        } else {
            self.shared_cache_lock()
        }
    }

    fn store_verified_payload(
        &self,
        hash: &str,
        length: u64,
        payload: &[u8],
    ) -> Result<Option<(PathBuf, Shard)>> {
        ensure!(
            payload.len() as u64 == length,
            "capture payload length mismatch"
        );
        ensure!(sha256(payload) == hash, "capture payload hash mismatch");
        self.store_payload(hash, payload)
    }

    pub(crate) fn commit_gaps(
        &mut self,
        captures: &[Capture],
        state: Option<(&str, &str)>,
    ) -> Result<()> {
        let _lock = self.shared_cache_lock()?;
        let transaction = self.db.transaction()?;
        for capture in captures {
            ensure!(
                capture.started_at.is_none()
                    && capture.payload_sha256.is_none()
                    && capture.payload_length.is_none(),
                "invalid capture in gap batch"
            );
            insert_capture(&transaction, capture)?;
        }
        if let Some((key, value)) = state {
            write_state(&transaction, key, value)?;
        }
        transaction
            .commit()
            .context("commit skipped slots to archive journal")
    }

    /// Whether unsettled offline slots may still change the half-open range.
    pub fn offline_recovery_pending(&self, start_ms: i64, end_ms: i64) -> Result<bool> {
        ensure!(
            start_ms < end_ms,
            "offline recovery check needs a nonempty range"
        );
        Ok(self.db.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM state, json_each(
                    CASE WHEN state.key GLOB 'collector.recovery.*' THEN state.value ELSE '[]' END
                ) AS gap
                WHERE state.key GLOB 'collector.recovery.*'
                  AND json_extract(gap.value, '$.next_at') < ?2
                  AND json_extract(gap.value, '$.end_at') > ?1
             )",
            params![start_ms, end_ms],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn next_recovery_state(&self, after: &str) -> Result<Option<(String, String)>> {
        Ok(self
            .db
            .query_row(
                "SELECT key,value FROM state
             WHERE key GLOB 'collector.recovery.*' AND key > ?1 AND value != '[]'
             ORDER BY key LIMIT 1",
                [after],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    fn store_payload(&self, hash: &str, payload: &[u8]) -> Result<Option<(PathBuf, Shard)>> {
        let destination = self.payload_path(hash)?;
        let shard = destination.parent().context("payload path has no parent")?;
        if destination.try_exists()? {
            ensure!(
                self.read_payload(hash)? == payload,
                "existing payload differs for {hash}"
            );
            sync_directory(shard)?;
            return Ok(None);
        }

        create_directory(shard)?;
        let staging = self.spool.join(".staging");
        create_directory(&staging)?;
        let temporary = staging.join(Uuid::new_v4().to_string());
        let mut added = None;
        let result = (|| -> Result<()> {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            let mut writer = zstd::stream::Encoder::new(file, 3)?;
            writer.write_all(payload)?;
            #[cfg(all(test, unix))]
            if self.crash_boundary == Some(crash_tests::Boundary::DuringTemporaryWrite) {
                writer.flush()?;
                crash_tests::pause_at_boundary()?;
            }
            let file = writer.finish()?;
            file.sync_all()?;
            let tracked = track_allocation(&self.db, shard, |entry| entry.add(&file.metadata()?));
            match fs::hard_link(&temporary, &destination) {
                Ok(()) => added = tracked.map(|entry| (shard.to_owned(), entry)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    ensure!(
                        self.read_payload(hash)? == payload,
                        "existing payload differs for {hash}"
                    );
                }
                Err(error) => return Err(error.into()),
            }
            sync_directory(shard)
        })();
        let cleanup = fs::remove_file(temporary);
        result.with_context(|| format!("persist payload {hash}"))?;
        cleanup.context("remove payload staging file")?;
        Ok(added)
    }

    fn payload_path(&self, hash: &str) -> Result<PathBuf> {
        payload_path(&self.spool, hash)
    }

    pub fn read_payload(&self, hash: &str) -> Result<Vec<u8>> {
        self.read_payload_inner(hash, false)
    }

    pub(crate) fn read_payload_for_export(&self, hash: &str) -> Result<Vec<u8>> {
        self.read_payload_inner(hash, true)
    }

    fn read_payload_inner(&self, hash: &str, release_after_read: bool) -> Result<Vec<u8>> {
        let file =
            File::open(self.payload_path(hash)?).with_context(|| format!("open payload {hash}"))?;
        let payload = zstd::stream::decode_all(&file)
            .with_context(|| format!("decompress payload {hash}"))?;
        ensure!(sha256(&payload) == hash, "corrupt payload {hash}");
        if release_after_read {
            crate::release_file_cache(&file);
        }
        Ok(payload)
    }

    /// Captures scheduled in the half-open interval, ordered by time and journal sequence.
    pub fn captures(&self, start_ms: i64, end_ms: i64) -> Result<Vec<Capture>> {
        let mut statement = self.db.prepare(
            "SELECT sequence, record FROM captures WHERE scheduled_at >= ?1 AND scheduled_at < ?2
             ORDER BY scheduled_at, sequence",
        )?;
        let mut reader = compact::PageReader::default();
        let records = statement.query_map(params![start_ms, end_ms], read_sequenced_capture)?;
        records
            .map(|result| {
                let (seq, record) = result?;
                reader.decode(self, seq, &record)
            })
            .collect()
    }

    pub fn captures_after(&self, sequence: i64, limit: usize) -> Result<Vec<(i64, Capture)>> {
        let limit = i64::try_from(limit).context("capture page size exceeds supported range")?;
        let mut statement = self.db.prepare(
            "SELECT sequence, record FROM captures WHERE sequence > ?1 ORDER BY sequence LIMIT ?2",
        )?;
        let records = statement.query_map(params![sequence, limit], read_sequenced_capture)?;
        let mut reader = compact::PageReader::default();
        records
            .map(|result| {
                let (seq, record) = result?;
                Ok((seq, reader.decode(self, seq, &record)?))
            })
            .collect()
    }

    pub fn captures_in_range_after(
        &self,
        start_ms: i64,
        end_ms: i64,
        agency_id: Option<&str>,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<(i64, Capture)>> {
        let limit = i64::try_from(limit).context("capture page size exceeds supported range")?;
        let query = if agency_id.is_some() {
            "SELECT sequence, record FROM captures
             WHERE scheduled_at >= ?1 AND scheduled_at < ?2 AND sequence > ?3 AND agency_id = ?5
             ORDER BY sequence LIMIT ?4"
        } else {
            "SELECT sequence, record FROM captures
             WHERE scheduled_at >= ?1 AND scheduled_at < ?2 AND sequence > ?3
             ORDER BY sequence LIMIT ?4"
        };
        let mut statement = self.db.prepare(query)?;
        let start_end_cursor_limit = params![start_ms, end_ms, after_sequence, limit];
        let mut rows = if let Some(agency_id) = agency_id {
            statement.query(params![start_ms, end_ms, after_sequence, limit, agency_id])?
        } else {
            statement.query(start_end_cursor_limit)?
        };
        let mut captures = Vec::new();
        let mut reader = compact::PageReader::default();
        while let Some(row) = rows.next()? {
            let (seq, record) = read_sequenced_capture(row)?;
            captures.push((seq, reader.decode(self, seq, &record)?));
        }
        Ok(captures)
    }

    pub fn latest_sequence(&self) -> Result<i64> {
        Ok(self.db.query_row(
            "SELECT high_water FROM capture_sequence WHERE singleton = 1",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn last_scheduled(&self, feed_id: &str) -> Result<Option<i64>> {
        Ok(self
            .db
            .query_row(
                "SELECT scheduled_at FROM feed_schedule_watermarks WHERE feed_id = ?1",
                [feed_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.db
    }

    pub fn get_state(&self, key: &str) -> Result<Option<String>> {
        read_state(&self.db, key)
    }

    pub fn set_state(&self, key: &str, value: &str) -> Result<()> {
        write_state(&self.db, key, value)
    }

    /// Verify every receipt up to the proposed handoff, without pausing polls
    /// or reading old payload files. The maintenance lock excludes other exporters.
    pub(crate) fn verify_legacy_chain(&self, through: i64) -> Result<()> {
        let mut stmt = self.db.prepare(
            "SELECT key,value FROM state WHERE key GLOB 'uploaded:manifests/raw/*' ORDER BY key",
        )?;
        let mut rows = stmt.query([])?;
        let mut last = 0_i64;
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            let receipt: crate::storage::UploadReceipt =
                serde_json::from_str(&row.get::<_, String>(1)?)?;
            let range = crate::raw::ManifestRange::parse(receipt.key.clone())?;
            ensure!(
                key.strip_prefix("uploaded:") == Some(receipt.key.as_str())
                    && range.version == 1
                    && range.digest == receipt.sha256
                    && receipt.bytes > 0
                    && last.checked_add(1) == Some(range.first),
                "unproven raw receipt chain after {last}"
            );
            last = range.last;
        }
        ensure!(
            last == through,
            "raw receipt chain ends at {last}, expected {through}"
        );
        Ok(())
    }

    /// Commit read-back evidence and its raw coverage cursor together. The caller
    /// must verify the remote object and manifest dependencies before this transition.
    pub(crate) fn commit_upload(
        &mut self,
        receipt: &crate::storage::UploadReceipt,
        raw_sequence: Option<i64>,
    ) -> Result<()> {
        let encoded = serde_json::to_string(receipt)?;
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        write_state(&transaction, &format!("uploaded:{}", receipt.key), &encoded)?;
        if let Some(sequence) = raw_sequence {
            ensure!(sequence >= 0, "negative raw upload sequence");
            let previous = read_sequence(&transaction, "raw_uploaded_sequence")?;
            if receipt.key.starts_with("manifests/raw/v2/") {
                let range = crate::raw::ManifestRange::parse(receipt.key.clone())?;
                ensure!(
                    previous.checked_add(1) == Some(range.first)
                        && range.last == sequence
                        && range.digest == receipt.sha256,
                    "raw bundle receipt out of order after {previous}"
                );
            }
            if sequence > previous {
                write_state(&transaction, "raw_uploaded_sequence", &sequence.to_string())?;
            }
        }
        transaction.commit().context("commit verified upload")
    }

    /// Find captures beyond the last completed compaction for this UTC date.
    /// Evicting covered rows can lower the largest local sequence.
    pub fn pending_compaction_sequence(&self, date: NaiveDate) -> Result<Option<i64>> {
        let (start, end) = partition_bounds(date)?;
        let covered = read_sequence(&self.db, &format!("compacted:{date}"))?;
        self.db
            .query_row(
                "SELECT MAX(sequence) FROM captures
                 WHERE scheduled_at >= ?1 AND scheduled_at < ?2 AND sequence > ?3",
                params![start, end, covered],
                |row| row.get(0),
            )
            .with_context(|| format!("read pending compaction captures for {date}"))
    }

    pub fn evicted_partitions(&self, date: NaiveDate) -> Result<Vec<EvictedPartition>> {
        let mut statement = self
            .db
            .prepare("SELECT record FROM evicted_partitions WHERE date = ?1 ORDER BY agency")?;
        let rows = statement.query_map([date.to_string()], |row| row.get::<_, String>(0))?;
        rows.map(|row| decode_partition(&row?)).collect()
    }

    /// Explicit date requests restore every marked agency. Background work restores
    /// marked dates only when a late row or an interrupted restore made them dirty.
    pub fn evicted_partitions_needing_restore(
        &self,
        date: Option<NaiveDate>,
    ) -> Result<Vec<EvictedPartition>> {
        if let Some(date) = date {
            return self.evicted_partitions(date);
        }
        let mut statement = self.db.prepare(
            "WITH dirty_dates AS (
                 SELECT DISTINCT marker.date
                 FROM evicted_partitions AS marker
                 WHERE EXISTS (
                     SELECT 1 FROM captures AS c
                     WHERE c.agency_id = marker.agency
                       AND c.scheduled_at >= marker.start_at AND c.scheduled_at < marker.end_at
                       AND (c.sequence > marker.last_sequence OR NOT EXISTS (
                           SELECT 1 FROM state WHERE key = ?1 AND value = marker.record
                       ))
                 ) OR EXISTS (
                     SELECT 1 FROM captures AS c
                     WHERE c.scheduled_at >= marker.start_at AND c.scheduled_at < marker.end_at
                       AND c.sequence > COALESCE(
                           (SELECT CAST(value AS INTEGER) FROM state
                            WHERE key = 'compacted:' || marker.date),
                           (SELECT MAX(last_sequence) FROM evicted_partitions
                            WHERE date = marker.date)
                       )
                 )
             )
             SELECT record FROM evicted_partitions
             WHERE date IN (SELECT date FROM dirty_dates) ORDER BY date, agency",
        )?;
        let rows = statement.query_map([ACTIVE_EVICTION], |row| row.get::<_, String>(0))?;
        rows.map(|row| decode_partition(&row?)).collect()
    }

    /// The caller must verify the named generation and its dependencies remotely.
    /// Refuse stale proof rather than removing a late or unexported observation.
    /// A false result with an active eviction means polling interrupted cleanup.
    /// Keep the checkpoint and resume that partition before starting another one.
    pub fn evict_partition(&mut self, partition: &EvictedPartition) -> Result<bool> {
        let (start, end) = partition_bounds(partition.date)?;
        ensure!(
            partition.date < Utc::now().date_naive(),
            "cannot evict an open UTC day"
        );
        ensure!(
            !partition.agency.is_empty()
                && !partition.manifest_key.is_empty()
                && is_sha256(&partition.manifest_sha256)
                && partition.last_sequence > 0
                && partition.capture_count > 0,
            "invalid eviction generation"
        );
        let date = partition.date.to_string();
        if let Some(existing) = partition_marker(&self.db, &date, &partition.agency)? {
            if existing != *partition {
                return Ok(false);
            }
            if !self.eviction_in_progress(partition)? {
                // Original sequences without a deletion checkpoint belong to a restore.
                let (originals, _) = partition_coverage(
                    &self.db,
                    &partition.agency,
                    start,
                    end,
                    partition.last_sequence,
                )?;
                return Ok(originals == 0);
            }
        } else if !self.begin_eviction(partition)? {
            return Ok(false);
        }

        // Give pending reservations and payload publications a turn between writes.
        loop {
            std::thread::sleep(CLEANUP_PAUSE);
            if self.polls_delayed() {
                return Ok(false);
            }
            if self.delete_eviction_batch(partition)? {
                return Ok(true);
            }
        }
    }

    pub(crate) fn eviction_in_progress(&self, partition: &EvictedPartition) -> Result<bool> {
        Ok(self.get_state(ACTIVE_EVICTION)?.as_deref() == Some(&serde_json::to_string(partition)?))
    }

    fn begin_eviction(&mut self, partition: &EvictedPartition) -> Result<bool> {
        let (start, end) = partition_bounds(partition.date)?;
        let date = partition.date.to_string();
        let count =
            i64::try_from(partition.capture_count).context("invalid eviction capture count")?;
        // Captures are append-only under the maintenance lock. Stage the expensive
        // JSON scans in TEMP, then reject any late arrivals under the writer lock.
        stage_eviction(&self.db, &partition.agency, start, end)?;
        let _lock = self.exclusive_cache_lock()?;
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (actual_count, actual_last) =
            partition_coverage(&transaction, &partition.agency, start, end, i64::MAX)?;
        ensure!(
            read_state(&transaction, ACTIVE_EVICTION)?.is_none(),
            "unfinished local partition eviction"
        );
        if actual_count != count || actual_last != Some(partition.last_sequence) {
            return Ok(false);
        }
        for cursor in ["raw_export_sequence", "raw_uploaded_sequence"] {
            if read_sequence(&transaction, cursor)? < partition.last_sequence {
                return Ok(false);
            }
        }

        transaction.execute(
            "INSERT OR IGNORE INTO payload_gc(hash) SELECT hash FROM temp.eviction_hashes",
            [],
        )?;
        // Roll back the queued hashes and defer eviction if GC still has work.
        let queued: i64 =
            transaction.query_row("SELECT COUNT(*) FROM payload_gc", [], |row| row.get(0))?;
        if queued > MAX_GC_QUEUE {
            return Ok(false);
        }
        let record = serde_json::to_string(partition)?;
        transaction.execute(
            "INSERT INTO evicted_partitions(date, agency, start_at, end_at, last_sequence, capture_count, record)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![date, partition.agency, start, end, partition.last_sequence, count, record],
        )?;
        transaction.execute(
            "INSERT INTO evicted_health (date, agency, minute_at, outcome, gap, attempts, starts,
                                         on_time, late, empty, payload_bytes)
             SELECT ?1, ?2, minute_at, outcome, gap, attempts, starts, on_time, late, empty, payload_bytes
             FROM temp.eviction_health",
            params![date, partition.agency],
        )?;
        write_state(&transaction, ACTIVE_EVICTION, &record)?;
        transaction
            .commit()
            .context("commit local eviction coverage")?;
        Ok(true)
    }

    fn delete_eviction_batch(&mut self, partition: &EvictedPartition) -> Result<bool> {
        let (start, end) = partition_bounds(partition.date)?;
        let _lock = self.exclusive_cache_lock()?;
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            read_state(&transaction, ACTIVE_EVICTION)?.as_deref()
                == Some(&serde_json::to_string(partition)?)
                && partition_marker(&transaction, &partition.date.to_string(), &partition.agency)?
                    .as_ref()
                    == Some(partition),
            "eviction checkpoint changed"
        );
        let deleted = transaction.execute(
            "DELETE FROM captures WHERE sequence IN (
                SELECT sequence FROM captures
                WHERE agency_id = ?1 AND scheduled_at >= ?2 AND scheduled_at < ?3
                  AND sequence <= ?4 ORDER BY scheduled_at, sequence LIMIT ?5
             )",
            params![
                partition.agency,
                start,
                end,
                partition.last_sequence,
                EVICTION_BATCH
            ],
        )?;
        let done = deleted < EVICTION_BATCH as usize;
        if done {
            transaction.execute("DELETE FROM state WHERE key = ?1", [ACTIVE_EVICTION])?;
        }
        transaction
            .commit()
            .context("commit local eviction batch")?;
        Ok(done)
    }

    /// Rehydrate an original sequence while retaining the eviction marker. Failed
    /// capture bodies remain in their verified raw quarantine archive.
    pub fn rehydrate_capture(
        &mut self,
        partition: &EvictedPartition,
        sequence: i64,
        capture: &Capture,
        payload: Option<&[u8]>,
    ) -> Result<()> {
        let (start, end) = partition_bounds(partition.date)?;
        ensure!(
            capture.agency_id == partition.agency
                && (start..end).contains(&capture.scheduled_at)
                && sequence > 0
                && sequence <= partition.last_sequence,
            "rehydrated capture lies outside marked partition"
        );
        let _lock = self.publication_lock(payload.is_some())?;
        let date = partition.date.to_string();
        ensure!(
            partition_marker(&self.db, &date, &partition.agency)?.as_ref() == Some(partition),
            "eviction marker changed during restore"
        );
        let record = serde_json::to_string(capture)?;
        let existing = self
            .db
            .query_row(
                "SELECT sequence, record FROM captures WHERE sequence = ?1 OR attempt_id = ?2",
                params![sequence, capture.attempt_id],
                read_sequenced_capture,
            )
            .optional()?;
        if let Some((stored_sequence, stored_record)) = existing.as_ref() {
            ensure!(
                *stored_sequence == sequence
                    && serde_json::to_string(&compact::PageReader::default().decode(
                        self,
                        sequence,
                        stored_record
                    )?)? == record,
                "conflicting capture identity at sequence {sequence}"
            );
        }
        let added = if capture.is_valid() {
            let hash = capture
                .payload_sha256
                .as_deref()
                .context("restored capture has no body hash")?;
            let length = capture
                .payload_length
                .context("restored capture has no body length")?;
            let payload = payload.context("restored capture has no body")?;
            if !self.payload_path(hash)?.try_exists()? {
                self.check_restore_space(payload.len())?;
            }
            self.store_verified_payload(hash, length, payload)?
        } else {
            ensure!(
                payload.is_none(),
                "failed capture body belongs to the raw archive"
            );
            None
        };
        let transaction = self.db.transaction()?;
        // A restore supersedes an interrupted deletion, even if this sequence
        // was still present. Subsequent retries must retain restored rows.
        transaction.execute(
            "DELETE FROM state WHERE key = ?1 AND value = ?2",
            params![ACTIVE_EVICTION, serde_json::to_string(partition)?],
        )?;
        if existing.is_none() {
            transaction.execute(
                "INSERT INTO captures(sequence, attempt_id, agency_id, feed_id, scheduled_at, record)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![sequence, capture.attempt_id, capture.agency_id, capture.feed_id, capture.scheduled_at, record],
            ).context("restore historical capture sequence")?;
        }
        save_allocation(&transaction, added)?;
        transaction.commit().context("commit restored capture")
    }

    fn check_restore_space(&self, payload_bytes: usize) -> Result<()> {
        #[cfg(test)]
        if self.allow_test_restore_space {
            return Ok(());
        }
        let stats = fs2::statvfs(&self.spool).context("read spool space for restore")?;
        let reserve = (u128::from(stats.total_space()) * 15).div_ceil(100) as u64;
        let needed = reserve
            .saturating_add(zstd::zstd_safe::compress_bound(payload_bytes) as u64)
            .saturating_add(stats.allocation_granularity());
        ensure!(
            stats.available_space() >= needed,
            "disk pressure: spool restore would consume the 15% volume reserve"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn allow_test_restore_space(&mut self) {
        self.allow_test_restore_space = true;
    }

    pub fn finish_rehydrating(&mut self, partition: &EvictedPartition) -> Result<()> {
        let (start, end) = partition_bounds(partition.date)?;
        let date = partition.date.to_string();
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            partition_marker(&transaction, &date, &partition.agency)?.as_ref() == Some(partition),
            "eviction marker changed during restore"
        );
        let (count, last) = partition_coverage(
            &transaction,
            &partition.agency,
            start,
            end,
            partition.last_sequence,
        )?;
        ensure!(
            count as u64 == partition.capture_count && last == Some(partition.last_sequence),
            "rehydrated capture coverage differs from marked generation"
        );
        transaction.execute(
            "DELETE FROM evicted_health WHERE date = ?1 AND agency = ?2",
            params![date, partition.agency],
        )?;
        transaction.execute(
            "DELETE FROM evicted_partitions WHERE date = ?1 AND agency = ?2",
            params![date, partition.agency],
        )?;
        transaction
            .commit()
            .context("mark archive partition materialized")
    }

    /// Unlink only queued payloads with no journal or conditional-cache references.
    /// The exclusive lock spans both the reference check and filesystem changes.
    pub fn collect_payload_garbage(&mut self, limit: usize) -> Result<usize> {
        let mut remaining = limit;
        let mut removed = 0;
        while remaining > 0 {
            if self.polls_delayed() {
                break;
            }
            let batch = remaining.min(MAX_GC_BATCH);
            let (examined, deleted) = self.collect_payload_batch(batch)?;
            removed += deleted;
            if examined < batch {
                break;
            }
            remaining -= examined;
            if remaining > 0 {
                std::thread::sleep(CLEANUP_PAUSE);
            }
        }
        Ok(removed)
    }

    fn polls_delayed(&self) -> bool {
        self.spool
            .parent()
            .is_some_and(crate::poll_pressure::active)
    }

    fn collect_payload_batch(&mut self, limit: usize) -> Result<(usize, usize)> {
        let limit = i64::try_from(limit)?;
        let _lock = self.exclusive_cache_lock()?;
        let transaction = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Still-present rows would cause GC to discard their queued hashes.
        if read_state(&transaction, ACTIVE_EVICTION)?.is_some() {
            return Ok((0, 0));
        }
        let hashes = {
            // Read the small pin set once per locked batch, not once per hash.
            // Missing snapshots must not turn NOT IN into a NULL result.
            let mut statement = transaction.prepare(
                "SELECT queue.hash FROM payload_gc AS queue
                 WHERE queue.hash NOT IN (
                     SELECT json_extract(value, '$.snapshot.payload_sha256') FROM state
                     WHERE key GLOB 'collector.progress.*'
                       AND json_extract(value, '$.snapshot.payload_sha256') IS NOT NULL
                 )
                 ORDER BY queue.rowid LIMIT ?1",
            )?;
            let hashes = statement.query_map([limit], |row| row.get::<_, String>(0))?;
            hashes.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut affected_shards = BTreeSet::new();
        let mut removed = 0;
        let examined = hashes.len();
        for hash in hashes {
            let referenced: bool = transaction.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM captures WHERE json_extract(record, '$.payload_sha256') = ?1
                 )",
                [&hash],
                |row| row.get(0),
            )?;
            if !referenced {
                let path = payload_path(&self.spool, &hash)?;
                let dir = path.parent().context("missing payload shard")?;
                let tracked = track_allocation(&transaction, dir, |entry| {
                    entry.remove(&fs::symlink_metadata(&path)?)
                });
                match fs::remove_file(&path) {
                    Ok(()) => {
                        removed += 1;
                        save_allocation(
                            &transaction,
                            tracked.map(|entry| (dir.to_owned(), entry)),
                        )?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                    Err(error) => {
                        return Err(error)
                            .with_context(|| format!("remove evicted payload {hash}"));
                    }
                }
                if let Some(shard) = path.parent().filter(|parent| parent.is_dir()) {
                    affected_shards.insert(shard.to_owned());
                }
            }
            transaction.execute("DELETE FROM payload_gc WHERE hash = ?1", [&hash])?;
        }
        for shard in affected_shards {
            sync_directory(&shard)?;
        }
        transaction
            .commit()
            .context("finish local payload garbage collection")?;
        Ok((examined, removed))
    }

    /// Exact combined rolling counts from current captures and evicted minute
    /// buckets. A partial restore remains covered by its rollup until completion.
    pub fn capture_health(&self, since_ms: i64) -> Result<CaptureHealth> {
        self.capture_health_between(since_ms, None)
    }

    /// Exact half-open range [since_ms, end_ms) with UTC minute-aligned boundaries.
    pub fn capture_health_range(&self, since_ms: i64, end_ms: i64) -> Result<CaptureHealth> {
        ensure!(
            end_ms >= since_ms && end_ms.rem_euclid(MINUTE_MS) == 0,
            "health end must be UTC minute-aligned and at or after the cutoff"
        );
        self.capture_health_between(since_ms, Some(end_ms))
    }

    fn capture_health_between(&self, since_ms: i64, end_ms: Option<i64>) -> Result<CaptureHealth> {
        ensure!(
            since_ms.rem_euclid(MINUTE_MS) == 0,
            "health cutoff must be UTC minute-aligned"
        );
        let transaction = self.db.unchecked_transaction()?;
        let total_captures: i64 = transaction.query_row(
            &format!(
                "SELECT (SELECT COUNT(*) FROM captures)
                      - (SELECT COUNT(*) FROM ({RESTORING_SEQUENCES}))
                      + COALESCE((SELECT SUM(capture_count) FROM evicted_partitions), 0)"
            ),
            [],
            |row| row.get(0),
        )?;
        let last_scheduled_at = transaction.query_row(
            "SELECT MAX(scheduled_at) FROM feed_schedule_watermarks",
            [],
            |row| row.get(0),
        )?;
        let mut report = CaptureHealth {
            total_captures: u64::try_from(total_captures)?,
            last_scheduled_at,
            ..CaptureHealth::default()
        };
        {
            // Fold rows directly into the small outcome/gap maps. Grouping live
            // captures in SQLite can spill a full day's JSON records to temporary files.
            let mut statement = transaction.prepare(&format!(
                "SELECT {HEALTH_GROUPS}, {HEALTH_COUNTS} FROM captures AS c
                 WHERE scheduled_at >= ?1 AND (?2 IS NULL OR scheduled_at < ?2)
                   AND sequence NOT IN ({RESTORING_SEQUENCES})
                 UNION ALL
                 SELECT outcome, gap, attempts, starts, on_time, late, empty, payload_bytes
                 FROM evicted_health WHERE minute_at >= ?1 AND (?2 IS NULL OR minute_at < ?2)"
            ))?;
            let mut rows = statement.query(params![since_ms, end_ms])?;
            while let Some(row) = rows.next()? {
                let outcome: String = row.get(0)?;
                let gap: String = row.get(1)?;
                let attempts = u64::try_from(row.get::<_, i64>(2)?)?;
                report.attempts += attempts;
                report.request_starts += u64::try_from(row.get::<_, i64>(3)?)?;
                report.on_time_starts += u64::try_from(row.get::<_, i64>(4)?)?;
                report.late_starts += u64::try_from(row.get::<_, i64>(5)?)?;
                report.empty_feeds += u64::try_from(row.get::<_, i64>(6)?)?;
                report.observed_payload_bytes += u64::try_from(row.get::<_, i64>(7)?)?;
                *report.outcomes.entry(outcome).or_default() += attempts;
                if !gap.is_empty() {
                    *report.gap_categories.entry(gap).or_default() += attempts;
                }
            }
        }
        transaction.commit()?;
        Ok(report)
    }
}

fn partition_bounds(date: NaiveDate) -> Result<(i64, i64)> {
    let start = date.and_hms_opt(0, 0, 0).context("invalid archive date")?;
    let end = date
        .succ_opt()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .context("invalid archive end date")?;
    Ok((
        start.and_utc().timestamp_millis(),
        end.and_utc().timestamp_millis(),
    ))
}

fn partition_coverage(
    db: &Connection,
    agency: &str,
    start: i64,
    end: i64,
    max_sequence: i64,
) -> Result<(i64, Option<i64>)> {
    Ok(db.query_row(
        "SELECT COUNT(*), MAX(sequence) FROM captures
         WHERE agency_id = ?1 AND scheduled_at >= ?2 AND scheduled_at < ?3 AND sequence <= ?4",
        params![agency, start, end, max_sequence],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn partition_marker(db: &Connection, date: &str, agency: &str) -> Result<Option<EvictedPartition>> {
    let record = db
        .query_row(
            "SELECT record FROM evicted_partitions WHERE date = ?1 AND agency = ?2",
            [date, agency],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    record.as_deref().map(decode_partition).transpose()
}

fn decode_partition(record: &str) -> Result<EvictedPartition> {
    serde_json::from_str(record).context("decode evicted partition marker")
}

fn read_sequence(db: &Connection, key: &str) -> Result<i64> {
    let value = db
        .query_row("SELECT value FROM state WHERE key = ?1", [key], |row| {
            row.get::<_, String>(0)
        })
        .optional()?;
    let sequence = value
        .map(|value| value.parse())
        .transpose()
        .with_context(|| format!("invalid {key} journal cursor"))?
        .unwrap_or(0);
    ensure!(sequence >= 0, "negative {key} journal cursor");
    Ok(sequence)
}

fn stage_eviction(db: &Connection, agency: &str, start: i64, end: i64) -> Result<()> {
    db.execute_batch(
        "DROP TABLE IF EXISTS temp.eviction_hashes;
         DROP TABLE IF EXISTS temp.eviction_health;",
    )?;
    db.execute(
        "CREATE TEMP TABLE eviction_hashes AS
         SELECT DISTINCT json_extract(record, '$.payload_sha256') AS hash FROM captures
         WHERE agency_id = ?1 AND scheduled_at >= ?2 AND scheduled_at < ?3
           AND json_extract(record, '$.payload_sha256') IS NOT NULL LIMIT ?4",
        params![agency, start, end, MAX_GC_QUEUE + 1],
    )?;
    db.execute(
        &format!(
            "CREATE TEMP TABLE eviction_health AS
             SELECT minute_at, outcome, gap, SUM(attempts) AS attempts, SUM(starts) AS starts,
                    SUM(on_time) AS on_time, SUM(late) AS late, SUM(empty) AS empty,
                    SUM(payload_bytes) AS payload_bytes
             FROM (
                 SELECT scheduled_at - ((scheduled_at % {MINUTE_MS} + {MINUTE_MS}) % {MINUTE_MS}) AS minute_at,
                        {HEALTH_GROUPS}, {HEALTH_COUNTS}
                 FROM captures WHERE agency_id = ?1 AND scheduled_at >= ?2 AND scheduled_at < ?3
             )
             GROUP BY minute_at, outcome, gap"
        ),
        params![agency, start, end],
    )?;
    Ok(())
}

fn is_sha256(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn payload_path(spool: &Path, hash: &str) -> Result<PathBuf> {
    ensure!(is_sha256(hash), "invalid payload hash");
    Ok(spool.join(&hash[..2]).join(format!("{hash}.zst")))
}

fn insert_capture(transaction: &Transaction<'_>, capture: &Capture) -> Result<()> {
    let record = serde_json::to_string(capture)?;
    transaction.execute(
        "INSERT INTO captures (sequence, attempt_id, agency_id, feed_id, scheduled_at, record)
         VALUES ((SELECT high_water + 1 FROM capture_sequence WHERE singleton = 1),
                 ?1, ?2, ?3, ?4, ?5)",
        params![
            capture.attempt_id,
            capture.agency_id,
            capture.feed_id,
            capture.scheduled_at,
            record
        ],
    )?;
    Ok(())
}

// Accounting is advisory. A missing or stale shard checkpoint is rebuilt
// on the next sample and must not prevent durable capture or cleanup.
fn track_allocation(
    db: &Connection,
    dir: &Path,
    update: impl FnOnce(&mut Shard) -> Result<()>,
) -> Option<Shard> {
    let mut tracked = match Shard::load(db, dir) {
        Ok(shard) => shard?,
        Err(error) => {
            tracing::warn!(%error, "cannot load spool checkpoint");
            return None;
        }
    };
    if let Err(error) = update(&mut tracked) {
        tracing::warn!(%error, "spool shard needs reconciliation");
        return None;
    }
    Some(tracked)
}

fn save_allocation(db: &Connection, change: Option<(PathBuf, Shard)>) -> Result<()> {
    if let Some((dir, mut entry)) = change {
        // A SQLite write error can roll back the entire transaction. Never
        // perform further writes after one, even for advisory state.
        entry.save(db, &dir)?;
    }
    Ok(())
}

pub(crate) fn read_state(db: &Connection, key: &str) -> Result<Option<String>> {
    Ok(db
        .query_row("SELECT value FROM state WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()?)
}

pub(crate) fn write_state(db: &Connection, key: &str, value: &str) -> Result<()> {
    db.execute(
        "INSERT INTO state (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        [key, value],
    )?;
    Ok(())
}

fn decode_capture(record: &str) -> Result<Capture> {
    serde_json::from_str(record).context("decode capture journal record")
}

fn read_sequenced_capture(row: &rusqlite::Row<'_>) -> rusqlite::Result<(i64, String)> {
    Ok((row.get(0)?, row.get(1)?))
}

pub(crate) fn create_directory(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    if !path.is_dir() {
        if let Some(parent) = path.parent() {
            create_directory(parent)?;
        }
        match fs::create_dir(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
            Err(error) => return Err(error).with_context(|| format!("create {}", path.display())),
        }
    }
    if let Some(parent) = path.parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        sync_directory(parent)?;
    }
    Ok(())
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .with_context(|| format!("sync directory {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::{Barrier, mpsc};
    use std::thread;

    use super::*;

    fn upload_receipt(key: &str) -> crate::storage::UploadReceipt {
        crate::storage::UploadReceipt {
            key: key.to_owned(),
            sha256: sha256(b"verified test object"),
            bytes: 20,
            verified_at: 1_000,
            uploaded_at: Some(900),
        }
    }

    #[test]
    fn health_indexes_cover_existing_and_replaced_receipts_without_hiding_corruption() -> Result<()>
    {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        journal.set_state("unrelated", "not JSON")?;
        let mut receipt = upload_receipt("raw/v1/file");
        journal.commit_upload(&receipt, None)?;
        assert_eq!(journal.uploaded_bytes()?, 20);
        journal.prepare_health_indexes()?;
        journal.prepare_health_indexes()?;
        let reader = Journal::open_readonly(data.path())?;
        assert_eq!(reader.uploaded_bytes()?, 20);
        receipt.bytes = 30;
        journal.commit_upload(&receipt, None)?;
        journal.commit_upload(&upload_receipt("raw/v1/other"), None)?;
        assert_eq!(reader.uploaded_bytes()?, 50);
        journal.set_state("uploaded:raw/v1/file", "{")?;
        assert!(reader.uploaded_bytes().is_err());
        Ok(())
    }

    #[test]
    fn upload_commit_rolls_back_both_receipt_and_watermark_on_write_failure() -> Result<()> {
        for rejected_key in ["uploaded:manifests/raw/v1/test", "raw_uploaded_sequence"] {
            let data = tempfile::tempdir()?;
            let mut journal = Journal::open(data.path())?;
            journal.set_state("raw_uploaded_sequence", "7")?;
            journal.db.execute_batch(&format!(
                "CREATE TRIGGER reject_upload BEFORE INSERT ON state
                 WHEN NEW.key = '{rejected_key}'
                 BEGIN SELECT RAISE(ABORT, 'injected upload commit failure'); END;"
            ))?;
            let receipt = upload_receipt("manifests/raw/v1/test");
            assert!(journal.commit_upload(&receipt, Some(12)).is_err());
            drop(journal);

            let journal = Journal::open(data.path())?;
            assert_eq!(
                journal.get_state("raw_uploaded_sequence")?.as_deref(),
                Some("7")
            );
            assert!(
                journal
                    .get_state("uploaded:manifests/raw/v1/test")?
                    .is_none()
            );
        }
        Ok(())
    }

    #[test]
    fn upload_commit_is_durable_idempotent_and_never_regresses_raw_coverage() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let receipt = upload_receipt("manifests/raw/v1/test");
        journal.commit_upload(&receipt, Some(12))?;
        journal.commit_upload(&receipt, Some(12))?;
        let older = upload_receipt("manifests/raw/v1/older");
        journal.commit_upload(&older, Some(7))?;
        let artifact = upload_receipt("raw/v1/test");
        journal.commit_upload(&artifact, None)?;
        drop(journal);

        let journal = Journal::open(data.path())?;
        assert_eq!(
            journal.get_state("raw_uploaded_sequence")?.as_deref(),
            Some("12")
        );
        for receipt in [receipt, older, artifact] {
            assert_eq!(
                journal.get_state(&format!("uploaded:{}", receipt.key))?,
                Some(serde_json::to_string(&receipt)?)
            );
        }
        Ok(())
    }

    thread_local! {
        static RECOVERY_WAITING: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
    }

    fn notify_recovery_busy(retries: i32) -> bool {
        RECOVERY_WAITING.with(|sender| {
            if let Some(sender) = sender.borrow_mut().take() {
                let _ = sender.send(());
            }
        });
        if retries >= 400 {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
        true
    }

    pub(super) fn capture(scheduled_at: i64, payload: Option<&[u8]>) -> Capture {
        Capture {
            attempt_id: Uuid::new_v4().to_string(),
            agency_id: "example".to_owned(),
            feed_id: "example-vehicles".to_owned(),
            config_version: "test".to_owned(),
            scheduled_at,
            started_at: Some(scheduled_at),
            completed_at: scheduled_at + 1,
            outcome: "success".to_owned(),
            http_status: Some(200),
            error_category: None,
            validation_status: "valid".to_owned(),
            feed_timestamp: None,
            gtfs_rt_version: Some("2.0".to_owned()),
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: payload.map(|body| body.len() as u64),
            payload_sha256: payload.map(sha256),
            entity_count: Some(0),
            collector_version: "test".to_owned(),
            schema_version: 1,
        }
    }

    #[test]
    fn journal_reopens_committed_captures_and_references_identical_payload() {
        let data = tempfile::tempdir().unwrap();
        let payload = b"synthetic protobuf bytes";
        let hash = sha256(payload);
        let first = capture(1_000, Some(payload));
        let second = capture(31_000, Some(payload));
        let mut journal = Journal::open(data.path()).unwrap();
        journal.commit(&first, Some(payload)).unwrap();
        journal.commit(&second, None).unwrap();
        drop(journal);

        let reopened = Journal::open(data.path()).unwrap();
        assert_eq!(reopened.read_payload(&hash).unwrap(), payload);
        assert_eq!(reopened.latest_sequence().unwrap(), 2);
        assert_eq!(
            reopened.last_scheduled(&first.feed_id).unwrap(),
            Some(31_000)
        );
        let records = reopened.captures(0, 31_000).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].attempt_id, first.attempt_id);
        let later = reopened.captures_after(1, 25).unwrap();
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].1.attempt_id, second.attempt_id);

        let agency_records = reopened
            .captures_in_range_after(0, 32_000, Some("example"), 1, 25)
            .unwrap();
        assert_eq!(agency_records[0].1.attempt_id, second.attempt_id);
        assert!(
            reopened
                .captures_in_range_after(0, 32_000, Some("another"), 0, 25)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn recovery_removes_unfinished_staging_but_adopts_durable_orphan() {
        let data = tempfile::tempdir().unwrap();
        let journal = Journal::open(data.path()).unwrap();
        let payload = b"durable before interruption";
        let hash = sha256(payload);
        journal.store_payload(&hash, payload).unwrap();
        let unfinished = journal.spool.join(".staging/unfinished");
        fs::write(&unfinished, b"unflushed bytes").unwrap();
        drop(journal);

        let mut journal = Journal::open(data.path()).unwrap();
        journal.recover_spool().unwrap();
        assert!(!unfinished.exists());
        assert_eq!(journal.latest_sequence().unwrap(), 0);
        assert_eq!(journal.read_payload(&hash).unwrap(), payload);
        journal
            .commit(&capture(1_000, Some(payload)), Some(payload))
            .unwrap();
        assert_eq!(journal.latest_sequence().unwrap(), 1);
    }

    #[test]
    fn missing_payload_and_failed_attempt_write_cannot_advance_state() {
        let data = tempfile::tempdir().unwrap();
        let mut journal = Journal::open(data.path()).unwrap();
        let payload = b"byte payload";
        let capture = capture(1_000, Some(payload));
        assert!(
            journal
                .commit_with_state(&capture, None, Some(("cursor", "1")))
                .is_err()
        );
        assert_eq!(journal.latest_sequence().unwrap(), 0);
        assert_eq!(journal.get_state("cursor").unwrap(), None);

        journal
            .commit_with_state(&capture, Some(payload), Some(("cursor", "1")))
            .unwrap();
        assert!(
            journal
                .commit_with_state(&capture, Some(payload), Some(("cursor", "2")))
                .is_err()
        );
        assert_eq!(journal.latest_sequence().unwrap(), 1);
        assert_eq!(journal.get_state("cursor").unwrap().as_deref(), Some("1"));
    }

    #[test]
    fn interrupted_attempt_preserves_identity_and_recovers_exactly_once() {
        let data = tempfile::tempdir().unwrap();
        let mut pending = capture(1_000, None);
        pending.started_at = None;
        pending.outcome = "failed".to_owned();
        pending.validation_status = "not_attempted".to_owned();
        pending.http_status = None;
        let journal = Journal::open(data.path()).unwrap();
        journal.reserve_attempt(&pending).unwrap();
        assert_eq!(journal.latest_sequence().unwrap(), 0);
        drop(journal);

        let mut journal = Journal::open(data.path()).unwrap();
        journal.recover_pending(2_000).unwrap();
        journal.recover_pending(3_000).unwrap();
        assert_eq!(journal.latest_sequence().unwrap(), 1);
        let recovered = &journal.captures_after(0, 1).unwrap()[0].1;
        assert_eq!(recovered.attempt_id, pending.attempt_id);
        assert_eq!(recovered.scheduled_at, 1_000);
        assert_eq!(recovered.completed_at, 2_000);
        assert_eq!(recovered.error_category.as_deref(), Some("interrupted"));
        assert_eq!(recovered.started_at, None);
    }

    #[test]
    fn reservation_queues_behind_cache_cleanup_before_starting_sqlite_write() -> Result<()> {
        let data = tempfile::tempdir()?;
        let collector = Journal::open(data.path())?;
        collector.db.busy_timeout(Duration::ZERO)?;
        let mut worker = Journal::open(data.path())?;
        let lock = worker.exclusive_cache_lock()?;
        let write = worker
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (started, ready) = mpsc::channel();
        let (finished, result) = mpsc::channel();
        let reservation = thread::spawn(move || {
            started.send(()).unwrap();
            finished
                .send(collector.reserve_attempt(&capture(1_000, None)))
                .unwrap();
        });
        ready.recv()?;
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        write.commit()?;
        drop(lock);
        result.recv_timeout(Duration::from_secs(3))??;
        reservation.join().expect("reservation thread panicked");
        Ok(())
    }

    #[test]
    fn startup_recovery_waits_for_maintenance_writer_before_reading_pending_attempts() -> Result<()>
    {
        let data = tempfile::tempdir()?;
        let mut collector = Journal::open(data.path())?;
        let mut pending = capture(1_000, None);
        pending.started_at = None;
        pending.outcome = "failed".to_owned();
        pending.validation_status = "not_attempted".to_owned();
        collector.reserve_attempt(&pending)?;

        let mut maintenance = Journal::open(data.path())?;
        let write = maintenance
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        write_state(&write, "monitoring.sample", "started")?;

        let (waiting, notified) = mpsc::channel();
        let recovery = thread::spawn(move || -> Result<()> {
            RECOVERY_WAITING.with(|sender| sender.replace(Some(waiting)));
            collector.db.busy_handler(Some(notify_recovery_busy))?;
            collector.recover_pending(2_000)?;
            collector.recover_pending(3_000)?;
            Ok(())
        });

        // A deferred read-to-write upgrade returns SQLite code 5 without
        // calling the handler. An immediate transaction waits for this writer.
        let blocked = notified.recv_timeout(Duration::from_secs(3));
        let committed = write.commit();
        let reconciled = recovery.join().expect("recovery thread panicked");
        blocked.context("startup recovery never waited for the existing SQLite writer")?;
        committed?;
        reconciled?;
        assert_eq!(
            maintenance.get_state("monitoring.sample")?.as_deref(),
            Some("started")
        );
        let rows = maintenance.captures_after(0, 2)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.attempt_id, pending.attempt_id);
        assert_eq!(rows[0].1.error_category.as_deref(), Some("interrupted"));
        assert_eq!(rows[0].1.completed_at, 2_000);
        Ok(())
    }

    #[test]
    fn wal_bootstrap_wait_is_bounded_under_a_legacy_write_lock() -> Result<()> {
        let data = tempfile::tempdir()?;
        let path = data.path().join("archive.sqlite");
        let mut legacy = Connection::open(&path)?;
        legacy.execute_batch("CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT NOT NULL)")?;
        let writer = legacy.transaction_with_behavior(TransactionBehavior::Immediate)?;
        write_state(&writer, "legacy", "preserve")?;
        let contender = Connection::open(&path)?;
        let wait = Duration::from_millis(100);
        let started = Instant::now();
        let error = enable_wal(&contender, wait).expect_err("WAL transition cannot proceed yet");
        assert!(started.elapsed() >= wait);
        assert!(
            error
                .to_string()
                .contains("SQLite WAL mode before the startup deadline")
        );
        writer.commit()?;
        drop(contender);
        drop(legacy);

        let journal = Journal::open(data.path())?;
        assert_eq!(journal.get_state("legacy")?.as_deref(), Some("preserve"));
        let mode: String = journal
            .db
            .pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        assert_eq!(mode, "wal");
        Ok(())
    }

    #[test]
    fn concurrent_first_opens_share_the_wal_journal() -> Result<()> {
        const OPENERS: usize = 8;
        let data = tempfile::tempdir()?;
        let barrier = Barrier::new(OPENERS);
        thread::scope(|scope| -> Result<()> {
            let mut openers = Vec::new();
            for index in 0..OPENERS {
                let path = data.path();
                let gate = &barrier;
                openers.push(scope.spawn(move || -> Result<()> {
                    gate.wait();
                    let journal = Journal::open(path)?;
                    journal.set_state(&format!("opener.{index}"), "ready")
                }));
            }
            for opener in openers {
                opener.join().expect("journal opener panicked")?;
            }
            Ok(())
        })?;
        let journal = Journal::open(data.path())?;
        for index in 0..OPENERS {
            assert_eq!(
                journal.get_state(&format!("opener.{index}"))?.as_deref(),
                Some("ready")
            );
        }
        let mode: String = journal
            .db
            .pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        assert_eq!(mode, "wal");
        Ok(())
    }

    #[test]
    fn migration_preserves_legacy_sequence_and_feed_watermarks() -> Result<()> {
        let data = tempfile::tempdir()?;
        let legacy = Connection::open(data.path().join("archive.sqlite"))?;
        legacy.execute_batch(
            "CREATE TABLE captures (
                 sequence INTEGER PRIMARY KEY,
                 attempt_id TEXT NOT NULL UNIQUE,
                 agency_id TEXT NOT NULL,
                 feed_id TEXT NOT NULL,
                 scheduled_at INTEGER NOT NULL,
                 record TEXT NOT NULL
             );",
        )?;
        let first = capture(31_000, None);
        legacy.execute(
            "INSERT INTO captures VALUES (7, ?1, ?2, ?3, ?4, ?5)",
            params![
                first.attempt_id,
                first.agency_id,
                first.feed_id,
                first.scheduled_at,
                serde_json::to_string(&first)?
            ],
        )?;
        drop(legacy);

        let mut journal = Journal::open(data.path())?;
        assert_eq!(journal.latest_sequence()?, 7);
        assert_eq!(journal.last_scheduled(&first.feed_id)?, Some(31_000));
        journal.commit(&capture(1_000, None), None)?;
        assert_eq!(journal.latest_sequence()?, 8);
        assert_eq!(journal.last_scheduled(&first.feed_id)?, Some(31_000));
        Ok(())
    }

    #[test]
    fn interrupted_eviction_yields_to_polling_and_preserves_late_rows() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut cleaner = Journal::open(data.path())?;
        let mut collector = Journal::open(data.path())?;
        let count = EVICTION_BATCH + 1;
        let marker = test_partition(count, count as u64);
        for i in 1..count {
            collector.commit(&capture(i * 1_000, None), None)?;
        }
        let body = b"retained until deletion completes";
        collector.commit(&capture(count * 1_000, Some(body)), Some(body))?;
        set_raw_cursors(&collector, count)?;
        let health = serde_json::to_value(collector.capture_health(0)?)?;
        assert!(cleaner.begin_eviction(&marker)?);
        assert!(!cleaner.delete_eviction_batch(&marker)?);
        let pressure = std::fs::File::create(data.path().join(".poll-pressure"))?;
        assert!(!cleaner.evict_partition(&marker)?);
        assert!(cleaner.eviction_in_progress(&marker)?);
        pressure.set_modified(std::time::SystemTime::UNIX_EPOCH)?;
        assert_eq!(cleaner.collect_payload_garbage(10)?, 0);
        assert_eq!(collector.read_payload(&sha256(body))?, body);
        assert_eq!(collector.captures_after(0, 100)?.len(), 1);
        assert_eq!(serde_json::to_value(collector.capture_health(0)?)?, health);
        assert!(
            collector
                .evicted_partitions_needing_restore(None)?
                .is_empty()
        );

        let late = capture(500, None);
        collector.reserve_attempt(&late)?;
        collector.commit(&late, None)?;
        drop(cleaner);
        let mut reopened = Journal::open(data.path())?;
        assert!(reopened.eviction_in_progress(&marker)?);
        assert_eq!(
            reopened
                .evicted_partitions_needing_restore(None)?
                .as_slice(),
            std::slice::from_ref(&marker)
        );
        assert!(reopened.evict_partition(&marker)?);
        assert!(!reopened.eviction_in_progress(&marker)?);
        assert_eq!(reopened.collect_payload_garbage(10)?, 1);
        let rows = reopened.captures_after(0, 100)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.attempt_id, late.attempt_id);
        assert_eq!(
            collector.capture_health(0)?.attempts,
            marker.capture_count + 1
        );
        Ok(())
    }

    #[test]
    fn restore_cancels_interrupted_deletion() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let body = b"original payload";
        let row = capture(1_000, Some(body));
        journal.commit(&row, Some(body))?;
        set_raw_cursors(&journal, 1)?;
        let marker = test_partition(1, 1);
        assert!(journal.begin_eviction(&marker)?);
        journal.rehydrate_capture(&marker, 1, &row, Some(body))?;
        assert!(!journal.eviction_in_progress(&marker)?);
        assert!(journal.delete_eviction_batch(&marker).is_err());
        assert!(!journal.evict_partition(&marker)?);
        journal.finish_rehydrating(&marker)?;
        assert_eq!(journal.captures_after(0, 1)?.len(), 1);
        Ok(())
    }

    #[test]
    fn eviction_rejects_missing_upload_proof_and_late_rows() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let first = capture(1_000, None);
        journal.commit(&first, None)?;
        let marker = test_partition(1, 1);
        journal.set_state("raw_uploaded_sequence", "1")?;
        assert!(!journal.evict_partition(&marker)?);
        journal.set_state("raw_export_sequence", "1")?;
        journal.commit(&capture(31_000, None), None)?;
        set_raw_cursors(&journal, 2)?;
        assert!(!journal.evict_partition(&marker)?);
        assert!(journal.evicted_partitions(marker.date)?.is_empty());
        assert_eq!(journal.capture_health(0)?.total_captures, 2);
        Ok(())
    }

    #[test]
    fn compaction_ignores_partial_eviction_and_still_detects_late_captures() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut journal = Journal::open(data.path())?;
        let marker = test_partition(2, 1);
        let date = marker.date;
        let mut local = capture(1_000, None);
        local.agency_id = "local".into();
        local.feed_id = "local-vehicles".into();
        let archived = b"verified archive bytes";
        let evicted = capture(2_000, Some(archived));
        journal.commit(&local, None)?;
        journal.commit(&evicted, Some(archived))?;
        assert_eq!(journal.pending_compaction_sequence(date)?, Some(2));
        let key = format!("compacted:{date}");
        journal.set_state(&key, "2")?;
        set_raw_cursors(&journal, 2)?;
        assert!(journal.evict_partition(&marker)?);

        assert_eq!(journal.pending_compaction_sequence(date)?, None);
        assert!(journal.evicted_partitions_needing_restore(None)?.is_empty());
        assert_eq!(journal.get_state(&key)?.as_deref(), Some("2"));

        let mut late = capture(3_000, None);
        late.agency_id = local.agency_id;
        late.feed_id = local.feed_id;
        journal.commit(&late, None)?;
        assert_eq!(journal.pending_compaction_sequence(date)?, Some(3));
        assert_eq!(
            journal.evicted_partitions_needing_restore(None)?.as_slice(),
            std::slice::from_ref(&marker),
        );

        journal.allow_test_restore_space();
        journal.rehydrate_capture(&marker, 2, &evicted, Some(archived))?;
        journal.finish_rehydrating(&marker)?;
        assert!(journal.evicted_partitions(date)?.is_empty());
        assert_eq!(journal.pending_compaction_sequence(date)?, Some(3));
        Ok(())
    }

    #[test]
    fn historical_restore_preserves_sequence_and_health_across_restarts() -> Result<()> {
        let data = tempfile::tempdir()?;
        let body = b"verified archive bytes";
        let malformed = b"invalid bytes archived separately";
        let first = capture(1_000, Some(body));
        let mut gap = capture(31_000, None);
        gap.outcome = "skipped".to_owned();
        gap.error_category = Some("offline".to_owned());
        gap.validation_status = "not_attempted".to_owned();
        gap.started_at = None;
        let mut invalid = capture(61_000, Some(malformed));
        invalid.outcome = "failed".to_owned();
        invalid.validation_status = "invalid".to_owned();
        invalid.started_at = Some(67_000);
        let marker = test_partition(3, 3);
        let mut journal = Journal::open(data.path())?;
        journal.commit(&first, Some(body))?;
        journal.commit(&gap, None)?;
        journal.commit(&invalid, Some(malformed))?;
        set_raw_cursors(&journal, 3)?;
        let health = journal.capture_health(0)?;
        assert_eq!(health.total_captures, 3);
        assert_eq!(health.request_starts, 2);
        assert_eq!(health.on_time_starts, 1);
        assert_eq!(health.late_starts, 1);
        assert_eq!(health.empty_feeds, 1);
        assert_eq!(health.gap_categories["offline"], 1);
        assert_eq!(
            health.observed_payload_bytes,
            (body.len() + malformed.len()) as u64
        );
        let health = serde_json::to_value(health)?;
        journal.prepare_health_indexes()?;
        assert_eq!(serde_json::to_value(journal.capture_health(0)?)?, health);
        assert!(journal.evict_partition(&marker)?);
        assert_eq!(journal.collect_payload_garbage(10)?, 2);
        assert!(journal.captures_after(0, 10)?.is_empty());
        assert!(journal.evicted_partitions_needing_restore(None)?.is_empty());
        drop(journal);

        let reader = Journal::open_readonly(data.path())?;
        assert_eq!(serde_json::to_value(reader.capture_health(0)?)?, health);
        assert_eq!(reader.capture_health(60_000)?.attempts, 1);
        assert_eq!(reader.capture_health_range(0, 60_000)?.attempts, 2);
        assert_eq!(reader.capture_health_range(60_000, 120_000)?.attempts, 1);
        assert_eq!(reader.last_scheduled(&first.feed_id)?, Some(61_000));
        assert_eq!(reader.latest_sequence()?, 3);
        let mut reopened = Journal::open(data.path())?;
        reopened.allow_test_restore_space();
        reopened.rehydrate_capture(&marker, 1, &first, Some(body))?;
        reopened.rehydrate_capture(&marker, 1, &first, Some(body))?;
        let mut different = first.clone();
        different.completed_at += 1;
        assert!(
            reopened
                .rehydrate_capture(&marker, 1, &different, Some(body))
                .is_err()
        );
        assert!(reopened.finish_rehydrating(&marker).is_err());
        assert_eq!(
            reopened
                .evicted_partitions_needing_restore(None)?
                .as_slice(),
            std::slice::from_ref(&marker)
        );
        assert_eq!(serde_json::to_value(reader.capture_health(0)?)?, health);
        reopened.rehydrate_capture(&marker, 2, &gap, None)?;
        reopened.rehydrate_capture(&marker, 3, &invalid, None)?;
        reopened.finish_rehydrating(&marker)?;
        assert!(reopened.evicted_partitions(marker.date)?.is_empty());
        assert_eq!(serde_json::to_value(reader.capture_health(0)?)?, health);
        assert!(reopened.read_payload(&sha256(malformed)).is_err());
        assert_eq!(reopened.read_payload(&sha256(body))?, body);
        assert!(reopened.evict_partition(&marker)?);
        assert_eq!(serde_json::to_value(reader.capture_health(0)?)?, health);

        let mut early = capture(86_401_000, None);
        early.started_at = Some(early.scheduled_at - 1);
        reopened.commit(&early, None)?;
        assert_eq!(reopened.latest_sequence()?, 4);
        assert_eq!(reopened.captures_after(3, 1)?[0].0, 4);
        let following_day = reader.capture_health_range(86_400_000, 86_460_000)?;
        assert_eq!(following_day.request_starts, 1);
        assert_eq!(following_day.on_time_starts, 0);
        assert_eq!(following_day.late_starts, 0);
        let both_days = reader.capture_health_range(0, 86_460_000)?;
        assert_eq!(both_days.attempts, 4);
        assert_eq!(both_days.outcomes["success"], 2);
        assert_eq!(both_days.outcomes["failed"], 1);
        assert_eq!(both_days.outcomes["skipped"], 1);
        assert_eq!(both_days.gap_categories["offline"], 1);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn spool_checkpoint_follows_publication_dedup_cleanup_and_restore() -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        let data = tempfile::tempdir()?;
        let body = b"tracked body";
        let digest = sha256(body);
        let mut journal = Journal::open(data.path())?;
        let path = journal.payload_path(&digest)?;
        let dir = path.parent().unwrap();
        fs::create_dir(dir)?;
        crate::monitoring::sample_spool(data.path())?;
        let key = format!("monitoring:spool-shard:v1:{}", &digest[..2]);
        let check = |journal: &Journal, files: u64| -> Result<()> {
            // Verify the delta before another sample could repair it.
            assert!(Shard::load(journal.connection(), dir)?.is_some());
            let row: serde_json::Value = serde_json::from_str(&journal.get_state(&key)?.unwrap())?;
            assert_eq!(row["usage"]["files"], files);
            let bytes = if files == 0 {
                0
            } else {
                path.metadata()?.blocks() * 512
            };
            assert_eq!(row["usage"]["bytes"], bytes);
            Ok(())
        };
        check(&journal, 0)?;
        let first = capture(1_000, Some(body));
        journal.commit(&first, Some(body))?;
        check(&journal, 1)?;
        let duplicate = capture(2_000, Some(body));
        journal.commit(&duplicate, Some(body))?;
        check(&journal, 1)?;
        set_raw_cursors(&journal, 2)?;
        let marker = test_partition(2, 2);
        assert!(journal.evict_partition(&marker)?);
        assert_eq!(journal.collect_payload_garbage(10)?, 1);
        check(&journal, 0)?;
        drop(journal);
        let mut restored = Journal::open(data.path())?;
        restored.allow_test_restore_space();
        restored.rehydrate_capture(&marker, 1, &first, Some(body))?;
        restored.rehydrate_capture(&marker, 1, &first, Some(body))?;
        check(&restored, 1)?;
        assert_eq!(restored.read_payload(&digest)?, body);
        Ok(())
    }

    #[test]
    fn payload_gc_respects_conditional_pins_and_the_publication_lock() -> Result<()> {
        let data = tempfile::tempdir()?;
        let mut writer = Journal::open(data.path())?;
        let mut cleaner = Journal::open(data.path())?;
        let payload = b"shared content across days";
        let hash = sha256(payload);
        writer.commit(&capture(1_000, Some(payload)), Some(payload))?;
        set_raw_cursors(&writer, 1)?;
        assert!(cleaner.evict_partition(&test_partition(1, 1))?);

        let pin_key = "collector.progress.example-vehicles";
        writer.set_state(
            pin_key,
            &serde_json::json!({"snapshot": {"payload_sha256": hash}}).to_string(),
        )?;
        assert_eq!(cleaner.collect_payload_garbage(1)?, 0);
        assert_eq!(writer.read_payload(&hash)?, payload);
        writer.set_state(pin_key, "{}")?;

        let shared = writer.shared_cache_lock()?;
        writer.store_payload(&hash, payload)?;
        let cleaner_lock = cleaner.open_cache_lock()?;
        assert_eq!(
            fs2::FileExt::try_lock_exclusive(&cleaner_lock)
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let transaction = writer.db.transaction()?;
        insert_capture(&transaction, &capture(86_401_000, Some(payload)))?;
        transaction.commit()?;
        drop(shared);

        assert_eq!(cleaner.collect_payload_garbage(1)?, 0);
        assert_eq!(writer.read_payload(&hash)?, payload);
        Ok(())
    }

    fn test_partition(last_sequence: i64, capture_count: u64) -> EvictedPartition {
        EvictedPartition {
            agency: "example".to_owned(),
            date: NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
            manifest_key: "manifests/parquet/example.json".to_owned(),
            manifest_sha256: sha256(b"verified manifest"),
            last_sequence,
            capture_count,
        }
    }

    fn set_raw_cursors(journal: &Journal, sequence: i64) -> Result<()> {
        let sequence = sequence.to_string();
        journal.set_state("raw_export_sequence", &sequence)?;
        journal.set_state("raw_uploaded_sequence", &sequence)
    }
}
