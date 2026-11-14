use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use uuid::Uuid;

use crate::model::{Capture, sha256};

pub struct Journal {
    db: Connection,
    spool: PathBuf,
}

impl Journal {
    pub fn open(data_dir: &Path) -> Result<Self> {
        create_directory(data_dir)?;
        let spool = data_dir.join("payloads");
        create_directory(&spool)?;
        let db =
            Connection::open(data_dir.join("archive.sqlite")).context("open archive journal")?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        let mode: String = db.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if mode != "wal" {
            db.pragma_update(None, "journal_mode", "WAL")?;
        }
        db.execute_batch(
            "BEGIN IMMEDIATE;
             CREATE TABLE IF NOT EXISTS captures (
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
             COMMIT;",
        )?;
        sync_directory(data_dir)?;
        Ok(Self { db, spool })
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
        let record = serde_json::to_string(capture)?;
        self.db
            .execute(
                "INSERT INTO pending_attempts (feed_id, attempt_id, record) VALUES (?1, ?2, ?3)",
                params![capture.feed_id, capture.attempt_id, record],
            )
            .context("reserve capture attempt")?;
        Ok(())
    }

    pub(crate) fn recover_pending(&mut self, recovered_at: i64) -> Result<()> {
        let transaction = self.db.transaction()?;
        let records = {
            let mut statement = transaction.prepare("SELECT record FROM pending_attempts")?;
            let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        for record in &records {
            let mut capture = decode_capture(record)?;
            capture.completed_at = recovered_at;
            capture.error_category = Some("interrupted".to_owned());
            insert_capture(&transaction, &capture)?;
        }
        transaction.execute("DELETE FROM pending_attempts", [])?;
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
        match (&capture.payload_sha256, capture.payload_length, payload) {
            (Some(hash), Some(length), Some(payload)) => {
                ensure!(
                    payload.len() as u64 == length,
                    "capture payload length mismatch"
                );
                ensure!(sha256(payload) == *hash, "capture payload hash mismatch");
                self.store_payload(hash, payload)?;
            }
            (Some(hash), Some(length), None) => {
                let body = self.read_payload(hash)?;
                ensure!(
                    body.len() as u64 == length,
                    "referenced payload length mismatch"
                );
            }
            (None, None, None) => {}
            _ => anyhow::bail!("incomplete capture payload metadata"),
        }
        let transaction = self.db.transaction()?;
        insert_capture(&transaction, capture)?;
        transaction.execute(
            "DELETE FROM pending_attempts WHERE attempt_id = ?1",
            [&capture.attempt_id],
        )?;
        if let Some((key, value)) = state {
            write_state(&transaction, key, value)?;
        }
        transaction
            .commit()
            .context("commit capture to archive journal")
    }

    pub(crate) fn commit_gaps(&mut self, captures: &[Capture]) -> Result<()> {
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
        transaction
            .commit()
            .context("commit skipped slots to archive journal")
    }

    fn store_payload(&self, hash: &str, payload: &[u8]) -> Result<()> {
        let destination = self.payload_path(hash)?;
        let shard = destination.parent().context("payload path has no parent")?;
        if destination.try_exists()? {
            ensure!(
                self.read_payload(hash)? == payload,
                "existing payload differs for {hash}"
            );
            return sync_directory(shard);
        }

        create_directory(shard)?;
        let staging = self.spool.join(".staging");
        create_directory(&staging)?;
        let temporary = staging.join(Uuid::new_v4().to_string());
        let result = (|| -> Result<()> {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            let mut writer = zstd::stream::Encoder::new(file, 3)?;
            writer.write_all(payload)?;
            writer.finish()?.sync_all()?;
            match fs::hard_link(&temporary, &destination) {
                Ok(()) => {}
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
        cleanup.context("remove payload staging file")
    }

    fn payload_path(&self, hash: &str) -> Result<PathBuf> {
        ensure!(
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "invalid payload hash"
        );
        Ok(self.spool.join(&hash[..2]).join(format!("{hash}.zst")))
    }

    pub fn read_payload(&self, hash: &str) -> Result<Vec<u8>> {
        let file =
            File::open(self.payload_path(hash)?).with_context(|| format!("open payload {hash}"))?;
        let payload =
            zstd::stream::decode_all(file).with_context(|| format!("decompress payload {hash}"))?;
        ensure!(sha256(&payload) == hash, "corrupt payload {hash}");
        Ok(payload)
    }

    /// Captures scheduled in the half-open interval, ordered by time and journal sequence.
    pub fn captures(&self, start_ms: i64, end_ms: i64) -> Result<Vec<Capture>> {
        let mut statement = self.db.prepare(
            "SELECT record FROM captures WHERE scheduled_at >= ?1 AND scheduled_at < ?2
             ORDER BY scheduled_at, sequence",
        )?;
        let records =
            statement.query_map(params![start_ms, end_ms], |row| row.get::<_, String>(0))?;
        records.map(|record| decode_capture(&record?)).collect()
    }

    pub fn captures_after(&self, sequence: i64, limit: usize) -> Result<Vec<(i64, Capture)>> {
        let limit = i64::try_from(limit).context("capture page size exceeds supported range")?;
        let mut statement = self.db.prepare(
            "SELECT sequence, record FROM captures WHERE sequence > ?1 ORDER BY sequence LIMIT ?2",
        )?;
        let records = statement.query_map(params![sequence, limit], read_sequenced_capture)?;
        records.map(decode_sequenced_capture).collect()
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
        while let Some(row) = rows.next()? {
            captures.push(decode_sequenced_capture(read_sequenced_capture(row))?);
        }
        Ok(captures)
    }

    pub fn latest_sequence(&self) -> Result<i64> {
        Ok(self.db.query_row(
            "SELECT COALESCE(MAX(sequence), 0) FROM captures",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn last_scheduled(&self, feed_id: &str) -> Result<Option<i64>> {
        Ok(self.db.query_row(
            "SELECT MAX(scheduled_at) FROM captures WHERE feed_id = ?1",
            [feed_id],
            |row| row.get(0),
        )?)
    }

    pub fn get_state(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT value FROM state WHERE key = ?1", [key], |row| {
                row.get(0)
            })
            .optional()?)
    }

    pub fn set_state(&self, key: &str, value: &str) -> Result<()> {
        write_state(&self.db, key, value)
    }
}

fn insert_capture(transaction: &Transaction<'_>, capture: &Capture) -> Result<()> {
    let record = serde_json::to_string(capture)?;
    transaction.execute(
        "INSERT INTO captures (attempt_id, agency_id, feed_id, scheduled_at, record)
         VALUES (?1, ?2, ?3, ?4, ?5)",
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

fn write_state(db: &Connection, key: &str, value: &str) -> Result<()> {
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

fn decode_sequenced_capture(record: rusqlite::Result<(i64, String)>) -> Result<(i64, Capture)> {
    let (sequence, record) = record?;
    Ok((sequence, decode_capture(&record)?))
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
    use super::*;

    fn capture(scheduled_at: i64, payload: Option<&[u8]>) -> Capture {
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
}
