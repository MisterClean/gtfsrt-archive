//! Bound clean database pages retained after large reads on Linux.
//!
//! Never open and close the database directly in an SQLite client process.
//! POSIX close can release another thread's locks. Both utilities run in
//! separate processes. Neither opens the WAL or shared-memory file.

use std::{
    ffi::OsString,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

const RESIDENT_THRESHOLD: u64 = 128 * 1024 * 1024;
const COOLDOWN: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
pub(super) struct JournalCache {
    last_trim: Option<Instant>,
}

impl JournalCache {
    // Only called between batches, never during background compaction.
    pub(super) async fn maintain(&mut self, data: &Path) {
        if !cfg!(target_os = "linux") {
            return;
        }
        let db = data.join("archive.sqlite");
        if let Err(error) = self.check(&db).await {
            tracing::warn!(error=%format!("{error:#}"), "journal cache advice unavailable");
        }
    }

    async fn check(&mut self, db: &Path) -> Result<()> {
        let resident_bytes = resident(db).await?;
        let trim = self.due(resident_bytes);
        tracing::info!(resident_bytes, trim, "journal page cache");
        if trim {
            self.last_trim = Some(Instant::now());
            advise(db).await?;
            let remaining_bytes = resident(db).await?;
            tracing::info!(
                resident_bytes,
                remaining_bytes,
                "journal cache advice complete"
            );
        }
        Ok(())
    }

    fn due(&self, resident: u64) -> bool {
        resident >= RESIDENT_THRESHOLD && self.last_trim.is_none_or(|t| t.elapsed() >= COOLDOWN)
    }
}

async fn run(command: &mut Command) -> Result<Vec<u8>> {
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        command.stdin(Stdio::null()).kill_on_drop(true).output(),
    )
    .await
    .context("cache utility timed out")??;
    ensure!(
        output.status.success(),
        "cache utility exited with {}",
        output.status
    );
    Ok(output.stdout)
}

async fn resident(db: &Path) -> Result<u64> {
    let bytes = run(Command::new("/usr/bin/fincore")
        .args(["-bno", "RES", "--"])
        .arg(db))
    .await
    .context("measure clean and dirty SQLite pages")?;
    std::str::from_utf8(&bytes)?
        .trim()
        .parse()
        .context("parse resident database bytes")
}

// GNU coreutils defines count=0 with iflag=nocache as an advisory request
// for the entire input. No bytes are copied. Do not force a WAL checkpoint.
async fn advise(db: &Path) -> Result<()> {
    let mut input = OsString::from("if=");
    input.push(db);
    run(Command::new("/usr/bin/dd")
        .args(["count=0", "iflag=nocache", "status=none"])
        .arg(input))
    .await
    .context("advise release of clean SQLite pages")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_advice_to_large_resident_sets_and_spaces_out_trims() {
        let mut cache = JournalCache::default();
        assert!(!cache.due(RESIDENT_THRESHOLD - 1));
        assert!(cache.due(RESIDENT_THRESHOLD));
        cache.last_trim = Some(Instant::now());
        assert!(!cache.due(RESIDENT_THRESHOLD * 4));
        cache.last_trim = Some(Instant::now() - COOLDOWN);
        assert!(cache.due(RESIDENT_THRESHOLD));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn advice_preserves_open_wal_transactions_and_write_locks() -> Result<()> {
        use rusqlite::Connection;
        let root = tempfile::tempdir()?;
        let path = root.path().join("journal with spaces.sqlite");
        let writer = Connection::open(&path)?;
        writer.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(n); INSERT INTO t VALUES(1);
                              PRAGMA wal_checkpoint(TRUNCATE); BEGIN IMMEDIATE; INSERT INTO t VALUES(2);")?;
        let reader = Connection::open(&path)?;
        reader.busy_timeout(Duration::ZERO)?;
        resident(&path).await?;
        advise(&path).await?;
        let error = reader.execute_batch("BEGIN IMMEDIATE").unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy)
        );
        let sum = || reader.query_row("SELECT SUM(n) FROM t", [], |r| r.get::<_, i64>(0));
        assert_eq!(sum()?, 1);
        writer.execute_batch("COMMIT")?;
        assert_eq!(sum()?, 3);
        Ok(())
    }
}
