//! Cached spool usage and a short-horizon collection reserve forecast.

use std::{
    fs::{self, Metadata},
    io::{self, ErrorKind},
    path::Path,
};

use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::journal::{Journal, read_state, write_state};

const STATE_KEY: &str = "monitoring:spool:v1";
const MIN_SAMPLE_INTERVAL_MS: i64 = 60_000;
const MILLIS_PER_HOUR: f64 = 3_600_000.0;
const RESERVE_WARNING_HOURS: f64 = 6.0;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SpoolSample {
    pub sampled_at_ms: i64,
    pub bytes: u64,
    pub files: u64,
    pub growth_bytes_per_hour: Option<f64>,
    pub volume_available_bytes: u64,
    pub volume_reserve_bytes: u64,
    /// Estimate based on the growth rate between the last two spool samples.
    pub hours_until_reserve: Option<f64>,
    pub reserve_warning: bool,
}

#[derive(Default, Deserialize, Serialize)]
struct State {
    scan_started_at_ms: Option<i64>,
    sample: Option<SpoolSample>,
}

impl State {
    fn load(journal: &Journal) -> Result<Self> {
        journal
            .get_state(STATE_KEY)?
            .map(|encoded| serde_json::from_str(&encoded).context("decode spool monitoring state"))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    fn persist(&self, journal: &Journal) -> Result<()> {
        journal.set_state(STATE_KEY, &serde_json::to_string(self)?)
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Usage {
    bytes: u64,
    files: u64,
}

impl Usage {
    fn add(&mut self, metadata: &Metadata) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_add(file_bytes(metadata)?)
            .context("spool byte count overflow")?;
        self.files = self
            .files
            .checked_add(1)
            .context("spool file count overflow")?;
        Ok(())
    }
}

struct Volume {
    available: u64,
    reserve: u64,
}

fn if_present<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn file_bytes(metadata: &Metadata) -> Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        metadata
            .blocks()
            .checked_mul(512)
            .context("spool allocation size overflow")
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        anyhow::bail!("allocated spool bytes require a Unix filesystem")
    }
}

// Payloads are immutable and published by hard link. A create or unlink
// changes the directory, even if the process dies before SQLite commits.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Stamp {
    inode: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

fn stamp(path: &Path) -> Result<Stamp> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = fs::symlink_metadata(path)?;
        anyhow::ensure!(meta.is_dir(), "invalid spool shard");
        Ok(Stamp {
            inode: meta.ino(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }
    #[cfg(not(unix))]
    anyhow::bail!("allocated spool bytes require a Unix filesystem")
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Shard {
    stamp: Stamp,
    usage: Usage,
}

fn shard_key(dir: &Path) -> Option<String> {
    let name = dir.file_name()?.to_str()?;
    (name.len() == 2 && name.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| format!("monitoring:spool-shard:v1:{name}"))
}

impl Shard {
    // The cache lock must span this read, the filesystem change and the
    // journal commit. Never apply a delta to an unverified baseline.
    pub(crate) fn load(db: &Connection, dir: &Path) -> Result<Option<Self>> {
        let Some(key) = shard_key(dir) else {
            return Ok(None);
        };
        let Some(encoded) = read_state(db, &key)? else {
            return Ok(None);
        };
        let Ok(shard) = serde_json::from_str::<Self>(&encoded) else {
            return Ok(None);
        };
        Ok((shard.stamp == stamp(dir)?).then_some(shard))
    }

    pub(crate) fn add(&mut self, file: &Metadata) -> Result<()> {
        self.usage.add(file)
    }

    pub(crate) fn remove(&mut self, file: &Metadata) -> Result<()> {
        self.usage.bytes = self
            .usage
            .bytes
            .checked_sub(file_bytes(file)?)
            .context("inconsistent allocated spool bytes")?;
        self.usage.files = self
            .usage
            .files
            .checked_sub(1)
            .context("inconsistent spool file count")?;
        Ok(())
    }

    pub(crate) fn save(&mut self, db: &Connection, dir: &Path) -> Result<()> {
        let key = shard_key(dir).context("invalid shard name")?;
        self.stamp = stamp(dir)?;
        write_state(db, &key, &serde_json::to_string(self)?)
    }
}

fn scan_files(dir: &Path) -> Result<Usage> {
    let mut usage = Usage::default();
    for entry in fs::read_dir(dir)? {
        let Some(entry) = if_present(entry)? else {
            continue;
        };
        if entry.file_name() != ".staging"
            && let Some(meta) = if_present(entry.metadata())?
            && meta.is_file()
        {
            usage.add(&meta)?;
        }
    }
    Ok(usage)
}

// Hold the lock for at most one shard. The first inventory and recovery
// after a crash must let the collector publish between directories.
fn spool_usage(root: &Path, journal: &Journal, audit: Option<&str>) -> Result<Usage> {
    let mut total = Usage::default();
    if !if_present(fs::symlink_metadata(root))?.is_some_and(|m| m.is_dir()) {
        return Ok(total);
    }
    let mut scanned = 0;
    let mut reused = 0;
    for entry in fs::read_dir(root)? {
        let Some(entry) = if_present(entry)? else {
            continue;
        };
        if entry.file_name() == ".staging" || entry.file_name() == ".cache.lock" {
            continue;
        }
        let Some(meta) = if_present(entry.metadata())? else {
            continue;
        };
        if meta.is_file() {
            total.add(&meta)?;
            continue;
        }
        if !meta.is_dir() {
            continue;
        }
        let dir = entry.path();
        let _lock = journal.shared_cache_lock()?;
        let usage = if !audit.is_some_and(|name| entry.file_name() == name)
            && let Some(shard) = Shard::load(journal.connection(), &dir)?
        {
            reused += 1;
            shard.usage
        } else {
            // Also count any nonstandard directories, without caching them.
            let mut shard = Shard {
                stamp: stamp(&dir)?,
                usage: scan_files(&dir)?,
            };
            if shard_key(&dir).is_some() && stamp(&dir)? == shard.stamp {
                shard.save(journal.connection(), &dir)?;
            }
            scanned += 1;
            shard.usage
        };
        total.bytes = total
            .bytes
            .checked_add(usage.bytes)
            .context("spool byte count overflow")?;
        total.files = total
            .files
            .checked_add(usage.files)
            .context("spool file count overflow")?;
    }
    tracing::info!(scanned, reused, "spool inventory complete");
    Ok(total)
}

fn forecast(
    previous: Option<&SpoolSample>,
    now_ms: i64,
    usage: Usage,
    volume: Volume,
) -> SpoolSample {
    let growth_bytes_per_hour = previous.and_then(|previous| {
        let elapsed_ms = now_ms.saturating_sub(previous.sampled_at_ms);
        if elapsed_ms <= 0 {
            return None;
        }
        let change = i128::from(usage.bytes) - i128::from(previous.bytes);
        Some(change as f64 * MILLIS_PER_HOUR / elapsed_ms as f64)
    });
    let hours_until_reserve = growth_bytes_per_hour
        .filter(|rate| *rate > 0.0)
        .map(|rate| volume.available.saturating_sub(volume.reserve) as f64 / rate);
    SpoolSample {
        sampled_at_ms: now_ms,
        bytes: usage.bytes,
        files: usage.files,
        growth_bytes_per_hour,
        volume_available_bytes: volume.available,
        volume_reserve_bytes: volume.reserve,
        hours_until_reserve,
        reserve_warning: hours_until_reserve.is_some_and(|hours| hours < RESERVE_WARNING_HOURS),
    }
}

/// Read the last successful spool sample without traversing the spool.
pub fn cached_spool(journal: &Journal) -> Result<Option<SpoolSample>> {
    Ok(State::load(journal)?.sample)
}

/// Measure allocated payload bytes and record a reserve forecast. The maintenance
/// worker owns sampling. Calls less than 60 seconds apart return the cached value.
pub fn sample_spool(data: &Path) -> Result<Option<SpoolSample>> {
    sample_at(data, Utc::now().timestamp_millis())
}

pub(crate) fn sample_at(data: &Path, now_ms: i64) -> Result<Option<SpoolSample>> {
    let journal = Journal::open(data)?;
    let mut state = State::load(&journal)?;
    if state
        .scan_started_at_ms
        .is_some_and(|previous| now_ms.saturating_sub(previous) < MIN_SAMPLE_INTERVAL_MS)
    {
        return Ok(state.sample);
    }
    // Audit one of the 256 immutable shards each hour as a backstop for
    // coarse timestamps or out-of-band edits that preserve directory times.
    let hour = now_ms.div_euclid(3_600_000);
    let audit = state
        .scan_started_at_ms
        .filter(|previous| previous.div_euclid(3_600_000) != hour)
        .map(|_| format!("{:02x}", hour.rem_euclid(256)));

    // Persist the throttle before traversal so a failed or interrupted scan
    // cannot repeatedly restart on immediate maintenance passes.
    state.scan_started_at_ms = Some(now_ms);
    state.persist(&journal)?;

    let spool = data.join("payloads");
    let usage = spool_usage(&spool, &journal, audit.as_deref())?;
    let filesystem = fs2::statvfs(data).context("measure spool volume headroom")?;
    let volume = Volume {
        available: filesystem.available_space(),
        reserve: (u128::from(filesystem.total_space()) * 15).div_ceil(100) as u64,
    };
    state.sample = Some(forecast(state.sample.as_ref(), now_ms, usage, volume));
    state.persist(&journal)?;
    Ok(state.sample)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn counts_allocated_payload_files_without_staging_or_symlinks() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path().join("payloads");
        let shard = root.join("12");
        let outside = directory.path().join("outside");
        fs::create_dir_all(&shard)?;
        fs::create_dir_all(root.join(".staging"))?;
        fs::create_dir(&outside)?;

        let stored = shard.join("payload.zst");
        fs::write(&stored, vec![1; 8_193])?;
        fs::write(root.join(".staging").join("pending"), vec![2; 9_000])?;
        fs::write(outside.join("foreign.zst"), vec![3; 10_000])?;
        std::os::unix::fs::symlink(&outside, root.join("id"))?;
        std::os::unix::fs::symlink(outside.join("foreign.zst"), shard.join("pointer.zst"))?;

        let journal = Journal::open(directory.path())?;
        let actual = spool_usage(&root, &journal, None)?;
        assert_eq!(actual.files, 1);
        assert_eq!(actual.bytes, file_bytes(&stored.metadata()?)?);
        assert_eq!(spool_usage(&root.join("gone"), &journal, None)?.files, 0);
        assert_eq!(spool_usage(&root.join("id"), &journal, None)?.files, 0);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn persists_sample_and_throttles_another_worker_pass() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let data = directory.path();
        let initial = sample_at(data, 10_000)?.unwrap();
        let shard = data.join("payloads").join("12");
        fs::create_dir(&shard)?;
        fs::write(shard.join("payload.zst"), b"compressed bytes")?;

        assert_eq!(sample_at(data, 69_999)?, Some(initial));
        let latest = sample_at(data, 70_000)?.unwrap();
        assert_eq!(latest.files, 1);
        assert_eq!(latest.sampled_at_ms, 70_000);
        let journal = Journal::open_readonly(data)?;
        assert_eq!(cached_spool(&journal)?, Some(latest));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn reconciles_stale_missing_corrupt_and_rotating_shards() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let data = directory.path();
        let dir = data.join("payloads/01");
        let journal = Journal::open(data)?;
        fs::create_dir(&dir)?;
        let file = dir.join("original");
        fs::write(&file, b"first")?;
        let first = sample_at(data, 0)?.unwrap();
        assert_eq!(first.files, 1);
        let key = shard_key(&dir).unwrap();
        let mut stale: Shard = serde_json::from_str(&journal.get_state(&key)?.unwrap())?;
        stale.stamp.inode = 0;
        journal.set_state(&key, &serde_json::to_string(&stale)?)?;
        fs::write(dir.join("orphan"), b"published before a crash")?;
        assert!(Shard::load(journal.connection(), &dir)?.is_none());
        let second = sample_at(data, 60_000)?.unwrap();
        assert_eq!(second.files, 2);
        assert_eq!(second.bytes, scan_files(&dir)?.bytes);
        journal.set_state(&key, "broken")?;
        assert_eq!(sample_at(data, 120_000)?.unwrap().files, 2);
        assert!(Shard::load(journal.connection(), &dir)?.is_some());
        // In-place changes violate the immutable-file convention. The
        // scheduled audit can still repair them without a directory change.
        fs::write(&file, vec![0x41; 131_072])?;
        let audited = sample_at(data, 3_600_000)?.unwrap();
        assert_eq!(audited.bytes, scan_files(&dir)?.bytes);
        assert!(audited.bytes > second.bytes);
        fs::rename(&dir, data.join("missing"))?;
        assert_eq!(sample_at(data, 3_660_000)?.unwrap().files, 0);
        Ok(())
    }

    #[test]
    fn projects_positive_spool_growth_and_warns_below_six_hours() {
        let usage = |bytes| Usage { bytes, files: 1 };
        let volume = |available| Volume {
            available,
            reserve: 1_500,
        };
        let first = forecast(None, 0, usage(500), volume(10_000));
        assert_eq!(first.growth_bytes_per_hour, None);
        assert_eq!(first.hours_until_reserve, None);
        assert!(!first.reserve_warning);

        let hour = MILLIS_PER_HOUR as i64;
        let threshold = forecast(Some(&first), hour, usage(1_000), volume(4_500));
        assert_eq!(threshold.growth_bytes_per_hour, Some(500.0));
        assert_eq!(threshold.hours_until_reserve, Some(6.0));
        assert!(!threshold.reserve_warning);

        let approaching = forecast(Some(&first), hour, usage(1_000), volume(3_500));
        assert_eq!(approaching.hours_until_reserve, Some(4.0));
        assert!(approaching.reserve_warning);
        let at_reserve = forecast(Some(&first), hour, usage(1_000), volume(1_400));
        assert_eq!(at_reserve.hours_until_reserve, Some(0.0));
        assert!(at_reserve.reserve_warning);

        let shrinking = forecast(Some(&approaching), 2 * hour, usage(500), volume(3_600));
        assert_eq!(shrinking.growth_bytes_per_hour, Some(-500.0));
        assert_eq!(shrinking.hours_until_reserve, None);
        assert!(!shrinking.reserve_warning);
    }
}
