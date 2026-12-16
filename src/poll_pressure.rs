//! A transient signal between the live collector and its maintenance process.
//! Keep it out of the SQLite writer queue that may itself be stalled.
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime};

const MARKER: &str = ".poll-pressure";
const QUIET: Duration = Duration::from_secs(5);

pub(crate) struct Signal {
    path: PathBuf,
    last_ms: AtomicI64,
}

impl Signal {
    pub(crate) fn new(data: &Path) -> Self {
        Self {
            path: data.join(MARKER),
            last_ms: AtomicI64::new(0),
        }
    }

    pub(crate) fn notify(&self) {
        // Coalesce concurrent deadlines across feeds. The request never waits
        // on the filesystem for this advisory hint.
        let now = chrono::Utc::now().timestamp_millis();
        let last = self.last_ms.load(Ordering::Relaxed);
        if (0..1_000).contains(&(now - last))
            || self
                .last_ms
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            if let Err(error) = touch(&path) {
                tracing::warn!(%error, "unable to signal poll delay");
            }
        });
    }
}

fn touch(path: &Path) -> std::io::Result<()> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?
        .set_modified(SystemTime::now())
}

pub fn active(data: &Path) -> bool {
    fs::metadata(data.join(MARKER))
        .and_then(|m| m.modified())
        .ok()
        .and_then(|time| time.elapsed().ok())
        .is_some_and(|age| age < QUIET)
}

/// Only call from blocking workers, outside live journal transactions and
/// cache locks. The signal expires automatically after a collector restart.
pub(crate) fn yield_to_polls(data: &Path) {
    if active(data) {
        tracing::info!("pausing background work for delayed polls");
        while active(data) {
            std::thread::sleep(Duration::from_millis(250));
        }
        tracing::info!("resuming background work after poll recovery");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_is_local_to_the_volume_and_expires_without_a_writer() -> std::io::Result<()> {
        let collector = tempfile::tempdir()?;
        let nightly = tempfile::tempdir()?;
        let marker = collector.path().join(MARKER);
        assert!(!active(collector.path()));
        touch(&marker)?;
        assert!(active(collector.path()));
        assert!(!active(nightly.path()));
        fs::File::options()
            .write(true)
            .open(marker)?
            .set_modified(SystemTime::now() - QUIET)?;
        assert!(!active(collector.path()));
        Ok(())
    }
}
