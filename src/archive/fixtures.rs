//! Local test archives, including prior generations used by restore tests.
//! Write the same shards and manifest as nightly in a disposable workspace.

use super::*;
use std::fs;

pub(crate) fn compact_test_day(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
) -> Result<Vec<PathBuf>> {
    compact_test_day_with_layout(journal, outbox, date, ArchiveLayout::ReplayOnly)
}

pub(super) fn compact_test_day_with_layout(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
    layout: ArchiveLayout,
) -> Result<Vec<PathBuf>> {
    let reserve = Arc::new(DiskReserve {
        available: Box::new(|| Ok(1_000_000_000)),
        minimum: 150_000_000,
        allocation_block: 4_096,
    });
    fixture_with_reserve(journal, outbox, date, &reserve, layout)
}

pub(super) fn fixture_with_reserve(
    journal: &Journal,
    outbox: &Path,
    date: NaiveDate,
    reserve: &Arc<DiskReserve>,
    layout: ArchiveLayout,
) -> Result<Vec<PathBuf>> {
    ensure!(
        journal.evicted_partitions(date)?.is_empty(),
        "restore all evicted agency partitions before compacting {date}"
    );
    let parent = outbox.parent().context("missing fixture directory")?;
    let mut manifests = Vec::new();
    for mut plan in plan_partitions(journal, date, layout)? {
        let key = manifest_path(&plan);
        let path = outbox.join(&key);
        if path.exists() {
            verify::validate_local_or_uploaded(journal, &path, &plan)?;
        } else {
            let stage = tempfile::Builder::new()
                .prefix("replay-")
                .tempdir_in(parent)?;
            write_replay(journal, &mut plan, stage.path(), reserve)?;
            for file in &plan.files {
                crate::raw::durable_write(
                    &outbox.join(&file.path),
                    &fs::read(stage.path().join(&file.path))?,
                )?;
            }
            crate::raw::durable_write(&path, &fs::read(stage.path().join(key))?)?;
        }
        manifests.push(path);
    }
    Ok(manifests)
}
