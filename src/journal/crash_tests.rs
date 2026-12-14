use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;

use super::{Capture, Context, Duration, Journal, Path, Result, fs, sha256};

const DIRECTORY_ENV: &str = "GTFSRT_JOURNAL_CRASH_TEST_DIRECTORY";
const BOUNDARY_ENV: &str = "GTFSRT_JOURNAL_CRASH_TEST_BOUNDARY";
const BASELINE_ACK: &str = "baseline capture acknowledged";
const HIT_BOUNDARY: &str = "writer paused at durability boundary";
const BASELINE_ID: &str = "acknowledged-attempt";
const CRASHED_ID: &str = "crashed-attempt";
const PROGRESS_KEY: &str = "crash-test.progress";
const BASELINE_PAYLOAD: &[u8] = b"synthetic acknowledged response";
const CRASHED_PAYLOAD: &[u8] = b"synthetic new response in the interrupted writer";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Boundary {
    DuringTemporaryWrite,
    BeforeJournalCommit,
    AfterJournalCommit,
}

impl Boundary {
    fn name(self) -> &'static str {
        match self {
            Self::DuringTemporaryWrite => "temporary-write",
            Self::BeforeJournalCommit => "before-commit",
            Self::AfterJournalCommit => "after-commit",
        }
    }
}

pub(super) fn pause_at_boundary() -> Result<()> {
    {
        let mut output = std::io::stdout().lock();
        writeln!(output, "{HIT_BOUNDARY}")?;
        output.flush()?;
    }
    // SIGKILL from the parent ends the subprocess without running destructors.
    loop {
        thread::park();
    }
}

#[test]
#[ignore = "invoked by the durability tests in a separate process"]
fn writer_subprocess() -> Result<()> {
    let directory = std::env::var_os(DIRECTORY_ENV).context("missing test journal directory")?;
    let boundary = std::env::var(BOUNDARY_ENV)?;
    let boundary = [
        Boundary::DuringTemporaryWrite,
        Boundary::BeforeJournalCommit,
        Boundary::AfterJournalCommit,
    ]
    .into_iter()
    .find(|candidate| candidate.name() == boundary)
    .context("unknown durability boundary")?;
    let mut journal = Journal::open(Path::new(&directory))?;
    journal.commit_with_state(
        &observation(BASELINE_ID, 1_000, Some(BASELINE_PAYLOAD)),
        Some(BASELINE_PAYLOAD),
        Some((PROGRESS_KEY, "baseline")),
    )?;
    {
        let mut output = std::io::stdout().lock();
        writeln!(output, "{BASELINE_ACK}")?;
        output.flush()?;
    }

    let mut reserved = observation(CRASHED_ID, 31_000, None);
    reserved.started_at = None;
    reserved.outcome = "failed".to_owned();
    reserved.http_status = None;
    reserved.validation_status = "not_attempted".to_owned();
    reserved.gtfs_rt_version = None;
    reserved.entity_count = None;
    journal.reserve_attempt(&reserved)?;
    journal.crash_boundary = Some(boundary);
    journal.commit_with_state(
        &observation(CRASHED_ID, 31_000, Some(CRASHED_PAYLOAD)),
        Some(CRASHED_PAYLOAD),
        Some((PROGRESS_KEY, "new")),
    )?;
    anyhow::bail!("writer returned an acknowledgement without pausing at {boundary:?}")
}

#[test]
fn sigkill_during_temporary_write_discards_only_unfinished_payload() -> Result<()> {
    let data = tempfile::tempdir()?;
    kill_writer_at(data.path(), Boundary::DuringTemporaryWrite)?;
    let mut journal = Journal::open(data.path())?;
    assert_baseline(&journal, 1, "baseline")?;
    let staging = journal.spool.join(".staging");
    let staged = fs::read_dir(&staging)?.collect::<std::io::Result<Vec<_>>>()?;
    assert_eq!(staged.len(), 1);
    assert!(
        staged[0].metadata()?.len() > 0,
        "the interrupted encoder wrote actual temporary bytes"
    );
    assert!(
        !journal
            .payload_path(&sha256(CRASHED_PAYLOAD))?
            .try_exists()?
    );

    recover_twice(&mut journal)?;
    assert!(fs::read_dir(staging)?.next().is_none());
    assert_interrupted(&journal)?;
    assert!(
        !journal
            .payload_path(&sha256(CRASHED_PAYLOAD))?
            .try_exists()?
    );
    Ok(())
}

#[test]
fn sigkill_before_commit_rolls_back_capture_and_preserves_adoptable_payload() -> Result<()> {
    let data = tempfile::tempdir()?;
    let shard = &sha256(CRASHED_PAYLOAD)[..2];
    fs::create_dir_all(data.path().join("payloads").join(shard))?;
    let sample = crate::monitoring::sample_at(data.path(), 0)?.unwrap();
    assert_eq!(sample.files, 0);
    kill_writer_at(data.path(), Boundary::BeforeJournalCommit)?;
    let mut journal = Journal::open(data.path())?;
    assert_baseline(&journal, 1, "baseline")?;
    let hash = sha256(CRASHED_PAYLOAD);
    let path = journal.payload_path(&hash)?;
    let orphan_inode = fs::metadata(&path)?.ino();
    let recovered = crate::monitoring::sample_at(data.path(), 60_000)?.unwrap();
    assert_eq!(recovered.files, 2, "include the uncommitted hard link");
    assert_eq!(journal.read_payload(&hash)?, CRASHED_PAYLOAD);

    recover_twice(&mut journal)?;
    assert_interrupted(&journal)?;
    assert_eq!(journal.read_payload(&hash)?, CRASHED_PAYLOAD);
    journal.commit(
        &observation("later-observation", 61_000, Some(CRASHED_PAYLOAD)),
        Some(CRASHED_PAYLOAD),
    )?;
    assert_eq!(fs::metadata(path)?.ino(), orphan_inode);
    let adopted = crate::monitoring::sample_at(data.path(), 120_000)?.unwrap();
    assert_eq!(adopted.files, 2);
    assert_eq!(adopted.bytes, recovered.bytes);
    recover_twice(&mut journal)?;
    assert_eq!(journal.latest_sequence()?, 3);
    let adopted = &journal.captures_after(2, 1)?[0].1;
    assert_eq!(adopted.attempt_id, "later-observation");
    assert_eq!(adopted.payload_sha256.as_deref(), Some(hash.as_str()));
    assert_eq!(journal.read_payload(&hash)?, CRASHED_PAYLOAD);
    Ok(())
}

#[test]
fn sigkill_after_commit_keeps_unacknowledged_capture_and_does_not_recover_it_twice() -> Result<()> {
    let data = tempfile::tempdir()?;
    kill_writer_at(data.path(), Boundary::AfterJournalCommit)?;
    let mut journal = Journal::open(data.path())?;
    assert_baseline(&journal, 2, "new")?;

    recover_twice(&mut journal)?;
    assert_baseline(&journal, 2, "new")?;
    let second = &journal.captures_after(1, 1)?[0].1;
    assert_eq!(second.attempt_id, CRASHED_ID);
    assert_eq!(second.scheduled_at, 31_000);
    assert_eq!(second.error_category, None);
    let hash = second
        .payload_sha256
        .as_deref()
        .context("missing committed payload reference")?;
    assert_eq!(journal.read_payload(hash)?, CRASHED_PAYLOAD);
    Ok(())
}

fn kill_writer_at(directory: &Path, boundary: Boundary) -> Result<()> {
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "journal::crash_tests::writer_subprocess",
            "--ignored",
            "--nocapture",
        ])
        .env(DIRECTORY_ENV, directory)
        .env(BOUNDARY_ENV, boundary.name())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .context("start isolated journal writer")?;
    let output = child.stdout.take().expect("writer stdout was piped");
    let (ack, ready) = mpsc::channel();
    let reader = thread::spawn(move || -> std::io::Result<()> {
        let mut acknowledged = false;
        for line in BufReader::new(output).lines() {
            match line?.as_str() {
                BASELINE_ACK => acknowledged = true,
                HIT_BOUNDARY => {
                    let _ = ack.send(acknowledged);
                    break;
                }
                _ => {}
            }
        }
        Ok(())
    });

    let baseline_acknowledged = ready.recv_timeout(Duration::from_secs(15));
    let killed = child.kill();
    let status = child.wait();
    reader.join().expect("writer output reader panicked")?;
    assert!(
        baseline_acknowledged.with_context(|| format!("writer did not reach {boundary:?}"))?,
        "writer must acknowledge the first capture before crashing"
    );
    killed.context("send SIGKILL to the isolated writer")?;
    assert_eq!(
        status?.signal(),
        Some(nix::sys::signal::Signal::SIGKILL as i32),
        "writer did not die at the requested boundary"
    );
    Ok(())
}

fn recover_twice(journal: &mut Journal) -> Result<()> {
    for recovered_at in [100_000, 100_001] {
        journal.recover_spool()?;
        journal.recover_pending(recovered_at)?;
    }
    Ok(())
}

fn assert_baseline(journal: &Journal, sequence: i64, expected_progress: &str) -> Result<()> {
    assert_eq!(journal.latest_sequence()?, sequence);
    let baseline = &journal.captures_after(0, 1)?[0].1;
    assert_eq!(baseline.attempt_id, BASELINE_ID);
    let hash = baseline
        .payload_sha256
        .as_deref()
        .context("baseline payload reference was lost")?;
    assert_eq!(journal.read_payload(hash)?, BASELINE_PAYLOAD);
    assert_eq!(
        journal.get_state(PROGRESS_KEY)?.as_deref(),
        Some(expected_progress)
    );
    Ok(())
}

fn assert_interrupted(journal: &Journal) -> Result<()> {
    let captures = journal.captures_after(0, 8)?;
    assert_eq!(captures.len(), 2);
    let (sequence, interrupted) = &captures[1];
    assert_eq!(*sequence, 2);
    assert_eq!(interrupted.attempt_id, CRASHED_ID);
    assert_eq!(interrupted.scheduled_at, 31_000);
    assert_eq!(interrupted.completed_at, 100_000);
    assert_eq!(interrupted.started_at, None);
    assert_eq!(interrupted.error_category.as_deref(), Some("interrupted"));
    assert_eq!(interrupted.payload_sha256, None);
    assert_eq!(
        journal.get_state(PROGRESS_KEY)?.as_deref(),
        Some("baseline")
    );
    Ok(())
}

fn observation(id: &str, scheduled_at: i64, payload: Option<&[u8]>) -> Capture {
    let mut capture = super::tests::capture(scheduled_at, payload);
    capture.attempt_id = id.to_owned();
    capture
}
