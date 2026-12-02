use std::env;
use std::process::ExitStatus;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

const MEMORY_SETTING: &str = "ARCHIVE_WORKER_MEMORY_MB";
const DEFAULT_MEMORY_MIB: u64 = 768;
const BYTES_PER_MIB: u64 = 1024 * 1024;
#[cfg(target_os = "linux")]
const OOM_SCORE_ADJ: i32 = 500;

pub struct WorkerLimits {
    address_space_bytes: u64,
}

impl WorkerLimits {
    pub fn from_env() -> Result<Self> {
        let value = match env::var(MEMORY_SETTING) {
            Ok(value) => Some(value),
            Err(env::VarError::NotPresent) => None,
            Err(error) => return Err(error).context("read ARCHIVE_WORKER_MEMORY_MB"),
        };
        Self::parse(value.as_deref())
    }

    fn parse(value: Option<&str>) -> Result<Self> {
        let memory = value
            .map(str::parse::<u64>)
            .transpose()
            .context("ARCHIVE_WORKER_MEMORY_MB must be a positive integer in MiB")?
            .unwrap_or(DEFAULT_MEMORY_MIB);
        ensure!(memory > 0, "ARCHIVE_WORKER_MEMORY_MB must be positive");
        let address_space_bytes = memory
            .checked_mul(BYTES_PER_MIB)
            .context("ARCHIVE_WORKER_MEMORY_MB exceeds supported address space")?;
        Ok(Self {
            address_space_bytes,
        })
    }

    /// Install the limits in the maintenance process before starting Tokio.
    #[cfg(target_os = "linux")]
    pub fn apply(&self) -> Result<()> {
        use nix::sys::resource::{Resource::RLIMIT_AS, getrlimit, setrlimit};

        let (soft, hard) =
            getrlimit(RLIMIT_AS).context("read inherited worker address-space limit")?;
        let limit = u128::from(self.address_space_bytes)
            .min(u128::from(soft))
            .min(u128::from(hard)) as _;
        setrlimit(RLIMIT_AS, limit, limit).context("set worker address-space limit")?;
        tracing::info!(
            address_space_bytes = limit,
            "maintenance worker address-space limit set"
        );

        match prefer_worker_for_oom() {
            Ok(oom_score_adj) => {
                tracing::info!(oom_score_adj, "maintenance worker OOM preference set")
            }
            Err(error) => tracing::warn!(%error, "could not set maintenance worker OOM preference"),
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    pub fn apply(&self) -> Result<()> {
        tracing::info!(
            requested_address_space_bytes = self.address_space_bytes,
            "maintenance worker resource limits are available on Linux"
        );
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn prefer_worker_for_oom() -> Result<i32> {
    const OOM_SCORE_PATH: &str = "/proc/self/oom_score_adj";
    let current = std::fs::read_to_string(OOM_SCORE_PATH)?
        .trim()
        .parse::<i32>()
        .context("parse inherited OOM preference")?;
    if current < OOM_SCORE_ADJ {
        std::fs::write(OOM_SCORE_PATH, OOM_SCORE_ADJ.to_string())?;
    }
    Ok(current.max(OOM_SCORE_ADJ))
}

struct RestartPolicy {
    initial_delay: Duration,
    max_delay: Duration,
    stable_after: Duration,
    shutdown_grace: Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            stable_after: Duration::from_secs(300),
            shutdown_grace: Duration::from_secs(5),
        }
    }
}

/// Restart the child independently of the collector. A replacement is only
/// spawned after the previous child has exited and been reaped.
pub async fn supervise(command: Command, shutdown: CancellationToken) -> Result<()> {
    supervise_with_policy(command, shutdown, RestartPolicy::default()).await
}

async fn supervise_with_policy(
    mut command: Command,
    shutdown: CancellationToken,
    policy: RestartPolicy,
) -> Result<()> {
    command.kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);

    let mut delay = policy.initial_delay;
    while !shutdown.is_cancelled() {
        match command.spawn() {
            Ok(mut child) => {
                let started = Instant::now();
                tracing::info!(pid = child.id(), "maintenance worker started");
                let result = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return stop_child(&mut child, policy.shutdown_grace).await,
                    result = wait_for_worker(&mut child) => result,
                };
                if started.elapsed() >= policy.stable_after {
                    delay = policy.initial_delay;
                }
                match result {
                    Ok(status) => tracing::warn!(
                        %status, retry_seconds = delay.as_secs_f64(),
                        "maintenance worker exited; collection continues"
                    ),
                    Err(error) => {
                        tracing::error!(
                            %error, retry_seconds = delay.as_secs_f64(),
                            "could not wait for maintenance worker; collection continues"
                        );
                        stop_child(&mut child, policy.shutdown_grace).await?;
                    }
                }
            }
            Err(error) => tracing::error!(
                %error, retry_seconds = delay.as_secs_f64(),
                "could not start maintenance worker; collection continues"
            ),
        }

        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = sleep(delay) => {}
        }
        delay = delay.saturating_mul(2).min(policy.max_delay);
    }
    Ok(())
}

#[cfg(all(target_os = "linux", not(target_env = "uclibc")))]
async fn wait_for_worker(child: &mut Child) -> Result<ExitStatus> {
    use nix::errno::Errno;
    use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
    use tokio::signal::unix::{SignalKind, signal};

    let group = worker_group(child)?;
    let mut exits = signal(SignalKind::child()).context("watch maintenance worker exit")?;
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOWAIT | WaitPidFlag::WNOHANG;
    loop {
        match waitid(Id::Pid(group), flags) {
            Ok(WaitStatus::StillAlive) => {
                exits
                    .recv()
                    .await
                    .context("maintenance exit signal stream closed")?;
            }
            Err(Errno::EINTR) => continue,
            Err(error) => return Err(error).context("inspect exiting maintenance worker"),
            Ok(_) => break,
        }
    }
    // Inspect without reaping first. The leader still owns its PID, so the
    // group number cannot have been assigned to an unrelated new process.
    kill_group_and_reap(child, group).await
}

#[cfg(not(all(target_os = "linux", not(target_env = "uclibc"))))]
async fn wait_for_worker(child: &mut Child) -> Result<ExitStatus> {
    child.wait().await.context("reap maintenance worker")
}

#[cfg(unix)]
fn worker_group(child: &Child) -> Result<nix::unistd::Pid> {
    let id = i32::try_from(
        child
            .id()
            .context("maintenance worker has already been reaped")?,
    )?;
    ensure!(
        id > 0,
        "maintenance worker process-group ID must be positive"
    );
    Ok(nix::unistd::Pid::from_raw(id))
}

#[cfg(unix)]
fn signal_worker_group(group: nix::unistd::Pid, signal: nix::sys::signal::Signal) -> Result<()> {
    match nix::sys::signal::killpg(group, signal) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => Ok(()),
        Err(error) => Err(error).context("signal maintenance worker process group"),
    }
}

#[cfg(unix)]
async fn kill_group_and_reap(child: &mut Child, group: nix::unistd::Pid) -> Result<ExitStatus> {
    use nix::errno::Errno;
    use nix::sys::signal::{Signal::SIGKILL, killpg};

    if let Err(error) = signal_worker_group(group, SIGKILL) {
        // Some kernels refuse a group signal while the group's only member is
        // an exited, unreaped leader. Confirm that reaping leaves no group.
        if let Some(status) = child.try_wait().context("check maintenance worker exit")?
            && killpg(group, None) == Err(Errno::ESRCH)
        {
            return Ok(status);
        }
        return Err(error);
    }
    child.wait().await.context("reap maintenance worker")
}

#[cfg(unix)]
async fn stop_child(child: &mut Child, grace: Duration) -> Result<()> {
    use nix::sys::signal::Signal::SIGTERM;

    if child.id().is_none() {
        return child
            .wait()
            .await
            .map(|_| ())
            .context("reap maintenance worker");
    }
    let group = worker_group(child)?;
    if let Err(error) = signal_worker_group(group, SIGTERM) {
        tracing::warn!(%error, "could not signal graceful maintenance shutdown");
        return kill_group_and_reap(child, group).await.map(|_| ());
    }
    #[cfg(all(target_os = "linux", not(target_env = "uclibc")))]
    if let Ok(status) = tokio::time::timeout(grace, wait_for_worker(child)).await {
        status?;
        return Ok(());
    }
    // Platforms without waitid must keep the leader unreaped during the grace
    // period so the group remains safe to signal even if the leader exits.
    #[cfg(not(all(target_os = "linux", not(target_env = "uclibc"))))]
    sleep(grace).await;
    kill_group_and_reap(child, group).await.map(|_| ())
}

#[cfg(not(unix))]
async fn stop_child(child: &mut Child, _grace: Duration) -> Result<()> {
    child
        .kill()
        .await
        .context("stop and reap maintenance worker")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_memory_setting_has_checked_mib_units() -> Result<()> {
        assert_eq!(
            WorkerLimits::parse(None)?.address_space_bytes,
            768 * BYTES_PER_MIB
        );
        assert_eq!(
            WorkerLimits::parse(Some("512"))?.address_space_bytes,
            512 * BYTES_PER_MIB
        );
        for invalid in ["", "0", "-1", "4MiB", "18446744073709551615"] {
            assert!(
                WorkerLimits::parse(Some(invalid)).is_err(),
                "accepted {invalid}"
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn collection_progress_continues_while_failed_worker_restarts() -> Result<()> {
        use std::path::Path;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let data = tempfile::tempdir()?;
        let first = data.path().join("first-pid");
        let second = data.path().join("second-pid");
        let fail_first = data.path().join("fail-first");
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(
                r#"
            if [ ! -f "$1" ]; then
                printf '%s\n' "$$" >"$1"
                while [ ! -f "$3" ]; do sleep 0.01; done
                exit 42
            fi
            if kill -0 "$(cat "$1")" 2>/dev/null; then
                exit 43
            fi
            printf '%s\n' "$$" >"$2"
            exec sleep 30
            "#,
            )
            .arg("mock-worker")
            .arg(&first)
            .arg(&second)
            .arg(&fail_first);

        let stop_worker = CancellationToken::new();
        let worker_task = tokio::spawn(supervise_with_policy(
            command,
            stop_worker.clone(),
            RestartPolicy {
                initial_delay: Duration::from_millis(120),
                max_delay: Duration::from_millis(240),
                stable_after: Duration::from_secs(5),
                shutdown_grace: Duration::from_secs(1),
            },
        ));

        let stop_collection = CancellationToken::new();
        let polls = Arc::new(AtomicUsize::new(0));
        let collector_task = tokio::spawn({
            let polls = Arc::clone(&polls);
            let stop = stop_collection.clone();
            async move {
                let mut slots = tokio::time::interval(Duration::from_millis(10));
                loop {
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = slots.tick() => {polls.fetch_add(1, Ordering::Relaxed);}
                    }
                }
            }
        });

        async fn wait_for_pid(path: &Path) -> Result<i32> {
            Ok(tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(value) = std::fs::read_to_string(path)
                        && let Ok(pid) = value.trim().parse()
                    {
                        return pid;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await?)
        }

        let result = async {
            let first_pid = wait_for_pid(&first).await?;
            let polls_before_restart = polls.load(Ordering::Relaxed);
            std::fs::write(&fail_first, b"")?;
            let second_pid = wait_for_pid(&second).await?;
            assert_ne!(first_pid, second_pid);
            assert!(polls.load(Ordering::Relaxed) > polls_before_restart);
            assert!(!stop_collection.is_cancelled());
            Ok::<_, anyhow::Error>(second_pid)
        }
        .await;

        stop_collection.cancel();
        collector_task.await?;
        stop_worker.cancel();
        worker_task.await??;
        let second_pid = nix::unistd::Pid::from_raw(result?);
        assert_eq!(
            nix::sys::signal::kill(second_pid, None),
            Err(nix::errno::Errno::ESRCH),
            "supervisor must reap the final child"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stopping_worker_terminates_descendants_that_ignore_sigterm() -> Result<()> {
        let data = tempfile::tempdir()?;
        let heartbeat = data.path().join("heartbeat");
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(
                r#"
                sh -c 'trap "" TERM; while :; do printf x >>"$1"; sleep 0.02; done' heartbeat "$1" &
                exec sleep 30
                "#,
            )
            .arg("mock-worker")
            .arg(&heartbeat);
        let stop = CancellationToken::new();
        let task = tokio::spawn(supervise_with_policy(
            command,
            stop.clone(),
            RestartPolicy {
                shutdown_grace: Duration::from_millis(100),
                ..RestartPolicy::default()
            },
        ));
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            while std::fs::metadata(&heartbeat).map_or(0, |stat| stat.len()) < 2 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        stop.cancel();
        task.await??;
        observed.context("worker descendant never wrote a heartbeat")?;
        sleep(Duration::from_millis(20)).await;
        let final_size = std::fs::metadata(&heartbeat)?.len();
        sleep(Duration::from_millis(100)).await;
        assert_eq!(std::fs::metadata(&heartbeat)?.len(), final_size);
        Ok(())
    }
}
