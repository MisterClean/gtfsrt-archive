//! An operator-requested benchmark with a durable, single-use request ID.

use std::{env, future::Future, io::ErrorKind, path::Path};

use anyhow::{Context, Result, anyhow, ensure};
use chrono::{NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{archive, journal::Journal, model::sha256, raw};

const ID_ENV: &str = "ARCHIVE_BENCHMARK_ID";
const START_ENV: &str = "ARCHIVE_BENCHMARK_START";
const END_ENV: &str = "ARCHIVE_BENCHMARK_END_EXCLUSIVE";
const SCRATCH: &str = ".worker-benchmark";
const REPORT_PREFIX: &str = "validation/benchmarks/v1";

struct Request {
    id: String,
    start: NaiveDate,
    end_exclusive: NaiveDate,
}

impl Request {
    fn read() -> Result<Option<Self>> {
        let id = env_text(ID_ENV)?;
        let start = env_text(START_ENV)?;
        let end = env_text(END_ENV)?;
        Self::parse(
            id.as_deref(),
            start.as_deref(),
            end.as_deref(),
            Utc::now().date_naive(),
        )
    }

    fn parse(
        id: Option<&str>,
        start: Option<&str>,
        end: Option<&str>,
        today: NaiveDate,
    ) -> Result<Option<Self>> {
        let (id, start, end) = match (id, start, end) {
            (None, None, None) => return Ok(None),
            (Some(id), Some(start), Some(end)) => (id, start, end),
            _ => return Err(anyhow!("set {ID_ENV}, {START_ENV}, and {END_ENV} together")),
        };
        ensure!(
            !id.is_empty()
                && id.len() <= 64
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')),
            "{ID_ENV} must be 1–64 ASCII letters, digits, underscores, or hyphens"
        );
        let start = parse_date(start, START_ENV)?;
        let end_exclusive = parse_date(end, END_ENV)?;
        ensure!(
            start < end_exclusive && end_exclusive <= today,
            "benchmark range must cover closed UTC dates with start before exclusive end"
        );
        Ok(Some(Self {
            id: id.into(),
            start,
            end_exclusive,
        }))
    }

    fn state_key(&self) -> String {
        format!("worker_benchmark:v1:{}", self.id)
    }

    fn record(&self, status: Status) -> Record {
        Record {
            start: self.start,
            end_exclusive: self.end_exclusive,
            status,
        }
    }
}

fn env_text(key: &str) -> Result<Option<String>> {
    match env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(anyhow!("{key} must be valid UTF-8")),
    }
}

fn parse_date(value: &str, key: &str) -> Result<NaiveDate> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| anyhow!("{key} must be a UTC date in YYYY-MM-DD format"))?;
    ensure!(
        date.to_string() == value,
        "{key} must be a UTC date in YYYY-MM-DD format"
    );
    Ok(date)
}

#[derive(Deserialize, Serialize)]
struct Record {
    start: NaiveDate,
    end_exclusive: NaiveDate,
    #[serde(flatten)]
    status: Status,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case", tag = "status")]
enum Status {
    Running,
    Succeeded { report_key: String },
    Failed { error: String },
    Interrupted,
}

fn save(journal: &Journal, request: &Request, status: Status) -> Result<()> {
    journal.set_state(
        &request.state_key(),
        &serde_json::to_string(&request.record(status))?,
    )
}

fn begin(data: &Path, request: &Request) -> Result<bool> {
    let journal = Journal::open(data)?;
    let Some(record) = journal.get_state(&request.state_key())? else {
        save(&journal, request, Status::Running)?;
        return Ok(true);
    };
    let record: Record =
        serde_json::from_str(&record).context("read worker benchmark request state")?;
    ensure!(
        record.start == request.start && record.end_exclusive == request.end_exclusive,
        "worker benchmark ID already belongs to another date range"
    );
    if matches!(record.status, Status::Running) {
        save(&journal, request, Status::Interrupted)?;
        tracing::warn!(
            benchmark_id = %request.id,
            "worker benchmark was interrupted; use a new request ID to run again"
        );
    }
    Ok(false)
}

async fn clear_scratch(path: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

async fn execute(
    data: &Path,
    scratch: &Path,
    request: &Request,
    benchmark: impl Future<Output = Result<Value>>,
) -> Result<bool> {
    if !begin(data, request)? {
        return Ok(false);
    }
    let started_at = Utc::now();
    tracing::info!(
        benchmark_id = %request.id,
        start = %request.start,
        end_exclusive = %request.end_exclusive,
        "worker benchmark started"
    );

    // Report only a fixed stage on failure. Errors from archive inputs and
    // subprocesses can carry object names and environment-specific details.
    let result: std::result::Result<(String, Value), &'static str> = async {
        clear_scratch(scratch)
            .await
            .map_err(|_| "scratch preparation failed")?;
        let measured = benchmark.await;
        let cleanup = clear_scratch(scratch).await;
        let report = measured.map_err(|_| "trial execution failed")?;
        cleanup.map_err(|_| "scratch cleanup failed")?;
        let summary = summary(&report);
        let artifact = serde_json::json!({
            "schema_version": 1,
            "benchmark_id": request.id,
            "start": request.start,
            "end_exclusive": request.end_exclusive,
            "started_at": started_at,
            "completed_at": Utc::now(),
            "benchmark": report,
        });
        let bytes =
            serde_json::to_vec_pretty(&artifact).map_err(|_| "report serialization failed")?;
        let key = format!("{REPORT_PREFIX}/{}-{}.json", request.id, sha256(&bytes));
        raw::durable_write(&data.join("outbox").join(&key), &bytes)
            .map_err(|_| "report publication failed")?;
        Ok((key, summary))
    }
    .await;

    let journal = Journal::open(data)?;
    match result {
        Ok((report_key, summary)) => {
            save(
                &journal,
                request,
                Status::Succeeded {
                    report_key: report_key.clone(),
                },
            )?;
            tracing::info!(
                benchmark_id = %request.id,
                %report_key,
                %summary,
                "worker benchmark completed"
            );
            Ok(true)
        }
        Err(error) => {
            save(
                &journal,
                request,
                Status::Failed {
                    error: error.into(),
                },
            )?;
            tracing::warn!(benchmark_id = %request.id, %error, "worker benchmark failed");
            Err(anyhow!("worker benchmark {error}"))
        }
    }
}

fn summary(report: &Value) -> Value {
    let trials: serde_json::Map<String, Value> = report["trials"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, trial)| {
            let totals = &trial["totals"];
            let cpu_seconds = totals["user_cpu_seconds"]
                .as_f64()
                .zip(totals["system_cpu_seconds"].as_f64())
                .map(|(user, system)| user + system);
            (
                name.clone(),
                serde_json::json!({
                    "bytes": totals["bytes"],
                    "cpu_seconds": cpu_seconds,
                    "peak_rss_bytes": totals["peak_rss_bytes"],
                    "peak_address_space_bytes": totals["peak_address_space_bytes"],
                    "address_space_limit_bytes": totals["address_space_limit_bytes"],
                }),
            )
        })
        .collect();
    serde_json::json!({
        "committed_partitions": report["committed_partitions"],
        "remote_prepared_partitions": report["remote_prepared_partitions"],
        "remote_preparation_bytes": report["remote_preparation_bytes"],
        "remote_replay_shards": report["remote_replay_shards"],
        "trials": trials,
    })
}

/// Run one opt-in benchmark request while the caller holds the maintenance lock.
///
/// Each ID is single-use. Interrupted IDs become terminal when the next worker
/// reads them. The next eligible request clears abandoned workspace data.
pub async fn run_requested(data: &Path) -> Result<bool> {
    run_requested_before(data, Utc::now().date_naive()).await
}

/// Defer requests that include a UTC date awaiting the nightly batch.
pub async fn run_requested_before(data: &Path, compact_before: NaiveDate) -> Result<bool> {
    let Some(request) = Request::read()? else {
        return Ok(false);
    };
    if request.end_exclusive > compact_before {
        return Ok(false);
    }
    let outbox = data.join("outbox");
    let scratch = data.join(SCRATCH);
    let bench = archive::benchmark_live_range(
        &outbox,
        &scratch,
        Some((request.start, request.end_exclusive)),
    );
    execute(data, &scratch, &request, bench).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: &str = "2026-11-14";
    const END: &str = "2026-11-15";

    fn today() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 11, 15).unwrap()
    }

    fn request(id: &str) -> Request {
        Request::parse(Some(id), Some(START), Some(END), today())
            .unwrap()
            .unwrap()
    }

    fn stored(data: &Path, request: &Request) -> Result<Record> {
        let state = Journal::open(data)?
            .get_state(&request.state_key())?
            .context("missing test state")?;
        Ok(serde_json::from_str(&state)?)
    }

    #[test]
    fn requires_one_safe_id_and_a_complete_closed_utc_range() {
        assert!(Request::parse(None, None, None, today()).unwrap().is_none());
        for (id, start, end) in [
            (Some("a"), None, Some(END)),
            (Some("../unsafe"), Some(START), Some(END)),
            (Some(""), Some(START), Some(END)),
            (Some("à"), Some(START), Some(END)),
            (Some("a"), Some("2026-11-4"), Some(END)),
            (Some("a"), Some(END), Some(END)),
            (Some("a"), Some(START), Some("2026-11-16")),
        ] {
            assert!(Request::parse(id, start, end, today()).is_err());
        }
        assert!(Request::parse(Some(&"x".repeat(65)), Some(START), Some(END), today()).is_err());
        assert_eq!(request("proof_1-2").id, "proof_1-2");
    }

    #[tokio::test]
    async fn a_failed_trial_is_persisted_without_details_and_is_never_retried() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let data = temp.path();
        let scratch = data.join(SCRATCH);
        let request = request("unavailable");
        let fail = execute(data, &scratch, &request, async {
            assert!(matches!(stored(data, &request)?.status, Status::Running));
            tokio::fs::create_dir(&scratch).await?;
            tokio::fs::write(scratch.join("partial"), b"unfinished").await?;
            Err(anyhow!("fixture-private-error-marker"))
        })
        .await
        .unwrap_err();
        assert_eq!(fail.to_string(), "worker benchmark trial execution failed");
        match stored(data, &request)?.status {
            Status::Failed { error } => assert_eq!(error, "trial execution failed"),
            _ => panic!("expected failed benchmark"),
        }
        assert!(!scratch.exists());
        assert!(!data.join("outbox").join(REPORT_PREFIX).exists());
        assert!(
            !execute(data, &scratch, &request, async {
                panic!("failed request reran")
            })
            .await?
        );
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_id_stays_terminal_and_new_id_publishes_hashed_evidence() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let data = temp.path();
        let scratch = data.join(SCRATCH);
        let interrupted = request("interrupted");
        assert!(begin(data, &interrupted)?);
        tokio::fs::create_dir(&scratch).await?;
        tokio::fs::write(scratch.join("old"), b"left after crash").await?;
        assert!(
            !execute(data, &scratch, &interrupted, async {
                panic!("interrupted request reran")
            })
            .await?
        );
        assert!(matches!(
            stored(data, &interrupted)?.status,
            Status::Interrupted
        ));
        assert!(scratch.exists());

        let new = request("new-proof");
        assert!(
            execute(data, &scratch, &new, async {
                assert!(matches!(stored(data, &new)?.status, Status::Running));
                assert!(!scratch.exists());
                tokio::fs::create_dir(&scratch).await?;
                Ok(serde_json::json!({"committed_partitions": 1}))
            })
            .await?
        );
        let Status::Succeeded { report_key } = stored(data, &new)?.status else {
            panic!("expected successful benchmark");
        };
        let bytes = tokio::fs::read(data.join("outbox").join(&report_key)).await?;
        assert_eq!(
            report_key,
            format!("{REPORT_PREFIX}/new-proof-{}.json", sha256(&bytes))
        );
        let artifact: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(artifact["benchmark_id"], "new-proof");
        assert_eq!(artifact["benchmark"]["committed_partitions"], 1);
        assert!(!scratch.exists());
        assert!(
            !execute(data, &scratch, &new, async {
                panic!("successful request reran")
            })
            .await?
        );
        Ok(())
    }
}
