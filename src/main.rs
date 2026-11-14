use anyhow::{Context, Result, bail};
use chrono::{Days, NaiveDate, Utc};
use clap::{Parser, Subcommand};
use fs2::FileExt;
use gtfsrt_archive::{
    archive, collector,
    config::{Config, Profile},
    journal::Journal,
    raw, static_gtfs, storage,
};
use std::{
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "Lossless GTFS-Realtime collector and archive")]
struct Cli {
    #[arg(
        long,
        global = true,
        env = "ARCHIVE_CONFIG",
        default_value = "config/feeds.toml"
    )]
    config: PathBuf,
    #[arg(long, global = true, env = "ARCHIVE_DATA_DIR", default_value = "data")]
    data_dir: PathBuf,
    #[arg(long,global=true,env="ARCHIVE_PROFILE",default_value="canary",value_parser=["canary","all"])]
    profile: String,
    #[command(subcommand)]
    command: Commands,
}
#[derive(Subcommand)]
enum Commands {
    /// Supervisor: collector plus lower-priority maintenance process.
    Run,
    /// Collect only (no uploads or compaction).
    Collect,
    /// Background exports, uploads, static checks and daily compaction.
    Worker,
    ValidateConfig,
    Static,
    Export,
    Upload,
    Compact {
        #[arg(long)]
        date: NaiveDate,
    },
    Validate {
        manifest: PathBuf,
    },
    Reconstruct {
        manifest: PathBuf,
        attempt_id: String,
        output: PathBuf,
    },
    Benchmark {
        input: PathBuf,
        output: PathBuf,
    },
    Status,
    Retention,
    /// Download and decode committed remote samples once per UTC day.
    RestoreAudit,
    Restore {
        key: String,
        sha256: String,
        output: PathBuf,
    },
    /// Transparent planning scenario; inputs are monthly averages, not limits.
    Cost {
        #[arg(long, default_value_t = 0.2)]
        memory_gb: f64,
        #[arg(long, default_value_t = 0.05)]
        cpu: f64,
        #[arg(long, default_value_t = 10.0)]
        disk_gb: f64,
        #[arg(long, default_value_t = 55.0)]
        egress_gb: f64,
        #[arg(long, default_value_t = 250.0)]
        b2_gb: f64,
    },
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    match &cli.command {
        Commands::ValidateConfig => {
            let config = load_config(&cli)?;
            println!(
                "{} agencies, {} configured feeds; {} active feeds ({:?})",
                config.agencies.len(),
                config.agencies.iter().map(|a| a.feeds.len()).sum::<usize>(),
                config.active_feeds().count(),
                config.profile
            );
        }
        Commands::Run => run(load_config(&cli)?, &cli).await?,
        Commands::Collect => {
            let token = shutdown_token();
            collector::collect(load_config(&cli)?, cli.data_dir, token).await?;
        }
        Commands::Worker => worker(load_config(&cli)?, cli.data_dir, shutdown_token()).await?,
        Commands::Static => static_gtfs::fetch_static(&load_config(&cli)?, &cli.data_dir).await?,
        Commands::Export => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let journal = Journal::open(&cli.data_dir)?;
            while raw::export_page(&journal, &cli.data_dir.join("outbox"))? > 0 {}
        }
        Commands::Upload => {
            println!(
                "{} objects verified",
                storage::upload_outbox(&cli.data_dir, storage::require_store()?).await?
            );
        }
        Commands::Compact { date } => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let paths = archive::compact_day(
                &Journal::open(&cli.data_dir)?,
                &cli.data_dir.join("outbox"),
                *date,
            )?;
            for path in paths {
                println!("{}", path.display());
            }
        }
        Commands::Validate { manifest } => {
            let result = archive::validate(manifest)?;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        Commands::Reconstruct {
            manifest,
            attempt_id,
            output,
        } => raw::durable_write(output, &archive::reconstruct(manifest, attempt_id)?)?,
        Commands::Benchmark { input, output } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&archive::benchmark(input, output)?)?
            );
        }
        Commands::Status => println!("{}", serde_json::to_string_pretty(&health(&cli.data_dir)?)?),
        Commands::Retention => println!(
            "{}",
            serde_json::to_string_pretty(&storage::retention_report(&cli.data_dir)?)?
        ),
        Commands::RestoreAudit => {
            let report =
                storage::audit_remote_restore(&cli.data_dir, storage::require_store()?.as_ref())
                    .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Restore {
            key,
            sha256,
            output,
        } => storage::restore(storage::require_store()?.as_ref(), key, sha256, output).await?,
        Commands::Cost {
            memory_gb,
            cpu,
            disk_gb,
            egress_gb,
            b2_gb,
        } => {
            for n in [memory_gb, cpu, disk_gb, egress_gb, b2_gb] {
                anyhow::ensure!(
                    n.is_finite() && *n >= 0.0,
                    "cost inputs must be nonnegative and finite"
                );
            }
            let railway = 10.0 * memory_gb + 20.0 * cpu + 0.15 * disk_gb + 0.05 * egress_gb;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &serde_json::json!({"rates_checked":"2026-11-14","railway_resource_usage_usd":railway,"standalone_hobby_total_usd":railway.max(5.0),"standalone_pro_total_usd":railway.max(20.0),"b2_storage_usd_before_account_free_allowance":b2_gb*0.00695,"assumptions":"Container pricing; excludes tax and paid queries. Existing workspace included usage is shared. B2 total account free allowance may already be used. Egress includes raw + Parquet + static + manifests."})
                )?
            );
        }
    }
    Ok(())
}
fn load_config(cli: &Cli) -> Result<Config> {
    let mut config = Config::load(&cli.config)?;
    config.profile = if cli.profile == "all" {
        Profile::All
    } else {
        Profile::Canary
    };
    Ok(config)
}
fn shutdown_token() -> CancellationToken {
    let token = CancellationToken::new();
    let clone = token.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut terminate) => {
                    tokio::select! {_ = tokio::signal::ctrl_c()=>{},_ = terminate.recv()=>{}}
                }
                Err(error) => {
                    tracing::error!(%error,"cannot register shutdown signal");
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        clone.cancel();
    });
    token
}
async fn run(config: Config, cli: &Cli) -> Result<()> {
    fs::create_dir_all(&cli.data_dir)?;
    let shutdown = shutdown_token();
    let mut command = Command::new("nice");
    command
        .arg("-n")
        .arg("10")
        .arg(std::env::current_exe()?)
        .arg("--config")
        .arg(&cli.config)
        .arg("--data-dir")
        .arg(&cli.data_dir)
        .arg("--profile")
        .arg(&cli.profile)
        .arg("worker")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .context("start lower-priority maintenance process")?;
    let health_data = cli.data_dir.clone();
    let health_token = shutdown.clone();
    let health_task = tokio::spawn(serve_health(health_data, health_token));
    let collection = collector::collect(config, cli.data_dir.clone(), shutdown.clone());
    tokio::pin!(collection);
    let result = tokio::select! {
        result=&mut collection=>result,
        status=child.wait()=>{shutdown.cancel();let _=(&mut collection).await;bail!("maintenance process exited: {:?}",status?);}
    };
    shutdown.cancel();
    child.start_kill()?;
    let _ = child.wait().await;
    health_task.await??;
    result
}
async fn worker(config: Config, data: PathBuf, shutdown: CancellationToken) -> Result<()> {
    fs::create_dir_all(&data)?;
    let lock = maintenance_lock(&data)?;
    let store = storage::from_env()?;
    if store.is_none() {
        tracing::warn!(
            "B2 not configured; durable local collection and compaction continue; no remote backup yet"
        );
    }
    let static_config = config.clone();
    let static_data = data.clone();
    let static_token = shutdown.clone();
    let mut static_task = tokio::spawn(async move {
        static_gtfs::run_static(&static_config, &static_data, static_token).await
    });
    let mut interval = tokio::time::interval(Duration::from_secs(300));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _=shutdown.cancelled()=>break,
            result=&mut static_task=>{result??;bail!("static worker stopped unexpectedly");},
            _=interval.tick()=>{
                let dir=data.clone();
                let result=tokio::task::spawn_blocking(move||maintenance(&dir)).await?;
                if let Err(error)=result{tracing::error!(error=%format!("{error:#}"),"maintenance failed; retaining all local data");}
                if let Some(store) = &store {
                    match storage::upload_outbox(&data, Arc::clone(store)).await {
                        Ok(count) => tracing::info!(count, "upload verification complete"),
                        Err(error) => tracing::error!(error=%format!("{error:#}"), "upload failed; local copies retained"),
                    }
                    match storage::audit_remote_restore(&data, store.as_ref()).await {
                        Ok(Some(report)) => tracing::info!(report=%serde_json::to_string(&report)?, "remote restore audit passed"),
                        Ok(None) => {},
                        Err(error) => tracing::error!(error=%format!("{error:#}"), "remote restore audit failed; retention remains disabled"),
                    }
                }
            }
        }
    }
    static_task.await??;
    drop(lock);
    Ok(())
}
fn maintenance(data: &Path) -> Result<()> {
    let journal = Journal::open(data)?;
    // Bound each pass so a long outage cannot indefinitely starve upload work.
    for _ in 0..100 {
        if !maintenance_has_space(data)? {
            tracing::error!("disk pressure: new exports paused; existing outbox uploads continue");
            break;
        }
        if raw::export_page(&journal, &data.join("outbox"))? == 0 {
            break;
        }
    }
    let now = Utc::now();
    let db = rusqlite::Connection::open(data.join("archive.sqlite"))?;
    let oldest: Option<i64> =
        db.query_row("SELECT MIN(scheduled_at) FROM captures", [], |r| r.get(0))?;
    if let Some(oldest) = oldest {
        let mut date = chrono::DateTime::from_timestamp_millis(oldest)
            .context("invalid journal timestamp")?
            .date_naive();
        // A sequence watermark detects late captures for already compacted days.
        while date < now.date_naive() {
            let start = date
                .and_hms_opt(0, 0, 0)
                .context("invalid date")?
                .and_utc()
                .timestamp_millis();
            let next = date
                .checked_add_days(Days::new(1))
                .context("date overflow")?;
            let end = next
                .and_hms_opt(0, 0, 0)
                .context("invalid date")?
                .and_utc()
                .timestamp_millis();
            let db = rusqlite::Connection::open(data.join("archive.sqlite"))?;
            let watermark:i64=db.query_row("SELECT COALESCE(MAX(sequence),0) FROM captures WHERE scheduled_at>=?1 AND scheduled_at<?2",[start,end],|r|r.get(0))?;
            let state = format!("compacted:{date}");
            if journal.get_state(&state)?.as_deref() != Some(&watermark.to_string()) {
                if !maintenance_has_space(data)? {
                    tracing::error!("disk pressure: compaction paused to protect collection");
                    break;
                }
                let manifests = archive::compact_day(&journal, &data.join("outbox"), date)?;
                journal.set_state(&state, &watermark.to_string())?;
                tracing::info!(%date,count=manifests.len(),"daily Parquet committed locally");
            }
            date = next;
        }
    }
    let report = health(data)?;
    log_health_warnings(&report);
    let summary_path = data.join(format!(
        "outbox/validation/health/{}.json",
        now.format("%Y-%m-%dT%H-%M-%S%.3fZ")
    ));
    raw::durable_write(&summary_path, &serde_json::to_vec(&report)?)?;
    tracing::info!(summary=%report,"archive health");
    Ok(())
}
fn maintenance_has_space(data: &Path) -> Result<bool> {
    let free = fs2::available_space(data)?;
    let total = fs2::total_space(data)?;
    Ok(total == 0 || free as f64 / total as f64 >= 0.15)
}
fn log_health_warnings(report: &serde_json::Value) {
    let used = report["disk_used_fraction"].as_f64().unwrap_or(0.0);
    if used >= 0.85 {
        tracing::error!(
            disk_used_fraction = used,
            "urgent disk capacity alert; expand the volume before collection exhausts free space"
        );
    } else if used >= 0.70 {
        tracing::warn!(
            disk_used_fraction = used,
            "disk capacity warning; review retained data and volume capacity"
        );
    }
    if report["upload_backlog_warning"].as_bool() == Some(true) {
        tracing::warn!(oldest_unuploaded_age_seconds=%report["oldest_unuploaded_age_seconds"], "upload backlog exceeds fifteen minutes");
    }
    if let Some(feeds) = report["feeds"].as_object() {
        for (feed, progress) in feeds {
            if progress["consecutive_failures"]
                .as_u64()
                .is_some_and(|count| count >= 3)
            {
                tracing::warn!(feed, consecutive_failures=%progress["consecutive_failures"], "feed has at least three consecutive failures");
            }
        }
    }
}
fn maintenance_lock(data: &Path) -> Result<std::fs::File> {
    fs::create_dir_all(data)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(data.join("maintenance.lock"))?;
    lock.try_lock_exclusive()
        .context("another maintenance worker is active")?;
    Ok(lock)
}
fn health(data: &Path) -> Result<serde_json::Value> {
    let db = rusqlite::Connection::open_with_flags(
        data.join("archive.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let (count, last): (i64, Option<i64>) =
        db.query_row("SELECT COUNT(*),MAX(scheduled_at) FROM captures", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let since = Utc::now().timestamp_millis() - 86_400_000;
    let mut query=db.prepare("SELECT json_extract(record,'$.outcome'), COUNT(*) FROM captures WHERE scheduled_at>=?1 GROUP BY 1")?;
    let outcomes = query
        .query_map([since], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<std::result::Result<std::collections::BTreeMap<_, _>, _>>()?;
    let late:i64=db.query_row("SELECT COUNT(*) FROM captures WHERE scheduled_at>=?1 AND json_extract(record,'$.started_at')-scheduled_at>5000",[since],|r|r.get(0))?;
    let (attempts, starts, on_time): (i64, i64, i64) = db.query_row(
        "SELECT COUNT(*), COUNT(json_extract(record,'$.started_at')),
            COALESCE(SUM(json_extract(record,'$.started_at') - scheduled_at BETWEEN 0 AND 5000), 0)
         FROM captures WHERE scheduled_at >= ?1",
        [since],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let mut gap_query = db.prepare(
        "SELECT json_extract(record,'$.error_category'), COUNT(*) FROM captures
         WHERE scheduled_at >= ?1 AND json_extract(record,'$.outcome') = 'skipped' GROUP BY 1",
    )?;
    let gap_categories = gap_query
        .query_map([since], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()?;
    let empty:i64=db.query_row("SELECT COUNT(*) FROM captures WHERE scheduled_at>=?1 AND json_extract(record,'$.validation_status')='valid' AND json_extract(record,'$.entity_count')=0",[since],|r|r.get(0))?;
    let payload_bytes:i64=db.query_row("SELECT COALESCE(SUM(json_extract(record,'$.payload_length')),0) FROM captures WHERE scheduled_at>=?1",[since],|r|r.get(0))?;
    let mut progress =
        db.prepare("SELECT key,value FROM state WHERE key LIKE 'collector.progress.%'")?;
    let mut feeds = std::collections::BTreeMap::new();
    for row in progress.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (key, value) = row?;
        let mut value: serde_json::Value = serde_json::from_str(&value)?;
        if let Some(object) = value.as_object_mut() {
            object.remove("snapshot");
        }
        feeds.insert(
            key.trim_start_matches("collector.progress.").to_string(),
            value,
        );
    }
    let uploaded_sequence:i64=db.query_row("SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM state WHERE key='raw_uploaded_sequence'),0)",[],|r|r.get(0))?;
    let oldest_pending: Option<i64> = db.query_row(
        "SELECT MIN(scheduled_at) FROM captures WHERE sequence>?1",
        [uploaded_sequence],
        |r| r.get(0),
    )?;
    let backlog_age =
        oldest_pending.map(|timestamp| (Utc::now().timestamp_millis() - timestamp).max(0) / 1000);
    let uploaded_bytes:i64=db.query_row("SELECT COALESCE(SUM(json_extract(value,'$.bytes')),0) FROM state WHERE key LIKE 'uploaded:%'",[],|r|r.get(0))?;
    let free = fs2::available_space(data)?;
    let total = fs2::total_space(data)?;
    Ok(
        serde_json::json!({"timestamp":Utc::now(),"captures":count,"last_scheduled_at":last,"outcomes_last_24h":outcomes,"starts_over_5s_late_last_24h":late,"attempts_last_24h":attempts,"request_starts_last_24h":starts,"on_time_starts_last_24h":on_time,"on_time_fraction_all_recorded_slots":if attempts>0{Some(on_time as f64/attempts as f64)}else{None},"gap_categories_last_24h":gap_categories,"empty_feeds_last_24h":empty,"observed_payload_bytes_last_24h":payload_bytes,"uploaded_bytes_total":uploaded_bytes,"oldest_unuploaded_age_seconds":backlog_age,"upload_backlog_warning":backlog_age.is_some_and(|age|age>900),"feeds":feeds,"disk_free_bytes":free,"disk_total_bytes":total,"disk_used_fraction":if total>0{1.0-free as f64/total as f64}else{0.0},"remote_configured":std::env::var_os("ARCHIVE_S3_BUCKET").is_some(),"raw_deletion_enabled":false}),
    )
}
async fn serve_health(data: PathBuf, shutdown: CancellationToken) -> Result<()> {
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    loop {
        tokio::select! {
            _=shutdown.cancelled()=>return Ok(()),
            stream=listener.accept()=>{let (mut stream,_)=stream?;let data=data.clone();tokio::spawn(async move{
                let mut buffer=[0;1024];let _=tokio::time::timeout(Duration::from_secs(2),stream.read(&mut buffer)).await;
                let report=tokio::task::spawn_blocking(move||health(&data)).await;
                let (status,body)=match report{Ok(Ok(report))=>("200 OK",report.to_string()),_=>("503 Service Unavailable","{\"ready\":false}".into())};
                let response=format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
                let _=stream.write_all(response.as_bytes()).await;
            });}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skipped_slots_remain_in_the_on_time_denominator() -> Result<()> {
        let data = tempfile::tempdir()?;
        let _journal = Journal::open(data.path())?;
        let db = rusqlite::Connection::open(data.path().join("archive.sqlite"))?;
        let now = Utc::now().timestamp_millis();
        for (index, (outcome, offset, category)) in [
            ("success", Some(100), None),
            ("skipped", None, Some("scheduler_delay")),
            ("failed", Some(6_000), Some("http_status")),
        ]
        .into_iter()
        .enumerate()
        {
            let scheduled_at = now - 90_000 + index as i64 * 30_000;
            let record = serde_json::json!({
                "outcome": outcome,
                "started_at": offset.map(|delay| scheduled_at + delay),
                "error_category": category,
            });
            db.execute(
                "INSERT INTO captures (attempt_id, agency_id, feed_id, scheduled_at, record)
                 VALUES (?1, 'test-agency', 'test-feed', ?2, ?3)",
                rusqlite::params![index.to_string(), scheduled_at, record.to_string()],
            )?;
        }
        let report = health(data.path())?;
        assert_eq!(report["attempts_last_24h"], 3);
        assert_eq!(report["request_starts_last_24h"], 2);
        assert_eq!(report["on_time_starts_last_24h"], 1);
        assert_eq!(report["starts_over_5s_late_last_24h"], 1);
        assert_eq!(report["gap_categories_last_24h"]["scheduler_delay"], 1);
        assert_eq!(report["on_time_fraction_all_recorded_slots"], 1.0 / 3.0);
        Ok(())
    }
}
