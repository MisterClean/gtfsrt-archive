mod journal_cache;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Days, NaiveDate, Utc};
use clap::{Parser, Subcommand};
use fs2::FileExt;
use gtfsrt_archive::{
    archive, collector,
    config::{Config, Profile},
    journal::Journal,
    monitoring, poll_pressure, raw, reporting, static_gtfs, storage, supervisor, worker_benchmark,
};
use std::{
    fs::{self, OpenOptions},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::Notify,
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
    Worker {
        /// Refresh the archive's projected GTFS schedule catalog after uploads.
        #[arg(long, env = "ARCHIVE_PUBLISH_COMPATIBLE_SCHEDULES")]
        publish_compatible_schedules: bool,
    },
    /// Process eligible archive revisions once on the independent /work volume.
    Nightly {
        #[arg(long, required = true)]
        once: bool,
        #[arg(long, required_unless_present = "publish", conflicts_with = "publish")]
        shadow: bool,
        /// Once per certified revision, repeat the first shadow date from empty scratch.
        #[arg(long, requires = "shadow", conflicts_with = "publish")]
        rehearse: bool,
        #[arg(long)]
        publish: bool,
        #[arg(long, env = "ARCHIVE_NIGHTLY_FROM")]
        from: NaiveDate,
    },
    ValidateConfig,
    Static,
    /// Import an immutable historical GTFS ZIP into the static archive.
    StaticImport {
        #[arg(long)]
        agency: String,
        /// Immutable archive URL for the input ZIP.
        #[arg(long)]
        source_url: String,
        /// When the external archive obtained the ZIP, as an RFC 3339 timestamp.
        #[arg(long)]
        retrieved_at: DateTime<Utc>,
        /// Expected SHA-256 of the input ZIP, if available.
        #[arg(long)]
        sha256: Option<String>,
        zip: PathBuf,
    },
    /// Resolve historical trip/stop references against archived static schedules.
    StaticReport {
        manifest: PathBuf,
    },
    /// Queue a switch to v2 bundles after the existing worker verifies the v1 boundary.
    RequestRawBundles,
    /// Read back the v1/v2 boundary from B2 and verify every body and attempt.
    VerifyBoundary,
    Export,
    Upload,
    Compact {
        #[arg(long)]
        date: NaiveDate,
    },
    /// Prepare all closed fetch-day query files from committed lossless sources.
    CompatibleExport,
    /// Publish verified query files and catalogs to the compatible B2 namespace.
    CompatiblePublish,
    /// Publish versioned schedule tables from the already archived static GTFS ZIPs.
    CompatibleSchedules,
    /// Stream compatible archive objects over an authenticated, read-only HTTP endpoint.
    ServeCompatible {
        #[arg(long, env = "ARCHIVE_GATEWAY_BIND")]
        bind: Option<SocketAddr>,
        /// Serve the reviewed public archive through the authenticated reader.
        #[arg(long, env = "ARCHIVE_GATEWAY_PUBLIC_POLICY")]
        public_policy: Option<PathBuf>,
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
    /// Benchmark committed live partitions with isolated per-variant measurements.
    BenchmarkLive {
        input: PathBuf,
        output: PathBuf,
        #[arg(long, requires = "end_exclusive")]
        start: Option<NaiveDate>,
        #[arg(long, requires = "start")]
        end_exclusive: Option<NaiveDate>,
    },
    #[command(hide = true)]
    BenchmarkTrial {
        input: PathBuf,
        work_dir: PathBuf,
        trial: String,
    },
    /// Write an immutable quality and cost report for one closed UTC day.
    DailyReport {
        #[arg(long)]
        date: NaiveDate,
    },
    Status,
    /// Inspect object-level retention eligibility; this command never deletes data.
    Retention {
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 256)]
        limit: usize,
        #[arg(long, default_value_t = 30)]
        quarantine_days: u32,
        #[arg(long, default_value_t = 14)]
        operational_log_days: u32,
    },
    /// Remove verified local cache copies; never delete remote archive objects.
    CachePrune,
    /// Recover an evicted local UTC day from its committed remote archive.
    Rehydrate {
        #[arg(long)]
        date: NaiveDate,
    },
    /// Download and decode committed remote samples once per UTC day.
    RestoreAudit,
    /// Rebuild closed UTC days in private temporary storage and compare with B2 (LIST/GET only).
    VerifyRaw {
        /// Repeat for multiple dates to share the raw manifest scan.
        #[arg(long, required = true)]
        date: Vec<NaiveDate>,
    },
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

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let _maintenance_lock = if matches!(&cli.command, Commands::Worker { .. }) {
        supervisor::WorkerLimits::from_env()?.apply()?;
        Some(maintenance_lock(&cli.data_dir)?)
    } else {
        None
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    // The runtime drains blocking maintenance tasks before releasing the worker lock.
    runtime.block_on(dispatch(cli))
}

async fn dispatch(cli: Cli) -> Result<()> {
    match &cli.command {
        Commands::VerifyRaw { date } => {
            let store = storage::require_store()?;
            let results = storage::verify_raw(&store, date).await?;
            println!("{}", serde_json::to_string_pretty(&results)?);
        }
        Commands::Nightly {
            from,
            publish,
            rehearse,
            ..
        } => {
            let mode = if *publish {
                storage::NightlyMode::Publish
            } else if *rehearse {
                storage::NightlyMode::Rehearse
            } else {
                storage::NightlyMode::Shadow
            };
            storage::nightly(&cli.data_dir, &load_config(&cli)?, mode, *from).await?;
        }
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
            let config = load_config(&cli)?;
            storage::enable_compatibility(&cli.data_dir, &config)?;
            let token = shutdown_token();
            collector::collect(config, cli.data_dir, token).await?;
        }
        Commands::Worker {
            publish_compatible_schedules,
        } => {
            worker(
                load_config(&cli)?,
                cli.data_dir,
                shutdown_token(),
                *publish_compatible_schedules,
            )
            .await?;
        }
        Commands::Static => static_gtfs::fetch_static(&load_config(&cli)?, &cli.data_dir).await?,
        Commands::StaticImport {
            agency,
            source_url,
            retrieved_at,
            sha256,
            zip,
        } => {
            let config = load_config(&cli)?;
            let result = static_gtfs::import_static(
                &config,
                &cli.data_dir,
                agency,
                source_url,
                *retrieved_at,
                zip,
                sha256.as_deref(),
            )?;
            println!("{}", serde_json::to_string(&result)?);
        }
        Commands::StaticReport { manifest } => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let store = storage::from_env()?;
            let scratch = cli.data_dir.join(".static-report-input");
            if scratch.exists() {
                fs::remove_dir_all(&scratch)?;
            }
            fs::create_dir_all(&scratch)?;
            let result = async {
                let prepared =
                    archive::prepare_snapshot_input(manifest, &scratch, store.as_deref()).await?;
                let report = static_gtfs::report_static_linkage(&cli.data_dir, &prepared)?;
                println!("{}", serde_json::to_string_pretty(&report)?);
                Ok::<_, anyhow::Error>(())
            }
            .await;
            fs::remove_dir_all(&scratch).context("remove static report input workspace")?;
            result?;
        }
        Commands::VerifyBoundary => {
            let store = storage::require_store()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&storage::verify_boundary(&store).await?)?
            );
        }
        Commands::RequestRawBundles => {
            raw::request_bundles(&cli.data_dir)?;
            println!("Raw bundle request recorded. Check status for the committed boundary.");
        }
        Commands::Export => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let journal = Journal::open(&cli.data_dir)?;
            let through = journal.latest_sequence()?;
            while raw::export_through(&journal, &cli.data_dir.join("outbox"), through)? > 0 {}
        }
        Commands::Upload => {
            println!(
                "{} objects verified",
                storage::upload_outbox(&cli.data_dir, storage::require_store()?).await?
            );
        }
        Commands::Compact { date } => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            if let Some(store) = storage::from_env()? {
                storage::hydrate_for_compaction(&cli.data_dir, store.as_ref(), Some(*date)).await?;
            }
            let paths = archive::compact_day(
                &Journal::open(&cli.data_dir)?,
                &cli.data_dir.join("outbox"),
                *date,
            )?;
            for path in paths {
                println!("{}", path.display());
            }
        }
        Commands::CompatibleExport => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let config = load_config(&cli)?;
            let store = storage::from_env()?;
            let mut count = 0;
            while storage::prepare_compatibility(&cli.data_dir, &config, store.as_deref()).await? {
                count += 1;
            }
            println!("{count} compatible agency/days prepared");
        }
        Commands::CompatiblePublish => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let count = storage::publish_compatibility(
                &cli.data_dir,
                &load_config(&cli)?,
                storage::require_store()?,
            )
            .await?;
            println!("{count} compatible agency/days published and verified");
        }
        Commands::CompatibleSchedules => {
            let destination = storage::require_store()?;
            let source = storage::static_read_destination()?;
            let summary = storage::publish_configured_schedules(
                &cli.data_dir,
                source.as_deref().unwrap_or(&destination),
                &destination,
                &load_config(&cli)?,
            )
            .await?;
            println!("{}", serde_json::to_string(&summary)?);
            if summary.failed_versions != 0 {
                bail!("one or more schedule versions failed to publish");
            }
        }
        Commands::ServeCompatible {
            bind,
            public_policy,
        } => {
            let bind = match bind {
                Some(bind) => *bind,
                None => {
                    let port = std::env::var("PORT").map_or(Ok(8080), |port| port.parse())?;
                    ([0; 8], port).into()
                }
            };
            let token = std::env::var("ARCHIVE_GATEWAY_TOKEN")
                .context("ARCHIVE_GATEWAY_TOKEN is required")?;
            storage::serve_compatible(
                storage::require_store()?,
                bind,
                &token,
                public_policy.as_deref(),
                shutdown_token(),
            )
            .await?;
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
        Commands::BenchmarkLive {
            input,
            output,
            start,
            end_exclusive,
        } => {
            let dates = match (start, end_exclusive) {
                (Some(start), Some(end)) => Some((*start, *end)),
                (None, None) => None,
                _ => bail!("benchmark date range requires both --start and --end-exclusive"),
            };
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &archive::benchmark_live_range(input, output, dates).await?
                )?
            );
        }
        Commands::BenchmarkTrial {
            input,
            work_dir,
            trial,
        } => archive::benchmark_trial(input, work_dir, trial)?,
        Commands::DailyReport { date } => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let store = storage::from_env()?;
            match reporting::write_daily_report(
                &cli.data_dir,
                &load_config(&cli)?,
                store.as_deref(),
                *date,
            )
            .await?
            {
                Some(path) => println!("{}", path.display()),
                None => {
                    bail!("daily report is held until verified analytical coverage is available")
                }
            }
        }
        Commands::Status => println!("{}", serde_json::to_string_pretty(&health(&cli.data_dir)?)?),
        Commands::Retention {
            after,
            limit,
            quarantine_days,
            operational_log_days,
        } => println!(
            "{}",
            serde_json::to_string_pretty(&storage::retention_report_with_policy(
                &cli.data_dir,
                after.as_deref(),
                *limit,
                storage::RetentionPolicy {
                    quarantine_days: *quarantine_days,
                    operational_log_days: *operational_log_days
                }
            )?)?
        ),
        Commands::CachePrune => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let report =
                storage::prune_local_cache(&cli.data_dir, storage::require_store()?.as_ref())
                    .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Rehydrate { date } => {
            let _lock = maintenance_lock(&cli.data_dir)?;
            let count = storage::hydrate_for_compaction(
                &cli.data_dir,
                storage::require_store()?.as_ref(),
                Some(*date),
            )
            .await?;
            println!("{count} partitions restored");
        }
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
    storage::enable_compatibility(&cli.data_dir, &config)?;
    // Build these once, before the worker and live polls compete for writes.
    if maintenance_has_space(&cli.data_dir)?
        && let Err(error) = Journal::open(&cli.data_dir)?.prepare_health_indexes()
    {
        tracing::warn!(error=%format!("{error:#}"), "health indexes unavailable, continuing with scans");
    }
    let shutdown = shutdown_token();
    let executable = std::env::current_exe()?;
    #[cfg(unix)]
    let mut command = {
        let mut command = Command::new("nice");
        command.arg("-n").arg("10").arg(executable);
        command
    };
    #[cfg(not(unix))]
    let mut command = Command::new(executable);
    #[cfg(target_os = "linux")]
    if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
        command.env("MALLOC_ARENA_MAX", "2");
    }
    command
        .arg("--config")
        .arg(&cli.config)
        .arg("--data-dir")
        .arg(&cli.data_dir)
        .arg("--profile")
        .arg(&cli.profile)
        .arg("worker")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let worker_shutdown = CancellationToken::new();
    let worker_task = tokio::spawn({
        let token = worker_shutdown.clone();
        async move {
            let result = supervisor::supervise(command, token).await;
            if let Err(error) = &result {
                tracing::error!(error=%format!("{error:#}"), "maintenance supervisor stopped; collection continues");
            }
            result
        }
    });
    let health_data = cli.data_dir.clone();
    let health_token = shutdown.clone();
    let health_task = tokio::spawn(serve_health(health_data, health_token));
    let collection = collector::collect(config, cli.data_dir.clone(), shutdown.clone()).await;
    shutdown.cancel();
    worker_shutdown.cancel();
    let worker_result = worker_task.await;
    let health_result = health_task.await;
    collection?;
    worker_result.context("join maintenance supervisor")??;
    health_result.context("join health listener")?
}
async fn worker(
    config: Config,
    data: PathBuf,
    shutdown: CancellationToken,
    publish_compatible_schedules: bool,
) -> Result<()> {
    const SCHEDULE_REFRESH_INTERVAL: Duration = Duration::from_secs(3 * 60 * 60);
    storage::enable_compatibility(&data, &config)?;
    let store = storage::from_env()?;
    if store.is_none() {
        tracing::warn!(
            "B2 not configured; durable local collection and compaction continue; no remote backup yet"
        );
    }
    let requested = std::env::var("ARCHIVE_NIGHTLY_HANDOFF")
        .ok()
        .map(|v| v.parse::<NaiveDate>())
        .transpose()?;
    let fenced = match storage::collector_is_fenced(&data, requested) {
        Ok(value) => value,
        Err(error) => {
            tracing::error!(%error,"publication handoff deferred");
            storage::collector_is_fenced(&data, None)?
        }
    };
    let nightly_from = if fenced {
        Some(
            Journal::open_readonly(&data)?
                .get_state("nightly.owner.v2")?
                .context("missing publishing fence")?
                .parse::<NaiveDate>()?,
        )
    } else {
        std::env::var("ARCHIVE_NIGHTLY_FROM")
            .ok()
            .map(|s| s.parse::<NaiveDate>())
            .transpose()?
    };
    let static_config = config.clone();
    let static_data = data.clone();
    let static_token = shutdown.clone();
    let history_staged = Arc::new(Notify::new());
    let static_history = Arc::clone(&history_staged);
    let mut static_task = tokio::spawn(async move {
        static_gtfs::run_static(&static_config, &static_data, static_token, &static_history).await
    });
    let mut interval = tokio::time::interval(Duration::from_secs(300));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Background jobs can request immediate uploads without moving the next
    // five-minute raw deadline or producing a second, almost-empty raw page.
    let mut follow_up = false;
    let mut background = tokio::task::JoinSet::new();
    let mut journal_cache = journal_cache::JournalCache::default();
    let mut prefer_report = true;
    let mut schedule_refresh_due = publish_compatible_schedules.then(Instant::now);
    loop {
        tokio::select! {
            _=shutdown.cancelled()=>break,
            result=&mut static_task=>{result??;bail!("static worker stopped unexpectedly");},
            _=history_staged.notified(), if publish_compatible_schedules=>{
                schedule_refresh_due = Some(Instant::now());
                follow_up = true;
            }
            Some(result) = background.join_next(), if !background.is_empty() => {
                match result? {
                    Ok(worked) => {
                        prefer_report = worked;
                        if worked { follow_up = true; }
                    },
                    Err(error) => {
                        prefer_report = false;
                        tracing::error!(error=%format!("{error:#}"), "background maintenance failed; previous generations retained");
                    },
                }
            }
            _ = async { if !follow_up { interval.tick().await; } } => {
                if !std::mem::take(&mut follow_up) {
                    let dir = data.clone();
                    let version = config.version.clone();
                    let result = tokio::task::spawn_blocking(move || maintenance(&dir, &version)).await?;
                    if let Err(error) = result {
                        tracing::error!(error=%format!("{error:#}"),"maintenance failed; retaining all local data");
                    }
                }
                let compact_before = archive::schedule::compaction_date_cutoff(Utc::now())?;
                if let Some(store) = &store {
                    match storage::upload_outbox(&data, Arc::clone(store)).await {
                        Ok(count) => tracing::info!(count, "upload verification complete"),
                        Err(error) => tracing::error!(error=%format!("{error:#}"), "upload failed; local copies retained"),
                    }
                    // Raw exports and uploads keep their five-minute cadence.
                    // Defer optional work to the next pass when polls are late.
                    if poll_pressure::active(&data) {
                        tracing::info!("deferring maintenance for delayed polls");
                        continue;
                    }
                    match storage::audit_remote_restore(&data, store.as_ref()).await {
                        Ok(Some(report)) => tracing::info!(report=%serde_json::to_string(&report)?, "remote restore audit passed"),
                        Ok(None) => {},
                        Err(error) => tracing::error!(error=%format!("{error:#}"), "remote restore audit failed; retention remains disabled"),
                    }
                    if std::env::var("ARCHIVE_RAW_BUNDLES").as_deref() == Ok("1")
                        && let Err(error) = request_verified_switch(&data)
                    {
                        tracing::warn!(%error, "raw bundle activation deferred, polling continues");
                    }
                    if background.is_empty() {
                        if fenced {
                            if let Err(error)=storage::import_nightly(&data,store).await {
                                tracing::error!(%error,"nightly import failed, retaining local inputs");
                            }
                        } else {
                        match storage::publish_compatibility(&data, &config, Arc::clone(store)).await {
                            Ok(count) if count > 0 => tracing::info!(count, "compatible archive published and verified"),
                            Ok(_) => {},
                            Err(error) => tracing::error!(error=%format!("{error:#}"), "compatible publication failed; source cleanup remains gated"),
                        }
                        }
                        if poll_pressure::active(&data) {
                            continue;
                        }
                        if schedule_refresh_due.is_some_and(|due| Instant::now() >= due) {
                            if let Err(error) = refresh_worker_schedules(&data, store, &config).await {
                                tracing::error!(error=%format!("{error:#}"), "compatible schedule refresh failed");
                            }
                            schedule_refresh_due = Some(Instant::now() + SCHEDULE_REFRESH_INTERVAL);
                        }
                        if poll_pressure::active(&data) {
                            continue;
                        }
                        let defer_cleanup = if prefer_report {
                            reporting::needs_daily_reports(&data)
                        } else {
                            Ok(false)
                        };
                        match defer_cleanup {
                            Ok(false) => match storage::prune_local_cache(&data, store.as_ref()).await {
                                Ok(report) => tracing::info!(report=%serde_json::to_string(&report)?, "local cache maintenance complete"),
                                Err(error) => tracing::error!(error=%format!("{error:#}"), "local cache cleanup failed; remote history retained"),
                            },
                            Ok(true) => {},
                            Err(error) => tracing::error!(error=%format!("{error:#}"), "daily coverage check failed; local cache retained"),
                        }
                        if poll_pressure::active(&data) {
                            continue;
                        }
                        if let Err(error) = storage::hydrate_pending_compactions(&data, store.as_ref(), compact_before).await {
                            tracing::error!(error=%format!("{error:#}"), "compaction recovery failed; continuing raw collection and uploads");
                            continue;
                        }
                    }
                }
                if background.is_empty() && !poll_pressure::active(&data) {
                    journal_cache.maintain(&data).await;
                    let dir = data.clone();
                    let report_config = config.clone();
                    let report_store = store.clone();
                    background.spawn(async move {
                        if let Some(first) = nightly_from {
                            let seal_dir=dir.clone();
                            let seal_config=report_config.clone();
                            match tokio::task::spawn_blocking(move || storage::prepare_nightly_inputs(&seal_dir,&seal_config,first,compact_before)).await? {
                                Ok(true)=>return Ok(true),
                                Ok(false)=>{},
                                Err(error)=>tracing::error!(%error,"unable to certify nightly input"),
                            }
                        }
                        if fenced {
                            tokio::task::spawn_blocking(move || Journal::open(&dir)?.compact_verified_pages()).await??;
                            return Ok(false);
                        }
                        let compact_dir = dir.clone();
                        if tokio::task::spawn_blocking(move || compact_pending_days(&compact_dir, compact_before)).await?? {
                            // Publish the new Parquet before deriving reports from its coverage.
                            return Ok(true);
                        }
                        if poll_pressure::active(&dir) {
                            return Ok(false);
                        }
                        match storage::prepare_compatibility_before(&dir, &report_config, report_store.as_deref(), compact_before).await {
                            Ok(true) => return Ok(true),
                            Ok(false) => {},
                            Err(error) => tracing::error!(error=%format!("{error:#}"), "compatible export has blocked partitions; continuing daily reporting"),
                        }
                        if poll_pressure::active(&dir) {
                            return Ok(false);
                        }
                        if reporting::write_daily_reports(&dir, &report_config, report_store.as_deref()).await? {
                            return Ok(true);
                        }
                        worker_benchmark::run_requested_before(&dir, compact_before).await
                    });
                }
            }
        }
    }
    static_task.await??;
    Ok(())
}

async fn refresh_worker_schedules(
    data: &Path,
    store: &storage::UploadDestination,
    config: &Config,
) -> Result<()> {
    if !maintenance_has_space(data)? {
        tracing::warn!("disk pressure: compatible schedule refresh deferred");
        return Ok(());
    }
    let summary = storage::publish_configured_schedules(data, store, store, config).await?;
    tracing::info!(
        checked_versions = summary.checked_versions,
        published_versions = summary.published_versions,
        reused_versions = summary.reused_versions,
        catalog_sources = summary.catalog_sources,
        catalog_versions = summary.catalog_versions,
        failed_versions = summary.failed_versions,
        "compatible schedule refresh finished"
    );
    Ok(())
}

// A deployment can queue the same request as the operator command. Only
// the maintenance writer changes the format, on its next eligible page.
fn request_verified_switch(data: &Path) -> Result<()> {
    let journal = Journal::open_readonly(data)?;
    if raw::bundles_requested(&journal)? || raw::bundle_boundary(&journal)?.is_some() {
        return Ok(());
    }
    let audit: storage::RestoreAudit = serde_json::from_str(
        &journal
            .get_state(storage::RESTORE_AUDIT_STATE)?
            .context("missing restore audit")?,
    )?;
    let age = Utc::now().signed_duration_since(audit.completed_at);
    anyhow::ensure!(
        age >= chrono::Duration::zero()
            && age <= chrono::Duration::hours(36)
            && matches!(audit.parquet, storage::ParquetRestore::Verified { .. })
            && audit
                .raw_samples
                .iter()
                .any(|s| s.valid_capture && s.protobuf_valid),
        "waiting for recent verified raw and replay restore samples"
    );
    anyhow::ensure!(
        maintenance_has_space(data)? && !journal.offline_recovery_pending(0, i64::MAX)?,
        "disk reserve or offline recovery prevents activation"
    );
    raw::request_bundles(data)?;
    tracing::info!(audit_date=%audit.date, "verified raw bundle request recorded");
    Ok(())
}

fn maintenance(data: &Path, version: &str) -> Result<()> {
    let journal = Journal::open(data).context("open worker journal")?;
    let (through, snapshot) =
        storage::Checkpoint::snapshot(&journal, version).context("snapshot scheduler state")?;
    // Bound each pass so a long outage cannot indefinitely starve upload work.
    for _ in 0..100 {
        if !maintenance_has_space(data)? {
            tracing::error!("disk pressure: new exports paused; existing outbox uploads continue");
            break;
        }
        if raw::export_through(&journal, &data.join("outbox"), through)
            .context("stage raw export")?
            == 0
        {
            break;
        }
    }
    if let Some(snapshot) = snapshot {
        snapshot
            .stage(&journal, &data.join("outbox"))
            .context("stage scheduler checkpoint")?;
    }
    let now = Utc::now();
    match monitoring::sample_spool(data) {
        Ok(Some(sample)) if sample.reserve_warning => tracing::warn!(
            spool_bytes = sample.bytes,
            growth_bytes_per_hour = sample.growth_bytes_per_hour,
            hours_until_reserve = sample.hours_until_reserve,
            "payload spool growth projects reaching the disk reserve within six hours"
        ),
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "spool growth measurement unavailable"),
    }
    let report = health(data).context("collect archive health")?;
    log_health_warnings(&report);
    #[cfg(target_os = "linux")]
    log_container_memory();
    let summary_path = data.join(format!(
        "outbox/validation/health/{}.json",
        now.format("%Y-%m-%dT%H-%M-%S%.3fZ")
    ));
    raw::durable_write(&summary_path, &serde_json::to_vec(&report)?)?;
    tracing::info!(summary=%report,"archive health");
    Ok(())
}

// Railway meters the container, including memory outside the two processes.
// A missing cgroup v2 mount shouldn't fail maintenance or alter health reports.
#[cfg(target_os = "linux")]
fn log_container_memory() {
    let Ok(stats) = fs::read_to_string("/sys/fs/cgroup/memory.stat") else {
        return;
    };
    let bytes = |field: &str| {
        stats.lines().find_map(|line| {
            line.strip_prefix(field)?
                .strip_prefix(' ')?
                .parse::<u64>()
                .ok()
        })
    };
    let current = fs::read_to_string("/sys/fs/cgroup/memory.current")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok());
    tracing::info!(
        current_bytes = current,
        anon_bytes = bytes("anon"),
        file_bytes = bytes("file"),
        inactive_file_bytes = bytes("inactive_file"),
        kernel_bytes = bytes("kernel"),
        reclaimable_slab_bytes = bytes("slab_reclaimable"),
        "archive container memory"
    );
}

/// Runs independently of the five-minute export/upload loop. Cache eviction and
/// rehydration wait until this job finishes, so its immutable inputs stay local.
fn compact_pending_days(data: &Path, compact_before: NaiveDate) -> Result<bool> {
    let journal = Journal::open(data)?;
    let mut worked = false;
    let db = rusqlite::Connection::open(data.join("archive.sqlite"))?;
    let oldest: Option<i64> =
        db.query_row("SELECT MIN(scheduled_at) FROM captures", [], |r| r.get(0))?;
    if let Some(oldest) = oldest {
        let mut date = chrono::DateTime::from_timestamp_millis(oldest)
            .context("invalid journal timestamp")?
            .date_naive();
        // A sequence watermark detects late captures for already compacted days.
        while date < compact_before {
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
            if journal.offline_recovery_pending(start, end)? {
                tracing::info!(%date, "daily compaction waiting for durable outage-gap recovery");
                date = next;
                continue;
            }
            if let Some(watermark) = journal.pending_compaction_sequence(date)? {
                if !maintenance_has_space(data)? {
                    tracing::error!("disk pressure: compaction paused to protect collection");
                    break;
                }
                let started = Instant::now();
                let manifests = archive::compact_day(&journal, &data.join("outbox"), date)?;
                journal.set_state(&format!("compacted:{date}"), &watermark.to_string())?;
                worked = true;
                tracing::info!(%date,count=manifests.len(),elapsed_seconds=started.elapsed().as_secs_f64(),"daily Parquet committed locally");
            }
            date = next;
        }
    }
    Ok(worked)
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
    let now = Utc::now();
    let since = (now.timestamp_millis() - 86_400_000).div_euclid(60_000) * 60_000;
    let journal = Journal::open_readonly(data)?;
    let stats = journal.capture_health(since)?;
    let spool = monitoring::cached_spool(&journal)?;
    let db = rusqlite::Connection::open_with_flags(
        data.join("archive.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut progress =
        db.prepare("SELECT key,value FROM state WHERE key GLOB 'collector.progress.*'")?;
    let mut feeds = std::collections::BTreeMap::new();
    for row in progress.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (key, value) = row?;
        let mut value: serde_json::Value = serde_json::from_str(&value)?;
        if let Some(object) = value.as_object_mut() {
            object.remove("snapshot");
        }
        let requests: collector::RequestProgress = serde_json::from_value(value.clone())
            .context("decode collector request progress for health")?;
        value["request_state"] = serde_json::to_value(requests.state_at(now.timestamp_millis()))?;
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
        oldest_pending.map(|timestamp| (now.timestamp_millis() - timestamp).max(0) / 1000);
    let uploaded_bytes = journal.uploaded_bytes()?;
    let recovery_ranges: i64 = db.query_row(
        "SELECT COUNT(*) FROM state, json_each(CASE WHEN state.key GLOB 'collector.recovery.*' THEN state.value ELSE '[]' END) WHERE state.key GLOB 'collector.recovery.*'",
        [], |row| row.get(0),
    )?;
    let compatible_partitions: i64 = db.query_row(
        "SELECT COUNT(*) FROM state WHERE key GLOB 'compat_published:*'",
        [],
        |row| row.get(0),
    )?;
    let free = fs2::available_space(data)?;
    let total = fs2::total_space(data)?;
    Ok(serde_json::json!({
        "timestamp": now,
        "metrics_window_start_ms": since,
        "raw_bundles_requested":raw::bundles_requested(&journal)?,
        "raw_bundles_after_sequence":raw::bundle_boundary(&journal)?,
        "raw_uploaded_sequence":uploaded_sequence,
        "captures": stats.total_captures,
        "last_scheduled_at": stats.last_scheduled_at,
        "outcomes_last_24h": stats.outcomes,
        "starts_over_5s_late_last_24h": stats.late_starts,
        "attempts_last_24h": stats.attempts,
        "request_starts_last_24h": stats.request_starts,
        "on_time_starts_last_24h": stats.on_time_starts,
        "on_time_fraction_all_recorded_slots": if stats.attempts > 0 {
            Some(stats.on_time_starts as f64 / stats.attempts as f64)
        } else {
            None
        },
        "gap_categories_last_24h": stats.gap_categories,
        "empty_feeds_last_24h": stats.empty_feeds,
        "observed_payload_bytes_last_24h": stats.observed_payload_bytes,
        "spool": spool,
        "uploaded_bytes_total": uploaded_bytes,
        "offline_recovery_pending_ranges": recovery_ranges,
        "compatible_published_partitions": compatible_partitions,
        "compatibility_enabled": journal.get_state("compat_enabled")?.as_deref() == Some("1"),
        "oldest_unuploaded_age_seconds": backlog_age,
        "upload_backlog_warning": backlog_age.is_some_and(|age| age > 900),
        "feeds": feeds,
        "disk_free_bytes": free,
        "disk_total_bytes": total,
        "disk_used_fraction": if total > 0 { 1.0 - free as f64 / total as f64 } else { 0.0 },
        "remote_configured": std::env::var_os("ARCHIVE_S3_BUCKET").is_some(),
        "raw_deletion_enabled": false
    }))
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
    fn rehearsal_only_runs_as_a_read_only_shadow() {
        let args = [
            "gtfsrt-archive",
            "nightly",
            "--once",
            "--from",
            "2026-12-15",
            "--rehearse",
        ];
        assert!(Cli::try_parse_from(args).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--publish"])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--shadow"])).is_ok());
    }

    #[test]
    fn health_exposes_request_states_without_exposing_conditional_snapshots() -> Result<()> {
        let data = tempfile::tempdir()?;
        let journal = Journal::open(data.path())?;
        let until = Utc::now().timestamp_millis() + 3_600_000;
        for (feed, failures, retry_at, state) in [
            ("ready", 0, None, "ready"),
            ("backoff", 3, Some(until), "backoff"),
            ("retrying", 1, Some(0), "retrying"),
        ] {
            let progress = serde_json::json!({
                "consecutive_failures": failures,
                "retry_at": retry_at,
                "snapshot": { "etag": "private-validator" },
                "last_valid": null,
                "future_field": "preserved"
            });
            journal.set_state(&format!("collector.progress.{feed}"), &progress.to_string())?;
            let report = health(data.path())?;
            let actual = &report["feeds"][feed];
            assert_eq!(actual["request_state"]["state"], state);
            assert_eq!(actual["consecutive_failures"], failures);
            assert_eq!(actual["retry_at"], progress["retry_at"]);
            assert_eq!(actual["last_valid"], progress["last_valid"]);
            assert_eq!(actual["future_field"], "preserved");
            assert!(actual.get("snapshot").is_none());
            if state == "backoff" {
                assert_eq!(actual["request_state"]["until_ms"], until);
            }
            assert_eq!(
                journal.get_state(&format!("collector.progress.{feed}"))?,
                Some(progress.to_string())
            );
        }
        Ok(())
    }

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
