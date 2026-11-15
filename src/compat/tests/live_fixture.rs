use std::env;
use std::time::Instant;

use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::json;

use super::*;

/// Opt-in comparison against operator-provided, retained lossless archives.
/// Inputs and generated outputs stay outside the source tree.
#[test]
#[ignore = "needs local archived snapshots and an explicit export directory"]
fn live_compat_fixture_exports() -> Result<()> {
    let source_root = PathBuf::from(
        env::var_os("GTFSRT_COMPAT_LIVE_SOURCE_ROOT")
            .context("set GTFSRT_COMPAT_LIVE_SOURCE_ROOT to fixture outbox")?,
    );
    let output_root = PathBuf::from(
        env::var_os("GTFSRT_COMPAT_LIVE_OUTPUT_ROOT")
            .context("set GTFSRT_COMPAT_LIVE_OUTPUT_ROOT to a fixture output")?,
    );
    let config = Config::load(Path::new("config/feeds.toml"))?;
    let date = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
    let mut report = BTreeMap::new();
    let selected = env::var("GTFSRT_COMPAT_LIVE_AGENCIES").ok();

    for agency_id in ["indygo", "mbta", "ripta", "santa-cruz"] {
        if selected
            .as_ref()
            .is_some_and(|list| !list.split(',').any(|name| name == agency_id))
        {
            continue;
        }
        let agency = config
            .agencies
            .iter()
            .find(|agency| agency.id == agency_id)
            .with_context(|| format!("missing fixture agency {agency_id}"))?;
        let inputs = [
            date.pred_opt().context("fixture date has no predecessor")?,
            date,
        ]
        .into_iter()
        .filter_map(|day| latest(&source_root, agency_id, day).transpose())
        .collect::<Result<Vec<_>>>()?;
        ensure!(
            !inputs.is_empty(),
            "missing fixture manifests for {agency_id}"
        );
        let config_kinds: BTreeMap<_, _> = agency
            .feeds
            .iter()
            .map(|feed| (feed.id.as_str(), feed.kind))
            .collect();

        let started = Instant::now();
        // Integration fixture only: the build host may have <15% disk
        // available. The service entry point always enforces the reserve.
        let manifest = export_with_reserve(&inputs, &config, &output_root, date, agency_id, None)?;
        let export_ms = started.elapsed().as_millis();

        let started = Instant::now();
        let mut counts = BTreeMap::new();
        let mut successful_observations = 0u64;
        for input in &inputs {
            visit_snapshots(input, |_, capture, body| {
                let Some(body) = body else {
                    return Ok(());
                };
                let fetch = capture
                    .started_at
                    .and_then(DateTime::from_timestamp_millis)
                    .context("valid fixture observation missing fetch start")?;
                if fetch.date_naive() != date {
                    return Ok(());
                }
                successful_observations += 1;
                let kind = config_kinds
                    .get(capture.feed_id.as_str())
                    .context("fixture observation missing configured feed")?;
                let msg = FeedMessage::parse_from_bytes(body)?;
                let mut add = |table: &str, rows: usize| {
                    if rows != 0 {
                        *counts
                            .entry((capture.feed_id.clone(), table.to_owned()))
                            .or_insert(0) += rows as u64;
                    }
                };
                match kind {
                    FeedKind::VehiclePositions => {
                        add(
                            "vehicle_positions",
                            msg.entity
                                .iter()
                                .filter(|entity| entity.vehicle.is_some())
                                .count(),
                        );
                    }
                    FeedKind::TripUpdates => {
                        add(
                            "trip_updates",
                            msg.entity
                                .iter()
                                .filter_map(|entity| entity.trip_update.as_ref())
                                .map(|update| update.stop_time_update.len().max(1))
                                .sum(),
                        );
                        add(
                            "trip_modifications",
                            msg.entity
                                .iter()
                                .filter(|entity| entity.trip_modifications.is_some())
                                .count(),
                        );
                        add(
                            "shapes",
                            msg.entity
                                .iter()
                                .filter(|entity| entity.shape.is_some())
                                .count(),
                        );
                        add(
                            "stops",
                            msg.entity
                                .iter()
                                .filter(|entity| entity.stop.is_some())
                                .count(),
                        );
                    }
                    FeedKind::Alerts => {
                        add(
                            "service_alerts",
                            msg.entity
                                .iter()
                                .filter_map(|entity| entity.alert.as_ref())
                                .map(|alert| alert.informed_entity.len().max(1))
                                .sum(),
                        );
                    }
                }
                Ok(())
            })?;
        }
        ensure!(
            successful_observations > 0 && !counts.is_empty(),
            "empty observation fixture for {agency_id}"
        );
        let mut actual = BTreeMap::new();
        let mut rows_by_table = BTreeMap::new();
        let mut bytes_by_table = BTreeMap::new();
        for file in &manifest.files {
            let path = output_root.join(&file.path);
            let parquet = SerializedFileReader::new(File::open(path)?)?;
            let footer = parquet.metadata().file_metadata();
            let rows = u64::try_from(footer.num_rows())?;
            assert_eq!(rows, file.rows, "row count mismatch for {}", file.path);
            *rows_by_table.entry(file.table.as_str()).or_insert(0) += rows;
            *bytes_by_table.entry(file.table.as_str()).or_insert(0) += file.bytes;
            actual.insert((file.feed_id.clone(), file.table.clone()), rows);
        }
        assert_eq!(
            actual, counts,
            "live protobuf vs parquet rows for {agency_id}"
        );
        let verify_ms = started.elapsed().as_millis();
        let manifest_path = output_root.join(format!(
            "manifests/compat/v1/agency={agency_id}/date={date}/{}.json",
            manifest.generation,
        ));
        fs::create_dir_all(
            manifest_path
                .parent()
                .context("fixture manifest path parent")?,
        )?;
        fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;

        let entry = json!({
            "successful_observations": successful_observations,
            "files": manifest.files.len(),
            "rows": manifest.files.iter().map(|file| file.rows).sum::<u64>(),
            "bytes": manifest.files.iter().map(|file| file.bytes).sum::<u64>(),
            "rows_by_table": rows_by_table,
            "bytes_by_table": bytes_by_table,
            "export_ms": export_ms,
            "verification_ms": verify_ms,
            "generation": manifest.generation,
            "manifest_path": manifest_path,
        });
        eprintln!("{agency_id}: {entry}");
        report.insert(agency_id, entry);
    }
    ensure!(!report.is_empty(), "no selected fixture agencies");
    if let Some(report_path) = env::var_os("GTFSRT_COMPAT_LIVE_REPORT") {
        fs::write(report_path, serde_json::to_vec_pretty(&report)?)?;
    }
    Ok(())
}

fn latest(root: &Path, agency: &str, date: NaiveDate) -> Result<Option<PathBuf>> {
    let dir = root.join(format!("manifests/parquet/v1/agency={agency}/date={date}"));
    let entries = match fs::read_dir(dir) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    let mut latest: Option<(i64, PathBuf)> = None;
    for entry in entries {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            let candidate = read_manifest_metadata(&path)?;
            let priority = (candidate.last_sequence, path);
            if latest.as_ref().is_none_or(|current| &priority > current) {
                latest = Some(priority);
            }
        }
    }
    Ok(latest.map(|(_, path)| path))
}
