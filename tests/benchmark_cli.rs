use std::{
    collections::BTreeSet,
    fs,
    io::ErrorKind,
    path::Path,
    process::{Command, Output},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate};
use gtfsrt_archive::{
    archive,
    journal::Journal,
    model::{Capture, SCHEMA_VERSION, sha256},
    proto::gtfs_realtime::{
        FeedEntity, FeedHeader, FeedMessage, TripDescriptor, TripUpdate, trip_update,
    },
};
use protobuf::{Message, MessageField};
use serde_json::Value;

const EXE: &str = env!("CARGO_BIN_EXE_gtfsrt-archive");
const LIMIT_BYTES: u64 = 768 * 1024 * 1024;

fn trip_capture(attempt: &str, scheduled_at: i64, delay: i32) -> Result<(Capture, Vec<u8>)> {
    let feed = FeedMessage {
        header: MessageField::some(FeedHeader {
            gtfs_realtime_version: Some("2.0".into()),
            timestamp: Some(0),
            ..Default::default()
        }),
        entity: vec![FeedEntity {
            id: Some("trip-state".into()),
            trip_update: MessageField::some(TripUpdate {
                trip: MessageField::some(TripDescriptor {
                    trip_id: Some("trip".into()),
                    ..Default::default()
                }),
                stop_time_update: vec![trip_update::StopTimeUpdate {
                    stop_sequence: Some(0),
                    arrival: MessageField::some(trip_update::StopTimeEvent {
                        delay: Some(delay),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    // Preserve a top-level unknown field and its original wire encoding.
    let mut body = vec![0xa0, 0x06, 0x87, 0x00];
    feed.write_to_vec(&mut body)?;
    let capture = Capture {
        attempt_id: attempt.into(),
        agency_id: "test-agency".into(),
        feed_id: "test-tu".into(),
        config_version: "cli-test".into(),
        scheduled_at,
        started_at: Some(scheduled_at),
        completed_at: scheduled_at,
        outcome: "success".into(),
        http_status: Some(200),
        error_category: None,
        validation_status: "valid".into(),
        feed_timestamp: Some(0),
        gtfs_rt_version: Some("2.0".into()),
        incrementality: None,
        etag: None,
        last_modified: None,
        content_type: None,
        content_encoding: None,
        payload_length: Some(body.len() as u64),
        payload_sha256: Some(sha256(&body)),
        entity_count: Some(1),
        collector_version: "cli-test".into(),
        schema_version: SCHEMA_VERSION,
    };
    Ok((capture, body))
}

fn archive_day(journal: &Journal, outbox: &Path, date: NaiveDate) -> Result<()> {
    for path in archive::compact_day(journal, outbox, date)? {
        let manifest = archive::validate(&path)?;
        for file in manifest.files {
            if !matches!(file.table.as_str(), "captures" | "snapshot_bodies") {
                fs::remove_file(outbox.join(&file.path))?;
            }
        }
    }
    Ok(())
}

fn benchmark(
    input: &Path,
    output: &Path,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<(Output, bool)> {
    let start = start.to_string();
    let end = end.to_string();
    let mut capped = Command::new("prlimit");
    capped.arg(format!("--as={LIMIT_BYTES}")).arg("--").arg(EXE);
    let configure = |command: &mut Command| {
        command
            .arg("benchmark-live")
            .arg(input)
            .arg(output)
            .args(["--start", &start, "--end-exclusive", &end])
            .env("MALLOC_ARENA_MAX", "2");
    };
    configure(&mut capped);
    match capped.output() {
        Ok(output) => Ok((output, true)),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let mut direct = Command::new(EXE);
            configure(&mut direct);
            Ok((direct.output()?, false))
        }
        Err(error) => Err(error.into()),
    }
}

fn validate_report(report: &Value, capped: bool, expected_wire_bytes: u64) {
    assert_eq!(report["committed_partitions"], 2);
    assert_eq!(report["remote_prepared_partitions"], 0);
    assert_eq!(report["remote_preparation_bytes"], 0);
    assert_eq!(report["remote_replay_shards"], 0);
    assert_eq!(
        report["dates"],
        serde_json::json!(["1970-01-01", "1970-01-02"])
    );
    let trials = report["trials"].as_object().unwrap();
    let expected = [
        "observations",
        "sorted",
        "distinct",
        "typed-stops-dictionary-3",
        "typed-stops-dictionary-9",
        "typed-stops-dictionary-19",
        "typed-stops-plain-3",
        "typed-stops-delta-3",
        "raw-zstd-3",
        "raw-zstd-9",
        "raw-zstd-19",
    ];
    assert_eq!(trials.len(), expected.len());
    let mut children = BTreeSet::new();
    let mut source_digests: Option<Vec<String>> = None;
    for id in expected {
        let trial = &trials[id];
        let partitions = trial["partitions"].as_array().unwrap();
        assert_eq!(partitions.len(), 2);
        let totals = &trial["totals"];
        assert_eq!(totals["activity"]["attempts"], 3);
        assert_eq!(totals["activity"]["valid"], 3);
        assert_eq!(totals["activity"]["input_bytes"], expected_wire_bytes);
        assert_eq!(totals["activity"]["memberships"], 3);
        let mut digests = Vec::new();
        for (index, partition) in partitions.iter().enumerate() {
            assert_eq!(partition["trial"], id);
            assert_eq!(partition["date"], report["dates"][index]);
            assert_eq!(partition["fidelity_verified"], true);
            assert!(children.insert(partition["child_pid"].as_u64().unwrap()));
            let measures = &partition["measures"];
            assert!(measures["peak_rss_bytes"].as_u64().unwrap() > 0);
            assert!(
                measures["user_cpu_seconds"].as_f64().unwrap()
                    + measures["system_cpu_seconds"].as_f64().unwrap()
                    > 0.0
            );
            if capped {
                assert_eq!(measures["address_space_limit_bytes"], LIMIT_BYTES);
                let virtual_peak = measures["peak_address_space_bytes"].as_u64().unwrap();
                assert!((1..=LIMIT_BYTES).contains(&virtual_peak));
            }
            digests.push(partition["source_sha256"].as_str().unwrap().to_owned());
        }
        if let Some(expected_digests) = &source_digests {
            assert_eq!(&digests, expected_digests);
        } else {
            assert_ne!(digests[0], digests[1]);
            source_digests = Some(digests);
        }
        if id.starts_with("raw-") {
            assert_eq!(totals["raw_blocks"], 2);
            assert_eq!(totals["feed_types"]["trip_updates"]["physical_rows"], 2);
        } else {
            let query = &totals["feed_types"]["trip_updates"]["query"];
            assert_eq!(query["typed_observations"], 3);
            assert_eq!(query["arrival_predictions"], 3);
            assert_eq!(query["arrival_delay_sum_seconds"], 15);
        }
    }
    assert_eq!(children.len(), 22);
}

#[test]
fn date_flags_must_be_paired() -> Result<()> {
    for (present, missing) in [
        ("--start", "--end-exclusive"),
        ("--end-exclusive", "--start"),
    ] {
        let result = Command::new(EXE)
            .args([
                "benchmark-live",
                "unused-in",
                "unused-out",
                present,
                "1970-01-01",
            ])
            .output()?;
        assert!(!result.status.success());
        assert!(String::from_utf8(result.stderr)?.contains(missing));
    }
    let result = Command::new(EXE)
        .args([
            "benchmark-live",
            "unused-in",
            "unused-out",
            "--start",
            "1970-01-02",
            "--end-exclusive",
            "1970-01-02",
        ])
        .output()?;
    assert!(!result.status.success());
    assert!(String::from_utf8(result.stderr)?.contains("benchmark date range is empty"));
    Ok(())
}

#[test]
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "requires Linux process-limit measurement"
)]
fn live_benchmark_executes_all_isolated_modes_against_two_dates() -> Result<()> {
    let temp = tempfile::tempdir_in("/dev/shm").or_else(|_| tempfile::tempdir())?;
    let outbox = temp.path().join("outbox");
    let output = temp.path().join("benchmark");
    let first = DateTime::UNIX_EPOCH.date_naive();
    let second = first.checked_add_days(Days::new(1)).unwrap();
    let end = second.checked_add_days(Days::new(1)).unwrap();
    let mut journal = Journal::open(temp.path())?;
    let (a, body) = trip_capture("first", 1, 0)?;
    journal.commit(&a, Some(&body))?;
    let mut repeat = a.clone();
    repeat.attempt_id = "same-body".into();
    repeat.scheduled_at += 30_000;
    repeat.http_status = Some(304);
    repeat.outcome = "unchanged".into();
    journal.commit(&repeat, None)?;
    archive_day(&journal, &outbox, first)?;
    let (b, revised) = trip_capture("revised", 86_400_000 + 1, 15)?;
    journal.commit(&b, Some(&revised))?;
    archive_day(&journal, &outbox, second)?;
    drop(journal);

    let (run, capped) = benchmark(&outbox, &output, first, end)?;
    ensure!(
        run.status.success(),
        "benchmark failed {}: {}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    let report: Value = serde_json::from_slice(&run.stdout)?;
    let stored: Value = serde_json::from_slice(&fs::read(output.join("benchmark-live.json"))?)?;
    assert_eq!(report, stored);
    validate_report(&report, capped, (body.len() * 2 + revised.len()) as u64);
    let remaining = fs::read_dir(output)?.collect::<std::io::Result<Vec<_>>>()?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].file_name(), "benchmark-live.json");
    Ok(())
}
