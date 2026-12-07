use std::collections::BTreeMap;

use arrow_array::{
    Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::TimeUnit;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use protobuf::{EnumOrUnknown, Message, MessageField};

use crate::archive::{compact_test_day, visit_snapshots};
use crate::journal::Journal;
use crate::model::{Capture, SCHEMA_VERSION as CAPTURE_SCHEMA, sha256};
use crate::proto::gtfs_realtime::{
    Alert, EntitySelector, FeedEntity, FeedHeader, FeedMessage, Shape, Stop, TimeRange,
    TranslatedString, TripDescriptor, TripModifications, TripUpdate, VehicleDescriptor,
    VehiclePosition,
    feed_header::Incrementality,
    translated_string::Translation,
    trip_modifications::{Modification, SelectedTrips},
    trip_update::{StopTimeEvent, StopTimeUpdate},
};

use super::*;

mod live_fixture;

#[test]
fn published_schema_contract_matches_all_columns() {
    let expected: Vec<_> = include_str!("fixtures/upstream-schemas.tsv")
        .lines()
        .filter(|line| !line.starts_with('#'))
        .collect();
    let mut actual = Vec::new();
    for table in [
        Table::VehiclePositions,
        Table::TripUpdates,
        Table::TripModifications,
        Table::Shapes,
        Table::Stops,
        Table::ServiceAlerts,
    ] {
        let schema = table.schema();
        for field in schema.fields() {
            let ty = match field.data_type() {
                DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC" => {
                    "Timestamp(us, UTC)".to_owned()
                }
                other => format!("{other:?}"),
            };
            actual.push(format!(
                "{}\t{}\t{}\t{}",
                table.name(),
                field.name(),
                ty,
                field.is_nullable()
            ));
        }
    }
    assert_eq!(actual, expected);
}

fn read(path: &Path) -> Result<RecordBatch> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let batch = reader.next().context("empty test parquet")??;
    assert!(reader.next().is_none());
    Ok(batch)
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn fixture(entities: Vec<FeedEntity>) -> FeedMessage {
    FeedMessage {
        header: MessageField::some(FeedHeader {
            gtfs_realtime_version: Some("2.0".into()),
            timestamp: Some(0),
            incrementality: Some(EnumOrUnknown::new(Incrementality::FULL_DATASET)),
            feed_version: Some("producer schedule".into()),
            ..Default::default()
        }),
        entity: entities,
        ..Default::default()
    }
}

fn project_fixture(kind: FeedKind, message: &FeedMessage) -> Result<BTreeMap<Table, RecordBatch>> {
    let dir = tempfile::tempdir()?;
    let mut writers = BTreeMap::new();
    project(kind, message, |table, row| {
        let writer = match writers.entry(table) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Writer::new(
                &dir.path().join(table.name()),
                table.schema(),
                None,
            )?),
        };
        writer.push(row.cells("origin.pb", "https://example.com/", 123_000))
    })?;
    writers
        .into_iter()
        .map(|(table, writer)| {
            writer.close()?;
            Ok((table, read(&dir.path().join(table.name()))?))
        })
        .collect()
}

#[test]
fn service_alert_keeps_publisher_order_and_base_rows() -> Result<()> {
    let translated = TranslatedString {
        translation: vec![
            Translation {
                text: Some("Desvío 🚎".into()),
                language: Some("es".into()),
                ..Default::default()
            },
            Translation {
                text: Some("Detour".into()),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let message = fixture(vec![
        FeedEntity {
            id: Some("first".into()),
            alert: MessageField::some(Alert {
                active_period: vec![
                    TimeRange {
                        start: Some(7),
                        ..Default::default()
                    },
                    TimeRange {
                        start: Some(2),
                        end: Some(5),
                        ..Default::default()
                    },
                ],
                header_text: MessageField::some(translated),
                informed_entity: vec![
                    EntitySelector {
                        agency_id: Some("selector-agency".into()),
                        trip: MessageField::some(TripDescriptor::new()),
                        ..Default::default()
                    },
                    EntitySelector {
                        stop_id: Some("second".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("base".into()),
            alert: MessageField::some(Alert::new()),
            ..Default::default()
        },
    ]);
    let tables = project_fixture(FeedKind::Alerts, &message)?;
    let alerts = &tables[&Table::ServiceAlerts];
    assert_eq!(alerts.num_rows(), 3);
    assert_eq!(alerts.num_columns(), 50);
    assert_eq!(
        column::<StringArray>(alerts, "agency_id")
            .iter()
            .collect::<Vec<_>>(),
        [Some("selector-agency"), None, None]
    );
    assert_eq!(
        column::<StringArray>(alerts, "trip_id")
            .iter()
            .collect::<Vec<_>>(),
        [Some(""), None, None]
    );
    assert!(column::<Int32Array>(alerts, "trip_schedule_relationship").is_null(0));
    assert_eq!(
        column::<UInt64Array>(alerts, "active_period_start").value(0),
        7
    );
    assert!(column::<UInt64Array>(alerts, "active_period_end").is_null(0));
    let periods = column::<StringArray>(alerts, "active_periods_json");
    assert_eq!(
        periods.value(0),
        r#"[{"start":7,"end":null},{"start":2,"end":5}]"#
    );
    assert_eq!(periods.value(1), periods.value(0));
    assert!(periods.is_null(2));
    assert_eq!(
        column::<StringArray>(alerts, "header_text").value(0),
        "Desvío 🚎"
    );
    assert_eq!(
        column::<StringArray>(alerts, "header_text_translations_json").value(0),
        r#"[{"text":"Desv\u00edo \ud83d\ude8e","language":"es"},{"text":"Detour","language":null}]"#
    );
    Ok(())
}

#[test]
fn trip_projection_denormalizes_stop_times_and_routes_detour_entities() -> Result<()> {
    let message = fixture(vec![
        FeedEntity {
            id: Some("updated".into()),
            trip_update: MessageField::some(TripUpdate {
                trip: MessageField::some(TripDescriptor::new()),
                stop_time_update: vec![
                    StopTimeUpdate {
                        stop_sequence: Some(0),
                        arrival: MessageField::some(StopTimeEvent {
                            time: Some(-5),
                            scheduled_time: Some(0),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    StopTimeUpdate {
                        stop_sequence: Some(1),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("base".into()),
            trip_update: MessageField::some(TripUpdate {
                trip: MessageField::some(TripDescriptor::new()),
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("detour".into()),
            trip_modifications: MessageField::some(TripModifications {
                selected_trips: vec![SelectedTrips {
                    shape_id: Some("shape-1".into()),
                    ..Default::default()
                }],
                modifications: vec![Modification::new()],
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("new-shape".into()),
            shape: MessageField::some(Shape {
                shape_id: Some("shape-1".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("new-stop".into()),
            stop: MessageField::some(Stop {
                stop_lat: Some(1.5),
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("bare-deletion".into()),
            is_deleted: Some(true),
            ..Default::default()
        },
    ]);
    let tables = project_fixture(FeedKind::TripUpdates, &message)?;
    assert_eq!(tables.len(), 4);
    let trips = &tables[&Table::TripUpdates];
    assert_eq!((trips.num_rows(), trips.num_columns()), (3, 46));
    assert_eq!(
        column::<StringArray>(trips, "entity_id")
            .iter()
            .collect::<Vec<_>>(),
        [Some("updated"), Some("updated"), Some("base")]
    );
    assert_eq!(
        column::<Int32Array>(trips, "schedule_relationship").value(0),
        0
    );
    assert!(column::<Int32Array>(trips, "stop_schedule_relationship").is_null(0));
    assert_eq!(column::<Int64Array>(trips, "arrival_time").value(0), -5);
    assert_eq!(
        column::<Int64Array>(trips, "arrival_scheduled_time").value(0),
        0
    );
    assert!(column::<Int64Array>(trips, "arrival_time").is_null(2));
    let changes = &tables[&Table::TripModifications];
    assert_eq!((changes.num_rows(), changes.num_columns()), (1, 12));
    assert_eq!(
        column::<StringArray>(changes, "selected_trips_json").value(0),
        r#"[{"trip_ids":[],"shape_id":"shape-1"}]"#
    );
    assert_eq!(
        column::<StringArray>(changes, "modifications_json").value(0),
        r#"[{"start_stop_selector":null,"end_stop_selector":null,"propagated_modification_delay":null,"replacement_stops":[],"service_alert_id":null,"last_modified_time":null}]"#
    );
    assert_eq!(tables[&Table::Shapes].num_columns(), 10);
    assert_eq!(tables[&Table::Stops].num_columns(), 22);
    Ok(())
}

fn config() -> Config {
    Config::from_toml(
        r#"
version = "test"
[expected]
agencies = 1
vehicle_positions = 1
trip_updates = 0
alerts = 0
[collector]
user_agent = "archive-fixture"
connect_timeout_seconds = 1
request_timeout_seconds = 3
max_concurrent_requests = 1
max_requests_per_host = 1
max_response_bytes = 1000000
[[agencies]]
id = "test"
name = "Fixture Agency"
enabled = false
[agencies.static_gtfs]
url = "https://example.org/schedule.zip"
[[agencies.feeds]]
id = "vehicle"
kind = "vehicle_positions"
url = "https://example.org/rt?FeedType=Vehicle"
"#,
    )
    .unwrap()
}

fn capture(id: &str, scheduled: i64, fetch: i64, body: &[u8]) -> Capture {
    Capture {
        attempt_id: id.into(),
        agency_id: "test".into(),
        feed_id: "vehicle".into(),
        config_version: "test".into(),
        scheduled_at: scheduled,
        started_at: Some(fetch),
        completed_at: fetch,
        outcome: "response".into(),
        http_status: Some(200),
        error_category: None,
        validation_status: "valid".into(),
        feed_timestamp: Some(0),
        gtfs_rt_version: Some("2.0".into()),
        incrementality: Some(0),
        etag: None,
        last_modified: None,
        content_type: None,
        content_encoding: None,
        payload_length: Some(body.len() as u64),
        payload_sha256: Some(sha256(body)),
        entity_count: Some(1),
        collector_version: "test".into(),
        schema_version: CAPTURE_SCHEMA,
    }
}

#[test]
fn fetch_day_preserves_cross_midnight_and_confirmed_repeats() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = config();
    let day = NaiveDate::from_ymd_opt(2026, 11, 14).unwrap();
    let midnight = day
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let body = fixture(vec![FeedEntity {
        id: Some("same".into()),
        vehicle: MessageField::some(VehiclePosition {
            vehicle: MessageField::some(VehicleDescriptor::new()),
            trip: MessageField::some(TripDescriptor::new()),
            ..Default::default()
        }),
        ..Default::default()
    }])
    .write_to_bytes()?;
    let mut journal = Journal::open(dir.path())?;
    let archive = dir.path().join("archive");
    let export = dir.path().join("exports");
    journal.commit(
        &capture("crossed", midnight - 500, midnight + 150, &body),
        Some(&body),
    )?;
    let mut confirmed = capture("confirmed", midnight + 29_500, midnight + 30_150, &body);
    confirmed.http_status = Some(304);
    journal.commit(&confirmed, None)?;

    let mut inputs = compact_test_day(&journal, &archive, day)?;
    inputs.extend(compact_test_day(
        &journal,
        &archive,
        day.pred_opt().unwrap(),
    )?);
    let manifest = export_with_reserve(&inputs, &config, &export, day, "test", None)?;
    assert_eq!(manifest.files.len(), 1);
    let file = &manifest.files[0];
    assert_eq!(file.rows, 2);
    assert!(
        file.canonical_key
            .starts_with("compat/v1/vehicle_positions/date=2026-11-14/base64url=")
    );
    assert!(!export.join(&file.canonical_key).exists());
    assert_eq!(
        manifest.feeds[0].url,
        "https://example.org/rt?FeedType=Vehicle"
    );
    assert_eq!(
        manifest.feeds[0].base64url,
        "aHR0cHM6Ly9leGFtcGxlLm9yZy9ydD9GZWVkVHlwZT1WZWhpY2xl"
    );
    let batch = read(&export.join(&file.path))?;
    assert_eq!(batch.num_columns(), 35);
    assert_eq!(
        column::<TimestampMicrosecondArray>(&batch, "fetch_timestamp")
            .iter()
            .collect::<Vec<_>>(),
        [
            Some((midnight + 150) * 1000),
            Some((midnight + 30_150) * 1000)
        ]
    );
    let source_files = column::<StringArray>(&batch, "source_file");
    assert!(
        source_files
            .value(0)
            .ends_with("/2026-11-14T00:00:00.150Z.pb")
    );
    assert!(
        source_files
            .value(1)
            .ends_with("/2026-11-14T00:00:30.150Z.pb")
    );
    assert_eq!(column::<UInt64Array>(&batch, "feed_timestamp").value(0), 0);
    assert!(!column::<UInt64Array>(&batch, "feed_timestamp").is_null(0));
    assert_eq!(
        column::<StringArray>(&batch, "feed_version").value(0),
        "producer schedule"
    );
    assert_eq!(column::<StringArray>(&batch, "vehicle_id").value(0), "");
    assert!(column::<StringArray>(&batch, "license_plate").is_null(0));
    assert_eq!(
        column::<Int32Array>(&batch, "schedule_relationship").value(0),
        0
    );
    inputs.reverse();
    assert_eq!(
        export_with_reserve(&inputs, &config, &export, day, "test", None)?,
        manifest
    );

    let catalog = export.join("feeds.parquet");
    write_feed_catalog_with_reserve(&config, &catalog, None)?;
    let catalog = read(&catalog)?;
    assert_eq!(catalog.num_rows(), 1);
    assert_eq!(
        column::<StringArray>(&catalog, "agency_name").value(0),
        "Fixture Agency"
    );
    assert_eq!(
        column::<Int32Array>(&catalog, "interval_seconds").value(0),
        30
    );
    assert!(column::<StringArray>(&catalog, "system_id").is_null(0));
    Ok(())
}

#[test]
fn reduced_trip_updates_replace_the_full_table_from_their_start_date() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manifest_text = r#"
version = "test"
[expected]
agencies = 1
vehicle_positions = 0
trip_updates = 1
alerts = 0
[collector]
user_agent = "archive-fixture"
connect_timeout_seconds = 1
request_timeout_seconds = 3
max_concurrent_requests = 1
max_requests_per_host = 1
max_response_bytes = 1000000
[[agencies]]
id = "test"
name = "Fixture Agency"
enabled = false
[agencies.static_gtfs]
url = "https://example.org/schedule.zip"
[[agencies.feeds]]
id = "trips"
kind = "trip_updates"
url = "https://example.org/rt?FeedType=Trips"
"#;
    let day = NaiveDate::from_ymd_opt(2026, 12, 9).unwrap();
    let with_flag = |since: NaiveDate| {
        Config::from_toml(&manifest_text.replacen(
            "[collector]",
            &format!("[features.reduced_trip_updates]\nenabled = true\nsince = \"{since}\"\n\n[collector]"),
            1,
        ))
    };
    let full = Config::from_toml(manifest_text)?;
    let later = with_flag(day.succ_opt().unwrap())?;
    let reduced = with_flag(day)?;
    assert!(!later.reduced_trip_updates("test", day) && reduced.reduced_trip_updates("test", day));

    let midnight = day
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let body = fixture(vec![
        FeedEntity {
            id: Some("trip".into()),
            trip_update: MessageField::some(TripUpdate {
                trip: MessageField::some(TripDescriptor {
                    trip_id: Some("T1".into()),
                    ..Default::default()
                }),
                stop_time_update: vec![StopTimeUpdate {
                    stop_sequence: Some(4),
                    stop_id: Some("S4".into()),
                    arrival: MessageField::some(StopTimeEvent {
                        time: Some(1_796_774_500),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        },
        FeedEntity {
            id: Some("detour".into()),
            trip_modifications: MessageField::some(TripModifications::default()),
            ..Default::default()
        },
    ])
    .write_to_bytes()?;
    let mut journal = Journal::open(dir.path())?;
    for (id, offset) in [("first", 150), ("second", 30_150)] {
        let mut trips = capture(id, midnight + offset - 150, midnight + offset, &body);
        trips.feed_id = "trips".into();
        trips.entity_count = Some(2);
        journal.commit(&trips, Some(&body))?;
    }
    let archive = dir.path().join("archive");
    let mut inputs = compact_test_day(&journal, &archive, day)?;
    inputs.extend(compact_test_day(
        &journal,
        &archive,
        day.pred_opt().unwrap(),
    )?);

    let export = dir.path().join("exports");
    let tables = |manifest: &CompatManifest| {
        manifest
            .files
            .iter()
            .map(|file| (file.table.clone(), file.rows))
            .collect::<Vec<_>>()
    };
    let baseline = export_with_reserve(&inputs, &full, &export, day, "test", None)?;
    assert_eq!(
        tables(&baseline),
        [
            ("trip_updates".to_owned(), 2),
            ("trip_modifications".to_owned(), 2)
        ]
    );
    // A flag that starts later leaves this day's generation untouched.
    assert_eq!(
        export_with_reserve(&inputs, &later, &export, day, "test", None)?,
        baseline
    );

    let manifest = export_with_reserve(&inputs, &reduced, &export, day, "test", None)?;
    assert_ne!(manifest.generation, baseline.generation);
    assert_eq!(
        tables(&manifest),
        [
            ("trip_modifications".to_owned(), 2),
            ("trip_update_polls".to_owned(), 2),
            ("trip_update_states".to_owned(), 1),
            ("trip_update_stop_outcomes".to_owned(), 1),
            ("trip_update_snapshots".to_owned(), 1),
        ]
    );
    for file in &manifest.files {
        assert!(file.canonical_key.starts_with(&format!(
            "compat/v1/{}/date=2026-12-09/base64url=",
            file.table
        )));
        assert!(export.join(&file.path).is_file());
    }
    let outcomes = manifest
        .files
        .iter()
        .find(|file| file.table == "trip_update_stop_outcomes")
        .unwrap();
    let batch = read(&export.join(&outcomes.path))?;
    assert_eq!(column::<StringArray>(&batch, "trip_id").value(0), "T1");
    assert_eq!(
        column::<TimestampMicrosecondArray>(&batch, "last_seen").value(0),
        (midnight + 30_150) * 1000
    );
    assert_eq!(
        export_with_reserve(&inputs, &reduced, &export, day, "test", None)?,
        manifest
    );
    Ok(())
}
