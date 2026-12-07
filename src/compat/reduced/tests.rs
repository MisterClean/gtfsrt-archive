use std::fs::File;

use arrow_array::{
    Array, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use protobuf::{EnumOrUnknown, MessageField};

use crate::proto::gtfs_realtime::{
    FeedEntity, FeedHeader, TripDescriptor, TripUpdate, VehicleDescriptor,
    trip_descriptor::ScheduleRelationship as TripRelationship,
    trip_update::{
        StopTimeEvent, StopTimeUpdate,
        stop_time_update::{ScheduleRelationship as StopRelationship, StopTimeProperties},
    },
    vehicle_position::OccupancyStatus,
};

use super::*;

const START: i64 = 1_796_774_410_000_000; // 2026-12-09T00:00:10Z

fn read(path: &Path) -> Result<RecordBatch> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let batch = reader.next().context("empty test parquet")??;
    assert!(reader.next().is_none(), "test tables fit one batch");
    Ok(batch)
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("missing column {name}"))
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn texts(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    column::<StringArray>(batch, name)
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

fn stop(sequence: u32, id: &str, arrival: Option<i64>) -> StopTimeUpdate {
    StopTimeUpdate {
        stop_sequence: Some(sequence),
        stop_id: Some(id.into()),
        arrival: arrival.map_or_else(MessageField::none, |time| {
            MessageField::some(StopTimeEvent {
                time: Some(time),
                uncertainty: Some(30),
                ..Default::default()
            })
        }),
        ..Default::default()
    }
}

fn trip(
    entity: &str,
    trip_id: Option<&str>,
    relationship: TripRelationship,
    vehicle: Option<&str>,
    stops: Vec<StopTimeUpdate>,
) -> FeedEntity {
    FeedEntity {
        id: Some(entity.into()),
        trip_update: MessageField::some(TripUpdate {
            trip: MessageField::some(TripDescriptor {
                trip_id: trip_id.map(Into::into),
                route_id: Some("R".into()),
                start_time: Some("08:00:00".into()),
                start_date: Some("20261209".into()),
                schedule_relationship: Some(EnumOrUnknown::new(relationship)),
                ..Default::default()
            }),
            vehicle: vehicle.map_or_else(MessageField::none, |id| {
                MessageField::some(VehicleDescriptor {
                    id: Some(id.into()),
                    ..Default::default()
                })
            }),
            stop_time_update: stops,
            timestamp: Some(1_000),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn message(entities: Vec<FeedEntity>) -> FeedMessage {
    FeedMessage {
        header: MessageField::some(FeedHeader {
            gtfs_realtime_version: Some("2.0".into()),
            timestamp: Some(77),
            ..Default::default()
        }),
        entity: entities,
        ..Default::default()
    }
}

/// Five polls: trip A is revised, skips a stop and is then cancelled; trip B
/// misses two polls; a third trip has no trip_id.
fn polls() -> Vec<(i64, FeedMessage)> {
    use StopRelationship::{NO_DATA, SKIPPED};
    use TripRelationship::{CANCELED, SCHEDULED};
    let mut first = stop(1, "s1", Some(1_000));
    first.departure_occupancy_status =
        Some(EnumOrUnknown::new(OccupancyStatus::FEW_SEATS_AVAILABLE));
    first.stop_time_properties = MessageField::some(StopTimeProperties {
        assigned_stop_id: Some("s1b".into()),
        ..Default::default()
    });
    let mut skipped = stop(2, "s2", None);
    skipped.schedule_relationship = Some(EnumOrUnknown::new(SKIPPED));
    let mut unknown = stop(5, "s5", None);
    unknown.schedule_relationship = Some(EnumOrUnknown::new(NO_DATA));
    let anonymous = || {
        trip(
            "e9",
            None,
            SCHEDULED,
            None,
            vec![stop(1, "s9", Some(5_000))],
        )
    };
    let b = |stops| trip("b", Some("B"), SCHEDULED, Some("v2"), stops);
    let step = 30_000_000;
    vec![
        (
            START,
            message(vec![
                trip(
                    "a",
                    Some("A"),
                    SCHEDULED,
                    Some("v1"),
                    vec![first, stop(2, "s2", Some(2_000))],
                ),
                b(vec![stop(1, "s1", Some(3_000)), unknown]),
                anonymous(),
            ]),
        ),
        (
            START + step,
            message(vec![
                trip(
                    "a",
                    Some("A"),
                    SCHEDULED,
                    Some("v1"),
                    vec![stop(1, "s1", Some(1_000)), stop(2, "s2", Some(2_010))],
                ),
                anonymous(),
            ]),
        ),
        (
            START + 2 * step,
            message(vec![trip(
                "a",
                Some("A"),
                SCHEDULED,
                Some("v1"),
                vec![skipped],
            )]),
        ),
        (
            START + 3 * step,
            message(vec![
                trip("a", Some("A"), CANCELED, Some("v1"), Vec::new()),
                b(vec![stop(1, "s1", Some(3_000))]),
            ]),
        ),
        (
            START + 290_000_000,
            message(vec![
                trip("a", Some("A"), CANCELED, Some("v1"), Vec::new()),
                b(vec![stop(1, "s1", Some(3_060))]),
            ]),
        ),
    ]
}

fn reduce(dir: &Path) -> Result<Vec<(Table, u64)>> {
    let path = |table: Table| dir.join(format!("{}.parquet", table.name()));
    let mut reducer = Reducer::new(&path(Table::TripUpdateSnapshots), None)?;
    for (fetch, message) in polls() {
        reducer.push(fetch, &message)?;
    }
    reducer.close(path)
}

#[test]
fn payload_positions_match_the_trip_updates_schema() {
    let full = Table::TripUpdates.schema();
    // The full table starts with five envelope columns before the payload.
    let name = |position: usize| full.field(position + 5).name().as_str();
    assert_eq!(
        IDENTITY.map(name),
        [
            "trip_id",
            "route_id",
            "direction_id",
            "start_time",
            "start_date"
        ]
    );
    assert_eq!(name(TRIP_ID), "trip_id");
    assert_eq!(name(TRIP_TIMESTAMP), "trip_timestamp");
    for (position, expected) in [
        (STOP_SEQUENCE, "stop_sequence"),
        (STOP_ID, "stop_id"),
        (ARRIVAL_DELAY, "arrival_delay"),
        (ARRIVAL_TIME, "arrival_time"),
        (ARRIVAL_UNCERTAINTY, "arrival_uncertainty"),
        (DEPARTURE_DELAY, "departure_delay"),
        (DEPARTURE_TIME, "departure_time"),
        (DEPARTURE_UNCERTAINTY, "departure_uncertainty"),
        (STOP_RELATIONSHIP, "stop_schedule_relationship"),
        (ARRIVAL_SCHEDULED, "arrival_scheduled_time"),
        (DEPARTURE_SCHEDULED, "departure_scheduled_time"),
        (OCCUPANCY, "departure_occupancy_status"),
        (ASSIGNED_STOP, "assigned_stop_id"),
        (HEADSIGN, "stop_headsign"),
        (PICKUP, "pickup_type"),
        (DROP_OFF, "drop_off_type"),
    ] {
        assert_eq!(name(position), expected);
    }
    // Reduced columns copied from the payload keep the full table's names.
    let states = Table::TripUpdateStates.schema();
    for (offset, position) in STATE.into_iter().enumerate() {
        assert_eq!(states.field(6 + offset).name(), name(position));
    }
    let snapshots = Table::TripUpdateSnapshots.schema();
    for (offset, position) in SNAPSHOT_VALUES.into_iter().enumerate() {
        assert_eq!(snapshots.field(10 + offset).name(), name(position));
    }
    assert_eq!(snapshots.fields().len(), 10 + SNAPSHOT_VALUES.len());
}

#[test]
fn polls_record_headers_counts_and_five_minute_snapshots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let tables = reduce(dir.path())?;
    assert_eq!(
        tables,
        [
            (Table::TripUpdatePolls, 5),
            (Table::TripUpdateStates, 5),
            (Table::TripUpdateStopOutcomes, 5),
            (Table::TripUpdateSnapshots, 6),
        ]
    );
    let polls = read(&dir.path().join("trip_update_polls.parquet"))?;
    assert_eq!(
        column::<TimestampMicrosecondArray>(&polls, "fetch_timestamp").value(4),
        START + 290_000_000
    );
    assert_eq!(column::<UInt64Array>(&polls, "feed_timestamp").value(0), 77);
    assert_eq!(
        column::<UInt32Array>(&polls, "trip_update_count")
            .values()
            .to_vec(),
        [3, 2, 1, 2, 2]
    );
    assert_eq!(
        column::<UInt32Array>(&polls, "stop_time_update_count")
            .values()
            .to_vec(),
        [5, 3, 1, 1, 1]
    );
    // 00:00:10 to 00:01:40 share one window; 00:05:00 opens the next.
    assert_eq!(
        column::<BooleanArray>(&polls, "in_snapshots")
            .iter()
            .collect::<Vec<_>>(),
        [
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(true)
        ]
    );

    let snapshots = read(&dir.path().join("trip_update_snapshots.parquet"))?;
    assert_eq!(
        texts(&snapshots, "stop_id"),
        ["s1", "s2", "s1", "s5", "s9", "s1"].map(|id| Some(id.to_owned()))
    );
    assert_eq!(
        texts(&snapshots, "entity_id"),
        [None, None, None, None, Some("e9".to_owned()), None]
    );
    assert_eq!(
        column::<Int64Array>(&snapshots, "arrival_time")
            .iter()
            .collect::<Vec<_>>(),
        [
            Some(1_000),
            Some(2_000),
            Some(3_000),
            None,
            Some(5_000),
            Some(3_060)
        ]
    );
    assert_eq!(
        column::<Int32Array>(&snapshots, "departure_occupancy_status").value(0),
        2
    );
    Ok(())
}

#[test]
fn trip_states_split_on_status_changes_and_long_absences() -> Result<()> {
    let dir = tempfile::tempdir()?;
    reduce(dir.path())?;
    let states = read(&dir.path().join("trip_update_states.parquet"))?;
    let some = |values: &[&str]| {
        values
            .iter()
            .map(|value| Some((*value).to_owned()))
            .collect::<Vec<_>>()
    };
    // A trip without a trip_id keeps its entity ID to stay distinct; it sorts first.
    assert_eq!(texts(&states, "trip_id"), some(&["", "A", "A", "B", "B"]));
    assert_eq!(
        texts(&states, "entity_id"),
        [Some("e9".to_owned()), None, None, None, None]
    );
    assert_eq!(
        texts(&states, "vehicle_id"),
        [
            None,
            Some("v1".to_owned()),
            Some("v1".to_owned()),
            Some("v2".to_owned()),
            Some("v2".to_owned())
        ]
    );
    assert_eq!(
        column::<Int32Array>(&states, "schedule_relationship")
            .values()
            .to_vec(),
        [0, 0, 3, 0, 0]
    );
    assert_eq!(
        column::<UInt32Array>(&states, "polls").values().to_vec(),
        [2, 3, 2, 1, 2]
    );
    let step = 30_000_000;
    assert_eq!(
        column::<TimestampMicrosecondArray>(&states, "first_seen")
            .values()
            .to_vec(),
        [START, START, START + 3 * step, START, START + 3 * step]
    );
    assert_eq!(
        column::<TimestampMicrosecondArray>(&states, "last_seen")
            .values()
            .to_vec(),
        [
            START + step,
            START + 2 * step,
            START + 290_000_000,
            START,
            START + 290_000_000
        ]
    );
    assert_eq!(
        column::<UInt32Array>(&states, "last_stop_time_update_count")
            .values()
            .to_vec(),
        [1, 1, 0, 2, 1]
    );
    assert_eq!(
        column::<UInt64Array>(&states, "last_trip_timestamp").value(1),
        1_000
    );
    assert_eq!(
        column::<UInt64Array>(&states, "first_feed_timestamp").value(1),
        77
    );
    Ok(())
}

#[test]
fn stop_outcomes_keep_first_and_last_predictions_skips_and_extras() -> Result<()> {
    let dir = tempfile::tempdir()?;
    reduce(dir.path())?;
    let stops = read(&dir.path().join("trip_update_stop_outcomes.parquet"))?;
    let step = 30_000_000;
    assert_eq!(
        texts(&stops, "stop_id"),
        ["s9", "s1", "s2", "s1", "s5"].map(|id| Some(id.to_owned()))
    );
    assert_eq!(
        column::<UInt32Array>(&stops, "polls").values().to_vec(),
        [2, 2, 3, 3, 1]
    );
    assert_eq!(
        column::<UInt32Array>(&stops, "prediction_revisions")
            .values()
            .to_vec(),
        [0, 0, 1, 1, 0]
    );
    assert_eq!(
        column::<Int64Array>(&stops, "first_arrival_time")
            .iter()
            .collect::<Vec<_>>(),
        [Some(5_000), Some(1_000), Some(2_000), Some(3_000), None]
    );
    // The skipped stop keeps the last prediction made before the skip.
    assert_eq!(
        column::<Int64Array>(&stops, "last_arrival_time")
            .iter()
            .collect::<Vec<_>>(),
        [Some(5_000), Some(1_000), Some(2_010), Some(3_060), None]
    );
    assert_eq!(
        column::<Int32Array>(&stops, "last_arrival_uncertainty").value(1),
        30
    );
    assert_eq!(
        column::<BooleanArray>(&stops, "ever_skipped")
            .iter()
            .collect::<Vec<_>>(),
        [
            Some(false),
            Some(false),
            Some(true),
            Some(false),
            Some(false)
        ]
    );
    assert_eq!(
        column::<TimestampMicrosecondArray>(&stops, "first_skipped_at")
            .iter()
            .collect::<Vec<_>>(),
        [None, None, Some(START + 2 * step), None, None]
    );
    assert_eq!(
        column::<BooleanArray>(&stops, "ever_no_data")
            .iter()
            .collect::<Vec<_>>(),
        [
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(true)
        ]
    );
    assert_eq!(
        column::<Int32Array>(&stops, "last_stop_schedule_relationship")
            .iter()
            .collect::<Vec<_>>(),
        [None, None, Some(1), None, Some(2)]
    );
    assert_eq!(
        column::<TimestampMicrosecondArray>(&stops, "last_seen")
            .values()
            .to_vec(),
        [
            START + step,
            START + step,
            START + 2 * step,
            START + 290_000_000,
            START
        ]
    );
    assert_eq!(
        texts(&stops, "last_assigned_stop_id"),
        [None, Some("s1b".to_owned()), None, None, None]
    );
    assert_eq!(
        column::<Int32Array>(&stops, "last_departure_occupancy_status")
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(2), None, None, None]
    );
    assert_eq!(
        column::<UInt64Array>(&stops, "last_feed_timestamp").value(0),
        77
    );
    Ok(())
}

/// Replays one day of a full `trip_updates` table through the reducer, to check
/// the reduction on real data and to measure its peak memory:
///
/// ```text
/// REDUCED_SOURCE=/path/trip_updates.parquet REDUCED_OUTPUT=/path/out \
///   cargo test --release --locked replays_a_full_trip_updates_day -- --ignored --nocapture
/// ```
///
/// Rows must be in poll order, as the exporter writes them. Each source file is
/// one poll; consecutive rows with the same entity id are one entity; a row with
/// no stop fields is a trip update without stop time updates.
#[test]
#[ignore = "needs a full trip_updates Parquet file in REDUCED_SOURCE"]
fn replays_a_full_trip_updates_day() -> Result<()> {
    let source = PathBuf::from(std::env::var("REDUCED_SOURCE")?);
    let output = PathBuf::from(std::env::var("REDUCED_OUTPUT")?);
    std::fs::create_dir_all(&output)?;
    let started = std::time::Instant::now();
    let path = |table: Table| output.join(format!("{}.parquet", table.name()));
    let mut reducer = Reducer::new(&path(Table::TripUpdateSnapshots), None)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&source)?)?
        .with_batch_size(8_192)
        .build()?;
    let mut poll: Option<(String, i64, FeedMessage)> = None;
    let (mut polls, mut rows) = (0_u64, 0_u64);
    for batch in reader {
        let batch = batch?;
        let replay = Replay::new(&batch);
        for row in 0..batch.num_rows() {
            rows += 1;
            let file = replay
                .text("source_file", row)
                .context("row without source_file")?;
            if poll.as_ref().is_none_or(|(current, ..)| *current != file) {
                if let Some((_, fetch, message)) = poll.take() {
                    reducer.push(fetch, &message)?;
                    polls += 1;
                }
                poll = Some((file, replay.fetch(row)?, replay.message(row)));
            }
            let (_, _, message) = poll.as_mut().unwrap();
            let entity = replay.text("entity_id", row);
            if message.entity.last().is_none_or(|last| last.id != entity) {
                message.entity.push(replay.entity(row, entity));
            }
            if let Some(update) = replay.stop(row) {
                let trip_update = message
                    .entity
                    .last_mut()
                    .unwrap()
                    .trip_update
                    .mut_or_insert_default();
                trip_update.stop_time_update.push(update);
            }
        }
    }
    if let Some((_, fetch, message)) = poll {
        reducer.push(fetch, &message)?;
        polls += 1;
    }
    let tables = reducer.close(path)?;
    let peak = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .map(str::to_owned)
        })
        .unwrap_or_default();
    println!(
        "source rows {rows}, polls {polls}, {:.1}s, {peak}",
        started.elapsed().as_secs_f64()
    );
    for (table, count) in tables {
        let bytes = std::fs::metadata(path(table))?.len();
        println!(
            "{:<28} {count:>10} rows {:>8.2} MB",
            table.name(),
            bytes as f64 / 1e6
        );
    }
    Ok(())
}

struct Replay<'a>(&'a RecordBatch);

impl Replay<'_> {
    const STOP_FIELDS: [&'static str; 16] = [
        "stop_sequence",
        "stop_id",
        "arrival_delay",
        "arrival_time",
        "arrival_uncertainty",
        "arrival_scheduled_time",
        "departure_delay",
        "departure_time",
        "departure_uncertainty",
        "departure_scheduled_time",
        "stop_schedule_relationship",
        "departure_occupancy_status",
        "assigned_stop_id",
        "stop_headsign",
        "pickup_type",
        "drop_off_type",
    ];

    fn new(batch: &RecordBatch) -> Replay<'_> {
        Replay(batch)
    }

    fn valid(&self, name: &str, row: usize) -> bool {
        self.0
            .column_by_name(name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .is_valid(row)
    }

    fn text(&self, name: &str, row: usize) -> Option<String> {
        let values = column::<StringArray>(self.0, name);
        values.is_valid(row).then(|| values.value(row).to_owned())
    }

    fn i32(&self, name: &str, row: usize) -> Option<i32> {
        let values = column::<Int32Array>(self.0, name);
        values.is_valid(row).then(|| values.value(row))
    }

    fn i64(&self, name: &str, row: usize) -> Option<i64> {
        let values = column::<Int64Array>(self.0, name);
        values.is_valid(row).then(|| values.value(row))
    }

    fn u32(&self, name: &str, row: usize) -> Option<u32> {
        let values = column::<UInt32Array>(self.0, name);
        values.is_valid(row).then(|| values.value(row))
    }

    fn u64(&self, name: &str, row: usize) -> Option<u64> {
        let values = column::<UInt64Array>(self.0, name);
        values.is_valid(row).then(|| values.value(row))
    }

    fn enumeration<E: protobuf::Enum>(&self, name: &str, row: usize) -> Option<EnumOrUnknown<E>> {
        self.i32(name, row).map(EnumOrUnknown::from_i32)
    }

    fn any(&self, names: &[&str], row: usize) -> bool {
        names.iter().any(|name| self.valid(name, row))
    }

    fn fetch(&self, row: usize) -> Result<i64> {
        let values = column::<TimestampMicrosecondArray>(self.0, "fetch_timestamp");
        values
            .is_valid(row)
            .then(|| values.value(row))
            .context("row without fetch_timestamp")
    }

    fn message(&self, row: usize) -> FeedMessage {
        FeedMessage {
            header: MessageField::some(FeedHeader {
                gtfs_realtime_version: Some("2.0".into()),
                incrementality: self.enumeration("incrementality", row),
                timestamp: self.u64("feed_timestamp", row),
                feed_version: self.text("feed_version", row),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn entity(&self, row: usize, id: Option<String>) -> FeedEntity {
        use crate::proto::gtfs_realtime::trip_descriptor::ModifiedTripSelector;
        use crate::proto::gtfs_realtime::trip_update::TripProperties;
        // The flattened table writes a null trip_id only when the descriptor is
        // absent, and a null vehicle_id only when the vehicle is absent.
        let trip = self.valid("trip_id", row).then(|| TripDescriptor {
            trip_id: self.text("trip_id", row),
            route_id: self.text("route_id", row),
            direction_id: self.u32("direction_id", row),
            start_time: self.text("start_time", row),
            start_date: self.text("start_date", row),
            schedule_relationship: self.enumeration("schedule_relationship", row),
            modified_trip: if self.valid("modified_trip_modifications_id", row)
                || self.any(
                    &[
                        "modified_trip_affected_trip_id",
                        "modified_trip_start_date",
                        "modified_trip_start_time",
                    ],
                    row,
                ) {
                MessageField::some(ModifiedTripSelector {
                    modifications_id: self.text("modified_trip_modifications_id", row),
                    affected_trip_id: self.text("modified_trip_affected_trip_id", row),
                    start_date: self.text("modified_trip_start_date", row),
                    start_time: self.text("modified_trip_start_time", row),
                    ..Default::default()
                })
            } else {
                MessageField::none()
            },
            ..Default::default()
        });
        let vehicle = self.valid("vehicle_id", row).then(|| VehicleDescriptor {
            id: self.text("vehicle_id", row),
            label: self.text("vehicle_label", row),
            license_plate: self.text("license_plate", row),
            wheelchair_accessible: self.enumeration("wheelchair_accessible", row),
            ..Default::default()
        });
        const PROPERTIES: [&str; 6] = [
            "trip_properties_trip_id",
            "trip_properties_start_date",
            "trip_properties_start_time",
            "trip_properties_shape_id",
            "trip_properties_trip_headsign",
            "trip_properties_trip_short_name",
        ];
        let properties = self.any(&PROPERTIES, row).then(|| TripProperties {
            trip_id: self.text(PROPERTIES[0], row),
            start_date: self.text(PROPERTIES[1], row),
            start_time: self.text(PROPERTIES[2], row),
            shape_id: self.text(PROPERTIES[3], row),
            trip_headsign: self.text(PROPERTIES[4], row),
            trip_short_name: self.text(PROPERTIES[5], row),
            ..Default::default()
        });
        FeedEntity {
            id,
            is_deleted: column::<BooleanArray>(self.0, "is_deleted")
                .is_valid(row)
                .then(|| column::<BooleanArray>(self.0, "is_deleted").value(row)),
            trip_update: MessageField::some(TripUpdate {
                trip: trip.into(),
                vehicle: vehicle.into(),
                timestamp: self.u64("trip_timestamp", row),
                delay: self.i32("trip_delay", row),
                trip_properties: properties.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn stop(&self, row: usize) -> Option<StopTimeUpdate> {
        if !self.any(&Self::STOP_FIELDS, row) {
            return None;
        }
        let event = |prefix: &str| {
            let field = |name: &str| format!("{prefix}_{name}");
            self.any(
                &[
                    &field("delay"),
                    &field("time"),
                    &field("uncertainty"),
                    &field("scheduled_time"),
                ],
                row,
            )
            .then(|| StopTimeEvent {
                delay: self.i32(&field("delay"), row),
                time: self.i64(&field("time"), row),
                uncertainty: self.i32(&field("uncertainty"), row),
                scheduled_time: self.i64(&field("scheduled_time"), row),
                ..Default::default()
            })
        };
        const PROPERTIES: [&str; 4] = [
            "assigned_stop_id",
            "stop_headsign",
            "pickup_type",
            "drop_off_type",
        ];
        Some(StopTimeUpdate {
            stop_sequence: self.u32("stop_sequence", row),
            stop_id: self.text("stop_id", row),
            arrival: event("arrival").into(),
            departure: event("departure").into(),
            schedule_relationship: self.enumeration("stop_schedule_relationship", row),
            departure_occupancy_status: self.enumeration("departure_occupancy_status", row),
            stop_time_properties: self
                .any(&PROPERTIES, row)
                .then(|| StopTimeProperties {
                    assigned_stop_id: self.text(PROPERTIES[0], row),
                    stop_headsign: self.text(PROPERTIES[1], row),
                    pickup_type: self.enumeration(PROPERTIES[2], row),
                    drop_off_type: self.enumeration(PROPERTIES[3], row),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        })
    }
}
