use std::collections::{HashMap, hash_map::Entry};

use anyhow::{Context, Result, ensure};
use protobuf::{Enum, EnumOrUnknown, Message};

use crate::{
    model::{Capture, inspect_feed, sha256},
    proto::gtfs_realtime::{
        Alert, FeedEntity, FeedHeader, FeedMessage, TripDescriptor, VehicleDescriptor, trip_update,
    },
};

use super::schema::{Cell, Table, Tables};

#[derive(Clone, Copy)]
pub(super) struct Layout {
    pub(super) sorted: bool,
    pub(super) distinct_states: bool,
    pub(super) separate_stops: bool,
}

impl Layout {
    pub(super) const PRODUCTION: Self = Self {
        sorted: true,
        distinct_states: true,
        separate_stops: true,
    };
}

pub(super) const INPUT_BATCH_ROWS: usize = 32;
pub(super) const INPUT_BATCH_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Input {
    pub(super) sequence: i64,
    pub(super) capture: Capture,
    pub(super) payload: Option<Vec<u8>>,
}

/// Projections need complete messages. Replay-only readers need validated header metadata.
pub(super) trait ReplayFeed: Sized {
    fn decode(payload: &[u8]) -> Result<Self>;
    fn header_and_count(&self) -> (&FeedHeader, u64);
}

impl ReplayFeed for FeedMessage {
    fn decode(payload: &[u8]) -> Result<Self> {
        parse_body(payload)
    }

    fn header_and_count(&self) -> (&FeedHeader, u64) {
        (&self.header, self.entity.len() as u64)
    }
}

pub(super) struct ReplayHeader {
    header: FeedHeader,
    entities: u64,
}

impl ReplayFeed for ReplayHeader {
    fn decode(payload: &[u8]) -> Result<Self> {
        let (header, entities) = inspect_feed(payload, |_| {})?;
        Ok(Self { header, entities })
    }

    fn header_and_count(&self) -> (&FeedHeader, u64) {
        (&self.header, self.entities)
    }
}

impl Input {
    fn parse<M: ReplayFeed>(&self) -> Result<Option<M>> {
        ensure!(
            self.capture.is_valid() == self.payload.is_some(),
            "body availability differs from validation status for {}",
            self.capture.attempt_id
        );
        let Some(payload) = &self.payload else {
            return Ok(None);
        };
        let feed = M::decode(payload)
            .with_context(|| format!("parse valid capture {}", self.capture.attempt_id))?;
        let (header, entity_count) = feed.header_and_count();
        let hash = sha256(payload);
        ensure!(
            self.capture.payload_length == Some(payload.len() as u64)
                && self.capture.payload_sha256.as_deref() == Some(hash.as_str())
                && self.capture.entity_count == Some(entity_count)
                && self.capture.feed_timestamp == header.timestamp
                && self.capture.gtfs_rt_version.as_deref()
                    == header.gtfs_realtime_version.as_deref()
                && self.capture.incrementality == enum_number(header.incrementality),
            "journal metadata differs from body for {}",
            self.capture.attempt_id
        );
        Ok(Some(feed))
    }
}

pub(super) fn parse_body(payload: &[u8]) -> Result<FeedMessage> {
    let message = FeedMessage::parse_from_bytes(payload)?;
    ensure!(message.header.is_some(), "feed has no header");
    Ok(message)
}

fn enum_number<T: Enum>(value: Option<EnumOrUnknown<T>>) -> Option<i32> {
    value.map(|value| value.value())
}

struct State<'a> {
    id: u64,
    sequence: i64,
    scheduled_at: i64,
    entity: &'a FeedEntity,
}

impl State<'_> {
    fn trip(&self) -> Option<&TripDescriptor> {
        self.entity
            .vehicle
            .as_ref()
            .and_then(|vehicle| vehicle.trip.as_ref())
            .or_else(|| {
                self.entity
                    .trip_update
                    .as_ref()
                    .and_then(|update| update.trip.as_ref())
            })
    }

    fn vehicle_id(&self) -> Option<&str> {
        self.entity
            .vehicle
            .as_ref()
            .and_then(|vehicle| vehicle.vehicle.as_ref())
            .and_then(|vehicle| vehicle.id.as_deref())
    }

    fn sort_key(&self) -> (Option<&str>, TripKey<'_>, &str, i64, u64) {
        (
            self.vehicle_id(),
            trip_key(self.trip()),
            self.entity.id(),
            self.scheduled_at,
            self.id,
        )
    }
}

type TripKey<'a> = (Option<&'a str>, Option<&'a str>, Option<&'a str>);

fn trip_key(trip: Option<&TripDescriptor>) -> TripKey<'_> {
    (
        trip.and_then(|trip| trip.trip_id.as_deref()),
        trip.and_then(|trip| trip.start_date.as_deref()),
        trip.and_then(|trip| trip.start_time.as_deref()),
    )
}

pub(super) fn write_inputs(
    tables: &mut Tables,
    inputs: &[Input],
    next_state: &mut u64,
    layout: Layout,
) -> Result<()> {
    let Some(first) = inputs.first() else {
        return Ok(());
    };
    let parsed = inputs
        .iter()
        .map(Input::parse::<FeedMessage>)
        .collect::<Result<Vec<_>>>()?;
    let mut bodies = HashMap::<&[u8], i64>::new();
    let mut distinct = HashMap::<Vec<u8>, State<'_>>::new();
    let mut states = Vec::new();

    for (input, feed) in inputs.iter().zip(&parsed) {
        write_replay_capture(
            tables,
            input,
            first.sequence,
            &mut bodies,
            feed.as_ref().map(|f| &*f.header),
        )?;

        let Some(feed) = feed else {
            continue;
        };
        for (ordinal, entity) in feed.entity.iter().enumerate() {
            let proto = entity.write_to_bytes()?;
            let state = State {
                id: *next_state,
                sequence: input.sequence,
                scheduled_at: input.capture.scheduled_at,
                entity,
            };
            let state_id = if layout.distinct_states {
                if let Some(previous) = distinct.get(&proto) {
                    previous.id
                } else {
                    write_state(tables, &state, &proto)?;
                    *next_state += 1;
                    distinct.insert(proto, state);
                    *next_state - 1
                }
            } else {
                write_state(tables, &state, &proto)?;
                *next_state += 1;
                states.push(state);
                *next_state - 1
            };
            tables.push(
                Table::Membership,
                [
                    input.sequence.into(),
                    u32::try_from(ordinal)?.into(),
                    state_id.into(),
                    entity.id().into(),
                ],
            )?;
        }
    }

    if layout.distinct_states {
        states.extend(distinct.into_values());
    }
    if layout.sorted {
        states.sort_unstable_by(|a, b| a.sort_key().cmp(&b.sort_key()));
    }
    let mut stops = Vec::new();
    for state in &states {
        write_vehicle(tables, state)?;
        write_trip(tables, state, layout, &mut stops)?;
        write_alert(tables, state)?;
    }
    if layout.sorted {
        stops.sort_unstable_by(|a, b| a.sort_key().cmp(&b.sort_key()));
    }
    for row in stops {
        write_stop(tables, row)?;
    }
    Ok(())
}

pub(super) fn write_replay_inputs(tables: &mut Tables, inputs: &[Input]) -> Result<()> {
    let Some(first) = inputs.first() else {
        return Ok(());
    };
    let mut bodies = HashMap::new();
    for input in inputs {
        let feed = input.parse::<ReplayHeader>()?;
        write_replay_capture(
            tables,
            input,
            first.sequence,
            &mut bodies,
            feed.as_ref().map(|f| &f.header),
        )?;
    }
    Ok(())
}

fn write_replay_capture<'a>(
    tables: &mut Tables,
    input: &'a Input,
    batch_id: i64,
    bodies: &mut HashMap<&'a [u8], i64>,
    header: Option<&FeedHeader>,
) -> Result<()> {
    let body_id = if let Some(payload) = input.payload.as_deref() {
        let id = match bodies.entry(payload) {
            Entry::Occupied(existing) => *existing.get(),
            Entry::Vacant(entry) => {
                tables.push(Table::Bodies, [input.sequence.into(), payload.into()])?;
                *entry.insert(input.sequence)
            }
        };
        Some(id)
    } else {
        None
    };
    let c = &input.capture;
    tables.push(
        Table::Captures,
        [
            input.sequence.into(),
            batch_id.into(),
            c.attempt_id.as_str().into(),
            c.agency_id.as_str().into(),
            c.feed_id.as_str().into(),
            c.config_version.as_str().into(),
            c.scheduled_at.into(),
            c.started_at.into(),
            c.completed_at.into(),
            c.outcome.as_str().into(),
            c.http_status.into(),
            c.error_category.as_deref().into(),
            c.validation_status.as_str().into(),
            c.feed_timestamp.into(),
            c.gtfs_rt_version.as_deref().into(),
            c.incrementality.into(),
            header.and_then(|h| h.feed_version.as_deref()).into(),
            c.etag.as_deref().into(),
            c.last_modified.as_deref().into(),
            c.content_type.as_deref().into(),
            c.content_encoding.as_deref().into(),
            c.payload_length.into(),
            c.payload_sha256.as_deref().into(),
            c.entity_count.into(),
            c.collector_version.as_str().into(),
            c.schema_version.into(),
            body_id.into(),
        ],
    )
}

fn write_state(tables: &mut Tables, state: &State<'_>, proto: &[u8]) -> Result<()> {
    tables.push(
        Table::States,
        [
            state.id.into(),
            state.sequence.into(),
            state.entity.id().into(),
            state.entity.is_deleted.into(),
            proto.into(),
        ],
    )
}

fn vehicle_fields(vehicle: Option<&VehicleDescriptor>) -> [Cell<'_>; 4] {
    [
        vehicle.and_then(|v| v.id.as_deref()).into(),
        vehicle.and_then(|v| v.label.as_deref()).into(),
        vehicle.and_then(|v| v.license_plate.as_deref()).into(),
        vehicle
            .and_then(|v| enum_number(v.wheelchair_accessible))
            .into(),
    ]
}

fn trip_fields(trip: Option<&TripDescriptor>) -> [Cell<'_>; 6] {
    [
        trip.and_then(|t| t.trip_id.as_deref()).into(),
        trip.and_then(|t| t.route_id.as_deref()).into(),
        trip.and_then(|t| t.direction_id).into(),
        trip.and_then(|t| t.start_date.as_deref()).into(),
        trip.and_then(|t| t.start_time.as_deref()).into(),
        trip.and_then(|t| enum_number(t.schedule_relationship))
            .into(),
    ]
}

fn write_vehicle(tables: &mut Tables, state: &State<'_>) -> Result<()> {
    let Some(vehicle) = state.entity.vehicle.as_ref() else {
        return Ok(());
    };
    let pos = vehicle.position.as_ref();
    tables.push(
        Table::Vehicles,
        [
            state.id.into(),
            state.scheduled_at.into(),
            state.entity.id().into(),
        ]
        .into_iter()
        .chain(vehicle_fields(vehicle.vehicle.as_ref()))
        .chain(trip_fields(vehicle.trip.as_ref()))
        .chain([
            vehicle.timestamp.into(),
            pos.and_then(|p| p.latitude).into(),
            pos.and_then(|p| p.longitude).into(),
            pos.and_then(|p| p.bearing).into(),
            pos.and_then(|p| p.odometer).into(),
            pos.and_then(|p| p.speed).into(),
            vehicle.current_stop_sequence.into(),
            vehicle.stop_id.as_deref().into(),
            enum_number(vehicle.current_status).into(),
            enum_number(vehicle.congestion_level).into(),
            enum_number(vehicle.occupancy_status).into(),
            vehicle.occupancy_percentage.into(),
        ]),
    )?;
    for (ordinal, carriage) in vehicle.multi_carriage_details.iter().enumerate() {
        tables.push(
            Table::Carriages,
            [
                state.id.into(),
                u32::try_from(ordinal)?.into(),
                carriage.id.as_deref().into(),
                carriage.label.as_deref().into(),
                enum_number(carriage.occupancy_status).into(),
                carriage.occupancy_percentage.into(),
                carriage.carriage_sequence.into(),
            ],
        )?;
    }
    Ok(())
}

struct StopRow<'a> {
    state_id: u64,
    ordinal: u32,
    scheduled_at: i64,
    trip: Option<&'a TripDescriptor>,
    stop: &'a trip_update::StopTimeUpdate,
}

impl StopRow<'_> {
    fn sort_key(&self) -> (TripKey<'_>, Option<u32>, Option<&str>, i64, u64, u32) {
        (
            trip_key(self.trip),
            self.stop.stop_sequence,
            self.stop.stop_id.as_deref(),
            self.scheduled_at,
            self.state_id,
            self.ordinal,
        )
    }
}

fn write_trip<'a>(
    tables: &mut Tables,
    state: &State<'a>,
    layout: Layout,
    stops: &mut Vec<StopRow<'a>>,
) -> Result<()> {
    let Some(trip) = state.entity.trip_update.as_ref() else {
        return Ok(());
    };
    let properties = trip.trip_properties.as_ref();
    let mut framed = None;
    if !layout.separate_stops {
        let mut bytes = Vec::new();
        for stop in &trip.stop_time_update {
            stop.write_length_delimited_to_vec(&mut bytes)?;
        }
        framed = Some(bytes);
    }
    tables.push(
        Table::Trips,
        [
            state.id.into(),
            state.scheduled_at.into(),
            state.entity.id().into(),
        ]
        .into_iter()
        .chain(vehicle_fields(trip.vehicle.as_ref()))
        .chain(trip_fields(trip.trip.as_ref()))
        .chain([
            trip.timestamp.into(),
            trip.delay.into(),
            properties.and_then(|p| p.trip_id.as_deref()).into(),
            properties.and_then(|p| p.start_date.as_deref()).into(),
            properties.and_then(|p| p.start_time.as_deref()).into(),
            properties.and_then(|p| p.shape_id.as_deref()).into(),
            properties.and_then(|p| p.trip_headsign.as_deref()).into(),
            properties.and_then(|p| p.trip_short_name.as_deref()).into(),
            u32::try_from(trip.stop_time_update.len())?.into(),
            framed.as_deref().into(),
        ]),
    )?;
    if layout.separate_stops {
        for (ordinal, stop) in trip.stop_time_update.iter().enumerate() {
            stops.push(StopRow {
                state_id: state.id,
                ordinal: u32::try_from(ordinal)?,
                scheduled_at: state.scheduled_at,
                trip: trip.trip.as_ref(),
                stop,
            });
        }
    }
    Ok(())
}

fn event_fields(event: Option<&trip_update::StopTimeEvent>) -> [Cell<'_>; 4] {
    [
        event.and_then(|e| e.delay).into(),
        event.and_then(|e| e.time).into(),
        event.and_then(|e| e.uncertainty).into(),
        event.and_then(|e| e.scheduled_time).into(),
    ]
}

fn write_stop(tables: &mut Tables, row: StopRow<'_>) -> Result<()> {
    let (trip_id, start_date, start_time) = trip_key(row.trip);
    tables.push(
        Table::Stops,
        [
            row.state_id.into(),
            row.ordinal.into(),
            row.scheduled_at.into(),
            trip_id.into(),
            start_date.into(),
            start_time.into(),
            row.stop.stop_sequence.into(),
            row.stop.stop_id.as_deref().into(),
            enum_number(row.stop.schedule_relationship).into(),
            enum_number(row.stop.departure_occupancy_status).into(),
        ]
        .into_iter()
        .chain(event_fields(row.stop.arrival.as_ref()))
        .chain(event_fields(row.stop.departure.as_ref())),
    )
}

fn write_alert(tables: &mut Tables, state: &State<'_>) -> Result<()> {
    let Some(alert) = state.entity.alert.as_ref() else {
        return Ok(());
    };
    tables.push(
        Table::Alerts,
        [
            state.id.into(),
            state.scheduled_at.into(),
            state.entity.id().into(),
            enum_number(alert.cause).into(),
            enum_number(alert.effect).into(),
            enum_number(alert.severity_level).into(),
        ],
    )?;
    let Alert {
        active_period,
        communication_period,
        impact_period,
        ..
    } = alert;
    for (kind, periods) in [
        ("active_period", active_period),
        ("communication_period", communication_period),
        ("impact_period", impact_period),
    ] {
        for (ordinal, period) in periods.iter().enumerate() {
            tables.push(
                Table::AlertPeriods,
                [
                    state.id.into(),
                    kind.into(),
                    u32::try_from(ordinal)?.into(),
                    period.start.into(),
                    period.end.into(),
                ],
            )?;
        }
    }
    for (ordinal, selector) in alert.informed_entity.iter().enumerate() {
        tables.push(
            Table::AlertSelectors,
            [
                state.id.into(),
                u32::try_from(ordinal)?.into(),
                selector.agency_id.as_deref().into(),
                selector.route_id.as_deref().into(),
                selector.route_type.into(),
                selector.direction_id.into(),
                selector.stop_id.as_deref().into(),
            ]
            .into_iter()
            .chain(trip_fields(selector.trip.as_ref())),
        )?;
    }
    for (kind, translation) in [
        ("url", &alert.url),
        ("header_text", &alert.header_text),
        ("description_text", &alert.description_text),
        ("tts_header_text", &alert.tts_header_text),
        ("tts_description_text", &alert.tts_description_text),
        ("image_alternative_text", &alert.image_alternative_text),
        ("cause_detail", &alert.cause_detail),
        ("effect_detail", &alert.effect_detail),
    ] {
        if let Some(translation) = translation.as_ref() {
            for (ordinal, text) in translation.translation.iter().enumerate() {
                tables.push(
                    Table::AlertTranslations,
                    [
                        state.id.into(),
                        kind.into(),
                        u32::try_from(ordinal)?.into(),
                        text.language.as_deref().into(),
                        text.text().into(),
                    ],
                )?;
            }
        }
    }
    if let Some(image) = alert.image.as_ref() {
        for (ordinal, image) in image.localized_image.iter().enumerate() {
            tables.push(
                Table::AlertImages,
                [
                    state.id.into(),
                    u32::try_from(ordinal)?.into(),
                    image.language.as_deref().into(),
                    image.url().into(),
                    image.media_type().into(),
                ],
            )?;
        }
    }
    Ok(())
}
