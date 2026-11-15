use anyhow::{Result, ensure};
use protobuf::Message;
use serde::{Deserialize, Serialize};

use crate::model::Capture;
use crate::proto::gtfs_realtime::{FeedMessage, TripDescriptor};

const MAX_REFERENCES_PER_SNAPSHOT: usize = 200_000;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Source {
    TripUpdate,
    TripUpdateStop,
    AssignedStop,
    DuplicatedTrip,
    VehicleTrip,
    VehicleStop,
    AlertTrip,
    AlertStop,
    TripModification,
    ModificationStartStop,
    ModificationEndStop,
    ReplacementStop,
    RealtimeStop,
}

impl Source {
    fn realtime_change(self) -> bool {
        matches!(
            self,
            Self::AssignedStop
                | Self::DuplicatedTrip
                | Self::TripModification
                | Self::ModificationStartStop
                | Self::ModificationEndStop
                | Self::ReplacementStop
                | Self::RealtimeStop
        )
    }
}

#[derive(Clone, Copy, Debug, Ord, PartialOrd, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    MissingIdentity,
    NoStaticVersions,
    TripUnresolved,
    StopUnresolved,
    CalendarUncertain,
    Ambiguous,
    LaterRetrievedCandidate,
    RealtimeChange,
    Compatible,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Reference {
    pub feed_id: String,
    pub entity_id: String,
    pub source: Source,
    pub trip_id: Option<String>,
    pub service_date: Option<String>,
    pub start_time: Option<String>,
    pub route_id: Option<String>,
    pub relationship: Option<i32>,
    pub modification_id: Option<String>,
    pub stop_id: Option<String>,
    pub stop_sequence: Option<u32>,
    pub stop_lookup: Option<StopLookup>,
    pub modified: bool,
}

impl Reference {
    pub fn realtime_change(&self) -> bool {
        self.source.realtime_change()
            || self.modified
            || self
                .relationship
                .is_some_and(|relationship| !matches!(relationship, 0 | 3 | 7))
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum StopLookup {
    TripStops,
    Assignment,
    StaticStop,
}

#[derive(Serialize)]
pub(super) struct Observed {
    pub occurrences: u64,
    pub first_at: i64,
    pub last_at: i64,
    pub first_sequence: i64,
    pub last_sequence: i64,
    pub first_attempt_id: String,
    pub last_attempt_id: String,
}

pub(super) struct Observation<'a> {
    pub at: i64,
    pub sequence: i64,
    pub attempt_id: &'a str,
}

#[derive(Default)]
struct Trip<'a> {
    id: Option<&'a str>,
    date: Option<&'a str>,
    time: Option<&'a str>,
    route: Option<&'a str>,
    relationship: Option<i32>,
    modification_id: Option<&'a str>,
    modified: bool,
}

impl<'a> From<Option<&'a TripDescriptor>> for Trip<'a> {
    fn from(value: Option<&'a TripDescriptor>) -> Self {
        let Some(trip) = value else {
            return Self::default();
        };
        let relationship = trip.schedule_relationship.map(|item| item.value());
        if let Some(modified) = trip.modified_trip.as_ref() {
            return Self {
                id: modified.affected_trip_id.as_deref(),
                date: modified.start_date.as_deref(),
                time: modified.start_time.as_deref(),
                relationship,
                modification_id: modified.modifications_id.as_deref(),
                modified: true,
                ..Self::default()
            };
        }
        Self {
            id: trip.trip_id.as_deref(),
            date: trip.start_date.as_deref(),
            time: trip.start_time.as_deref(),
            route: trip.route_id.as_deref(),
            relationship,
            ..Self::default()
        }
    }
}

struct Stop<'a> {
    id: Option<&'a str>,
    sequence: Option<u32>,
    lookup: StopLookup,
}

impl<'a> Stop<'a> {
    fn trip(id: Option<&'a str>, sequence: Option<u32>) -> Self {
        Self {
            id,
            sequence,
            lookup: StopLookup::TripStops,
        }
    }

    fn static_stop(id: Option<&'a str>) -> Self {
        Self {
            id,
            sequence: None,
            lookup: StopLookup::StaticStop,
        }
    }
}

pub(super) fn visit(
    capture: &Capture,
    sequence: i64,
    body: &[u8],
    mut emit: impl FnMut(Reference, &Observation<'_>) -> Result<()>,
) -> Result<()> {
    let feed = FeedMessage::parse_from_bytes(body)?;
    let observation = Observation {
        at: capture.completed_at,
        sequence,
        attempt_id: &capture.attempt_id,
    };
    let mut references = 0;
    for entity in feed.entity {
        let mut record = |source, trip: &Trip<'_>, stop: Option<Stop<'_>>| {
            references += 1;
            ensure!(
                references <= MAX_REFERENCES_PER_SNAPSHOT,
                "realtime snapshot exceeds schedule reference limit"
            );
            emit(
                Reference {
                    feed_id: capture.feed_id.clone(),
                    entity_id: entity.id().to_owned(),
                    source,
                    trip_id: trip.id.map(str::to_owned),
                    service_date: trip.date.map(str::to_owned),
                    start_time: trip.time.map(str::to_owned),
                    route_id: trip.route.map(str::to_owned),
                    relationship: trip.relationship,
                    modification_id: trip.modification_id.map(str::to_owned),
                    modified: trip.modified,
                    stop_id: stop.as_ref().and_then(|stop| stop.id).map(str::to_owned),
                    stop_sequence: stop.as_ref().and_then(|stop| stop.sequence),
                    stop_lookup: stop.map(|stop| stop.lookup),
                },
                &observation,
            )
        };

        if let Some(update) = entity.trip_update.as_ref() {
            let mut trip = Trip::from(update.trip.as_ref());
            trip.modified |= update
                .trip_properties
                .as_ref()
                .is_some_and(|properties| properties.shape_id.is_some());
            record(Source::TripUpdate, &trip, None)?;
            for stop in &update.stop_time_update {
                let assigned = stop
                    .stop_time_properties
                    .as_ref()
                    .and_then(|properties| properties.assigned_stop_id.as_deref());
                let lookup = if assigned.is_some() && assigned == stop.stop_id.as_deref() {
                    StopLookup::Assignment
                } else {
                    StopLookup::TripStops
                };
                record(
                    Source::TripUpdateStop,
                    &trip,
                    Some(Stop {
                        id: stop.stop_id.as_deref(),
                        sequence: stop.stop_sequence,
                        lookup,
                    }),
                )?;
                if let Some(assigned) = assigned {
                    record(
                        Source::AssignedStop,
                        &trip,
                        Some(Stop {
                            id: Some(assigned),
                            sequence: stop.stop_sequence,
                            lookup: StopLookup::Assignment,
                        }),
                    )?;
                }
            }
            if let Some(properties) = update.trip_properties.as_ref()
                && (properties.trip_id.is_some() || properties.start_date.is_some())
            {
                record(
                    Source::DuplicatedTrip,
                    &Trip {
                        id: properties.trip_id.as_deref(),
                        date: properties.start_date.as_deref(),
                        time: properties.start_time.as_deref(),
                        relationship: trip.relationship,
                        ..Trip::default()
                    },
                    None,
                )?;
            }
        }

        if let Some(vehicle) = entity.vehicle.as_ref() {
            let trip = Trip::from(vehicle.trip.as_ref());
            if vehicle.trip.is_some() {
                record(Source::VehicleTrip, &trip, None)?;
            }
            if vehicle.stop_id.is_some() || vehicle.current_stop_sequence.is_some() {
                record(
                    Source::VehicleStop,
                    &trip,
                    Some(Stop::trip(
                        vehicle.stop_id.as_deref(),
                        vehicle.current_stop_sequence,
                    )),
                )?;
            }
        }

        if let Some(alert) = entity.alert.as_ref() {
            for entity in &alert.informed_entity {
                let trip = Trip::from(entity.trip.as_ref());
                if entity.trip.is_some() {
                    record(Source::AlertTrip, &trip, None)?;
                }
                if entity.stop_id.is_some() {
                    record(
                        Source::AlertStop,
                        &trip,
                        Some(Stop::trip(entity.stop_id.as_deref(), None)),
                    )?;
                }
            }
        }

        if let Some(change) = entity.trip_modifications.as_ref() {
            for selected in &change.selected_trips {
                for trip_id in &selected.trip_ids {
                    let absent = change.service_dates.is_empty().then_some(None);
                    let dates = change
                        .service_dates
                        .iter()
                        .map(|date| Some(date.as_str()))
                        .chain(absent);
                    for date in dates {
                        let time = match change.start_times.as_slice() {
                            [time] => Some(time.as_str()),
                            _ => None,
                        };
                        let trip = Trip {
                            id: Some(trip_id),
                            date,
                            time,
                            modification_id: Some(entity.id()),
                            modified: true,
                            ..Trip::default()
                        };
                        record(Source::TripModification, &trip, None)?;
                        for modification in &change.modifications {
                            for (source, selector) in [
                                (
                                    Source::ModificationStartStop,
                                    modification.start_stop_selector.as_ref(),
                                ),
                                (
                                    Source::ModificationEndStop,
                                    modification.end_stop_selector.as_ref(),
                                ),
                            ] {
                                if let Some(selector) = selector {
                                    record(
                                        source,
                                        &trip,
                                        Some(Stop::trip(
                                            selector.stop_id.as_deref(),
                                            selector.stop_sequence,
                                        )),
                                    )?;
                                }
                            }
                            for stop in &modification.replacement_stops {
                                record(
                                    Source::ReplacementStop,
                                    &trip,
                                    Some(Stop::static_stop(stop.stop_id.as_deref())),
                                )?;
                            }
                        }
                    }
                }
            }
        }

        if let Some(stop) = entity.stop.as_ref() {
            record(
                Source::RealtimeStop,
                &Trip::default(),
                Some(Stop::static_stop(stop.stop_id.as_deref())),
            )?;
        }
    }
    Ok(())
}
