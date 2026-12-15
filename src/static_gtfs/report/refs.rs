use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use protobuf::Message;
use serde::{Deserialize, Serialize};

use crate::model::Capture;
use crate::proto::gtfs_realtime::{FeedEntity, FeedMessage, TripDescriptor, TripModifications};

const MAX_REFERENCES_PER_SNAPSHOT: usize = 200_000;
const MAX_MODIFICATION_REFERENCES: usize = 2_000_000;
const MAX_GROUP_BYTES: usize = 8 * 1024 * 1024;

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
    // The scratch primary key stores values in report field order, omitting
    // the same 13 field names from every row. Output still uses named fields.
    pub fn key(&self) -> serde_json::Result<String> {
        serde_json::to_string(&(
            &self.feed_id,
            &self.entity_id,
            self.source,
            &self.trip_id,
            &self.service_date,
            &self.start_time,
            &self.route_id,
            self.relationship,
            &self.modification_id,
            &self.stop_id,
            self.stop_sequence,
            self.stop_lookup,
            self.modified,
        ))
    }

    pub fn from_key(key: &str) -> serde_json::Result<Self> {
        let (
            feed_id,
            entity_id,
            source,
            trip_id,
            service_date,
            start_time,
            route_id,
            relationship,
            modification_id,
            stop_id,
            stop_sequence,
            stop_lookup,
            modified,
        ) = serde_json::from_str(key)?;
        Ok(Self {
            feed_id,
            entity_id,
            source,
            trip_id,
            service_date,
            start_time,
            route_id,
            relationship,
            modification_id,
            stop_id,
            stop_sequence,
            stop_lookup,
            modified,
        })
    }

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

#[derive(Clone, Serialize)]
pub(super) struct Observed {
    pub occurrences: u64,
    pub first_at: i64,
    pub last_at: i64,
    pub first_sequence: i64,
    pub last_sequence: i64,
    pub first_attempt_id: String,
    pub last_attempt_id: String,
}

impl Observed {
    fn new(capture: &Capture, sequence: i64) -> Self {
        Self {
            occurrences: 1,
            first_at: capture.completed_at,
            last_at: capture.completed_at,
            first_sequence: sequence,
            last_sequence: sequence,
            first_attempt_id: capture.attempt_id.clone(),
            last_attempt_id: capture.attempt_id.clone(),
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.occurrences += other.occurrences;
        if (other.first_at, other.first_sequence) < (self.first_at, self.first_sequence) {
            self.first_at = other.first_at;
            self.first_sequence = other.first_sequence;
            self.first_attempt_id.clone_from(&other.first_attempt_id);
        }
        if (other.last_at, other.last_sequence) >= (self.last_at, self.last_sequence) {
            self.last_at = other.last_at;
            self.last_sequence = other.last_sequence;
            self.last_attempt_id.clone_from(&other.last_attempt_id);
        }
    }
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

// Modifications expand selected trips × dates × affected stops. Count that work
// before expanding, even when an identical entity has already been seen.
fn modification_references(change: &TripModifications) -> usize {
    let trips = change
        .selected_trips
        .iter()
        .map(|t| t.trip_ids.len())
        .sum::<usize>();
    let per_trip = 1 + change
        .modifications
        .iter()
        .map(|m| {
            m.replacement_stops.len()
                + usize::from(m.start_stop_selector.is_some())
                + usize::from(m.end_stop_selector.is_some())
        })
        .sum::<usize>();
    trips
        .saturating_mul(change.service_dates.len().max(1))
        .saturating_mul(per_trip)
}

// Use full encoded entities keyed by feed, never just entity IDs. An update to
// any field starts a new group. Flushing early only splits observation totals.
#[derive(Default)]
pub(super) struct Modifications {
    groups: BTreeMap<(String, Vec<u8>), Observed>,
    bytes: usize,
}

impl Modifications {
    pub fn visit(
        &mut self,
        capture: &Capture,
        sequence: i64,
        feed: &FeedMessage,
        mut emit: impl FnMut(Reference, &Observed) -> Result<()>,
    ) -> Result<()> {
        let observed = Observed::new(capture, sequence);
        let mut remaining = MAX_REFERENCES_PER_SNAPSHOT;
        let mut modifications = MAX_MODIFICATION_REFERENCES;
        for entity in &feed.entity {
            let Some(change) = entity.trip_modifications.as_ref() else {
                visit_entity(
                    &capture.feed_id,
                    entity,
                    &observed,
                    &mut remaining,
                    &mut emit,
                )?;
                continue;
            };
            let expanded = modification_references(change);
            ensure!(
                expanded <= modifications,
                "snapshot exceeds trip modification reference limit"
            );
            modifications -= expanded;
            let key = (capture.feed_id.clone(), entity.write_to_bytes()?);
            if let Some(group) = self.groups.get_mut(&key) {
                group.merge(&observed);
                continue;
            }
            self.bytes += key.0.len() + key.1.len() + 256 + 2 * capture.attempt_id.len();
            self.groups.insert(key, observed.clone());
            if self.bytes >= MAX_GROUP_BYTES {
                self.flush(&mut emit)?;
            }
        }
        Ok(())
    }

    pub fn flush(
        &mut self,
        mut emit: impl FnMut(Reference, &Observed) -> Result<()>,
    ) -> Result<()> {
        for ((feed_id, bytes), observed) in std::mem::take(&mut self.groups) {
            let entity = FeedEntity::parse_from_bytes(&bytes)?;
            let mut remaining = MAX_MODIFICATION_REFERENCES;
            visit_entity(&feed_id, &entity, &observed, &mut remaining, &mut emit)?;
        }
        self.bytes = 0;
        Ok(())
    }
}

fn visit_entity(
    feed_id: &str,
    entity: &FeedEntity,
    observed: &Observed,
    remaining: &mut usize,
    emit: &mut impl FnMut(Reference, &Observed) -> Result<()>,
) -> Result<()> {
    let mut record = |source, trip: &Trip<'_>, stop: Option<Stop<'_>>| {
        ensure!(
            *remaining > 0,
            "realtime snapshot exceeds schedule reference limit"
        );
        *remaining -= 1;
        emit(
            Reference {
                feed_id: feed_id.to_owned(),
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
            observed,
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
    Ok(())
}
