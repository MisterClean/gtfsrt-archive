//! Reduced trip updates: a compact replacement for the per-poll `trip_updates` table.
//!
//! The full table repeats every upcoming stop's prediction in every poll. For one
//! trip update feed and one UTC fetch day, this module keeps instead:
//!
//! - `trip_update_polls`: one row per successful poll, with the feed header.
//! - `trip_update_states`: one row per run of unchanged trip-level state.
//! - `trip_update_stop_outcomes`: one row per trip and stop, with the first and
//!   last prediction, skip flags and counts.
//! - `trip_update_snapshots`: every stop prediction from the first poll in each
//!   five-minute UTC window.
//!
//! Values come from the same projection as `trip_updates`, so identifiers and
//! enum codes match the full table and the other compatible tables. See
//! `docs/reduced-trip-updates.md` for the column reference.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};

use crate::archive::DiskReserve;
use crate::proto::gtfs_realtime::FeedMessage;

use super::rows;
use super::schema::Table;
use super::writer::{Cell, Writer};

/// Identifies the reduced output format in generation fingerprints and export
/// job signatures. Change it whenever reduced bytes can change for the same input.
pub(crate) const FORMAT_ID: &str =
    "gtfsrt-archive/compat/v1/reduced-trip-updates-v1/snapshots-5min";

const SNAPSHOT_MICROS: i64 = 5 * 60 * 1_000_000;
/// A trip state run survives one missed poll; two or more in a row start a new run.
const MAX_POLL_STEP: u32 = 2;
const SKIPPED: i32 = 1;
const NO_DATA: i32 = 2;

// Positions in the `trip_updates` payload emitted by `rows::trip_update`.
// `payload_positions_match_the_trip_updates_schema` checks them by name.
const TRIP_ID: usize = 0;
const IDENTITY: [usize; 5] = [0, 1, 2, 3, 4];
const TRIP_TIMESTAMP: usize = 8;
const STATE: [usize; 16] = [5, 6, 7, 19, 9, 37, 33, 34, 35, 36, 27, 28, 29, 30, 31, 32];
const STOP_SEQUENCE: usize = 10;
const STOP_ID: usize = 11;
const ARRIVAL_DELAY: usize = 12;
const ARRIVAL_TIME: usize = 13;
const ARRIVAL_UNCERTAINTY: usize = 14;
const DEPARTURE_DELAY: usize = 15;
const DEPARTURE_TIME: usize = 16;
const DEPARTURE_UNCERTAINTY: usize = 17;
const STOP_RELATIONSHIP: usize = 18;
const ARRIVAL_SCHEDULED: usize = 20;
const DEPARTURE_SCHEDULED: usize = 21;
const OCCUPANCY: usize = 22;
const ASSIGNED_STOP: usize = 23;
const HEADSIGN: usize = 24;
const PICKUP: usize = 25;
const DROP_OFF: usize = 26;
/// Snapshot rows copy these payload positions verbatim after the stop identity.
const SNAPSHOT_VALUES: [usize; 14] = [13, 12, 14, 16, 15, 17, 18, 20, 21, 22, 23, 24, 25, 26];

// Stop accumulators hold one day of stops for a whole feed (about a million for
// the largest feeds), so they use sentinels instead of `Option` to stay small.
// A published delay of i32::MIN seconds or a time of i64::MIN is not meaningful.
const NONE_I32: i32 = i32::MIN;
const NONE_I64: i64 = i64::MIN;
const NONE_U32: u32 = u32::MAX;

/// An owned copy of a projected cell, used for trip identity and state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Value {
    Null,
    Bool(bool),
    I32(i32),
    U32(u32),
    I64(i64),
    U64(u64),
    Text(Box<str>),
}

impl Value {
    fn new(cell: Cell<'_>) -> Result<Self> {
        Ok(match cell {
            Cell::Null => Self::Null,
            Cell::Text(text) => Self::Text(text.into()),
            Cell::Bool(value) => Self::Bool(value),
            Cell::I32(value) => Self::I32(value),
            Cell::U32(value) => Self::U32(value),
            Cell::I64(value) => Self::I64(value),
            Cell::U64(value) => Self::U64(value),
            Cell::F32(_) | Cell::F64(_) => bail!("trip identity and state have no float columns"),
        })
    }

    fn matches(&self, cell: Cell<'_>) -> bool {
        match (self, cell) {
            (Self::Null, Cell::Null) => true,
            (Self::Text(a), Cell::Text(b)) => **a == *b,
            (Self::Bool(a), Cell::Bool(b)) => *a == b,
            (Self::I32(a), Cell::I32(b)) => *a == b,
            (Self::U32(a), Cell::U32(b)) => *a == b,
            (Self::I64(a), Cell::I64(b)) => *a == b,
            (Self::U64(a), Cell::U64(b)) => *a == b,
            _ => false,
        }
    }

    fn cell(&self) -> Cell<'_> {
        match self {
            Self::Null => Cell::Null,
            Self::Text(text) => Cell::Text(text),
            Self::Bool(value) => Cell::Bool(*value),
            Self::I32(value) => Cell::I32(*value),
            Self::U32(value) => Cell::U32(*value),
            Self::I64(value) => Cell::I64(*value),
            Self::U64(value) => Cell::U64(*value),
        }
    }
}

/// A trip instance. `entity` is kept only when the trip has no `trip_id`, so
/// that trips described by route and start time alone do not merge.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct TripKey {
    identity: [Value; 5],
    entity: Option<Box<str>>,
}

impl TripKey {
    fn new(cells: &[Cell<'_>], entity_id: &str) -> Result<Self> {
        let mut identity = [const { Value::Null }; 5];
        for (value, position) in identity.iter_mut().zip(IDENTITY) {
            *value = Value::new(cells[position])?;
        }
        Ok(Self {
            identity,
            entity: entity_fallback(cells, entity_id).map(Into::into),
        })
    }

    fn cells(&self) -> impl Iterator<Item = Cell<'_>> + Clone {
        self.identity
            .iter()
            .map(Value::cell)
            .chain([self.entity.as_deref().into()])
    }
}

fn entity_fallback<'a>(cells: &[Cell<'_>], entity_id: &'a str) -> Option<&'a str> {
    match cells[TRIP_ID] {
        Cell::Text(trip_id) if !trip_id.is_empty() => None,
        _ => Some(entity_id),
    }
}

struct Poll {
    fetch: i64,
    feed_timestamp: Option<u64>,
    feed_version: Option<Box<str>>,
    incrementality: Option<i32>,
    entities: u32,
    trips: u32,
    stops: u32,
    snapshot: bool,
}

struct Run {
    state: Box<[Value]>,
    first_poll: u32,
    last_poll: u32,
    polls: u32,
    last_trip_timestamp: Option<u64>,
    last_stops: u32,
}

impl Run {
    fn new(cells: &[Cell<'_>], poll: u32) -> Result<Self> {
        Ok(Self {
            state: STATE
                .iter()
                .map(|&position| Value::new(cells[position]))
                .collect::<Result<_>>()?,
            first_poll: poll,
            last_poll: poll,
            polls: 1,
            last_trip_timestamp: None,
            last_stops: 0,
        })
    }

    fn continues(&self, cells: &[Cell<'_>], poll: u32) -> bool {
        poll - self.last_poll <= MAX_POLL_STEP
            && self
                .state
                .iter()
                .zip(STATE)
                .all(|(value, position)| value.matches(cells[position]))
    }
}

/// The latest values of rarely populated stop fields, stored apart from
/// [`Stop`] so that feeds without them pay nothing.
#[derive(Default)]
struct Extras {
    arrival_scheduled: Option<i64>,
    departure_scheduled: Option<i64>,
    occupancy: Option<i32>,
    assigned_stop: Option<u32>,
    headsign: Option<u32>,
    pickup: Option<i32>,
    drop_off: Option<i32>,
}

/// One event's prediction: time and delay, plus uncertainty for the last one.
#[derive(Clone, Copy)]
struct Event {
    time: i64,
    delay: i32,
    uncertainty: i32,
}

impl Event {
    const NONE: Self = Self {
        time: NONE_I64,
        delay: NONE_I32,
        uncertainty: NONE_I32,
    };

    /// An event counts as a prediction when it has a time or a delay.
    fn read(cells: &[Cell<'_>], time: usize, delay: usize, uncertainty: usize) -> Option<Self> {
        let event = Self {
            time: int64(cells[time]),
            delay: int32(cells[delay]),
            uncertainty: int32(cells[uncertainty]),
        };
        event.present().then_some(event)
    }

    fn present(self) -> bool {
        self.time != NONE_I64 || self.delay != NONE_I32
    }

    fn differs(self, other: Self) -> bool {
        self.time != other.time || self.delay != other.delay
    }
}

struct Stop {
    sequence: u32,
    stop_id: u32,
    first_poll: u32,
    last_poll: u32,
    polls: u32,
    revisions: u32,
    first_skipped_poll: u32,
    relationship: i32,
    first_arrival: Event,
    first_departure: Event,
    last_arrival: Event,
    last_departure: Event,
    ever_skipped: bool,
    ever_no_data: bool,
}

impl Stop {
    fn new(sequence: u32, stop_id: u32, poll: u32) -> Self {
        Self {
            sequence,
            stop_id,
            first_poll: poll,
            last_poll: poll,
            polls: 0,
            revisions: 0,
            first_skipped_poll: NONE_U32,
            relationship: NONE_I32,
            first_arrival: Event::NONE,
            first_departure: Event::NONE,
            last_arrival: Event::NONE,
            last_departure: Event::NONE,
            ever_skipped: false,
            ever_no_data: false,
        }
    }

    fn observe(&mut self, cells: &[Cell<'_>], poll: u32) {
        if self.polls == 0 || self.last_poll != poll {
            self.polls += 1;
        }
        self.last_poll = poll;
        let arrival = Event::read(cells, ARRIVAL_TIME, ARRIVAL_DELAY, ARRIVAL_UNCERTAINTY);
        let departure = Event::read(
            cells,
            DEPARTURE_TIME,
            DEPARTURE_DELAY,
            DEPARTURE_UNCERTAINTY,
        );
        let mut revised = false;
        for (event, first, last) in [
            (arrival, &mut self.first_arrival, &mut self.last_arrival),
            (
                departure,
                &mut self.first_departure,
                &mut self.last_departure,
            ),
        ] {
            let Some(event) = event else { continue };
            if !first.present() {
                *first = event;
            } else if event.differs(*last) {
                revised = true;
            }
            *last = event;
        }
        self.revisions += u32::from(revised);
        let relationship = int32(cells[STOP_RELATIONSHIP]);
        if relationship != NONE_I32 {
            self.relationship = relationship;
        }
        if relationship == SKIPPED {
            self.ever_skipped = true;
            self.first_skipped_poll = self.first_skipped_poll.min(poll);
        }
        self.ever_no_data |= relationship == NO_DATA;
    }
}

#[derive(Default)]
struct Trip {
    run: Option<Run>,
    stops: Vec<Stop>,
    cursor: usize,
}

impl Trip {
    /// Feeds list a trip's stops in the same order every poll, so the search
    /// resumes after the previous match.
    fn find(&mut self, sequence: u32, stop_id: u32) -> Option<usize> {
        let count = self.stops.len();
        let found = (0..count)
            .map(|offset| (self.cursor + offset) % count)
            .find(|&index| {
                let stop = &self.stops[index];
                stop.sequence == sequence && stop.stop_id == stop_id
            })?;
        self.cursor = found + 1;
        Some(found)
    }
}

#[derive(Default)]
struct Interner {
    ids: HashMap<Box<str>, u32>,
    names: Vec<Box<str>>,
}

impl Interner {
    fn id(&mut self, text: &str) -> Result<u32> {
        if let Some(&id) = self.ids.get(text) {
            return Ok(id);
        }
        let id = u32::try_from(self.names.len())
            .ok()
            .filter(|id| *id != NONE_U32)
            .context("too many distinct stop identifiers")?;
        self.names.push(text.into());
        self.ids.insert(text.into(), id);
        Ok(id)
    }

    fn name(&self, id: u32) -> Option<&str> {
        (id != NONE_U32).then(|| &*self.names[id as usize])
    }
}

/// Builds the reduced tables for one trip update feed and one UTC fetch day.
/// Push successful polls in capture order, then close.
pub(super) struct Reducer {
    polls: Vec<Poll>,
    trips: Vec<Trip>,
    index: HashMap<TripKey, u32>,
    closed_runs: Vec<(u32, Run)>,
    strings: Interner,
    extras: HashMap<(u32, u32), Extras>,
    snapshots: Writer,
    last_bucket: Option<i64>,
    reserve: Option<Arc<DiskReserve>>,
}

impl Reducer {
    /// `snapshots` is the staged path of the snapshot table, which is
    /// written while polls arrive. The other tables are written on close.
    pub(super) fn new(snapshots: &Path, reserve: Option<&Arc<DiskReserve>>) -> Result<Self> {
        Ok(Self {
            polls: Vec::new(),
            trips: Vec::new(),
            index: HashMap::new(),
            closed_runs: Vec::new(),
            strings: Interner::default(),
            extras: HashMap::new(),
            snapshots: Writer::new(snapshots, Table::TripUpdateSnapshots.schema(), reserve)?,
            last_bucket: None,
            reserve: reserve.cloned(),
        })
    }

    /// Adds one successful poll fetched at `fetch` (UTC microseconds).
    pub(super) fn push(&mut self, fetch: i64, message: &FeedMessage) -> Result<()> {
        let poll = u32::try_from(self.polls.len()).context("too many polls in one day")?;
        let bucket = fetch.div_euclid(SNAPSHOT_MICROS);
        let snapshot = self.last_bucket != Some(bucket);
        self.last_bucket = Some(bucket);
        let header = &message.header;
        let mut info = Poll {
            fetch,
            feed_timestamp: header.timestamp,
            feed_version: header.feed_version.as_deref().map(Into::into),
            incrementality: rows::enum_number(header.incrementality),
            entities: u32::try_from(message.entity.len()).context("too many entities")?,
            trips: 0,
            stops: 0,
            snapshot,
        };
        for entity in &message.entity {
            let Some(update) = entity.trip_update.as_ref() else {
                continue;
            };
            info.trips += 1;
            let mut trip = None;
            rows::trip_update(update, |cells| {
                let index = match trip {
                    Some(index) => index,
                    None => *trip.insert(self.observe_trip(cells, entity.id(), poll)?),
                };
                if uint32(cells[STOP_SEQUENCE]).is_none() && matches!(cells[STOP_ID], Cell::Null) {
                    return Ok(());
                }
                info.stops += 1;
                self.observe_stop(index, cells, poll)?;
                if snapshot {
                    self.snapshot(fetch, header.timestamp, cells, entity.id())?;
                }
                Ok(())
            })?;
        }
        self.polls.push(info);
        Ok(())
    }

    fn observe_trip(&mut self, cells: &[Cell<'_>], entity_id: &str, poll: u32) -> Result<u32> {
        let key = TripKey::new(cells, entity_id)?;
        let index = match self.index.get(&key) {
            Some(&index) => index,
            None => {
                let index = u32::try_from(self.trips.len()).context("too many trips")?;
                self.trips.push(Trip::default());
                self.index.insert(key, index);
                index
            }
        };
        let trip = &mut self.trips[index as usize];
        match trip.run.as_mut() {
            Some(run) if run.continues(cells, poll) => {
                if run.last_poll != poll {
                    run.polls += 1;
                    run.last_poll = poll;
                    run.last_stops = 0;
                }
            }
            _ => {
                if let Some(run) = trip.run.replace(Run::new(cells, poll)?) {
                    self.closed_runs.push((index, run));
                }
            }
        }
        let run = trip.run.as_mut().context("trip run missing")?;
        if let Cell::U64(timestamp) = cells[TRIP_TIMESTAMP] {
            run.last_trip_timestamp = run.last_trip_timestamp.max(Some(timestamp));
        }
        Ok(index)
    }

    fn observe_stop(&mut self, trip: u32, cells: &[Cell<'_>], poll: u32) -> Result<()> {
        let sequence = uint32(cells[STOP_SEQUENCE]).unwrap_or(NONE_U32);
        let stop_id = match cells[STOP_ID] {
            Cell::Text(text) => self.strings.id(text)?,
            _ => NONE_U32,
        };
        let record = &mut self.trips[trip as usize];
        if let Some(run) = record.run.as_mut() {
            run.last_stops += 1;
        }
        let position = match record.find(sequence, stop_id) {
            Some(position) => position,
            None => {
                record.stops.push(Stop::new(sequence, stop_id, poll));
                record.stops.len() - 1
            }
        };
        record.stops[position].observe(cells, poll);
        if [ARRIVAL_SCHEDULED, DEPARTURE_SCHEDULED, OCCUPANCY]
            .into_iter()
            .chain([ASSIGNED_STOP, HEADSIGN, PICKUP, DROP_OFF])
            .any(|position| !matches!(cells[position], Cell::Null))
        {
            let position = u32::try_from(position).context("too many stops in one trip")?;
            let assigned = text(cells[ASSIGNED_STOP])
                .map(|value| self.strings.id(value))
                .transpose()?;
            let headsign = text(cells[HEADSIGN])
                .map(|value| self.strings.id(value))
                .transpose()?;
            let extras = self.extras.entry((trip, position)).or_default();
            let int64_or =
                |value: i64, old: Option<i64>| (value != NONE_I64).then_some(value).or(old);
            let int32_or =
                |value: i32, old: Option<i32>| (value != NONE_I32).then_some(value).or(old);
            extras.arrival_scheduled =
                int64_or(int64(cells[ARRIVAL_SCHEDULED]), extras.arrival_scheduled);
            extras.departure_scheduled = int64_or(
                int64(cells[DEPARTURE_SCHEDULED]),
                extras.departure_scheduled,
            );
            extras.occupancy = int32_or(int32(cells[OCCUPANCY]), extras.occupancy);
            extras.assigned_stop = assigned.or(extras.assigned_stop);
            extras.headsign = headsign.or(extras.headsign);
            extras.pickup = int32_or(int32(cells[PICKUP]), extras.pickup);
            extras.drop_off = int32_or(int32(cells[DROP_OFF]), extras.drop_off);
        }
        Ok(())
    }

    fn snapshot(
        &mut self,
        fetch: i64,
        feed_timestamp: Option<u64>,
        cells: &[Cell<'_>],
        entity_id: &str,
    ) -> Result<()> {
        let row = [Cell::I64(fetch), feed_timestamp.into()]
            .into_iter()
            .chain(IDENTITY.map(|position| cells[position]))
            .chain([
                entity_fallback(cells, entity_id).into(),
                cells[STOP_SEQUENCE],
                cells[STOP_ID],
            ])
            .chain(SNAPSHOT_VALUES.map(|position| cells[position]));
        self.snapshots.push(row)
    }

    /// Writes the remaining tables and returns each nonempty table's row count.
    /// `path` gives the staged location of a table's file.
    pub(super) fn close(mut self, path: impl Fn(Table) -> PathBuf) -> Result<Vec<(Table, u64)>> {
        let reserve = self.reserve.clone();
        let reserve = reserve.as_ref();
        let mut tables = Vec::new();
        let mut keep = |table: Table, rows: u64| {
            if rows > 0 {
                tables.push((table, rows));
            }
        };

        let mut writer = Writer::new(
            &path(Table::TripUpdatePolls),
            Table::TripUpdatePolls.schema(),
            reserve,
        )?;
        for poll in &self.polls {
            writer.push([
                Cell::I64(poll.fetch),
                poll.feed_timestamp.into(),
                poll.feed_version.as_deref().into(),
                poll.incrementality.into(),
                Cell::U32(poll.entities),
                Cell::U32(poll.trips),
                Cell::U32(poll.stops),
                Cell::Bool(poll.snapshot),
            ])?;
        }
        keep(Table::TripUpdatePolls, writer.close()?);

        // Sorting by trip, then stop or time, keeps each trip's rows together.
        let mut order: Vec<(&TripKey, u32)> = self
            .index
            .iter()
            .map(|(key, &index)| (key, index))
            .collect();
        order.sort_unstable();
        for (index, trip) in self.trips.iter_mut().enumerate() {
            if let Some(run) = trip.run.take() {
                self.closed_runs.push((u32::try_from(index)?, run));
            }
        }
        let mut runs: Vec<Vec<Run>> = (0..self.trips.len()).map(|_| Vec::new()).collect();
        for (index, run) in self.closed_runs.drain(..) {
            runs[index as usize].push(run);
        }

        let polls = &self.polls;
        let fetch = |poll: u32| Cell::I64(polls[poll as usize].fetch);
        let feed_timestamp =
            |poll: u32| -> Cell<'static> { polls[poll as usize].feed_timestamp.into() };

        let mut writer = Writer::new(
            &path(Table::TripUpdateStates),
            Table::TripUpdateStates.schema(),
            reserve,
        )?;
        for &(key, index) in &order {
            let trip_runs = &mut runs[index as usize];
            trip_runs.sort_by_key(|run| run.first_poll);
            for run in trip_runs.iter() {
                writer.push(key.cells().chain(run.state.iter().map(Value::cell)).chain([
                    fetch(run.first_poll),
                    fetch(run.last_poll),
                    Cell::U32(run.polls),
                    feed_timestamp(run.first_poll),
                    run.last_trip_timestamp.into(),
                    Cell::U32(run.last_stops),
                ]))?;
            }
        }
        keep(Table::TripUpdateStates, writer.close()?);

        let mut writer = Writer::new(
            &path(Table::TripUpdateStopOutcomes),
            Table::TripUpdateStopOutcomes.schema(),
            reserve,
        )?;
        let strings = &self.strings;
        for &(key, index) in &order {
            let stops = &self.trips[index as usize].stops;
            let mut positions: Vec<usize> = (0..stops.len()).collect();
            positions.sort_unstable_by(|&a, &b| {
                let (a, b) = (&stops[a], &stops[b]);
                a.sequence
                    .cmp(&b.sequence)
                    .then_with(|| strings.name(a.stop_id).cmp(&strings.name(b.stop_id)))
            });
            for position in positions {
                let stop = &stops[position];
                let extras = self.extras.get(&(index, u32::try_from(position)?));
                let skipped =
                    (stop.first_skipped_poll != NONE_U32).then(|| fetch(stop.first_skipped_poll));
                writer.push(
                    key.cells().chain([
                        optional_u32(stop.sequence),
                        strings.name(stop.stop_id).into(),
                        fetch(stop.first_poll),
                        fetch(stop.last_poll),
                        Cell::U32(stop.polls),
                        Cell::U32(stop.revisions),
                        feed_timestamp(stop.first_poll),
                        feed_timestamp(stop.last_poll),
                        optional_i64(stop.first_arrival.time),
                        optional_i32(stop.first_arrival.delay),
                        optional_i64(stop.first_departure.time),
                        optional_i32(stop.first_departure.delay),
                        optional_i64(stop.last_arrival.time),
                        optional_i32(stop.last_arrival.delay),
                        optional_i32(stop.last_arrival.uncertainty),
                        optional_i64(stop.last_departure.time),
                        optional_i32(stop.last_departure.delay),
                        optional_i32(stop.last_departure.uncertainty),
                        optional_i32(stop.relationship),
                        Cell::Bool(stop.ever_skipped),
                        skipped.unwrap_or(Cell::Null),
                        Cell::Bool(stop.ever_no_data),
                        extras.and_then(|extras| extras.arrival_scheduled).into(),
                        extras.and_then(|extras| extras.departure_scheduled).into(),
                        extras.and_then(|extras| extras.occupancy).into(),
                        extras
                            .and_then(|extras| extras.assigned_stop)
                            .and_then(|id| strings.name(id))
                            .into(),
                        extras
                            .and_then(|extras| extras.headsign)
                            .and_then(|id| strings.name(id))
                            .into(),
                        extras.and_then(|extras| extras.pickup).into(),
                        extras.and_then(|extras| extras.drop_off).into(),
                    ]),
                )?;
            }
        }
        keep(Table::TripUpdateStopOutcomes, writer.close()?);
        keep(Table::TripUpdateSnapshots, self.snapshots.close()?);
        Ok(tables)
    }
}

fn int32(cell: Cell<'_>) -> i32 {
    match cell {
        Cell::I32(value) => value,
        _ => NONE_I32,
    }
}

fn int64(cell: Cell<'_>) -> i64 {
    match cell {
        Cell::I64(value) => value,
        _ => NONE_I64,
    }
}

fn uint32(cell: Cell<'_>) -> Option<u32> {
    match cell {
        Cell::U32(value) => Some(value),
        _ => None,
    }
}

fn text(cell: Cell<'_>) -> Option<&str> {
    match cell {
        Cell::Text(value) => Some(value),
        _ => None,
    }
}

fn optional_i32(value: i32) -> Cell<'static> {
    (value != NONE_I32).then_some(value).into()
}

fn optional_i64(value: i64) -> Cell<'static> {
    (value != NONE_I64).then_some(value).into()
}

fn optional_u32(value: u32) -> Cell<'static> {
    (value != NONE_U32).then_some(value).into()
}

#[cfg(test)]
mod tests;
