use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;

use crate::static_gtfs::{lookup::table, open_gtfs_zip, parse_date};

use super::refs::{Observed, Reference, StopLookup};

pub(super) struct IndexedVersion {
    pub id: i64,
    pub sha256: String,
    pub retrieved_at: DateTime<Utc>,
    pub calendar_incomplete: bool,
}

pub(super) enum Match {
    MissingTrip,
    Inactive,
    UnknownCalendar,
    MissingStop,
    Compatible,
}

pub(super) struct Index {
    db: Connection,
}

// Combine repeated observations from adjacent snapshots before the disk merge.
// Sorted flushes also keep writes local when the index outgrows SQLite's cache.
const MAX_BATCH_BYTES: usize = 24 * 1024 * 1024;

pub(super) struct References<'a> {
    pending: BTreeMap<String, Observed>,
    bytes: usize,
    tx: Transaction<'a>,
}

impl Index {
    pub fn new(db: Connection, max_bytes: u64) -> Result<Self> {
        db.execute_batch(
            "PRAGMA journal_mode=OFF;
             PRAGMA synchronous=OFF;
             PRAGMA temp_store=FILE;
             PRAGMA cache_size=-16384;",
        )?;
        let page_bytes: i64 = db.pragma_query_value(None, "page_size", |row| row.get(0))?;
        ensure!(page_bytes > 0, "invalid SQLite linkage page size");
        db.pragma_update(
            None,
            "max_page_count",
            i64::try_from(max_bytes)? / page_bytes,
        )?;
        db.execute_batch(
            "CREATE TABLE refs (
                reference TEXT PRIMARY KEY,
                occurrences INTEGER NOT NULL,
                first_at INTEGER NOT NULL,
                last_at INTEGER NOT NULL,
                first_sequence INTEGER NOT NULL,
                last_sequence INTEGER NOT NULL,
                first_attempt TEXT NOT NULL,
                last_attempt TEXT NOT NULL
             ) WITHOUT ROWID;
             CREATE TABLE wanted_trips (trip TEXT PRIMARY KEY) WITHOUT ROWID;
             CREATE TABLE wanted_stops (trip TEXT, stop TEXT, seq INTEGER,
                PRIMARY KEY(trip, stop, seq)) WITHOUT ROWID;
             CREATE TABLE wanted_static_stops (stop TEXT PRIMARY KEY) WITHOUT ROWID;
             CREATE TABLE trips (version INTEGER, trip TEXT, service TEXT NOT NULL,
                PRIMARY KEY(version, trip)) WITHOUT ROWID;
             CREATE INDEX trips_service ON trips (version, service);
             CREATE TABLE calendar (version INTEGER, service TEXT, start TEXT NOT NULL,
                end TEXT NOT NULL, weekdays INTEGER NOT NULL,
                PRIMARY KEY(version, service)) WITHOUT ROWID;
             CREATE TABLE exceptions (version INTEGER, service TEXT, date TEXT,
                active INTEGER NOT NULL, PRIMARY KEY(version, service, date)) WITHOUT ROWID;
             CREATE TABLE trip_stops (version INTEGER, trip TEXT, stop TEXT, seq INTEGER,
                PRIMARY KEY(version, trip, stop, seq)) WITHOUT ROWID;
             CREATE INDEX trip_stops_seq ON trip_stops (version, trip, seq);
             CREATE TABLE static_stops (version INTEGER, stop TEXT,
                PRIMARY KEY(version, stop)) WITHOUT ROWID;",
        )?;
        Ok(Self { db })
    }

    pub fn references(&mut self) -> Result<References<'_>> {
        Ok(References {
            pending: BTreeMap::new(),
            bytes: 0,
            tx: self.db.transaction()?,
        })
    }

    pub fn load_version(
        &mut self,
        version: i64,
        path: &Path,
        skip_calendar: bool,
        skip_exceptions: bool,
        check_space: impl Fn() -> io::Result<()>,
    ) -> Result<()> {
        let mut archive = open_gtfs_zip(path)?;
        let tx = self.db.transaction()?;
        if let Some(mut reader) = table(&mut archive, "trips.txt")? {
            let mut insert = tx.prepare_cached(
                "INSERT INTO trips(version, trip, service)
                 SELECT ?1, ?2, ?3 WHERE EXISTS(SELECT 1 FROM wanted_trips WHERE trip = ?2)",
            )?;
            for (i, row) in reader.deserialize::<TripRow>().enumerate() {
                check_batch(&check_space, i)?;
                let TripRow {
                    trip_id,
                    service_id,
                } = row?;
                insert.execute(params![version, trip_id, service_id])?;
            }
        }
        if !skip_calendar && let Some(mut reader) = table(&mut archive, "calendar.txt")? {
            let mut insert = tx.prepare_cached(
                "INSERT INTO calendar(version, service, start, end, weekdays)
                 SELECT ?1, ?2, ?3, ?4, ?5 WHERE EXISTS(
                    SELECT 1 FROM trips WHERE version = ?1 AND service = ?2)",
            )?;
            for (i, row) in reader.deserialize::<CalendarRow>().enumerate() {
                check_batch(&check_space, i)?;
                let row = row?;
                let start = parse_date(&row.start_date)?;
                let end = parse_date(&row.end_date)?;
                ensure!(start <= end, "inverted static calendar dates");
                let weekdays = row.weekdays()?;
                insert.execute(params![
                    version,
                    row.service_id,
                    start.to_string(),
                    end.to_string(),
                    weekdays
                ])?;
            }
        }
        if !skip_exceptions && let Some(mut reader) = table(&mut archive, "calendar_dates.txt")? {
            let mut insert = tx.prepare_cached(
                "INSERT INTO exceptions(version, service, date, active)
                 SELECT ?1, ?2, ?3, ?4 WHERE EXISTS(
                    SELECT 1 FROM trips WHERE version = ?1 AND service = ?2)",
            )?;
            for (i, row) in reader.deserialize::<ExceptionRow>().enumerate() {
                check_batch(&check_space, i)?;
                let row = row?;
                let date = parse_date(&row.date)?;
                let active = match row.exception_type {
                    1 => true,
                    2 => false,
                    _ => anyhow::bail!("invalid static calendar exception"),
                };
                insert.execute(params![version, row.service_id, date.to_string(), active])?;
            }
        }
        if let Some(mut reader) = table(&mut archive, "stop_times.txt")? {
            let mut insert = tx.prepare_cached(
                "INSERT OR IGNORE INTO trip_stops(version, trip, stop, seq)
                 SELECT ?1, ?2, ?3, ?4 WHERE EXISTS(
                    SELECT 1 FROM wanted_stops WHERE trip = ?2 AND
                         ((stop = ?3 AND seq IN (-1, ?4)) OR (stop = '' AND seq = ?4)))",
            )?;
            for (i, row) in reader.deserialize::<StopTimeRow>().enumerate() {
                check_batch(&check_space, i)?;
                let row = row?;
                insert.execute(params![
                    version,
                    row.trip_id,
                    row.stop_id.unwrap_or_default(),
                    row.stop_sequence
                ])?;
            }
        }
        if let Some(mut reader) = table(&mut archive, "stops.txt")? {
            let mut insert = tx.prepare_cached(
                "INSERT OR IGNORE INTO static_stops(version, stop)
                 SELECT ?1, ?2 WHERE EXISTS(SELECT 1 FROM wanted_static_stops WHERE stop = ?2)",
            )?;
            for (i, row) in reader.deserialize::<StopRow>().enumerate() {
                check_batch(&check_space, i)?;
                insert.execute(params![version, row?.stop_id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn report(&self, mut visit: impl FnMut(Reference, Observed) -> Result<()>) -> Result<()> {
        let mut query = self.db.prepare(
            "SELECT reference, occurrences, first_at, last_at, first_sequence,
                    last_sequence, first_attempt, last_attempt FROM refs ORDER BY reference",
        )?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let reference = Reference::from_key(row.get_ref(0)?.as_str()?)?;
            let observed = Observed {
                occurrences: u64::try_from(row.get::<_, i64>(1)?)?,
                first_at: row.get(2)?,
                last_at: row.get(3)?,
                first_sequence: row.get(4)?,
                last_sequence: row.get(5)?,
                first_attempt_id: row.get(6)?,
                last_attempt_id: row.get(7)?,
            };
            visit(reference, observed)?;
        }
        Ok(())
    }

    pub fn match_reference(
        &self,
        version: &IndexedVersion,
        trip: &str,
        date: NaiveDate,
        reference: &Reference,
    ) -> Result<Match> {
        let mut service = self.db.prepare_cached(
            "SELECT CASE
                  WHEN e.active IS NOT NULL THEN e.active
                  WHEN ?5 THEN NULL
                  WHEN c.service IS NOT NULL THEN (?3 BETWEEN c.start AND c.end AND c.weekdays & ?4 != 0)
                  WHEN EXISTS(SELECT 1 FROM exceptions WHERE version = ?1 AND service = t.service) THEN 0
                  ELSE NULL END
             FROM trips AS t
             LEFT JOIN calendar AS c ON c.version = t.version AND c.service = t.service
             LEFT JOIN exceptions AS e ON e.version = t.version AND e.service = t.service AND e.date = ?3
             WHERE t.version = ?1 AND t.trip = ?2",
        )?;
        let weekday = 1 << date.weekday().num_days_from_monday();
        let active: Option<Option<bool>> = service
            .query_row(
                params![
                    version.id,
                    trip,
                    date.to_string(),
                    weekday,
                    version.calendar_incomplete
                ],
                |row| row.get(0),
            )
            .optional()?;
        match active {
            None => return Ok(Match::MissingTrip),
            Some(None) => return Ok(Match::UnknownCalendar),
            Some(Some(false)) => return Ok(Match::Inactive),
            Some(Some(true)) => {}
        }

        let stop = reference.stop_id.as_deref().filter(|stop| !stop.is_empty());
        let sequence = reference.stop_sequence;
        let Some(lookup) = reference.stop_lookup else {
            return Ok(Match::Compatible);
        };
        let matched = match lookup {
            StopLookup::TripStops => self.trip_stop_exists(version.id, trip, stop, sequence)?,
            StopLookup::StaticStop | StopLookup::Assignment => {
                let static_stop = if let Some(stop) = stop {
                    self.db.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM static_stops WHERE version = ?1 AND stop = ?2)",
                    )?.query_row(params![version.id, stop], |row| row.get(0))?
                } else {
                    false
                };
                static_stop
                    && (!matches!(lookup, StopLookup::Assignment)
                        || sequence.is_none()
                        || self.trip_stop_exists(version.id, trip, None, sequence)?)
            }
        };
        Ok(if matched {
            Match::Compatible
        } else {
            Match::MissingStop
        })
    }

    fn trip_stop_exists(
        &self,
        version: i64,
        trip: &str,
        stop: Option<&str>,
        sequence: Option<u32>,
    ) -> Result<bool> {
        let lookup = |sql: &str, parameters: &[&dyn rusqlite::ToSql]| -> Result<bool> {
            Ok(self
                .db
                .prepare_cached(sql)?
                .query_row(parameters, |row| row.get(0))?)
        };
        match (stop, sequence) {
            (None, None) => Ok(false),
            (Some(stop), None) => lookup(
                "SELECT EXISTS(SELECT 1 FROM trip_stops WHERE version = ?1 AND trip = ?2 AND stop = ?3)",
                params![version, trip, stop],
            ),
            (None, Some(seq)) => lookup(
                "SELECT EXISTS(SELECT 1 FROM trip_stops WHERE version = ?1 AND trip = ?2 AND seq = ?3)",
                params![version, trip, seq],
            ),
            (Some(stop), Some(seq)) => lookup(
                "SELECT EXISTS(SELECT 1 FROM trip_stops WHERE version = ?1 AND trip = ?2 AND stop = ?3 AND seq = ?4)",
                params![version, trip, stop, seq],
            ),
        }
    }
}

impl References<'_> {
    pub fn insert(&mut self, reference: Reference, observed: &Observed) -> Result<()> {
        let key = reference.key()?;
        if let Some(previous) = self.pending.get_mut(&key) {
            previous.merge(observed);
            return Ok(());
        }
        self.bytes +=
            key.len() + observed.first_attempt_id.len() + observed.last_attempt_id.len() + 256;
        self.pending.insert(key, observed.clone());
        if self.bytes >= MAX_BATCH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        for (key, observed) in std::mem::take(&mut self.pending) {
            self.merge(&key, &observed)?;
        }
        self.bytes = 0;
        Ok(())
    }

    fn merge(&self, key: &str, observed: &Observed) -> Result<()> {
        let mut insert = self.tx.prepare_cached(
            "INSERT INTO refs VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(reference) DO UPDATE SET occurrences = occurrences + excluded.occurrences,
                first_attempt = CASE WHEN (excluded.first_at, excluded.first_sequence) < (first_at, first_sequence) THEN excluded.first_attempt ELSE first_attempt END,
                last_attempt = CASE WHEN (excluded.last_at, excluded.last_sequence) >= (last_at, last_sequence) THEN excluded.last_attempt ELSE last_attempt END,
                first_sequence = CASE WHEN (excluded.first_at, excluded.first_sequence) < (first_at, first_sequence) THEN excluded.first_sequence ELSE first_sequence END,
                last_sequence = CASE WHEN (excluded.last_at, excluded.last_sequence) >= (last_at, last_sequence) THEN excluded.last_sequence ELSE last_sequence END,
                first_at = MIN(first_at, excluded.first_at),
                last_at = MAX(last_at, excluded.last_at)
             RETURNING occurrences",
        )?;
        let added = i64::try_from(observed.occurrences)?;
        let occurrences: i64 = insert.query_row(
            params![
                key,
                added,
                observed.first_at,
                observed.last_at,
                observed.first_sequence,
                observed.last_sequence,
                observed.first_attempt_id,
                observed.last_attempt_id
            ],
            |row| row.get(0),
        )?;
        if occurrences > added {
            return Ok(());
        }
        let reference = Reference::from_key(key)?;
        let Some((trip, date)) = reference
            .trip_id
            .as_deref()
            .filter(|trip| !trip.is_empty())
            .zip(reference.service_date.as_deref())
        else {
            return Ok(());
        };
        if parse_date(date).is_err() {
            return Ok(());
        }

        self.tx
            .prepare_cached("INSERT OR IGNORE INTO wanted_trips VALUES(?1)")?
            .execute([trip])?;
        let stop = reference.stop_id.as_deref().filter(|stop| !stop.is_empty());
        match reference.stop_lookup {
            None => {}
            Some(StopLookup::TripStops) => {
                self.need_stop(trip, stop, reference.stop_sequence)?;
            }
            Some(StopLookup::StaticStop | StopLookup::Assignment) => {
                if matches!(reference.stop_lookup, Some(StopLookup::Assignment))
                    && reference.stop_sequence.is_some()
                {
                    self.need_stop(trip, None, reference.stop_sequence)?;
                }
                if let Some(stop) = stop {
                    self.tx
                        .prepare_cached("INSERT OR IGNORE INTO wanted_static_stops VALUES(?1)")?
                        .execute([stop])?;
                }
            }
        }
        Ok(())
    }

    fn need_stop(&self, trip: &str, stop: Option<&str>, sequence: Option<u32>) -> Result<()> {
        if stop.is_some() || sequence.is_some() {
            self.tx
                .prepare_cached("INSERT OR IGNORE INTO wanted_stops VALUES(?1, ?2, ?3)")?
                .execute(params![
                    trip,
                    stop.unwrap_or_default(),
                    sequence.map_or(-1, i64::from)
                ])?;
        }
        Ok(())
    }

    pub fn commit(mut self) -> Result<()> {
        self.flush()?;
        self.tx
            .commit()
            .context("finish indexing realtime references")
    }
}

fn check_batch(space: &impl Fn() -> io::Result<()>, count: usize) -> io::Result<()> {
    if count.is_multiple_of(4096) {
        space()?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct TripRow {
    trip_id: String,
    service_id: String,
}

#[derive(Deserialize)]
struct StopTimeRow {
    trip_id: String,
    stop_id: Option<String>,
    stop_sequence: u32,
}

#[derive(Deserialize)]
struct StopRow {
    stop_id: String,
}

#[derive(Deserialize)]
struct ExceptionRow {
    service_id: String,
    date: String,
    exception_type: u8,
}

#[derive(Deserialize)]
struct CalendarRow {
    service_id: String,
    start_date: String,
    end_date: String,
    monday: u8,
    tuesday: u8,
    wednesday: u8,
    thursday: u8,
    friday: u8,
    saturday: u8,
    sunday: u8,
}

impl CalendarRow {
    fn weekdays(&self) -> Result<u8> {
        let weekdays = [
            self.monday,
            self.tuesday,
            self.wednesday,
            self.thursday,
            self.friday,
            self.saturday,
            self.sunday,
        ];
        let mut mask = 0;
        for (index, flag) in weekdays.into_iter().enumerate() {
            ensure!(flag <= 1, "invalid static calendar weekday flag");
            mask |= flag << index;
        }
        Ok(mask)
    }
}
