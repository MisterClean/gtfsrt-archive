use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};
use zip::{ZipArchive, read::ZipFile};

use super::{open_gtfs_zip, parse_date};

pub(super) type TableReader<'archive> = csv::Reader<std::io::Take<ZipFile<'archive, File>>>;

#[derive(Debug, Serialize)]
pub struct ScheduleLookup {
    pub trip_service: TripService,
    pub unresolved_stop_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TripService {
    Active,
    Inactive,
    CalendarUnknown,
    TripMissing,
}

/// Checks one archived schedule candidate against the publisher's local service date.
/// Stop references are resolved within the matched trip's stop_times.
pub fn lookup_schedule(
    path: &Path,
    service_date: NaiveDate,
    trip_id: &str,
    stop_ids: &[&str],
) -> Result<ScheduleLookup> {
    let mut archive = open_gtfs_zip(path)?;
    let service_id = find_service(&mut archive, trip_id)?;
    let mut matched_stops = HashSet::new();
    let trip_service = match service_id {
        Some(service_id) => {
            if !stop_ids.is_empty() {
                matched_stops = find_stops(&mut archive, trip_id, stop_ids)?;
            }
            match service_active(&mut archive, &service_id, service_date)? {
                Some(true) => TripService::Active,
                Some(false) => TripService::Inactive,
                None => TripService::CalendarUnknown,
            }
        }
        None => TripService::TripMissing,
    };
    Ok(ScheduleLookup {
        trip_service,
        unresolved_stop_ids: stop_ids
            .iter()
            .filter(|stop| !matched_stops.contains(*stop))
            .map(|stop| (*stop).to_owned())
            .collect(),
    })
}

fn find_service(archive: &mut ZipArchive<File>, trip: &str) -> Result<Option<String>> {
    #[derive(Deserialize)]
    struct Trip {
        trip_id: String,
        service_id: String,
    }
    let mut reader = table(archive, "trips.txt")?.context("missing trips.txt")?;
    let mut service_id = None;
    for row in reader.deserialize::<Trip>() {
        let row = row.context("read trips.txt")?;
        if row.trip_id == trip {
            ensure!(service_id.is_none(), "duplicate trip_id in static schedule");
            service_id = Some(row.service_id);
        }
    }
    Ok(service_id)
}

fn find_stops<'stop>(
    archive: &mut ZipArchive<File>,
    trip: &str,
    stops: &[&'stop str],
) -> Result<HashSet<&'stop str>> {
    #[derive(Deserialize)]
    struct StopTime {
        trip_id: String,
        stop_id: Option<String>,
    }
    let requested: HashSet<_> = stops.iter().copied().collect();
    let mut matched = HashSet::new();
    let mut reader = table(archive, "stop_times.txt")?.context("missing stop_times.txt")?;
    for row in reader.deserialize::<StopTime>() {
        let row = row.context("read stop_times.txt")?;
        if row.trip_id == trip
            && let Some(id) = row.stop_id.as_deref().and_then(|id| requested.get(id))
        {
            matched.insert(*id);
        }
    }
    Ok(matched)
}

fn service_active(
    archive: &mut ZipArchive<File>,
    service: &str,
    date: NaiveDate,
) -> Result<Option<bool>> {
    #[derive(Deserialize)]
    struct CalendarDate {
        service_id: String,
        date: String,
        exception_type: u8,
    }
    let mut has_exception_rows = false;
    if let Some(mut reader) = table(archive, "calendar_dates.txt")? {
        let mut override_active = None;
        for row in reader.deserialize::<CalendarDate>() {
            let row = row.context("read calendar_dates.txt")?;
            if row.service_id == service {
                has_exception_rows = true;
                if parse_date(&row.date)? == date {
                    ensure!(
                        override_active.is_none(),
                        "duplicate static calendar exception"
                    );
                    override_active = Some(match row.exception_type {
                        1 => true,
                        2 => false,
                        _ => anyhow::bail!("invalid static calendar exception"),
                    });
                }
            }
        }
        if override_active.is_some() {
            return Ok(override_active);
        }
    }

    #[derive(Deserialize)]
    struct Calendar {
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
    let mut active = None;
    if let Some(mut reader) = table(archive, "calendar.txt")? {
        for row in reader.deserialize::<Calendar>() {
            let row = row.context("read calendar.txt")?;
            if row.service_id != service {
                continue;
            }
            ensure!(active.is_none(), "duplicate static service in calendar.txt");
            let start = parse_date(&row.start_date)?;
            let end = parse_date(&row.end_date)?;
            ensure!(start <= end, "static calendar date range is inverted");
            let weekdays = [
                row.monday,
                row.tuesday,
                row.wednesday,
                row.thursday,
                row.friday,
                row.saturday,
                row.sunday,
            ];
            ensure!(
                weekdays.iter().all(|flag| *flag <= 1),
                "invalid static weekday flag"
            );
            active = Some(
                (start..=end).contains(&date)
                    && weekdays[date.weekday().num_days_from_monday() as usize] == 1,
            );
        }
    }
    Ok(active.or(has_exception_rows.then_some(false)))
}

pub(super) fn table<'archive>(
    archive: &'archive mut ZipArchive<File>,
    name: &str,
) -> Result<Option<TableReader<'archive>>> {
    let Some(index) = archive.index_for_name(name) else {
        return Ok(None);
    };
    let member = archive.by_index(index)?;
    ensure!(
        member.is_file() && !member.is_symlink(),
        "invalid GTFS member"
    );
    let bytes = member.size();
    let reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::Headers)
        .from_reader(member.take(bytes.saturating_add(1)));
    Ok(Some(reader))
}
