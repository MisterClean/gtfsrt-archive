use std::fmt::Write;

use anyhow::Result;
use serde::Serialize;

use crate::proto::gtfs_realtime::{
    StopSelector, TimeRange, TranslatedString,
    translated_image::LocalizedImage,
    trip_modifications::{Modification, SelectedTrips},
    vehicle_position::CarriageDetails,
};

use super::enum_number;

// Match the compact ASCII JSON encoding used by the published extractor.
// Struct fields keep key order; iterating the input slice keeps publisher order.
fn encode(value: impl Serialize) -> Result<String> {
    let json = serde_json::to_string(&value)?;
    if json.as_bytes().iter().all(|byte| *byte < 0x7f) {
        return Ok(json);
    }
    let mut ascii = String::with_capacity(json.len());
    for ch in json.chars() {
        if ch < '\u{7f}' {
            ascii.push(ch);
        } else {
            for unit in ch.encode_utf16(&mut [0; 2]) {
                write!(ascii, "\\u{unit:04x}")?;
            }
        }
    }
    Ok(ascii)
}

fn list<'a, T, U: Serialize>(
    values: &'a [T],
    transform: impl FnMut(&'a T) -> U,
) -> Result<Option<String>> {
    if values.is_empty() {
        return Ok(None);
    }
    encode(values.iter().map(transform).collect::<Vec<_>>()).map(Some)
}

#[derive(Serialize)]
struct Period {
    start: Option<u64>,
    end: Option<u64>,
}

pub(super) fn periods(values: &[TimeRange]) -> Result<Option<String>> {
    list(values, |value| Period {
        start: value.start,
        end: value.end,
    })
}

#[derive(Serialize)]
struct Carriage<'a> {
    id: Option<&'a str>,
    label: Option<&'a str>,
    occupancy_status: Option<i32>,
    occupancy_percentage: Option<i32>,
    carriage_sequence: Option<u32>,
}

pub(super) fn carriages(values: &[CarriageDetails]) -> Result<Option<String>> {
    list(values, |value| Carriage {
        id: value.id.as_deref(),
        label: value.label.as_deref(),
        occupancy_status: enum_number(value.occupancy_status),
        occupancy_percentage: value.occupancy_percentage,
        carriage_sequence: value.carriage_sequence,
    })
}

#[derive(Serialize)]
struct Translation<'a> {
    text: &'a str,
    language: Option<&'a str>,
}

pub(super) fn translations(value: &TranslatedString) -> Result<Option<String>> {
    list(&value.translation, |value| Translation {
        text: value.text(),
        language: value.language.as_deref(),
    })
}

#[derive(Serialize)]
struct Image<'a> {
    url: Option<&'a str>,
    media_type: Option<&'a str>,
    language: Option<&'a str>,
}

pub(super) fn images(values: &[LocalizedImage]) -> Result<Option<String>> {
    list(values, |value| Image {
        url: value.url.as_deref(),
        media_type: value.media_type.as_deref(),
        language: value.language.as_deref(),
    })
}

pub(super) fn strings(values: &[String]) -> Result<Option<String>> {
    if values.is_empty() {
        return Ok(None);
    }
    encode(values).map(Some)
}

#[derive(Serialize)]
struct Trips<'a> {
    trip_ids: &'a [String],
    shape_id: Option<&'a str>,
}

pub(super) fn selected_trips(values: &[SelectedTrips]) -> Result<Option<String>> {
    list(values, |value| Trips {
        trip_ids: &value.trip_ids,
        shape_id: value.shape_id.as_deref(),
    })
}

#[derive(Serialize)]
struct Selector<'a> {
    stop_sequence: Option<u32>,
    stop_id: Option<&'a str>,
}

impl<'a> From<&'a StopSelector> for Selector<'a> {
    fn from(value: &'a StopSelector) -> Self {
        Self {
            stop_sequence: value.stop_sequence,
            stop_id: value.stop_id.as_deref(),
        }
    }
}

#[derive(Serialize)]
struct Replacement<'a> {
    travel_time_to_stop: Option<i32>,
    stop_id: Option<&'a str>,
}

#[derive(Serialize)]
struct Change<'a> {
    start_stop_selector: Option<Selector<'a>>,
    end_stop_selector: Option<Selector<'a>>,
    propagated_modification_delay: Option<i32>,
    replacement_stops: Vec<Replacement<'a>>,
    service_alert_id: Option<&'a str>,
    last_modified_time: Option<u64>,
}

pub(super) fn modifications(values: &[Modification]) -> Result<Option<String>> {
    list(values, |value| Change {
        start_stop_selector: value.start_stop_selector.as_ref().map(Selector::from),
        end_stop_selector: value.end_stop_selector.as_ref().map(Selector::from),
        propagated_modification_delay: value.propagated_modification_delay,
        replacement_stops: value
            .replacement_stops
            .iter()
            .map(|replacement| Replacement {
                travel_time_to_stop: replacement.travel_time_to_stop,
                stop_id: replacement.stop_id.as_deref(),
            })
            .collect(),
        service_alert_id: value.service_alert_id.as_deref(),
        last_modified_time: value.last_modified_time,
    })
}
