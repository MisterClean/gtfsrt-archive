mod json;

use anyhow::Result;
use protobuf::{Enum, EnumOrUnknown};

use crate::config::FeedKind;
use crate::proto::gtfs_realtime::{
    Alert, EntitySelector, FeedEntity, FeedHeader, FeedMessage, Stop, TranslatedString,
    TripDescriptor, TripModifications, TripUpdate, VehiclePosition, trip_update::StopTimeUpdate,
};

use super::schema::Table;
use super::writer::Cell;

use self::json::{
    carriages, images, modifications, periods, selected_trips, strings, translations,
};

pub(super) struct Row<'a> {
    header: &'a FeedHeader,
    entity: &'a FeedEntity,
    cells: &'a [Cell<'a>],
}

impl<'a> Row<'a> {
    pub(super) fn cells(
        self,
        source: &'a str,
        url: &'a str,
        fetch_timestamp: i64,
    ) -> impl Iterator<Item = Cell<'a>> + Clone {
        [
            source.into(),
            url.into(),
            self.header.timestamp.into(),
            Cell::I64(fetch_timestamp),
            self.entity.id().into(),
        ]
        .into_iter()
        .chain(self.cells.iter().copied())
        .chain([
            self.header.feed_version.as_deref().into(),
            enum_number(self.header.incrementality).into(),
            self.entity.is_deleted.into(),
        ])
    }
}

pub(super) fn project(
    kind: FeedKind,
    feed: &FeedMessage,
    mut write: impl FnMut(Table, Row<'_>) -> Result<()>,
) -> Result<()> {
    for entity in &feed.entity {
        let mut emit = |table, cells: &[Cell<'_>]| {
            write(
                table,
                Row {
                    header: &feed.header,
                    entity,
                    cells,
                },
            )
        };
        match kind {
            FeedKind::VehiclePositions => {
                if let Some(position) = entity.vehicle.as_ref() {
                    vehicle_position(position, |row| emit(Table::VehiclePositions, row))?;
                }
            }
            FeedKind::TripUpdates => {
                if let Some(update) = entity.trip_update.as_ref() {
                    trip_update(update, |row| emit(Table::TripUpdates, row))?;
                }
                if let Some(changes) = entity.trip_modifications.as_ref() {
                    trip_modifications(changes, |row| emit(Table::TripModifications, row))?;
                }
                if let Some(shape) = entity.shape.as_ref() {
                    emit(
                        Table::Shapes,
                        &[
                            shape.shape_id.as_deref().into(),
                            shape.encoded_polyline.as_deref().into(),
                        ],
                    )?;
                }
                if let Some(value) = entity.stop.as_ref() {
                    stop(value, |row| emit(Table::Stops, row))?;
                }
            }
            FeedKind::Alerts => {
                if let Some(value) = entity.alert.as_ref() {
                    alert(value, |row| emit(Table::ServiceAlerts, row))?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn enum_number<E: Enum>(value: Option<EnumOrUnknown<E>>) -> Option<i32> {
    // The upstream proto2 parser moves unrecognized enum codes to unknown
    // fields; its HasField reads false. Original bytes retain them separately.
    value.and_then(|value| value.enum_value().ok().map(|_| value.value()))
}

fn trip_descriptor(trip: Option<&TripDescriptor>) -> [Cell<'_>; 6] {
    let Some(trip) = trip else {
        return [Cell::Null; 6];
    };
    [
        trip.trip_id().into(),
        trip.route_id().into(),
        trip.direction_id.into(),
        trip.start_time().into(),
        trip.start_date().into(),
        Cell::I32(enum_number(trip.schedule_relationship).unwrap_or(0)),
    ]
}

fn modified_trip(trip: Option<&TripDescriptor>) -> [Cell<'_>; 4] {
    let Some(modified) = trip.and_then(|trip| trip.modified_trip.as_ref()) else {
        return [Cell::Null; 4];
    };
    [
        modified.modifications_id.as_deref().into(),
        modified.affected_trip_id.as_deref().into(),
        modified.start_date.as_deref().into(),
        modified.start_time.as_deref().into(),
    ]
}

fn vehicle_position(
    vp: &VehiclePosition,
    mut emit: impl FnMut(&[Cell<'_>]) -> Result<()>,
) -> Result<()> {
    let trip = vp.trip.as_ref();
    let [
        trip_id,
        route_id,
        direction_id,
        start_time,
        start_date,
        relationship,
    ] = trip_descriptor(trip);
    let [
        modifications_id,
        affected_trip_id,
        modified_start_date,
        modified_start_time,
    ] = modified_trip(trip);
    let vehicle = vp.vehicle.as_ref();
    let position = vp.position.as_ref();
    let carriage_json = carriages(&vp.multi_carriage_details)?;
    emit(&[
        trip_id,
        route_id,
        direction_id,
        start_time,
        start_date,
        relationship,
        vehicle.map(|vehicle| vehicle.id()).into(),
        vehicle.map(|vehicle| vehicle.label()).into(),
        vehicle
            .and_then(|vehicle| vehicle.license_plate.as_deref())
            .into(),
        // Latitude and longitude use their proto2 values on a present position.
        position.map(|p| p.latitude()).into(),
        position.map(|p| p.longitude()).into(),
        position.and_then(|p| p.bearing).into(),
        position.and_then(|p| p.odometer).into(),
        position.and_then(|p| p.speed).into(),
        vp.current_stop_sequence.into(),
        vp.stop_id.as_deref().into(),
        enum_number(vp.current_status).into(),
        vp.timestamp.into(),
        enum_number(vp.congestion_level).into(),
        enum_number(vp.occupancy_status).into(),
        vp.occupancy_percentage.into(),
        vehicle
            .and_then(|vehicle| enum_number(vehicle.wheelchair_accessible))
            .into(),
        modifications_id,
        affected_trip_id,
        modified_start_date,
        modified_start_time,
        carriage_json.as_deref().into(),
    ])
}

pub(super) fn trip_update(
    tu: &TripUpdate,
    mut emit: impl FnMut(&[Cell<'_>]) -> Result<()>,
) -> Result<()> {
    let trip = tu.trip.as_ref();
    let [
        trip_id,
        route_id,
        direction_id,
        start_time,
        start_date,
        relationship,
    ] = trip_descriptor(trip);
    let [
        modifications_id,
        affected_trip_id,
        modified_start_date,
        modified_start_time,
    ] = modified_trip(trip);
    let vehicle = tu.vehicle.as_ref();
    let properties = &tu.trip_properties;
    let mut emit_stop = |update: Option<&StopTimeUpdate>| {
        let arrival = update.and_then(|stu| stu.arrival.as_ref());
        let departure = update.and_then(|stu| stu.departure.as_ref());
        let stop_time = update.and_then(|stu| stu.stop_time_properties.as_ref());
        emit(&[
            trip_id,
            route_id,
            direction_id,
            start_time,
            start_date,
            relationship,
            vehicle.map(|vehicle| vehicle.id()).into(),
            vehicle.map(|vehicle| vehicle.label()).into(),
            tu.timestamp.into(),
            tu.delay.into(),
            update.and_then(|stu| stu.stop_sequence).into(),
            update.and_then(|stu| stu.stop_id.as_deref()).into(),
            arrival.and_then(|event| event.delay).into(),
            arrival.and_then(|event| event.time).into(),
            arrival.and_then(|event| event.uncertainty).into(),
            departure.and_then(|event| event.delay).into(),
            departure.and_then(|event| event.time).into(),
            departure.and_then(|event| event.uncertainty).into(),
            update
                .and_then(|stu| enum_number(stu.schedule_relationship))
                .into(),
            vehicle
                .and_then(|vehicle| vehicle.license_plate.as_deref())
                .into(),
            arrival.and_then(|event| event.scheduled_time).into(),
            departure.and_then(|event| event.scheduled_time).into(),
            update
                .and_then(|stu| enum_number(stu.departure_occupancy_status))
                .into(),
            stop_time
                .and_then(|stu| stu.assigned_stop_id.as_deref())
                .into(),
            stop_time
                .and_then(|stu| stu.stop_headsign.as_deref())
                .into(),
            stop_time
                .and_then(|stu| enum_number(stu.pickup_type))
                .into(),
            stop_time
                .and_then(|stu| enum_number(stu.drop_off_type))
                .into(),
            properties.trip_id.as_deref().into(),
            properties.start_date.as_deref().into(),
            properties.start_time.as_deref().into(),
            properties.shape_id.as_deref().into(),
            properties.trip_headsign.as_deref().into(),
            properties.trip_short_name.as_deref().into(),
            modifications_id,
            affected_trip_id,
            modified_start_date,
            modified_start_time,
            vehicle
                .and_then(|vehicle| enum_number(vehicle.wheelchair_accessible))
                .into(),
        ])
    };
    if tu.stop_time_update.is_empty() {
        emit_stop(None)?;
    } else {
        for update in &tu.stop_time_update {
            emit_stop(Some(update))?;
        }
    }
    Ok(())
}

fn first_text(value: &TranslatedString) -> Option<&str> {
    value
        .translation
        .first()
        .map(|translation| translation.text())
}

fn alert(alert: &Alert, mut emit: impl FnMut(&[Cell<'_>]) -> Result<()>) -> Result<()> {
    let active = alert.active_period.first();
    let first_image = alert.image.localized_image.first();
    let active_json = periods(&alert.active_period)?;
    let communication_json = periods(&alert.communication_period)?;
    let impact_json = periods(&alert.impact_period)?;
    let header_json = translations(&alert.header_text)?;
    let description_json = translations(&alert.description_text)?;
    let url_json = translations(&alert.url)?;
    let tts_header_json = translations(&alert.tts_header_text)?;
    let tts_description_json = translations(&alert.tts_description_text)?;
    let cause_json = translations(&alert.cause_detail)?;
    let effect_json = translations(&alert.effect_detail)?;
    let image_alt_json = translations(&alert.image_alternative_text)?;
    let images_json = images(&alert.image.localized_image)?;

    let mut emit_selector = |selector: Option<&EntitySelector>| {
        let trip = selector.and_then(|selector| selector.trip.as_ref());
        let [
            modifications_id,
            affected_trip_id,
            modified_start_date,
            modified_start_time,
        ] = modified_trip(trip);
        emit(&[
            enum_number(alert.cause).into(),
            enum_number(alert.effect).into(),
            enum_number(alert.severity_level).into(),
            active.and_then(|period| period.start).into(),
            active.and_then(|period| period.end).into(),
            first_text(&alert.header_text).into(),
            first_text(&alert.description_text).into(),
            first_text(&alert.url).into(),
            selector.and_then(|s| s.agency_id.as_deref()).into(),
            selector.and_then(|s| s.route_id.as_deref()).into(),
            selector.and_then(|s| s.route_type).into(),
            selector.and_then(|s| s.stop_id.as_deref()).into(),
            trip.map(|trip| trip.trip_id()).into(),
            trip.map(|trip| trip.route_id()).into(),
            trip.and_then(|trip| trip.direction_id).into(),
            selector.and_then(|s| s.direction_id).into(),
            first_text(&alert.cause_detail).into(),
            first_text(&alert.effect_detail).into(),
            first_text(&alert.tts_header_text).into(),
            first_text(&alert.tts_description_text).into(),
            first_image.and_then(|image| image.url.as_deref()).into(),
            first_image
                .and_then(|image| image.media_type.as_deref())
                .into(),
            first_text(&alert.image_alternative_text).into(),
            active_json.as_deref().into(),
            communication_json.as_deref().into(),
            impact_json.as_deref().into(),
            header_json.as_deref().into(),
            description_json.as_deref().into(),
            url_json.as_deref().into(),
            tts_header_json.as_deref().into(),
            tts_description_json.as_deref().into(),
            cause_json.as_deref().into(),
            effect_json.as_deref().into(),
            image_alt_json.as_deref().into(),
            images_json.as_deref().into(),
            trip.and_then(|trip| trip.start_time.as_deref()).into(),
            trip.and_then(|trip| trip.start_date.as_deref()).into(),
            trip.and_then(|trip| enum_number(trip.schedule_relationship))
                .into(),
            modifications_id,
            affected_trip_id,
            modified_start_date,
            modified_start_time,
        ])
    };
    if alert.informed_entity.is_empty() {
        emit_selector(None)?;
    } else {
        for selector in &alert.informed_entity {
            emit_selector(Some(selector))?;
        }
    }
    Ok(())
}

fn trip_modifications(
    changes: &TripModifications,
    mut emit: impl FnMut(&[Cell<'_>]) -> Result<()>,
) -> Result<()> {
    let selected = selected_trips(&changes.selected_trips)?;
    let times = strings(&changes.start_times)?;
    let dates = strings(&changes.service_dates)?;
    let changes_json = modifications(&changes.modifications)?;
    emit(&[
        selected.as_deref().into(),
        times.as_deref().into(),
        dates.as_deref().into(),
        changes_json.as_deref().into(),
    ])
}

fn stop(stop: &Stop, mut emit: impl FnMut(&[Cell<'_>]) -> Result<()>) -> Result<()> {
    let code = translations(&stop.stop_code)?;
    let name = translations(&stop.stop_name)?;
    let tts_name = translations(&stop.tts_stop_name)?;
    let desc = translations(&stop.stop_desc)?;
    let url = translations(&stop.stop_url)?;
    let platform = translations(&stop.platform_code)?;
    emit(&[
        stop.stop_id.as_deref().into(),
        code.as_deref().into(),
        name.as_deref().into(),
        tts_name.as_deref().into(),
        desc.as_deref().into(),
        stop.stop_lat.into(),
        stop.stop_lon.into(),
        stop.zone_id.as_deref().into(),
        url.as_deref().into(),
        stop.parent_station.as_deref().into(),
        stop.stop_timezone.as_deref().into(),
        enum_number(stop.wheelchair_boarding).into(),
        stop.level_id.as_deref().into(),
        platform.as_deref().into(),
    ])
}
