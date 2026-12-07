use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Table {
    VehiclePositions,
    TripUpdates,
    ServiceAlerts,
    TripModifications,
    Shapes,
    Stops,
    TripUpdatePolls,
    TripUpdateStates,
    TripUpdateStopOutcomes,
    TripUpdateSnapshots,
}

/// The tables that replace `trip_updates` when a feed-day is reduced.
pub(crate) const REDUCED_TRIP_UPDATE_TABLES: [&str; 4] = [
    "trip_update_polls",
    "trip_update_states",
    "trip_update_stop_outcomes",
    "trip_update_snapshots",
];

impl Table {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::VehiclePositions => "vehicle_positions",
            Self::TripUpdates => "trip_updates",
            Self::ServiceAlerts => "service_alerts",
            Self::TripModifications => "trip_modifications",
            Self::Shapes => "shapes",
            Self::Stops => "stops",
            Self::TripUpdatePolls => REDUCED_TRIP_UPDATE_TABLES[0],
            Self::TripUpdateStates => REDUCED_TRIP_UPDATE_TABLES[1],
            Self::TripUpdateStopOutcomes => REDUCED_TRIP_UPDATE_TABLES[2],
            Self::TripUpdateSnapshots => REDUCED_TRIP_UPDATE_TABLES[3],
        }
    }

    /// Reduced tables carry their own columns instead of the per-row
    /// observation envelope (`source_file`, `feed_url`, `entity_id`, ...).
    fn reduced_fields(self) -> Option<Vec<Field>> {
        use DataType::{Boolean, Int32, Int64, UInt32, UInt64, Utf8};
        let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let trip = [
            ("trip_id", Utf8, true),
            ("route_id", Utf8, true),
            ("direction_id", UInt32, true),
            ("start_time", Utf8, true),
            ("start_date", Utf8, true),
            ("entity_id", Utf8, true),
        ];
        let stop = [("stop_sequence", UInt32, true), ("stop_id", Utf8, true)];
        let columns: Vec<(&str, DataType, bool)> = match self {
            Self::TripUpdatePolls => vec![
                ("fetch_timestamp", time, false),
                ("feed_timestamp", UInt64, true),
                ("feed_version", Utf8, true),
                ("incrementality", Int32, true),
                ("entity_count", UInt32, false),
                ("trip_update_count", UInt32, false),
                ("stop_time_update_count", UInt32, false),
                ("in_snapshots", Boolean, false),
            ],
            Self::TripUpdateStates => trip
                .into_iter()
                .chain([
                    ("schedule_relationship", Int32, true),
                    ("vehicle_id", Utf8, true),
                    ("vehicle_label", Utf8, true),
                    ("license_plate", Utf8, true),
                    ("trip_delay", Int32, true),
                    ("wheelchair_accessible", Int32, true),
                    ("modified_trip_modifications_id", Utf8, true),
                    ("modified_trip_affected_trip_id", Utf8, true),
                    ("modified_trip_start_date", Utf8, true),
                    ("modified_trip_start_time", Utf8, true),
                    ("trip_properties_trip_id", Utf8, true),
                    ("trip_properties_start_date", Utf8, true),
                    ("trip_properties_start_time", Utf8, true),
                    ("trip_properties_shape_id", Utf8, true),
                    ("trip_properties_trip_headsign", Utf8, true),
                    ("trip_properties_trip_short_name", Utf8, true),
                    ("first_seen", time.clone(), false),
                    ("last_seen", time, false),
                    ("polls", UInt32, false),
                    ("first_feed_timestamp", UInt64, true),
                    ("last_trip_timestamp", UInt64, true),
                    ("last_stop_time_update_count", UInt32, false),
                ])
                .collect(),
            Self::TripUpdateStopOutcomes => trip
                .into_iter()
                .chain(stop)
                .chain([
                    ("first_seen", time.clone(), false),
                    ("last_seen", time.clone(), false),
                    ("polls", UInt32, false),
                    ("prediction_revisions", UInt32, false),
                    ("first_feed_timestamp", UInt64, true),
                    ("last_feed_timestamp", UInt64, true),
                    ("first_arrival_time", Int64, true),
                    ("first_arrival_delay", Int32, true),
                    ("first_departure_time", Int64, true),
                    ("first_departure_delay", Int32, true),
                    ("last_arrival_time", Int64, true),
                    ("last_arrival_delay", Int32, true),
                    ("last_arrival_uncertainty", Int32, true),
                    ("last_departure_time", Int64, true),
                    ("last_departure_delay", Int32, true),
                    ("last_departure_uncertainty", Int32, true),
                    ("last_stop_schedule_relationship", Int32, true),
                    ("ever_skipped", Boolean, false),
                    ("first_skipped_at", time, true),
                    ("ever_no_data", Boolean, false),
                    ("last_arrival_scheduled_time", Int64, true),
                    ("last_departure_scheduled_time", Int64, true),
                    ("last_departure_occupancy_status", Int32, true),
                    ("last_assigned_stop_id", Utf8, true),
                    ("last_stop_headsign", Utf8, true),
                    ("last_pickup_type", Int32, true),
                    ("last_drop_off_type", Int32, true),
                ])
                .collect(),
            Self::TripUpdateSnapshots => [
                ("fetch_timestamp", time, false),
                ("feed_timestamp", UInt64, true),
            ]
            .into_iter()
            .chain(trip)
            .chain(stop)
            .chain([
                ("arrival_time", Int64, true),
                ("arrival_delay", Int32, true),
                ("arrival_uncertainty", Int32, true),
                ("departure_time", Int64, true),
                ("departure_delay", Int32, true),
                ("departure_uncertainty", Int32, true),
                ("stop_schedule_relationship", Int32, true),
                ("arrival_scheduled_time", Int64, true),
                ("departure_scheduled_time", Int64, true),
                ("departure_occupancy_status", Int32, true),
                ("assigned_stop_id", Utf8, true),
                ("stop_headsign", Utf8, true),
                ("pickup_type", Int32, true),
                ("drop_off_type", Int32, true),
            ])
            .collect(),
            _ => return None,
        };
        Some(
            columns
                .into_iter()
                .map(|(name, ty, nullable)| Field::new(name, ty, nullable))
                .collect(),
        )
    }

    pub(super) fn schema(self) -> SchemaRef {
        use DataType::{Boolean, Float32, Float64, Int32, Int64, UInt32, UInt64, Utf8};

        if let Some(fields) = self.reduced_fields() {
            return Arc::new(Schema::new(fields));
        }

        let payload: &[(&str, DataType)] = match self {
            Self::VehiclePositions => &[
                ("trip_id", Utf8),
                ("route_id", Utf8),
                ("direction_id", UInt32),
                ("start_time", Utf8),
                ("start_date", Utf8),
                ("schedule_relationship", Int32),
                ("vehicle_id", Utf8),
                ("vehicle_label", Utf8),
                ("license_plate", Utf8),
                ("latitude", Float32),
                ("longitude", Float32),
                ("bearing", Float32),
                ("odometer", Float64),
                ("speed", Float32),
                ("current_stop_sequence", UInt32),
                ("stop_id", Utf8),
                ("current_status", Int32),
                ("timestamp", UInt64),
                ("congestion_level", Int32),
                ("occupancy_status", Int32),
                ("occupancy_percentage", UInt32),
                ("wheelchair_accessible", Int32),
                ("modified_trip_modifications_id", Utf8),
                ("modified_trip_affected_trip_id", Utf8),
                ("modified_trip_start_date", Utf8),
                ("modified_trip_start_time", Utf8),
                ("multi_carriage_details_json", Utf8),
            ],
            Self::TripUpdates => &[
                ("trip_id", Utf8),
                ("route_id", Utf8),
                ("direction_id", UInt32),
                ("start_time", Utf8),
                ("start_date", Utf8),
                ("schedule_relationship", Int32),
                ("vehicle_id", Utf8),
                ("vehicle_label", Utf8),
                ("trip_timestamp", UInt64),
                ("trip_delay", Int32),
                ("stop_sequence", UInt32),
                ("stop_id", Utf8),
                ("arrival_delay", Int32),
                ("arrival_time", Int64),
                ("arrival_uncertainty", Int32),
                ("departure_delay", Int32),
                ("departure_time", Int64),
                ("departure_uncertainty", Int32),
                ("stop_schedule_relationship", Int32),
                ("license_plate", Utf8),
                ("arrival_scheduled_time", Int64),
                ("departure_scheduled_time", Int64),
                ("departure_occupancy_status", Int32),
                ("assigned_stop_id", Utf8),
                ("stop_headsign", Utf8),
                ("pickup_type", Int32),
                ("drop_off_type", Int32),
                ("trip_properties_trip_id", Utf8),
                ("trip_properties_start_date", Utf8),
                ("trip_properties_start_time", Utf8),
                ("trip_properties_shape_id", Utf8),
                ("trip_properties_trip_headsign", Utf8),
                ("trip_properties_trip_short_name", Utf8),
                ("modified_trip_modifications_id", Utf8),
                ("modified_trip_affected_trip_id", Utf8),
                ("modified_trip_start_date", Utf8),
                ("modified_trip_start_time", Utf8),
                ("wheelchair_accessible", Int32),
            ],
            Self::ServiceAlerts => &[
                ("cause", Int32),
                ("effect", Int32),
                ("severity_level", Int32),
                ("active_period_start", UInt64),
                ("active_period_end", UInt64),
                ("header_text", Utf8),
                ("description_text", Utf8),
                ("url", Utf8),
                ("agency_id", Utf8),
                ("route_id", Utf8),
                ("route_type", Int32),
                ("stop_id", Utf8),
                ("trip_id", Utf8),
                ("trip_route_id", Utf8),
                ("trip_direction_id", UInt32),
                ("direction_id", UInt32),
                ("cause_detail", Utf8),
                ("effect_detail", Utf8),
                ("tts_header_text", Utf8),
                ("tts_description_text", Utf8),
                ("image_url", Utf8),
                ("image_media_type", Utf8),
                ("image_alternative_text", Utf8),
                ("active_periods_json", Utf8),
                ("communication_periods_json", Utf8),
                ("impact_periods_json", Utf8),
                ("header_text_translations_json", Utf8),
                ("description_text_translations_json", Utf8),
                ("url_translations_json", Utf8),
                ("tts_header_text_translations_json", Utf8),
                ("tts_description_text_translations_json", Utf8),
                ("cause_detail_translations_json", Utf8),
                ("effect_detail_translations_json", Utf8),
                ("image_alternative_text_translations_json", Utf8),
                ("image_localized_images_json", Utf8),
                ("trip_start_time", Utf8),
                ("trip_start_date", Utf8),
                ("trip_schedule_relationship", Int32),
                ("trip_modified_trip_modifications_id", Utf8),
                ("trip_modified_trip_affected_trip_id", Utf8),
                ("trip_modified_trip_start_date", Utf8),
                ("trip_modified_trip_start_time", Utf8),
            ],
            Self::TripModifications => &[
                ("selected_trips_json", Utf8),
                ("start_times_json", Utf8),
                ("service_dates_json", Utf8),
                ("modifications_json", Utf8),
            ],
            Self::Shapes => &[("shape_id", Utf8), ("encoded_polyline", Utf8)],
            Self::TripUpdatePolls
            | Self::TripUpdateStates
            | Self::TripUpdateStopOutcomes
            | Self::TripUpdateSnapshots => unreachable!("reduced tables have their own schema"),
            Self::Stops => &[
                ("stop_id", Utf8),
                ("stop_code_translations_json", Utf8),
                ("stop_name_translations_json", Utf8),
                ("tts_stop_name_translations_json", Utf8),
                ("stop_desc_translations_json", Utf8),
                ("stop_lat", Float32),
                ("stop_lon", Float32),
                ("zone_id", Utf8),
                ("stop_url_translations_json", Utf8),
                ("parent_station", Utf8),
                ("stop_timezone", Utf8),
                ("wheelchair_boarding", Int32),
                ("level_id", Utf8),
                ("platform_code_translations_json", Utf8),
            ],
        };
        let mut fields = vec![
            Field::new("source_file", Utf8, false),
            Field::new("feed_url", Utf8, false),
            Field::new("feed_timestamp", UInt64, true),
            Field::new(
                "fetch_timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("entity_id", Utf8, false),
        ];
        fields.extend(
            payload
                .iter()
                .map(|(name, ty)| Field::new(*name, ty.clone(), true)),
        );
        fields.extend([
            Field::new("feed_version", Utf8, true),
            Field::new("incrementality", Int32, true),
            Field::new("is_deleted", Boolean, true),
        ]);
        Arc::new(Schema::new(fields))
    }
}
