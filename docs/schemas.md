# Parquet schema v1

The column names, Arrow types and nullability are declared in [schema.rs](../src/archive/schema.rs).
The collector partitions by agency and UTC date of the **scheduled** observation.
The manifest is the commit record.

```text
manifests/parquet/v1/agency=AGENCY/date=YYYY-MM-DD/GENERATION.json
parquet/v1/TABLE/agency=AGENCY/date=YYYY-MM-DD/GENERATION-PART.parquet
```

A generation is a cumulative view of one agency and day at a journal sequence
boundary. Each manifest identifies its first and last sequence, attempt and valid
capture counts, and the ordered shards for each table. Each shard entry includes
its object key, byte length, SHA-256 and row count. Empty tables have a schema
and a zero-row shard. Read the committed generation with the largest
`last_sequence` for the agency and date. Older generations may still exist.
A later journal entry for that scheduled date creates a new generation when the
compactor next processes the date. Install and validate its dependencies before
publishing the manifest.

New generations declare `"layout": "replay_only"` and contain the two exact-replay
tables below. A manifest without `layout` uses the original full schema, which
includes the extra entity and analytical tables. Existing full generations remain
readable. For observation-level analysis on newer dates, use the
[compatible projections](compatibility.md). Agencies with the flag on get
[reduced trip updates](reduced-trip-updates.md) in place of `trip_updates`;
the replay tables keep every trip update response either way.

## Capture identity and time

| Table | Grain and fields |
| --- | --- |
| `captures` | One row per durable polling attempt, including missed slots, errors, 304s and valid empty feeds. Holds attempt ID, journal sequence, agency, endpoint, configuration version, timing, outcome, HTTP and publisher metadata, payload length/hash, and nullable `body_id`. |
| `snapshot_bodies` | Exact decoded HTTP response bytes for every distinct valid body in a bounded input batch. `body_id` equals the sequence where that body's bytes first appeared in the batch. Includes the protobuf header, entities, extensions and unknown fields. |
A valid capture with zero entities has `entity_count=0` and a body reference.
An unsuccessful capture has a null body reference. A 304 creates its own capture
while referencing the observed content. Body IDs are scoped to the manifest
generation. `scheduled_at`, `started_at` and `completed_at` are UTC epoch
milliseconds. GTFS-Realtime header and entity timestamps are publisher-supplied
UTC epoch seconds.
Service dates and start times retain the publisher's GTFS strings, including
GTFS times beyond midnight. A trip instance can include `trip_id`,
`start_date` and `start_time`, depending on source presence.

## Legacy full layout

The original layout included the ordered `snapshot_entities` membership table,
which joins `capture_sequence` to `captures.sequence` and `state_id` to
`entity_states` and the typed tables below. State IDs are scoped to a generation.
The zero-based membership ordinal preserves duplicates and source order.
`entity_states` stores each distinct entity within its input batch, including
the entity ID, nullable deletion flag, first sequence and serialized entity.

| Table | Fields and relationships |
| --- | --- |
| `vehicle_positions` | State ID, vehicle and trip descriptors, timestamp, coordinates, bearing, odometer, speed, stop reference, status, congestion and occupancy. |
| `vehicle_carriages` | Zero-based carriage ordinal, identifiers, occupancy and publisher carriage sequence, keyed by vehicle state. |
| `trip_updates` | State ID, trip and vehicle descriptors, timestamp, delay, trip properties and stop update count. This layout leaves the benchmark's nested-stop binary column null. |
| `stop_time_updates` | State ID and original stop ordinal, trip instance, stop reference and relationship, departure occupancy, and separately nullable arrival and departure times, scheduled times, delay and uncertainty. |
| `alerts` | State ID, entity ID and alert cause, effect and severity codes. |
| `alert_periods` | Alert state, period field name, ordinal, start and end. |
| `alert_selectors` | Alert state, ordinal, selectors and trip descriptor. |
| `alert_translations` | Alert state, translated source field, ordinal, language and text. |
| `alert_images` | Alert state, ordinal, language, localized URL and media type. |

Optional scalar projection fields read protobuf presence directly. Null means
absent and explicit false, zero, empty strings and default enum values retain
their values. A nested message can be present while its projected scalar fields
are all absent. The exact body and entity fallback retain that distinction,
unprojected structures such as trip modifications, and publisher-specific
extensions. Unknown enum values decoded by the protobuf runtime retain their
numeric code. The projection preserves the published coordinate precision.

Typed position and trip states sort within bounded input batches by entity and
trip instance. Stops sort by trip instance, stop and observation time. Child
ordinals retain source order independent of physical sorting.

Both archive layouts use Zstandard level 3 and plain encoding. The compactor pages journal
records and limits each batch to 32 attempts and 8 MiB of body data, with an
individual configured-size response allowed its own batch. It flushes bounded
Parquet row groups and rolls table files around 128 MiB. Sparse tables may
produce much smaller daily files.

Static GTFS has its own immutable schedule ZIPs, typed version index and
retrieval evidence. See [the static GTFS runbook](static-gtfs.md).

## Verify and reconstruct

Keep the restored files and manifest at their archive-relative paths under the
same directory. `validate` checks file hashes, schemas, row counts, coverage and
the bytes and protobuf metadata of each valid body. For the legacy layout it
also verifies each snapshot's ordered membership and entity fallback.
`reconstruct` returns the bytes of the valid decoded HTTP response for an
attempt, including a valid empty response or a 304's referenced body.

```sh
gtfsrt-archive validate RESTORE_DIR/MANIFEST_KEY
gtfsrt-archive reconstruct RESTORE_DIR/MANIFEST_KEY ATTEMPT_ID result.pb
```

The storage retention gate separately requires verified remote commit and
restore coverage. Quarantined bodies remain in the quarantine archive.
