# gtfsrt.io-compatible query archive

The application remains a Rust binary: collection, protobuf decoding, Parquet
writing, scheduling, S3 uploads, checksums and publication run in Rust. It does
not run Dagster, Python, DuckDB, or a separate database service. SQLite is an
embedded journal; the container also contains native compression/database
libraries and ordinary OS utilities.

The interoperability reference is Jarvus Innovations' GTFS Realtime Archiver,
commit `a634bbb5bc5048e090750599c2c624461474bc39`. Its implementation is AGPL-3.0.
This project independently implements its published data interface; upstream
Python source is not distributed in this application's runtime.

- [Published artifact contract](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/specs/behaviors/published-artifacts.md)
- [Schemas](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/src/dagster_pipeline/defs/assets/schemas.py)
- [Compaction behavior](https://github.com/JarvusInnovations/gtfs-realtime-archiver/blob/a634bbb5bc5048e090750599c2c624461474bc39/specs/behaviors/compaction.md)

The [Almanac integration](almanac.md) describes versioned static schedules and
the authenticated browser read path.

## Private B2 layout

```text
compat/v1/feeds.parquet
compat/v1/inventory.json
compat/v1/{table}/date=YYYY-MM-DD/base64url={encoded-feed-url}/data.parquet
compat/v1/commits/agency={id}/date=YYYY-MM-DD/manifest.json
compat/v1/generations/{generation}/{table}/date=.../base64url=.../data.parquet
manifests/compat/v1/agency={id}/date=YYYY-MM-DD/{generation}.json
```

All objects remain private. Query with the bucket's S3-compatible endpoint and
an authorized read key. `feeds.parquet` maps feed URL partitions to agencies;
filter that catalog first to discover an agency's files. Use the primary table
paths rather than a recursive glob over `compat/v1`, which also contains the
immutable generation copies.

The six compatible tables are `vehicle_positions`, `trip_updates`,
`service_alerts`, `trip_modifications`, `shapes`, and `stops`. Their column order,
types and nullability are checked against a pinned upstream contract fixture.
Vehicle rows represent each observed vehicle; trip-update rows expand stop-time
updates and preserve a base row when no stop updates exist; alert rows expand
informed entities and retain a base row when none exist. Auxiliary structures
use the upstream JSON-string fields.

An agency with the `reduced_trip_updates` flag gets four smaller tables in
place of `trip_updates` from the flag's start date: `trip_update_polls`,
`trip_update_states`, `trip_update_stop_outcomes` and
`trip_update_snapshots`. They aren't part of the upstream contract. See
[reduced trip updates](reduced-trip-updates.md) for the flag, the columns and
example queries.

Repeated successful snapshots remain repeated rows. Compression and dictionary
encoding reduce physical bytes; they do not erase observation times. Failed and
valid empty polls remain in the lossless `captures` ledger. Exact payload bytes,
unknown protobuf fields, and unprojected extensions remain in the lossless
archive. A compatible table is an analytical projection, not a lossless replay
format by itself.

Partitions use the actual request-start UTC date; `fetch_timestamp` is a UTC
microsecond timestamp. Exports combine the current and preceding scheduled-day
source manifests so a delayed request at midnight is assigned correctly.
Automatic exports begin after the fetch day becomes eligible for the nightly
Parquet compaction batch at 2 a.m. Central the following day.
`source_file` is a logical upstream-shaped observation identifier. It does not
promise a separately stored `.pb` object at that path; reconstruct original bytes
using the lossless archive and its attempt identifiers.

Feed identity includes the complete configured URL, including ordinary query
parameters. MyAvail's `FeedLabel` and `FeedType` distinguish different feeds.
Authentication belongs in environment-backed headers. Changing a URL or feed
type requires a new feed ID; startup rejects identity reuse before collection.

## Publication and recovery

The worker first writes deterministic immutable files and a manifest. Uploads
receive receipts only after SHA-256 read-back verification. Publication also
requires committed lossless source-manifest receipts and the exact source
generation set. B2 then copies the immutable objects to the familiar canonical
names without sending a second payload from Railway. Each copy is read back and
verified before its agency/day commit and inventory are published.

Canonical names are mutable conveniences. Object storage cannot atomically swap
an entire set of files: a reader of canonical paths during replacement may see
a mixed generation. For a consistent query, read the agency/day commit and use
its immutable `files[].path` values. Interrupted publication retries safely.
Superseded canonical aliases may receive delete markers when a newer projection
has no corresponding table; immutable generations and raw history are retained.
Changing the `reduced_trip_updates` flag re-exports exactly the days whose
format it changes, which is how a day switches between `trip_updates` and the
reduced tables.

Compatible output and restored source staging respect the 15% volume reserve.
Uploads above 8 MiB use bounded multipart chunks. A compatible file is limited
to the conservative single-copy size bound; an oversized feed-day fails closed
and keeps source data. Source files are retained until both possible fetch-day
generations cover the scheduled day. One blocked agency does not prevent
preparing or publishing other agencies.

```sh
gtfsrt-archive compatible-export
gtfsrt-archive upload
gtfsrt-archive compatible-publish
```

These commands are also part of `run`'s supervised maintenance worker. Manual
export and publication obtain the maintenance lock; do not run them against the
live journal while its worker owns that lock.

See [local retention](local-retention.md) for seven-day packed-source retention
and [costs](costs.md) for capacity and cost assumptions.
