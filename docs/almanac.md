# Transit Almanac integration

Schedule publication reads version metadata and ZIPs from `static/` in B2.
Set `ARCHIVE_PUBLISH_COMPATIBLE_SCHEDULES=true` on the collector to publish
through its supervised maintenance worker using its existing B2 access. The
worker refreshes the catalog after uploads on startup and every three hours
when its maintenance queue and disk space permit. The first run can backfill
archived versions. Later runs reuse verified versions and publish new captures.

The standalone `gtfsrt-archive compatible-schedules` command provides the same
operation for a Railway cron service with dedicated credentials and scratch
space. Run one publisher per B2 destination.

The publisher writes the eight supported GTFS schedule tables as UTF-8
Parquet, preserving IDs, blank values and hours beyond 24:00. It writes an
immutable version directory keyed by the original ZIP checksum and projection
format. It publishes `metadata.json` with checksums after verifying every
table, then refreshes the browser catalog. Each table is capped at Almanac's
64 MiB download limit. A table that exceeds it gets a second pass with larger
Parquet row groups and stronger Zstandard compression. Both encodings preserve the
original fields and row order. A failed version stays out of the catalog and can be
retried independently.

```text
compat/v1/schedules.json
compat/v1/schedules/base64url={schedule-url}/_feed_digest=v1:{digest}/
    metadata.json
    agency.parquet, routes.parquet, stops.parquet, trips.parquet, stop_times.parquet
    shapes.parquet, calendar.parquet, calendar_dates.parquet (when present)
```

The catalog groups versions by the exact schedule URL used in `feeds.parquet`.
It keeps the original `date_retrieved` and compact `YYYYMMDD` date bounds.
Use `feed_info.txt` coverage when available and archived calendar bounds for
missing dates. Almanac selects a covering version for the local service day
and uses the exported calendars and exceptions when evaluating trips.

## Railway configuration

Both commands use `ARCHIVE_S3_BUCKET`, `ARCHIVE_S3_ENDPOINT` and
`ARCHIVE_S3_REGION`. Keep object-storage credentials in service variables.

| Service command | Credentials | Location |
| --- | --- | --- |
| `gtfsrt-archive compatible-schedules` | `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` with read and write access to `compat/v1/schedules`. Set `ARCHIVE_STATIC_READ_ACCESS_KEY_ID` and `ARCHIVE_STATIC_READ_SECRET_ACCESS_KEY` for a dedicated reader of `static/`. | Cron service alongside the archive collector |
| `gtfsrt-archive serve-compatible` | `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` with read access scoped to `compat/v1/`. Set `ARCHIVE_GATEWAY_TOKEN` to a random server-to-server token of at least 32 ASCII characters. | Private service alongside Almanac's Caddy host, in the same Railway environment |

The publisher uses the destination credentials to read static history when the
dedicated reader variables are absent. The gateway listens on `PORT` (default
8080), accepts `--bind` for local tests, and provides `/health`. Archive
requests require `Authorization: Bearer <token>` and support `GET`, `HEAD` and
single byte ranges. The route allowlist covers the inventory, feed and schedule
catalogs, agency/day commits, immutable vehicle positions and projected static
tables.

Mount the gateway under `/archives/gtfsrt-archive/` on the Almanac origin.
Apply viewer authentication before setting the upstream authorization header.
For example, put this Caddy handler before the site's file server.

```caddyfile
handle_path /archives/gtfsrt-archive/* {
    basic_auth {
        {$ALMANAC_ARCHIVE_USER} {$ALMANAC_ARCHIVE_PASSWORD_HASH}
    }
    reverse_proxy http://{$ARCHIVE_GATEWAY_HOST}:8080 {
        header_up Authorization "Bearer {$ARCHIVE_GATEWAY_TOKEN}"
    }
}
```

After authenticating to the archive route, register the source in Almanac's
`archive-sources.json` with `id` set to `gtfsrt-archive` and `schedules` set to
`true`. Use the app's Data & methods page to clear previously saved GPS results
for a day you want to reanalyze with schedules. Verify an agency service day
that spans two UTC files, an authenticated range response, and the resulting
schedule selection and trip match in Data & methods.

## Public archive

Set `ARCHIVE_GATEWAY_PUBLIC_POLICY=config/public-archive.json` on the private
reader to enable its separate `/public/compat/v1/` API. Caddy routes anonymous
Almanac requests to this API and injects the reader token. The reader still
requires the token, and the B2 bucket should remain private. Give the reader
only bucket-scoped read access to `compat/v1/`.

The policy names the exact realtime feed URLs, schedule URLs, providers, and
public terms links where available. New or changed feed endpoints require an
explicit policy entry before publication. CTA publishes combined bus and rail
vehicle positions, trip updates, and service alerts alongside its schedules.
The CTA day manifest also lists trip modifications and realtime shapes when
the trip-update feed supplies them. Feeds with
[reduced trip updates](reduced-trip-updates.md) list the four reduced tables
in `additional_tables`, all four or none. Inventory totals count the primary
table for each feed.
Its public feed identifiers omit the API key used for collection.
The owner confirmed on 2026-12-02
that direct permissions cover all configured agencies, including anonymous
downloads of Pittsburgh data. A missing public terms link does not imply that
the data is unrestricted; consult the relevant agreement before reuse. The
reader permits the precise query-bearing Avail and legacy HTTP identifiers in
this policy as catalog metadata, while continuing to reject other query strings
and HTTP URLs. It never fetches those identifiers.

Public catalogs and commits return only selected metadata from the upstream
objects. The route admits GET and HEAD on the catalog, approved commits,
approved immutable realtime Parquet, and approved versioned schedule tables.
Raw captures, private catalogs and storage manifests stay private. Responses
support a single HTTP byte range and bound concurrent reads and object sizes.

The [Cloudflare mirror](../deploy/cloudflare/README.md) copies this approved
namespace to the public download hostname. It reads through the filtered
endpoint and uses R2 bindings for writes. Transit Almanac uses R2 for its
public archive page and analysis.
