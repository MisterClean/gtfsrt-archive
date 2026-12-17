# gtfsrt-archive

[![CI](https://github.com/MisterClean/gtfsrt-archive/actions/workflows/ci.yml/badge.svg)](https://github.com/MisterClean/gtfsrt-archive/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](Cargo.toml)

**A lightweight, memory-safe archiver for GTFS-Realtime feeds.**

Transit agencies publish GTFS-Realtime as a stream of snapshots. Each response
replaces the last one, and most publishers keep no history. gtfsrt-archive keeps
every response. It polls each feed on a fixed 30-second schedule and writes every
response to disk durably before counting it as captured. Each day becomes a
verified, byte-exact archive and query-ready Parquet in S3-compatible object
storage.

It is one Rust binary with an embedded SQLite journal. You don't need a database
server, message queue, workflow orchestrator, or Python runtime. Since November
2026 it has archived 22 US transit agencies around the clock from a single
container, and the results are published as an [open dataset](#explore-the-public-archive).

## Highlights

- **Lightweight.** Production archives 67 feeds from one container with one
  persistent volume.
- **Memory-safe and bounded.** The crate forbids `unsafe`. The only C code is
  in widely used dependencies: SQLite, Zstandard and the TLS crypto library.
  Response bodies, decompression output, schedule ZIPs, Parquet batches and
  upload parts all have hard size limits. Heavy maintenance runs in a separate
  lower-priority process with its own 768 MiB address-space limit, and Linux is
  told to prefer killing that process over the collector.
- **Every slot is accounted for.** Each scheduled poll produces a record: a
  success, a `304` unchanged response, a categorized failure, or an explicit gap
  (`offline`, `backoff`, `scheduler_delay`, `disk_pressure` or `shutdown`). The
  collector doesn't send catch-up bursts after an outage or invent snapshots to
  fill one.
- **Lossless.** It stores the exact decoded response bytes, so you can replay
  any observation byte for byte. Unknown fields, agency extensions, empty feeds
  and repeated identical responses are all kept.
- **Crash-safe.** A capture is acknowledged only after its body is fsynced and
  its record is committed to SQLite (WAL mode, `synchronous=FULL`). Tests kill
  the process with SIGKILL at each write boundary.
- **Verified, never destructive.** Every upload is read back and checked against
  its SHA-256 before it counts, and manifests are published after the files they
  list. The archiver never deletes archived history. It removes local copies
  only after remote coverage and a restore audit pass.
- **Query-ready.** Nightly Parquet uses the same tables as
  [gtfsrt.io](https://gtfsrt.io) (`vehicle_positions`, `trip_updates`,
  `service_alerts` and others), partitioned by UTC date and feed URL. DuckDB,
  Polars and Spark can read it directly.
- **Schedules included.** Static GTFS ZIPs are versioned by content hash, with
  a record of where and when each was retrieved. You can match historical
  realtime data to the schedule that was in effect at the time.

## Contents

- [Quick start](#quick-start)
- [Explore the public archive](#explore-the-public-archive)
- [How it works](#how-it-works)
- [Guarantees](#guarantees)
- [The archive](#the-archive)
- [Configuration](#configuration)
- [Commands](#commands)
- [Monitoring](#monitoring)
- [Deployment](#deployment)
- [Resource footprint](#resource-footprint)
- [Covered agencies](#covered-agencies)
- [Project status](#project-status)
- [Documentation](#documentation)
- [Development](#development)
- [Acknowledgements and license](#acknowledgements-and-license)

## Quick start

You need Rust 1.89 or newer and a C compiler (for the bundled SQLite and
Zstandard). CI and the Docker image pin Rust 1.99.0. Protobuf bindings are
generated in pure Rust and TLS uses rustls, so you don't need `protoc`, OpenSSL
or a database server.

```bash
git clone https://github.com/MisterClean/gtfsrt-archive.git
cd gtfsrt-archive
cargo build --release --locked
```

To put `gtfsrt-archive` on your `PATH`, you can also run
`cargo install --locked --path .`.

Validate the feed manifest. This makes no network requests.

```bash
./target/release/gtfsrt-archive validate-config
```

```text
23 agencies, 71 configured feeds; 11 active feeds (Canary)
```

Start archiving the default `canary` profile into `./data`:

```bash
./target/release/gtfsrt-archive run
```

You don't need cloud credentials to try it. Without them, the archiver logs that
it has no remote backup and keeps everything on local disk. To collect all 70
enabled feeds, add `--profile all`.

In another terminal, check what it's doing:

```bash
./target/release/gtfsrt-archive status
```

```bash
curl -s localhost:8080/health
```

Stop it with Ctrl-C or SIGTERM. The journal stays consistent, and when you
restart, the time it was down is recorded as `offline` gaps.

### With Docker

```bash
docker build -t gtfsrt-archive .
```

```bash
docker run -d --name gtfsrt-archive \
  -v gtfsrt-data:/data -p 8080:8080 \
  gtfsrt-archive
```

The image runs `gtfsrt-archive run` on the `canary` profile with its data
directory at `/data`. Add `-e ARCHIVE_PROFILE=all` to collect every feed. To
upload to object storage, also pass the
[storage variables](#environment-variables).

## Explore the public archive

The query tables for 22 agencies are mirrored to
`https://data.transitalmanac.app/compat/v1/`, with history starting on
November 14, 2026.

There are two entry points:

- [`inventory.json`](https://data.transitalmanac.app/compat/v1/inventory.json)
  lists one entry per feed, with its date range, row count and size.
- `commits/agency=<id>/date=<YYYY-MM-DD>/manifest.json` lists the immutable
  files for one agency and day, with their checksums and row counts.

This DuckDB query reads one day of MBTA vehicle positions over HTTPS:

```sql
SET VARIABLE vehicle_positions = (
  SELECT 'https://data.transitalmanac.app/' || f.path
  FROM read_json_auto('https://data.transitalmanac.app/compat/v1/commits/agency=mbta/date=2026-12-01/manifest.json') AS m,
       unnest(m.files) AS t(f)
  WHERE f.table = 'vehicle_positions'
);

SELECT route_id,
       count(DISTINCT vehicle_id)      AS vehicles,
       count(DISTINCT fetch_timestamp) AS polls,
       count(*)                        AS observations
FROM read_parquet(getvariable('vehicle_positions'))
GROUP BY route_id
ORDER BY observations DESC
LIMIT 5;
```

```text
┌──────────┬──────────┬───────┬──────────────┐
│ route_id │ vehicles │ polls │ observations │
├──────────┼──────────┼───────┼──────────────┤
│ Red      │       30 │  2560 │        46001 │
│ Green-D  │       91 │  2566 │        37586 │
│ Orange   │       33 │  2484 │        35550 │
│ Green-E  │       75 │  2526 │        34703 │
│ 66       │       62 │  2572 │        31947 │
└──────────┴──────────┴───────┴──────────────┘
```

For scale, MBTA's trip updates for that day are 71.8 million stop-level rows in
a single 474 MB file.

Each publisher's terms still apply to its data.
[`config/public-archive.json`](config/public-archive.json) links each
publisher's terms where they're known. If a link is missing, the data isn't
necessarily unrestricted.

## How it works

```text
GTFS-RT endpoints
  │   fixed 30-second UTC slots · stable per-feed offsets · bounded concurrency
  ▼
collector             fetch → decode → validate protobuf → fsync body → commit record
  │
  ▼
data/ (one persistent volume)
  archive.sqlite      SQLite WAL journal with one row per scheduled slot
  payloads/           Zstandard response bodies, addressed by SHA-256
  outbox/             archive objects, laid out exactly as in the bucket
  │
  ▼
maintenance worker    separate process · nice 10 · 768 MiB address-space limit
  every 5 minutes     pack raw blocks → upload → read back and verify SHA-256
  after UTC close     certify raw inputs → import verified nightly results
  daily               static GTFS check · restore audit · verified local cleanup
  │
  ▼
S3-compatible bucket (Backblaze B2 in production)
  raw/  quarantine/  control/  parquet/  compat/  static/  manifests/  validation/
  ↕
archive-nightly       separate Railway cron service with its own /work volume
  nightly             rebuild from B2 → replay and compatible Parquet → daily report
```

`run` starts the collector, the `/health` listener, and a supervisor for the
maintenance worker. If the worker crashes, the supervisor restarts it with
backoff (up to 60 seconds) while collection continues.

### Collection

- **Fixed slots.** Each feed is due every `interval_seconds`, offset by a stable
  hash of its ID so requests spread across the interval. Slots come from the
  clock, not from when the previous request finished.
- **Bounded requests.** Each feed has at most one request in flight, with 16
  requests at a time overall and 4 per host. Requests have a 5-second connect
  timeout, a 20-second total deadline and a 16 MiB body limit. The client
  doesn't retry: the next slot is the retry.
- **No late requests.** If a request can't start within 5 seconds of its slot,
  the collector records a `scheduler_delay` gap instead of sending it late.
- **Backoff.** After three consecutive failures, the collector backs off
  exponentially, up to 15 minutes. HTTP 429 responses wait at least 60 seconds,
  and `Retry-After` headers are honored. Slots skipped during backoff are
  recorded as `backoff` gaps.
- **Validation.** HTTP content encodings (gzip, deflate, br, zstd) are decoded
  within a fixed size budget. Each body is parsed as a GTFS-Realtime
  `FeedMessage`, and the header, entity count and vehicle timestamps are
  recorded. Bodies that fail to parse are kept, in quarantine.
- **Durability.** The body is compressed with Zstandard level 3, fsynced, and
  linked into the content-addressed spool. Then the capture record and the
  feed's retry state are committed in one SQLite transaction.
- **Restarts.** Attempts that were in flight when the process stopped are
  recorded as `interrupted`. Live polling resumes immediately. The time the
  process was down is filled in as `offline` gaps by a background task, in
  small batches.
- **Disk safety.** When free space gets low, the collector stops starting new
  requests and records `disk_pressure` gaps, so it always has room left to
  commit to the journal. New exports and compaction pause when free space
  falls below 15%, while uploads continue.
- **Request safety.** Publisher hostnames must resolve to public IP addresses,
  and URLs with IP-address hosts are rejected. Credentials never follow a
  redirect to another origin, and redirects from HTTPS to plain HTTP are
  refused.

### Maintenance

- **Every five minutes**, the worker freezes the latest committed sequence and
  exports through it. A manifest lists every attempt, including failures and gaps.
  The [v2 writer](docs/runbooks.md#verify-v2-raw-bundles) combines feeds by
  scheduled UTC day and validity, targeting 8 MiB per object. Each independent
  Zstandard level-9 block covers up to four observations of one feed. The
  worker streams each distinct body once per block through a 64 KiB buffer,
  checking the original length and SHA-256. The uploader reads back
  and verifies every dependency before publishing the manifest and recording
  its own verification receipt.
- **At 2 a.m. America/Chicago** (3 a.m. on the spring-forward day), the
  collector can certify the previous UTC day. The separate `archive-nightly`
  service checks the certified attempts against B2 and produces three outputs.
  1. Each agency-day gets an immutable *replay Parquet* generation with
     all captures and the exact valid bodies. Its manifest is written last.
  2. The replay data is projected into the *gtfsrt.io-compatible tables* by
     fetch date. The nightly service uploads these as an immutable generation, copies
     them to their canonical names in the bucket, verifies them, and then
     publishes the agency-day commit and the inventory.
  3. A daily quality report covers every feed's outcomes, freshness,
     compression, upload volume and schedule linkage.
- **Each UTC day**, the worker downloads a sample of committed objects,
  decodes it, and reconstructs one capture byte for byte from Parquet. That
  audit is required before any local cleanup.
- **Static GTFS** schedules are checked at startup and then daily, or on each
  agency's own interval.

A late capture for a day that is already compacted produces a new cumulative
generation. Earlier generations stay readable.

## Guarantees

What the archiver promises:

- A capture counts as durable only after its body is fsynced and its record is
  committed.
- Every scheduled slot is accounted for in the journal, as an observation, a
  failure or a gap with a reason.
- Every uploaded object is verified by length and SHA-256 before the archiver
  relies on it. If an existing remote object differs, the upload is rejected
  and the remote object is left unchanged.
- Readers see only committed generations, because manifests and commits are
  published after the files they reference.
- Local data is removed only after its remote copies are committed and
  re-verified and a restore audit has passed. Unuploaded data is never removed
  to free disk space.
- Only one collector and one maintenance worker can run against a data
  directory. File locks enforce this.
- Secrets come from the environment, never from configuration files or archived
  URLs. A feed's identity in the catalog is its credential-free configured URL.

What it deliberately doesn't do:

- It never deletes archived history. Raw deletion is disabled, and
  `retention` only reports which objects would be eligible. The only remote
  objects it removes are superseded canonical query aliases under
  `compat/v1/`. The immutable generations behind them are kept.
- It never backfills realtime data it didn't observe. Missed slots stay missing
  and say why.
- It doesn't make data fresher than the publisher's. Polling faster than a
  feed updates produces repeated observations, and they're labeled as repeats.
- It doesn't scale horizontally. Each journal has exactly one collector.

## The archive

### Layers

| Layer | Contents | Use it for |
| --- | --- | --- |
| **Raw packs** | Exact bodies in framed Zstandard blocks, with a manifest of every capture record | Disaster recovery and independent byte-exact replay |
| **Replay Parquet** | `captures` (every attempt, including gaps and errors) and `snapshot_bodies` (exact bytes) per agency and day | Auditing coverage and reconstructing any observation |
| **Compatible Parquet** | One row per observed vehicle, stop-time update or alert entity, in the gtfsrt.io schemas | Analysis in DuckDB, Polars, Spark and similar tools |
| **Static GTFS** | Original schedule ZIPs and metadata, keyed by SHA-256 | Interpreting historical realtime data |

The compatible tables are a projection. Unknown fields and unprojected
extensions live in the replay and raw layers.

### Object layout

Raw v1 objects remain readable for recovery. New raw objects use v2. Replay
and compatible paths keep their own version numbers so existing readers,
including the Cloudflare gateway, continue to use the same URLs.

```text
raw/v1/feed=<feed>/date=<YYYY-MM-DD>/<sha256>.gtfr.zst             valid bodies
quarantine/v1/feed=<feed>/date=<YYYY-MM-DD>/<sha256>.gtfr.zst      invalid bodies, kept separately
manifests/raw/v1/<first-seq>-<last-seq>-<sha256>.json.zst          capture records for a sequence range
raw/v2/date=<YYYY-MM-DD>/<first-seq>-<part>-<sha256>.gtfr.zst      valid cross-feed bundle
quarantine/v2/date=<YYYY-MM-DD>/<first-seq>-<part>-<sha256>.gtfr.zst
manifests/raw/v2/<first-seq>-<last-seq>-<sha256>.json.zst          attempts and frame index
parquet/v1/<table>/agency=<id>/date=<YYYY-MM-DD>/<gen>-<part>.parquet
manifests/parquet/v1/agency=<id>/date=<YYYY-MM-DD>/<gen>.json       replay generation commit
compat/v1/<table>/date=<YYYY-MM-DD>/base64url=<feed-url>/data.parquet
compat/v1/generations/<gen>/…                                       immutable copies of the above
compat/v1/commits/agency=<id>/date=<YYYY-MM-DD>/manifest.json       consistent agency-day snapshot
compat/v1/feeds.parquet · inventory.json · schedules.json           catalogs
static/<agency>/versions/<sha256>/{feed.zip,metadata.json}          schedule versions
static/<agency>/checks/…                                            every schedule check
validation/…                                                        health, restore audits, daily reports
```

The local `data/outbox/` directory uses exactly the same keys. Read through
commits and manifests rather than bucket listings, because superseded or
partially published generations can coexist with current ones. The
compatible layer's six tables are `vehicle_positions`, `trip_updates`,
`service_alerts`, `trip_modifications`, `shapes` and `stops`.

### Time

- Collector times (`scheduled_at`, `started_at`, `completed_at`) are UTC Unix
  milliseconds. Publisher timestamps are stored separately and are never mixed
  with collector times.
- Replay Parquet is partitioned by the UTC date of the scheduled slot. The
  compatible tables are partitioned by the UTC date the request started, and
  `fetch_timestamp` is UTC microseconds.
- GTFS service dates and times keep the publisher's strings, including times
  past `24:00:00`.

To verify a restored generation and replay a single observation:

```bash
gtfsrt-archive validate RESTORE_DIR/MANIFEST_KEY
```

```bash
gtfsrt-archive reconstruct RESTORE_DIR/MANIFEST_KEY ATTEMPT_ID observation.pb
```

## Configuration

### Feed manifest

[`config/feeds.toml`](config/feeds.toml) lists every agency and every expanded
feed URL. The process won't start if the manifest doesn't validate.
Validation checks expected counts, duplicate IDs and URLs, HTTPS use, header
safety and URL shape.

```toml
version = "2026-12-17.1"   # bump on every change; recorded on each capture

[expected]                 # counts include disabled entries
agencies = 23
vehicle_positions = 24
trip_updates = 24
alerts = 23

[collector]
user_agent = "gtfsrt-archive/0.1 (+https://github.com/MisterClean/gtfsrt-archive)"
connect_timeout_seconds = 5
request_timeout_seconds = 20
max_concurrent_requests = 16
max_requests_per_host = 4
max_response_bytes = 16777216

[[agencies]]
id = "mbta"
name = "MBTA"
canary = true              # included in the default `canary` profile

[agencies.static_gtfs]
url = "https://cdn.mbta.com/MBTA_GTFS.zip"

[[agencies.feeds]]
id = "mbta-vp"
kind = "vehicle_positions" # vehicle_positions | trip_updates | alerts
url = "https://cdn.mbta.com/realtime/VehiclePositions.pb"
interval_seconds = 30
```

Feed options:

| Key | Default | Meaning |
| --- | --- | --- |
| `id` | required | Stable, path-safe ID (lowercase letters, digits, `-`, `_`). Never reuse an ID for a different URL. |
| `kind` | required | `vehicle_positions`, `trip_updates` or `alerts` |
| `url` | required | The full feed URL, including any query string. Must be HTTPS unless `allow_insecure_http = true`. |
| `interval_seconds` | `30` | Polling interval |
| `enabled` | `true` | Set to `false` to stop polling this feed without removing it from the manifest |
| `conditional` | `false` | Send `If-None-Match` and `If-Modified-Since`. A `304` is recorded as `unchanged` and references the previous body. |
| `headers` | `{}` | Fixed request headers. Credential headers are rejected here; use `headers_from_env`. |
| `headers_from_env` | `{}` | Header name → environment variable name (HTTPS only) |
| `query_from_env` | `{}` | Query parameter → environment variable name (HTTPS only; redirects disabled) |
| `allow_insecure_http` | `false` | Allow plain HTTP for legacy publishers |

Agency options are `id`, `name`, `enabled`, `canary`, and a `static_gtfs`
table. The `static_gtfs` table takes `url`, `enabled`, `check_interval_seconds` (default
86400), `max_download_bytes` (default 128 MiB), `max_expanded_bytes` (default
1 GiB), `headers`, `headers_from_env`, `redirect_origins`, and `backfill` (a
list of pinned historical ZIPs, each with its URL, retrieval time and SHA-256).

Here's a feed that needs an API key. The key never appears in the manifest or
the archive:

```toml
[[agencies.feeds]]
id = "example-vp"
kind = "vehicle_positions"
url = "https://example.com/gtfs-rt/VehiclePositions.pb"
query_from_env = { key = "EXAMPLE_GTFSRT_API_KEY" }
```

If the variable is missing, the collector skips that feed with a warning and
keeps collecting the others. The [onboarding runbook](docs/runbooks.md#add-a-publisher)
covers adding a publisher end to end.

### Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ARCHIVE_DATA_DIR` | `data` (`/data` in Docker) | The journal, spool and outbox (`--data-dir`) |
| `ARCHIVE_CONFIG` | `config/feeds.toml` | The feed manifest (`--config`) |
| `ARCHIVE_PROFILE` | `canary` | `canary` (agencies marked `canary = true`) or `all` (`--profile`) |
| `ARCHIVE_S3_BUCKET` | unset | Object storage bucket. If unset, the archiver runs in local-only mode. |
| `ARCHIVE_S3_ENDPOINT` | — | HTTPS S3 endpoint, for example `https://s3.us-west-004.backblazeb2.com` |
| `ARCHIVE_S3_REGION` | — | For example, `us-west-004` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | — | Bucket-scoped key with list, read and write access and **no delete** |
| `ARCHIVE_WORKER_MEMORY_MB` | `768` | Address-space limit for the maintenance worker, in MiB (Linux) |
| `ARCHIVE_LOCAL_RAW_DAYS` | `7` | Complete UTC days of packed raw data to keep locally (1–365) |
| `ARCHIVE_LOCAL_CACHE_DAYS` | `1` | Days to keep the verified spool and replay cache locally (1–365) |
| `PORT` | `8080` | Port for the `/health` listener (and for `serve-compatible`) |
| `RUST_LOG` | `info` | Log filter. Logs are JSON lines on stderr. |
| `MALLOC_ARENA_MAX` | `2` | Limits glibc allocator arenas. Set in the Docker image, and set for the worker on Linux. |

<details>
<summary>Variables for optional services</summary>

| Variable | Used by | Purpose |
| --- | --- | --- |
| `ARCHIVE_NIGHTLY_HANDOFF` | collector | First UTC capture date owned by nightly. The recorded date survives restarts. Without ownership the collector can still archive raw data. |
| `ARCHIVE_NIGHTLY_FROM` | nightly | Same first date, also accepted as `--from` |
| `ARCHIVE_READ_KEY_ID`, `ARCHIVE_READ_SECRET` | nightly | Read the private archive and certified input in B2 |
| `ARCHIVE_PUBLISH_COMPATIBLE_SCHEDULES` | `worker` | Publish the schedule Parquet catalog every three hours |
| `ARCHIVE_STATIC_READ_ACCESS_KEY_ID`, `ARCHIVE_STATIC_READ_SECRET_ACCESS_KEY` | `compatible-schedules` | Separate read-only key for `static/` |
| `ARCHIVE_GATEWAY_TOKEN` | `serve-compatible` | Bearer token, at least 32 ASCII characters |
| `ARCHIVE_GATEWAY_BIND` | `serve-compatible` | Listen address (defaults to all interfaces on `$PORT`) |
| `ARCHIVE_GATEWAY_PUBLIC_POLICY` | `serve-compatible` | Enables the filtered `/public/compat/v1/` API |

</details>

[`.env.example`](.env.example) lists the common variables. The binary doesn't
load `.env` files, so set the variables in your shell or your platform's
settings.

## Commands

Global flags: `--config`, `--data-dir`, `--profile`. Run `gtfsrt-archive <command> --help` for details.

| Command | What it does |
| --- | --- |
| **Run** | |
| `run` | Runs the collector, the supervised maintenance worker and `/health`. Use this in production. |
| `collect` | Runs the collector only: no uploads, compaction or health listener |
| `worker` | Runs the maintenance worker only. `run` normally starts it for you. |
| `validate-config` | Checks the manifest and prints feed counts. Makes no network requests. |
| `status` | Prints the health report from the journal. Read-only. |
| **Maintain** | |
| `export` · `upload` | Bundles new captures and verifies uploads of collector objects only |
| `compatible-schedules` | Publishes archived schedules as Parquet for browser clients |
| `cache-prune` · `rehydrate --date D` | Removes verified local copies, or restores an evicted day from the bucket |
| **Verify and restore** | |
| `restore KEY SHA256 OUT` | Downloads one object and verifies it before writing |
| `restore-audit` | Runs the daily sample audit now |
| `validate MANIFEST` | Checks a restored generation's hashes, schemas, row counts and coverage |
| [`verify-boundary`](docs/runbooks.md#verify-v2-raw-bundles) | Read back the last v1 page and up to two first v2 pages. Check sequence continuity, unique attempts, payloads and hashes. |
| [`nightly --once --publish --from YYYY-MM-DD`](docs/runbooks.md#run-the-independent-nightly-service) | Rebuilds certified days from B2 and publishes replay, compatible data and reports from the separate Railway service. |
| `nightly --once --shadow --from YYYY-MM-DD` | Rebuilds and compares certified results with read-only B2 access. Add `--rehearse` to repeat the first date from empty scratch. |
| [`verify-raw --date D`](docs/runbooks.md#verify-a-full-day-from-b2-raw-packs) | Rebuilds a closed UTC day's replay Parquet from B2 raw packs in temporary storage and verifies the published shards. Repeat `--date` to share a manifest scan. |
| `reconstruct MANIFEST ATTEMPT OUT` | Writes the exact bytes of one observation |
| `retention` | Dry run that lists which objects would be eligible for deletion, page by page. It never deletes anything. |
| **Static GTFS** | |
| `static` | Checks every schedule now |
| `static-import` | Imports a historical ZIP with its source URL, retrieval time and SHA-256 |
| `static-report MANIFEST` | Resolves trip and stop references against the archived schedules |
| **Serve and measure** | |
| `serve-compatible` | Authenticated read-only HTTP gateway for the compatible tables (GET, HEAD and byte ranges) |
| `benchmark` · `benchmark-live` | Compares compression and layout options on fixtures or on committed days |
| `cost` | Prints a cost-planning scenario from stated inputs |

Commands that write to the journal or outbox take the same locks as the
worker. If the worker is running, they exit with an error instead of
interfering. To run them, stop `run` first or work on a copy of the volume.

## Monitoring

`status` and `GET /health` return the same JSON report. It's computed from
the journal, so it reflects what was actually committed. Here's an abbreviated
example with illustrative values:

```json
{
  "timestamp": "2026-12-04T18:00:00Z",
  "attempts_last_24h": 195840,
  "outcomes_last_24h": { "success": 195522, "failed": 277, "skipped": 41 },
  "gap_categories_last_24h": { "offline": 41 },
  "on_time_fraction_all_recorded_slots": 0.9997,
  "oldest_unuploaded_age_seconds": 212,
  "upload_backlog_warning": false,
  "offline_recovery_pending_ranges": 0,
  "disk_used_fraction": 0.41,
  "spool": { "bytes": 1873412096, "growth_bytes_per_hour": 31000000, "hours_until_reserve": 610.2 },
  "remote_configured": true,
  "raw_deletion_enabled": false,
  "feeds": {
    "mbta-vp": {
      "consecutive_failures": 0,
      "request_state": { "state": "ready" },
      "last_valid": { "scheduled_at": 1796407170123, "feed_timestamp": 1796407169, "entity_count": 512 }
    }
  }
}
```

The worker logs warnings when:

- Disk use reaches 70%. At 85% it logs an urgent alert.
- The oldest unuploaded capture is more than 15 minutes old.
- A feed fails three times in a row.
- At the recent growth rate, the payload spool would reach the 15% disk
  reserve within six hours.

Every five minutes, the worker writes a health snapshot to
`validation/health/`. Each closed day gets an immutable
[daily report](docs/daily-reports.md) with per-feed outcomes, missed slots,
feed-header age and vehicle age (tracked separately), compression, uploaded
bytes and static schedule linkage.

The first spool inventory counts allocated filesystem blocks in each hash
directory. New hard links, restores and verified removals update the counts
in the journal transaction. Repeated captures of the same payload add
nothing. The worker recounts a directory if its identity or timestamps no
longer match, and audits one of the 256 directories per hour in rotation.
In-place edits to immutable files can go undetected until that audit.
Sampling excludes staging files, symlinks and the cache lock. The disk
reserve check still uses live filesystem space before collection.

`request_state` is `ready`, `retrying` or `backoff` (with `until_ms`). It shows
whether the feed can be polled under the retry policy. It doesn't show whether
the publisher's data is fresh, so check `last_valid` and the timestamps too.
See the [request state contract](docs/state-machines.md#request-state-contract).

## Deployment

Production needs:

1. **One replica with a persistent volume** mounted at `ARCHIVE_DATA_DIR`.
   Never run two collectors against the same journal. Turn off overlapping
   deploys so the old container stops before the new one starts. A short
   rollover is recorded as `offline` gaps.
2. **A private S3-compatible bucket.** Use a key scoped to that bucket with
   `listBuckets`, `listFiles`, `readFiles` and `writeFiles`, and leave out
   `deleteFiles`. Don't add lifecycle expiration rules to the archive prefixes.
   Run only one uploader per bucket prefix.
3. **Enough disk space.** The volume holds seven days of packed raw data, the
   current working set, any upload backlog, and the 15% reserve. For all feeds,
   about 60 GB is a reasonable starting size. Adjust it based on measured
   daily growth.
4. **One [independent nightly job](docs/runbooks.md#run-the-independent-nightly-service)**
   with its own `/work` volume. Use the same pinned feed configuration and
   first certified UTC date as the collector.
5. **A gradual rollout.** Start with the `canary` profile, review a full day,
   and then switch to `all`. The [runbook](docs/runbooks.md) lists the checks.

The reference deployment runs on Railway with a Backblaze B2 bucket. Railway
builds the root `Dockerfile` and deploys from `main` after CI passes. See
[docs/deployment.md](docs/deployment.md) for the deployment record and
[docs/costs.md](docs/costs.md) for the cost model. The archiver uses
`object_store` with path-style requests, so any S3-compatible service that
supports server-side copy should work, but only B2 has been tested.

The public dataset is served in two stages.
[`serve-compatible`](docs/almanac.md) exposes an allowlisted, token-protected
view of the bucket. A [Cloudflare Workflow](deploy/cloudflare/README.md)
copies approved files from that view to R2 and verifies them. The bucket
itself stays private.

## Resource footprint

The [v2 exporter comparison](docs/benchmark.md#v2-exporter-memory) measures
peak memory during synthetic exports. The production readings below predate
the split into separate services.

| Scenario | Result |
| --- | --- |
| Collector, 68 loopback feeds, 62 seconds (Debian, glibc, `MALLOC_ARENA_MAX=2`) | 26.8 MiB mean RSS; 0 late starts |
| Production, 68 feeds, 24 hours (December 1, 2026) | 195,847 scheduled attempts; 9.33 GB of decoded protobuf |
| Production nightly compaction | 22 agency-days compacted to Parquet in 332 seconds |
| Production, 67 feeds, December 11–13, 2026 UTC | 1.74 GB time-weighted RAM, 0.060 vCPU, 8.28 GB public egress over three days |

Container memory graphs can look much larger than these numbers. They include
the kernel's page cache for the SQLite journal and spool, which the kernel can
reclaim. The worker advises Linux to release cached pages after bulk spool
reads, uploads and replay processing. Health checks read indexed fields from
the journal. Between jobs the Linux worker measures resident database pages
using `fincore`. At 128 MiB or more it asks Linux to release clean pages via
GNU `dd` with `iflag=nocache count=0`, at most once per 15 minutes per worker.
The check runs after background maintenance and defers when polls are late.
The [separate processes](https://sqlite.org/howtocorrupt.html#_posix_advisory_locks_canceled_by_a_separate_thread_doing_close_)
avoid closing the database file in an SQLite client. The hint never targets
the WAL or shared memory. Missing utilities log a warning. Cold reads may
take longer. See the [production audit and local comparisons](docs/benchmark.md#december-13-2026-production-audit)
and the [Railway usage breakdown](docs/costs.md).

## Covered agencies

The manifest enables 70 feeds from 23 agencies. Agencies marked
**canary** are in the default profile.

<details>
<summary>Show all 23 agencies</summary>

| Agency | ID | Feeds | Notes |
| --- | --- | --- | --- |
| MBTA (Boston) | `mbta` | VP · Alerts | **canary** |
| IndyGo (Indianapolis) | `indygo` | VP · TU · Alerts | **canary**; MyAvail |
| RIPTA (Rhode Island) | `ripta` | VP · TU · Alerts | **canary**; plain HTTP on port 81 |
| Santa Cruz METRO | `santa-cruz` | VP · TU · Alerts | **canary**; needs specific request headers |
| [Decatur Public Transit System (Illinois)](https://www.decaturil.gov/256/Routes-Schedules) | `decatur-il` | VP · TU · Alerts | Spare |
| CTtransit (Connecticut) | `cttransit` | VP · TU · Alerts | |
| Pittsburgh Regional Transit | `prt` | Bus and rail: VP · TU · Alerts each | Bus and rail share one schedule |
| Denver RTD | `rtd` | VP · TU · Alerts | |
| CDOT Bustang (Colorado) | `bustang` | VP · TU | No alerts feed |
| Whatcom Transportation Authority | `wta` | VP · TU · Alerts | |
| Santa Barbara MTD | `sbmtd` | VP · TU · Alerts | |
| Sacramento RT | `sacrt` | VP · TU · Alerts | |
| Riverside Transit Agency | `rta` | VP · TU · Alerts | |
| Gardena GTrans | `gtrans` | VP · TU · Alerts | |
| Akron METRO | `akron-metro` | VP · TU · Alerts | MyAvail |
| Kalamazoo Metro Transit | `kmetro` | VP · TU · Alerts | MyAvail |
| Lextran (Lexington) | `lextran` | VP · TU · Alerts | MyAvail |
| GoPasco | `gopasco` | VP · TU · Alerts | MyAvail |
| SporTran (Shreveport) | `sportran` | VP · TU · Alerts | MyAvail |
| The Wave (Mobile) | `the-wave` | VP · TU · Alerts | MyAvail |
| CamTran (Cambria County) | `camtran` | VP · TU · Alerts | MyAvail |
| CATA (State College) | `cata-sc` | VP · TU · Alerts | MyAvail |
| WCTA (Greensburg) | `wcta-gb` | VP · TU · Alerts | MyAvail |

VP = vehicle positions, TU = trip updates.

</details>

## Project status

- **In production.** Collection began November 14, 2026. MBTA Trip Updates
  capture was disabled December 10, 2026. Historical captures are in the archive.
- **Remote deletion is off** and stays off until the sign-off checklist in the
  [runbook](docs/runbooks.md#decide-when-to-expand-or-change-retention) is
  complete. Raw data is kept indefinitely until then.
- **Versioned formats.** Object paths and schemas carry a version, and
  each capture records the configuration version that produced it.
- **Remaining work** is tracked in the [acceptance matrix](docs/acceptance.md).
  It includes the open rollout gates, weekly merging of small files, and
  narrowing storage key permissions.

## Documentation

| Document | Covers |
| --- | --- |
| [Archive v2 implementation plan](docs/v2-implementation-plan.md) | B2 raw bundles, independent Railway nightly processing, verified migration results and remaining gates |
| [Runbooks](docs/runbooks.md) | Deploying, adding a publisher, diagnosing failures, restoring, and changing retention |
| [Parquet schemas](docs/schemas.md) | Replay tables, manifests, generations, validation and reconstruction |
| [Compatible archive](docs/compatibility.md) | The gtfsrt.io-compatible tables, bucket layout, publication and recovery |
| [Static GTFS](docs/static-gtfs.md) | Schedule versioning, historical imports and linkage reports |
| [Daily reports](docs/daily-reports.md) | Quality and cost reports for each closed day |
| [Local retention](docs/local-retention.md) | Local eviction rules and settings |
| [State machines](docs/state-machines.md) | Every durable workflow, its owner and its recovery contract |
| [Benchmarks](docs/benchmark.md) | Compression and layout comparisons, plus production memory measurements |
| [Costs](docs/costs.md) | Provider rates, the cost formula and planning scenarios |
| [Deployment](docs/deployment.md) | The Railway and B2 deployment record |
| [Transit Almanac](docs/almanac.md) | The read gateway, schedule publication and public policy |
| [Public R2 mirror](deploy/cloudflare/README.md) | The Cloudflare Workflow that publishes the open dataset |
| [Specification](docs/implementation-specification.md) · [Acceptance](docs/acceptance.md) · [Audit](docs/audit-2026-11-14.md) | The original requirements and the evidence for each |
| [Evidence](docs/evidence/) | Machine-readable measurements cited throughout the docs |

## Development

```bash
cargo fmt --all --check
```

```bash
cargo clippy --locked --all-targets -- -D warnings
```

```bash
cargo test --locked
```

```bash
cargo run --locked -- validate-config
```

```bash
node --test deploy/cloudflare/*.test.mjs
```

CI runs all five on every push and pull request. Beyond the unit tests, the
suite:

- kills a child process with SIGKILL at each journal write boundary,
- serves timeouts and 429 responses over loopback HTTP,
- stalls object-store uploads, and
- checks the compatible tables against a pinned copy of the upstream schema
  contract.

Three tests are `#[ignore]`d by default. One is a helper that the crash tests
launch in a subprocess, and the other two need live B2 credentials or archived
agency payloads.

```text
src/
  main.rs            CLI, process wiring and the /health listener
  collector.rs       slot scheduler, HTTP fetching, validation and backoff
  journal.rs         SQLite journal and content-addressed payload spool
  raw.rs             raw pack framing and manifests
  archive/           replay Parquet, validation, reconstruction and benchmarks
  compat/            gtfsrt.io-compatible projections
  storage/           uploads, verification, publication, eviction, retention and gateway
  static_gtfs/       schedule archiving, imports and linkage reports
  reporting.rs       daily quality and cost reports
  monitoring.rs      spool growth sampling
  supervisor.rs      worker limits and restart policy
config/              feed manifest and public archive policy
proto/               vendored gtfs-realtime.proto, with its source commit and checksum
deploy/cloudflare/   public R2 mirror
docs/                design, operations and evidence
```

Contributors should read [AGENTS.md](AGENTS.md). In short: preserve protobuf
field presence and unknown fields, never commit credentials or live agency
payloads, and never enable raw deletion without verified coverage and restore
evidence.

## Acknowledgements and license

- The compatible tables implement the published data interface of
  [Jarvus Innovations' GTFS Realtime Archiver](https://github.com/JarvusInnovations/gtfs-realtime-archiver),
  whose schemas [gtfsrt.io](https://gtfsrt.io) uses. This is an independent
  implementation that includes none of that project's code. The upstream
  project is AGPL-3.0.
- The GTFS-Realtime protocol definition is vendored unmodified from
  [google/transit](https://github.com/google/transit) under Apache-2.0. See
  [proto/](proto/).

The source code is licensed under [Apache-2.0](LICENSE). Archived transit data
belongs to its publishers and is subject to their terms.
