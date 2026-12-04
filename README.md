# gtfsrt-archive

A Rust collector and lossless historical archive for 23 transit agencies, with
71 GTFS-Realtime endpoints polled every 30 seconds. Built for a single Railway
container, a persistent volume, and a private Backblaze B2 bucket.

The project is being prepared for open source. Source code is Apache-2.0. Independent implementation, inspired by gtfsrt.io.

## How it works

```text
71 configured endpoints (15 in the canary)
  → UTC-slot scheduler, bounded requests, explicit errors and missed slots
  → fsynced Zstandard payloads + SQLite WAL journal
  → four-observation Zstandard blocks, packed on five-minute maintenance passes
  → private B2 objects, SHA-256 download verification, commit manifests last
  → daily agency/date lossless Parquet, sorted states, stop predictions, exact replay
  → gtfsrt.io-compatible observed rows, feed catalog, private B2 query files
```

Collection and maintenance run in separate processes. On Linux the maintenance
process has a separate 768 MiB address-space limit and lower OS priority. Its
supervisor restarts it independently while collection continues. Railway uses
one replica and a mounted `/data` volume;
its filesystem lock also prevents overlapping collectors. No public domain is
needed. `/health` exposes operational counts on Railway's internal health port.

The worker packs and uploads raw captures every five minutes. The previous UTC
day becomes eligible for Parquet compaction at 2 a.m. Central (08:00 UTC during
standard time and 07:00 UTC during daylight time). On spring-forward day the
batch opens at 3 a.m. Central. Raw upload blocks use
Zstandard level 9; the latency-sensitive local spool uses level 3. Compression candidates are benchmarked rather than assuming
the highest compression level is cheapest.

The [compatible query archive](docs/compatibility.md) publishes the six gtfsrt.io
tables by feed URL and UTC fetch date, with the agency mapping in `feeds.parquet`.
It preserves repeated observations. The original normalized tables remain the
lossless replay layer. Both stay private in B2.

Packed raw sources stay on the Railway volume for seven complete UTC days.
Duplicate spool and derived replay copies can be evicted sooner once remote
coverage, compatible publication and restore checks pass. See
[local retention settings](docs/local-retention.md).

## Run

Use Rust 1.99 (deployment and CI pin 1.99.0). The lockfile is committed.

```sh
cargo test --locked
cargo run --locked -- validate-config
cargo run --release --locked -- --data-dir data --profile canary run
```

The default profile covers MBTA, IndyGo (MyAvail), Santa Cruz, RIPTA, and CTA.
`--profile all` selects all 71 endpoints.
Keep the canary for at least 24 hours and inspect the runbook's acceptance gates
before expanding. Configuration is explicit in [config/feeds.toml](config/feeds.toml).
Supply `CTA_GTFSRT_API_KEY` in the collector's environment to archive CTA bus
and rail vehicle positions, trip updates, and service alerts. If the key is
missing or empty, the collector logs a startup warning and skips the CTA
realtime feeds. CTA schedules need no key.

A full supervisor is `run`; independent commands include `collect`, `worker`,
`export`, `upload`, `static`, `compact --date YYYY-MM-DD`, `validate`,
`reconstruct`, `restore`, `restore-audit`, `cache-prune`, `rehydrate --date YYYY-MM-DD`,
`static-report`, `daily-report --date YYYY-MM-DD`, `benchmark-live`, `status`,
`retention` and `cost`. See `--help`.

## Storage credentials

Set these **Railway service variables**, using a bucket-scoped B2 application key:

```text
ARCHIVE_S3_BUCKET
ARCHIVE_S3_ENDPOINT
ARCHIVE_S3_REGION
AWS_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY
```

Use a private bucket, read/list/write access only, and separate deletion access
from the collector. Never apply a blanket raw-prefix lifecycle rule. The service
can collect locally without B2 credentials, but logs clearly report that it has
no remote backup. Monitor volume capacity while resolving any upload failure.

Every upload is read back and SHA-256 verified before it is marked uploaded.
The worker also downloads and decodes committed samples daily, recording the
restore audit under `validation/restore/`.
Existing conflicting objects are rejected. Run only one uploader per archive
prefix: the B2 workflow does not rely on unsupported S3 conditional writes.
Readers select committed manifests, not wildcard unions of every generation.

Once a closed UTC day's Parquet and raw objects are committed and restore checks
pass, the worker evicts verified local copies and old capture rows. It retains
the current day's working data, compact health rollups, manifests and schedules.
Late historical captures trigger exact rehydration from B2 before recompaction.
Raw exports and uploads continue while a background daily compaction runs.
Closed-day reports include per-feed outcomes, separate header and vehicle ages,
compression by table, upload evidence, and static trip/stop linkage uncertainty.

## Data, fidelity and queries

[Schema documentation](docs/schemas.md) defines the versioned analytical tables,
nullability, state identity, membership and reconstruction. Observation timestamps
and publisher timestamps are separate. Empty feeds, repeated observations,
entity ordering, disappearances, deletion flags and prediction revisions survive.

Typed rows are deduplicated by complete entity state within bounded batches;
capture membership connects every observation to its states. Trip keys include
service date and start time when supplied. Full snapshot bytes preserve unknown
fields, extensions and exact serialization. Deduplication references never reach
into a batch with an earlier retention deadline.

Daily partitions are organized by schema version, table, agency and UTC scheduled
date. Tables are sharded around 128 MiB when large. Small daily files are retained
initially; weekly compaction is a later measured optimization, not a prerequisite
for correctness. Load only files referenced by the latest committed cumulative
manifest for each agency/date. See [schema docs](docs/schemas.md) for details.

## Benchmark and operational gates

### CTA collector benchmark

On December 4, 2026, the release build ran for six minutes on an Apple M1 Pro
with macOS 26.5 and Rust 1.99.1. It polled CTA vehicle positions, trip updates,
and service alerts every 30 seconds and recorded all 36 scheduled captures.
The benchmark used `cargo build --release --locked` and the `collect` command
with a CTA-only manifest and a fresh local data directory.

| Metric | Six-minute run |
| --- | ---: |
| CPU time | 0.61 seconds total, averaging 0.17% of one core |
| Busiest rolling one-second CPU window | 3.3% of one core |
| Resident memory | 19.6 MiB median, 22.2 MiB sampled peak |
| Poll start delay | 4 ms at the 95th percentile |
| HTTP request and body download | 65 ms median, 8.4 s slowest |
| SQLite journal and WAL at shutdown | 2.3 MiB |
| Local Zstandard payload spool at shutdown | 2.7 MiB |

Resident memory was sampled every 200 ms. A one-minute repeat averaged 0.20%
of one core by macOS process-exit accounting. SQLite passed its integrity
check and all 36 saved payloads matched their journal hashes.

These figures cover live polling and local persistence on macOS. Export,
compaction, and production measurements are documented separately.
[Archive benchmarks](docs/benchmark.md) · [Benchmarked revision](https://github.com/MisterClean/gtfsrt-archive/commit/27ec7398c8188874291f90978db7acbc17c34286)

### Archive benchmarks and rollout

```sh
cargo build --release --locked
./target/release/gtfsrt-archive benchmark /path/to/evidence bench-output
./target/release/gtfsrt-archive benchmark-live data/outbox bench-output --start YYYY-MM-DD --end-exclusive YYYY-MM-DD
./target/release/gtfsrt-archive cost --memory-gb 0.2 --cpu 0.05 --disk-gb 10 --egress-gb 55 --b2-gb 250
```

The original fixture includes four responses per endpoint.
[Benchmark results](docs/benchmark.md) distinguish measured results from
extrapolations. [Costs](docs/costs.md) shows current provider rates and scenarios.
The 24-hour canary, seven-day all-feed measurements and production deletion gate
require actual elapsed collection time and cannot be replaced by unit tests.

Raw deletion is currently **disabled**. `retention` produces an object-level dry
run with age, coverage, restore evidence and reasons to retain each object. Never
remove unuploaded local data to free disk. Follow
[runbooks](docs/runbooks.md) for outage recovery and rollout.
The [acceptance matrix](docs/acceptance.md) maps every specification section to
its implementation evidence and remaining rollout gates.

## Development

GitHub Actions runs formatting, Clippy, tests and configuration validation.
Railway follows `main` with **Wait for CI** enabled: a successful push builds
the Dockerfile and deploys the collector. See [deployment details](docs/deployment.md).

The [state-machine inventory](docs/state-machines.md) maps collection, publication,
recovery and retention transitions to their owners and durable evidence. It also
defines the per-feed `request_state` exposed by `status` and `/health`.

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Official GTFS-Realtime protocol definitions are vendored with their source commit,
checksum and license in [proto/](proto/). Bindings are generated at build time by
the pure Rust protobuf compiler; no system `protoc` is required.
