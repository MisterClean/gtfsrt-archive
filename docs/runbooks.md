# Operations runbook

## Deploy the canary

Run the release checks and validate the feed manifest offline.

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
cargo run --locked -- validate-config
```

The default canary covers 11 feeds from MBTA, IndyGo, Santa Cruz METRO, and
RIPTA. The `all` profile collects 70 enabled feeds. RIPTA needs outbound HTTP
on port 81.
Santa Cruz uses the User-Agent and Accept-Encoding pair from the benchmark.
Use the configured headers when diagnosing a Santa Cruz failure.

Provision one Railway service replica with the repository's Dockerfile, a
persistent volume mounted at `/data`, `ARCHIVE_DATA_DIR=/data`, and
`ARCHIVE_PROFILE=canary`. Disable sleep and deploy overlap. The Docker command
runs the collector and a lower-priority maintenance process. On Linux the worker
sets a separate address-space limit (768 MiB by default through
`ARCHIVE_WORKER_MEMORY_MB`) and favors the worker for an OOM kill. This is a
virtual-memory ceiling, not an RSS or CPU reservation; both processes share the
Railway container ceiling. Worker failures restart with bounded backoff while
collection continues. The collector
lock prevents simultaneous writers on the same mounted journal. Rolling a
volume-attached service can leave a brief collection gap. The SQLite journal
records missed scheduled slots on recovery. [Railway healthchecks and volumes](https://docs.railway.com/deployments/healthchecks)

Live reservations get priority over queued journal work. After eight
reservations a waiting write gets a turn. When a poll waits 750 ms for
a permit or reservation, the collector updates `/data/.poll-pressure`. Watch
`slow collector journal operation` for queue time and write time. Reports
pause between batches and cleanup can resume from its last checkpoint.
The signal expires after five quiet seconds. Raw exports and uploads
remain scheduled every five minutes. The five-second poll deadline still
applies, so check actual gap categories and feed freshness after a run.

Create a private Backblaze B2 bucket and keep age-based lifecycle expiration
disabled for archive objects. Use a key scoped to this bucket with
`listBuckets`, `listFiles`, `readFiles`, and `writeFiles`. Withhold
`deleteFiles`, which allows permanent deletion of versions. B2's
`writeFiles` capability can still hide an object by name, so reserve the
deployment key for the archive process. [Backblaze application key capabilities](https://www.backblaze.com/docs/cloud-storage-map-iam-policies-and-s3-acls-to-backblaze-b2-access-controls)

Set `ARCHIVE_S3_BUCKET`, `ARCHIVE_S3_ENDPOINT` (the bucket's HTTPS S3
endpoint), `ARCHIVE_S3_REGION`, `AWS_ACCESS_KEY_ID`, and
`AWS_SECRET_ACCESS_KEY` as service variables. Provide only the publisher
header values required by the selected profile. The examples in
`.env.example` identify variable names.

Confirm the deployment is active, the persistent volume is attached, and
the canary has recent capture timestamps. Verify upload receipts and restore
an actual object from B2 before counting the remote copy as operational. The
health response primarily reports local journal access and metrics. Check
capture freshness, request failures, resource use, and uploads in addition
to deployment health. [Railway service metrics](https://docs.railway.com/observability/metrics)

## Add a publisher

Add its agency record, static URL, and expanded realtime URLs to
`config/feeds.toml`. Use unique stable agency and feed IDs. Assign a new feed
ID if the source URL or feed kind changes. Adjust the expected counts
and increment the configuration version. Set a publisher-specific polling
interval when required. Use `headers_from_env` for secret headers and
`query_from_env` for secret query parameters. Query credentials require HTTPS
and are applied only to the request, with redirects disabled.
Test a representative fixture and run `validate-config` before enabling
the agency in the deployment profile. Keep realtime conditional requests
disabled until the publisher's validator behavior is verified.

For each release that adds realtime feeds, append one `[[feed_additions]]`
entry in deployment order. Set `previous_version` to the previous release's
`version` and list every newly enabled feed ID in `feeds`. Keep earlier entries
unchanged. This history covers additions only. Removing feeds, changing
intervals or editing historical source metadata requires a separate migration.

Deploy the same revision to the collector and the independent nightly service.
The collector reads the shared boot time of each new group from
`collector.origin.<feed_id>` in its journal. It includes these UTC millisecond
timestamps in the certified day. Missing or inconsistent origins hold
certification. Never infer an origin from the first successful response.
Verify that existing feeds have a full day of slots and each new feed starts
at its first staggered slot at or after activation. The transition report
lists the affected feeds, previous version and `activated_at_ms`.

## Diagnose collection and upload failures

- Run `gtfsrt-archive status` against the mounted volume and check the latest
  capture time, outcome totals, late-start count, and available disk space.
  A successful startup healthcheck alone gives no ongoing service guarantee.
- Check recent outcomes for the affected feed in the SQLite journal or capture
  manifest. Investigate three consecutive failures, separate publisher errors
  from local misses, and check rate limits, outbound access, and credentials.
- After a process failure, keep the same volume and restart the replica.
  Recovery replays pending attempt identities as interrupted and marks skipped
  slots rather than requesting historical bodies. Current polling resumes first;
  a durable cursor materializes historical gaps in small batches that pause under
  disk pressure. Health reports expose `offline_recovery_pending_ranges`, and
  compaction/reports hold dates whose gap accounting is still incomplete.
  Keep SQLite, its WAL, and
  the associated spool together when copying the volume for diagnosis.
- During a B2 outage, the journal and outbox continue accumulating locally.
  Restore connectivity or correct the scoped key, then let the maintenance
  worker retry. Use `gtfsrt-archive upload` for a manual pass when the uploader
  is idle. An existing object is accepted only after checksum and length
  verification. Investigate key conflicts before retrying.
- Investigate when verified upload lag exceeds 15 minutes or volume use
  exceeds 70%. At 85%, increase capacity or use a recovery volume before
  resuming disk-intensive work. The worker pauses new exports when free space
  falls below 15%. Retain unuploaded data and the existing journal. Record any
  collection gap if the volume fills.
- Health includes a cached `spool` sample with physical compressed payload bytes,
  file count, recent growth per hour and projected time to the 15% volume reserve.
  A positive growth rate projecting less than six hours triggers a warning.
  This is a recent-rate forecast, not a prediction of scheduled cleanup or other
  disk activity. The worker samples during maintenance, at most once per minute;
  health requests read the cached sample without scanning the payload directory.
- The collector certifies eligible dates for the independent nightly service
  after 2 a.m. Central, or 3 a.m. when the clock springs forward. A late
  capture creates a new revision. On failure, keep the previous generation
  and follow the [nightly retry procedure](#run-the-independent-nightly-service).

Find static check outcomes by agency under `outbox/static/<agency>/checks`.
A failed check leaves the previous valid schedule available. Inspect metadata
coverage and resolve historical schedule candidates as described in
[Static GTFS archives](static-gtfs.md).

## Verify v2 raw bundles

Keep one collector on its original volume. Disable deployment overlap.
Compare `gtfsrt-archive status` before and after a restart. Check per-feed
attempts, pending requests, recovery ranges and the verified upload watermark.
An offline slot records a missed observation and cannot recover an HTTP body.

Every new page is a cross-feed bundle with a sequence-indexed manifest.
`raw_bundles_after_sequence` is zero on a fresh journal. On the migrated
volume it remains the last v1 sequence. If an existing export cursor or
frozen page lacks that boundary, the worker refuses to guess. Preserve
the volume and use the previous migration-capable release to verify the
prefix before upgrading. Never manually edit the journal to force a switch.

**Recovery is forward-only after the boundary.** Keep the compatible worker,
journal, payloads, outbox and receipt history. Failed uploads retry immutable
keys in sequence. A missing earlier page blocks later manifest publication.
Restore evidence from the matching backup and retry the same frozen range.
Do not clear the boundary, start the legacy binary, enable remote deletion or
manually advance the watermark. Monitor free space during an outage. B2 can
recover only verified data if the volume is destroyed before the next upload.

Run `gtfsrt-archive verify-boundary` with read access to the private archive.
The command checks the sequence chain by key and reads the final v1 page and
up to two first v2 pages, including their referenced bodies. Check the actual
number of pages in the result. [The Dec 14 production check](evidence/2026-12-14-v2-boundary.json)
covers 1,407 distinct attempts including 21 missed observations during the
deployment. Reconcile the entire mixed UTC date separately after it closes.

## Run the independent nightly service

Use one `archive-nightly` cron replica with zero overlap, restart policy
`NEVER` and an independent volume mounted at `/work`. Set
`ARCHIVE_DATA_DIR=/work` and match the collector's profile, feed configuration,
bucket, endpoint and region. Never mount the collector's `/data` here.
Each invocation verifies the mount and locks the workspace. The cron window
`*/15 7-10 * * *` is UTC. The application enforces the Central batch opening,
a 90-minute runtime limit and a 4 a.m. Central verification deadline.

The production collector records `nightly.owner.v2` as `2026-12-16`.
Check `nightly_owner_since` and `raw_bundles_after_sequence` in health.
Keep `ARCHIVE_NIGHTLY_HANDOFF` equal to the recorded date. The date survives
a restart and cannot be moved. An unassigned collector can capture and
upload raw and static data but cannot certify a day or publish realtime
Parquet. Initial ownership requires the first unprocessed date, a previous
daily report, and drained derived uploads and compatible exports.

Set `ARCHIVE_READ_KEY_ID` and `ARCHIVE_READ_SECRET` to the private reader.
Supply the publisher through `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
on the nightly service. Both must point at the same bucket. No live agency
credentials are needed. Keep the first date fixed across retries.

```sh
gtfsrt-archive nightly --once --publish --from 2026-12-16
```

1. Check for the certified revision at `control/v2/days/`. Pending attempts,
   incomplete recovery, gaps in verified raw receipts or missing inputs hold
   certification. An early cron tick waits for the next invocation. A missing
   index after the deadline fails the run.
2. Check the rebuilt generation against the certified plan, the daily report,
   compatible commits, inventory and `control/v2/complete`. Nightly can rebuild
   from empty scratch. A matching marker on `/work` avoids duplicate work.
3. Confirm `nightly completion imported` on the collector. The collector checks
   the replay files before granting cleanup eligibility. A revision of D
   invalidates the dependent import for D+1. The worker projects verified
   journal pages only after a successful restore audit and keeps the manifests.

For an independent comparison, use a separate read-only workspace with
the same reader and no AWS writer credentials. Choose a certified date.
`--rehearse` repeats the first date from empty scratch and compares proofs.

```sh
gtfsrt-archive nightly --once --shadow --from 2026-12-16 --rehearse
```

On failure keep raw collection running and retry the same pinned nightly
command on the same locked service. Preserve the journal, checkpoints, raw
manifests and payloads. Never roll back to a binary unaware of a recorded
fence or compact rows. Checkpoints are private scheduler recovery evidence,
and require reconciliation with later raw pages, outstanding reservations,
validator bodies and the local tail before a replacement collector can start.
There is no automatic failover or permission to delete raw data.

If a feed addition blocked certification, update the collector first and
wait for `sealed nightly raw input` with owner `nightly`. Confirm the revision
is in B2 and the previous cron invocation has exited before running the
matching nightly release. Keep `--from 2026-12-16`. The publisher checks the
historical configuration and existing completion proof before skipping a
completed revision. For December 17 UTC the expected total is 193,557 slots
across 67 full-day feeds and three Decatur feeds with 199 slots each.
Check the next UTC day for 201,600 slots if the 70-feed schedule is unchanged.

## Verify a full day from B2 raw packs

Run the optimized binary on a separate machine with scratch space. Leave the
collector running. Use the same S3 endpoint, region and bucket settings as the
archive, with credentials limited to listing and reading the private raw,
quarantine, manifest, daily report and replay objects. The verifier issues only
LIST and GET requests. It ignores the collector data directory and never opens
the live journal, polls feeds, uploads, changes retention or republishes files.

```sh
cargo run --release --locked -- verify-raw \
  --date 2026-12-11 --date 2026-12-12 --date 2026-12-13
```

Choose closed **scheduled UTC dates** with published daily reports and the
`replay_only` layout. The report pins the source set with the greatest final
sequence. The reader checks continuity of the combined v1 and v2 manifest key listing.
It fetches and hashes the page containing the earliest published sequence
and every subsequent page through the listing boundary, including later
backfills. It downloads packs only for the selected dates. Combining dates
shares the manifest scan. The bulk read loops pace request starts at about
10 per second and allow up to four concurrent GETs. Allow for one request per
pack reference and downloading the published Parquet once for comparison.
Use a separate read key where possible. B2 can apply an account-wide request
limit even with separate keys. Check the collector's structured log field
`fields.message` for upload failures and rising upload age during a large run.

The verifier uses a new private directory under the system temporary directory.
Set `TMPDIR` to a private local filesystem with ample free space. The scratch
budget is 15% of the initially free space, with a minimum free-space floor of
1 GiB. It stages one day of compressed bodies and attempt metadata in temporary
SQLite and writes one agency's Parquet at a time. Normal exit removes scratch.
An abrupt process kill can leave sensitive data in a `gtfsrt-verify-*` directory.
Keep it private and confirm its owner and process status before cleanup.

The process writes progress to stderr and emits a JSON array on stdout after
all requested dates pass. For each date, the verifier checks the following.

1. Raw manifest keys and hashes, consecutive sequence ranges from the first
   manifest, exact record counts, unique attempt IDs within the day and each
   required body occurrence in its feed, date and validity group.
2. Exact hashes and lengths for raw and quarantined bodies, including repeated
   references to bytes stored once within a block. For v2 the reader also checks
   each indexed frame, its feed and exact sequence membership. Quarantine
   bytes stay out of the replay tables.
3. One generation digest per agency, covering every sequence and serialized
   capture field. This verifies v1's inferred ordinals against the published
   source set. A second check compares the regenerated manifest, table rows,
   file lengths and SHA-256 values with the published manifest and the actual
   bytes fetched from B2.

Any discrepancy or failed read exits nonzero. A generation change during a
check requires another run. Hold further rollout on a mismatch and preserve both
the local outbox and the remote objects. A successful run establishes parity with that
published source set through the scanned raw history. The check does not
inspect earlier pages for extra rows outside the published interval or
detect polls missing from both archives. Use the daily report for schedule
coverage and the collector health endpoint for the unuploaded tail.

## Restore and verify a sample

The maintenance worker performs one remote sample audit per UTC date when a
verified raw manifest is available. Run `gtfsrt-archive restore-audit` to
request the same check outside the maintenance loop. The audit reads the
actual bucket objects and confirms compressed and payload SHA-256 checksums,
lengths, and protobuf semantics. It includes valid empty and nonempty
examples and a quarantine example when present in the sampled manifest.
When a usable committed Parquet generation exists, it downloads the required
shards and reconstructs a source capture byte for byte. A report without a
Parquet sample states that explicitly. Newly committed generations receive
consideration at the next UTC day's audit.

Successful reports go to `outbox/validation/restore/YYYY-MM-DD.json` and
are included in the next upload pass. Missing or damaged objects and
insufficient scratch space leave verification incomplete. The audit keeps
the 15% volume reserve and cleans up temporary downloads. These audits check
sampled objects. Use the following procedure to verify a particular
generation or a larger range of retained data.

1. Choose a known committed Parquet generation. Use its manifest key and the
   SHA-256 from the upload receipt or a separately retained integrity record.
2. Run `gtfsrt-archive restore KEY SHA256 RESTORE_DIR/KEY` for the manifest,
   preserving its relative path. Download each entry in its `files` array
   with the entry's path and SHA-256. The restore command checks the bytes
   before publishing the local file.
3. Run `gtfsrt-archive validate RESTORE_DIR/MANIFEST_KEY`. Reconstruct a known
   attempt with `gtfsrt-archive reconstruct RESTORE_DIR/MANIFEST_KEY ATTEMPT_ID OUTPUT`.
   Compare its SHA-256 against the capture record and check representative
   empty, unchanged, and extension-bearing observations.
4. Restore a raw block using its checksum and decode it with the Rust
   library's `raw::decode`. Check that the selected capture's payload hash is
   present. Restore a static ZIP using the version SHA-256 and inspect its
   metadata. Record the result and date independently of the service volume.

`gtfsrt-archive rehydrate --date YYYY-MM-DD` restores an evicted UTC day's capture
rows and valid payloads from its committed remote generations, preserving original
sequence IDs. The worker restores a closed date when late captures require
certification of a new cumulative generation. Missing or corrupt remote files leave the recovery marker
in place and block publication of an incomplete generation. Recovery of an entirely
lost service volume still needs its journal metadata backup, including the verified
receipts and eviction markers; keep volume backups for that separate requirement.

## Decide when to expand or change retention

After a full 24-hour canary, review scheduled starts, missed slots, source
freshness, empty feeds, failures, uploads, and volume growth. Restore samples
from the bucket before expanding. Switch to `ARCHIVE_PROFILE=all` only when
ready to collect all 68 endpoints. Run at least seven days including a weekday
and weekend, then measure compression and reconstruction by feed type as well
as CPU, memory, volume, egress, and B2 usage. Short fixture runs and synthetic
failure tests give offline evidence. They cannot establish the 24-hour or
seven-day live results, representative storage costs, or remote durability.

`gtfsrt-archive retention` reports the disabled deletion state and an object-level
dry run based on verified receipts. Pages contain at most 256 objects by default;
pass `--after` the returned `next_after` cursor to continue. The default minimum
ages are 30 days for converted raw and quarantine, and 14 days for detailed
operational health artifacts. `--quarantine-days` and `--operational-log-days`
change this review policy only; no remote deletion is performed. Age alone is
insufficient: missing coverage, missing restore evidence and unverified objects
have explicit hold reasons. Before any raw deletion policy is enabled, sign off
on all of the following.

- Every affected capture belongs to a verified, committed Parquet generation.
  Unconverted or unresolved objects remain retained.
- Validation and reconstruction preserve the source hashes and unknown fields.
- A remote restore exercise passes against the configured bucket.
- The raw objects qualify by verified coverage and have reached the 30-day
  minimum age. Determine whether independent exact-byte raw replay is promised
  for longer periods.
- Any later deletion uses separate scoped credentials and a recorded list of
  approved objects. The collection service uses its own credentials.

Static versions and committed historical archives have indefinite retention.
The 14-day rule refers to archived operational health objects. Railway's captured
stdout/stderr follows its plan policy: seven days on Hobby and 30 days on Pro.
An exact 14-day platform log expiry has not been configured. Daily archive
reports remain in B2 independently of that provider log window.
[Railway log retention](https://docs.railway.com/observability/logs)

The worker automatically evicts closed-day local rows and cache files after full
committed coverage, matching upload receipts, raw/Parquet restore evidence and a
fresh remote checksum check. `cache-prune` runs the same procedure manually while
maintenance is stopped. It preserves remote objects, current-day working data,
unuploaded data, manifests and static schedules. Payload garbage collection uses
small exclusive-lock batches and protects conditional-request bodies.

Capture sequence and per-feed schedule watermarks survive eviction. Minute
rollups preserve health counts across cache removal and interrupted rehydration;
the rolling report's cutoff is rounded down to a UTC minute and is included as
`metrics_window_start_ms`. Raw export and upload continue while the separate
job builds Parquet. The collector volume must cover captures awaiting the
nightly batch, rehydration scratch space and the 15% collection
reserve. Manifests, receipts,
rollups and static versions remain local and grow more slowly than the payloads.

Read [daily reports](daily-reports.md) for closed-day completeness, stale-vehicle
counts, static schedule ambiguity, compression, and object-byte cost accounting.
The first deployment date is a partial day. A complete schedule includes explicit
failed or missed slots; it does not imply every publisher request succeeded.
