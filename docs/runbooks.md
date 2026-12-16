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
RIPTA. The `all` profile collects 67 enabled feeds. RIPTA needs outbound HTTP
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
`config/feeds.toml`. Use unique stable agency and feed IDs and preserve
existing IDs when URLs change for the same feed. Adjust the expected counts
and increment the configuration version. Set a publisher-specific polling
interval when required. Use `headers_from_env` for secret headers and
`query_from_env` for secret query parameters. Query credentials require HTTPS
and are applied only to the request, with redirects disabled.
Test a representative fixture and run `validate-config` before enabling
the agency in the deployment profile. Keep realtime conditional requests
disabled until the publisher's validator behavior is verified.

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
  resuming disk-intensive work. The worker pauses compaction when free space
  falls below 15%. Retain unuploaded data and the existing journal. Record any
  collection gap if the volume fills.
- Health includes a cached `spool` sample with physical compressed payload bytes,
  file count, recent growth per hour and projected time to the 15% volume reserve.
  A positive growth rate projecting less than six hours triggers a warning.
  This is a recent-rate forecast, not a prediction of scheduled cleanup or other
  disk activity. The worker samples during maintenance, at most once per minute;
  health requests read the cached sample without scanning the payload directory.
- The worker starts normal compaction on the first maintenance pass at or
  after 2 a.m. Central. On spring-forward day that is 3 a.m. Central.
  Once a UTC date is eligible, the worker can retry it on subsequent passes
  and recompact it if late captures arrive.
- Keep the previous generation when a compaction or validation pass fails.
  Diagnose the logged error, then rerun `gtfsrt-archive compact --date YYYY-MM-DD`
  when the maintenance compactor is idle. Validate the resulting manifest and
  verify each listed object before using the generation.

Find static check outcomes by agency under `outbox/static/<agency>/checks`.
A failed check leaves the previous valid schedule available. Inspect metadata
coverage and resolve historical schedule candidates as described in
[Static GTFS archives](static-gtfs.md).

## Switch the raw writer to cross-feed bundles

**Allow for a brief interruption during the initial installation.** The current service
auto-deploys from `main` with a single collector on a persistent volume.
[Railway documents brief downtime when redeploying with a volume](https://docs.railway.com/deployments/healthchecks).
A successful health check cannot prove that each scheduled poll ran. Keep
the branch unmerged while continuous sampling is required and the initial
installation lacks a rehearsed continuity path. Never overlap collectors
against one journal, hot-swap the running executable, or count a recovered
gap record as a successful HTTP observation.

### Rehearse without a live feed or bucket

Run the following on the feature branch. The synthetic HTTP test uses
localhost. The object store is in memory and temporary journals are isolated.

```sh
cargo test --locked live_http_request_survives_the_bundle_switch
cargo test --locked live_cutover_preserves_every_attempt_and_rebuilds_identical_shards
cargo test --locked bundle
cargo test --locked frozen_pages
```

The HTTP fixture switches writers while a request is in flight. The replay
fixture uploads v1, queues the request with a backlog, drains it, then writes
a 67-feed window at ten slots per feed. With tiny test bodies it has 201
indexed frames and one valid bundle. It crosses UTC midnight, discards the
local source and verifies both replay days against the original Parquet.
The result depends on payload sizes in production. A real page can require
several objects.

### Activate only on an already upgraded service

1. Confirm the running collector **and** its supervised worker understand both
   formats. Verify the private destination binding, a recent successful restore
   audit, backed-up journal and volume, and a tested recovery build that can read
   v2. Record the last scheduled time per feed, pending requests, attempt counts,
   recovery ranges and raw upload watermark. Confirm the closed v1 day passes
   [full replay verification](#verify-a-full-day-from-b2-raw-packs).
2. For a supervised deployment, set `ARCHIVE_RAW_BUNDLES=1` to request the
   switch after a recent verified raw and replay restore audit, a disk reserve
   check and offline recovery. Removing the setting cannot reverse a committed
   switch. For manual activation, run the following on the existing service.
   The request writes a journal flag. It launches no worker or collector. Repeat
   invocations keep the same request.

   ```sh
   gtfsrt-archive --data-dir /data status
   gtfsrt-archive --data-dir /data request-raw-bundles
   gtfsrt-archive --data-dir /data status
   ```

3. While `raw_bundles_requested` is true and `raw_bundles_after_sequence` is
   null, the existing exporter finishes any frozen page and waits for verified
   v1 uploads. It checks the local manifest receipt chain from sequence 1
   through the export cursor. A missing or conflicting receipt keeps v1
   active and logs an error. Investigate the evidence without editing cursors.
4. On the next eligible page the worker saves the last v1 sequence **N**
   before freezing v2. Zero is valid on a fresh journal. The first new page
   begins at **N + 1**. Check that `raw_uploaded_sequence` crosses N after
   read-back and the unuploaded age returns to normal. A boundary by itself
   proves only the local format choice. No collector restart is required.
5. Reconcile every scheduled feed slot around the change with actual request
   starts, outcomes and attempt IDs. Check missing slots, duplicates, new
   recovery ranges and interrupted requests independently. Verify the first
   v2 restore sample and the next closed day spanning both versions. Hold
   further migration if any slot or byte is unexplained.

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

Deploy a pinned build as `archive-nightly` with the Docker start command
overridden before connecting the repository. Allocate one replica, zero
overlap, restart policy `NEVER`, 2 vCPU, 3 GB memory and an independent
16 GB Railway volume at `/work`. Set `ARCHIVE_DATA_DIR=/work` and the same
`ARCHIVE_PROFILE` and feed configuration as the collector. Never mount
`/data` here. Every invocation checks the mount and takes the same file lock.
The production cron expression is `*/15 7-10 * * *` in UTC. The job only
processes closed UTC dates after the Central batch opens. The application
limits processing to 90 minutes. Check the 04:00 Central deadline separately.

Use the collector's bucket, region and endpoint. Add a bucket-scoped B2
key with list and read permissions in `ARCHIVE_READ_KEY_ID` and
`ARCHIVE_READ_SECRET` on this service only. Keep AWS write credentials off
the shadow job. It needs no live agency credentials. Start with

```sh
gtfsrt-archive nightly --once --shadow --from 2026-12-15
```

An early invocation logs `no eligible nightly capture dates`. This verifies
the mount and command only. The first mixed date becomes eligible on Dec 16
at 02:00 Central. An invocation without a report waits for the next tick
until the deadline. If the bridge has only a published daily report, the
job can still verify replay by scanning v1 and v2. This fallback alone
does not qualify the publisher for handoff.

Set `ARCHIVE_NIGHTLY_FROM=2026-12-15` on a collector running the same build
to seal day indexes while the collector still owns publication. Leave
`ARCHIVE_NIGHTLY_HANDOFF` unset. The collector checks slots, pending requests,
recovery, raw receipt continuity and the current per-agency generation.
The independently rebuilt generation must match those plans. Shadow compares
replay manifests, shards, the full daily report and compatible manifests,
including the previous scheduled day's contributions. Review the structured
`verified nightly generation` messages, runtimes, scratch peak, closure
and restore evidence. A marker on `/work` skips successful revisions.
An empty replacement volume redoes the work. Preserve any interrupted
workspace for diagnosis and monitor free space before retry.

After a certified shadow run, repeat the first date from empty scratch
on that same isolated service with its read-only key.

```sh
gtfsrt-archive nightly --once --shadow --from 2026-12-15 --rehearse
```

Normal shadow dates run first. The retry uses a new temporary workspace,
rechecks B2, compares the full proof and records a separate
`rehearsed-<date>-<revision>.json` on success. Look for
`empty scratch shadow retry passed`. Repeat invocations reuse that matching
proof. Count distinct certified UTC dates only. Remove `--rehearse` before
switching to publication.

### Transfer publishing ownership

1. Require at least three consecutive full certified shadow dates including a
   busy weekday, the mixed day, a retry from empty scratch and a successful
   restore. Resolve all differences before switching. Keep one publisher.
2. Let D be the first unprocessed UTC date. Verify D−1 replay, report,
   compatible commits and downstream inventory. Drain derived uploads.
   Back up the collector volume. Disable scheduled shadow execution during
   the change and confirm no instance is running.
3. Set `ARCHIVE_NIGHTLY_HANDOFF` on the collector to D in ISO format before
   the next batch opens. Confirm the log `collector realtime publishing fenced`
   and the persisted `nightly.owner.v2` value. A rejected request leaves the
   collector publishing. **Never start the second publisher in that case.**
   Removing the environment flag cannot undo a persisted handoff.
4. Restrict the collector to its remaining responsibilities. On the isolated
   job, keep the independent reader and add a separate scoped publisher
   through `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` bound to the same
   destination. Test access on private fixtures. Keep raw deletion disabled.
   Set the command to `gtfsrt-archive nightly --once --publish --from D`
   with D replaced by the fenced date, then resume the cron schedule.
5. Check `control/v2/complete`, `nightly completion imported`, the B2 daily
   report, inventory and next downstream sync. A failed import holds local
   evidence. The collector streams one agency at a time into scratch to
   verify the replay files before recording cleanup eligibility. Compatible
   coverage needs both dependent fetch days. A revision of D also invalidates
   the dependent import for D+1.

On failure keep raw collection running and retry the same pinned nightly
command on the same locked service. Preserve the journal, checkpoints, raw
manifests and payloads. Never roll back to a binary unaware of a recorded
fence or compact rows. Checkpoints are private scheduler recovery evidence,
and require reconciliation with later raw pages, outstanding reservations,
validator bodies and the local tail before a replacement collector can start.
There is no automatic failover or permission to delete raw data.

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
sequence IDs. `compact --date` performs this recovery automatically when B2 is
configured. The worker also restores a closed date when late captures need a new
cumulative generation. Missing or corrupt remote files leave the recovery marker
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
`metrics_window_start_ms`. Cache pruning pauses while compaction is active, and
five-minute raw export/upload continues independently of that compaction job.
Volume capacity still needs to cover captures awaiting the nightly batch,
temporary compaction output, rehydration scratch space and the 15% collection
reserve. Manifests, receipts,
rollups and static versions remain local and grow more slowly than the payloads.

Read [daily reports](daily-reports.md) for closed-day completeness, stale-vehicle
counts, static schedule ambiguity, compression, and object-byte cost accounting.
The first deployment date is a partial day. A complete schedule includes explicit
failed or missed slots; it does not imply every publisher request succeeded.
