# Operations runbook

## Deploy the canary

Run the release checks and validate the feed manifest offline.

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
cargo run --locked -- validate-config
```

The default canary covers MBTA, IndyGo, Santa Cruz METRO, RIPTA, and CTA.
The manifest includes all 71 feeds. Set `CTA_GTFSRT_API_KEY` on the collector
service before deploying to collect CTA bus and rail realtime data. RIPTA needs
outbound HTTP on port 81.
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
ready to collect all 71 endpoints. Run at least seven days including a weekday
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
