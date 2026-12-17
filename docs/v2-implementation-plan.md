# Archive v2 implementation and migration plan

**Status, 2026-12-14 Central.** The [read-only verifier](runbooks.md#verify-a-full-day-from-b2-raw-packs) passed against three closed v1 days. After a volume backup, the single production collector switched to cross-feed bundles at 20:31 Central. The [B2 read-back](evidence/2026-12-14-v2-boundary.json) covers sequence 5,894,799 through 5,896,205. V1 ends at 5,894,844. The following 1,361 v2 attempts occupy two payload bundles and two manifests. The deployment missed 21 polls and recorded each as offline. This proves the boundary only. The entire mixed UTC date still needs verification.

**Current implementation.** The [nightly runbook](runbooks.md#run-the-independent-nightly-service)
supersedes the migration steps below. The collector writes v2 bundles only.
The independent job owns realtime publication from 2026-12-16. Historical
raw formats remain readable. The earlier rollout options and acceptance
criteria below are retained as design history. Remote raw deletion stays off.

### Implementation choices

- Preserve the existing atomic SQLite WAL and payload spool for unverified work. A second append log and a Railway bucket would add independent recovery paths. After handoff and a fresh v2 raw and Parquet restore audit, replace verified capture JSON in bounded transactions with health fields and a checked reference to its exact local compressed manifest. Keep the manifest and retain payload pins. SQLite still holds one compact row per retained capture. This does not shrink an allocated Railway volume.
- Stage a scheduler checkpoint in `control/v2/checkpoints/<sequence>-<digest>.json.zst` for a completed maintenance snapshot. Upload only after verifying the referenced page and cursor. A checkpoint covers its exact SQLite snapshot. A recovery drill still needs to reconcile later attempts and restore conditional bodies before resuming.
- The collector certifies `control/v2/days/date=<date>/<last>-<digest>.json.zst`. Nightly pins replay receipt timestamps in `control/v2/receipts/replay` and keys completion under `control/v2/complete` by both the day index and the previous replay report. Shadow can write only in its private scratch volume. Both shadow and publisher require a certified day index.
- Treat the remaining design sections as targets. The production handoff requires consecutive shadow matches, a recovery rehearsal and scoped service credentials. Daytime memory reduction must be measured after the change. Keep the existing volume through the observation period.

[Rollout gates](#implementation-sequence-and-rollout-gates) · [Migration runbook](#migration-runbook) · [Rollback](#rollback-and-disaster-recovery) · [Verification](#verification-and-decision-criteria)

## Decision and safety boundary

Keep one always-on Railway collector with its existing persistent volume. Send self-contained compressed raw batches to private Backblaze B2. Run a separate, short-lived Railway service to produce nightly Parquet from B2. Keep the current public archive contract, Cloudflare gateway and R2 mirror. No intermediate Railway bucket is needed.

**Build the reader first, then reduce raw object counts before moving nightly publication.** Keep the current SQLite journal as the capture path throughout the bundle rollout. Measure daytime RAM again after moving publication and before changing the journal.

**Require zero lost or duplicated committed attempts across the migration.** Preserve the exact selected response bytes and every observation, including failures and gaps. Prove equality by identity and content. A matching row count alone cannot catch one lost attempt replaced by a duplicate.

Three different guarantees matter here.

| Boundary | What we can guarantee | Limit or response |
| --- | --- | --- |
| Durable local commit | Recover the original sequence, attempt, metadata and any body after a process crash or format switch on an intact volume. | A response in memory before durable commit can be lost. An unresolved reserved request becomes one interrupted attempt on restart. |
| Verified B2 commit | Rebuild the archive through the last **contiguous verified** range using B2 alone, even with empty cron scratch. | Losing the collector volume can lose the unreplicated tail. Five minutes is the normal batch interval. An outage can extend exposure. Measure the age and bytes of this tail. |
| Poll continuity | Keep the same scheduler polling through the live format change. Reconcile every expected slot. | A [Railway redeploy with a volume](https://docs.railway.com/deployments/healthchecks) can interrupt polling. A gap record explains a missed poll and cannot recover its bytes. |

If uninterrupted HTTP sampling is mandatory, **hold the initial collector deployment** until a separately tested continuity mechanism is available. No second collector may poll against the same journal. If zero loss even on destruction of the volume is mandatory, require a second durable copy before acknowledging a commit and decide how to handle B2 outages. The asynchronous design below makes neither guarantee.

## What changes and what stays

The current [worker](../src/main.rs) exports raw pages, uploads, compacts, publishes compatible files, generates reports, refreshes static schedules, audits and cleans up on the collector. The [compactor](../src/archive.rs) reads journal rows and local payloads. Running the existing `collect` command alone would leave raw uploads unattended. The [current restore path](../src/storage/cache.rs) uses replay Parquet for rehydration. A full raw reader is the first dependency.

| Owner | Responsibilities after cutover | Persistent state |
| --- | --- | --- |
| `collector` on Railway, one replica | Poll, reserve attempts, validate, log outcomes, maintain conditional requests, seal and upload raw batches, reconcile slots, produce day indexes and expose health. | Existing `/data` volume, active log, sealed batches, conditional bodies, small SQLite control database and local restore evidence. |
| Collector maintenance task | Keep static checks, historical imports, the three-hour compatible schedule refresh, daily remote sample restore and bounded local cleanup running. Isolate heavy work and measure its memory separately. | Static versions and check results exported to B2, local caches, audit receipts and cleanup cursors. No realtime Parquet or realtime compatibility publishing after handoff. |
| `archive-nightly` on Railway, one replica | Discover ready and revised days, verify raw inputs, generate and verify replay, publish realtime compatibility data, compute linkage, quality and cost reports, write completion receipts, then exit. | Independent `/work` volume for the process lock and disposable scratch. No collector mount, journal, feed credentials or polling code path in this command. |
| Private B2 archive | Authority for committed raw attempts, payloads, configuration history, immutable coverage records and derived generations. | Existing v1 history plus additive versioned metadata. Retain remote raw and quarantine indefinitely. |
| Cloudflare | Continue serving approved compatible data via the [gateway](almanac.md) and [R2 workflow](../deploy/cloudflare/README.md). | Unchanged paths, policy, revocation and refresh cadence. No raw access. |

Keep `schedule-publisher` out of the change. Confirm that exactly one process owns schedule aliases. If static work dominates daytime RAM after migration, measure and split it in a later change.

### Capture contract

1. Preserve every field of [Capture](../src/model.rs) and store **sequence explicitly** beside it. Keep the same `attempt_id`, feed identity, configuration version, scheduled and actual timestamps, HTTP metadata, outcomes, errors, validation results and body length/hash. Preserve distinct attempts at a repeated feed slot.
2. Store exact decoded HTTP response bytes as selected today. Do not parse and reserialize the protobuf for archival. Preserve unknown fields, presence, order, deletions, extensions, timestamp-only changes and valid empty snapshots. Keep invalid bodies in quarantine. Keep bodyless outcomes bodyless.
3. Record every 304 with its original timing, metadata and reference to the confirmed bytes. Pin the last usable body and validators per feed through restart. Make each published batch independently restorable, including a 304 that refers to yesterday's body. A missing required body blocks publication.
4. Start with the existing [GTFRAW01](../src/raw.rs) pack codec and small Zstandard blocks. Let compression handle repeats. Defer optional within-batch deduplication until measured benefits justify it. Only share byte-identical bodies after length, SHA-256 and byte comparison. Never suppress an observation or use a semantic GTFS delta as the sole copy.
5. Freeze archive identity, destination, feed configuration history, schedule windows and format versions with each input. Store sanitized identities and configuration hashes. Exclude credentials and secret header values. Keep raw, quarantine and operational metadata private.

## Implemented raw bundle format

The maintenance worker snapshots the committed sequence every five minutes.
Each page contains at most 1,024 attempts. Arrivals after the snapshot stay
in the journal for the next pass. Extra publication work can trigger uploads
without resetting the raw timer. A busy worker, restart or catch-up pass can
change the observed interval and number of pages.

The v2 writer orders body references by scheduled UTC date, validity and
feed. For each feed it preserves the existing independent four-observation
`GTFRAW01` frames, including exact protobuf bytes and repeated body references.
It appends whole frames to one output buffer and splits before the next frame
would exceed 8 MiB. One large frame can exceed the target. Each bundle covers
one day and one validity class. Quarantine is always separate.

The manifest includes all capture records and their ordered sequence numbers,
even when every attempt lacks a body. Each artifact has a byte count and SHA-256.
Its blocks identify the feed, original sequences, byte offset, length and frame
SHA-256. The reader rejects gaps, overlaps, misaligned indexes, unexpected
bodies, inconsistent lengths and digest mismatches. Daily storage accounting
uses frame lengths so sharing an object never multiplies its cost across feeds.

The durable switch is one-way for this release. The writer uses the existing
upload receipts and maintenance lock. It does not introduce additional bucket
credentials, change polling, remove SQLite rows early or move nightly work.
The control log, checkpoint and publisher design below describes later stages.

## Durable write path

### Collector and SQLite

Implement a single serialized commit path shared by normal polls, skipped slots, outage recovery and interrupted attempts. Keep [scheduler supervision](../src/collector.rs), bounded HTTP concurrency, retry behavior, slot offsets, disk reserve and `collector.lock`. Keep maintenance exclusive under `maintenance.lock`. Move compression and network work off the polling path.

1. Reserve the attempt durably **before** HTTP. In SQLite retain pending IDs, per-feed origin and progress, retry deadlines, config version, recovery ranges, schedule watermarks, validator pins, sequence high-water, active segment offset, upload work and compact health counters. Retain enough checkpoint information to reconstruct these values at an exact sequence.
2. Assign the next sequence under the writer lock. Append a versioned, length-delimited frame with attempt metadata, optional body, content hashes, progress change and frame checksum. Use a capped frame size consistent with existing permitted responses. Sync the file and its directory when created. A complete durable frame is recoverable even if the SQLite update fails.
3. In one SQLite WAL transaction with `synchronous=FULL` advance the sequence/offset, update progress and pins, clear the reservation and account for the outcome. Acknowledge only after both steps succeed. On uncertain commit, stop the writer and reconcile before assigning another sequence.
4. At startup verify the checkpoint and scan the remaining log **before** resolving pending requests. Adopt complete matching frames once, replay progress idempotently and reject conflicting IDs or sequences. Save an incomplete final fragment for diagnosis. Truncate only a proven incomplete, uncommitted suffix beyond the checkpoint. A checkpoint ahead of durable bytes, interior corruption or a missing sealed segment requires recovery from a proven copy. Never silently skip ahead.
5. Seal at five minutes or a configured byte limit, whichever comes first. Sync and atomically rename on the same filesystem, sync the directory, then queue the frozen range. Recover unqueued sealed files by scanning the bounded active directory. Keep a bounded queue in RAM and let disk absorb network backlog. Apply backpressure and alert before the reserve is exhausted.

SQLite should grow with active feeds, unresolved work and a bounded reconciliation window. Store long-term attempts in the log and B2. Evict completed queue entries only after their proofs are archived and a verified checkpoint covers them. Replace recursive scans of the historical outbox with a queue of pending ranges. Track queue depth, SQLite and WAL size, checkpoint time, open file count and resident memory.

### Daytime memory budget

- The [current configuration](../config/feeds.toml) allows 16 requests and 16 MiB per response. At the limit, response bytes alone could occupy 256 MiB. Keep a separate byte budget for buffered bodies across requests, validation, conditional reuse and uploads. Start a load test at 32 MiB total in-memory response buffering and spill larger bodies to temporary files on the persistent volume. Stream hashing, framing and compression. Include spill space and all outstanding reservations in the disk admission check.
- Use the existing fast compression setting for logged bodies, then repack sealed files with one background encoder. Limit the number of active pack buffers, stream read-back verification and release buffers between batches. Keep conditional bodies on disk with small in-memory references. Separate temporary files from durable frames so recovery can identify each.
- Start with an 8 MiB aggregate SQLite page-cache budget across the control connections and bounded WAL checkpoints. Measure lock waits and polling latency before tuning. Keep incremental spool accounting and inspect file-backed pages and kernel slab as well as process RSS. The [previous production measurements](benchmark.md#follow-up-on-spool-inventory-and-database-residency) show why a smaller SQL database alone is insufficient.

### B2 commits and discovery

Use the existing private destination. The raw v2 keys below are implemented. The control keys are proposed. Link any later archive epochs through control metadata at an exact sequence without resetting numbering or changing existing raw keys.

| Proposed key or existing input | Contents and rule |
| --- | --- |
| `manifests/raw/v1/…` and its existing packs | Read in place. Preserve existing hashes, paths and original bytes. |
| `control/v2/legacy/<range>-<sha>.json.zst` | Verified mapping from legacy manifest and attempt IDs to original sequences, plus source evidence where needed. |
| `{raw,quarantine}/v2/date=<date>/<first>-<part>-<sha>.gtfr.zst` | Immutable cross-feed bundles separated by scheduled UTC date and validity. |
| `manifests/raw/v2/<first>-<last>-<sha>.json.zst` | Ordered sequences, capture records, bundle references, indexed frames and digests. Include pages with zero bodies. |
| `control/v2/transitions/<epoch>-<sha>.json` | Predecessor, handoff sequence, checkpoint digest, last old and first new manifest digests and writer version. |
| `control/v2/checkpoints/<epoch>/<sequence>-<sha>.json.zst` | Restart state at a verified boundary, including feed windows, retry state, recovery ranges, active validator body references, pending reservations as of the checkpoint and applied range digest. No credentials. |
| `control/v2/days/<date>/<revision>-<sha>.json.zst` | Cumulative input index, predecessor digest, covered sequences, ordered attempt digest, roster and slot evidence, closure status and exact manifest references. |
| `control/v2/receipts/<kind>/<date>/<sha>.json.zst` | Destination-bound evidence of verified uploads, actual PUT times where known, processing inputs, outputs, restore checks and completion. |

Freeze encoder version and range boundaries before upload. Write packs first. Stream each object back and verify length and SHA-256. Publish the immutable raw manifest last and verify it the same way. Persist a local receipt only after successful read-back. Reuse an existing verified object on retry. A conflicting object, fork or destination mismatch blocks that range and alerts. A timeout after PUT requires inspection before retry.

Advance the remote watermark only through consecutive verified commits. Never treat listing order, a maximum sequence, an ETag or a successful PUT alone as proof. Use paginated discovery plus immutable references and predecessor links. On every run revisit outstanding holes and newer revisions. Reconstruct any fast lookup index from manifests and receipts. Keep the last proven generation available when newer inputs are incomplete.

Publish a verified control checkpoint for each sealed range and at every writer transition. Bind it to that range's frozen state, even when uploads lag. Include the replayable changes to scheduling state in each v2 manifest so a previous checkpoint can catch up. Resolve checkpoint reservations against all later verified attempts before declaring interruptions. Capture recovery also needs separately provisioned credentials and a single authorized writer.

### When a UTC day is safe to process

- Build the expected slot grid from the effective configuration and per-feed activation windows. Group by **scheduled UTC day**, even when the request finishes later. A range can contain several dates. Index all of them.
- For a day to close, account for every expected slot with its actual outcome or an explicit reason for a missed poll. Retain extra attempts and count duplicate slots separately. Require no unresolved reservations or outage recovery intervals affecting the date, and a verified chain through the closing sequence. Record first-day or unknown history as `partial_or_unproven`. Never invent observations or silently mark an incomplete date complete.
- Use a versioned, length-prefixed canonical encoding to hash ordered tuples of sequence, attempt ID, every capture field, body presence, length and SHA-256. Distinguish absent, null, empty and zero values. Record totals per feed and outcome. Compare independently computed collector and B2 digests. On mismatch, emit a private diff by sequence and attempt ID and hold the affected outputs.
- Emit a new cumulative revision for late attempts or corrected input evidence. Recheck the revision immediately before publishing, and reconcile again on the next run. Never append a second daily total to the first. A late scheduled day D changes replay D and can affect compatible fetch days D and D+1. Recompute their dependent reports and inventory as needed.

## Separate Railway nightly service

Use distinct entry points from the pinned build. `run` keeps the collector responsible for capture and raw upload. `nightly --once` refuses a collector data directory and exits without starting a scheduler or health server. `nightly --once --shadow` can read production inputs and write only to isolated scratch. Enforce the distinction with credentials as well as configuration.

- Configure `archive-nightly` with one replica and a dedicated mount. Acquire an exclusive OS file lock on the required `/work` mount for the entire run, including all upload tasks. Refuse a missing/wrong mount. All manual runs use the same service and lock. The lock cannot coordinate separate volumes. Fence other publishers by disabling their jobs and removing their write access before handing over.
- Proposed Railway schedule is `*/15 7-10 * * *` in UTC. This gives one nightly processing window with retries. Most invocations should exit quickly when receipts are current. Apply [the existing Central-time cutoff](../src/archive/schedule.rs) in code, including the spring-forward jump. Keep the 04:00 America/Chicago verified replay deadline. A late invocation must still process overdue work.
- [Railway Cron Jobs](https://docs.railway.com/cron-jobs) can start late and skip a run while the previous one is active. Use a monotonic runtime limit, a no-progress timeout, cancellation with joined tasks and an external missed-completion alert. Start with a 45-minute run limit, 10-minute stall alert and 03:30 Central warning. Tune against shadow runs. Page on missing verified replay at 04:00. Allow an operator to rerun the same command outside the window.
- Start shadow testing with the existing 2 vCPU / 3 GB envelope and one agency at a time. Measure peak scratch during full restore, sort, verify, upload and retry. Size the independent volume from that measurement with at least 15% free after peak. Cap downloads, decompression, row groups, active writers and upload buffers. Never load an entire date into RAM.
- Use [scoped B2 application keys](https://www.backblaze.com/docs/cloud-storage-application-keys) by destination, capability and prefix, using separate clients for disjoint prefixes where needed. Split collector raw/control, static publication, nightly input read and derived publication access. Keep deletion permissions off raw and quarantine. Restrict any required alias removal to the existing compatible path. Test denied writes in isolation. Keep production publisher credentials out of shadow.

### Processing order and restart behavior

1. Enumerate all eligible incomplete, revised or overdue days from B2. Pin their exact input manifests, mappings, generation IDs, static versions, configuration and publication policy. Include the predecessor scheduled day for each compatible fetch day. Record the input fingerprint, build and schema versions. Resolve stale partial uploads before resuming.
2. Stream and verify raw manifests, referenced pack bytes, block bounds and individual bodies. Spool a bounded local index by agency, scheduled date and sequence. Implement one paged input interface for the current journal and the B2 reader. Reuse [encoding](../src/archive/encode.rs) and [verification](../src/archive/verify.rs). Preserve deterministic ordering and batch semantics for body IDs. Include quarantines in the raw proof even where replay excludes their bodies.
3. Prioritize complete replay coverage across agencies before secondary work. Publish verified immutable shards and their manifests in [the existing format](schemas.md). Compare sequence coverage and digest to the pinned input. A failed agency stays pending and other agencies can finish. Never publish a partial generation as complete.
4. Run [compatible publication](compatibility.md) using the correct pair of scheduled days and existing fetch-time precision. Verify immutable files, then canonical copies, agency/day commit and inventory in the existing order. Keep the previous successful commit available on failure. Repair interrupted canonical copies from the chosen generation. Check the next scheduled R2 sync against approved inventory and sample files, including access restrictions.
5. Adapt [reporting](../src/reporting.rs) to consume B2 upload evidence and [static inputs](static-gtfs.md) instead of local-only state. Preserve true PUT and verification times, unknown legacy upload times and unresolved linkage statuses. Compare [daily report](daily-reports.md) coverage, freshness, error counts and bytes. Expose receipt and processing overhead separately.
6. Write verified completion receipts per stage and agency, followed by a day summary listing outstanding work. Key them by exact input fingerprint and output generation. On restart validate existing outputs before reuse, repair missing receipts, and resume only missing or superseded work. Clean scratch after durable results. Losing `/work` between runs must be harmless once exclusive ownership is re-established.

## Implementation sequence and rollout gates

Each row is a reviewable change. Integrate dormant collector behavior into one backward-compatible bridge release to minimize collector redeployments. Keep service deployments independently pinned. A push to the nightly service must never restart the collector.

| Step | Deliverable | Evidence required to advance |
| --- | --- | --- |
| 1. Read v1 remotely | Add a full v1 decoder alongside [raw export](../src/raw.rs) and [sample audits](../src/storage/audit.rs). Add a read-only `verify-raw --date …` comparison against committed replay. | Reconstruct two adjacent closed UTC days and a busy weekday from B2 on empty scratch. Verify every body, all attempts and sequence mappings. No production writes. |
| 2. Separate compaction | Extract the paged source in [archive.rs](../src/archive.rs), implement B2 input and isolated nightly output, then adapt [publication](../src/storage/publication.rs) and reporting. | Same logical tables, attempt identities, reconstructed bytes, coverage and compatible outputs as v1. Rerun on empty scratch and after a crash. |
| 3. Prepare the bridge | Add the durable control records, legacy indexes, v2 log, cutover command, receipt importer, health and recovery tools behind persistent modes in [main](../src/main.rs), [journal](../src/journal.rs), [storage](../src/storage.rs) and [monitoring](../src/monitoring.rs). | Synthetic crash matrix, restored-volume rehearsal, same-process switch and reverse migration both pass before deploying any of this to the collector. |
| 4. Shadow production | Back up, deploy bridge in v1 mode, then feed its shadow log asynchronously from the **same committed v1 attempts**. Run nightly on Railway with isolated outputs. | At least three consecutive complete days including a busy weekday and midnight boundaries. Zero missing, extra or changed attempts. Successful replay by deadline and full post-crash retry. |
| 5. Transfer publication | Let the cron service become sole realtime derived publisher while the collector still writes v1 raw. | One full nightly cycle with verified replay, compatible inventory, reports, a restore and downstream R2 checks. No old publication tasks or credentials active. |
| 6. Switch capture | Execute the sequence barrier below. Keep v1 history, frozen state and rollback tools. | Prove the last v1 range, first v2 range, entire mixed day and both affected fetch days. Pass an empty-scratch rebuild and restore. |
| 7. Observe and retire | Compare seven complete days under comparable traffic. Remove old code or reclaim local duplicates only in a separate reviewed change. | All safety gates green, no unexplained misses, tested disaster recovery and measured resource benefit. Keep the v1 reader and remote history. |

## Migration runbook

### A. Establish the baseline and protect v1

1. Pin the current image, bridge image, sanitized configuration hash, storage identity, producer roles and public policy. Record per-feed cadence, latest poll, outcomes, scheduler delays, pending attempts, upload lag, RAM and disk. Freeze feed and schema changes for the handoff. Keep outage recovery active.
2. Inventory B2 history by paginating v1 raw manifests, replay manifests, compatible commits, reports and audit receipts. Start with the dates needed for shadowing, then cover all legacy ranges before retiring v1. Match objects by full destination, key, size and digest. Record missing or conflicting evidence explicitly. Re-upload missing committed inputs from a verified local copy under the normal protocol. Never fabricate missing raw from a projection.
3. A [v1 manifest](../src/raw.rs) includes first and last sequence and an ordered list of captures. It omits individual sequence numbers. Accept `first + ordinal` only when length equals `last - first + 1`, ordering and adjacent ranges agree and the attempt mapping checks against the journal or committed replay. Otherwise join by `attempt_id` to trusted sequences and persist a verified mapping. Hold ambiguous dates. Do not renumber history.
4. Suspend local eviction for the migration window and pin all inputs, outstanding exports and conditional bodies. Budget disk for the backup, shadow duplication, normal growth and outage backlog. Calculate hours to the 15% reserve using observed peak growth. Time-box the hold and cancel shadow work first if headroom falls. Leave remote deletion disabled.
5. Take a fresh [Railway volume backup](https://docs.railway.com/volumes/backups) and a consistent application checkpoint. Use the [SQLite online backup API](https://www.sqlite.org/backup.html) for a live WAL database. Pin and independently copy all referenced payloads, outbox inputs, static state and control files at that checkpoint. Verify their hashes and run SQLite integrity checks. Keep an independent protected copy. Restore in isolation with polling and production writes disabled. Prove a full replay and conditional-body recovery. Record the checkpoint sequence and the exact later ranges needed to catch up.
6. Roll the bridge out once in v1 mode after the restore drill. Drain requests on termination and flush outstanding commits within the shutdown budget. Check restart recovery against the pre-deploy slot grid. Report every missed or interrupted poll separately. Never claim that a slot was captured because a gap record exists.

For a full day at the present 67 active feeds and 30-second cadence, expect 192,960 scheduled slots. Derive the actual expectation per configuration window. A successful HTTP count, an entity count or a public feed count cannot substitute for the slot ledger. At five-minute intervals, a normal full day would produce 288 input ranges before size-based splits. Measure B2 request counts using the actual number of packs per range.

### B. Prove equivalence while v1 remains authoritative

- Backfill control metadata for v1 from verified receipts, configuration, static versions and the trusted mapping. Continue producing these indexes as v1 exports. Bootstrap the new reader using the existing objects in place. No mass rewrite of B2 or Cloudflare.
- Copy committed v1 attempts into the shadow writer with their original identities and bytes. Use a separate directory, namespace and cursors. If shadow work falls behind, replay the pinned v1 source later. Never issue a second HTTP request, wait for shadow uploads during a poll or use a shadow receipt to authorize cleanup.
- Compare **v1 journal → v1 B2 → shadow B2 → restored replay** at the same sequence boundary. Check both directions of the sequence and attempt-ID sets, all field values, payload presence, length, SHA-256, reconstructed bytes and quarantine coverage. Compare per-feed slots, outcomes, duplicate slots, normalized table rows and entity order. Check compatibility day assignments, static linkage and reporting against identical input snapshots. Allow documented differences in compression, file layout, build metadata and processing timestamps only.
- Require an independent diff with zero unexplained differences, an empty-scratch retry, no unexpected public writes and sufficient reserve. Archive the comparison, versions, hashes, run times and memory measurements privately. Keep live agency data out of the repository and CI.

### C. Move publication first

1. After a successful nightly cycle, stop admitting v1 realtime compaction, compatibility and report jobs. Continue polling, raw export, static refresh and audits. Drain in-flight jobs, pending uploads, retries, stale alias operations and queued inventories. Verify their final receipts. Record each agency's last committed source and fetch-day generations.
2. Persist the v1 publishing fence across restarts, including the generic outbox uploader. Replace broad credentials with scoped ones and prove the collector cannot mutate the transferred paths. Do not grant the cron job canonical publishing rights until the old writer is fenced. Keep static-specific rights separate.
3. Seed the nightly job from verified current generations. Have it run a read-only reconciliation first, then enable normal publication. No duplicate generation for an already complete input. Import the verified B2 receipts into collector health and retention. Keep cleanup held until the importer understands both formats and both fetch dates.
4. Verify one complete cycle from **v1 raw only**. Inspect a replay restore, the inventory, a gateway read and the next eligible R2 sync. Keep the collector on v1 if any of these fail. A publication outage must never block capture.

### D. Switch the single live writer

Choose a quiet period away from UTC midnight and the nightly batch. Keep the same process and lock. Require a healthy raw backlog, verified current backup, no unaccounted gaps, no unresolved recovery intervals and enough free disk. Rehearse with both formats present on a single scheduled day.

1. Prebuild a fresh v2 control database and pin the active conditional bytes. Catch up to v1 while polling continues. Use a local, authenticated operator action inside the bridge to request the change. Keep this control off the public network. Shadow output cannot become canonical by changing a prefix.
2. Briefly serialize **all** operations that change scheduling, reservations, progress, gaps, sequence allocation and commits. Do no network work under this barrier. Let in-flight HTTP finish into bounded buffers. Abort back to v1 before the switch if final state transfer would breach the tested polling budget.
3. Read **W = `Journal::latest_sequence()`** from `capture_sequence.high_water`. Eviction and rehydration make `MAX(captures.sequence)` unsafe. Snapshot pending IDs, original request metadata, per-feed progress, retry deadlines, origin, schedule watermarks, recovery state, config and conditional pins. Record `raw_export_pending_end`, `raw_export_sequence` and verified remote coverage independently. Verify the final v2 checkpoint at W, including the pending set.
4. Flush the checkpoint and a versioned handoff record on `/data`. Atomically replace the active-writer pointer on that filesystem, sync the parent directory, then release the barrier. On restart before replacement, v1 owns writes. After replacement, v2 owns writes. A missing, invalid or inconsistent pointer after initialization blocks startup pending reconciliation. Refuse an old binary that could ignore the fence through deployment policy.
5. Finish transferred in-flight attempts under the **same IDs** in v2. The next durable frame has sequence **W+1**. Resolve an interrupted reservation once after frame recovery. The old journal is frozen for capture writes. Its exporter may only finish and verify ranges through W, including any frozen partial export page. Store upload bookkeeping separately from the frozen capture snapshot.
6. Upload v2 batches asynchronously, even if the last v1 range needs retry. Keep the first v2 range staged until its predecessor digest is known. Publish the transition record only after both sides verify. Hold the remote contiguous watermark and mixed-day closure at the first missing range. Never use `raw_uploaded_sequence` alone to certify the handoff.
7. Reconcile all data through W and through a fixed post-switch high-water H. Require one owner per sequence, identical pending-ID outcomes, no reused attempt IDs and exact equality of local and B2 digests. Verify every slot across the barrier and each feed's first subsequent response. Recheck after the mixed day's nightly run and after the next fetch day closes.

For example, if W is 8,400,000 and B2 has verified only through 8,399,950, v1 still owes 50 attempts. The first new sequence is 8,400,001. Even if its pack arrives first, remote coverage stays at 8,399,950 until all 50 attempts and the bridge between formats verify.

### E. Sign off the handoff

Have the reconciliation tool emit one private, machine-readable record per cutover. It should return a failing exit status for any unmet check. Store the record with the transition evidence and link the follow-up nightly receipts when available.

| Evidence | Passing condition |
| --- | --- |
| Writer epoch, config hash, destination, W, H and both boundary manifest hashes | Exactly one predecessor, first v2 sequence W+1, verified B2 coverage through H without holes. |
| Expected and observed attempt digests, counts by feed and outcome, missing, extra, changed and duplicate-ID sets | Digests match independently. All four difference sets are empty. |
| Pending IDs at W, subsequent resolutions, per-feed slots and conditional references | Every transferred ID resolves once, every referenced body restores, and any interruption is reported separately. Unexplained gaps block approval. |
| Mixed-day replay, both affected compatible fetch days, reports, restore evidence and R2 inventory | Current generations reference the intended inputs, match the private comparison and pass downstream checks. Keep the retention hold until the final dependent date closes. |

## Rollback and disaster recovery

| Problem | Safe action | Condition to resume |
| --- | --- | --- |
| Shadow or bridge fails before the switch | Stop shadow work. Keep v1 writing. If a binary rollback is necessary, use the tested backward-compatible image with the current journal and publisher fence intact. | Diff the full interval again and verify the pending set. |
| Nightly job fails at any stage | Keep collecting and uploading. Stop the faulty publisher, retain its inputs, lock out other writers and rerun the last good B2-capable job. Repair aliases only from verified immutable generations. | Replay coverage, commit, inventory and reports reconcile. Only hand publication back to the v1 worker if it can read every affected input and the cron writer has been fenced. |
| B2 outage or timeout | Queue sealed ranges on disk and retry with bounded exponential backoff and jitter. Prioritize capture and raw uploads. Suspend shadow work, derived downloads and discretionary maintenance. Expand storage before reserve exhaustion. | Verify exact objects after uncertain PUTs. Reconcile the oldest hole forward, then rebuild affected days. Never drop backlog to meet a disk target. |
| Failure after the writer switch | Keep the v2-aware bridge and authoritative epoch. Prefer repairing the reader or rolling forward. Preserve the local tail before changing binaries. | Reconcile the writer pointer, durable log, SQLite progress, uploaded ranges and pending requests before restart. |
| Hash conflict, missing sequence or competing publisher | Freeze affected publication and cleanup. Retain both candidates, identify the last unambiguous commit and isolate the cause. Continue capturing when the writer and local durability are sound. | Independently restore and compare the disputed range. Require operator review of unresolved conflicts. |
| Collector volume lost | Fence the lost instance first. Restore the last verified checkpoint onto a separate volume, replay verified B2 ranges past it and rebuild conditional pins, pending state and slot coverage. | Confirm the old instance cannot return. Report the exact last confirmed sequence and uncertain time interval. Record unobserved slots honestly before resuming. |

**Never boot stock v1 against the snapshot at W after v2 has accepted work.** To reverse the capture format, restore a private working copy at W. Stream all subsequent verified B2 attempts and the local unuploaded tail into it with original sequences, IDs, bytes and progress. Include the new pending set and validator pins. Catch up while the sole live writer continues. At a second barrier W2, apply the final delta, compare both directions and activate a new epoch at W2+1 using the same durable pointer protocol. Keep the mixed-format reader. If equality cannot be proved, do not switch.

### Retention and restart evidence

Keep [existing local retention](local-retention.md) or longer during the migration. At default settings preserve seven complete UTC days plus today of compressed raw and quarantine. Keep duplicate local material at least one complete day. Pin pending segments, recovery inputs, current validators, unresolved ranges and the rollback checkpoint independently of age.

Before releasing the hold, prove destination identity, verified raw manifests and packs, complete committed replay, both affected compatible fetch-day generations when enabled, current raw and replay restore evidence and a recoverable checkpoint. Exercise [cache](../src/storage/cache.rs), [audit](../src/storage/audit.rs) and [retention](../src/storage/retention.rs) against mixed formats. Missing, stale or contradictory evidence blocks cleanup. Resume local reclamation in bounded batches with a durable cursor. Keep B2 raw deletion disabled.

## Verification and decision criteria

| Test | Required result |
| --- | --- |
| Kill before/after reservation, frame write, sync, SQL commit, rotation, pointer replacement or recovery | Restart terminates each reservation once, restores progress and pins, preserves every durable frame and never allocates an existing sequence. |
| Lost PUT acknowledgment, corrupt pack, partial manifest, fork, later range arriving first, unavailable bucket, low disk | No false coverage, deletion or premature day closure. Retry reuses verified objects. Alerts fire before disk exhaustion. |
| 304 across midnight or restart, empty feed, identical bytes, distinct header, repeated entities, optional fields, unknown extensions, invalid body, timeout, 429 and backoff | Exact capture metadata, bytes and quarantine behavior match the baseline. No extra upstream calls. |
| Late scheduled D arriving on D+1, repeated slot, feed added or disabled, recovery spanning midnight, both DST transitions | Correct expected counts, UTC partitions, compatible fetch dates, cumulative revisions, Central-time opening and deadline. |
| Cron crash between shards, commit, aliases, inventory and reports, overlapping launch, missing mount, stale input, empty scratch | One publisher, no false completion, idempotent recovery, previous valid immutable commit readable. |
| Restore with only B2 and a clean scratch volume, then reverse format at W2 in isolation | Rebuild every mixed-day artifact from remote inputs. Separately restore the simulated local tail for the rollback drill and prove sequence continuity. |

Add synthetic fixtures and fault injection to the Rust tests. Run `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --locked`, config validation and the Cloudflare contract tests before release. Production comparisons run privately, with only aggregate results stored in review artifacts.

### Seven-day scorecard

- **Fidelity** — zero missing, duplicate-by-ID, renumbered or changed committed attempts, zero missing bodies, zero unexplained slots and zero shadow-induced requests. Track upstream failures, intentional backoff, scheduler delays and deploy interruptions separately.
- **Availability** — measure request lateness and commit latency by feed, oldest unverified raw age, queue depth, disk runway, restore age, last verified replay, compatible commit, report and R2 refresh. Retain warnings at 15 minutes of raw backlog and 70% disk used, with urgent action at 85%. Alert independently of the cron process if it never starts.
- **Memory** — compare Railway's time-weighted collector memory over matching daytime hours, weekdays, feed mix and rates for seven days before and after. Also report p50, p95, peak, process RSS, cgroup anonymous/file memory, WAL size and static refresh spikes. Use the observed roughly 431 MB daytime sample as a provisional reference. Halving that means about **216 MB**. Treat **75–150 MB** as a stretch hypothesis. Do not lower the memory limit until the measurements include recovery and outage tests.
- **Total cost** — compare combined collector and cron GB-hours, CPU time, volume GB-days, B2 storage, requests, verification reads, transfer and retries. Report cron duration and peak memory separately. Moving computation out of the collector does not by itself establish a cost saving.

## Step 1 results

On December 14 the read-only verifier rebuilt three closed UTC dates using a fresh temporary directory. It read B2 raw packs and capture manifests as its only replay inputs. It used daily reports and existing replay objects solely to check the results. The [aggregate evidence](evidence/2026-12-14-b2-raw-replay.json) includes source digests, sequence boundaries and exact file totals.

| Scheduled UTC day | Attempts | Success | Failed | Skipped | Quarantined bodies | Identical Parquet shards |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-11 | 192,960 | 190,148 | 230 | 2,582 | 141 | 46 of 46 |
| 2026-12-12 | 192,960 | 192,579 | 55 | 326 | 18 | 45 of 45 |
| 2026-12-13 | 192,960 | 186,922 | 259 | 5,779 | 72 | 44 of 44 |
| **Total** | **578,880** | **569,649** | **544** | **8,687** | **231** | **135 of 135** |

All 22 agencies matched each day. Sequences 5,103,424 through 5,682,303 were consecutive. All 1,707,420,773 replay bytes matched by shard size and SHA-256. Quarantined bodies are included in the attempt outcomes and verified separately. This proves reproduction of the reported attempts, including explicit gaps. It cannot recover responses that were never captured.

The initial faster scans encountered B2 throttling. One production upload pass failed and kept its local copies. The collector verified 140 objects in the recovery pass. The successful run limited bulk reads to approximately 10 starts per second with four concurrent requests. The collector completed 27 upload cycles during that run with no further upload failures.

The three-day proof took about 138 minutes on the local machine, including 65,593 pack reads and full remote Parquet verification. The last two days took approximately 45 and 43 minutes after the shared scan. Before enabling production cron, benchmark the Railway shadow job with collector traffic, a shared read budget and resumable progress. Revisit the proposed 45-minute timeout. The replay proof alone does not establish that the entire nightly pipeline fits that window.
