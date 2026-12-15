# State machines and recovery contracts

This inventory covers the application-owned operational lifecycles in `src/`
as reviewed on 2026-11-17. A machine can be represented by control flow, ownership,
SQLite rows, files, timestamps, or an enum. The rows below describe interacting
machines, not one global archive status. Library-internal HTTP, SQLite, Tokio,
compression and Parquet protocols are outside this inventory.

The implementation decision is to preserve the existing durable protocols and
make shared decisions explicit where doing so improves operation and maintenance:

- **UX:** `status` and `/health` explain request backoff and retry eligibility;
  a failed local upload commit cannot leave its raw watermark ahead of its receipt.
- **DX:** collection and health use the same `RequestProgress::state_at` decision;
  `Journal::commit_upload` owns the transaction for upload completion.
- **AX:** named JSON states, the transition inventory, and recovery guards make
  automation inspectable without having to infer workflow from counters alone.

Existing journal keys, capture JSON, protobuf fidelity, archive schemas, retry
timings, publication ordering, and retention policies are preserved. The health
change adds a field; it does not persist a second copy of the derived state.

## Collection and process control

| ID / machine | Representation and owner | Transitions and guards | Failure / recovery contract |
| --- | --- | --- | --- |
| 01 Application process | Task handles, cancellation tokens and locks in [`main.rs`](../src/main.rs), `run`, `worker`, `main` | Startup → collector + supervisor + health listener → cancellation → task joins → runtime drain | Collection failure cancels shutdown; supervisor failure is logged while collection continues. Worker lock remains owned while the runtime drains blocking work. |
| 02 Maintenance child | Child ownership, uptime and restart delay in [`supervisor.rs`](../src/supervisor.rs), `supervise_with_policy`, `stop_child` | Spawn → running → exited/reaped → delay → spawn; shutdown → TERM/grace → KILL/reap | Delay doubles to 60 seconds, resets after five minutes stable. Replacement waits for the previous child to be reaped. Linux also kills descendants on natural leader exit; Unix shutdown signals the process group. |
| 03 Feed slot scheduler | Local `slot`, UTC offset, semaphores, cancellation and disk reserve in [`collector.rs`](../src/collector.rs), `run_endpoint`, `due_gaps`, `poll_slot` | Future slot → due → request permits → reservation → fetch; alternatively backoff / late / disk-pressure / shutdown gap | Backoff wins over scheduler delay for historical slots. Missing a deadline produces a gap; shutdown stops new work. Global permit remains held through validation and commit. |
| 04 Request retry eligibility | `consecutive_failures` and `retry_at` in `collector.progress.<feed>`; `RequestProgress` / `RequestState` | `ready` → `retrying` or `backoff` after failure; deadline expiry → `retrying`; valid response → `ready` | Three consecutive failures trigger exponential delay; 429 has a minimum delay; server Retry-After can extend it. Expiry is eligibility, not successful recovery. State is committed with the observation. |
| 05 Observation attempt | `pending_attempts`, capture outcome/validation strings and payload metadata; [`journal.rs`](../src/journal.rs), `reserve_attempt`, `commit_with_state`, `recover_pending` | Unreserved → reserved before HTTP → success / unchanged / failed; no-request paths → skipped | Payload is durable before capture commit. Capture, pending-attempt removal and progress commit together. A reserved attempt surviving restart becomes one interrupted failure. Pending is represented by table membership, not an extra serialized outcome. |
| 06 Conditional response cache | `Progress.snapshot`, config version and validators; `ConditionalSnapshot`, `fetch`, `update_progress` | No snapshot → valid response installs snapshot → conditional request → confirmed 304 reuses body; configuration change or disabling conditional requests → no snapshot | A 304 without a matching sent validator is a failure. Valid referenced bytes must exist when committed. Failed requests retain the previous snapshot. GC respects its payload pin. |
| 07 Offline slot recovery | `collector.origin.*`, schedule watermarks, `collector.recovery.*`, local scan cursor; `plan_recovery`, `recover_gap_batch` | Discover outage range → queue → bounded batches → drained; disk pressure → defer | Gap rows and recovery cursor advance atomically. Live polling continues separately. Repeated startup merges remaining ranges; compaction/reporting hold while relevant recovery remains. `RecoveryStep` is already explicit. |
| 08 Payload durability | Staging files, immutable hash paths and capture references; `Journal::store_payload`, `recover_spool`, `commit_with_state` | Temporary bytes → fsynced file → immutable publication → directory sync → journal reference | Interrupted staging is removed on startup. Durable orphan bytes can be reused. Missing or mismatched referenced bytes prevent committing the capture. |

## Export and publication

| ID / machine | Representation and owner | Transitions and guards | Failure / recovery contract |
| --- | --- | --- | --- |
| 09 Raw export page | `raw_export_pending_end`, `raw_export_sequence`, packs and manifest; [`raw.rs`](../src/raw.rs), `export_page` | Freeze bounded sequence range → publish packs → publish manifest → advance export cursor | Retry uses the frozen end even if newer captures arrive. Immutable writes reject conflicts. Captures remain available until separately verified eviction. |
| 10 Upload destination binding | Environment configuration and `upload_destination_sha256_v1`; [`storage.rs`](../src/storage.rs), `from_env`, `bind_destination` | Unconfigured → local-only; configured + no legacy receipts → bound; matching binding → usable | A changed destination or unbound legacy receipts blocks upload. Binding alone proves destination identity, not object durability. |
| 11 Object upload | Outbox artifact, remote existence, upload receipt; `upload_verified`, `upload_outbox`, `Journal::commit_upload` | Local → absent remote upload / existing remote reuse → full hash and size read-back → receipt + optional raw cursor commit | Conflicting objects fail. Manifests wait for dependency receipts. Receipt and monotonic raw cursor now commit atomically; failure leaves both unchanged. A crash after remote PUT but before local commit retries read-back safely. |
| 12 Multipart transfer | Multipart handle and remaining bytes; `put_file` | Create → upload bounded parts → complete; ordinary error → abort attempt | Completion precedes full read-back. Abort failure is logged. Process death may leave remote multipart housekeeping; it never creates local verified evidence. |
| 13 Daily compaction | Date cutoff, outage recovery, `compacted:<date>`, staged shards and immutable manifest; [`main.rs`](../src/main.rs), `compact_pending_days`; [`archive.rs`](../src/archive.rs), `compact_partitions` | Open/not-yet-eligible → eligible → stage → validate → install shards → manifest last → watermark | Late observations change the watermark and require a cumulative generation. Existing generations remain readable. Evicted dirty days require exact rehydration first. Disk reserve holds new work. |
| 14 Maintenance work scheduling | `background` JoinSet, `prefer_report`, five-minute timer; `worker` | Idle → compaction / compatible export / daily report / requested benchmark → progress or no work / error → next pass | At most one background task; new artifacts cause an immediate upload pass. Cache pruning and hydration wait for background completion. No work/error permits cleanup on a later pass; ordinary raw export/upload continues during background work. The boolean is a scheduling preference, not proof of publication. |
| 15 Compatible export | `compat_job:*` signature + manifest, exact source generations and temporary source stage; [`storage/publication.rs`](../src/storage/publication.rs), `prepare_compatibility_before`; [`compat.rs`](../src/compat.rs) | Missing/stale inputs → prepare source replicas → export immutable files → local manifest → job checkpoint | Signature ties configuration and previous/current scheduled-day sources to a fetch day. Reuse requires matching signature and local manifest. Uncommitted local metadata may normalize; committed bytes cannot change. |
| 16 Compatible publication | Immutable receipts, mutable canonical aliases, commit manifest, inventory, `compat_published:*`, `compat_published_source:*`, `compat_cleaned:*`; `publish_compatibility` | Verified current sources → copy aliases → retire stale aliases → commit → inventory → published checkpoint → two-fetch-day coverage → local replica cleanup | Failed publication retries while immutable sources remain. A scheduled day is covered only when both affected fetch days include its exact generation. Alias replacement is not one object-store transaction; immutable generation references remain the consistent replay source. |

## Restore and retention

| ID / machine | Representation and owner | Transitions and guards | Failure / recovery contract |
| --- | --- | --- | --- |
| 17 Remote restore audit | Audit lock, immutable daily reports, `last_remote_restore_audit`, `ParquetRestore`; [`storage/audit.rs`](../src/storage/audit.rs), `prepare`, `audit_for_day` | No eligible receipts → defer; raw restore → raw-only report / Parquet verified report; later Parquet availability → supplemental verification | Downloaded samples must match receipts and decode. Report is durable before state advances. Restart recovers a report whose state write was interrupted. A raw-only result is not full restore proof. |
| 18 Local partition eviction | Age cutoffs, receipts, restore evidence, compatible coverage, `pending_cache_partition_eviction`, `evicted_partitions`; [`storage/cache.rs`](../src/storage/cache.rs), `prune`, `finish_partition`; `Journal::evict_partition` | Held → verify exact remote generation → pending checkpoint → stage aggregates → commit rollups, GC queue, marker and `cache.active_eviction` together → delete up to 64 original rows per transaction → clear active eviction → remove verified replicas → clear checkpoint | Recheck coverage under lock. Later sequences survive every batch. Restart resumes pending work before selecting another partition. A restore cancels the deletion checkpoint. A retention increase preserves a now-too-recent checkpoint. Remote raw deletion is unrelated and stays disabled. |
| 19 Historical rehydration | Eviction marker, partial restored captures, verified staging; `hydrate`, [`archive/verify.rs`](../src/archive/verify.rs), `rehydrate_partition`; `Journal::finish_rehydrating` | Evicted → dirty/manual restore → download and verify → restore original sequences → verify coverage → remove marker/evicted rollups | Marker persists until full coverage is restored. Repeated rows are checked for exact identity; conflicting rows fail. Rollups exclude partial restored rows while the marker exists, preventing double-counting. |
| 20 Payload garbage collection | `payload_gc`, capture references and conditional-cache pins; `Journal::collect_payload_batch` | Queued → check under exclusive cache lock → pinned/deferred or referenced/retained or unreferenced/unlinked → dequeue | GC waits for row eviction to finish. The lock spans reference checks, unlinking and directory sync for up to 16 hashes at a time. Already absent files are safe to retry. A pinned hash stays queued. |
| 21 Local raw replica pruning | `raw_cache_prune_cursor`, age cutoff, raw manifest receipts and partition coverage; `prune_raw_replicas` | Select receipt page → check age/coverage → verify remote/local artifacts → remove replicas → advance cursor | Bounded passes preserve current and insufficiently covered data. This deletes local replicas only. The cursor stops advancing at the first held manifest so later passes reconsider it. |
| 22 Remote retention assessment | `ObjectStatus`, `Hold`, minimum age and evidence; [`storage/retention.rs`](../src/storage/retention.rs), `retention_report_page` | Recompute `held` / `permanent` / `eligible_after_review` from current proof | Already explicit and read-only. Eligibility never executes deletion. Missing, stale or conflicting evidence holds the object. Permanent history remains permanent. |

## Static data, reporting and diagnostics

| ID / machine | Representation and owner | Transitions and guards | Failure / recovery contract |
| --- | --- | --- | --- |
| 23 Static check and version | Per-agency lock, `pending.json`, `current.json`, request identity, staging/version directories and `CheckStatus`; [`static_gtfs.rs`](../src/static_gtfs.rs) | Startup forced check / interval due → pending → download or 304 → validate ZIP → reuse/publish version → check record → current state → remove pending | Check outcomes already use an enum. Request identity changes discard the prior conditional state. Recover pending as interrupted unless the completed record exists. Failed checks retain the previous valid version. Immutable versions have ZIP and metadata before exposure. |
| 24 Daily report | Coverage and source-set identity, `report.daily.v1.*`, `report.daily.hold.v1.*`, `PlannedDay`, report lock; [`reporting.rs`](../src/reporting.rs), `plan_day`, `publish_day` | No coverage/recovery/upload proof → held; exact source coverage → ready → immutable report → checkpoint; new coverage → new revision | Reuse requires matching coverage. Restart can adopt a durable report before its checkpoint. Hold reasons are recorded after the deadline. Upload separately requires verified report dependencies. |
| 25 Static linkage artifact | Temporary SQLite index, bounded staged outputs and manifest; [`static_gtfs/report.rs`](../src/static_gtfs/report.rs), `report` | Lock → verify realtime/static sources → index references → evaluate candidates → publish outputs → manifest last | Temporary workspace is disposable. Output identity includes source/results hashes. `Resolution`, `Timing`, `TripService` and index `Match` are explicit evidence classifications, not mutable feed lifecycle states. Ambiguity remains visible. |
| 26 Spool monitoring sample | `monitoring:spool:v1` with scan timestamp and optional previous sample; [`monitoring.rs`](../src/monitoring.rs), `sample_at` | Unsampled/interval elapsed → persist scan throttle → scan → persist forecast; interval not elapsed → cached sample | Failure preserves the last successful sample and throttle, preventing retry storms. Sample age and unknown growth remain distinguishable. The forecast does not authorize deletion. |
| 27 Requested benchmark and trials | `worker_benchmark:v1:<id>`, explicit `Status`, scratch directories and child result files; [`worker_benchmark.rs`](../src/worker_benchmark.rs); [`archive/live_benchmark.rs`](../src/archive/live_benchmark.rs) | New ID → running → succeeded / failed; running found on restart → interrupted; trials prepare verified inputs → isolated child → validate result → aggregate report | IDs are single-use and bound to a date range. Failed/interrupted IDs require a new request ID. Report bytes are durable before success state. Trial results must agree on replay/query evidence; scratch data is disposable. |

Additional local protocols are nested within these machines: immutable file
publication (`durable_write`, `install_immutable`, linkage `publish`), staged
Parquet writer open/flush/close, and snapshot iteration across shards/batches.
They have bounded buffers, ordered finalization and validation rather than
durable workflow statuses. Manual `restore` follows bounded download → supplied
SHA-256 verification → durable output; `reconstruct` follows manifest/shard
verification → capture/body lookup → payload verification → durable output.
Neither command marks a partition rehydrated or records restore-audit evidence.
Config profiles, feed kinds, table/layout enums and
static resolution labels are classifications; introducing transitions for those
values would imply behavior the application does not have.

## Request state contract

`status` and `/health` retain the existing per-feed counters, `retry_at`, and
`last_valid`. Each existing persisted feed entry gains `request_state`:

```json
{
  "consecutive_failures": 3,
  "retry_at": 60000,
  "last_valid": null,
  "request_state": { "state": "backoff", "until_ms": 60000 }
}
```

This example is evaluated before Unix millisecond 60000. All values ending in
`_ms` and the existing `retry_at` use UTC Unix milliseconds.

| State | Meaning | Operator / agent interpretation |
| --- | --- | --- |
| `ready` | No future backoff deadline and no consecutive failures | Eligible under retry policy; inspect timestamps and capture counts for actual progress. |
| `backoff` | Evaluation time is strictly before `until_ms` | Expect skipped backoff slots. Allow the deadline to expire; repeated restarts do not clear durable retry history. |
| `retrying` | No future backoff deadline, but failures remain | The next scheduled slot is eligible to try again. A valid response, including a confirmed 304, clears failures. |

```mermaid
stateDiagram-v2
    [*] --> ready
    ready --> retrying: failure without delay
    ready --> backoff: failure with delay
    retrying --> retrying: failure without delay
    retrying --> backoff: failure with delay
    backoff --> retrying: deadline reached and failures remain
    backoff --> ready: deadline reached and no failures recorded
    retrying --> ready: valid response committed
    ready --> ready: valid response committed
```

The scheduler evaluates the original slot time, so a historical slot inside a
backoff window remains a backoff gap after wall-clock expiry. Health evaluates
at its response timestamp. A missing feed entry means no stored progress is
available; it is not synthesized as ready. Conditional snapshots remain omitted
from health output.

This field describes the last committed request policy. It does **not** prove
that the collector process is alive, that the feed is enabled in the current
profile, that a request is in flight, or that publisher data is fresh. Inspect
`last_scheduled_at`, `last_valid`, header/vehicle timestamps, gap counts, and
process supervision together. HTTP 200 means the health report could be read;
HTTP 503 means report generation failed. `remote_configured` is configuration
presence, not verified backup coverage.

## Upload completion invariant

Before this change, `upload_outbox` wrote `raw_uploaded_sequence` before writing
`uploaded:<manifest-key>` in a separate transaction. A crash or receipt write
failure could leave the watermark ahead of the local verification evidence.
Other receipt checks still gated operations, but consumers could observe an
inconsistent completion state.

`Journal::commit_upload` now takes an immediate SQLite transaction, records the
verified receipt, advances the raw cursor only if greater, and commits both.
No transaction is held across network work. Ordinary artifact receipts do not
change raw coverage. Existing object keys, receipt JSON and journal schema stay
the same. This prevents new split commits; it does not retroactively certify or
rewrite older receipts.

## Verification and future changes

Focused regression tests cover both upload-write failure points with SQLite
abort triggers, reopening the journal, duplicate/older receipts, retry expiry,
successful recovery, legacy progress JSON, historical gap precedence, additive
health fields, snapshot omission and read-only status behavior.

The existing suite additionally exercises SIGKILL capture boundaries, repeated
offline recovery, raw export retry, storage outages, manifest dependency gating,
compatible publication, eviction/rehydration and restore-audit recovery.
Repository gates remain `cargo fmt --all --check`,
`cargo clippy --all-targets -- -D warnings`, and `cargo test --locked`.
On the local macOS checkout, all three gates and `validate-config` passed:
96 tests passed and four were intentionally skipped (the subprocess helper is
invoked by crash tests, plus live payload, live B2 and Linux-only opt-ins).
HTTP fixture tests required loopback access outside the sandbox.
Live B2 and archived-payload opt-in tests require separate evidence; local tests
cannot replace rollout observation or prove every possible failure interleaving.

When changing a machine, update its row and test the boundary it owns. Derive
status from authoritative evidence; keep multi-key completion in one transaction
when possible. Retain replay-safe checkpoints across filesystem/object-store
boundaries. Preserve single-owner locks, manifest-last publication, exact source
identity and restore gates. Do not enable raw deletion as part of state modeling.
