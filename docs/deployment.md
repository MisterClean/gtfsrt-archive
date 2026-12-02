# Initial deployment

Provisioned 2026-11-14 for the private repository
`MisterClean/gtfsrt-archive`.

- [Railway project](https://railway.com/project/6410b689-95bf-47b7-953c-0a3292ac1474)
- Service: `collector`, production, one replica in US East
- Persistent volume: `archive-spool`, `/data`, 10,000 MB
- Runtime limits: 1 vCPU and 1 GB; sleep disabled, overlap disabled
- Build: auto-detected root Dockerfile; start `gtfsrt-archive run`; health `/health`, 60-second startup timeout; 30-second drain
- Private B2 bucket: `gtfsrt-archive-mclean`
- B2 endpoint: `https://s3.us-west-001.backblazeb2.com`, region `us-west-001`
- B2 encryption enabled; lifecycle keeps all versions
- Profile: `canary` (MBTA, IndyGo, Santa Cruz METRO, RIPTA; 12 endpoints)

The B2 application key is restricted to this bucket and stored only in Railway
variables. The user approved the web console's broad read/write capability set,
which includes `deleteFiles` and bucket-setting capabilities within this bucket.
The code never deletes remote objects. Before enabling production retention,
replace this key with a Native API-created least-privilege key without
`deleteFiles`, and keep deletion credentials separate. Do not generate or rotate
an account-wide master key as part of ordinary collector maintenance.

## Rollout gates

The initial release contains the collector, uploader, static version archive,
Parquet compactor, validator, exact replay, compression benchmark, health summary,
and a fail-closed retention-report command. The supplied 272 fixture responses
were validated offline. There are synthetic regression tests for interrupted
writes/publication and storage dependency failures; this is not evidence of a
seven-day live soak test.

Collection began at 2026-11-14 23:07:52 UTC. The first five-minute window had
120 successful captures, including ten valid empty feeds, with no starts more
than five seconds late. A redeploy preserved the journal and verified upload
receipts; by 23:24 UTC the service had 402 successful captures and no reported
poll failures. Each uploaded object was downloaded again for SHA-256 verification.
The live container was using about 89 MB at one observed instant; that is not a
monthly average or a daily compaction peak. See the [startup evidence](evidence/2026-11-14-canary-start.json)
and [restart evidence](evidence/2026-11-14-canary-redeploy.json).

The release `ef9bb87` passed all 36 Rust tests, formatting, Clippy, and GitHub CI.
Deployment `2e9c2451-6009-4814-8d96-e77f6bd23ae7` became live at 23:33 UTC.
The journal then contained 623 successful polls and one explicitly recorded
offline slot from deployment (99.84% on-time starts across recorded slots).
At 23:34 UTC, the live restore audit downloaded and decoded an empty RIPTA
alert feed and a nonempty trip-update feed. No closed UTC day was available yet,
so the audit correctly reported that live Parquet replay remained pending.
See [live restore evidence](evidence/2026-11-14-canary-restore.json).

The worker now logs disk/backlog/feed-failure warnings, stops compaction writes
before consuming its 15% volume reserve, and removes abandoned compaction
staging. At critical free space, the collector records `disk_pressure` gaps
without starting new HTTP requests, preserving headroom for the journal and
in-flight bodies. These guards make capacity exhaustion explicit; they do not
replace local pruning or adequate volume capacity.

The 24-hour canary cannot pass before 2026-11-15 23:07:52 UTC. The live data is
still gathering; there is no seven-day report yet. The first short UTC day also
provides a deployment compaction exercise before a complete service day is available.

Release `695c5c6` completed that first closed-day exercise on November 15:
four agency partitions compacted in 9.86 seconds, all uploaded objects passed
read-back verification, and a Parquet capture reconstructed byte for byte from
B2. Cleanup then evicted 1,250 local capture rows, 196 files (67.36 MB), and
1,143 spool objects while preserving lifetime health counts. At 00:18 UTC,
1,697 of 1,699 recorded slots had successful on-time polls; two deployment slots
were recorded as offline. See [midnight evidence](evidence/2026-11-15-canary-midnight.json).
This is approximately an hour of four-agency data, not a full-day capacity test.

Deployment `da59fbcc-1af9-4037-9d94-ddd70515420a` ran release `0b97253`.
That release passed 63 Linux tests in CI,
including 22 isolated benchmark child processes under a 768 MiB address-space
limit. The production worker logged the same limit and its OOM preference.
At 00:46:57 UTC it published the partial first day's quality report, with
1,250 accounted slots, 1,248 on-time starts, 104 empty observations, timely
Parquet coverage and explicit static trip/stop uncertainty. The next upload
pass verified its dependencies and report. The restarted collector completed
its deferred gap accounting while live polling continued. See
[daily report evidence](evidence/2026-11-15-daily-report.json).

The opt-in request `canary-20261114-a` completed the partial closed UTC day
benchmark on Railway at approximately 00:50 UTC, and its report uploaded.
All 11 variants passed fidelity checks. Each request ID runs at most once; it cannot silently retry an
interrupted expensive trial. This provides deployment evidence, not the required
all-agency seven-day comparison. See [live benchmark evidence](evidence/2026-11-15-live-benchmark.json).

Release `b45798f` passed 72 Linux tests, with one harness test ignored. The
suite includes controlled SIGKILL at journal write boundaries, HTTP timeout
and 429 recovery, and stalled object-store PUT recovery.
[Linux CI](https://github.com/MisterClean/gtfsrt-archive/actions/runs/43661609404)

Deployment `b66fc230-df30-4594-a327-abf6b5f83873` brought `b45798f` live
around 01:10 UTC on November 15. Its first startup exited with a SQLite database
lock and the platform restarted it once. Collection and verified uploads
resumed after the restart. The startup recovery fix is recorded below.
[Spool and restart evidence](evidence/2026-11-15-spool-monitoring.json)

The first spool sample counted 48,607,232 allocated bytes across 1,556 files.
The next counted 51,826,688 bytes across 1,665 files. That interval measured
37.86 MB/hour of spool growth and projected 214.95 hours to the 15% volume
reserve at the recent rate. Around 01:16 UTC the canary had 3,063 successful
on-time polls across 3,072 recorded slots, with nine offline gaps, no late
starts and no pending recovery ranges. [Live spool and health samples](evidence/2026-11-15-spool-monitoring.json)

The archive uses a 14-day dry-run age for operational health objects. Railway
stdout/stderr follows its plan policy of seven days on Hobby and 30 days on
Pro. The service plan is unrecorded and an exact 14-day provider log expiry
is unconfigured. [Retention runbook](runbooks.md#decide-when-to-expand-or-change-retention)

Release `49d0ed2` passed 75 Linux tests and became live in deployment
`8e84680d-bc9b-4dd0-81be-0d43ceee4df1` at 01:26 UTC. A controlled concurrent
writer reproduced the SQLite code 5 failure during pending-attempt recovery.
Recovery now obtains a write transaction before reading; WAL initialization
separately verifies the selected mode and bounds contention retries. The
production stderr did not identify the original call site, so the reproduced
race is consistent with that incident rather than a recovered stack trace.
Through 01:31 UTC the new container had one worker start and no logged errors.
The next health sample showed 120 additional successful polls, two accounted
deployment gaps, zero late starts and no remaining recovery ranges. There were
3,423 successful polls across 3,434 recorded slots, and the worker verified
17 objects in its next upload pass without a backlog warning.
[Startup fix and CI evidence](evidence/2026-11-15-startup-recovery.json)

Still time-dependent or deliberately disabled:

1. At least 24 hours of canary data and live restoration evidence before expansion.
2. At least seven days of all 68 feeds before a measured full-workload cost report.
3. Raw deletion: no deletion command is enabled until coverage/restore sign-off.
4. Local cache eviction and exact rehydration are implemented and tested. The
   first partial-day cleanup passed; measure a complete day's working space before expansion;
   a 10 GB canary volume is not a promise of all-feed capacity.
5. Weekly merging, cold remote query benchmarking, measured full-week per-variant
   memory, and production key privilege reduction remain follow-up work.

No public data endpoint or anonymous bucket access has been enabled. The code
repository remains private as requested; review publisher redistribution terms
before opening the archive to the public.

Railway is connected to `MisterClean/gtfsrt-archive` on `main`. Pushes to that
branch trigger production deployments with **Wait for CI** enabled. The existing
GitHub Actions workflow checks formatting, Clippy, tests and feed configuration
before Railway builds the root Dockerfile and replaces the collector. Pull
requests run checks without changing the production source branch.

The native GitHub integration handles deployment authorization; no Railway or
B2 deployment credentials are stored in GitHub Actions. B2 credentials remain
Railway service variables. Keep the Railway GitHub App's repository access and
check-suite permissions enabled. A failed CI workflow skips deployment; inspect
both the GitHub workflow conclusion and the matching Railway commit SHA when
troubleshooting. See [Railway autodeploy behavior](https://docs.railway.com/deployments/github-autodeploys).

For emergency manual deployments, use `railway up` from a committed checkout
after running the same checks. Manual deployments do not demonstrate that the
GitHub push trigger or its CI gate worked.

Build/deploy settings are persisted on the Railway service. The repository does
not rely on legacy `railway.toml`, which stops being read on 2026-12-01. The Dockerfile
is portable and needs no account-specific build-cache IDs or non-Rust application
runtime. Recreating the project requires the settings and variables listed above.
