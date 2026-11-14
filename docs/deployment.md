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

Still time-dependent or deliberately disabled:

1. At least 24 hours of canary data and live restoration evidence before expansion.
2. At least seven days of all 68 feeds before a measured full-workload cost report.
3. Raw deletion: no deletion command is enabled until coverage/restore sign-off.
4. Local journal/spool pruning: copies are retained initially. Review volume growth
   before expansion; the sample suggests several GB/day for all feeds. A 10 GB
   canary volume is not a promise of seven-day all-feed capacity. Either implement
   and verify pruning/rehydration or expand the volume for the observation window.
5. Weekly merging, cold remote query benchmarking, per-variant peak memory, and
   production key privilege reduction remain follow-up optimization/hardening.

No public data endpoint or anonymous bucket access has been enabled. The code
repository remains private as requested; review publisher redistribution terms
before opening the archive to the public.

Railway's GitHub integration does not currently have access to the new private
repository. Deployment uses `railway up` from the committed checkout. Automatic
deploys on push are not configured; connect the repository after granting the
Railway GitHub app access to this repository if automatic deploys are desired.

Build/deploy settings are persisted on the Railway service. The repository does
not rely on legacy `railway.toml`, which stops being read on 2026-12-01. The Dockerfile
is portable and needs no account-specific build-cache IDs or non-Rust application
runtime. Recreating the project requires the settings and variables listed above.
