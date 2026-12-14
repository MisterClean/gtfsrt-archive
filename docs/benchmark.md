# Offline compression benchmark

Two optimized runs on arm64 macOS used the supplied 14 November 2026 evidence
and the locked Rust build. Input covered 272 attempts across 68 endpoints and
22 agencies, with four snapshots per endpoint. All 272 responses decoded as
GTFS-Realtime, including 28 valid empty responses. Decoded input totaled
13,328,596 bytes. The fixture SHA-256 values were checked before measurement.

The measured result is retained as [machine-readable evidence](evidence/2026-11-14-rust-benchmark.json), without live agency payloads.

```sh
unzip /path/to/gtfsrt-benchmark-evidence.zip -d fixtures
cargo build --release --locked
./target/release/gtfsrt-archive benchmark fixtures bench-output
```

The command reads three evidence sets with `results.json` and sibling
`payloads/` directories. Pittsburgh bus and rail retain distinct feed IDs
under one agency partition. `bench-output/benchmark.json` contains bytes and
rows by table, validation timings, and raw bytes by feed type. Each pass writes
the same files with the same sizes and leaves outputs locally for inspection.

## Raw protobuf

Each block contains up to four responses from the same endpoint, with an
eight-byte length prefix per response. All 68 blocks round-tripped in each
configuration. These totals exclude capture manifests and the upload container.

| Zstandard | Total bytes | Vehicle positions | Trip updates | Alerts | Encode, seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3 | 1,412,663 | 153,333 | 1,166,763 | 92,567 | 0.018 |
| 9 | 1,280,171 | 145,080 | 1,048,503 | 86,588 | 0.081–0.082 |
| 19 | 1,071,622 | 121,690 | 869,210 | 80,722 | 2.042–2.116 |

Aggregate decompression took 0.007–0.009 seconds per level. Level 9 saved
9.4% of bytes versus level 3 and took about 4.5× the encoding time. Level 19
saved 24.1% and took over 110× the encoding time. Raw upload blocks use level 9,
while the local durable spool stays at level 3. Scaling this short fixture's
extra 0.064 seconds per 68-feed batch to 30 days implies about $0.011 in extra
Railway CPU, versus about $0.143 saved in upload egress. This makes level 9 the
provisional total-cost choice; deployment CPU and a full service week must confirm
it. Level 19's extra CPU nearly consumes its egress saving versus level 3 before
storage savings, with substantially higher burst load. Parquet is tuned separately.

## Parquet

Each configuration writes the capture index, membership, entity fallback,
analytical tables and exact snapshot bodies, including the schema and footer
overhead of 286 files. Manifest JSON is excluded from byte totals. Nested stops
are length-delimited protobuf children in the trip table for the first three
layouts. The separate-stops layout projects stop prediction fields and keeps
source ordinals. Every configuration retained the original wire bytes of all
272 valid responses, with the expected ordered membership and state fallback.

| Layout | Encoding | Zstd | Bytes | Write and hash, s | Query, ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Observation order, nested stops | Dictionary | 3 | 6,488,427 | 1.969–3.125 | 60–81 |
| Entity/time sort, nested stops | Dictionary | 3 | 6,408,474 | 1.912–2.977 | 60 |
| Sorted distinct states, nested stops | Dictionary | 3 | 6,258,164 | 1.963–1.974 | 51–53 |
| Sorted distinct states, separate stops | Dictionary | 3 | 7,249,895 | 2.114–2.277 | 14–16 |
| Sorted distinct states, separate stops | Dictionary | 9 | 6,778,257 | 2.460–2.896 | 13–16 |
| Sorted distinct states, separate stops | Dictionary | 19 | 6,149,432 | 6.549–7.103 | 13–14 |
| Sorted distinct states, separate stops | Plain | 3 | 6,137,095 | 1.910–1.988 | 11–12 |
| Sorted distinct states, separate stops | Selected delta | 3 | 6,184,821 | 1.930–2.051 | 15 |

Selected delta uses integer delta packing on matching sequence, state, body
and time columns. Common text IDs use delta byte array encoding. Remaining
columns use plain encoding. The write measurement includes local fsync
and shard checksums. Validation took 0.255–0.388 seconds per configuration.

The projected Arrow query joins membership to state IDs to count observed
vehicles, alerts and non-null arrival delays. It sums arrival-delay seconds,
including revisions and repeated observations. The nested layout reads and
decodes the protobuf stop children for the same result. All configurations
returned 24,254 memberships, 8,593 vehicle observations, 1,032 alert
observations and 93,086 arrival-delay values totaling 19,970,866 seconds.
State deduplication reduced 24,254 state rows to 20,487.

The initial Parquet writer uses level 3, plain encoding, sorted distinct
states and typed stop predictions. In this layout, exact replay bodies took
1,947,193 bytes and per-entity fallback took 1,818,304 bytes. The chosen
encoding used 15.3% fewer bytes than dictionary encoding at level 3 and was
slightly smaller than dictionary encoding at level 19 in this sample.

## Limits

These were short local runs with warm filesystem reads. The complete passes
took 26.43–29.13 seconds elapsed and 14.63–14.98 seconds aggregate process CPU.
The second pass peaked at 210,944,000 bytes RSS (about 201 MiB), measured by
Darwin process resource usage. This covers fixture loading, raw trials and all
eight Parquet trials in one process. Per-variant peak RSS was not measured in
that fixture run. The Railway exercise below adds isolated process measurements;
cold remote queries and full daily all-agency partitions remain unmeasured.

The sample has four consecutive responses per feed. It does not yield a
measured daily or annual Parquet size. Repeat this comparison across the
seven-day canary expansion, including weekend service, to measure production
file sizes, per-feed timings and the cost of retaining exact replay.

## First Railway measurement

On November 15, the production worker benchmarked the first partial UTC day:
four agencies, 1,250 attempts and 1,248 valid observations. It recovered eight
replay shards from B2 (20,128,386 verified bytes including manifests), then ran
44 isolated child processes: 11 variants for each agency partition. All fidelity
and sampled-query comparisons passed. The report was uploaded and verified.
[Machine-readable live evidence](evidence/2026-11-15-live-benchmark.json) records
the private B2 report key and production events.

| Variant | Bytes | Child CPU, seconds | Largest child RSS, MiB |
| --- | ---: | ---: | ---: |
| Raw Zstd 3 | 15,122,385 | 1.385 | 91.5 |
| Raw Zstd 9 | 13,771,793 | 1.932 | 91.5 |
| Raw Zstd 19 | 11,509,183 | 26.673 | 118.7 |
| Observation order, nested stops, dictionary 3 | 64,106,959 | 7.617 | 129.7 |
| Entity/time sort, nested stops, dictionary 3 | 59,117,957 | 7.980 | 129.3 |
| Distinct states, nested stops, dictionary 3 | 51,328,191 | 7.475 | 132.1 |
| Typed stops, dictionary 3 | 60,577,255 | 10.281 | 138.6 |
| Typed stops, dictionary 9 | 55,606,143 | 13.256 | 146.4 |
| Typed stops, dictionary 19 | 49,542,018 | 58.766 | 188.1 |
| Typed stops, plain 3 | 52,329,171 | 9.513 | 139.5 |
| Typed stops, selected delta 3 | 53,585,035 | 9.770 | 140.0 |

CPU includes each child's input scan, output generation, fidelity checks and
bounded query exercise. Every child inherited the 768 MiB address-space limit;
the largest measured virtual-address peak was about 276 MiB. The overall job
ran for roughly three minutes. Afterward the service had 2,445 successful
on-time polls and five recorded deployment gaps, no starts over five seconds
late, no pending gap recovery, and no upload-backlog warning.

Raw level 9 saved 8.9% over level 3 for 0.55 additional CPU seconds. For typed
Parquet, dictionary level 19 saved 5.3% over plain level 3 for about 49 additional
CPU seconds. Keep raw 9 and plain Parquet 3 as provisional defaults. At the
published rates, the extra Parquet compression's one-time CPU cost would recover
its net cost after roughly 12.4 months of retaining this particular sample,
including its initial egress saving and excluding RAM and retrieval differences.
Thus compression choice depends on retention horizon as well as immediate cost;
the full-week comparison must replace this small four-agency result.

The raw benchmark aligns four-observation blocks to each day's source partition,
while production raw export also cuts five-minute pages. Consequently benchmark
raw totals differ from the daily report's actual 15,027,428 uploaded pack bytes.
Use the daily report for physical archive accounting. Parquet includes exact
snapshot bodies and per-entity fallback as well as query tables; those bytes
remain deliberate storage overhead, not an assumed compression saving.

## Benchmark a collected week

`benchmark-live` selects the latest committed generation for each agency/date
within an optional half-open UTC date range. Pass the archive root containing
`manifests/`, not an arbitrary directory of Parquet files.

```sh
./target/release/gtfsrt-archive benchmark-live data/outbox bench-output \
  --start 2026-11-16 --end-exclusive 2026-11-23
```

Those dates are an example, not a claim that the interval has been collected.
Both range arguments must be supplied together. The command keeps one agency/day
of scratch data at a time and fetches missing replay shards from B2 using the
configured credentials. It preserves the source files and removes its temporary
copies between partitions. Run it on a separate machine with read-only archive
credentials when measuring large workloads without collector contention.

Each of eight Parquet strategies and three raw compression levels runs in a
fresh child process. `benchmark-live.json` includes per-partition wall time,
process CPU, peak RSS, physical bytes, feed-type counts and query timings.
Peak RSS is the largest child peak for a strategy; CPU is summed across its
partitions. Remote download preparation is outside those measurements. Production
disk reserves apply, so insufficient scratch space fails the run rather than
consuming collection headroom.

Every trial checks exact replay and matching observation counts. Query comparisons
use a bounded sample of eight captures per feed type and up to 2,048 entities per
capture per agency/day; they do not claim to measure a whole-bucket cold query.
The raw benchmark includes production block framing, unlike the earlier fixture
table's simpler framing. Compare variants within the same report. A manual
`benchmark-live` invocation needs its own OS limits; worker-only limits do not
automatically apply to an operator's shell command.

## Run a single proof in the worker

Set all three variables on the collector service to request a benchmark within
its maintenance process. This example selects the first partial canary day.

```text
ARCHIVE_BENCHMARK_ID=first-canary-day
ARCHIVE_BENCHMARK_START=2026-11-14
ARCHIVE_BENCHMARK_END_EXCLUSIVE=2026-11-15
```

Use an ID of 1–64 ASCII letters, digits, underscores, or hyphens. The half-open
range must cover closed UTC dates. The worker waits until all requested dates
are eligible for nightly compaction and compaction and daily reporting are idle.
Children inherit the worker's Linux address-space
limit and process priority. The report records the process limits and peak
virtual address space on Linux, along with the count of partitions and replay
shards restored from B2 and the bytes verified during preparation.

Each ID is single-use. The journal records the start before trial work and
records success after publishing the immutable report under
`outbox/validation/benchmarks/v1/<id>-<sha256>.json`. The ordinary upload pass
verifies that object in B2. Failure records a stage without input or credential
details. A restarted worker marks a previously running ID as interrupted.
Use a new ID to retry after correcting the failure. The next eligible run
clears abandoned benchmark scratch. Remove all three variables to disable
further requests.

## Production memory investigation, December 1, 2026

Railway's five-minute collector samples from November 24 to December 1 averaged
2.10 GB and ranged from 1.24 to 3.00 GB under a 3.00 GB limit. The hour starting
at 2 a.m. Central, when daily compaction becomes eligible, averaged 2.76–2.84 GB
on each of the seven days. The latest five-minute health report counted 195,847
attempts and 9.33 GB of observed payloads over 24 hours, with 268,984 files in
the local payload spool. The separate schedule-publisher service recorded zero
resource usage in this window.

The December 1 runtime logs recorded 22 local Parquet commits in 332 seconds,
followed by 22 verified compatible publications and a daily report. Between
09:27 and 10:25 UTC the worker also logged 13 retries for an older date whose
evicted agency partitions required restoration before recompaction. The guard
retained the prior generation.

At 16:59 UTC the collector's Linux cgroup used 2.81 GB. File cache occupied
1.77 GB, including 0.69 GB for the SQLite database and 0.08 GB for its WAL.
Kernel memory occupied 0.51 GB, almost all of it reclaimable slab. Anonymous
memory occupied 0.45 GB. The collector and maintenance worker had recorded
process peak RSS of 299 MB and 308 MB respectively. These peaks can occur at
different times. The cgroup had recorded zero OOM kills.

At Railway's listed $10 per average GB-month, sustaining the measured average
would cost approximately $21/month for RAM before included usage. Each 0.1 GB
reduction in the monthly average is worth about $1. Post-deployment savings
require a comparable window including compaction, upload and cache cleanup.
[Railway container pricing](https://docs.railway.com/pricing/plans)

### Local release comparisons

The baseline was production commit `5732cb2`. The following are median
process peaks from three fresh arm64 macOS runs per build.

| Operation and fixture | Baseline RSS | Updated RSS |
| --- | ---: | ---: |
| Collect four 1.30 MB trip updates, each with 1,200 trips × 30 stops | 37.50 MiB | 28.39 MiB |
| Export those four captures from identical copies of their journal | 40.56 MiB | 30.81 MiB |
| Validate 432 archived observations from three MBTA feeds | 40.59 MiB | 31.03 MiB |
| Read health for a 195,840-capture mixed-outcome journal | 18.61 MiB | 16.17 MiB |
| Scan 660 already-published agency-days (30 days × 22 agencies) | 26.14 MiB | 18.45 MiB |
| Scan 8,030 already-published agency-days (365 days × 22 agencies) | 116.83 MiB | 23.94 MiB |

The collection and raw export trials matched capture metadata, body hashes and
complete outbox files. The replay fixture repeated 12 archived observations
with new capture times. It produced identical validation results and identical
compatible Parquet files containing 3,387,132 rows. Reusing the verified
protobuf reduced median compatible-export CPU time from 6.21 to 5.74 seconds.
Health counts matched across live and evicted rows. Eliminating two SQLite
sorts reduced temporary writes from 253.2 MiB to zero and median `status`
runtime from 1.25 to 0.73 seconds. Publication used synthetic local history
with zero pending uploads. Its memory benefit grows with retained history.

On Debian Bookworm with glibc 2.36, two paired 62-second runs isolated the
effect of `MALLOC_ARENA_MAX=2` on the updated collector binary. Each collector
had its own journal and polled the same 68 loopback feeds on 30-second
intervals with the production concurrency settings. Across the two pairs,
mean RSS after warm-up fell from 45.89 to 26.83 MiB (42%) and the highest
recorded process peak fell from 52.95 to 29.12 MiB. Both configurations
captured the same 277 slots, matched every body hash and recorded zero late
starts. Their combined CPU times across the two trials were 1.71 and 1.69
seconds respectively. The image now uses the same two-arena default for the
collector that the maintenance worker already used.

The Linux cache trial ran the before-and-after release binaries on a local
arm64 VM with a native disk filesystem. Each `export` processed the same 1,024
synthetic captures with unique 64 KiB protobuf extensions. Before each run,
the fixture warmed every compressed input file. Linux `mincore` reported 68
MiB of resident spool pages. After export, the baseline retained all 68 MiB
and the updated binary retained zero in all three trials. Each of the four
output files matched its baseline SHA-256. Median wall time was 0.70 s before
and 0.90 s after. A later pass over an evicted file can incur a disk read.
The hint applies to bulk spool reads and the final local read of an uploaded
artifact. SQLite and its WAL retain their normal cache policy.
[Linux file-cache advice](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html)

### Other options measured

| Compatible Parquet export alternative | Local result on the same MBTA fixture |
| --- | --- |
| Process feed writers serially | Roughly 40% lower peak RSS and 47% more CPU from repeated scans. Output hashes matched. |
| Use Zstandard level 3 | Peak RSS fell to 116 MiB and output grew 2.3%. |
| Reduce writer row groups to 2 MiB | Peak RSS rose to 149 MiB and output grew 133%. |

The implementation keeps the single-pass writers and their existing encodings.
The next production comparison should include average container RAM, the nightly
peak, poll timeliness, upload backlog, and successful daily publication and
restore. The process and file-cache measurements cover different resources and
their percentage reductions cannot be added together.

## December 13, 2026 production audit

The [cost breakdown](costs.md#production-usage-december-713-2026) uses
[Railway usage and RailQL measurements](evidence/2026-12-13-railway-usage.json).
Production ran `fed1693` with 67 enabled feeds, 2 vCPUs, a 3 GB memory
limit and an 80 GB volume. From December 11 through 13 UTC, the 864
five-minute memory samples averaged 1.77 GB and the 95th percentile was
2.25 GB. The billing counter averaged 1.74 GB over the same period. During
08:00–10:00 UTC the samples averaged 2.41 GB, versus 1.71 GB at other times.
One raw sample reached the 3 GB ceiling. Reducing the peak alone would
leave most RAM costs in place.

Each day had a successful remote restore audit, 22 local Parquet commits
and 22 verified compatible publications. Local compaction took 295, 279 and
231 seconds. No upload backlog warning appeared in the three days.
On December 12 at 09:14 UTC and December 13 at 09:01 UTC a poll reservation
failed with SQLite code 5. Each was followed by a volume remount and worker
startup. These events coincided with cleanup, but the logs did not identify
the lock holder. The last health samples of those days recorded 118 and 80
offline gaps respectively, with no outstanding recovery ranges.

### Changes under test

- The five-minute health pass used to parse a day of JSON captures and
  every upload receipt. Two optional SQLite expression indexes keep just
  the required fields together. The first `run` builds them before polling
  when there is disk headroom. Existing v1 journals remain readable. The
  indexes add startup work, disk space and updates on writes.
- Health and daily coverage count partially restored sequences from the
  eviction markers. This avoids searching historical markers for every
  observation. Later observations remain visible during restoration.
- A hard-linked scratch copy shares Linux file pages with its source. After
  compatible projection and after the final daily linkage pass, the worker
  requests [release of clean replay pages](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html).
  Later scans can incur disk reads. The hint never operates on SQLite, its
  WAL, or an unverified substitute for the source.
- Poll reservations, gaps and payload-free commits now take the same shared
  file lock as payload commits before contending for the SQLite writer.
  Cache cleanup checks conditional pins once per batch. An exclusive cleanup
  can still delay polls. The reservation deadline check remains in force.

### Local Linux release comparison

Both builds used the locked dependencies, the Dockerfile's Rust 1.99.0
Bookworm image on arm64 Linux and `MALLOC_ARENA_MAX=2`. The baseline was
`fed1693`. No agency payloads, production journal or B2 credentials were used.

The synthetic v1 journal had 385,920 captures across two days, 594 historical
eviction markers and 600,000 upload receipts. The receipt count is a workload
assumption. The two additional indexes increased the 739 MiB database by
25.4 MiB. Timings below exclude index creation. For each cold pair the test
requested eviction of just the closed test database's clean pages and checked
zero residency with `fincore` before launching `status`. Warm runs retained
the preceding pass's pages. The order alternated between pairs.

| Median over five pairs per condition | Baseline | Revised |
| --- | ---: | ---: |
| Cold journal pages resident after status | 552.63 MiB | 24.41 MiB |
| Cold status CPU | 3.135 s | 0.186 s |
| Cold status elapsed | 3.890 s | 0.393 s |
| Warm status CPU | 2.827 s | 0.152 s |
| Warm status elapsed | 2.919 s | 0.156 s |
| Cold status peak process RSS | 15.00 MiB | 15.25 MiB |

The paired JSON reports agreed apart from clock, backlog age and disk space
fields excluded from comparison. The 95.6% reduction measures file pages
resident after this operation. Other parts of the service also touch the
database. The process itself used roughly the same memory.

A separate three-pair `compatible-export` exercise warmed replay shards for
1,024 valid observations with unique 64 KiB unknown protobuf fields. All six
outbox files matched by SHA-256. Linux retained 67,239,936 bytes of replay
pages after every baseline run and zero after each revised run. Median elapsed
time increased from 0.987 to 1.086 seconds, including the second day's scan
for spillover.

### Supervised collector and worker

Two matched pairs of 19-second `run` trials averaged **538.8 MiB before and
232.6 MiB after**, a 56.8% reduction in Linux container memory. The reductions
were 57.4% and 56.2% with the order reversed. The [local measurements](evidence/2026-12-13-linux-memory.json)
include each run's starting memory, mean and highest sample.

Each trial started with zero resident journal pages, an established journal
and the appropriate indexes already built. The driver sampled cgroup v2
`memory.current` every 200 ms, including its own memory. The worker exported
1,024 valid synthetic observations and produced the same three raw packs by
SHA-256 in each trial. It completed one health pass. The application refused
loopback feed addresses, so all 67 test feeds exercised connection failure
and backoff on five-second slots. Each trial recorded 201 failed attempts.
Slot boundaries varied by a few backoff skips.

These short trials isolate the cost of a health pass and raw export. They
exclude successful network collection, production-sized spool metadata,
B2 operations, the first index build and nightly compaction. A smaller
container limit could also cause more disk reads or interruptions.

### Production verification

Keep one collector on the existing volume. Compare at least three complete
UTC days with the same feeds, preferably a full week including weekdays
and weekends. Compare equivalent payload volumes, peak samples and actual
byte-seconds. Beating 50% against December 11–13 requires a mean below
0.872 GB. Inspect the new `archive container memory` logs for anonymous
memory, file pages and reclaimable kernel slab. These overlap the total.
The audit had access to Railway metrics and logs, but no registered SSH
key for a current Linux memory breakdown.

Check scheduler delays, offline gaps, SQLite errors, worker restarts,
upload age, daily reporting, all 22 agency publications and restore audits.
Leave raw deletion disabled. Confirm any savings against the project usage
report before changing replica limits.

### Follow-up on spool inventory and database residency

The first 20-minute comparison after deploying `94b9726` showed 1.912 GB
of time-weighted RAM versus 1.704 GB immediately before it. CPU fell from
0.0368 to 0.0182 vCPU. The Linux console showed all 977,608,704 bytes of
`archive.sqlite` resident after the first index build. The short prebuilt
fixture above did not predict that production result.

For the next release, a disposable arm64 Linux container with Rust 1.99.0
ran the test-profile sampler against 256 directories of 1,378 files each.
Every 31st file starting at zero contained 8,100 bytes. The rest were empty.
The driver cleared only the sample throttle between calls and independently
summed allocated blocks. These single observations measure traversal cost,
not production RAM savings.

| Pass | Files | Allocated bytes | Elapsed |
| --- | ---: | ---: | ---: |
| First inventory | 352,768 | 94,371,840 | 3.631 s |
| Reuse saved counts | 352,768 | 94,371,840 | 9.76 ms |
| Add an untracked 12 KiB file and reconcile | 352,769 | 94,384,128 | 15.12 ms |

On the production Debian base image, a separate process requested release of
a clean, synthetic 32 MiB file. `fincore` reported 33,554,432 resident bytes
before and zero after. The Linux test suite also checks isolation, writer
exclusion and commit visibility with an open WAL transaction during advice.
The collector still needs hot pages. Measure first inventory separately
from subsequent runs that reopen the checkpoints on the existing volume.
