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
