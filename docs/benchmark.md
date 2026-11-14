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
eight Parquet trials in one process. Per-variant peak RSS, cold remote queries,
full daily partitions and collector resource contention remain unmeasured.

The sample has four consecutive responses per feed. It does not yield a
measured daily or annual Parquet size. Repeat this comparison across the
seven-day canary expansion, including weekend service, to measure production
file sizes, per-feed timings and the cost of retaining exact replay.
