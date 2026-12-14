# Cost model

## Production usage, December 7–13, 2026

The [Railway project usage snapshot](evidence/2026-12-13-railway-usage.json)
showed **$12.11** accrued from December 1 at 06:17 UTC through the audit on
December 13 Central time. The collector accounted for the entire amount.
RAM cost $7.54 (62%), egress $2.58, volume $1.42, CPU $0.54 and backups $0.03.
Billing may lag. This excludes other projects and B2.

The following estimates use [container rates](https://docs.railway.com/pricing/plans)
and [incremental backup pricing](https://docs.railway.com/volumes/backups)
checked on December 13. Each column projects the observed activity over
30 days before workspace credits, minimums and taxes. GB is decimal.

| Resource | Seven full UTC days | 30 days at that rate | 30 days at Dec 11–13 rate |
| --- | ---: | ---: | ---: |
| RAM | 1.732 GB mean | $17.32 | $17.43 |
| Public egress | 25.29 GB sent | $5.42 | $4.14 |
| Persistent volume | 23.43 GB used on average | $3.52 | $3.49 |
| CPU | 0.063 vCPU mean | $1.27 | $1.20 |
| Backups | 0.399 GB mean | $0.06 | $0.06 |
| **Total from unrounded inputs** | | **$27.58** | **$26.32** |

For RAM, divide the sum of RailQL `railway.memory.byte_seconds` by elapsed
seconds. CPU uses total CPU seconds divided by elapsed seconds. The shorter
window covers three complete days of `fed1693` after the feed changes.
Use it for comparisons with the same feed mix. Halving RAM would save about
**$8.72 per 30 days** if other usage stayed constant. Reducing the 80 GB
volume allocation alone would leave the used bytes unchanged.

The [memory investigation](benchmark.md#december-13-2026-production-audit)
describes the workload tests and how to check actual savings.

## Original pilot pricing

Rates checked 2026-11-14 against the providers' documentation:

- [Railway container pricing](https://docs.railway.com/pricing/plans): $10 per
  average GB RAM/month, $20 per average vCPU/month, $0.15 per GB of volume
  storage/month, $0.05 per GB outbound traffic. Limits are ceilings, not reserved
  billing quantities. This deployment uses a **container**, not Railway's more
  expensive cloud-agent VM primitive.
- [Railway billing](https://docs.railway.com/pricing/understanding-your-bill):
  Hobby has a $5 minimum with $5 included usage; Pro has a $20 minimum with $20
  included usage. Included usage is shared by the workspace, not awarded to each
  project. Do not add the full subscription price on top of usage again.
- [Backblaze B2](https://www.backblaze.com/cloud-storage/pricing): $6.95/TB/30 days,
  first 10 GB per account free, egress up to 3× average stored data free, then
  $0.01/GB. Ordinary S3 transaction classes are free. No minimum object size or
  retention term. Free storage may already be used by other B2 buckets.

Formula, in monthly USD:

```text
Railway resource usage = 10 × average_RAM_GB
                       + 20 × average_vCPU
                       + 0.15 × average_volume_GB
                       + 0.05 × outbound_GB
B2 storage before allowances = 0.00695 × average_stored_GB
```

## Planning scenarios (not measured Railway usage)

| Scenario | Avg RAM | Avg CPU | Volume | Outbound/month | Railway usage |
|---|---:|---:|---:|---:|---:|
| Lean collector + brief compaction | 0.10 GB | 0.02 vCPU | 5 GB | 45 GB | $4.40 |
| Working budget | 0.20 GB | 0.05 vCPU | 10 GB | 55 GB | $7.25 |
| Conservative sustained load | 0.50 GB | 0.15 vCPU | 20 GB | 80 GB | $15.00 |
| Conservative pilot allowance | 0.20 GB | 0.05 vCPU | 40 GB | 160 GB | $17.00 |

Budget roughly **$5–15/month incremental Railway resource usage**, with $8–10 a
reasonable initial working allowance, subject to the measurements. A standalone
Hobby account pays at least $5; standalone Pro at least $20. An existing workspace
with consumed included usage adds approximately the resource usage above. Other
projects' bills are not included.

For the initial all-feed pilot, allow **$10–20/month** until the measured
Parquet output and peak working space are known. The $17 scenario explicitly
budgets extra working space and more outbound Parquet traffic. The $5–15
range is a smaller steady-state target, not an upper spending bound. The current
Parquet layout retains exact snapshot bodies as well as typed rows and entity
fallback; its four-snapshot total is larger than raw blocks alone. Do not assume
Parquet will reduce total stored bytes merely because it improves query access.

The pilot cap was 1 vCPU and 1 GB RAM, with a 10,000 MB volume. A cap does not
prove the working-budget scenario. If CPU and RAM stayed at those ceilings for a
whole month, they alone would cost about $30. Do not mistake a memory limit for
measured memory usage. Volume requirements must be revisited before all-agency
collection or after a prolonged upload outage. Local cache eviction now keeps
the current day's working set and frees verified closed-day copies after restore
checks. Small manifests, receipts, health rollups and static schedules remain
local. Without successful uploads/compaction/cleanup, the short-sample canary
estimate including spool, raw and Parquet copies is roughly 3.3 GB/day. The guards
preserve unuploaded data and report capacity pressure; they cannot make a prolonged
B2 outage fit on a finite volume. Review the first complete day and compaction
peak before expanding. A 40 GB used-volume allowance instead of 10 GB adds
$4.50/month to the planning scenarios.

## What the supplied short sample supports

272 responses from 68 endpoints, four nominal 30-second polls each:

| Representation | Sample bytes | Extrapolated 30-day traffic |
|---|---:|---:|
| Uncompressed protobuf | 13,328,596 | 287.90 GB |
| Individually Zstd-compressed protobuf | 3,707,005 | 80.07 GB |
| Four-snapshot Zstd level-3 blocks | 1,412,377 | 30.51 GB |

These are the supplied benchmark's values, before this collector's manifests,
framing, retries, raw/Parquet duplicate retention, schedules, transport overhead,
and restore work. They represent a short Saturday sample, not a full service day.
At Railway's rate, the raw upload component would be about **$1.53/month** with
four-snapshot blocks, versus **$14.39/month** uncompressed. Compressing before
upload is a more consequential saving than shaving a few percent from B2 storage.

The new Rust benchmark selects level 9 for upload blocks: approximately 27.65 GB
per 30 days ($1.38 egress) in the same short-sample extrapolation. Extra CPU versus
level 3 is about $0.011/month at the local measured speed, less than the $0.143
egress saving. Durable local writes remain level 3. This is a provisional choice
to verify on Railway during the canary, not a full-day measurement.

The 200–400 GB/year Parquet estimate in the implementation specification is a
planning hypothesis derived from MBTA. Replace it with all-feed weeklong results,
especially because exact snapshot fallback bytes add storage to the typed tables.
At year-end those volumes cost $1.39–$2.78/month in B2 before allowances. Permanent
raw with the chosen level 9 at the short-sample rate adds about 336 GB/year, or
$2.34/month at year-end; 30-day raw would add about 28 GB, or $0.19/month.
Deletion is not enabled yet.
Storage grows during the year; a year-end monthly run rate is not the year's
average bill. Static versions and manifests are extra.

## Measurement procedure

The initial [Railway billing snapshot](evidence/2026-11-15-railway-billed-usage.json)
reports $0.013431 in project resource usage: $0.006844 egress, $0.004557 memory,
$0.001912 CPU and $0.000118 volume. The provider's billing period runs from
November 1 at 06:17:38 UTC to December 1 at 06:17:38 UTC; the project began
collecting only on November 14 at 23:07:52 UTC. This is a short 12-feed canary
snapshot, not an end-of-period estimate or invoice, and billing aggregates may
lag runtime activity. It does not establish the 68-feed monthly cost.

Record successful and failed captures, raw upload receipts, Parquet bytes, static
versions and Railway average CPU/RAM/volume/egress over the 24-hour canary and then
at least seven days with all feeds. Break down by feed type and agency. Use
Railway's actual usage report as the source of billing truth. Publish daily byte
rates and the first invoice; do not claim the short fixture benchmark is a measured
monthly bill. `gtfsrt-archive cost` makes assumptions explicit and reproducible.


## Compatible query archive revision

The November 14 partial-day production fixture contains 1,248 successful
observations across four agencies and 3,729,803 compatible rows. It is a short
canary sample, not a complete day or an all-feed monthly forecast.

The Rust compatibility writer was measured in optimized builds with Zstd level
9, dictionary encoding and unchanged row values. Moving from 4,096-row flushes
to bounded 65,536-row / 8 MiB groups reduced output from 65,281,973 to 20,696,674
bytes (68.3%), summed export time from 9.780 to 6.034 seconds, and measured test
peak RSS from 182,140,928 to 131,710,976 bytes. The latter includes fixture
verification and is not a full-day Railway worker peak. All 3,729,803 rows were
compared between variants; an independent pinned-upstream oracle checked every
column of 214,488 sampled rows across all 14 files.

The original lossless output totals 52,329,171 bytes, of which `captures` and
`snapshot_bodies` account for 20,110,574 bytes. New daily exports keep those replay
tables and omit redundant normalized projections; the compatible tables supply
query access. At the measured byte counts, replay plus compatible output is
40,807,248 bytes, 22.0% below the original Parquet output. Existing historical
normalized generations remain readable and are not rewritten just to save a
small amount of storage.

Canonical compatible files are server-side B2 copies of immutable generations,
so their convenience adds B2 storage but does not duplicate Railway payload
egress. For every 100 GB of compatible output, upload egress is approximately
$5 and storing both copies costs $1.39/month before allowances. Immutable raw
backup traffic, catalogs and retries are additional. At these prices, avoiding
uncompressed and duplicate uploads matters more than eliminating the small
immutable/canonical storage overhead.

The local policy now retains seven complete days of compressed raw packs,
while individually compressed spool files and derived replay Parquet are a
shorter working cache. Exact midnight publication can hold a scheduled day
until the following fetch-day commit exists. Using the existing fixture rates,
seven-day packed sources plus two working days and one backlog day suggests
roughly 42–51 GB of provisioned capacity with the disk reserve, before measured
quarantine and compatible staging. Treat 60 GB as a provisional full-profile
starting allocation, and resize based on actual daily growth. The current
10 GB volume remains a four-agency canary allocation. It is not a safe promise
for all 68 feeds with this retention policy.

The bucket remains private. No blanket B2 lifecycle expiration was enabled:
raw, replay and immutable generations remain recoverable. Future rules for
noncurrent versions should target only mutable canonical/catalog prefixes,
with no current-version expiry and no overlap with immutable generations.


A separate three-run optimized replay-compaction comparison used the short
all-feed probe (408 accounted attempts, only 86 valid before the host disk guard).
It measured 2,965,917 bytes for the old normalized layout and 942,386 bytes for
replay-only (68.2% lower), with median compaction 5.302 versus 1.095 seconds
(79.4% lower). Capture/body shard hashes were identical in every paired run.
This verifies the implementation saving on that fixture; it does not establish
a sustained all-feed cost or throughput rate.
