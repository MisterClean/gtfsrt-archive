# Cost model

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

The deployed cap is 1 vCPU and 1 GB RAM, with a 10,000 MB volume. A cap does not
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
