**Implementation specification: 30-second GTFS-Realtime archive for 22 agencies / 68 endpoints**

This specifies the proposed system and rollout. **No infrastructure will be provisioned and no collector will be started as part of this specification.**

**1. Objectives and scope**

Capture every listed realtime endpoint at a nominal **30-second interval**, retain an auditable record of every polling attempt, and produce compact, queryable historical Parquet.

The implementation must:

- Cover **23 vehicle-position endpoints, 23 trip-update endpoints, and 22 alert endpoints**.
- Preserve each observed state, including unchanged responses, empty feeds, entity disappearance, and prediction revisions.
- Distinguish publisher timestamps from collector timestamps.
- Archive the static GTFS versions needed to interpret historical realtime data.
- Minimize total compute, storage, and retrieval costs.
- Recover from process crashes and temporary storage outages without silently losing acknowledged captures.
- Support adding agencies through configuration.

Collection begins at deployment; historical backfilling is outside this scope.

**2. Proposed architecture**

```text
Agency endpoints
    │ independent 30-second schedules
    ▼
Collector on one small Linux VM
    │ durable writes
    ▼
Local SQLite journal + compressed payload spool
    │ verified uploads
    ▼
Private Backblaze B2 bucket
    ├── recent raw snapshots and capture manifests
    ├── committed historical Parquet
    ├── versioned static GTFS
    └── schemas, manifests, and validation reports
```

Use one VM for collection, upload, and compaction. Run collection and compaction as separate processes with separate resource limits so analytical work cannot delay polling.

Recommended implementation choices:

| Component | Proposed choice |
|---|---|
| Runtime | Python with pinned dependencies |
| HTTP client | Async client with connection pooling |
| Process supervision | systemd services and timers |
| Local durable journal | SQLite in WAL mode |
| Local payload storage | Append-only batch files |
| Object storage | Private Backblaze B2 bucket |
| Protobuf parsing | Official GTFS-Realtime bindings plus registered agency extensions |
| Parquet generation | PyArrow |
| Query validation | DuckDB |
| Primary compression | Zstandard |
| Configuration | Versioned YAML, validated before activation |

Start with approximately **2 vCPU, 4 GB RAM, and 40 GB SSD**, subject to compaction measurements. Compute budget: roughly **$8–10/month**, with provider pricing and availability checked at deployment.

Cloudflare is optional for future public delivery. It is not required for collection or private analytical access.

**3. Agency and endpoint manifest**

Every realtime endpoint below is polled every 30 seconds initially.

For rows marked **standard**, append `/vehicles`, `/trips`, and `/alerts` to the linked base. Entries with explicit paths are expanded exactly as shown.

| Agency | Realtime configuration | Static GTFS |
|---|---|---|
| MBTA | [Base](https://cdn.mbta.com/realtime/): `VehiclePositions.pb`, `TripUpdates.pb`, `Alerts.pb` | [ZIP](https://cdn.mbta.com/MBTA_GTFS.zip) |
| CTtransit | [Base](https://cttprdtmgtfs.ctttrpcloud.com/TMGTFSRealTimeWebService/): `Vehicle/VehiclePositions.pb`, `TripUpdate/TripUpdates.pb`, `Alert/Alerts.pb` | [ZIP](https://www.cttransit.com/sites/default/files/gtfs/googlect_transit.zip) |
| Pittsburgh Regional Transit | Standard [bus](https://truetime.rideprt.org/gtfsrt-bus) and [rail](https://truetime.rideprt.org/gtfsrt-train): six endpoints | [ZIP](https://www.rideprt.org/developerresources/GTFS.zip) |
| RIPTA | [Base](http://realtime.ripta.com:81/api/): `vehiclepositions`, `tripupdates`, `servicealerts`; append `?format=gtfs.proto` to each | [ZIP](https://ripta.com/RIPTA-GTFS.zip) |
| Denver RTD | [Base](https://open-data.rtd-denver.com/files/gtfs-rt/rtd/): `VehiclePosition.pb`, `TripUpdate.pb`, `Alerts.pb` | [ZIP](https://www.rtd-denver.com/files/gtfs/google_transit.zip) |
| CDOT Bustang | [Base](https://open-data.rtd-denver.com/files/gtfs-rt/cdot/): `Bustang_VehiclePosition.pb`, `Bustang_TripUpdate.pb`; no alert endpoint | [ZIP](https://www.rtd-denver.com/files/gtfs/bustang-co-us.zip) |
| Whatcom WTA | Standard [base](https://bustracker.ridewta.com/gtfsrt) | [ZIP](https://raw.githubusercontent.com/whatcomtrans/publicwtadata/master/GTFS/wta_gtfs_latest.zip) |
| Santa Barbara MTD | Standard [base](https://bustracker.sbmtd.gov/gtfsrt) | [ZIP](https://www.sbmtd.gov/google_transit/feed.zip) |
| Santa Cruz METRO | Standard [base](https://rt.scmetro.org/gtfsrt) | [ZIP](https://developer.scmetro.org/gtfs.zip) |
| Sacramento RT | Standard [base](https://bustime.sacrt.com/gtfsrt) | [ZIP](https://apps.sacrt.com/GTFS/SRTD/google_transit.zip) |
| Riverside Transit Agency | Standard [base](https://rtabus.com/gtfsrt) | [ZIP](https://www.riversidetransit.com/google_transit.zip) |
| Gardena GTrans | Standard [base](https://mygtbus.ridegtrans.com/gtfsrt) | [ZIP](https://ridegtrans.com/gtfs.zip) |
| IndyGo | MyAvail label `IndyGo` | [ZIP](https://realtime.indygo.net/InfoPoint/gtfs-zip.ashx) |
| Akron METRO | MyAvail label `AkronMETRO` | [ZIP](http://realtimemetro.availtec.com/infopoint/gtfs-zip.ashx) |
| KMetro | MyAvail label `KMetro` | [ZIP](https://trackmybus.kmetro.org/infopoint/gtfs-zip.ashx) |
| Lextran | MyAvail label `LexTran` | [ZIP](https://mystop.lextran.com/InfoPoint/gtfs-zip.ashx) |
| GoPasco | MyAvail label `GoPasco` | [ZIP](https://gopasco.rideralerts.com/InfoPoint/gtfs-zip.ashx) |
| SporTran | MyAvail label `SporTran` | [ZIP](https://sportran.rideralerts.com/InfoPoint/gtfs-zip.ashx) |
| The Wave, Mobile | MyAvail label `TheWave` | [ZIP](https://realtimemobile.availtec.com/InfoPoint/gtfs-zip.ashx) |
| CamTran | MyAvail label `CAMTRAN` | [ZIP](https://live.camtranbus.com/InfoPoint/gtfs-zip.ashx) |
| CATA, State College | MyAvail label `CATA-SC` | [ZIP](https://realtime.catabus.com/InfoPoint/gtfs-zip.ashx) |
| WCTA, Greensburg | MyAvail label `WCTA-GB` | [ZIP](https://wcta.rideralerts.com/InfoPoint/gtfs-zip.ashx) |

MyAvail endpoints use [this base](https://gtfs-rt.myavail.cloud/GtfsProtoBuf) with query parameters:

```text
?FeedLabel=<label>&FeedType=VehiclePositions
?FeedLabel=<label>&FeedType=TripUpdates
?FeedLabel=<label>&FeedType=Alerts
```

Store the expanded **68 URLs** in configuration, not just templates. Configuration validation must enforce the expected counts and reject duplicate URLs.

Agency names, URLs, headers, authentication references, schedules, and enabled feed types must remain configurable.

**4. Polling behavior**

Use independent schedules anchored to UTC time slots, with a stable offset per endpoint to spread requests across each 30-second period.

Required behavior:

- Start requests based on their scheduled slots, not “30 seconds after the previous request finishes.”
- Allow only one active request per endpoint.
- Use a proposed 5-second connection timeout and 20-second total deadline.
- Start with 16 global concurrent requests and a configurable limit per hostname.
- Preserve connection reuse and bound response sizes.
- Record missed slots explicitly; never manufacture historical snapshots after an outage.
- On restart, resume current collection without issuing a burst of catch-up requests.

Default to no immediate retry for realtime polling: the next scheduled request is normally sufficient. Honor `Retry-After` and apply bounded backoff for rate limits and repeated failures. Record every skipped slot during backoff.

Publisher-specific rate limits take precedence over the default cadence.

Use a descriptive collector User-Agent. Support per-endpoint overrides; Santa Cruz must be tested with its known compatible header configuration. RIPTA requires outbound HTTP on port 81.

Conditional requests may be enabled after verifying publisher behavior. A `304` creates a successful observation referencing the previous body; it does not create a new payload.

A valid feed containing zero entities is a successful capture.

**5. Capture records and durability**

Every polling attempt gets a unique attempt ID. Its scheduled slot is a separate field, permitting explicit retry or duplicate detection.

Capture records should include:

| Category | Fields |
|---|---|
| Identity | Agency ID, feed ID, configuration version, attempt ID |
| Timing | Scheduled time, request start, response completion |
| Outcome | HTTP status, timeout/error category, validation status |
| Publisher metadata | Feed timestamp, GTFS-RT version, incrementality |
| HTTP metadata | ETag, Last-Modified, Content-Type, Content-Encoding |
| Payload metadata | Length, SHA-256, entity count, archive reference |
| Provenance | Collector version, schema version |

Preserve protobuf bytes after decoding HTTP transfer compression. HTTP headers record how they arrived.

Durable write sequence:

1. Write the payload or a reference to an already durable identical payload.
2. Flush the local payload data.
3. Commit the capture record to SQLite.
4. Mark the capture eligible for upload.

A capture is not considered durably accepted before these steps complete.

On recovery, reconcile journal entries and spool files. Uploads use immutable object names and content hashes so restarting a job cannot silently overwrite different data.

**6. Raw archive format**

Start with **four-snapshot Zstandard blocks per feed**, matching the measured benchmark. Each block includes explicit record boundaries and capture references.

Package multiple independent blocks into larger upload objects, initially every five minutes. Size-based rotation must prevent unusually large feeds from creating unbounded buffers.

Exact repeated bodies may be stored once within a bounded batch, but every capture retains its own observation record. References must not depend on objects scheduled for earlier deletion.

Keep malformed responses in a separate quarantine area with bounded retention. They must never enter valid-data size estimates or analytical tables as successful snapshots.

**7. Historical Parquet representation**

Use explicit, versioned schemas. Do not infer production schemas independently from each batch.

Proposed logical tables:

| Table | Purpose |
|---|---|
| `captures` | Every attempt, including errors, empty feeds, and unchanged observations |
| `snapshot_entities` | Entity membership and original ordering for each successful snapshot |
| `vehicle_positions` | Vehicle-position fields and associated descriptors |
| `trip_updates` | Trip-level fields |
| `stop_time_updates` | Repeated stop predictions, linked to the parent trip update |
| `alerts` | Alert versions |
| Alert child tables | Active periods, informed entities, translations, and other repeated structures |
| Extension/fallback records | Preserve supported extensions and otherwise unrepresented content |
| `static_versions` | Schedule versions and retrieval provenance |

The archive must distinguish absent fields from explicit default values. Preserve repeated-field order, entity order, deletion flags, and feed incrementality.

Unknown fields or extensions must not disappear during conversion. Where the typed schema cannot represent them, retain the original message bytes in a fallback structure or retain the corresponding raw archive.

Parquet reconstruction promises **equivalent observed messages**, not necessarily identical protobuf serialization. Exact byte replay requires retaining raw payloads.

**8. Sorting, compression, and deduplication**

Benchmark these as separate strategies rather than combining presumed savings:

| Strategy | Purpose |
|---|---|
| Typed rows for every observation | Simple baseline and straightforward queries |
| Typed rows sorted by entity and time | Improve locality and compression |
| Unique entity states plus capture references | Reduce repeated unchanged content |
| Separate stop predictions | Avoid repeating trip-level fields |
| Distinct alert versions plus membership references | Reduce repeated alert text |

Suggested sort orders:

- Vehicle positions: agency, vehicle ID, trip instance, capture time.
- Stop predictions: agency, trip instance, stop sequence, capture time.
- Alerts: agency, alert ID/version, capture time.
- Captures: feed ID, scheduled time, attempt ID.

Trip identity must include service-date/start-time information when available; `trip_id` alone is insufficient as a historical key.

Compare Zstandard levels **3, 9, and 19**, with column-specific dictionary, plain, and delta encoding candidates. Measure output size, CPU time, memory, write duration, and representative query performance.

Do not round coordinates, discard prediction revisions, or drop fields to achieve smaller files.

For state deduplication, use a collision-safe equality check and retain the complete capture membership mapping. Entity disappearance must remain visible.

Choose the lowest **total-cost** configuration that satisfies fidelity and query requirements. A small storage reduction does not justify materially more compute or fragile reconstruction.

**9. Partitioning and compaction**

Keep collection batches independent from analytical file boundaries.

Initial partition dimensions:

```text
schema version / table / agency / UTC capture date
```

Do not partition by vehicle, trip, or individual timestamp.

Produce daily Parquet, then compact small partitions into weekly files where useful. Sparse alert tables may use longer periods. Test approximately **32–128 MiB compressed files** as a starting point; this is a tuning target, not a mandatory minimum.

Compaction must:

- Run at lower priority than collection.
- Use bounded memory and temporary disk space.
- Preserve late uploads and interrupted-run recovery.
- Write immutable output generations.
- Validate outputs before publishing a manifest.
- Remove superseded objects only after the replacement generation is committed.

Readers use committed manifests, not unfiltered bucket listings. This prevents partial or duplicate generations from appearing in queries.

**10. Static GTFS handling**

Fetch each agency’s schedule at startup and check for changes daily, with configurable publisher-specific frequency.

Use conditional requests where supported. Retain distinct content versions, deduplicated by content hash.

For every version, record retrieval time, source URL, hashes, feed metadata, and calendar coverage.

Realtime-to-schedule linkage must be explicit about uncertainty:

- Do not assume the most recently downloaded ZIP necessarily describes an observation.
- Match service dates and available trip IDs.
- Report unresolved trip/stop references.
- Preserve realtime observations even when no matching schedule has been obtained.

Pittsburgh bus and rail share the listed schedule source unless verification establishes otherwise.

**11. Retention policy**

Proposed cost-focused defaults:

| Data | Retention |
|---|---|
| Validated historical Parquet and capture records | Indefinite |
| Distinct static GTFS versions | Indefinite |
| Successfully converted raw snapshots | 30 days |
| Raw data without validated committed Parquet | Retain until resolved |
| Quarantined malformed responses | 30 days, configurable |
| Detailed operational logs | 14 days |
| Daily health and cost summaries | Indefinite |

**Raw deletion is conditional, not a blanket 30-day bucket lifecycle rule.** A raw object becomes eligible only when its captures have verified analytical coverage and the relevant fidelity checks pass.

If exact protobuf byte replay is required indefinitely, enable permanent compressed raw retention. Its cost must be shown separately from Parquet.

**12. B2 layout and access**

Suggested prefixes:

```text
raw/
parquet/
static/
manifests/
schemas/
validation/
quarantine/
```

Keep the bucket private. Use scoped credentials; keep deletion privileges separate from routine collection where practical. Store secrets outside configuration files and logs.

Use application-computed hashes to verify uploads; do not assume object ETags are payload checksums.

Operational safeguards:

- Retain local copies until remote upload verification.
- Continue local collection during temporary B2 failures.
- Alert on spool growth and oldest unuploaded capture.
- Pause compaction before collection when resources are constrained.
- Never silently delete unuploaded captures to free disk.

A prolonged disk-capacity emergency must result in a prominent alert and recorded gaps.

**13. Monitoring and acceptance targets**

These are proposed targets for the collector, not guarantees about agency availability.

| Metric | Initial target or alert |
|---|---|
| Scheduled request starts | At least 99% within 5 seconds of due time during healthy operation |
| Per-endpoint failures | Alert after three consecutive failed scheduled attempts |
| Upload backlog | Warn when oldest unuploaded capture exceeds 15 minutes |
| Parquet availability | Previous UTC day's lossless Parquet verified in B2 by 4 a.m. Central |
| Local disk | Warn at 70%; urgent at 85% |
| Compaction coverage | Every successful capture represented or explicitly held for investigation |
| Schema loss | Zero silently discarded fields |
| Restore verification | Scheduled sample download, decode, and reconstruction checks |

Track feed-header age and entity timestamps separately. A moving feed header must not hide stale vehicle observations.

Produce a daily summary of successful polls, missed slots, stale data, empty feeds, uploaded bytes, compression ratios, storage growth, and projected costs.

**14. Validation and rollout**

**Stage 1 — Configuration and offline validation**

Expand the 68 URLs, verify counts, and use the existing 272 captured responses as fixtures. Test parsing, schema preservation, compression round trips, and reconstruction without making new feed requests.

**Stage 2 — Resilience testing**

Exercise process termination during writes, duplicate uploads, malformed protobufs, timeouts, rate limits, disk pressure, interrupted compaction, and B2 outages.

Verify that recovery neither loses committed observations nor publishes duplicate analytical rows.

**Stage 3 — Limited live canary**

Start with MBTA plus representative feeds covering MyAvail, Santa Cruz, RIPTA’s nonstandard port, and an empty alert feed. Run for 24 hours before expanding.

**Stage 4 — All-agency observation period**

Enable all 68 endpoints and collect at least seven days, including weekdays and a weekend. Measure full-day payload variation, source refresh rates, failures, disk requirements, and actual upload volume.

**Stage 5 — Compression selection**

Benchmark candidate Parquet layouts on the captured week. Report storage, CPU, memory, reconstruction fidelity, and query timings per feed type.

Do not treat MBTA’s winning configuration as universally optimal.

**Stage 6 — Production retention**

Enable raw deletion only after committed Parquet coverage, reconstruction tests, and remote restore checks pass. Begin with conservative retention and review the first monthly bill.

**15. Cost model and decision gates**

Current evidence supports these provisional figures for the 68 endpoints:

| Item | Working estimate |
|---|---:|
| Uncompressed protobuf generated annually | Approximately 3.5 TB |
| Optimized Parquet retained after one year | Approximately 200 GB |
| Planning allowance for Parquet | 400 GB |
| B2 storage for 200–400 GB | Approximately $1.40–$2.80/month before allowances |
| Collector/compactor | Approximately $8–10/month |
| Additional costs | Recent raw data, static versions, manifests, logs, and any analytical compute |

The **200 GB estimate transfers MBTA’s measured Parquet ratio to the all-agency raw sample**. It is not an all-agency Parquet measurement. The seven-day benchmark replaces this assumption.

At this scale, optimize for reliable capture and economical compute before pursuing the last few percentage points of compression.

**16. Implementation deliverables**

The implementation should produce:

- Validated configuration containing all 22 agencies and 68 realtime endpoints.
- Collector, uploader, compactor, validator, and retention commands.
- Versioned Parquet schemas and reconstruction tooling.
- Reproducible compression benchmark results.
- VM service definitions and deployment instructions.
- Private B2 setup and scoped-access instructions.
- Operational dashboard or daily health summary.
- Failure recovery, restore, and agency-onboarding runbooks.
- A measured seven-day cost report.
- An explicit sign-off checklist before enabling raw-data deletion.

The supplied 68-feed benchmark evidence (272 responses) and five-minute MBTA comparison are the starting evidence for implementation and validation. Private source links and local filesystem paths are omitted from this repository copy; see `benchmark.md` for reproducible Rust results.
