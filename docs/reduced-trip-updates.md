# Reduced trip updates

The full `trip_updates` table repeats every upcoming stop's prediction in every
poll. That's 30 to 55 million rows a day for a large agency, and it's the
biggest part of the archive. Most of those rows say almost the same thing as
the row from 30 seconds before.

The `reduced_trip_updates` feature flag replaces that table with four smaller
ones. They keep what analysts use: trip status and its changes, which vehicle
ran the trip, the first and last prediction for every stop, skips, and a
prediction snapshot every five minutes. They take 11 to 15 percent of the
space.

| Table | One row per | Answers |
| --- | --- | --- |
| `trip_update_polls` | Successful poll | Was the feed up? How many trips and stops did each poll carry? |
| `trip_update_states` | Run of unchanged trip-level state | Which trips were cancelled or added, and when? Which vehicle ran each trip? |
| `trip_update_stop_outcomes` | Trip and stop | What was first and last predicted? Was the stop skipped? How often did the prediction change? |
| `trip_update_snapshots` | Stop prediction, from the first poll of each five-minute window | How accurate were predictions 5, 10 or 30 minutes out? |

The flag is on for MBTA, Denver RTD, CTA and CTtransit from fetch day
2026-12-10. Every other agency still gets the full table.

- [Size](#size)
- [Turn it on or off](#turn-it-on-or-off)
- [Publish the tables](#publish-the-tables)
- [Find the files](#find-the-files)
- [Tables](#tables)
- [Example queries](#example-queries)
- [Trips that cross UTC midnight](#trips-that-cross-utc-midnight)
- [What's left out, and how to get it back](#whats-left-out-and-how-to-get-it-back)
- [Validation](#validation)

## Size

These are measured from one day of each agency's archived trip updates
(2026-12-05), replayed through the exporter. Sizes are compressed Parquet.

| Agency | Full `trip_updates` | Reduced total | Share | Polls | States | Stop outcomes | Snapshots |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| MBTA | 323.2 MB | 36.8 MB | 11.4% | 0.05 MB | 0.56 MB | 6.65 MB | 29.55 MB |
| CTA | 259.4 MB | 38.0 MB | 14.6% | 0.05 MB | 0.39 MB | 14.67 MB | 22.85 MB |
| Denver RTD | 179.5 MB | 22.8 MB | 12.7% | 0.05 MB | 0.72 MB | 4.91 MB | 17.10 MB |
| CTtransit | 115.4 MB | 16.2 MB | 14.0% | 0.04 MB | 0.16 MB | 4.52 MB | 11.48 MB |

Snapshots are most of what's left. They're written in poll order while the day
is exported. Sorting a whole day by trip would roughly halve them, but it would
mean holding the day's snapshots in memory, an extra 200 to 300 MB for the
largest feeds. Reducing a day peaked at 232 MB for CTA, the largest, and at
145 MB for MBTA.

## Turn it on or off

The flag lives in [`config/feeds.toml`](../config/feeds.toml). Set it for the
whole deployment, for one agency, or both. An agency's own table replaces the
app-wide one completely; the two aren't merged.

```toml
# App-wide: every agency without its own setting.
[features.reduced_trip_updates]
enabled = false

[[agencies]]
id = "mbta"
name = "MBTA"

# This agency only. It overrides the app-wide setting.
[agencies.features.reduced_trip_updates]
enabled = true
since = "2026-12-10"
```

| Key | Meaning |
| --- | --- |
| `enabled` | `true` writes the reduced tables instead of `trip_updates`. `false`, or no setting at all, writes the full table. |
| `since` | The first UTC fetch day to reduce, as a quoted `"YYYY-MM-DD"` string. Required when `enabled = true`. Earlier days keep the full table. |

The flag applies to every trip update feed the agency has. It doesn't change
vehicle positions, alerts, or the `trip_modifications` and `shapes` tables that
some trip update feeds also produce.

Bump the manifest's `version` with every change, as for any other edit. The
process won't start if the flag is enabled without `since`, or if the table has
a key it doesn't know.

### What a change does to days already published

Each published agency-day records which format it was exported in. When the
flag's effect on a day changes, the nightly publisher exports that day again
and replaces it. Days the change doesn't touch aren't exported again.

- **Turning it on with `since` in the future** affects nothing until that day.
  That's the safest way to roll it out.
- **Moving `since` earlier** backfills: the days between the new and old dates
  are exported again as reduced tables, and their `trip_updates` alias is
  removed.
- **Turning it off, or moving `since` later**, exports those days again as the
  full `trip_updates` table.

The lossless archive keeps every raw response indefinitely, so either direction
can be undone. A re-export restores evicted source data first, and it uses the
same disk reserve and memory bounds as the nightly export.

## Publish the tables

The private archive gets the reduced tables as soon as the flag applies. The
public mirror at `data.transitalmanac.app` copies only the tables that
[`config/public-archive.json`](../config/public-archive.json) approves for
each feed. Approve all four for the agency's trip update feed:

```json
{
  "id": "mbta-tu",
  "url": "https://cdn.mbta.com/realtime/TripUpdates.pb",
  "kind": "trip_updates",
  "additional_tables": [
    "trip_update_polls",
    "trip_update_states",
    "trip_update_stop_outcomes",
    "trip_update_snapshots"
  ]
}
```

The four tables are approved together or not at all; the reader and the mirror
both reject a partial list. A unit test also checks that every public agency
with the flag on approves them, so the two files can't drift apart.

Then deploy in this order, before the first reduced day is exported. That
happens in the nightly batch at 2 a.m. Central after the `since` day ends.

1. Merge, so Railway rebuilds the collector and reader with the new
   configuration.
2. From [`deploy/cloudflare`](../deploy/cloudflare), run
   `node edge-policy.mjs` and replace the five archive WAF rules, as the
   [mirror README](../deploy/cloudflare/README.md#deploy-and-verify) describes.
3. Redeploy the sync with `npx cf deploy`. It bundles the publication policy.

If an older sync sees a reduced day, it refuses the commit, because the tables
aren't in the policy it was built with. The run fails and the mirror stops
advancing until the new sync is deployed. Nothing is lost: the next run copies
the waiting days.

The WAF covers all four tables with one shared `trip_update_*` pattern, plus
one check per approved feed. On Cloudflare's free plan, a rule is limited to
4,096 characters. That leaves room for about 11 approved feeds. The edge policy
test fails if a rule grows past the limit.

## Find the files

Reduced files sit alongside the other compatible tables, partitioned by UTC
fetch day and feed:

```text
compat/v1/{table}/date=YYYY-MM-DD/base64url={encoded-feed-url}/data.parquet
compat/v1/generations/{generation}/{table}/date=.../base64url=.../data.parquet
```

Each agency-day's commit manifest lists them with checksums and row counts:

```text
https://data.transitalmanac.app/compat/v1/commits/agency=mbta/date=2026-12-10/manifest.json
```

A day has either `trip_updates` or the reduced tables for a feed, never both.
A table with no rows that day (for example, snapshots from a feed that was down
all day) has no file.

In [`inventory.json`](https://data.transitalmanac.app/compat/v1/inventory.json),
a trip update feed's `date_min` and `date_max` include reduced days. Its
`total_records` and `total_bytes` still count only full `trip_updates` files,
so they stop growing once a feed switches. Use the commit manifests to total
the reduced tables.

## Tables

### Shared conventions

- Values are copied from the same projection that builds `trip_updates`, so IDs
  and enum codes match the full table and the other compatible tables.
- `fetch_timestamp`, `first_seen`, `last_seen` and `first_skipped_at` are UTC
  times when the archiver requested the feed. `feed_timestamp` and the
  `*_feed_timestamp` columns are the feed header's own POSIX timestamp.
- Predicted and scheduled `*_time` columns are POSIX seconds, as published.
  `*_delay` and `*_uncertainty` columns are seconds.
- Enum columns keep their GTFS Realtime numbers:

  | Column | Values |
  | --- | --- |
  | `schedule_relationship` (trip) | 0 SCHEDULED, 1 ADDED, 2 UNSCHEDULED, 3 CANCELED, 5 REPLACEMENT, 6 DUPLICATED, 7 DELETED, 8 NEW |
  | `*stop_schedule_relationship` | 0 SCHEDULED, 1 SKIPPED, 2 NO_DATA, 3 UNSCHEDULED |
  | `*departure_occupancy_status` | 0 EMPTY through 6 NOT_ACCEPTING_PASSENGERS, 7 NO_DATA_AVAILABLE, 8 NOT_BOARDABLE |
  | `wheelchair_accessible` | 0 NO_VALUE, 1 UNKNOWN, 2 WHEELCHAIR_ACCESSIBLE, 3 WHEELCHAIR_INACCESSIBLE |
  | `*pickup_type`, `*drop_off_type` | 0 REGULAR, 1 NONE, 2 PHONE_AGENCY, 3 COORDINATE_WITH_DRIVER |

### Trip key

A trip instance is identified by `trip_id`, `route_id`, `direction_id`,
`start_time` and `start_date`. These columns hold the published trip
descriptor; a trip update without one has nulls.

`entity_id` is set only when the trip has no `trip_id` (null or empty). It
keeps trips described only by route and start time apart. For every other trip
it's null.

Because several key columns can be null, join on the whole key with
`IS NOT DISTINCT FROM`. A plain `=` or `USING` join drops rows with nulls, and
for most trips that's every row, since `entity_id` is null. In DuckDB a tuple
comparison does the whole key in one hash join:

```sql
ON (s.trip_id, s.route_id, s.direction_id, s.start_time, s.start_date, s.entity_id)
   IS NOT DISTINCT FROM
   (o.trip_id, o.route_id, o.direction_id, o.start_time, o.start_date, o.entity_id)
```

A stop within a trip adds `stop_sequence` and `stop_id`.

### `trip_update_polls`

One row per successful poll of the feed that day, in time order, including
polls that carried no trip updates. Use it to tell an outage from a quiet feed,
and as the denominator when you count how often a trip appeared.

| Column | Type | Meaning |
| --- | --- | --- |
| `fetch_timestamp` | timestamp (UTC), not null | When the poll was requested |
| `feed_timestamp` | uint64 | Feed header timestamp |
| `feed_version` | string | Feed header `feed_version` |
| `incrementality` | int32 | 0 FULL_DATASET, 1 DIFFERENTIAL |
| `entity_count` | uint32, not null | Entities in the response, of any kind |
| `trip_update_count` | uint32, not null | Entities with a trip update |
| `stop_time_update_count` | uint32, not null | Stop time updates across all trip updates |
| `in_snapshots` | bool, not null | True for the poll whose predictions are in `trip_update_snapshots` |

### `trip_update_states`

One row per run of a trip with the same trip-level state. A trip that never
changes has one row. A new row starts when any state column changes, or when
the trip is missing from two or more consecutive polls (one missed poll is
tolerated). Rows are sorted by trip key, then `first_seen`. If a feed lists
the same trip twice in one poll with different states, as CTtransit does for
some trips it marks both ADDED and DUPLICATED, each listing starts a new row.

State columns (as published in the run):

| Column | Type | Meaning |
| --- | --- | --- |
| `schedule_relationship` | int32 | Trip status. 3 is CANCELED, 1 is ADDED. |
| `vehicle_id`, `vehicle_label`, `license_plate` | string | The vehicle descriptor |
| `trip_delay` | int32 | Trip-level `delay`, if the feed sets it. Each change starts a new row. |
| `wheelchair_accessible` | int32 | From the vehicle descriptor |
| `modified_trip_modifications_id`, `modified_trip_affected_trip_id`, `modified_trip_start_date`, `modified_trip_start_time` | string | The trip descriptor's `modified_trip` selector, which links to `trip_modifications` |
| `trip_properties_trip_id`, `trip_properties_start_date`, `trip_properties_start_time`, `trip_properties_shape_id`, `trip_properties_trip_headsign`, `trip_properties_trip_short_name` | string | `TripProperties`, for added and duplicated trips |

Run columns:

| Column | Type | Meaning |
| --- | --- | --- |
| `first_seen`, `last_seen` | timestamp (UTC), not null | First and last poll in the run |
| `polls` | uint32, not null | Polls in the run that included the trip |
| `first_feed_timestamp` | uint64 | Feed header timestamp of the run's first poll |
| `last_trip_timestamp` | uint64 | Latest trip update `timestamp` in the run |
| `last_stop_time_update_count` | uint32, not null | Stop time updates in the run's last poll. 0 for a trip published without stops, which is common for cancellations. |

### `trip_update_stop_outcomes`

One row per trip and stop that appeared in any stop time update that day,
sorted by trip key, then `stop_sequence`. "First" and "last" mean the first
and last poll that published a value; a poll without an arrival doesn't clear
`last_arrival_*`.

| Column | Type | Meaning |
| --- | --- | --- |
| `stop_sequence`, `stop_id` | uint32, string | The stop, as published |
| `first_seen`, `last_seen` | timestamp (UTC), not null | First and last poll that listed this stop. `last_seen` approximates when the vehicle passed it, for feeds that drop passed stops. |
| `polls` | uint32, not null | Polls that listed this stop |
| `prediction_revisions` | uint32, not null | Polls in which the arrival or departure time or delay differed from the last published value |
| `first_feed_timestamp`, `last_feed_timestamp` | uint64 | Feed header timestamps of the first and last poll |
| `first_arrival_time`, `first_arrival_delay` | int64, int32 | The first published arrival prediction |
| `first_departure_time`, `first_departure_delay` | int64, int32 | The first published departure prediction |
| `last_arrival_time`, `last_arrival_delay`, `last_arrival_uncertainty` | int64, int32, int32 | The last published arrival prediction |
| `last_departure_time`, `last_departure_delay`, `last_departure_uncertainty` | int64, int32, int32 | The last published departure prediction |
| `last_stop_schedule_relationship` | int32 | The last published stop status |
| `ever_skipped` | bool, not null | Any poll marked the stop SKIPPED, even if a later one restored it |
| `first_skipped_at` | timestamp (UTC) | The first poll that marked it SKIPPED |
| `ever_no_data` | bool, not null | Any poll marked the stop NO_DATA |
| `last_arrival_scheduled_time`, `last_departure_scheduled_time` | int64 | The last published `scheduled_time` |
| `last_departure_occupancy_status` | int32 | The last published occupancy |
| `last_assigned_stop_id`, `last_stop_headsign`, `last_pickup_type`, `last_drop_off_type` | string, string, int32, int32 | The last published `StopTimeProperties` |

### `trip_update_snapshots`

Every stop time update from the first successful poll in each five-minute UTC
window (00:00, 00:05, …), with the same values as `trip_updates`. Trip-level
columns aren't repeated here: join to `trip_update_states` on the trip key with
`fetch_timestamp BETWEEN first_seen AND last_seen` to get them. A trip update
with no stop time updates has no snapshot rows.

| Column | Type |
| --- | --- |
| `fetch_timestamp` | timestamp (UTC), not null |
| `feed_timestamp` | uint64 |
| Trip key, `stop_sequence`, `stop_id` | as above |
| `arrival_time`, `arrival_delay`, `arrival_uncertainty` | int64, int32, int32 |
| `departure_time`, `departure_delay`, `departure_uncertainty` | int64, int32, int32 |
| `stop_schedule_relationship` | int32 |
| `arrival_scheduled_time`, `departure_scheduled_time` | int64 |
| `departure_occupancy_status` | int32 |
| `assigned_stop_id`, `stop_headsign` | string |
| `pickup_type`, `drop_off_type` | int32 |

## Example queries

These read one MBTA day from the public mirror with DuckDB. Each table's files
come from the day's commit manifest:

```sql
SET VARIABLE manifest = 'https://data.transitalmanac.app/compat/v1/commits/agency=mbta/date=2026-12-10/manifest.json';
SET VARIABLE states = (
  SELECT list('https://data.transitalmanac.app/' || f.path)
  FROM read_json_auto(getvariable('manifest')) AS m, unnest(m.files) AS t(f)
  WHERE f.table = 'trip_update_states'
);
-- Repeat for polls, stop_outcomes and snapshots, with their table names.
```

The results shown are from the 2026-12-05 replay.

**Which routes lost the most trips to cancellations?**

```sql
SELECT route_id,
       count(DISTINCT (trip_id, start_date)) AS cancelled_trips,
       min(first_seen)                       AS first_cancellation_seen
FROM read_parquet(getvariable('states'))
WHERE schedule_relationship = 3   -- CANCELED
GROUP BY route_id
ORDER BY cancelled_trips DESC
LIMIT 5;
```

```text
┌──────────┬─────────────────┬────────────────────────────┐
│ route_id │ cancelled_trips │  first_cancellation_seen   │
├──────────┼─────────────────┼────────────────────────────┤
│ Blue     │              61 │ 2026-12-05 00:00:21.71+00  │
│ 32       │              24 │ 2026-12-05 00:00:21.71+00  │
│ Red      │              24 │ 2026-12-05 00:00:21.71+00  │
│ 112      │              20 │ 2026-12-05 00:10:51.716+00 │
│ 96       │              15 │ 2026-12-05 00:05:21.708+00 │
└──────────┴─────────────────┴────────────────────────────┘
```

**Where were stops skipped?**

```sql
SELECT route_id,
       count(*) FILTER (WHERE ever_skipped)              AS skipped_stops,
       count(*)                                          AS predicted_stops,
       round(100.0 * skipped_stops / predicted_stops, 2) AS pct_skipped
FROM read_parquet(getvariable('stop_outcomes'))
GROUP BY route_id
ORDER BY skipped_stops DESC
LIMIT 5;
```

**How far did predictions move between the first and the last one?**

```sql
SELECT route_id,
       median(last_arrival_time - first_arrival_time) AS median_drift_s,
       median(prediction_revisions)                   AS median_revisions,
       count(*)                                       AS stops
FROM read_parquet(getvariable('stop_outcomes'))
WHERE first_arrival_time IS NOT NULL AND last_arrival_time IS NOT NULL
GROUP BY route_id
ORDER BY stops DESC
LIMIT 5;
```

**How accurate were predictions by how far ahead they were made?** The last
published prediction stands in for the actual arrival here. For measured
arrivals, match `vehicle_positions` to the schedule instead.

```sql
SELECT floor((s.arrival_time - epoch(s.fetch_timestamp)) / 300) * 5 AS horizon_min,
       median(s.arrival_time - o.last_arrival_time)                  AS median_error_s,
       quantile_cont(abs(s.arrival_time - o.last_arrival_time), 0.9) AS p90_abs_error_s,
       count(*)                                                       AS predictions
FROM read_parquet(getvariable('snapshots')) AS s
JOIN read_parquet(getvariable('stop_outcomes')) AS o
  ON (s.trip_id, s.route_id, s.direction_id, s.start_time, s.start_date, s.entity_id, s.stop_sequence, s.stop_id)
     IS NOT DISTINCT FROM
     (o.trip_id, o.route_id, o.direction_id, o.start_time, o.start_date, o.entity_id, o.stop_sequence, o.stop_id)
WHERE s.arrival_time >= epoch(s.fetch_timestamp)
  AND o.last_arrival_time IS NOT NULL
GROUP BY horizon_min
ORDER BY horizon_min
LIMIT 4;
```

```text
┌─────────────┬────────────────┬─────────────────┬─────────────┐
│ horizon_min │ median_error_s │ p90_abs_error_s │ predictions │
├─────────────┼────────────────┼─────────────────┼─────────────┤
│         0.0 │          -16.0 │           121.0 │      339998 │
│         5.0 │          -43.0 │           228.0 │      330846 │
│        10.0 │          -61.0 │           307.0 │      324340 │
│        15.0 │          -76.0 │           379.0 │      319012 │
└─────────────┴────────────────┴─────────────────┴─────────────┘
```

**Was the feed up all day?**

```sql
SELECT date_trunc('hour', fetch_timestamp) AS hour,
       count(*)                            AS polls,
       max(fetch_timestamp - previous)     AS longest_gap
FROM (SELECT fetch_timestamp,
             lag(fetch_timestamp) OVER (ORDER BY fetch_timestamp) AS previous
      FROM read_parquet(getvariable('polls')))
GROUP BY hour
ORDER BY longest_gap DESC
LIMIT 3;
```

## Trips that cross UTC midnight

Like every compatible table, the reduced tables are partitioned by the UTC day
of the fetch. A trip that runs across midnight UTC (evening service in the
Americas) appears in both days' files, with separate outcome and state rows.
To combine them, read both days and merge on the stop key:

```sql
SELECT trip_id, route_id, direction_id, start_time, start_date, entity_id, stop_sequence, stop_id,
       min(first_seen)                                AS first_seen,
       max(last_seen)                                 AS last_seen,
       sum(polls)                                     AS polls,
       sum(prediction_revisions)                      AS prediction_revisions,
       arg_min(first_arrival_time, first_seen)        AS first_arrival_time,
       arg_max(last_arrival_time, last_seen)          AS last_arrival_time,
       bool_or(ever_skipped)                          AS ever_skipped,
       min(first_skipped_at)                          AS first_skipped_at
FROM read_parquet(getvariable('stop_outcomes_both_days'))
GROUP BY ALL;
```

`GROUP BY` treats nulls as equal, so it needs no special handling for the key.
`arg_min` and `arg_max` skip rows where the value is null, so they keep the
first and last published prediction across both days. A change exactly at
midnight isn't counted in `prediction_revisions`, so the sum can be one low.

For states, a trip's last run before midnight and its first run after it have
the same state columns; merge them when one's `last_seen` and the next one's
`first_seen` are a poll apart.

## What's left out, and how to get it back

Compared with `trip_updates`, the reduced tables don't keep:

- the predictions published between five-minute snapshots, other than each
  stop's first and last prediction and its revision count
- the uncertainty of the first prediction, and the first values of rarely used
  stop fields (scheduled times, occupancy, `StopTimeProperties`), which keep
  their last published value
- each poll's copy of the trip-level fields, which are kept once per state run
- every trip update `timestamp` but the latest in each run
- `source_file`, `feed_url` and `is_deleted`. The feed is in the path and in
  `feeds.parquet`.

Nothing is lost from the archive itself. The lossless layers keep every
response byte for byte. To get the full table for a day, turn the flag off or
move `since` past that day; the publisher exports it again. You can also
[replay a capture](schemas.md#verify-and-reconstruct) directly.

## Validation

`replays_a_full_trip_updates_day` in
[`src/compat/reduced/tests.rs`](../src/compat/reduced/tests.rs) rebuilds the
polls of a full `trip_updates` file and runs them through the reducer. It
reports row counts, sizes and peak memory:

```sh
REDUCED_SOURCE=/path/trip_updates.parquet REDUCED_OUTPUT=/tmp/reduced \
  cargo test --release --locked replays_a_full_trip_updates_day -- --ignored --nocapture
```

On the 2026-12-05 files for MBTA, CTA, RTD, CTtransit and IndyGo, the reduced
tables kept every cancelled and added trip, every skipped stop, and every
trip's vehicles, checked against the full table. The polls of every stop
summed to the full table's stop rows. CTtransit was the one exception, by
design: it sometimes lists the same stop of a trip twice in one poll, and
`polls` counts the poll once. Each table's row count also matched an
independent DuckDB implementation.

Five-minute snapshots also give nearly the same prediction accuracy curve as
every poll. Across the profiled agencies, the median error by horizon differed
by at most 1 second, the 90th percentile by at most 8 seconds, and the bias by
at most 4 seconds.
