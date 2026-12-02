# Daily quality and cost reports

The maintenance worker writes a report for each closed UTC capture date after
its raw archive and complete Parquet coverage have matching verified upload
receipts. It uploads these reports with the ordinary outbox. A failed or late
compaction leaves that date pending and emits a warning after 4 a.m. Central
(10:00 UTC during standard time and 09:00 UTC during daylight time). Report
generation runs in the background so five-minute exports and uploads continue.

Find immutable reports at
`validation/reports/daily/v1/date=YYYY-MM-DD/<source-set-sha256>.json`.
They identify every source Parquet generation. Late historical captures produce
a new cumulative generation and a new report. Select the report with the current
generation coverage; do not add totals from multiple revisions of the same day.

The report includes:

- Per-feed successful and failed attempts, explicit missed slots, duplicate slots,
  empty feeds, and expected schedule coverage where configuration proves it.
- Feed-header age and vehicle-observation age separately. Initial stale thresholds
  are 120 and 180 seconds respectively; missing and future timestamps are separate
  counters. A recent header does not establish that its vehicles are current.
- Verified Parquet publication time and whether the coverage deadline was met.
  The report stores the deadline as a UTC timestamp.
- Raw and quarantine pack bytes, Parquet bytes by table, valid-data compression
  ratios, and source hashes. Invalid payload bytes do not enter valid-data ratios.
- Observed successful PUT bytes and separately verified receipt bytes. Legacy
  receipts lacking upload time are explicitly unknown rather than assigned to a
  billing day.
- Object-byte cost components at documented Railway/B2 list rates. CPU, RAM,
  volume, retries, protocol overhead, account allowances and exact provider billing
  are not observable from these application receipts. Use Railway usage and the
  invoice to complete the monthly cost report.
- Static schedule compatibility and unresolved trip/stop references, with links
  to the detailed [static linkage artifacts](static-gtfs.md).

A partial first day remains `partial_or_unproven`. A repeated-day 30-day scenario
is emitted only when the configured cadence, configuration version and all slots
are accounted for. Even then it holds that day's traffic mix constant; it is not
a measured monthly bill. Canonical capture-day bytes exclude static schedule
versions and some operational metadata, which remain visible in upload accounting.

To regenerate a closed date while the maintenance worker is stopped:

```sh
gtfsrt-archive daily-report --date YYYY-MM-DD
```

The command recovers missing replay inputs from B2 in bounded scratch space. It
retains existing successful reports on failure. `static-report MANIFEST` performs
the schedule-linkage portion separately and can reconsider an old observation
after a new static version becomes available.
