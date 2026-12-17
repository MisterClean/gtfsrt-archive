# Daily quality and cost reports

The independent nightly service writes a report for each certified UTC date
once the raw and replay receipts verify. A failed or late generation leaves
the date pending. Check coverage by 4 a.m. Central. The collector continues
its five-minute exports and uploads during the run.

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

For a failed date, [retry the nightly job](runbooks.md#run-the-independent-nightly-service)
with its original start date. Existing successful reports remain available.
`static-report MANIFEST` performs
the schedule-linkage portion separately and can reconsider an old observation
after a new static version becomes available.
