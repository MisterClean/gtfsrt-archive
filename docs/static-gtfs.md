# Static GTFS archives

The maintenance worker checks enabled agencies in the selected profile at
startup and every 86,400 seconds by default. Set an agency's
`static_gtfs.check_interval_seconds` to match its publisher's policy. At most two
static downloads run at once, independent of realtime polling. Use
`gtfsrt-archive static` to request a check outside the schedule. Pittsburgh's bus
and rail feeds share the Pittsburgh Regional Transit schedule.

Static downloads use ETag and Last-Modified validators from the last valid
version of the configured source. A successful 304 is linked to that
version's SHA-256. A byte-identical 200 links to the existing version, while a
different ZIP receives its own version. Failures receive check records with
the source, timing, HTTP status where available, and an outcome. An interrupted
check is recorded during recovery. Publisher
URLs and header environment variable names belong in the manifest. Supply
credential values through the environment. Cross-origin redirects are blocked
when a static source uses environment-backed headers.

The local outbox and private object storage use the same paths.

| Path | Contents |
| --- | --- |
| `static/<agency>/versions/<sha256>/feed.zip` | Original ZIP after HTTP content decoding |
| `static/<agency>/versions/<sha256>/metadata.json` | ZIP hash, size, source, retrieval time, feed metadata, and calendar bounds |
| `static/<agency>/checks/<timestamp>-<uuid>.json` | Each completed check and links to any known matching version |
| `<data-dir>/static-state/<agency>/` | Volume-only conditional request state and immutable metadata copies |

A version is published locally as an atomic directory. Downloads stream to
disk and are capped at 128 MiB by default. The expanded archive is checked
against a 1 GiB default cap. The verifier checks ZIP member paths, lengths and
CRC, rejects ZIP64, and requires root-level `trips.txt` and `stop_times.txt`.
Unreadable optional metadata produces `metadata_issues` in the version record.
Calendar bounds summarize declared service ranges and added service dates.
They can include dates on which a particular trip has no service.

## Link schedule versions to observations

The static linkage report consumes one committed realtime Parquet generation
for an agency and UTC capture date. It reads the manifest and the capture and
snapshot-body shards locally. Keep those files in their archive-relative
layout when restoring an evicted generation. Static ZIP versions and their
metadata come from the same agency's `outbox/static/<agency>/versions`
directory, including versions retrieved after the realtime observations.

The report uses the publisher's service date and explicit trip ID. A
`TripDescriptor.start_date`, modified trip selector, duplicated trip property,
or trip modification service date can provide that date. A missing or invalid
date leaves the reference unresolved. The UTC capture date and timestamp
provide collection provenance. Only the publisher date drives the static
calendar lookup.

The lookup checks a candidate's weekday schedule and applies
`calendar_dates.txt` additions and removals. A stop ID and stop sequence
supplied together must match the same scheduled stop. Sequence-only and
ID-only references check their given fields. Replacement stops and assigned
stops use the static stop inventory, with an additional original scheduled
sequence check when a stop assignment supplies a sequence. Stop-only alerts,
realtime trips without a static identity, modifications, and assigned stops
remain represented in the results.

Each output row preserves its candidate ZIP hashes and retrieval times. A
candidate retrieved after some or all observed occurrences is explicitly
flagged. Multiple compatible candidates remain ambiguous. One compatible
candidate establishes compatibility with the observed identifiers and calendar.
The report leaves uncertain relationships available for further analysis.

### Report artifacts

The immutable summary under `outbox/manifests/static-linkage/v1/` records the
realtime generation and manifest hash, resolution counts, and output paths and
checksums. Its files live under `outbox/validation/static-linkage/v1/`.

| File | Contents |
| --- | --- |
| `references.jsonl.zst` | The complete set of distinct trip and stop references, including unresolved references, with candidate versions and observed occurrence counts |
| `static_versions.parquet` | Typed version inventory with agency ID, SHA-256, source URL, UTC retrieval timestamp, nullable calendar bounds, and publisher feed metadata |
| `static_versions.jsonl.zst` | The same provenance inventory in JSON Lines |

For a repeated reference, the report includes its first and last observation
times, capture sequences, attempt IDs, and total occurrence count. The source
realtime generation supports exact observation replay. Filter the reference
dataset by `resolution` for missing identity, no static versions, unresolved
trip or stop, unknown calendar, ambiguity, later retrieval, or realtime change.
Candidate counts and the missing or invalid identity flags provide details
when more than one condition applies.

The reporter reads one realtime snapshot at a time. A temporary SQLite index
stores distinct references and selects only needed trip, calendar, and stop
columns from each schedule ZIP. It scans each schedule table once per version.
The index has a 384 MiB limit and each output file has a 128 MiB limit. If
verification or indexing fails, the committed linkage manifest is withheld.
Re-run against the same realtime and static inputs to reproduce the same
generation. Additional static versions can produce a new result.

The Rust library's `static_gtfs::lookup_schedule` also supports a single ZIP
lookup by trip ID and local service date.
