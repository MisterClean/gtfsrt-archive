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

Use the agency's published local service date, beginning with realtime
`TripDescriptor.start_date` when available. Enumerate candidate archives for
that agency using calendar bounds and retrieval provenance. Preserve candidates
with unavailable calendar metadata for review. Treat a ZIP retrieved after the
observation as weak temporal evidence.

The Rust library's `static_gtfs::lookup_schedule` checks a single archived ZIP
for the realtime trip ID, its service calendar on that date, and stop IDs from
that trip's stop times. Calendar-date exceptions take precedence over ordinary
weekday service. The result states whether the trip is active, inactive,
missing, or its calendar is unknown, and returns unresolved stop IDs.

Persist a link to a specific ZIP hash only when the available evidence resolves
the version. Multiple compatible versions remain ambiguous. Preserve unresolved
trip references, stop-only alerts, and realtime-only or modified trips as
observed, and carry their unresolved status forward for review. Schedule
selection is a separate analytical step and the collector archives realtime
responses independently of it.
