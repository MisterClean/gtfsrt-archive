# Local raw source retention

The collector preserves seven complete UTC days of packed raw sources, plus the in-progress UTC day. It can evict the duplicate individual payload spool, associated capture rows and derived replay Parquet after one complete UTC day. The raw pack and its manifest together preserve the original selected payload bytes and capture metadata on the volume. A body referenced by a newer capture or active conditional request can stay in the spool beyond that day.

| Environment variable | Default | Local files covered |
| --- | ---: | --- |
| `ARCHIVE_LOCAL_RAW_DAYS` | 7 | Compressed raw and quarantine packs |
| `ARCHIVE_LOCAL_CACHE_DAYS` | 1 | Verified replay Parquet shards, their archived journal rows and unreferenced individual payload files |

Both values accept integers from 1 through 365. The worker evaluates only UTC date partitions older than the configured number of complete UTC dates. With defaults, a pack for January 1 reaches its minimum age at 00:00 UTC on January 9. Metadata including committed manifests remains available for reads and recovery.

Expiration also needs matching committed archive receipts, a successful restore audit and remote read-back checksum verification of the affected objects. When compatible publication is active, the full source generation must also have a matching publication watermark. Interrupted evictions resume from a durable checkpoint. Outstanding captures, unavailable remote objects, mismatched checksums or incomplete publication defer cleanup. The five-minute worker performs cleanup in bounded batches, so an eligible pack can remain beyond its age threshold.

The local settings have no effect on Backblaze B2 retention. The collector retains remote history and the `retention` command continues to report an object-level review without executing remote deletions.
