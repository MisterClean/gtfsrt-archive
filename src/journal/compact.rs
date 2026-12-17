//! Once a sealed v2 page is verified, SQLite can retain just the fields used
//! for live health and payload pins. The immutable manifest stays on disk.
use super::*;
use crate::raw::{self, ManifestRange, RawManifest};
use crate::storage::{ParquetRestore, RESTORE_AUDIT_STATE, RestoreAudit, UploadReceipt};

const CURSOR: &str = "compact.v2.after";
const LIMIT: u64 = 32 * 1024 * 1024;

fn projection(first: i64, row: &Capture) -> Result<String> {
    Ok(serde_json::to_string(&serde_json::json!({
        "_v2":first,
        "outcome":row.outcome,
        "error_category":row.error_category,
        "started_at":row.started_at,
        "validation_status":row.validation_status,
        "entity_count":row.entity_count,
        "payload_length":row.payload_length,
        "payload_sha256":row.payload_sha256,
    }))?)
}

fn load(journal: &Journal, key: &str) -> Result<RawManifest> {
    let receipt: UploadReceipt = serde_json::from_str(
        &journal
            .get_state(&format!("uploaded:{key}"))?
            .context("missing compact journal receipt")?,
    )?;
    let range = ManifestRange::parse(key.to_owned())?;
    ensure!(
        range.version == 2
            && receipt.key == key
            && receipt.sha256 == range.digest
            && receipt.bytes <= LIMIT,
        "invalid journal page identity"
    );
    let path = journal
        .spool
        .parent()
        .context("no journal parent")?
        .join("outbox")
        .join(key);
    let file = File::open(&path)?;
    let mut bytes = Vec::new();
    use std::io::Read;
    (&file).take(LIMIT + 1).read_to_end(&mut bytes)?;
    crate::release_file_cache(&file);
    ensure!(
        bytes.len() as u64 == receipt.bytes && sha256(&bytes) == range.digest,
        "journal page checksum mismatch"
    );
    let page = raw::decode_manifest(bytes.as_slice())?;
    ensure!(
        page.key(&receipt.sha256) == key,
        "journal page range mismatch"
    );
    Ok(page)
}

#[derive(Default)]
pub(super) struct PageReader(Option<RawManifest>);

impl PageReader {
    pub(super) fn decode(
        &mut self,
        journal: &Journal,
        sequence: i64,
        record: &str,
    ) -> Result<Capture> {
        if !record.starts_with("{\"_v2\":") {
            return decode_capture(record);
        }
        let first = serde_json::from_str::<serde_json::Value>(record)?["_v2"]
            .as_i64()
            .context("missing journal locator")?;
        if self
            .0
            .as_ref()
            .is_none_or(|page| page.first_sequence != first)
        {
            let key = journal
                .get_state(&format!("compact.v2.page.{first}"))?
                .context("missing journal page mapping")?;
            self.0 = Some(load(journal, &key)?);
        }
        let page = self.0.as_ref().context("missing verified journal page")?;
        ensure!(
            first == page.first_sequence && (first..=page.last_sequence).contains(&sequence),
            "capture outside journal page"
        );
        let capture = &page.captures[usize::try_from(sequence - first)?];
        ensure!(
            projection(first, capture)? == record,
            "compact record disagrees with manifest"
        );
        Ok(capture.clone())
    }
}

impl Journal {
    /// Keep full records in the unverified tail and during shadow operation.
    /// Commit the mapping, projected fields and cursor together. No change is
    /// made to raw files, conditional payloads or pending HTTP reservations.
    pub fn compact_verified_pages(&mut self) -> Result<usize> {
        if self.get_state("nightly.owner.v2")?.is_none() {
            return Ok(0);
        }
        let Some(evidence) = self.get_state(RESTORE_AUDIT_STATE)? else {
            return Ok(0);
        };
        let audit: RestoreAudit = serde_json::from_str(&evidence)?;
        let age = Utc::now().signed_duration_since(audit.completed_at);
        if !matches!(audit.parquet, ParquetRestore::Verified { .. })
            || !audit
                .raw_samples
                .iter()
                .any(|s| s.valid_capture && s.protobuf_valid && s.pack_key.starts_with("raw/v2/"))
            || age < chrono::Duration::zero()
            || age > chrono::Duration::hours(36)
        {
            return Ok(0);
        }
        let mut updated = 0;
        for _ in 0..4 {
            if self.polls_delayed() {
                break;
            }
            let after = self.get_state(CURSOR)?.unwrap_or_default();
            let key: Option<String> = self
                .db
                .query_row(
                    "SELECT substr(key,10) FROM state
                WHERE key GLOB 'uploaded:manifests/raw/v2/*' AND key>?1 ORDER BY key LIMIT 1",
                    [format!("uploaded:{after}")],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(key) = key else { break };
            let page = load(self, &key)?;
            ensure!(
                page.last_sequence <= read_sequence(&self.db, "raw_uploaded_sequence")?,
                "page ahead of verified raw cursor"
            );
            let first = page.first_sequence;
            let entries: Vec<_> = page
                .sequences
                .iter()
                .zip(&page.captures)
                .map(|(&seq, row)| Ok((seq, serde_json::to_string(row)?, projection(first, row)?)))
                .collect::<Result<_>>()?;
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            write_state(&tx, &format!("compact.v2.page.{first}"), &key)?;
            for (sequence, full, small) in entries {
                let n = tx
                    .prepare_cached(
                        "UPDATE captures SET record=?1 WHERE sequence=?2 AND record=?3",
                    )?
                    .execute(params![small, sequence, full])?;
                if n == 0 {
                    let exists: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM captures WHERE sequence=?1)",
                        [sequence],
                        |row| row.get(0),
                    )?;
                    ensure!(!exists, "capture differs from verified page at {sequence}");
                }
                updated += n;
            }
            write_state(&tx, CURSOR, &key)?;
            tx.commit()?;
        }
        Ok(updated)
    }
}
