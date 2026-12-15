//! Private recovery evidence at a single SQLite snapshot. Never include
//! service variables, request URLs, headers or the payload spool.
use super::*;
use crate::raw::ManifestRange;
use std::collections::BTreeMap;

pub(super) const PREFIX: &str = "control/v2/checkpoints/";

#[derive(Serialize, Deserialize)]
pub struct Checkpoint {
    through: i64,
    boundary: i64,
    config_version: String,
    destination: String,
    raw_manifest: String,
    scheduler: BTreeMap<String, String>,
    scheduled: BTreeMap<String, i64>,
    pending: BTreeMap<String, String>,
    owner_since: Option<String>,
}

impl Checkpoint {
    /// Drop the read transaction before any compression or network work.
    pub fn snapshot(journal: &Journal, version: &str) -> Result<(i64, Option<Self>)> {
        let tx = journal.connection().unchecked_transaction()?;
        let through = journal.latest_sequence()?;
        let (Some(boundary), Some(destination)) = (
            raw::bundle_boundary(journal)?,
            journal.get_state(DESTINATION_STATE)?,
        ) else {
            return Ok((through, None));
        };
        if journal.get_state("raw_export_sequence")?.as_deref() == Some(&through.to_string()) {
            return Ok((through, None));
        }
        let scheduler = tx
            .prepare(
                "SELECT key,value FROM state WHERE key GLOB 'collector.origin.*'
            OR key GLOB 'collector.progress.*' OR key GLOB 'collector.recovery.*'",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let scheduled = tx
            .prepare("SELECT feed_id,scheduled_at FROM feed_schedule_watermarks")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let pending = tx
            .prepare("SELECT attempt_id,record FROM pending_attempts")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let owner_since = journal.get_state(verify_raw::nightly::FENCE)?;
        tx.commit()?;
        Ok((
            through,
            Some(Self {
                through,
                boundary,
                config_version: version.into(),
                destination,
                raw_manifest: String::new(),
                scheduler,
                scheduled,
                pending,
                owner_since,
            }),
        ))
    }

    pub fn stage(mut self, journal: &Journal, outbox: &Path) -> Result<()> {
        if journal.get_state("raw_export_sequence")?.as_deref() != Some(&self.through.to_string()) {
            return Ok(()); // Backlog or disk reserve prevented reaching this snapshot.
        }
        self.raw_manifest = journal
            .get_state("raw_export_manifest")?
            .context("no exported page")?;
        self.range()?;
        let bytes = zstd::stream::encode_all(serde_json::to_vec(&self)?.as_slice(), 3)?;
        raw::durable_write(&outbox.join(self.key(&bytes)), &bytes)
    }

    fn key(&self, bytes: &[u8]) -> String {
        format!("{PREFIX}{:020}-{}.json.zst", self.through, sha256(bytes))
    }

    fn range(&self) -> Result<ManifestRange> {
        let page = ManifestRange::parse(self.raw_manifest.clone())?;
        ensure!(
            page.version == 2 && page.last == self.through && page.first > self.boundary,
            "checkpoint does not cover its raw export"
        );
        Ok(page)
    }
}

pub(super) fn verify(journal: &Journal, key: &str, bytes: &[u8]) -> Result<()> {
    let mut decoder = zstd::stream::read::Decoder::new(bytes)?;
    decoder.window_log_max(25)?;
    let mut data = Vec::new();
    decoder
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut data)?;
    ensure!(
        data.len() as u64 <= MAX_MANIFEST_BYTES,
        "oversized checkpoint"
    );
    let snapshot: Checkpoint = serde_json::from_slice(&data)?;
    let page = snapshot.range()?;
    let receipt: UploadReceipt = serde_json::from_str(
        &journal
            .get_state(&format!("uploaded:{}", page.key))?
            .context("missing checkpoint raw receipt")?,
    )?;
    let cursor = journal
        .get_state("raw_uploaded_sequence")?
        .context("missing raw cursor")?
        .parse::<i64>()?;
    ensure!(
        snapshot.key(bytes) == key
            && page.last <= cursor
            && receipt.key == page.key
            && receipt.sha256 == page.digest
            && Some(snapshot.destination) == journal.get_state(DESTINATION_STATE)?
            && Some(snapshot.boundary) == raw::bundle_boundary(journal)?,
        "checkpoint lacks matching verified raw coverage"
    );
    Ok(())
}
