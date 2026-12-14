//! V2 concatenates the existing independent Zstandard frames across feeds.
//! A file never mixes UTC dates or valid and quarantined bodies.
use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate};
use serde::{Deserialize, Serialize};

use super::{Artifact, MAGIC, MAX_BLOCK, RawManifest, compress_block, durable_write};
use crate::{
    journal::Journal,
    model::{Capture, sha256},
};

pub(super) const TARGET_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const CAPTURES_PER_BLOCK: usize = 4;
pub(crate) const MAX_PACK_BYTES: u64 = 129 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Block {
    pub feed_id: String,
    pub sequences: Vec<i64>,
    pub offset: u64,
    pub bytes: u64,
    pub sha256: String,
}

impl Block {
    pub(crate) fn checked_frame<'a>(&self, object: &'a [u8]) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(self.bytes)
            .context("bundle offset overflow")?;
        let frame = object
            .get(usize::try_from(self.offset)?..usize::try_from(end)?)
            .context("frame outside raw bundle")?;
        self.validate_frame(frame)?;
        Ok(frame)
    }

    pub(crate) fn validate_frame(&self, frame: &[u8]) -> Result<()> {
        ensure!(
            frame.len() as u64 == self.bytes
                && frame.len() >= 24
                && &frame[..8] == MAGIC
                && u64::from_le_bytes(frame[16..24].try_into()?) == self.bytes - 24
                && sha256(frame) == self.sha256,
            "invalid indexed frame at {}",
            self.offset
        );
        Ok(())
    }
}

type Groups<'a> = BTreeMap<(NaiveDate, bool, &'a str), Vec<usize>>;

fn group_captures(captures: &[Capture]) -> Result<Groups<'_>> {
    let mut groups = Groups::new();
    for (index, capture) in captures.iter().enumerate() {
        let date = DateTime::from_timestamp_millis(capture.scheduled_at)
            .context("invalid raw timestamp")?
            .date_naive();
        let valid = capture.is_valid();
        if let Some(hash) = &capture.payload_sha256 {
            ensure!(
                digest(hash)
                    && capture
                        .payload_length
                        .is_some_and(|n| n <= MAX_BLOCK as u64),
                "invalid bundle body reference"
            );
            groups
                .entry((date, valid, &capture.feed_id))
                .or_default()
                .push(index);
        } else {
            ensure!(
                !valid && capture.payload_length.is_none(),
                "incomplete bundle body reference"
            );
        }
    }
    Ok(groups)
}

fn digest(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

fn object_key(date: NaiveDate, valid: bool, first: i64, number: usize, hash: &str) -> String {
    let prefix = if valid { "raw" } else { "quarantine" };
    format!("{prefix}/v2/date={date}/{first:020}-{number:04}-{hash}.gtfr.zst")
}

#[derive(Default)]
struct Bundle {
    bytes: Vec<u8>,
    blocks: Vec<Block>,
}

impl Bundle {
    fn publish(
        &mut self,
        root: &Path,
        files: &mut Vec<Artifact>,
        first: i64,
        date: NaiveDate,
        valid: bool,
    ) -> Result<()> {
        if self.blocks.is_empty() {
            return Ok(());
        }
        let hash = sha256(&self.bytes);
        let path = object_key(date, valid, first, files.len(), &hash);
        durable_write(&root.join(&path), &self.bytes)?;
        files.push(Artifact {
            path,
            sha256: hash,
            bytes: self.bytes.len() as u64,
            blocks: std::mem::take(&mut self.blocks),
        });
        self.bytes.clear();
        Ok(())
    }
}

pub(super) fn build(
    journal: &Journal,
    root: &Path,
    rows: Vec<(i64, Capture)>,
    target: usize,
) -> Result<RawManifest> {
    let (sequences, captures): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let mut page = RawManifest {
        schema_version: 2,
        first_sequence: *sequences.first().context("empty bundle page")?,
        last_sequence: *sequences.last().context("empty bundle page")?,
        sequences,
        captures,
        files: vec![],
    };
    let mut bundle = Bundle::default();
    let mut previous = None;
    // Only one output buffer and one compressed block are needed at a time.
    // Keep grouping keys independent of page.files while publishing.
    let groups = group_captures(&page.captures)?;
    for ((date, valid, feed), indices) in groups {
        if let Some((day, class)) = previous
            && (day, class) != (date, valid)
        {
            bundle.publish(root, &mut page.files, page.first_sequence, day, class)?;
        }
        previous = Some((date, valid));
        for chunk in indices.chunks(CAPTURES_PER_BLOCK) {
            let group: Vec<_> = chunk.iter().map(|&i| &page.captures[i]).collect();
            let (plain, compressed) = compress_block(journal, &group)?;
            if bundle.bytes.len() + 24 + compressed.len() > target {
                bundle.publish(root, &mut page.files, page.first_sequence, date, valid)?;
            }
            let start = bundle.bytes.len();
            bundle.bytes.extend_from_slice(MAGIC);
            bundle
                .bytes
                .extend_from_slice(&(plain as u64).to_le_bytes());
            bundle
                .bytes
                .extend_from_slice(&(compressed.len() as u64).to_le_bytes());
            bundle.bytes.extend_from_slice(&compressed);
            let frame = &bundle.bytes[start..];
            bundle.blocks.push(Block {
                feed_id: feed.to_owned(),
                sequences: chunk.iter().map(|&i| page.sequences[i]).collect(),
                offset: start as u64,
                bytes: frame.len() as u64,
                sha256: sha256(frame),
            });
        }
    }
    if let Some((date, valid)) = previous {
        bundle.publish(root, &mut page.files, page.first_sequence, date, valid)?;
    }
    page.validate_layout()?;
    Ok(page)
}

impl RawManifest {
    /// Validate membership before trusting a range, restoring, or pruning a replica.
    pub(crate) fn validate_layout(&self) -> Result<()> {
        let span = self
            .last_sequence
            .checked_sub(self.first_sequence)
            .and_then(|n| n.checked_add(1));
        ensure!(
            self.first_sequence > 0
                && !self.captures.is_empty()
                && span.is_some_and(|n| n >= self.captures.len() as i64),
            "invalid raw manifest capture coverage"
        );
        if self.schema_version == 1 {
            ensure!(
                self.sequences.is_empty()
                    && self.files.iter().all(|f| f.blocks.is_empty()
                        && (f.path.starts_with("raw/v1/") || f.path.starts_with("quarantine/v1/"))),
                "unexpected bundle metadata in v1 manifest"
            );
            return Ok(());
        }
        ensure!(
            self.schema_version == 2
                && self.sequences.len() == self.captures.len()
                && self
                    .sequences
                    .iter()
                    .copied()
                    .eq(self.first_sequence..=self.last_sequence),
            "invalid v2 raw sequence coverage"
        );
        let groups = group_captures(&self.captures)?;
        let mut expected = groups.iter().flat_map(|(key, indices)| {
            indices
                .chunks(CAPTURES_PER_BLOCK)
                .map(move |chunk| (*key, chunk))
        });
        for (number, file) in self.files.iter().enumerate() {
            ensure!(
                !file.blocks.is_empty() && digest(&file.sha256) && file.bytes <= MAX_PACK_BYTES,
                "invalid bundle artifact"
            );
            let mut offset = 0;
            for block in &file.blocks {
                let ((date, valid, feed), chunk) =
                    expected.next().context("unexpected bundle block")?;
                ensure!(
                    file.path == object_key(date, valid, self.first_sequence, number, &file.sha256)
                        && block.feed_id == feed
                        && block.offset == offset
                        && block.bytes > 24
                        && digest(&block.sha256)
                        && block
                            .sequences
                            .iter()
                            .copied()
                            .eq(chunk.iter().map(|&i| self.sequences[i])),
                    "invalid raw bundle index at {} offset {offset}",
                    file.path
                );
                offset = offset
                    .checked_add(block.bytes)
                    .context("bundle size overflow")?;
            }
            ensure!(
                offset == file.bytes,
                "bundle length does not match indexed blocks"
            );
        }
        ensure!(expected.next().is_none(), "missing bundle bodies");
        Ok(())
    }

    pub(crate) fn key(&self, hash: &str) -> String {
        format!(
            "manifests/raw/v{}/{:020}-{:020}-{hash}.json.zst",
            self.schema_version, self.first_sequence, self.last_sequence
        )
    }
}
