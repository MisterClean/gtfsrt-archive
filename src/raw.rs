//! Framed raw batches: independent four-observation Zstandard blocks and manifests.
mod bundle;
pub use bundle::Block;
pub(crate) use bundle::{CAPTURES_PER_BLOCK, MAX_PACK_BYTES};

use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::journal::{Journal, create_directory, sync_directory};
use crate::model::{Capture, sha256};

const MAGIC: &[u8; 8] = b"GTFRAW01";
const MAX_BLOCK: usize = 128 * 1024 * 1024;
const EXPORT_CURSOR: &str = "raw_export_sequence";
const PENDING_PAGE_END: &str = "raw_export_pending_end";

#[derive(Debug, Serialize, Deserialize)]
pub struct Artifact {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<Block>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct RawManifest {
    pub schema_version: u32,
    pub first_sequence: i64,
    pub last_sequence: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sequences: Vec<i64>,
    pub captures: Vec<Capture>,
    pub files: Vec<Artifact>,
}

pub(crate) fn decode_manifest(compressed: impl Read) -> Result<RawManifest> {
    const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
    let mut decoder = zstd::stream::read::Decoder::new(compressed)?;
    decoder.window_log_max(25)?;
    let mut data = Vec::new();
    decoder
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut data)?;
    ensure!(
        data.len() as u64 <= MAX_MANIFEST_BYTES,
        "raw manifest exceeds size limit"
    );
    let manifest: RawManifest = serde_json::from_slice(&data)?;
    manifest.validate_layout()?;
    Ok(manifest)
}

/// Atomically publishes a file without replacing different existing contents.
pub fn durable_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().context("file has no parent")?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    create_directory(parent)?;
    if path.try_exists()? {
        ensure!(
            fs::read(path)? == bytes,
            "immutable file conflict: {}",
            path.display()
        );
        return sync_directory(parent);
    }
    let temp = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        // Hard-link publication has create-if-absent semantics even across workers.
        match fs::hard_link(&temp, path) {
            Ok(()) => (),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                ensure!(
                    fs::read(path)? == bytes,
                    "immutable file conflict: {}",
                    path.display()
                );
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    })();
    let cleanup = fs::remove_file(temp);
    result?;
    cleanup?;
    sync_directory(parent)
}

const CUTOVER: &str = "raw_bundles_after_sequence";

pub fn bundle_boundary(journal: &Journal) -> Result<Option<i64>> {
    let Some(value) = journal.get_state(CUTOVER)? else {
        return Ok(None);
    };
    let boundary = value.parse::<i64>()?;
    ensure!(boundary >= 0, "invalid bundle boundary");
    Ok(Some(boundary))
}

/// A fresh journal starts at zero. Never reinterpret an interrupted legacy
/// export as v2, even if the cursor has not advanced past its first page.
/// Returns the last exported sequence, including any verified historical prefix.
pub fn ensure_bundle_writer(journal: &Journal) -> Result<i64> {
    let cursor = sequence_state(journal, EXPORT_CURSOR)?;
    if let Some(boundary) = bundle_boundary(journal)? {
        ensure!(boundary <= cursor, "raw cursor behind bundle boundary");
        return Ok(cursor);
    }
    ensure!(
        cursor == 0
            && sequence_state(journal, PENDING_PAGE_END)? == 0
            && sequence_state(journal, "raw_uploaded_sequence")? == 0
            && journal.get_state("raw_export_manifest")?.is_none(),
        "unmigrated raw journal: finish the v2 migration with the previous release"
    );
    journal.set_state(CUTOVER, "0")?;
    Ok(0)
}

/// Caller holds the maintenance lock.
pub fn export_page(journal: &Journal, outbox: &Path) -> Result<usize> {
    export_through(journal, outbox, journal.latest_sequence()?)
}

/// Call with the same high-water mark throughout a maintenance pass. Captures
/// that arrive during compression belong to the next pass.
pub fn export_through(journal: &Journal, outbox: &Path, through: i64) -> Result<usize> {
    let cursor = ensure_bundle_writer(journal)?;
    let pending_end = sequence_state(journal, PENDING_PAGE_END)?;
    let frozen = pending_end > cursor;
    if through <= cursor && !frozen {
        return Ok(0);
    }
    let mut rows = journal.captures_after(cursor, 1024)?;
    let end = if frozen { pending_end } else { through };
    rows.retain(|(seq, _)| *seq <= end);
    let first = rows.first().context("missing unexported raw rows")?.0;
    let last = rows.last().context("empty raw export page")?.0;
    ensure!(
        !frozen || last == pending_end,
        "pending raw export endpoint {pending_end} is missing from journal"
    );
    ensure!(
        cursor.checked_add(1) == Some(first) && last - cursor == i64::try_from(rows.len())?,
        "raw sequence gap after {cursor}"
    );
    if !frozen {
        journal.set_state(PENDING_PAGE_END, &last.to_string())?;
    }
    let manifest = bundle::build(journal, outbox, rows, bundle::TARGET_BYTES)?;
    let bytes = serde_json::to_vec(&manifest)?;
    let compressed = zstd::stream::encode_all(bytes.as_slice(), 3)?;
    let key = manifest.key(&sha256(&compressed));
    durable_write(&outbox.join(&key), &compressed)?;
    let tx = journal.connection().unchecked_transaction()?;
    journal.set_state("raw_export_manifest", &key)?;
    journal.set_state(EXPORT_CURSOR, &last.to_string())?;
    tx.commit()?;
    Ok(manifest.captures.len())
}

fn compress_block(journal: &Journal, captures: &[&Capture]) -> Result<(usize, Vec<u8>)> {
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 9)?;
    let mut plain_size = 0_usize;
    let mut seen = BTreeMap::new();
    for capture in captures {
        let hash = capture
            .payload_sha256
            .as_deref()
            .context("payload reference missing")?;
        let length = capture.payload_length.context("payload length missing")?;
        // The immutable, content-addressed spool holds one body per hash.
        // Emit each body once. Every observation still has its own manifest row.
        if let Some(previous) = seen.insert(hash, length) {
            ensure!(
                previous == length,
                "inconsistent length for repeated raw payload"
            );
            continue;
        }
        plain_size = plain_size
            .checked_add(40)
            .and_then(|size| size.checked_add(usize::try_from(length).ok()?))
            .filter(|size| *size <= MAX_BLOCK)
            .context("raw block exceeds safety bound")?;
        encoder.write_all(&hex::decode(hash)?)?;
        encoder.write_all(&length.to_le_bytes())?;
        journal.stream_payload(hash, length, &mut encoder)?;
    }
    Ok((plain_size, encoder.finish()?))
}

fn sequence_state(journal: &Journal, key: &str) -> Result<i64> {
    let value = journal
        .get_state(key)?
        .map(|value| value.parse())
        .transpose()
        .with_context(|| format!("invalid journal sequence state {key}"))?
        .unwrap_or(0);
    ensure!(value >= 0, "negative journal sequence state {key}");
    Ok(value)
}

/// Decodes a raw block and verifies each body hash. Never trusts embedded lengths.
pub fn decode(bytes: &[u8]) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut result = BTreeMap::new();
    visit_blocks(bytes, |hash, body| {
        if let Some(previous) = result.insert(hash.to_owned(), body.to_vec()) {
            ensure!(previous == body, "hash collision");
        }
        Ok(())
    })?;
    Ok(result)
}

/// Verifies each record and visits its body while retaining at most one decompressed block.
pub(crate) fn visit_blocks(
    mut reader: impl Read,
    mut visit: impl FnMut(&str, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut header = [0; 24];
    while reader.read(&mut header[..1])? != 0 {
        reader.read_exact(&mut header[1..])?;
        ensure!(&header[..8] == MAGIC, "invalid raw format");
        let plain_size = u64::from_le_bytes(header[8..16].try_into()?);
        let compressed_size = u64::from_le_bytes(header[16..24].try_into()?);
        ensure!(
            plain_size <= MAX_BLOCK as u64
                && compressed_size <= zstd::zstd_safe::compress_bound(MAX_BLOCK) as u64,
            "invalid raw block lengths"
        );
        let mut decoded = Vec::new();
        let mut decoder = zstd::stream::read::Decoder::new(reader.by_ref().take(compressed_size))?;
        decoder.window_log_max(27)?;
        decoder
            .by_ref()
            .take(plain_size + 1)
            .read_to_end(&mut decoded)?;
        let compressed = decoder.finish();
        ensure!(
            decoded.len() as u64 == plain_size
                && compressed.buffer().is_empty()
                && compressed.get_ref().limit() == 0,
            "raw block length mismatch"
        );
        let mut remaining = decoded.as_slice();
        while !remaining.is_empty() {
            ensure!(remaining.len() >= 40, "truncated record");
            let hash = hex::encode(&remaining[..32]);
            let length = usize::try_from(u64::from_le_bytes(remaining[32..40].try_into()?))?;
            remaining = &remaining[40..];
            ensure!(length <= remaining.len(), "truncated body");
            let body = &remaining[..length];
            ensure!(sha256(body) == hash, "raw payload checksum mismatch");
            visit(&hash, body)?;
            remaining = &remaining[length..];
        }
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct ManifestRange {
    pub key: String,
    pub version: u32,
    pub first: i64,
    pub last: i64,
    pub digest: String,
}

impl ManifestRange {
    pub(crate) fn parse(key: String) -> Result<Self> {
        let bad = || format!("invalid raw manifest key {key}");
        let (prefix, filename) = key.rsplit_once('/').with_context(bad)?;
        let version = match prefix {
            "manifests/raw/v1" => 1,
            "manifests/raw/v2" => 2,
            _ => anyhow::bail!("{}", bad()),
        };
        let name = filename.strip_suffix(".json.zst").with_context(bad)?;
        let mut parts = name.split('-');
        let first = parts.next().with_context(bad)?.parse::<i64>()?;
        let last = parts.next().with_context(bad)?.parse::<i64>()?;
        let digest = parts.next().with_context(bad)?.to_owned();
        ensure!(
            first > 0
                && last >= first
                && digest.len() == 64
                && digest.bytes().all(|b| b.is_ascii_hexdigit())
                && key == format!("{prefix}/{first:020}-{last:020}-{digest}.json.zst"),
            "{}",
            bad()
        );
        Ok(Self {
            version,
            key,
            first,
            last,
            digest,
        })
    }
}

pub fn list_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut result = Vec::new();
    if !root.exists() {
        return Ok(result);
    }
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') || name.to_string_lossy().ends_with(".tmp") {
            continue;
        }
        if entry.file_type()?.is_dir() {
            result.extend(list_files(&entry.path())?);
        } else if entry.file_type()?.is_file() {
            result.push(entry.path());
        }
    }
    result.sort();
    Ok(result)
}

// Historical reader fixtures need the old single-feed key and no index.
// Reuse the current encoder so no legacy encoder ships or needs maintaining.
#[cfg(test)]
pub(crate) fn historical_fixture(journal: &Journal, outbox: &Path) -> Result<()> {
    let rows = journal.captures_after(sequence_state(journal, EXPORT_CURSOR)?, 1024)?;
    let tmp = tempfile::tempdir()?;
    let mut page = bundle::build(journal, tmp.path(), rows, bundle::TARGET_BYTES)?;
    page.schema_version = 1;
    page.sequences.clear();
    for file in &mut page.files {
        let feed = &file.blocks[0].feed_id;
        assert!(file.blocks.iter().all(|block| block.feed_id == *feed));
        let mut parts = file.path.split('/');
        let prefix = parts.next().unwrap();
        let date = parts.nth(1).unwrap();
        let key = format!("{prefix}/v1/feed={feed}/{date}/{}.gtfr.zst", file.sha256);
        durable_write(&outbox.join(&key), &fs::read(tmp.path().join(&file.path))?)?;
        file.path = key;
        file.blocks.clear();
    }
    let bytes = zstd::stream::encode_all(serde_json::to_vec(&page)?.as_slice(), 3)?;
    let key = page.key(&sha256(&bytes));
    durable_write(&outbox.join(&key), &bytes)?;
    journal.set_state("raw_export_manifest", &key)?;
    journal.set_state(EXPORT_CURSOR, &page.last_sequence.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn immutable_files_reject_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new/nested/object");
        durable_write(&path, b"first").unwrap();
        durable_write(&path, b"first").unwrap();
        assert!(durable_write(&path, b"second").is_err());
        assert_eq!(fs::read(path).unwrap(), b"first");
    }
    #[test]
    fn raw_rejects_untrusted_lengths() {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&u64::MAX.to_le_bytes());
        bytes.extend_from_slice(&0_u64.to_le_bytes());
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn interrupted_export_replays_the_same_manifest_after_new_captures_arrive() {
        let dir = tempfile::tempdir().unwrap();
        let outbox = dir.path().join("outbox");
        let manifest_dir = outbox.join("manifests/raw/v2");
        let mut journal = Journal::open(dir.path()).unwrap();
        let mut capture = skipped_capture();
        journal.commit(&capture, None).unwrap();
        assert_eq!(export_page(&journal, &outbox).unwrap(), 1);
        let first_page = list_files(&manifest_dir).unwrap();
        assert_eq!(first_page.len(), 1);

        // Model a crash after manifest publication but before cursor advance.
        journal.set_state(EXPORT_CURSOR, "0").unwrap();
        capture.attempt_id = "second".to_owned();
        capture.scheduled_at += 30_000;
        journal.commit(&capture, None).unwrap();

        assert_eq!(export_page(&journal, &outbox).unwrap(), 1);
        assert_eq!(list_files(&manifest_dir).unwrap(), first_page);
        assert_eq!(export_page(&journal, &outbox).unwrap(), 1);
        let manifests: Vec<RawManifest> = list_files(&manifest_dir)
            .unwrap()
            .into_iter()
            .map(|path| {
                let data = zstd::stream::decode_all(fs::File::open(path).unwrap()).unwrap();
                serde_json::from_slice(&data).unwrap()
            })
            .collect();
        assert_eq!(
            manifests
                .iter()
                .map(|manifest| (manifest.first_sequence, manifest.last_sequence))
                .collect::<Vec<_>>(),
            [(1, 1), (2, 2)]
        );
    }

    #[test]
    fn streamed_raw_block_matches_the_original_content_addressed_frame() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut journal = Journal::open(dir.path())?;
        let mut captures = Vec::new();
        let mut plain = Vec::new();
        // Cross multiple Zstd compression blocks and repeat a body within the frame.
        for (index, size) in [141_031_usize, 3, 141_031, 812_929].into_iter().enumerate() {
            let body: Vec<_> = (0..size).map(|i| (i ^ (i >> 11)) as u8).collect();
            let hash = sha256(&body);
            let mut capture = skipped_capture();
            capture.attempt_id = index.to_string();
            capture.scheduled_at += 30_000 * index as i64;
            capture.payload_sha256 = Some(hash.clone());
            capture.payload_length = Some(size as u64);
            journal.commit(&capture, Some(&body))?;
            if index != 2 {
                plain.extend_from_slice(&hex::decode(hash)?);
                plain.extend_from_slice(&(size as u64).to_le_bytes());
                plain.extend_from_slice(&body);
            }
            captures.push(capture);
        }
        let (size, encoded) = compress_block(&journal, &captures.iter().collect::<Vec<_>>())?;
        assert_eq!(size, plain.len());
        assert_eq!(encoded, zstd::stream::encode_all(plain.as_slice(), 9)?);

        Ok(())
    }

    #[test]
    fn corrupted_spool_cannot_advance_a_frozen_v2_page() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        let mut capture = skipped_capture();
        let body = b"original";
        let hash = sha256(body);
        capture.payload_sha256 = Some(hash.clone());
        capture.payload_length = Some(body.len() as u64);
        journal.commit(&capture, Some(body))?;
        let file = dir
            .path()
            .join("payloads")
            .join(&hash[..2])
            .join(format!("{hash}.zst"));
        let original = fs::read(&file)?;
        for invalid in [&b"replaced"[..], b"short", b"too long!"] {
            fs::write(&file, zstd::stream::encode_all(invalid, 3)?)?;
            assert!(export_page(&journal, &outbox).is_err());
            assert_eq!(bundle_boundary(&journal)?, Some(0));
            assert_eq!(sequence_state(&journal, EXPORT_CURSOR)?, 0);
            assert_eq!(sequence_state(&journal, PENDING_PAGE_END)?, 1);
            assert!(list_files(&outbox.join("manifests"))?.is_empty());
        }
        fs::write(file, original)?;
        assert_eq!(export_page(&journal, &outbox)?, 1);
        assert_eq!(export_page(&journal, &outbox)?, 0);
        assert_eq!(list_files(&outbox.join("manifests/raw/v2"))?.len(), 1);
        Ok(())
    }

    #[test]
    fn small_raw_block_keeps_its_original_compressed_hash() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut journal = Journal::open(dir.path())?;
        // Two valid feeds containing an unknown field and two repeat observations.
        let mut small = Vec::new();
        for (i, body) in [
            b"\x0a\x05\x0a\x032.0\xa2\x06\x00".as_slice(),
            b"\x0a\x05\x0a\x032.0\xa2\x06\x01\x0d",
        ]
        .into_iter()
        .enumerate()
        {
            let mut capture = skipped_capture();
            capture.attempt_id = format!("small-{i}");
            capture.payload_sha256 = Some(sha256(body));
            capture.payload_length = Some(body.len() as u64);
            journal.commit(&capture, Some(body))?;
            small.push(capture);
        }
        let (size, encoded) =
            compress_block(&journal, &[&small[0], &small[1], &small[0], &small[0]])?;
        assert_eq!(size, 101);
        assert_eq!(
            sha256(&encoded),
            "51e738dfc2819d33368dd23aff098db9d876b8f9b8557750c525ddf3c80587e6"
        );
        Ok(())
    }

    #[test]
    fn raw_export_round_trips_every_observation_and_separates_quarantine() -> Result<()> {
        let initial = b"\x0a\x07\x0a\x032.0\x18\x01";
        let changed = b"\x0a\x07\x0a\x032.0\x18\x02";
        let later = b"\x0a\x07\x0a\x032.0\x18\x03\x80\x08\x01";
        let malformed = b"\x0a\x07\x0a";
        let observations: [(&[u8], &str); 6] = [
            (initial, "success"),
            (initial, "unchanged"),
            (changed, "success"),
            (changed, "success"),
            (later, "success"),
            (malformed, "failed"),
        ];
        let dir = tempfile::tempdir()?;
        let outbox = dir.path().join("outbox");
        let mut journal = Journal::open(dir.path())?;
        for (index, (body, outcome)) in observations.iter().copied().enumerate() {
            let mut capture = skipped_capture();
            capture.attempt_id = index.to_string();
            capture.scheduled_at += 30_000 * index as i64;
            capture.started_at = Some(capture.scheduled_at);
            capture.completed_at = capture.scheduled_at + 1;
            capture.outcome = outcome.to_owned();
            capture.http_status = Some(if outcome == "unchanged" { 304 } else { 200 });
            capture.error_category = (outcome == "failed").then(|| "invalid_protobuf".to_owned());
            capture.validation_status = if outcome == "failed" {
                "invalid"
            } else {
                "valid"
            }
            .to_owned();
            capture.payload_length = Some(body.len() as u64);
            capture.payload_sha256 = Some(sha256(body));
            journal.commit(&capture, (outcome != "unchanged").then_some(body))?;
        }

        assert_eq!(export_page(&journal, &outbox)?, observations.len());
        let manifests = list_files(&outbox.join("manifests/raw/v2"))?;
        assert_eq!(manifests.len(), 1);
        let manifest: RawManifest =
            serde_json::from_slice(&zstd::stream::decode_all(fs::File::open(&manifests[0])?)?)?;
        assert_eq!(manifest.captures.len(), observations.len());
        assert_eq!(manifest.files.len(), 2);
        let mut restored = BTreeMap::new();
        for artifact in &manifest.files {
            assert!(artifact.path.ends_with(".gtfr.zst"));
            let bytes = fs::read(outbox.join(&artifact.path))?;
            assert_eq!(sha256(&bytes), artifact.sha256);
            assert_eq!(bytes.len() as u64, artifact.bytes);
            for (hash, body) in decode(&bytes)? {
                assert!(restored.insert(hash, (&artifact.path, body)).is_none());
            }
        }
        assert_eq!(restored.len(), 4);
        for (index, ((expected_body, outcome), capture)) in
            observations.iter().zip(&manifest.captures).enumerate()
        {
            assert_eq!(capture.attempt_id, index.to_string());
            assert_eq!(&capture.outcome, outcome);
            let hash = capture
                .payload_sha256
                .as_deref()
                .context("capture hash missing")?;
            let (path, body) = restored
                .get(hash)
                .context("capture payload missing from packs")?;
            assert_eq!(body.as_slice(), *expected_body);
            if *outcome == "failed" {
                assert!(!capture.is_valid());
                assert!(path.starts_with("quarantine/"));
            } else {
                assert!(capture.is_valid());
                assert!(path.starts_with("raw/"));
            }
        }
        Ok(())
    }

    #[test]
    fn missing_boundary_never_relabels_an_existing_or_frozen_page() -> Result<()> {
        for key in [PENDING_PAGE_END, EXPORT_CURSOR, "raw_uploaded_sequence"] {
            let dir = tempfile::tempdir()?;
            let mut journal = Journal::open(dir.path())?;
            journal.commit(&skipped_capture(), None)?;
            journal.set_state(key, "1")?;
            assert!(ensure_bundle_writer(&journal).is_err());
            assert_eq!(bundle_boundary(&journal)?, None);
            assert!(!dir.path().join("outbox").exists());
        }
        Ok(())
    }

    #[test]
    fn split_bundles_reject_incomplete_membership_and_damaged_frames() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut journal = Journal::open(dir.path())?;
        let outbox = dir.path().join("outbox");
        for n in 0..9 {
            let body = [n; 8];
            let mut row = skipped_capture();
            row.attempt_id = n.to_string();
            row.payload_length = Some(8);
            row.payload_sha256 = Some(sha256(&body));
            journal.commit(&row, Some(&body))?;
        }
        let mut page = bundle::build(&journal, &outbox, journal.captures_after(0, 10)?, 1)?;
        assert_eq!(page.files.len(), 3);
        let block = &page.files[0].blocks[0];
        let mut bytes = fs::read(outbox.join(&page.files[0].path))?;
        block.checked_frame(&bytes)?;
        bytes[24] ^= 1;
        assert!(block.checked_frame(&bytes).is_err());
        page.files[0].blocks[0].offset += 1;
        assert!(page.validate_layout().is_err());
        page.files[0].blocks[0].offset -= 1;
        page.sequences[1] = 1;
        assert!(page.validate_layout().is_err());
        page.sequences[1] = 2;
        page.files.pop();
        assert!(page.validate_layout().is_err());
        Ok(())
    }

    fn skipped_capture() -> Capture {
        Capture {
            attempt_id: "first".to_owned(),
            agency_id: "synthetic".to_owned(),
            feed_id: "synthetic-vehicles".to_owned(),
            config_version: "test".to_owned(),
            scheduled_at: 1_000,
            started_at: None,
            completed_at: 32_000,
            outcome: "skipped".to_owned(),
            http_status: None,
            error_category: Some("offline".to_owned()),
            validation_status: "not_attempted".to_owned(),
            feed_timestamp: None,
            gtfs_rt_version: None,
            incrementality: None,
            etag: None,
            last_modified: None,
            content_type: None,
            content_encoding: None,
            payload_length: None,
            payload_sha256: None,
            entity_count: None,
            collector_version: "test".to_owned(),
            schema_version: 1,
        }
    }
}
