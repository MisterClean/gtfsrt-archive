use anyhow::{Context, Result};
use protobuf::{CodedInputStream, Message, MessageField, UnknownFields, rt};
use serde::{Deserialize, Serialize};

use crate::proto::gtfs_realtime::{FeedEntity, FeedHeader};

pub const SCHEMA_VERSION: u32 = 1;

/// One scheduled observation. All times are UTC Unix milliseconds unless named otherwise.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Capture {
    pub attempt_id: String,
    pub agency_id: String,
    pub feed_id: String,
    pub config_version: String,
    pub scheduled_at: i64,
    pub started_at: Option<i64>,
    pub completed_at: i64,
    pub outcome: String,
    pub http_status: Option<u16>,
    pub error_category: Option<String>,
    pub validation_status: String,
    pub feed_timestamp: Option<u64>,
    pub gtfs_rt_version: Option<String>,
    pub incrementality: Option<i32>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub payload_length: Option<u64>,
    pub payload_sha256: Option<String>,
    pub entity_count: Option<u64>,
    pub collector_version: String,
    pub schema_version: u32,
}

impl Capture {
    pub fn is_valid(&self) -> bool {
        self.validation_status == "valid"
    }
}

pub fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

/// Validate a feed using the same decoding rules as the generated FeedMessage parser.
/// Entities are visited in wire order and dropped individually. A later field can
/// invalidate the feed, so callers only commit visitor results on success.
pub(crate) fn inspect_feed(
    bytes: &[u8],
    mut visit: impl FnMut(&FeedEntity),
) -> Result<(FeedHeader, u64)> {
    let mut input = CodedInputStream::from_bytes(bytes);
    let mut header = MessageField::<FeedHeader>::none();
    let mut count = 0;
    while let Some(tag) = input.read_raw_tag_or_eof()? {
        match tag {
            10 => rt::read_singular_message_into_field(&mut input, &mut header)?,
            18 => {
                visit(&input.read_message()?);
                count += 1;
            }
            tag => rt::read_unknown_or_skip_group(tag, &mut input, &mut UnknownFields::new())?,
        }
    }
    input.check_eof()?;
    let header = header
        .into_option()
        .context("feed missing required header")?;
    header.check_initialized()?;
    Ok((header, count))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_summary_matches_generated_parser_for_reordered_and_malformed_feeds() {
        use crate::proto::gtfs_realtime::FeedMessage;

        let header = b"\x0a\x07\x0a\x032.0\x18\x07".as_slice();
        let other_header = b"\x0a\x07\x0a\x033.0\x10\x00";
        let vehicle = b"\x12\x07\x0a\x01v\x22\x02\x28\x00";
        let unknown = b"\xa3\x06\x08\x01\xa4\x06\xa2\x06\x03xyz";
        let inputs = [
            [vehicle.as_slice(), unknown, header, other_header, vehicle].concat(),
            [b"\x0a\x00", header].concat(),
            [header, b"\x0a\x00"].concat(),
            [header, b"\x12\x05\x0a\x01v\x1a\x00"].concat(),
            [header, b"\xa3\x06\x08\x01"].concat(),
            [header, b"\x00"].concat(),
        ];
        for input in &inputs {
            for end in 0..=input.len() {
                let bytes = &input[..end];
                let parsed = FeedMessage::parse_from_bytes(bytes);
                let summary = inspect_feed(bytes, |_| {});
                assert_eq!(parsed.is_ok(), summary.is_ok(), "wire bytes {bytes:?}");
                if let (Ok(parsed), Ok((header, count))) = (parsed, summary) {
                    assert_eq!(parsed.header.as_ref().unwrap(), &header);
                    assert_eq!(parsed.entity.len() as u64, count);
                }
            }
        }
    }
}
