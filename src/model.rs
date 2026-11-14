use serde::{Deserialize, Serialize};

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
