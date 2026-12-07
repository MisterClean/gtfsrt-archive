use super::{
    Body, HeaderValue, MAX_PUBLIC_OBJECT_BYTES, ObjectPath, ObjectStoreExt, Response,
    SCHEDULE_TABLES, StatusCode, day_partition, feed_partition, header, hex_digest, identifier,
    object_response, parse_range, read_error, read_object,
};
use crate::compat::{CompatManifest, REDUCED_TRIP_UPDATE_TABLES, base64url};
use crate::config::FeedKind;
use anyhow::{Context, Result, ensure};
use axum::response::IntoResponse;
use object_store::ObjectStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, fs, path::Path};

const ROOT: &str = "compat/v1";
const MAX_JSON: u64 = 8 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Agency {
    id: String,
    provider: String,
    terms: Option<String>,
    schedule_url: Option<String>,
    feeds: Vec<Feed>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Feed {
    id: String,
    kind: FeedKind,
    url: String,
    #[serde(default)]
    additional_tables: Vec<String>,
    system_id: Option<String>,
    system_name: Option<String>,
}

impl Feed {
    fn table(&self) -> &'static str {
        match self.kind {
            FeedKind::VehiclePositions => "vehicle_positions",
            FeedKind::TripUpdates => "trip_updates",
            FeedKind::Alerts => "service_alerts",
        }
    }

    fn tables(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.table()).chain(self.additional_tables.iter().map(String::as_str))
    }

    fn partition(&self) -> String {
        format!("base64url={}", base64url(&self.url))
    }
}

pub(super) struct PublicArchive {
    agencies: HashMap<String, Agency>,
    feeds: HashMap<String, Vec<String>>,
    schedules: HashMap<String, String>,
}

enum PublicObject<'a> {
    Inventory,
    Schedules,
    Commit(&'a Agency),
    ScheduleReceipt(&'a str),
    Parquet,
}

impl PublicArchive {
    pub(super) fn load(path: &Path) -> Result<Self> {
        let data = fs::read(path).context("read public archive publication policy")?;
        Self::parse(&data)
    }

    fn parse(data: &[u8]) -> Result<Self> {
        let mut agencies = HashMap::new();
        let mut feeds = HashMap::new();
        let mut schedules = HashMap::new();
        for agency in
            serde_json::from_slice::<Vec<Agency>>(data).context("parse public archive policy")?
        {
            ensure!(
                identifier(&agency.id, 128)
                    && !agency.provider.trim().is_empty()
                    && (!agency.feeds.is_empty() || agency.schedule_url.is_some()),
                "invalid public agency policy"
            );
            if let Some(terms) = &agency.terms {
                validate_public_url(terms)?;
            }
            if let Some(url) = &agency.schedule_url {
                validate_public_source_url(url)?;
                schedules.insert(format!("base64url={}", base64url(url)), url.clone());
            }
            for feed in &agency.feeds {
                validate_public_feed_url(&agency.id, feed)?;
                ensure!(identifier(&feed.id, 128), "invalid public feed ID");
                ensure!(
                    match (&feed.system_id, &feed.system_name) {
                        (None, None) => true,
                        (Some(id), Some(name)) =>
                            identifier(id, 128)
                                && !name.trim().is_empty()
                                && name.len() <= 128
                                && !name.chars().any(char::is_control),
                        _ => false,
                    },
                    "invalid public feed system"
                );
                // Trip update feeds may also publish trip modifications, shapes
                // and the reduced trip update tables, each listed explicitly.
                ensure!(
                    feed.additional_tables.iter().all(|table| {
                        feed.kind == FeedKind::TripUpdates
                            && (matches!(table.as_str(), "trip_modifications" | "shapes")
                                || REDUCED_TRIP_UPDATE_TABLES.contains(&table.as_str()))
                    }),
                    "unsupported additional public table"
                );
                let lists =
                    |table: &&str| feed.additional_tables.iter().any(|listed| listed == table);
                ensure!(
                    REDUCED_TRIP_UPDATE_TABLES.iter().all(lists)
                        || !REDUCED_TRIP_UPDATE_TABLES.iter().any(lists),
                    "reduced trip update tables are published together"
                );
                let tables = feed.tables().map(str::to_owned).collect();
                ensure!(
                    feeds.insert(feed.partition(), tables).is_none(),
                    "duplicate public feed route"
                );
            }
            ensure!(
                agencies.insert(agency.id.clone(), agency).is_none(),
                "duplicate public agency"
            );
        }
        ensure!(!agencies.is_empty(), "empty public archive policy");
        Ok(Self {
            agencies,
            feeds,
            schedules,
        })
    }

    fn object<'a>(&'a self, key: &str) -> Option<PublicObject<'a>> {
        if key.len() > 2300 {
            return None;
        }
        let parts: Vec<_> = key.strip_prefix("compat/v1/")?.split('/').collect();
        match parts.as_slice() {
            ["inventory.json"] => Some(PublicObject::Inventory),
            ["schedules.json"] => Some(PublicObject::Schedules),
            ["commits", agency, date, "manifest.json"] if day_partition(date) => self
                .agencies
                .get(agency.strip_prefix("agency=")?)
                .filter(|agency| !agency.feeds.is_empty())
                .map(PublicObject::Commit),
            ["generations", generation, table, date, feed, "data.parquet"]
                if hex_digest(generation)
                    && day_partition(date)
                    && feed_partition(feed)
                    && self
                        .feeds
                        .get(*feed)
                        .is_some_and(|tables| tables.iter().any(|allowed| allowed == table)) =>
            {
                Some(PublicObject::Parquet)
            }
            ["schedules", feed, digest, "metadata.json"]
                if digest
                    .strip_prefix("_feed_digest=v1:")
                    .is_some_and(hex_digest) =>
            {
                self.schedules
                    .get(*feed)
                    .map(|url| PublicObject::ScheduleReceipt(url))
            }
            ["schedules", feed, digest, table]
                if self.schedules.contains_key(*feed)
                    && digest
                        .strip_prefix("_feed_digest=v1:")
                        .is_some_and(hex_digest)
                    && table
                        .strip_suffix(".parquet")
                        .is_some_and(|table| SCHEDULE_TABLES.contains(&table)) =>
            {
                Some(PublicObject::Parquet)
            }
            _ => None,
        }
    }

    pub(super) async fn response(
        &self,
        store: &dyn ObjectStore,
        path: &str,
        head: bool,
        range: Option<&HeaderValue>,
    ) -> Response {
        let Some(path) = path.strip_prefix('/') else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let (Some(object), Ok(key)) = (self.object(path), ObjectPath::parse(path)) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let mut response = match object {
            PublicObject::Parquet => {
                read_object(store, &key, head, range, Some(MAX_PUBLIC_OBJECT_BYTES)).await
            }
            metadata => {
                let data = match store.get(&key).await {
                    Ok(data) if data.meta.size <= MAX_JSON => data,
                    Ok(_) => return StatusCode::BAD_GATEWAY.into_response(),
                    Err(error) => return read_error(error),
                };
                let bytes = match data.bytes().await {
                    Ok(bytes) if bytes.len() as u64 <= MAX_JSON => bytes,
                    Ok(_) => return StatusCode::BAD_GATEWAY.into_response(),
                    Err(error) => return read_error(error),
                };
                let uri_key = key.as_ref();
                match self.metadata(metadata, uri_key, &bytes) {
                    Ok(bytes) => json_response(&key, bytes, head, range),
                    Err(error) => {
                        tracing::warn!(%error, "invalid public archive metadata");
                        StatusCode::BAD_GATEWAY.into_response()
                    }
                }
            }
        };
        if response.status().is_success() {
            let cache = if path.ends_with(".parquet") {
                "public, max-age=600, s-maxage=3600, no-transform"
            } else {
                "public, max-age=60, s-maxage=300, no-transform"
            };
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
        }
        response
    }

    fn metadata(&self, object: PublicObject<'_>, key: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        let value = match object {
            PublicObject::Inventory => {
                let inventory: Vec<Value> = serde_json::from_slice(bytes)?;
                Value::Array(
                    inventory
                        .iter()
                        .filter_map(|row| self.inventory_row(row))
                        .collect(),
                )
            }
            PublicObject::Schedules => {
                let catalog: Vec<Value> = serde_json::from_slice(bytes)?;
                Value::Array(catalog.iter().filter_map(|row| {
                    let encoded = row["base64url"].as_str()?;
                    let url = self.schedules.get(&format!("base64url={encoded}"))?;
                    if row["schedule_url"].as_str()? != url {
                        return None;
                    }
                    let versions: Vec<_> = row["versions"].as_array()?.iter().filter_map(|version| {
                        if !version["_feed_digest"].as_str()?.strip_prefix("v1:").is_some_and(hex_digest) {
                            return None;
                        }
                        Some(project(version, &["_feed_digest", "date_retrieved", "feed_start_date", "feed_end_date"]))
                    }).collect();
                    Some(json!({"schedule_url": url, "base64url": encoded, "versions": versions}))
                }).collect())
            }
            PublicObject::Commit(agency) => public_manifest(agency, key, bytes)?,
            PublicObject::ScheduleReceipt(url) => public_schedule_receipt(url, key, bytes)?,
            PublicObject::Parquet => anyhow::bail!("unexpected Parquet metadata"),
        };
        Ok(serde_json::to_vec(&value)?)
    }

    fn inventory_row(&self, row: &Value) -> Option<Value> {
        let agency = self.agencies.get(row["agency_id"].as_str()?)?;
        let feed = agency.feeds.iter().find(|feed| {
            row["url"].as_str() == Some(feed.url.as_str())
                && row["feed_type"].as_str() == Some(feed.table())
                && row["base64url"].as_str() == Some(base64url(&feed.url).as_str())
        })?;
        let mut row = project(
            row,
            &[
                "agency_id",
                "agency_name",
                "base64url",
                "date_min",
                "date_max",
                "system_id",
                "system_name",
                "total_bytes",
                "total_records",
            ],
        );
        row["url"] = json!(feed.url);
        row["feed_type"] = json!(feed.table());
        row["provider"] = json!(agency.provider);
        if let Some(terms) = &agency.terms {
            row["terms"] = json!(terms);
        }
        if let (Some(id), Some(name)) = (&feed.system_id, &feed.system_name) {
            row["system_id"] = json!(id);
            row["system_name"] = json!(name);
        }
        row["schedule_url"] = json!(agency.schedule_url);
        Some(row)
    }
}

// Forward only the immutable table receipts the mirror needs to verify its copies.
fn public_schedule_receipt(url: &str, key: &str, bytes: &[u8]) -> Result<Value> {
    let receipt: Value = serde_json::from_slice(bytes)?;
    let (prefix, _) = key
        .rsplit_once('/')
        .context("invalid schedule receipt key")?;
    let digest = prefix
        .rsplit_once("_feed_digest=")
        .context("missing schedule digest")?
        .1;
    ensure!(
        receipt["schema_version"].as_u64() == Some(1)
            && receipt["schedule_url"].as_str() == Some(url)
            && receipt["_feed_digest"].as_str() == Some(digest),
        "schedule receipt does not match the requested version"
    );
    let mut seen = std::collections::HashSet::new();
    let mut tables = Vec::new();
    for file in receipt["tables"]
        .as_array()
        .context("missing schedule tables")?
    {
        let path = file["key"].as_str().context("missing schedule table key")?;
        let table = path
            .strip_prefix(prefix)
            .and_then(|path| path.strip_prefix('/'))
            .and_then(|path| path.strip_suffix(".parquet"))
            .context("invalid schedule table path")?;
        ensure!(
            SCHEDULE_TABLES.contains(&table)
                && seen.insert(table)
                && file["sha256"].as_str().is_some_and(hex_digest)
                && file["bytes"]
                    .as_u64()
                    .is_some_and(|size| (1..=MAX_PUBLIC_OBJECT_BYTES).contains(&size)),
            "invalid schedule table receipt"
        );
        tables.push(project(file, &["key", "sha256", "bytes"]));
    }
    ensure!(
        ["agency", "routes", "stops", "trips", "stop_times"]
            .into_iter()
            .all(|table| seen.contains(table))
            && (seen.contains("calendar") || seen.contains("calendar_dates")),
        "incomplete schedule receipt"
    );
    Ok(json!({"schema_version": 1, "_feed_digest": digest, "tables": tables}))
}

fn validate_public_url(value: &str) -> Result<()> {
    let url = reqwest::Url::parse(value).context("invalid public archive URL")?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && value.len() <= 1500,
        "public archive URLs must be credential-free HTTPS URLs"
    );
    Ok(())
}

// These source URLs are public identifiers in catalog metadata; the gateway
// never fetches them. Permit only the exact legacy/query-bearing identifiers
// already used by the collector, so API keys cannot leak through a query.
fn validate_public_feed_url(agency: &str, feed: &Feed) -> Result<()> {
    let label = match agency {
        "akron-metro" => Some("AkronMETRO"),
        "camtran" => Some("CAMTRAN"),
        "cata-sc" => Some("CATA-SC"),
        "gopasco" => Some("GoPasco"),
        "indygo" => Some("IndyGo"),
        "kmetro" => Some("KMetro"),
        "lextran" => Some("LexTran"),
        "sportran" => Some("SporTran"),
        "the-wave" => Some("TheWave"),
        "wcta-gb" => Some("WCTA-GB"),
        _ => None,
    };
    if let Some(label) = label {
        let feed_type = match feed.kind {
            FeedKind::VehiclePositions => "VehiclePositions",
            FeedKind::TripUpdates => "TripUpdates",
            FeedKind::Alerts => "Alerts",
        };
        if feed.url
            == format!(
                "https://gtfs-rt.myavail.cloud/GtfsProtoBuf?FeedLabel={label}&FeedType={feed_type}"
            )
        {
            return Ok(());
        }
    }
    if agency == "ripta" {
        let endpoint = match feed.kind {
            FeedKind::VehiclePositions => "vehiclepositions",
            FeedKind::TripUpdates => "tripupdates",
            FeedKind::Alerts => "servicealerts",
        };
        if feed.url == format!("http://realtime.ripta.com:81/api/{endpoint}?format=gtfs.proto") {
            return Ok(());
        }
    }
    validate_public_source_url(&feed.url)
}

fn validate_public_source_url(value: &str) -> Result<()> {
    validate_public_url(value)?;
    ensure!(
        reqwest::Url::parse(value)?.fragment().is_none(),
        "public source URL must not contain a fragment"
    );
    Ok(())
}

fn project(value: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .filter_map(|&field| {
                value
                    .get(field)
                    .map(|value| (field.to_string(), value.clone()))
            })
            .collect(),
    )
}

fn public_manifest(agency: &Agency, key: &str, bytes: &[u8]) -> Result<Value> {
    let manifest: CompatManifest = serde_json::from_slice(bytes)?;
    ensure!(
        manifest.schema_version == 1
            && manifest.agency == agency.id
            && key
                == format!(
                    "{ROOT}/commits/agency={}/date={}/manifest.json",
                    agency.id, manifest.date
                )
            && hex_digest(&manifest.generation),
        "invalid public archive commit"
    );
    let files: Vec<_> = manifest
        .files
        .iter()
        .filter_map(|file| {
            let feed = agency.feeds.iter().find(|feed| {
                file.feed_id == feed.id && feed.tables().any(|table| file.table == table)
            })?;
            let partition = format!(
                "{}/date={}/{}/data.parquet",
                file.table,
                manifest.date,
                feed.partition()
            );
            let canonical = format!("{ROOT}/{partition}");
            let path = format!("{ROOT}/generations/{}/{partition}", manifest.generation);
            if file.date != manifest.date
                || file.canonical_key != canonical
                || file.path != path
                || !hex_digest(&file.sha256)
                || file.bytes > MAX_PUBLIC_OBJECT_BYTES
            {
                return None;
            }
            Some(json!({
                "table": file.table, "date": file.date, "path": path, "canonical_key": canonical,
                "bytes": file.bytes, "sha256": file.sha256, "rows": file.rows,
            }))
        })
        .collect();
    Ok(json!({
        "schema_version": 1, "agency": agency.id, "date": manifest.date,
        "generation": manifest.generation, "files": files,
    }))
}

fn json_response(
    key: &ObjectPath,
    bytes: Vec<u8>,
    head: bool,
    range: Option<&HeaderValue>,
) -> Response {
    let size = bytes.len() as u64;
    let range = match range {
        Some(value) => match parse_range(value, size) {
            Some(range) => Some(range),
            None => {
                return (
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    [(header::CONTENT_RANGE, format!("bytes */{size}"))],
                )
                    .into_response();
            }
        },
        None => None,
    };
    let body = if head {
        Body::empty()
    } else if let Some(range) = &range {
        Body::from(bytes[range.start as usize..range.end as usize].to_vec())
    } else {
        Body::from(bytes)
    };
    object_response(key, size, range, body)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod schedule_receipt_tests {
    use super::*;

    #[test]
    fn schedule_receipts_project_only_tables_bound_to_the_requested_version() {
        let digest = format!("v1:{}", "1".repeat(64));
        let url = "https://example.com/schedule.zip";
        let prefix = format!(
            "{ROOT}/schedules/base64url={}/_feed_digest={digest}",
            base64url(url)
        );
        let key = format!("{prefix}/metadata.json");
        let tables: Vec<_> = [
            "agency",
            "routes",
            "stops",
            "trips",
            "stop_times",
            "calendar",
        ]
        .into_iter()
        .map(|table| {
            json!({
                "key": format!("{prefix}/{table}.parquet"), "bytes": 15, "sha256": "2".repeat(64),
                "provenance": "internal"
            })
        })
        .collect();
        let mut source = json!({
            "schema_version": 1, "schedule_url": url, "_feed_digest": digest, "zip_sha256": "internal",
            "tables": tables
        });
        let public =
            public_schedule_receipt(url, &key, &serde_json::to_vec(&source).unwrap()).unwrap();
        assert_eq!(public["tables"].as_array().unwrap().len(), 6);
        assert!(public["zip_sha256"].is_null());
        assert!(public["tables"][0]["provenance"].is_null());
        source["tables"][0]["key"] = json!("compat/v1/private.parquet");
        assert!(public_schedule_receipt(url, &key, &serde_json::to_vec(&source).unwrap()).is_err());
    }
}
