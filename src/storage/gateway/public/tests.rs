use super::*;
use crate::storage::{UploadDestination, gateway::router};
use axum::{
    Router,
    body::to_bytes,
    http::{Method, Request},
};
use object_store::memory::InMemory;
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "a-public-reader-test-token-of-required-size";
const INVENTORY: &str = "/public/compat/v1/inventory.json";
const URL: &str = "https://agency.example/positions";
const POLICY: &[u8] = br#"[{
    "id":"example","provider":"Example","terms":"https://agency.example/terms",
    "schedule_url":"https://agency.example/schedule.zip",
    "feeds":[{"id":"position","kind":"vehicle_positions","url":"https://agency.example/positions"}]
}]"#;

fn request(method: Method, uri: &str) -> axum::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
}

#[tokio::test]
async fn public_archive_filters_metadata_and_denies_unreviewed_paths() -> Result<()> {
    let archive = PublicArchive::parse(POLICY)?;
    let feed = base64url(URL);
    let generation = "a".repeat(64);
    let date = "2026-11-30";
    let file = format!(
        "compat/v1/generations/{generation}/vehicle_positions/date={date}/base64url={feed}/data.parquet"
    );
    let canonical =
        format!("compat/v1/vehicle_positions/date={date}/base64url={feed}/data.parquet");
    let commit = format!("compat/v1/commits/agency=example/date={date}/manifest.json");
    let store = InMemory::new();
    store.put(&ObjectPath::from("compat/v1/inventory.json"), serde_json::to_vec(&json!([
        {"agency_id":"example","url":URL,"base64url":feed,"feed_type":"vehicle_positions","private_field":"omit"},
        {"agency_id":"other","url":URL,"base64url":feed,"feed_type":"vehicle_positions"},
        {"agency_id":"example","url":"https://agency.example/legacy","base64url":feed,"feed_type":"vehicle_positions"},
    ]))?.into()).await?;
    store.put(&ObjectPath::parse(&commit)?, serde_json::to_vec(&json!({
        "schema_version":1,"agency":"example","date":date,"generation":generation,
        "last_sequence":99,"sources":[],"feeds":[],
        "files":[{"table":"vehicle_positions","date":date,"feed_id":"position","path":file,
            "key":"private","canonical_key":canonical,"bytes":10,"sha256":generation,"rows":1}],
    }))?.into()).await?;
    store
        .put(&ObjectPath::parse(&file)?, "0123456789".into())
        .await?;
    let app: Router = router(
        Arc::new(UploadDestination {
            store: Box::new(store),
            fingerprint: "fixture".into(),
        }),
        TOKEN,
        Some(archive),
    )?;

    let response = app
        .clone()
        .oneshot(Request::builder().uri(INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = app
        .clone()
        .oneshot(request(Method::GET, INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers()[header::CACHE_CONTROL]
            .to_str()?
            .starts_with("public,")
    );
    let rows: Vec<Value> = serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["provider"], "Example");
    assert!(rows[0].get("private_field").is_none());

    let response = app
        .clone()
        .oneshot(request(Method::GET, &format!("/public/{commit}")).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let manifest: Value = serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert!(manifest.get("last_sequence").is_none());
    assert!(manifest["files"][0].get("key").is_none());
    assert_eq!(manifest["files"][0]["path"], file);

    let public_file = format!("/public/{file}");
    for method in [Method::GET, Method::HEAD] {
        let response = app
            .clone()
            .oneshot(
                request(method.clone(), &public_file)
                    .header(header::RANGE, "bytes=1-3")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 1-3/10");
        let bytes = to_bytes(response.into_body(), 10).await?;
        if method == Method::HEAD {
            assert!(bytes.is_empty());
        } else {
            assert_eq!(bytes, "123");
        }
    }
    for path in [
        "/public/compat/v1/feeds.parquet".to_owned(),
        "/public/raw/test".to_owned(),
        format!("{public_file}?version=other"),
        format!(
            "/public/{}",
            commit.replace("agency=example", "agency=other")
        ),
        public_file.replace("vehicle_positions", "trip_updates"),
        public_file.replace(&feed, "private"),
        public_file.replace(&feed, "%2e%2e"),
    ] {
        let response = app
            .clone()
            .oneshot(request(Method::GET, &path).body(Body::empty())?)
            .await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
    let response = app
        .oneshot(request(Method::POST, INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    Ok(())
}

#[test]
fn published_policy_parses_and_rejects_credentials() -> Result<()> {
    PublicArchive::parse(include_bytes!("../../../../config/public-archive.json"))?;
    let secret =
        std::str::from_utf8(POLICY)?.replace(URL, "https://agency.example/positions?token=secret");
    assert!(PublicArchive::parse(secret.as_bytes()).is_err());
    Ok(())
}

#[test]
fn reduced_trip_update_tables_are_served_only_for_feeds_that_list_all_of_them() -> Result<()> {
    let url = "https://agency.example/trips";
    let policy = |tables: &str| {
        format!(
            r#"[{{"id":"example","provider":"Example","feeds":[
                {{"id":"trips","kind":"trip_updates","url":"{url}","additional_tables":[{tables}]}},
                {{"id":"position","kind":"vehicle_positions","url":"{URL}"}}]}}]"#
        )
    };
    let all = REDUCED_TRIP_UPDATE_TABLES
        .iter()
        .map(|table| format!("\"{table}\""))
        .collect::<Vec<_>>()
        .join(",");
    let archive = PublicArchive::parse(policy(&all).as_bytes())?;
    let path = |table: &str, feed: &str| {
        format!(
            "compat/v1/generations/{}/{table}/date=2026-12-09/base64url={feed}/data.parquet",
            "a".repeat(64)
        )
    };
    for table in REDUCED_TRIP_UPDATE_TABLES {
        assert!(
            archive.object(&path(table, &base64url(url))).is_some(),
            "{table}"
        );
        assert!(
            archive.object(&path(table, &base64url(URL))).is_none(),
            "{table}"
        );
    }
    assert!(
        archive
            .object(&path("trip_updates", &base64url(url)))
            .is_some()
    );
    assert!(
        archive
            .object(&path("trip_update_other", &base64url(url)))
            .is_none()
    );

    let plain = PublicArchive::parse(policy("").as_bytes())?;
    assert!(
        plain
            .object(&path(REDUCED_TRIP_UPDATE_TABLES[0], &base64url(url)))
            .is_none()
    );
    let partial = format!("\"{}\"", REDUCED_TRIP_UPDATE_TABLES[1]);
    assert!(PublicArchive::parse(policy(&partial).as_bytes()).is_err());
    Ok(())
}

#[test]
fn agencies_with_reduced_trip_updates_publish_the_reduced_tables() -> Result<()> {
    let config = crate::config::Config::from_toml(include_str!("../../../../config/feeds.toml"))?;
    let policy: Vec<Agency> =
        serde_json::from_slice(include_bytes!("../../../../config/public-archive.json"))?;
    for agency in &config.agencies {
        let flag = agency
            .features
            .reduced_trip_updates
            .or(config.features.reduced_trip_updates);
        let published = policy
            .iter()
            .find(|candidate| candidate.id == agency.id)
            .context("missing agency")?;
        for feed in published
            .feeds
            .iter()
            .filter(|feed| feed.kind == FeedKind::TripUpdates)
        {
            let listed = REDUCED_TRIP_UPDATE_TABLES
                .iter()
                .all(|table| feed.additional_tables.iter().any(|listed| listed == table));
            assert_eq!(
                listed,
                flag.is_some_and(|flag| flag.enabled),
                "{} must publish the reduced tables exactly when it produces them",
                feed.id
            );
        }
    }
    Ok(())
}

#[test]
fn schedule_only_agencies_expose_tables_without_realtime_partitions() -> Result<()> {
    let policy = br#"[{"id":"example","provider":"Example","schedule_url":"https://example.com/gtfs.zip","feeds":[]}]"#;
    let archive = PublicArchive::parse(policy)?;
    let digest = "1".repeat(64);
    let encoded = base64url("https://example.com/gtfs.zip");
    assert!(
        archive
            .object(&format!(
                "compat/v1/schedules/base64url={encoded}/_feed_digest=v1:{digest}/trips.parquet"
            ))
            .is_some()
    );
    assert!(
        archive
            .object("compat/v1/commits/agency=example/date=2026-10-05/manifest.json")
            .is_none()
    );
    assert!(archive.feeds.is_empty());
    Ok(())
}

#[test]
fn public_policy_covers_the_configured_agencies_and_exact_feed_urls() -> Result<()> {
    let config = crate::config::Config::from_toml(include_str!("../../../../config/feeds.toml"))?;
    let policy: Vec<Agency> =
        serde_json::from_slice(include_bytes!("../../../../config/public-archive.json"))?;
    assert_eq!(policy.len(), config.agencies.len());
    for configured in &config.agencies {
        let published = policy
            .iter()
            .find(|agency| agency.id == configured.id)
            .with_context(|| format!("missing agency {}", configured.id))?;
        assert_eq!(
            published.schedule_url.as_deref(),
            Some(configured.static_gtfs.url.as_str())
        );
        assert_eq!(
            published.feeds.len(),
            configured.feeds.len(),
            "{}",
            configured.id
        );
        for feed in &configured.feeds {
            assert!(
                published.feeds.iter().any(|candidate| {
                    candidate.id == feed.id
                        && candidate.kind == feed.kind
                        && candidate.url == feed.url
                }),
                "{} is missing or changed",
                feed.id
            );
        }
    }
    Ok(())
}

#[test]
fn public_inventory_labels_pittsburgh_bus_and_rail_separately() -> Result<()> {
    let archive = PublicArchive::parse(include_bytes!("../../../../config/public-archive.json"))?;
    for (mode, url) in [
        ("Bus", "https://truetime.rideprt.org/gtfsrt-bus/vehicles"),
        ("Rail", "https://truetime.rideprt.org/gtfsrt-train/vehicles"),
    ] {
        let row = json!({
            "agency_id": "prt", "feed_type": "vehicle_positions",
            "url": url, "base64url": base64url(url), "system_name": null,
        });
        assert_eq!(archive.inventory_row(&row).unwrap()["system_name"], mode);
    }
    Ok(())
}

#[test]
fn public_query_and_legacy_urls_are_exact_allowlisted_identifiers() {
    let feed = |kind, url: &str| Feed {
        id: "test".into(),
        additional_tables: Vec::new(),
        kind,
        url: url.into(),
        system_id: None,
        system_name: None,
    };
    let indygo =
        "https://gtfs-rt.myavail.cloud/GtfsProtoBuf?FeedLabel=IndyGo&FeedType=VehiclePositions";
    assert!(validate_public_feed_url("indygo", &feed(FeedKind::VehiclePositions, indygo)).is_ok());
    assert!(validate_public_feed_url("indygo", &feed(FeedKind::TripUpdates, indygo)).is_err());
    assert!(validate_public_feed_url("other", &feed(FeedKind::VehiclePositions, indygo)).is_err());
    assert!(
        validate_public_feed_url(
            "indygo",
            &feed(
                FeedKind::VehiclePositions,
                &format!("{indygo}&token=secret")
            )
        )
        .is_err()
    );
    let ripta = "http://realtime.ripta.com:81/api/vehiclepositions?format=gtfs.proto";
    assert!(validate_public_feed_url("ripta", &feed(FeedKind::VehiclePositions, ripta)).is_ok());
    assert!(validate_public_feed_url("other", &feed(FeedKind::VehiclePositions, ripta)).is_err());
    assert!(validate_public_source_url("http://agency.example/schedule.zip").is_err());
    assert!(validate_public_source_url("https://agency.example/feed#token").is_err());
}
