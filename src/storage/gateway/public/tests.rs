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
