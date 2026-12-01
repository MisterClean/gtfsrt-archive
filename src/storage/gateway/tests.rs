use super::*;
use axum::body::to_bytes;
use object_store::{ObjectStoreExt, memory::InMemory};
use tower::ServiceExt;

const TOKEN: &str = "fixture-bearer-token-with-at-least-32-bytes";
const INVENTORY: &str = "/compat/v1/inventory.json";

async fn app() -> Result<Router> {
    let store = InMemory::new();
    store
        .put(
            &ObjectPath::from("compat/v1/inventory.json"),
            "0123456789".into(),
        )
        .await?;
    store
        .put(
            &ObjectPath::from("static/agency/versions/private/feed.zip"),
            "private".into(),
        )
        .await?;
    router(
        Arc::new(UploadDestination {
            store: Box::new(store),
            fingerprint: "fixture".into(),
        }),
        TOKEN,
        None,
    )
}

fn request(method: Method, path: &str) -> axum::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
}

#[tokio::test]
async fn authentication_and_object_allowlist_are_enforced() -> Result<()> {
    let app = app().await?;
    let unauthorized = app
        .clone()
        .oneshot(Request::builder().uri(INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    for path in [
        "/static/agency/versions/private/feed.zip",
        "/compat/v1/%2e%2e/static/feed.zip",
        "/compat/v1/generations/../vehicle_positions/date=2026-11-15/base64url=YWJj/data.parquet",
        "/compat/v1/commits/agency=test/date=2026-02-30/manifest.json",
        "/compat/v1/inventory.json?unused=true",
    ] {
        let response = app
            .clone()
            .oneshot(request(Method::GET, path).body(Body::empty())?)
            .await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
    let response = app
        .oneshot(request(Method::PUT, INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    Ok(())
}

#[tokio::test]
async fn reads_stream_length_and_partial_content() -> Result<()> {
    let app = app().await?;
    let head = app
        .clone()
        .oneshot(request(Method::HEAD, INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()[header::CONTENT_LENGTH], "10");
    assert!(to_bytes(head.into_body(), 10).await?.is_empty());

    let probe = app
        .clone()
        .oneshot(
            request(Method::HEAD, INVENTORY)
                .header(header::RANGE, "bytes=0-")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(probe.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(probe.headers()[header::CONTENT_RANGE], "bytes 0-9/10");
    assert_eq!(probe.headers()[header::CONTENT_LENGTH], "10");
    assert!(to_bytes(probe.into_body(), 10).await?.is_empty());

    let full = app
        .clone()
        .oneshot(request(Method::GET, INVENTORY).body(Body::empty())?)
        .await?;
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(full.headers()[header::CONTENT_LENGTH], "10");
    assert_eq!(to_bytes(full.into_body(), 10).await?, "0123456789");

    for (range, expected, header_range) in [
        ("bytes=2-4", "234", "bytes 2-4/10"),
        ("bytes=-2", "89", "bytes 8-9/10"),
        ("bytes=8-", "89", "bytes 8-9/10"),
    ] {
        let response = app
            .clone()
            .oneshot(
                request(Method::GET, INVENTORY)
                    .header(header::RANGE, range)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_RANGE], header_range);
        assert_eq!(to_bytes(response.into_body(), 10).await?, expected);
    }
    let unsatisfied = app
        .oneshot(
            request(Method::GET, INVENTORY)
                .header(header::RANGE, "bytes=11-12")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(unsatisfied.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(unsatisfied.headers()[header::CONTENT_RANGE], "bytes */10");
    Ok(())
}

#[test]
fn accepts_only_the_expected_compatible_key_shapes() {
    let hex = "a".repeat(64);
    assert!(object_key("/compat/v1/commits/agency=agency/date=2026-11-15/manifest.json").is_some());
    assert!(object_key(&format!(
        "/compat/v1/generations/{hex}/vehicle_positions/date=2026-11-15/base64url=YWJj/data.parquet"
    )).is_some());
    assert!(
        object_key(&format!(
            "/compat/v1/schedules/base64url=YWJj/_feed_digest=v1:{hex}/stop_times.parquet"
        ))
        .is_some()
    );
    assert!(
        object_key(&format!(
            "/compat/v1/generations/{hex}/trip_updates/date=2026-11-15/base64url=YWJj/data.parquet"
        ))
        .is_none()
    );
}
