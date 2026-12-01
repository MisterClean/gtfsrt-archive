//! The browser-facing allowlist for compatible archive objects.

use super::UploadDestination;
use super::schedule_publication::SCHEDULE_TABLES;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::NaiveDate;
use futures_util::StreamExt;
use object_store::{GetOptions, GetRange, ObjectStoreExt, path::Path as ObjectPath};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, ops::Range, path::Path, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

mod public;
use public::PublicArchive;

const PUBLIC_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PUBLIC_OBJECT_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Clone)]
struct Gateway {
    destination: Arc<UploadDestination>,
    token_hash: [u8; 32],
    public: Option<Arc<PublicArchive>>,
    public_slots: Arc<Semaphore>,
}

pub async fn serve_compatible(
    destination: Arc<UploadDestination>,
    bind: SocketAddr,
    token: &str,
    public_policy: Option<&Path>,
    shutdown: CancellationToken,
) -> Result<()> {
    let public = public_policy.map(PublicArchive::load).transpose()?;
    let app = router(destination, token, public)?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(address = %listener.local_addr()?, "compatible archive gateway listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .context("serve compatible archive")
}

fn router(
    destination: Arc<UploadDestination>,
    token: &str,
    public: Option<PublicArchive>,
) -> Result<Router> {
    ensure!(
        token.len() >= 32 && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "ARCHIVE_GATEWAY_TOKEN must contain at least 32 non-whitespace ASCII characters"
    );
    Ok(Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .fallback(serve_object)
        .with_state(Gateway {
            destination,
            token_hash: Sha256::digest(token.as_bytes()).into(),
            public: public.map(Arc::new),
            public_slots: Arc::new(Semaphore::new(16)),
        }))
}

fn authorized(headers: &HeaderMap, expected: &[u8; 32]) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| {
            let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            bool::from(hash.ct_eq(expected))
        })
}

fn hex_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|c| c.is_ascii_hexdigit())
}

fn identifier(value: &str, limit: usize) -> bool {
    !value.is_empty()
        && value.len() <= limit
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

fn day_partition(value: &str) -> bool {
    value.strip_prefix("date=").is_some_and(|date| {
        date.len() == 10
            && NaiveDate::parse_from_str(date, "%Y-%m-%d")
                .is_ok_and(|parsed| parsed.to_string() == date)
    })
}

fn feed_partition(value: &str) -> bool {
    value
        .strip_prefix("base64url=")
        .is_some_and(|key| identifier(key, 2048))
}

fn object_key(path: &str) -> Option<ObjectPath> {
    let key = path.strip_prefix('/')?;
    if key.len() > 2300 {
        return None;
    }
    // Match the raw URI path. Encoded slashes, traversal and unrelated prefixes
    // never reach object storage.
    let parts: Vec<_> = key.strip_prefix("compat/v1/")?.split('/').collect();
    let allowed = match parts.as_slice() {
        ["inventory.json" | "feeds.parquet" | "schedules.json"] => true,
        ["commits", agency, date, "manifest.json"] => {
            agency
                .strip_prefix("agency=")
                .is_some_and(|value| identifier(value, 128))
                && day_partition(date)
        }
        [
            "generations",
            generation,
            "vehicle_positions",
            date,
            feed,
            "data.parquet",
        ] => hex_digest(generation) && day_partition(date) && feed_partition(feed),
        ["schedules", feed, digest, table] => {
            feed_partition(feed)
                && digest
                    .strip_prefix("_feed_digest=v1:")
                    .is_some_and(hex_digest)
                && table
                    .strip_suffix(".parquet")
                    .is_some_and(|table| SCHEDULE_TABLES.contains(&table))
        }
        _ => false,
    };
    allowed.then(|| ObjectPath::parse(key).ok()).flatten()
}

fn parse_range(header: &HeaderValue, size: u64) -> Option<Range<u64>> {
    fn number(value: &str) -> Option<u64> {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        value.parse().ok()
    }

    let (first, last) = header
        .to_str()
        .ok()?
        .strip_prefix("bytes=")?
        .split_once('-')?;
    let range = if first.is_empty() {
        size.saturating_sub(number(last)?)..size
    } else {
        let end = if last.is_empty() {
            size
        } else {
            number(last)?.saturating_add(1).min(size)
        };
        number(first)?..end
    };
    (!range.is_empty()).then_some(range)
}

fn read_error(error: object_store::Error) -> Response {
    if matches!(error, object_store::Error::NotFound { .. }) {
        return StatusCode::NOT_FOUND.into_response();
    }
    tracing::warn!("compatible archive read failed at object storage");
    StatusCode::BAD_GATEWAY.into_response()
}

fn object_response(key: &ObjectPath, size: u64, range: Option<Range<u64>>, body: Body) -> Response {
    let content_type = if key.as_ref().ends_with(".json") {
        "application/json"
    } else {
        "application/octet-stream"
    };
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "private, no-store");
    if let Some(range) = range {
        response = response
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_LENGTH, range.end - range.start)
            .header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{size}", range.start, range.end - 1),
            );
    } else {
        response = response.header(header::CONTENT_LENGTH, size);
    }
    response
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn serve_object(State(gateway): State<Gateway>, request: Request) -> Response {
    if !authorized(request.headers(), &gateway.token_hash) {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response();
    }
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, "GET, HEAD")],
        )
            .into_response();
    }
    if request.uri().query().is_some() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let head = request.method() == Method::HEAD;
    let range = request.headers().get(header::RANGE);
    if let Some(path) = request.uri().path().strip_prefix("/public") {
        let Some(archive) = gateway.public.as_deref() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let Ok(slot) = gateway.public_slots.clone().try_acquire_owned() else {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "2")],
            )
                .into_response();
        };
        let result = tokio::time::timeout(
            PUBLIC_TIMEOUT,
            archive.response(gateway.destination.store.as_ref(), path, head, range),
        )
        .await;
        let response = result.unwrap_or_else(|_| StatusCode::GATEWAY_TIMEOUT.into_response());
        let (parts, body) = response.into_parts();
        // Hold capacity until the download completes or the client disconnects.
        return Response::from_parts(
            parts,
            Body::from_stream(body.into_data_stream().map(move |chunk| {
                let _held = &slot;
                chunk
            })),
        );
    }
    let Some(key) = object_key(request.uri().path()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    read_object(gateway.destination.store.as_ref(), &key, head, range, None).await
}

async fn read_object(
    store: &dyn object_store::ObjectStore,
    key: &ObjectPath,
    head: bool,
    range_header: Option<&HeaderValue>,
    max_bytes: Option<u64>,
) -> Response {
    let too_large = |size| max_bytes.is_some_and(|max| size > max);
    if let Some(value) = range_header {
        let meta = match store.head(key).await {
            Ok(meta) => meta,
            Err(error) => return read_error(error),
        };
        if too_large(meta.size) {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        let Some(range) = parse_range(value, meta.size) else {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{}", meta.size))],
            )
                .into_response();
        };
        // DuckDB-WASM probes HTTP files with a ranged HEAD. Mirror the
        // range headers it would receive on GET, without fetching a body.
        if head {
            return object_response(key, meta.size, Some(range), Body::empty());
        }
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: meta.e_tag,
            ..Default::default()
        };
        return match store.get_opts(key, options).await {
            Ok(object) if object.range == range => object_response(
                key,
                meta.size,
                Some(range),
                Body::from_stream(object.into_stream()),
            ),
            Ok(_) => StatusCode::BAD_GATEWAY.into_response(),
            Err(error) => read_error(error),
        };
    }

    if head {
        return match store.head(key).await {
            Ok(meta) if !too_large(meta.size) => {
                object_response(key, meta.size, None, Body::empty())
            }
            Ok(_) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            Err(error) => read_error(error),
        };
    }
    match store.get(key).await {
        Ok(object) if !too_large(object.meta.size) => object_response(
            key,
            object.meta.size,
            None,
            Body::from_stream(object.into_stream()),
        ),
        Ok(_) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(error) => read_error(error),
    }
}

#[cfg(test)]
mod tests;
