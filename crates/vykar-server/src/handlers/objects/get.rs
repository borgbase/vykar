use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio_util::io::ReaderStream;

use super::ObjectQuery;
use super::list::list_keys;
use crate::error::ServerError;
use crate::state::AppState;

/// Read and send size for object GET bodies. tokio-util's `ReaderStream`
/// default (4 KiB) costs one blocking-pool read and one small socket write
/// per 4 KiB: on a REST restore that was ~70 s of server CPU for 13 GiB.
/// 256 KiB already makes the per-piece overhead negligible (64x fewer
/// trips) while keeping memory per GET in flight small: about two or three
/// buffers of this size (tokio `File`'s internal read buffer, the chunk
/// being filled, the chunk hyper is writing). Stays below tokio's 2 MiB
/// per-read cap on `File`, so the whole capacity is read in one trip.
pub(super) const GET_STREAM_CHUNK: usize = 256 * 1024;

/// Stream capacity for a body of `len` bytes: `GET_STREAM_CHUNK`, but no
/// more than the body itself, so a GET of a small object (`config`, keys,
/// small index) does not allocate a 256 KiB buffer. Never 0.
pub(super) fn stream_capacity(len: u64) -> usize {
    usize::try_from(len).map_or(GET_STREAM_CHUNK, |len| len.clamp(1, GET_STREAM_CHUNK))
}

/// GET /{*path} — if ?list present, list keys; otherwise read object.
/// Supports Range header for partial reads.
pub async fn get_or_list(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Query(query): Query<ObjectQuery>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    if query.list.is_some() {
        return list_keys(state, &key, query.sized.is_some(), query.mtime.is_some()).await;
    }

    let file_path = state
        .file_path(&key)
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;

    // Check for Range header
    if let Some(range_header) = headers.get("Range").and_then(|v| v.to_str().ok()) {
        return handle_range_read(&file_path, range_header, &key).await;
    }

    if crate::index_etag::is_index_key(&key)
        && let Some(resp) = index_not_modified(&state, &file_path, &headers)
    {
        return Ok(resp);
    }

    stream_full_read(&file_path, &key).await
}

/// `304 Not Modified` for a `GET /index` whose `If-None-Match` names the digest
/// recorded by the last `PUT /index`, while the file that PUT produced is still
/// the one on disk. `None` means serve the object normally (also for any stat
/// error: the normal read reports it). Synchronous on purpose: the record's
/// lock is held across the stat.
fn index_not_modified(
    state: &AppState,
    file_path: &std::path::Path,
    headers: &HeaderMap,
) -> Option<Response> {
    let inm = headers
        .get(axum::http::header::IF_NONE_MATCH)?
        .to_str()
        .ok()?;
    let slot = state.lock_index_validator();
    let recorded = slot.as_ref()?;
    if !crate::index_etag::if_none_match_hits(inm, &recorded.digest_hex) {
        return None;
    }
    let meta = std::fs::metadata(file_path).ok()?;
    if crate::index_etag::FileFingerprint::of(&meta)? != recorded.fingerprint {
        return None;
    }
    let etag = format!("\"{}\"", recorded.digest_hex);
    drop(slot);
    Some((StatusCode::NOT_MODIFIED, [(axum::http::header::ETAG, etag)]).into_response())
}

/// HEAD /{*path} — check existence, return Content-Length.
pub async fn head_object(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Response, ServerError> {
    let file_path = state
        .file_path(&key)
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;

    let meta = match tokio::fs::metadata(&file_path).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(StatusCode::NOT_FOUND.into_response());
        }
        Err(e) => return Err(ServerError::from(e)),
    };

    Ok((
        StatusCode::OK,
        [("Content-Length", meta.len().to_string())],
        Body::empty(),
    )
        .into_response())
}

async fn stream_full_read(file_path: &std::path::Path, key: &str) -> Result<Response, ServerError> {
    let file = match tokio::fs::File::open(file_path).await {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(ServerError::NotFound(key.to_string()));
        }
        Err(e) => return Err(ServerError::from(e)),
    };

    let file_len = file.metadata().await.map_err(ServerError::from)?.len();
    let body = Body::from_stream(ReaderStream::with_capacity(file, stream_capacity(file_len)));
    Ok((
        StatusCode::OK,
        [("Content-Length", file_len.to_string())],
        body,
    )
        .into_response())
}

async fn handle_range_read(
    file_path: &std::path::Path,
    range_header: &str,
    key: &str,
) -> Result<Response, ServerError> {
    let (start, length) =
        vykar_protocol::parse_byte_range(range_header).map_err(ServerError::BadRequest)?;
    let mut file = match tokio::fs::File::open(file_path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(ServerError::NotFound(key.to_string()));
        }
        Err(e) => return Err(ServerError::from(e)),
    };
    let file_len = file.metadata().await.map_err(ServerError::from)?.len();

    if start >= file_len {
        // 416, not 500. We omit the `Content-Range: bytes */len` header: the
        // client's retry layer treats 4xx as permanent and doesn't parse it, so
        // an out-of-range read fails fast instead of retry-looping on a 500.
        return Err(ServerError::RangeNotSatisfiable(format!(
            "range start {start} beyond file size {file_len}"
        )));
    }

    file.seek(SeekFrom::Start(start))
        .await
        .map_err(ServerError::from)?;

    let to_read_u64 = length.min(file_len - start);
    let actual_end = start + to_read_u64 - 1;
    let body = Body::from_stream(ReaderStream::with_capacity(
        file.take(to_read_u64),
        stream_capacity(to_read_u64),
    ));

    Ok((
        StatusCode::PARTIAL_CONTENT,
        [
            (
                "Content-Range",
                format!("bytes {start}-{actual_end}/{file_len}"),
            ),
            ("Content-Length", to_read_u64.to_string()),
        ],
        body,
    )
        .into_response())
}
