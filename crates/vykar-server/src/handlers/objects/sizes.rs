use axum::body::Body;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use futures_util::TryStreamExt;

use crate::error::ServerError;
use crate::state::AppState;

/// Cap on a `POST ?sizes` body. Object routes accept 512 MiB bodies (pack
/// uploads); a key list at [`vykar_protocol::MAX_OBJECT_SIZES_KEYS`] is
/// ~8 MiB of JSON.
pub(super) const MAX_SIZES_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Most a `?sizes` body buffer reserves up front from `Content-Length`. The
/// header is only a claim: a client can declare the full cap and send nothing,
/// and there is no read timeout, so reserving the declared length would commit
/// up to the cap per stalled request. Beyond this the buffer grows as bytes
/// arrive; real bodies are ~20 KB, ~8 MiB at most.
pub(super) const SIZES_BODY_INITIAL_CAPACITY: usize = 1024 * 1024;

/// Initial capacity of the `?sizes` body buffer for a declared length.
pub(super) fn sizes_body_initial_capacity(content_length: Option<u64>) -> usize {
    content_length.map_or(0, |len| {
        usize::try_from(len)
            .unwrap_or(usize::MAX)
            .min(SIZES_BODY_INITIAL_CAPACITY)
    })
}

/// Read a `?sizes` request body, refusing (413) one larger than
/// [`MAX_SIZES_BODY_BYTES`] — up front from `Content-Length` when the client
/// sends one, else as soon as the streamed body crosses the cap — so at most
/// the cap is ever buffered.
pub(super) async fn read_sizes_body(
    headers: &HeaderMap,
    body: Body,
) -> Result<Vec<u8>, ServerError> {
    let too_large = |len: u64| {
        ServerError::PayloadTooLarge(format!(
            "sizes request body is at least {len} bytes (limit {MAX_SIZES_BODY_BYTES})"
        ))
    };
    let content_length = headers
        .get("Content-Length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(len) = content_length
        && len > MAX_SIZES_BODY_BYTES as u64
    {
        return Err(too_large(len));
    }
    let mut buf = Vec::with_capacity(sizes_body_initial_capacity(content_length));
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream
        .try_next()
        .await
        .map_err(|e| ServerError::BadRequest(format!("reading sizes request: {e}")))?
    {
        let len = buf.len() + chunk.len();
        if len > MAX_SIZES_BODY_BYTES {
            return Err(too_large(len as u64));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Answer `POST /<dir>?sizes`: the size of every requested key, `null` for
/// an absent one, in request order (see
/// [`vykar_protocol::MAX_OBJECT_SIZES_KEYS`]).
///
/// One request replaces a `HEAD` per key (or a listing per directory) for a
/// client that needs to know which of many objects exist, e.g. the packs a
/// backup is about to commit. Sizes follow symlinks and count only regular
/// files, matching what `list` reports. A stat error other than "not found"
/// fails the whole request: reporting such an object as absent would turn an
/// I/O problem into a false "missing" verdict.
pub(super) async fn object_sizes(
    state: AppState,
    dir: &str,
    body: &[u8],
) -> Result<Response, ServerError> {
    let keys: Vec<String> = serde_json::from_slice(body)
        .map_err(|e| ServerError::BadRequest(format!("invalid sizes request: {e}")))?;
    if keys.len() > vykar_protocol::MAX_OBJECT_SIZES_KEYS {
        return Err(ServerError::BadRequest(format!(
            "sizes request names {} keys (limit {})",
            keys.len(),
            vykar_protocol::MAX_OBJECT_SIZES_KEYS
        )));
    }
    let dir_prefix = format!("{}/", dir.trim_matches('/'));
    let mut paths = Vec::with_capacity(keys.len());
    for key in &keys {
        if !key.starts_with(&dir_prefix) || vykar_protocol::is_temp_file(key) {
            return Err(ServerError::BadRequest(format!(
                "sizes: key {key:?} is not an object below {dir_prefix}"
            )));
        }
        let path = state
            .file_path(key)
            .ok_or_else(|| ServerError::BadRequest(format!("sizes: invalid key {key:?}")))?;
        paths.push(path);
    }
    drop(keys);

    let sizes = tokio::task::spawn_blocking(move || {
        paths
            .iter()
            .map(|path| match std::fs::metadata(path) {
                Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
                Ok(_) => Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            })
            .collect::<std::io::Result<Vec<Option<u64>>>>()
    })
    .await
    .map_err(|e| ServerError::Internal(e.to_string()))?
    .map_err(ServerError::from)?;

    Ok(axum::Json(sizes).into_response())
}
