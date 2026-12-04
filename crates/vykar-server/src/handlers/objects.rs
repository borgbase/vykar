//! Whole-object routes (`GET`/`HEAD`/`PUT`/`DELETE`/`POST /{*path}`); part
//! uploads are in `super::parts`.

mod delete;
mod get;
mod list;
mod put;
mod sizes;
#[cfg(test)]
mod tests;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::error::ServerError;
use crate::state::AppState;
use sizes::{object_sizes, read_sizes_body};

pub use delete::delete_object;
pub use get::{get_or_list, head_object};
pub(crate) use list::{list_dir_keys, list_response};
pub use put::put_object;

#[derive(serde::Deserialize, Default)]
pub struct ObjectQuery {
    pub list: Option<String>,
    /// With `list`: return [`vykar_protocol::SizedKey`] entries instead of bare keys.
    pub sized: Option<String>,
    /// With `list&sized`: add `mtime_ms` to every entry.
    pub mtime: Option<String>,
    pub mkdir: Option<String>,
    /// POST: report the sizes of a JSON list of keys (see `object_sizes`).
    pub sizes: Option<String>,
    /// Part upload token (`PUT ...?upload=<token>&offset=<n>&total=<n>`, and
    /// `POST ...?complete&upload=<token>`); see `super::parts`.
    pub upload: Option<String>,
    pub offset: Option<u64>,
    pub total: Option<u64>,
    pub complete: Option<String>,
}

/// POST /{*path}?mkdir — create directory.
/// POST /{*path}?sizes — sizes of a JSON list of keys below `path`.
/// `POST /{*path}?complete&upload=<token>` — finish a part upload.
pub async fn post_object(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Query(query): Query<ObjectQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ServerError> {
    // The raw body, not `Bytes`: object routes allow 512 MiB bodies, and a
    // `Bytes` extractor would buffer that much for every POST before the
    // handler runs. Only `?sizes` reads its body, under its own cap.
    if query.sizes.is_some() {
        let body = read_sizes_body(&headers, body).await?;
        return object_sizes(state, &key, &body).await;
    }
    if query.complete.is_some() {
        let token = query
            .upload
            .as_deref()
            .ok_or_else(|| ServerError::BadRequest("complete requires an upload token".into()))?;
        return super::parts::complete_upload(state, &key, token, &headers).await;
    }

    if query.mkdir.is_some() {
        let dir_path = state
            .file_path(&key)
            .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;
        tokio::fs::create_dir_all(&dir_path)
            .await
            .map_err(ServerError::from)?;
        return Ok(StatusCode::CREATED.into_response());
    }

    Ok(StatusCode::BAD_REQUEST.into_response())
}
