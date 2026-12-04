use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::error::ServerError;
use crate::state::AppState;

/// DELETE /{*path} — delete object. Append-only: per the key-class table.
pub async fn delete_object(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Response, ServerError> {
    let is_temp = vykar_protocol::is_temp_file(&key);

    // Append-only: only the classes the key-class table allows to be deleted
    // (`vykar_protocol::KeyClass`). Checked before path resolution.
    if state.inner.config.append_only
        && !vykar_protocol::append_only_allows(&key, vykar_protocol::Verb::Delete)
    {
        return Err(ServerError::Forbidden(
            "append-only: delete not allowed".into(),
        ));
    }

    // Temp names fail the strict key schema, so resolve them with the lenient
    // cleanup resolver. (This also fixes a latent bug: DELETE of a `.tmp.*` file
    // always returned 400 because `file_path` rejects temp names.)
    let file_path = if is_temp {
        state.file_path_for_cleanup(&key)
    } else {
        state.file_path(&key)
    }
    .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;

    let old_size = match tokio::fs::metadata(&file_path).await {
        Ok(meta) => meta.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(StatusCode::NOT_FOUND.into_response());
        }
        Err(e) => return Err(ServerError::from(e)),
    };

    match tokio::fs::remove_file(&file_path).await {
        Ok(()) => {
            if crate::index_etag::is_index_key(&key) {
                *state.lock_index_validator() = None;
            }
            // Temp-file bytes were never committed to `quota_usage` (they live
            // in `quota_reserved` while the upload runs, released on failure),
            // so subtracting them would drift usage low — the unsafe direction.
            // Debris counted by a startup/rescan dir scan is over-counted until
            // the next rescan instead (safe direction).
            if !is_temp {
                state.sub_quota_usage(old_size);
            }
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(StatusCode::NOT_FOUND.into_response())
        }
        Err(e) => Err(ServerError::from(e)),
    }
}
