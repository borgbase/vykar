use axum::response::{IntoResponse, Response};
use vykar_protocol::SizedKey;

use crate::error::ServerError;
use crate::state::AppState;

pub(super) async fn list_keys(
    state: AppState,
    prefix: &str,
    sized: bool,
    mtime: bool,
) -> Result<Response, ServerError> {
    let dir_path = state
        .file_path(prefix)
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;

    let prefix_owned = prefix.to_string();
    let keys = tokio::task::spawn_blocking(move || list_dir_keys(&dir_path, &prefix_owned, mtime))
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))??;

    Ok(list_response(keys, sized))
}

/// `sized` selects the `?list&sized` format; otherwise bare keys, as old
/// clients expect.
pub(crate) fn list_response(keys: Vec<SizedKey>, sized: bool) -> Response {
    if sized {
        axum::Json(keys).into_response()
    } else {
        axum::Json(keys.into_iter().map(|k| k.key).collect::<Vec<_>>()).into_response()
    }
}

/// A file's mtime in ms since the Unix epoch, for `?list&sized&mtime`;
/// `None` when the platform does not report one or it predates the epoch.
pub(crate) fn mtime_ms(meta: &std::fs::Metadata) -> Option<u64> {
    let since = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    u64::try_from(since.as_millis()).ok()
}

/// Every file under `dir` as keys below `prefix` (`""` for the repository
/// root), for `?list` and `GET /?list`. Sizes follow symlinks, matching
/// what HEAD reports for the same key. `mtime` fills
/// [`SizedKey::mtime_ms`]; without it the field stays `None` and is not
/// serialized.
///
/// Mirrors the local backend: a missing `dir`, or one that is not a
/// directory, lists as empty; a directory or entry that disappears during
/// the walk (NotFound, e.g. a shard removed by `cleanup-dirs`, or a dangling
/// symlink) is skipped; any other error fails the listing with a 500,
/// because a short listing is a lie a client acts on (compact reads
/// `sessions/` to decide no backup is running). A REST client retries
/// `list`/`list_meta` and then fails. The one-request pack listing
/// (`list_tree_meta`) is not retried; the client falls back to per-shard
/// `list_meta` calls, which retry and then propagate the error, so the
/// operation still fails.
pub(crate) fn list_dir_keys(
    dir: &std::path::Path,
    prefix: &str,
    mtime: bool,
) -> Result<Vec<SizedKey>, ServerError> {
    match std::fs::metadata(dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Ok(Vec::new()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(listing_error(dir, &e)),
    }
    let mut keys = Vec::new();
    walk_dir_keys(dir, prefix, mtime, &mut keys)?;
    Ok(keys)
}

fn walk_dir_keys(
    dir: &std::path::Path,
    prefix: &str,
    mtime: bool,
    out: &mut Vec<SizedKey>,
) -> Result<(), ServerError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        // Removed since its parent was read.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(listing_error(dir, &e)),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(listing_error(dir, &e)),
        };
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        let full_key = if prefix.is_empty() {
            name
        } else {
            format!("{}/{}", prefix.trim_end_matches('/'), name)
        };
        // Follows symlinks, matching HEAD.
        let meta = match std::fs::metadata(&path) {
            Ok(meta) => meta,
            // Deleted since `read_dir`, or a dangling symlink.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(listing_error(&path, &e)),
        };
        if meta.is_dir() {
            walk_dir_keys(&path, &full_key, mtime, out)?;
        } else if !vykar_protocol::is_temp_file(&full_key)
            // Root files older versions left behind (`LEGACY_ROOT_FILES`)
            // are not keys, so a client could neither read nor delete one it
            // was shown. `GET //?list` reaches here with prefix "/", hence
            // the trim.
            && !vykar_protocol::LEGACY_ROOT_FILES.contains(&full_key.trim_start_matches('/'))
        {
            out.push(SizedKey {
                key: full_key,
                size: meta.len(),
                mtime_ms: if mtime { mtime_ms(&meta) } else { None },
            });
        }
    }
    Ok(())
}

/// Never `ServerError::from(io::Error)`: that maps NotFound to a 404, and a
/// listing never answers 404. The path goes to the server log only
/// (`Internal` bodies are redacted).
fn listing_error(path: &std::path::Path, e: &std::io::Error) -> ServerError {
    ServerError::Internal(format!("listing {}: {e}", path.display()))
}
