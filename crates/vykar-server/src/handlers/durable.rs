//! Durability and content-digest helpers shared by whole-object PUTs
//! (`objects`) and part uploads (`parts`): digest headers, parent-directory
//! creation with fsync, directory fsync, and acknowledging an object another
//! request already committed.

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use vykar_types::hash::{HashAlgorithm, Hasher256};

use crate::error::ServerError;
use crate::state::AppState;

/// Parse the content-digest header. Two named headers rather than one
/// generalized `X-Content-Digest: <algo>=<hex>`: the BLAKE2b variant has to be
/// kept for old-client compatibility either way, so generalizing would mean
/// two mechanisms for no gain, and the named form keeps the error message
/// below truthful.
///
///   BLAKE2b only                -> verify BLAKE2b
///   BLAKE3 only                 -> verify BLAKE3
///   both                        -> 400 (ambiguous)
///   neither, `is_pack`          -> 400
///   neither, non-pack key       -> skip verification
pub(crate) fn parse_expected_digest(
    headers: &HeaderMap,
    is_pack: bool,
) -> Result<Option<(HashAlgorithm, String)>, ServerError> {
    let parse_digest = |name: &str| -> Result<Option<String>, ServerError> {
        match headers.get(name).and_then(|v| v.to_str().ok()) {
            Some(hex_str) => {
                if hex_str.len() != 64 || !hex_str.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(ServerError::BadRequest(format!(
                        "{name} must be 64 hex characters"
                    )));
                }
                Ok(Some(hex_str.to_ascii_lowercase()))
            }
            None => Ok(None),
        }
    };
    match (
        parse_digest("X-Content-BLAKE2b")?,
        parse_digest("X-Content-BLAKE3")?,
    ) {
        (Some(_), Some(_)) => Err(ServerError::BadRequest(
            "X-Content-BLAKE2b and X-Content-BLAKE3 are mutually exclusive".into(),
        )),
        (Some(hex_str), None) => Ok(Some((HashAlgorithm::Blake2b, hex_str))),
        (None, Some(hex_str)) => Ok(Some((HashAlgorithm::Blake3, hex_str))),
        (None, None) if is_pack => Err(ServerError::BadRequest(
            "X-Content-BLAKE2b or X-Content-BLAKE3 header required for pack uploads".into(),
        )),
        (None, None) => Ok(None),
    }
}

/// The 409 for a content digest that does not match.
pub(crate) fn digest_mismatch(algo: HashAlgorithm, expected: &str, actual: &str) -> ServerError {
    let name = match algo {
        HashAlgorithm::Blake2b => "BLAKE2b",
        HashAlgorithm::Blake3 => "BLAKE3",
    };
    ServerError::Conflict(format!(
        "{name} checksum mismatch: expected {expected}, got {actual}"
    ))
}

/// Ensure `parent` exists off the async runtime; see [`create_dir_durable`].
pub(crate) async fn ensure_parent_dir(
    state: &AppState,
    parent: &std::path::Path,
) -> Result<(), ServerError> {
    let parent = parent.to_path_buf();
    let data_dir = state.inner.data_dir.clone();
    tokio::task::spawn_blocking(move || create_dir_durable(&parent, &data_dir))
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?
        .map_err(ServerError::from)
}

/// Ensure `dir` exists. When it had to be created, fsync it and each ancestor
/// in turn, innermost first, up to and including `data_dir`, so the new
/// directory entries survive power loss (rare path — only when missing).
/// Blocking.
pub(crate) fn create_dir_durable(
    dir: &std::path::Path,
    data_dir: &std::path::Path,
) -> std::io::Result<()> {
    create_dir_durable_with(dir, data_dir, vykar_common::fs::fsync_dir)
}

fn create_dir_durable_with(
    dir: &std::path::Path,
    data_dir: &std::path::Path,
    mut fsync_dir: impl FnMut(&std::path::Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let existed = dir.exists();
    std::fs::create_dir_all(dir)?;
    if !existed {
        let mut cursor = Some(dir);
        while let Some(d) = cursor {
            fsync_dir(d)?;
            if d == data_dir {
                break;
            }
            cursor = d.parent();
        }
    }
    Ok(())
}

/// Fsync a directory off the async runtime (directory fsync is blocking).
pub(crate) async fn fsync_dir_async(dir: std::path::PathBuf) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || vykar_common::fs::fsync_dir(&dir))
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?
}

/// Acknowledge an object some request already committed under `file_path`.
/// Its contents were fdatasync'ed before their rename, but the rename is only
/// durable once the directory is fsync'ed — which that request may not have
/// done (it failed) or finished (it is still running). Sync it here, so no
/// `204` is sent before the object is durable under its final name.
pub(crate) async fn ack_committed(file_path: &std::path::Path) -> Result<Response, ServerError> {
    let parent = file_path
        .parent()
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;
    fsync_dir_async(parent.to_path_buf())
        .await
        .map_err(ServerError::from)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// Digest of the committed object at `path`, or `None` if there is none.
pub(crate) async fn digest_of(
    path: &std::path::Path,
    algo: HashAlgorithm,
) -> Result<Option<String>, ServerError> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || match std::fs::File::open(&path) {
        Ok(file) => hash_reader(&file, algo).map(|(_, digest)| Some(digest)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    })
    .await
    .map_err(|e| ServerError::Internal(e.to_string()))?
    .map_err(ServerError::from)
}

pub(crate) fn hash_reader(
    mut reader: impl std::io::Read,
    algo: HashAlgorithm,
) -> std::io::Result<(u64, String)> {
    let mut hasher = Hasher256::new(algo);
    let mut buf = vec![0u8; 1024 * 1024];
    let mut len: u64 = 0;
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        hasher.update(buf.get(..n).expect("n <= buf.len()"));
        len += n as u64;
    }
    Ok((len, hasher.finalize_hex()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    fn record(dir: &Path, data_dir: &Path) -> Vec<PathBuf> {
        let mut synced = Vec::new();
        create_dir_durable_with(dir, data_dir, |d| {
            synced.push(d.to_path_buf());
            Ok(())
        })
        .unwrap();
        synced
    }

    #[test]
    fn new_chain_is_synced_innermost_first_up_to_data_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("repo");
        std::fs::create_dir(&data_dir).unwrap();
        let dir = data_dir.join("packs").join("ab");

        let synced = record(&dir, &data_dir);

        assert!(dir.is_dir());
        assert_eq!(synced, vec![dir.clone(), data_dir.join("packs"), data_dir]);
    }

    #[test]
    fn existing_dir_is_not_synced() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("packs");
        std::fs::create_dir(&dir).unwrap();

        assert!(record(&dir, tmp.path()).is_empty());
    }

    #[test]
    fn real_fsync_creates_the_chain() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("a").join("b");
        create_dir_durable(&dir, tmp.path()).unwrap();
        assert!(dir.is_dir());
    }
}
