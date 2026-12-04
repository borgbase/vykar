use axum::response::{IntoResponse, Response};

use crate::cleanup::walk_files;
use crate::error::ServerError;
use crate::state::{AppState, read_unpoisoned};

pub(super) async fn repo_stats(state: AppState) -> Result<Response, ServerError> {
    let data_dir = state.inner.data_dir.clone();

    let (total_bytes, total_objects, total_packs) =
        tokio::task::spawn_blocking(move || count_repo_stats(&data_dir))
            .await
            .map_err(|e| ServerError::Internal(e.to_string()))?;

    // Refresh quota from filesystem before reporting.
    let qs = state.inner.quota_state.clone();
    let usage = state.quota_used();
    tokio::task::spawn_blocking(move || qs.refresh(usage))
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    let last_backup = *read_unpoisoned(&state.inner.last_backup_at, "last_backup_at");

    let quota_bytes = state.quota_limit();
    let quota_used = state.quota_used();
    let quota_source = state.inner.quota_state.source();

    Ok(axum::Json(serde_json::json!({
        "total_bytes": total_bytes,
        "total_objects": total_objects,
        "total_packs": total_packs,
        "last_backup_at": last_backup,
        "quota_bytes": quota_bytes,
        "quota_used_bytes": quota_used,
        "quota_source": quota_source,
    }))
    .into_response())
}

/// `(total_bytes, total_objects, total_packs)` for the repository at
/// `repo_dir`, in one walk.
///
/// Walks like the quota scan (`cleanup::scan_usage`, through
/// [`walk_files`]): regular files only, symlinks neither followed nor
/// counted, unreadable directories skipped. `total_bytes` counts every regular
/// file, including in-flight temp files, so it equals `scan_usage(dir, None)`;
/// a rescan rebuilds `quota_used_bytes` from that figure, less the aged temp
/// debris it sweeps. The object and pack counts leave temp files
/// out, because they are not keys (listings hide them). A file whose metadata
/// cannot be read still counts as an object, with zero bytes.
fn count_repo_stats(repo_dir: &std::path::Path) -> (u64, u64, u64) {
    let packs_dir = repo_dir.join("packs");
    let mut total_bytes = 0u64;
    let mut total_objects = 0u64;
    let mut total_packs = 0u64;
    walk_files(repo_dir, &mut |entry| {
        if let Ok(meta) = entry.metadata() {
            total_bytes += meta.len();
        }
        if vykar_protocol::is_temp_file(&entry.file_name().to_string_lossy()) {
            return;
        }
        total_objects += 1;
        if entry.path().starts_with(&packs_dir) {
            total_packs += 1;
        }
    });
    (total_bytes, total_objects, total_packs)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::cleanup::scan_usage;

    /// `config` (100 B), one pack (1000 B) and one snapshot (10 B).
    fn make_repo(root: &Path) {
        std::fs::write(root.join("config"), vec![0u8; 100]).unwrap();
        let pack_dir = root.join("packs/ab");
        std::fs::create_dir_all(&pack_dir).unwrap();
        std::fs::write(pack_dir.join("a".repeat(64)), vec![0u8; 1000]).unwrap();
        std::fs::create_dir_all(root.join("snapshots")).unwrap();
        std::fs::write(root.join("snapshots/s1"), vec![0u8; 10]).unwrap();
    }

    /// Fresh temp file under `packs/`: its bytes count, but it is no object.
    #[test]
    fn count_on_plain_tree_counts_regular_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        make_repo(root);
        std::fs::write(root.join("packs/ab/.tmp.x"), vec![0u8; 50]).unwrap();

        let counts = count_repo_stats(root);
        assert_eq!(counts, (100 + 1000 + 10 + 50, 3, 1));
        assert_eq!(counts.0, scan_usage(root, None).0);
    }

    #[cfg(unix)]
    #[test]
    fn count_skips_symlinks_temps_and_special_files() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("big"), vec![0u8; 777]).unwrap();
        make_repo(&root);

        std::fs::write(root.join("packs/ab/.tmp.inflight"), vec![0u8; 50]).unwrap();
        symlink(&outside, root.join("packs/zz")).unwrap();
        symlink("..", root.join("packs/ab/loop")).unwrap();
        symlink("..", root.join("packs/ab/loop2")).unwrap();
        symlink(root.join("config"), root.join("snapshots/link")).unwrap();
        symlink("missing", root.join("snapshots/dangling")).unwrap();
        // A socket inode; counted neither way, so a failed bind (path too
        // long) does not change the expected values.
        let _sock = std::os::unix::net::UnixListener::bind(root.join("packs/ab/sock")).ok();

        let counts = count_repo_stats(&root);
        assert_eq!(counts, (100 + 1000 + 10 + 50, 3, 1));
        assert_eq!(counts.0, scan_usage(&root, None).0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stats_total_bytes_matches_quota_used() {
        use std::os::unix::fs::symlink;

        use axum::http::StatusCode;

        use crate::handlers::test_helpers::*;

        let tmp = tempfile::tempdir().unwrap();
        let outside_dir = tempfile::tempdir().unwrap();
        std::fs::write(outside_dir.path().join("big"), vec![0u8; 777]).unwrap();
        make_repo(tmp.path());
        std::fs::write(tmp.path().join("packs/ab/.tmp.inflight"), vec![0u8; 50]).unwrap();
        symlink(outside_dir.path(), tmp.path().join("packs/zz")).unwrap();
        symlink("..", tmp.path().join("packs/ab/loop")).unwrap();
        symlink("..", tmp.path().join("packs/ab/loop2")).unwrap();

        // Built after the tree, so the startup scan sets `quota_usage`.
        let (router, _state, _tmp) = setup_app_in(tmp, 0, false);
        let resp = authed_get(router, "/?stats").await;
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();

        assert_eq!(json["total_bytes"], json["quota_used_bytes"]);
        assert_eq!(json["total_bytes"], 100 + 1000 + 10 + 50);
        assert_eq!(json["total_packs"], 1);
    }
}
