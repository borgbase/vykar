//! SFTP error classification and the async request sequences the backend runs
//! on a pooled session: directories, listings, temp files, atomic uploads and
//! put-if-absent via hardlink@openssh.com.

use std::time::SystemTime;

use russh_sftp::client::SftpSession;
use russh_sftp::protocol::{OpenFlags, StatusCode};
use tokio::io::AsyncWriteExt;
use vykar_types::error::VykarError;

use super::{
    MAX_GET_RANGE_BYTES, RetryError, RetryResult, SFTP_WRITE_TIMEOUT_FACTOR, TEMP_CLEANUP_TIMEOUT,
    join_root_key, posix_join,
};
use crate::{Created, ListedObject};

pub(super) fn ssh_retry_error(op: &str, host: &str, port: u16, e: russh::Error) -> RetryError {
    let err = VykarError::Other(format!("SSH {op} {host}:{port}: {e}"));
    if is_retryable_ssh_error(&e) {
        RetryError::transient(err)
    } else {
        RetryError::permanent(err)
    }
}

pub(super) fn sftp_retry_error(
    op: &str,
    path: &str,
    e: russh_sftp::client::error::Error,
) -> RetryError {
    let err = VykarError::Other(format!("SFTP {op} '{path}': {e}"));
    if is_retryable_sftp_error(&e) {
        RetryError::transient(err)
    } else {
        RetryError::permanent(err)
    }
}

pub(super) fn io_retry_error(op: &str, path: &str, e: std::io::Error) -> RetryError {
    let retryable = matches!(
        e.kind(),
        std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::WouldBlock
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::BrokenPipe
            // russh-sftp's AsyncRead/AsyncWrite impls collapse SFTP errors
            // into io::Error, losing the original type. 3.0 maps `Timeout` to
            // `TimedOut` and everything else to `Other` (2.x used `Other` for
            // all of them); both kinds are retryable here, so the mapping
            // change does not shift classification. Default to retryable —
            // the channel is likely broken anyway.
            | std::io::ErrorKind::Other
    );

    let err = VykarError::Other(format!("SFTP {op} '{path}': {e}"));
    if retryable {
        RetryError::transient(err)
    } else {
        RetryError::permanent(err)
    }
}

fn is_retryable_ssh_error(e: &russh::Error) -> bool {
    matches!(
        e,
        russh::Error::KexInit
            | russh::Error::Kex
            | russh::Error::Disconnect
            | russh::Error::HUP
            | russh::Error::ConnectionTimeout
            | russh::Error::KeepaliveTimeout
            | russh::Error::InactivityTimeout
            | russh::Error::SendError
            | russh::Error::Pending
            | russh::Error::IO(_)
            | russh::Error::Elapsed(_)
    )
}

fn is_retryable_sftp_error(e: &russh_sftp::client::error::Error) -> bool {
    match e {
        russh_sftp::client::error::Error::Timeout => true,
        russh_sftp::client::error::Error::IO(_) => true,
        russh_sftp::client::error::Error::Limited(_) => true,
        russh_sftp::client::error::Error::UnexpectedPacket => true,
        russh_sftp::client::error::Error::UnexpectedBehavior(_) => true,
        russh_sftp::client::error::Error::Status(status) => matches!(
            status.status_code,
            StatusCode::NoConnection | StatusCode::ConnectionLost | StatusCode::BadMessage
        ),
    }
}

/// Recursively create parent directories for a remote path.
pub(super) async fn mkdir_p(sftp: &SftpSession, path: &str) -> RetryResult<()> {
    let mut current = String::new();
    for component in path.split('/') {
        if component.is_empty() {
            current.push('/');
            continue;
        }
        if current.is_empty() || current == "/" {
            current = format!("{current}{component}");
        } else {
            current = format!("{current}/{component}");
        }
        match sftp.create_dir(&current).await {
            Ok(()) => {}
            Err(e) => match &e {
                russh_sftp::client::error::Error::Status(s) => {
                    // SFTP servers return inconsistent status codes when mkdir
                    // fails on an existing path (e.g. Synology returns
                    // PermissionDenied for symlinks instead of Failure).
                    // Verify with metadata() whether the path is a directory.
                    // metadata() uses stat() which follows symlinks, so
                    // symlink-to-directory correctly reports is_dir() == true.
                    tracing::debug!(
                        path = %current,
                        status = ?s.status_code,
                        "mkdir failed, verifying with metadata"
                    );
                    match sftp.metadata(&current).await {
                        Ok(attrs) if attrs.is_dir() => {}
                        Ok(_) => {
                            return Err(RetryError::permanent(VykarError::Other(format!(
                                "SFTP mkdir '{current}': path exists but is not a directory"
                            ))));
                        }
                        Err(meta_err) => {
                            return Err(sftp_retry_error("mkdir", &current, meta_err));
                        }
                    }
                }
                _ => {
                    return Err(sftp_retry_error("mkdir", &current, e));
                }
            },
        }
    }
    Ok(())
}

/// Check whether an SFTP error indicates "not found".
pub(super) fn is_not_found(e: &russh_sftp::client::error::Error) -> bool {
    matches!(
        e,
        russh_sftp::client::error::Error::Status(s)
            if s.status_code == StatusCode::NoSuchFile
    )
}

pub(super) fn validate_range_length(length: u64) -> RetryResult<usize> {
    if length > MAX_GET_RANGE_BYTES {
        return Err(RetryError::permanent(VykarError::Other(format!(
            "requested range length {length} exceeds max {MAX_GET_RANGE_BYTES} bytes"
        ))));
    }

    usize::try_from(length).map_err(|_| {
        RetryError::permanent(VykarError::Other(format!(
            "requested range length {length} does not fit platform usize"
        )))
    })
}

/// Recursively list all files under a directory, returning keys relative to
/// root with the sizes (and, with `with_mtime`, the mtimes) reported by
/// `readdir`. Temp files are skipped.
pub(super) async fn list_recursive(
    sftp: &SftpSession,
    dir_path: &str,
    root: &str,
    with_mtime: bool,
) -> RetryResult<Vec<ListedObject>> {
    let mut out = Vec::new();
    walk_files(sftp, dir_path, root, |key, meta| {
        if !vykar_protocol::is_temp_file(key) {
            out.push(ListedObject {
                key: key.to_string(),
                size: meta.size,
                mtime: if with_mtime {
                    meta.modified().ok()
                } else {
                    None
                },
            });
        }
    })
    .await?;
    Ok(out)
}

/// Visit every non-directory entry under `dir_path` with its key relative to
/// `root` and its `readdir` attributes. A missing directory is empty.
async fn walk_files(
    sftp: &SftpSession,
    dir_path: &str,
    root: &str,
    mut visit: impl FnMut(&str, &russh_sftp::client::fs::Metadata),
) -> RetryResult<()> {
    let mut dirs_to_visit = vec![dir_path.to_string()];

    while let Some(current_dir) = dirs_to_visit.pop() {
        let entries = match sftp.read_dir(&current_dir).await {
            Ok(entries) => entries,
            Err(e) if is_not_found(&e) => continue,
            Err(e) => return Err(sftp_retry_error("readdir", &current_dir, e)),
        };

        for entry in entries {
            let name = entry.file_name();
            if name == "." || name == ".." {
                continue;
            }
            let full = posix_join(&current_dir, &name);
            let meta = entry.metadata();
            if meta.file_type().is_dir() {
                dirs_to_visit.push(full);
            } else {
                let key = full.trim_prefix(root).trim_start_matches('/');
                if !key.is_empty() {
                    visit(key, &meta);
                }
            }
        }
    }

    Ok(())
}

/// Like [`walk_files`] from `root`, but only the repository's own namespace:
/// files in `root` itself and everything under
/// [`vykar_protocol::KNOWN_ROOT_DIRS`]. Foreign subdirectories are not entered.
pub(super) async fn walk_repo_files(
    sftp: &SftpSession,
    root: &str,
    mut visit: impl FnMut(&str, &russh_sftp::client::fs::Metadata),
) -> RetryResult<()> {
    let entries = match sftp.read_dir(root).await {
        Ok(entries) => entries,
        Err(e) if is_not_found(&e) => return Ok(()),
        Err(e) => return Err(sftp_retry_error("readdir", root, e)),
    };
    for entry in entries {
        let name = entry.file_name();
        let meta = entry.metadata();
        if meta.file_type().is_dir() {
            if vykar_protocol::KNOWN_ROOT_DIRS.contains(&name.as_str()) {
                walk_files(sftp, &posix_join(root, &name), root, &mut visit).await?;
            }
        } else if name != "." && name != ".." {
            visit(&name, &meta);
        }
    }
    Ok(())
}

/// Temp path next to `path`: `<parent>/.tmp.<basename>.<16 hex>`. A fresh
/// random suffix per attempt keeps retries from colliding with debris.
pub(super) fn temp_path_for(path: &str) -> String {
    let (parent, base) = path.rsplit_once('/').unwrap_or(("", path));
    format!(
        "{parent}/{}{base}.{:016x}",
        vykar_protocol::TEMP_FILE_PREFIX,
        rand::random::<u64>()
    )
}

pub(super) async fn remove_temp_best_effort(sftp: &SftpSession, tmp: &str) {
    match tokio::time::timeout(TEMP_CLEANUP_TIMEOUT, sftp.remove_file(tmp)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) if is_not_found(&e) => {}
        Ok(Err(e)) => tracing::debug!(path = %tmp, "SFTP temp cleanup failed: {e}"),
        Err(_) => tracing::debug!(path = %tmp, "SFTP temp cleanup timed out"),
    }
}

/// The server's current time: the mtime of a freshly created probe file.
/// `None` when the server reports no mtime. The probe carries the temp prefix,
/// so a later sweep removes it if the cleanup here fails.
pub(super) async fn server_now(sftp: &SftpSession, root: &str) -> RetryResult<Option<SystemTime>> {
    let probe = temp_path_for(&join_root_key(root, "sweep-probe"));
    let created: RetryResult<()> = async {
        let mut file = sftp
            .open_with_flags(
                &probe,
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
            .map_err(|e| sftp_retry_error("create", &probe, e))?;
        file.shutdown()
            .await
            .map_err(|e| io_retry_error("close", &probe, e))?;
        Ok(())
    }
    .await;
    let meta = match created {
        Ok(()) => sftp
            .metadata(&probe)
            .await
            .map_err(|e| sftp_retry_error("stat", &probe, e)),
        Err(e) => Err(e),
    };
    remove_temp_best_effort(sftp, &probe).await;
    Ok(meta?.modified().ok())
}

/// One attempt of an atomic upload: write `data` to the fresh temp file `tmp`,
/// then `posix-rename` it over `path`. `path` is never removed, so a failure
/// leaves either the old object or the new one in place.
///
/// Returns `Ok(false)`, with the temp removed and `path` untouched, when the
/// server does not advertise posix-rename@openssh.com. Atomic uploads need
/// an overwriting rename: plain SSH_FXP_RENAME does not replace an existing
/// target on OpenSSH, and a delete-then-rename fallback would open a window
/// with no object at all. russh-sftp exposes the advertisement only through
/// this result, so an unsupported server is found after the temp is written.
pub(super) async fn atomic_put(
    sftp: &SftpSession,
    path: &str,
    tmp: &str,
    ensure_parent: Option<&str>,
    data: &[u8],
    timeout_secs: u64,
) -> RetryResult<bool> {
    if let Some(parent) = ensure_parent {
        mkdir_p(sftp, parent).await?;
    }

    let written: RetryResult<()> = async {
        let mut file = sftp
            .open_with_flags(
                tmp,
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
            .map_err(|e| sftp_retry_error("create", tmp, e))?;
        // Pipelined WRITEs queue behind each other; give them a scaled deadline,
        // and restore the normal one on every outcome since the session is reused.
        sftp.set_timeout(timeout_secs.saturating_mul(SFTP_WRITE_TIMEOUT_FACTOR));
        let wrote = file.write_all(data).await;
        sftp.set_timeout(timeout_secs);
        wrote.map_err(|e| io_retry_error("write", tmp, e))?;
        // Drains write acks and sends fsync@openssh.com when supported.
        file.flush()
            .await
            .map_err(|e| io_retry_error("flush", tmp, e))?;
        file.shutdown()
            .await
            .map_err(|e| io_retry_error("close", tmp, e))?;
        Ok(())
    }
    .await;
    if let Err(e) = written {
        remove_temp_best_effort(sftp, tmp).await;
        return Err(e);
    }

    match sftp.posix_rename(tmp, path).await {
        Ok(true) => Ok(true),
        // Not advertised, so no request was sent and nothing was published.
        Ok(false) => {
            remove_temp_best_effort(sftp, tmp).await;
            Ok(false)
        }
        // The server answered and refused: nothing was published.
        Err(e @ russh_sftp::client::error::Error::Status(_)) => {
            remove_temp_best_effort(sftp, tmp).await;
            Err(sftp_retry_error("rename", path, e))
        }
        // No answer: the rename may or may not have happened. Re-publishing
        // the same bytes under a new temp name is idempotent.
        Err(e) => Err(RetryError::transient(VykarError::Other(format!(
            "SFTP rename '{tmp}' -> '{path}': {e}"
        )))),
    }
}

/// A status reply's code and message, for diagnostics; `None` for an error
/// that is not a status reply (transport).
pub(super) fn status_detail(e: &russh_sftp::client::error::Error) -> Option<String> {
    match e {
        russh_sftp::client::error::Error::Status(s) => Some(
            format!("{:?} {}", s.status_code, s.error_message)
                .trim_end()
                .to_string(),
        ),
        _ => None,
    }
}

/// What one `hardlink@openssh.com` did.
pub(super) enum HardlinkOutcome {
    Created,
    NotAdvertised,
    /// A status reply, and a stat shows the target present.
    Exists {
        /// Read only by the probe; the backend treats every `Exists` alike.
        #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
        detail: String,
    },
    /// A status reply, and the target is absent.
    Refused {
        detail: String,
        err: russh_sftp::client::error::Error,
    },
    /// No status reply (transport), or the stat after a refusal failed.
    Transport {
        detail: String,
    },
}

/// One `hardlink@openssh.com` from `from` to `to`, which never replaces
/// `to`. OpenSSH maps every link failure to `SSH_FX_FAILURE`, so a refusal is
/// classified by a `stat` of the target, never by its status code.
pub(super) async fn hardlink_no_clobber(
    sftp: &SftpSession,
    from: &str,
    to: &str,
) -> HardlinkOutcome {
    match sftp.hardlink(from, to).await {
        Ok(false) => HardlinkOutcome::NotAdvertised,
        Ok(true) => HardlinkOutcome::Created,
        Err(err) => {
            let Some(detail) = status_detail(&err) else {
                return HardlinkOutcome::Transport {
                    detail: err.to_string(),
                };
            };
            match sftp.metadata(to).await {
                Ok(_) => HardlinkOutcome::Exists { detail },
                Err(se) if is_not_found(&se) => HardlinkOutcome::Refused { detail, err },
                Err(se) => HardlinkOutcome::Transport {
                    detail: format!("{detail}; stat of target: {se}"),
                },
            }
        }
    }
}

/// One attempt of a put-if-absent: write `data` to the fresh temp file
/// `tmp`, then hard-link it to `path`, which fails if `path` exists.
pub(super) async fn put_if_absent_once(
    sftp: &SftpSession,
    path: &str,
    tmp: &str,
    ensure_parent: Option<&str>,
    data: &[u8],
    timeout_secs: u64,
    server: &str,
) -> RetryResult<Created> {
    if let Some(parent) = ensure_parent {
        mkdir_p(sftp, parent).await?;
    }
    let written: RetryResult<()> = async {
        let mut file = sftp
            .open_with_flags(
                tmp,
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
            .map_err(|e| sftp_retry_error("create", tmp, e))?;
        sftp.set_timeout(timeout_secs.saturating_mul(SFTP_WRITE_TIMEOUT_FACTOR));
        let wrote = file.write_all(data).await;
        sftp.set_timeout(timeout_secs);
        wrote.map_err(|e| io_retry_error("write", tmp, e))?;
        file.flush()
            .await
            .map_err(|e| io_retry_error("flush", tmp, e))?;
        file.shutdown()
            .await
            .map_err(|e| io_retry_error("close", tmp, e))?;
        Ok(())
    }
    .await;
    if let Err(e) = written {
        remove_temp_best_effort(sftp, tmp).await;
        return Err(e);
    }

    match hardlink_no_clobber(sftp, tmp, path).await {
        HardlinkOutcome::Created => {
            remove_temp_best_effort(sftp, tmp).await;
            Ok(Created::Yes)
        }
        HardlinkOutcome::Exists { .. } => {
            remove_temp_best_effort(sftp, tmp).await;
            Ok(Created::AlreadyExists)
        }
        HardlinkOutcome::NotAdvertised => {
            remove_temp_best_effort(sftp, tmp).await;
            Err(RetryError::permanent(VykarError::UnsupportedBackend(
                format!("SFTP server {server} does not offer hardlink@openssh.com"),
            )))
        }
        HardlinkOutcome::Refused { detail, err } => {
            remove_temp_best_effort(sftp, tmp).await;
            if is_retryable_sftp_error(&err) {
                return Err(sftp_retry_error("hardlink", path, err));
            }
            // Advertised, but refused for a target that does not exist, in a
            // directory the temp was just written to: the server cannot link.
            Err(RetryError::permanent(VykarError::UnsupportedBackend(
                format!("SFTP server {server} refuses hardlink@openssh.com: {detail}"),
            )))
        }
        // No answer: the link may or may not exist. The next attempt removes
        // this temp, and a retry that finds the target reports AlreadyExists.
        HardlinkOutcome::Transport { detail } => Err(RetryError::transient(VykarError::Other(
            format!("SFTP hardlink '{tmp}' -> '{path}': {detail}"),
        ))),
    }
}
