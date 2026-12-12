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

/// Create the directory `path` and any missing ancestors, bottom-up: the
/// leaf first, and only when that fails the walk towards the root. A new
/// directory under an existing parent costs one MKDIR, an existing one an
/// MKDIR and a STAT; existing ancestors are never touched, so the cost does
/// not grow with the depth of the repository root.
///
/// Whether a failed MKDIR means "exists", "parent missing" or something else
/// is decided by a STAT, never by the MKDIR status: SFTP servers disagree on
/// those codes (OpenSSH answers `Failure` for an existing path and
/// `NoSuchFile` for a missing parent, others `Failure` for both, Synology
/// `PermissionDenied` for a symlink). The STAT follows symlinks, so a
/// symlink to a directory counts as a directory. Each directory is tried at
/// most twice, so the walk ends whatever the server answers.
pub(super) async fn mkdir_p(sftp: &SftpSession, path: &str) -> RetryResult<()> {
    let path = path.trim_end_matches('/');
    if path.is_empty() {
        // "/" itself: nothing to create.
        return Ok(());
    }
    // Directories to create, deepest first, once an existing ancestor is found.
    let mut missing: Vec<&str> = Vec::new();
    let mut current = path;
    loop {
        match mkdir_one(sftp, current).await? {
            Mkdir::Done => break,
            Mkdir::NotThere(e) => {
                missing.push(current);
                // The parent of "/x" is "/", which exists; a relative path
                // ends at its first component.
                match current.rsplit_once('/') {
                    Some((parent, _)) if !parent.trim_end_matches('/').is_empty() => {
                        current = parent.trim_end_matches('/');
                    }
                    _ => return Err(sftp_retry_error("mkdir", current, e)),
                }
            }
        }
    }
    // `missing` holds the leaf first; its last entry is the one whose parent
    // was just found or created.
    while let Some(dir) = missing.pop() {
        if let Mkdir::NotThere(e) = mkdir_one(sftp, dir).await? {
            return Err(sftp_retry_error("mkdir", dir, e));
        }
    }
    Ok(())
}

enum Mkdir {
    /// `path` is a directory now (created, or it existed).
    Done,
    /// MKDIR failed and STAT did not show a directory: the parent may be
    /// missing. Carries the MKDIR error.
    NotThere(russh_sftp::client::error::Error),
}

/// One MKDIR of `path`; on a status reply, a STAT decides what it meant.
async fn mkdir_one(sftp: &SftpSession, path: &str) -> RetryResult<Mkdir> {
    let e = match sftp.create_dir(path).await {
        Ok(()) => return Ok(Mkdir::Done),
        Err(e @ russh_sftp::client::error::Error::Status(_)) if !is_retryable_sftp_error(&e) => e,
        Err(e) => return Err(sftp_retry_error("mkdir", path, e)),
    };
    tracing::debug!(
        path = %path,
        status = status_detail(&e).as_deref().unwrap_or(""),
        "mkdir failed, verifying with metadata"
    );
    match sftp.metadata(path).await {
        Ok(attrs) if attrs.is_dir() => Ok(Mkdir::Done),
        Ok(_) => Err(RetryError::permanent(VykarError::Other(format!(
            "SFTP mkdir '{path}': path exists but is not a directory"
        )))),
        Err(meta_err @ russh_sftp::client::error::Error::Status(_))
            if !is_retryable_sftp_error(&meta_err) =>
        {
            Ok(Mkdir::NotThere(e))
        }
        Err(meta_err) => Err(sftp_retry_error("mkdir", path, meta_err)),
    }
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

/// Open the fresh temp file `tmp` for writing. Its parent usually exists
/// (init creates every directory), so the open comes first. When the server
/// answers it with a status and `ensure_parent` is set, the parent
/// directories are created and the open is repeated. Any status counts, not
/// only `NoSuchFile`, so a server that reports a missing parent with another
/// code still works; if the parent did exist, the repeated open fails like the
/// first. Transport errors go to the retry path unchanged.
async fn create_temp(
    sftp: &SftpSession,
    tmp: &str,
    ensure_parent: Option<&str>,
) -> RetryResult<russh_sftp::client::fs::File> {
    let flags = OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE;
    match sftp.open_with_flags(tmp, flags).await {
        Ok(file) => Ok(file),
        Err(e @ russh_sftp::client::error::Error::Status(_)) => {
            let Some(parent) = ensure_parent else {
                return Err(sftp_retry_error("create", tmp, e));
            };
            tracing::debug!(
                path = %tmp,
                status = status_detail(&e).as_deref().unwrap_or(""),
                "create failed, creating parent directories"
            );
            mkdir_p(sftp, parent).await?;
            sftp.open_with_flags(tmp, flags)
                .await
                .map_err(|e| sftp_retry_error("create", tmp, e))
        }
        Err(e) => Err(sftp_retry_error("create", tmp, e)),
    }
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
    let written: RetryResult<()> = async {
        let mut file = create_temp(sftp, tmp, ensure_parent).await?;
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
    let written: RetryResult<()> = async {
        let mut file = create_temp(sftp, tmp, ensure_parent).await?;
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
            Err(RetryError::permanent(
                VykarError::ConditionalWriteUnsupported(format!(
                    "SFTP server {server} does not offer hardlink@openssh.com"
                )),
            ))
        }
        HardlinkOutcome::Refused { detail, err } => {
            remove_temp_best_effort(sftp, tmp).await;
            if is_retryable_sftp_error(&err) {
                return Err(sftp_retry_error("hardlink", path, err));
            }
            // Advertised, but refused for a target that does not exist, in a
            // directory the temp was just written to: the server cannot link.
            Err(RetryError::permanent(
                VykarError::ConditionalWriteUnsupported(format!(
                    "SFTP server {server} refuses hardlink@openssh.com: {detail}"
                )),
            ))
        }
        // No answer: the link may or may not exist. The next attempt removes
        // this temp, and a retry that finds the target reports AlreadyExists.
        HardlinkOutcome::Transport { detail } => Err(RetryError::transient(VykarError::Other(
            format!("SFTP hardlink '{tmp}' -> '{path}': {detail}"),
        ))),
    }
}
