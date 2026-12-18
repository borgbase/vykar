use std::cell::RefCell;
use std::collections::HashSet;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use russh::keys::load_public_key;
use russh_sftp::protocol::OpenFlags;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::RetryConfig;
use crate::conditional::Verifier;
use crate::{ConditionalSupport, ConditionalWrite, Created, ListedObject, StorageBackend};
use vykar_types::cancel::CancelToken;
use vykar_types::error::{Result, VykarError};

use super::runtime::ASYNC_RUNTIME;

mod connect;
mod ops;
mod pool;

use connect::{SftpConnectParams, expand_tilde_path, resolve_known_hosts_path};
use ops::{
    atomic_put, io_retry_error, is_not_found, list_recursive, put_if_absent_once,
    remove_temp_best_effort, server_now, sftp_retry_error, temp_path_for, validate_range_length,
    walk_repo_files,
};
use pool::ConnPoolState;

/// Connection timeout for SSH handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Inactivity timeout for established SSH sessions.
const INACTIVITY_TIMEOUT: Duration = Duration::from_secs(300);

/// Default number of pooled SFTP connections.
const DEFAULT_SFTP_MAX_CONNECTIONS: usize = 4;

/// Hard upper bound for pooled SFTP connections.
const MAX_SFTP_MAX_CONNECTIONS: usize = 32;

/// Safety cap for one `get_range` request.
const MAX_GET_RANGE_BYTES: u64 = 1024 * 1024 * 1024;

/// Default per-request SFTP timeout in seconds.
/// Generous enough for slow/congested links, but still detects dead connections.
const DEFAULT_SFTP_TIMEOUT_SECS: u64 = 30;

/// Minimum per-request SFTP timeout in seconds.
/// Prevents accidental zero/near-zero values that would cause immediate timeouts.
const MIN_SFTP_TIMEOUT_SECS: u64 = 5;

/// Maximum per-request SFTP timeout in seconds (5 minutes).
/// Prevents a single stuck request from blocking retries for an unreasonable time.
const MAX_SFTP_TIMEOUT_SECS: u64 = 300;

/// Upper bound on best-effort cleanup of a temp file after a failed upload.
/// The connection may already be dead; the compact sweep removes leftovers.
const TEMP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// SSH keepalive interval. Detects dead connections within ~90s (30s × max 3)
/// and keeps NAT mappings alive.
const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Unacknowledged SFTP WRITE requests per upload. With
/// `SFTP_MAX_WRITE_PACKET_LEN` this keeps 2 MiB in flight, matching the
/// 2 MiB channel window OpenSSH grants, so uploads run at window / RTT per
/// connection. The library default (16) caps them at 512 KiB / RTT.
const SFTP_MAX_CONCURRENT_WRITES: usize = 64;

/// Framed size of one SFTP WRITE. 32 KiB is the size every server must
/// accept; for servers that do not advertise `limits@openssh.com` the
/// library caps a larger value only at its own 256 KiB packet limit.
const SFTP_MAX_WRITE_PACKET_LEN: u32 = 32 * 1024;

/// Multiplier on `sftp_timeout` for the pipelined WRITEs of an upload. A
/// request's deadline starts when it is queued, so a WRITE waits behind the
/// whole pipeline. Scaling by the same factor as the depth (64 vs the
/// library's 16) keeps the slowest workable link where it was.
const SFTP_WRITE_TIMEOUT_FACTOR: u64 = 4;

#[derive(Debug)]
struct RetryError {
    err: VykarError,
    retryable: bool,
}

type RetryResult<T> = std::result::Result<T, RetryError>;

impl RetryError {
    fn transient(err: VykarError) -> Self {
        Self {
            err,
            retryable: true,
        }
    }

    fn permanent(err: VykarError) -> Self {
        Self {
            err,
            retryable: false,
        }
    }
}

/// SFTP storage backend using `russh` + `russh-sftp`.
///
/// Connections are established lazily and managed by a bounded pool to allow
/// concurrent transfers.
pub struct SftpBackend {
    params: SftpConnectParams,
    pool: Mutex<ConnPoolState>,
    pool_ready: Condvar,
    max_connections: usize,
    retry: RetryConfig,
    /// See [`crate::StorageConfig::cancel`].
    cancel: CancelToken,
    /// Directories a put on this instance found or created. Nothing in
    /// production decides by it since `create_dir` became a no-op (a put
    /// always passes its parent to the upload, which creates it when the
    /// OPEN fails); the tests' `mkdir` helper reads it.
    known_dirs: Mutex<HashSet<String>>,
    /// Cache of the put-if-absent check.
    cond: Verifier,
}

impl SftpBackend {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        host: &str,
        user: Option<&str>,
        port: Option<u16>,
        root: &str,
        key_path: Option<&str>,
        agent_socket: Option<&str>,
        known_hosts_path: Option<&str>,
        max_connections: Option<usize>,
        sftp_timeout_secs: Option<u64>,
        retry: RetryConfig,
    ) -> Result<Self> {
        let key_path = key_path.map(expand_tilde_path);
        // Like OpenSSH's IdentityFile, sftp_key may name the public half of an agent-held key.
        // A `.pub` that fails to load must not fall through to the private-key path.
        let agent_key = match key_path.as_deref() {
            Some(p) if p.extension().is_some_and(|e| e == "pub") => {
                Some(load_public_key(p).map_err(|e| {
                    VykarError::Other(format!("load SSH public key {}: {e}", p.display()))
                })?)
            }
            Some(p) => load_public_key(p).ok(),
            None => None,
        };
        let user = user
            .map(|u| u.to_string())
            .unwrap_or_else(|| std::env::var("USER").unwrap_or_else(|_| "unknown".into()));
        let known_hosts_path = resolve_known_hosts_path(known_hosts_path)?;
        let requested_max_connections = max_connections;
        let max_connections = normalize_max_connections(requested_max_connections);

        if let Some(requested) = requested_max_connections
            && requested != max_connections
        {
            tracing::warn!(
                requested,
                effective = max_connections,
                "adjusted max_connections to supported range"
            );
        }

        let effective_timeout = normalize_sftp_timeout(sftp_timeout_secs);
        if let Some(requested) = sftp_timeout_secs
            && requested != effective_timeout
        {
            tracing::warn!(
                requested,
                effective = effective_timeout,
                "adjusted sftp_timeout to supported range"
            );
        }
        tracing::debug!(
            sftp_timeout_secs = effective_timeout,
            "SFTP session timeout"
        );

        Ok(Self {
            params: SftpConnectParams {
                host: host.to_string(),
                port: port.unwrap_or(22),
                user,
                key_path,
                agent_key,
                agent_socket: agent_socket.map(expand_tilde_path),
                root: normalize_root(root),
                known_hosts_path,
                sftp_timeout_secs: effective_timeout,
            },
            pool: Mutex::new(ConnPoolState::default()),
            pool_ready: Condvar::new(),
            max_connections,
            retry,
            cancel: CancelToken::new(),
            known_dirs: Mutex::new(HashSet::new()),
            cond: Verifier::new(),
        })
    }

    /// Observe `cancel` in retry waits and abandon reads in flight when it
    /// fires; see [`crate::StorageConfig::cancel`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// Run one request future on the SFTP runtime. With `abortable`, a cancel
    /// that arrives while it runs drops the future and yields
    /// `RetryError::permanent(VykarError::Interrupted)`. The connection then
    /// has an unanswered request and must be discarded (`retry_op` does
    /// this). A request started after the cancel runs to completion, because
    /// cleanup after an interrupt must still reach the server. Only reads and
    /// the connect are abortable: an abandoned write leaves its outcome
    /// unknown.
    fn block_on_op<T>(
        &self,
        abortable: bool,
        fut: impl Future<Output = RetryResult<T>>,
    ) -> RetryResult<T> {
        if !abortable || self.cancel.is_cancelled() {
            return ASYNC_RUNTIME.block_on(fut);
        }
        ASYNC_RUNTIME.block_on(async {
            let mut fut = std::pin::pin!(fut);
            let mut stop = std::pin::pin!(self.cancel.cancelled());
            std::future::poll_fn(|cx| {
                // The request first, so one that completed in the same
                // wake-up wins over the cancel.
                if let std::task::Poll::Ready(r) = fut.as_mut().poll(cx) {
                    return std::task::Poll::Ready(r);
                }
                if stop.as_mut().poll(cx).is_ready() {
                    return std::task::Poll::Ready(Err(RetryError::permanent(
                        VykarError::Interrupted,
                    )));
                }
                std::task::Poll::Pending
            })
            .await
        })
    }

    /// Full remote path for a given key.
    fn full_path(&self, key: &str) -> String {
        join_root_key(&self.params.root, key)
    }

    /// Check if a directory is in the known-dirs cache.
    fn is_known_dir(&self, dir: &str) -> bool {
        self.known_dirs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(dir)
    }

    /// Mark a directory (and all its ancestors) as known.
    fn mark_dir_known(&self, dir: &str) {
        let mut known = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
        let mut current = String::new();
        for component in dir.split('/') {
            if component.is_empty() {
                current.push('/');
                continue;
            }
            if current.is_empty() || current == "/" {
                current = format!("{current}{component}");
            } else {
                current = format!("{current}/{component}");
            }
            known.insert(current.clone());
        }
    }
}

/// Normalize the configured SFTP root.
fn normalize_root(root: &str) -> String {
    let root = root.trim_matches('/');
    if root.is_empty() {
        "/".to_string()
    } else {
        format!("/{root}")
    }
}

fn normalize_max_connections(requested: Option<usize>) -> usize {
    requested
        .unwrap_or(DEFAULT_SFTP_MAX_CONNECTIONS)
        .clamp(1, MAX_SFTP_MAX_CONNECTIONS)
}

fn normalize_sftp_timeout(requested: Option<u64>) -> u64 {
    requested
        .unwrap_or(DEFAULT_SFTP_TIMEOUT_SECS)
        .clamp(MIN_SFTP_TIMEOUT_SECS, MAX_SFTP_TIMEOUT_SECS)
}

/// Join two POSIX path segments with `/`. Never uses `std::path::Path`,
/// so the result is always `/`-separated regardless of host OS.
fn posix_join(base: &str, child: &str) -> String {
    let base = base.trim_end_matches('/');
    let base = if base.is_empty() { "/" } else { base };
    let child = child.trim_start_matches('/');
    if child.is_empty() {
        return base.to_string();
    }
    if base == "/" {
        return format!("/{child}");
    }
    format!("{base}/{child}")
}

fn join_root_key(root: &str, key: &str) -> String {
    posix_join(root, key)
}

impl SftpBackend {
    /// The unverified put-if-absent primitive, with `put_slice`'s path, parent
    /// creation and previous-temp cleanup. Needs `hardlink@openssh.com`, not
    /// `posix-rename`. Not abortable in flight: it writes.
    fn put_if_absent_raw(&self, key: &str, data: &[u8]) -> Result<Created> {
        let path = self.full_path(key);
        let parent = path
            .rsplit_once('/')
            .map(|(p, _)| p)
            .filter(|p| !p.is_empty());
        // The parent goes to the upload even when cached as known: it is only
        // used if the open fails, which also recovers a directory deleted
        // server-side since. The cache just saves re-marking.
        let ensure_parent = parent.filter(|p| !self.is_known_dir(p));
        let server = format!("{}:{}", self.params.host, self.params.port);
        let prev_tmp: RefCell<Option<String>> = RefCell::new(None);
        let created = self.retry_op(&format!("PUT_IF_ABSENT {key}"), |sftp| {
            let tmp = temp_path_for(&path);
            let prev = prev_tmp.replace(Some(tmp.clone()));
            ASYNC_RUNTIME.block_on(async {
                if let Some(prev) = prev {
                    remove_temp_best_effort(sftp, &prev).await;
                }
                put_if_absent_once(
                    sftp,
                    &path,
                    &tmp,
                    parent,
                    data,
                    self.params.sftp_timeout_secs,
                    &server,
                )
                .await
            })
        })?;
        if let Some(parent) = ensure_parent {
            self.mark_dir_known(parent);
        }
        Ok(created)
    }

    fn put_slice(&self, key: &str, data: &[u8]) -> Result<()> {
        let path = self.full_path(key);
        let parent = path
            .rsplit_once('/')
            .map(|(p, _)| p)
            .filter(|p| !p.is_empty());
        // The parent goes to the upload even when cached as known: it is only
        // used if the open fails, which also recovers a directory deleted
        // server-side since. The cache just saves re-marking.
        let ensure_parent = parent.filter(|p| !self.is_known_dir(p));
        // Temp name of the previous attempt. Its own cleanup ran on a session
        // that may have been dead, and a rename with no reply leaves the temp
        // by design, so the next attempt retries the removal on its fresh
        // connection. A temp left by the final attempt waits for compact.
        let prev_tmp: RefCell<Option<String>> = RefCell::new(None);
        self.retry_op(&format!("PUT {key}"), |sftp| {
            let tmp = temp_path_for(&path);
            let prev = prev_tmp.replace(Some(tmp.clone()));
            let renamed = ASYNC_RUNTIME.block_on(async {
                if let Some(prev) = prev {
                    remove_temp_best_effort(sftp, &prev).await;
                }
                atomic_put(
                    sftp,
                    &path,
                    &tmp,
                    parent,
                    data,
                    self.params.sftp_timeout_secs,
                )
                .await
            })?;
            if renamed {
                Ok(())
            } else {
                Err(RetryError::permanent(VykarError::UnsupportedBackend(
                    format!(
                        "SFTP server {}:{} does not support posix-rename@openssh.com, which \
                         vykar requires for atomic uploads (OpenSSH's sftp-server provides it)",
                        self.params.host, self.params.port
                    ),
                )))
            }
        })?;
        if let Some(parent) = ensure_parent {
            self.mark_dir_known(parent);
        }
        Ok(())
    }
}

impl StorageBackend for SftpBackend {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let path = self.full_path(key);
        self.retry_op(&format!("GET {key}"), |sftp| {
            self.block_on_op(true, async {
                let mut file = match sftp.open(&path).await {
                    Ok(f) => f,
                    Err(e) if is_not_found(&e) => return Ok(None),
                    Err(e) => return Err(sftp_retry_error("open", &path, e)),
                };

                let mut buf = Vec::new();
                file.read_to_end(&mut buf)
                    .await
                    .map_err(|e| io_retry_error("read", &path, e))?;
                Ok(Some(buf))
            })
        })
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.put_slice(key, data)
    }

    fn delete(&self, key: &str) -> Result<()> {
        let path = self.full_path(key);
        self.retry_op(&format!("DELETE {key}"), |sftp| {
            ASYNC_RUNTIME.block_on(async {
                match sftp.remove_file(&path).await {
                    Ok(()) => Ok(()),
                    Err(e) if is_not_found(&e) => Ok(()),
                    Err(e) => Err(sftp_retry_error("delete", &path, e)),
                }
            })
        })
    }

    fn exists(&self, key: &str) -> Result<bool> {
        let path = self.full_path(key);
        self.retry_op(&format!("EXISTS {key}"), |sftp| {
            self.block_on_op(true, async {
                match sftp.metadata(&path).await {
                    Ok(_) => Ok(true),
                    Err(e) if is_not_found(&e) => Ok(false),
                    Err(e) => Err(sftp_retry_error("stat", &path, e)),
                }
            })
        })
    }

    fn size(&self, key: &str) -> Result<Option<u64>> {
        let path = self.full_path(key);
        self.retry_op(&format!("SIZE {key}"), |sftp| {
            self.block_on_op(true, async {
                match sftp.metadata(&path).await {
                    Ok(meta) => match meta.size {
                        Some(sz) => Ok(Some(sz)),
                        None => Err(RetryError::permanent(VykarError::Other(format!(
                            "SFTP stat '{path}': server did not return file size"
                        )))),
                    },
                    Err(e) if is_not_found(&e) => Ok(None),
                    Err(e) => Err(sftp_retry_error("stat", &path, e)),
                }
            })
        })
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .list_sized(prefix)?
            .into_iter()
            .map(|o| o.key)
            .collect())
    }

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        let path = self.full_path(key);
        self.retry_op(&format!("GET_RANGE {key}"), |sftp| {
            self.block_on_op(true, async {
                let requested_len = validate_range_length(length)?;

                let mut file = match sftp.open_with_flags(&path, OpenFlags::READ).await {
                    Ok(f) => f,
                    Err(e) if is_not_found(&e) => return Ok(None),
                    Err(e) => return Err(sftp_retry_error("open", &path, e)),
                };

                file.seek(std::io::SeekFrom::Start(offset))
                    .await
                    .map_err(|e| io_retry_error("seek", &path, e))?;

                let mut buf = vec![0u8; requested_len];
                let mut total = 0;
                while total < buf.len() {
                    match file
                        .read(buf.get_mut(total..).expect("total <= buf.len()"))
                        .await
                    {
                        Ok(0) => break,
                        Ok(n) => total += n,
                        Err(e) => return Err(io_retry_error("read_range", &path, e)),
                    }
                }
                buf.truncate(total);
                if total != requested_len {
                    return Err(RetryError::permanent(VykarError::Other(format!(
                        "short read on {key} at offset {offset}: expected {length} bytes, got {total}"
                    ))));
                }
                Ok(Some(buf))
            })
        })
    }

    /// No request: a write creates its missing parent directories itself
    /// (`ops::create_temp`: the OPEN fails, `mkdir_p`, OPEN again), and every read
    /// and listing treats a missing directory as absent or empty. Init used to
    /// create 261 directories here, one MKDIR each.
    fn create_dir(&self, _key: &str) -> Result<()> {
        Ok(())
    }

    fn put_owned(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.put_slice(key, &data)
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let dir_path = self.full_path(prefix);
        let root = self.params.root.clone();
        self.retry_op(&format!("LIST {prefix}"), |sftp| {
            self.block_on_op(true, list_recursive(sftp, &dir_path, &root, false))
        })
    }

    fn list_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let dir_path = self.full_path(prefix);
        let root = self.params.root.clone();
        self.retry_op(&format!("LIST {prefix}"), |sftp| {
            self.block_on_op(true, list_recursive(sftp, &dir_path, &root, true))
        })
    }

    fn remove_stale_temp_files(&self, older_than: Duration) -> Result<usize> {
        let root = self.params.root.clone();
        let removed = std::sync::atomic::AtomicUsize::new(0);
        self.retry_op("SWEEP temp files", |sftp| {
            ASYNC_RUNTIME.block_on(async {
                // Ages are measured against the server's clock: comparing a
                // server mtime with the client clock deletes live temps when
                // the client runs ahead.
                let cutoff_clock = if older_than.is_zero() {
                    None
                } else {
                    match server_now(sftp, &root).await? {
                        Some(now) => Some(now),
                        None => {
                            tracing::debug!("SFTP server returned no mtime; skipping temp sweep");
                            return Ok(());
                        }
                    }
                };
                let mut stale = Vec::new();
                walk_repo_files(sftp, &root, |key, meta| {
                    if !vykar_protocol::is_repo_temp_file(key) {
                        return;
                    }
                    let stale_entry = match cutoff_clock {
                        None => true,
                        Some(now) => meta
                            .modified()
                            .is_ok_and(|modified| crate::is_stale(now, modified, older_than)),
                    };
                    if stale_entry {
                        stale.push(key.to_string());
                    }
                })
                .await?;
                for key in stale {
                    let path = join_root_key(&root, &key);
                    match sftp.remove_file(&path).await {
                        Ok(()) => {
                            removed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        Err(e) if is_not_found(&e) => {}
                        // The server refused (e.g. permissions): one stuck
                        // file must not fail the sweep, and with it
                        // delete-repo. Transport errors still retry.
                        Err(russh_sftp::client::error::Error::Status(status)) => {
                            tracing::warn!(path = %path, "cannot remove temp file: {status:?}");
                        }
                        Err(e) => return Err(sftp_retry_error("delete", &path, e)),
                    }
                }
                Ok(())
            })
        })?;
        Ok(removed.into_inner())
    }

    fn profile(&self) -> crate::BackendProfile {
        crate::BackendProfile {
            local: false,
            staged_put: false,
            // Deliberately exceeds the pool; extra requests wait for a connection.
            request_width: crate::remote_request_width(Some(self.max_connections)),
            // The pool size: each transfer holds one pooled session.
            transfer_width: self.max_connections,
            // Not measured over SFTP: one reader per pooled session.
            restore_width: self.max_connections,
        }
    }

    /// `Some` until a check on this instance concludes `Unsupported`: whether
    /// the server offers `hardlink@openssh.com` is only known per connection,
    /// so `verify()` decides.
    fn conditional(&self) -> Option<&dyn ConditionalWrite> {
        (!self.cond.refused()).then_some(self as &dyn ConditionalWrite)
    }

    crate::unsupported_server_ops!(except[remove_stale_temp_files, conditional]);
}

impl ConditionalWrite for SftpBackend {
    fn put_if_absent(&self, key: &str, data: &[u8]) -> Result<Created> {
        self.cond.put_if_absent(
            "SFTP",
            self,
            &|k, d| self.put_if_absent_raw(k, d),
            key,
            data,
        )
    }

    /// A server that advertises `hardlink@openssh.com` but refuses a link
    /// into a directory just written to (the target staying absent) counts as
    /// not offering it: the capability is then off for this backend instance.
    fn verify(&self) -> Result<ConditionalSupport> {
        self.cond.verify(self, &|k, d| self.put_if_absent_raw(k, d))
    }

    fn verify_at_init(&self) -> Result<ConditionalSupport> {
        self.cond
            .verify_at_init(self, &|k, d| self.put_if_absent_raw(k, d))
    }
}

#[cfg(test)]
mod fault_server;

#[cfg(any(test, feature = "testing"))]
pub(crate) mod probe;

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    use super::connect::pageant_running;
    use super::connect::{auth_with_agent, sftp_session_config};
    use super::ops::mkdir_p;
    use super::pool::{RetryState, record_pool_wait, record_transient};
    use super::*;
    use russh::keys::PrivateKey;
    use russh_sftp::client::Config as SftpConfig;
    use std::time::{Instant, SystemTime};

    #[test]
    fn test_normalize_root() {
        assert_eq!(normalize_root(""), "/");
        assert_eq!(normalize_root("/"), "/");
        assert_eq!(normalize_root("backups/vykar"), "/backups/vykar");
        assert_eq!(normalize_root("/backups/vykar/"), "/backups/vykar");
    }

    #[test]
    fn test_posix_join() {
        // Basic joins
        assert_eq!(posix_join("/repo", "keys/repokey"), "/repo/keys/repokey");
        assert_eq!(
            posix_join("/repo", "packs/ab/deadbeef"),
            "/repo/packs/ab/deadbeef"
        );

        // Trailing/leading slash normalization
        assert_eq!(posix_join("/repo/", "keys"), "/repo/keys");
        assert_eq!(posix_join("/repo", "/keys"), "/repo/keys");
        assert_eq!(posix_join("/repo/", "/keys"), "/repo/keys");

        // Empty child returns base unchanged
        assert_eq!(posix_join("/repo", ""), "/repo");

        // Root-only base preserves "/" when child is empty
        assert_eq!(posix_join("/", ""), "/");
        assert_eq!(posix_join("/", "config"), "/config");

        // Never produces backslashes (the actual bug)
        let result = posix_join("/repo", "packs/ab/deadbeef");
        assert!(
            !result.contains('\\'),
            "posix_join must never produce backslashes: {result}"
        );
    }

    #[test]
    fn test_join_root_key() {
        assert_eq!(join_root_key("/", "packs/abc"), "/packs/abc");
        assert_eq!(join_root_key("/repo", "packs/abc"), "/repo/packs/abc");
        assert_eq!(join_root_key("/repo", "/packs/abc"), "/repo/packs/abc");
        // Root-only repo with empty key (e.g. list("") on SFTP root)
        assert_eq!(join_root_key("/", ""), "/");
    }

    #[test]
    fn test_normalize_max_connections() {
        assert_eq!(
            normalize_max_connections(None),
            DEFAULT_SFTP_MAX_CONNECTIONS
        );
        assert_eq!(normalize_max_connections(Some(0)), 1);
        assert_eq!(normalize_max_connections(Some(4)), 4);
        assert_eq!(
            normalize_max_connections(Some(99)),
            MAX_SFTP_MAX_CONNECTIONS
        );
    }

    #[test]
    fn profile_width_is_three_per_connection() {
        // Construction is lazy: no connection is made.
        let backend = SftpBackend::new(
            "127.0.0.1",
            Some("vykar"),
            None,
            "/repo",
            None,
            None,
            Some("/nonexistent/known_hosts"),
            Some(4),
            None,
            RetryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            backend.profile(),
            crate::BackendProfile {
                local: false,
                staged_put: false,
                request_width: 12,
                transfer_width: 4,
                restore_width: 4,
            }
        );
    }

    #[test]
    fn test_validate_range_length_limit() {
        assert!(validate_range_length(1024).is_ok());
        assert!(validate_range_length(MAX_GET_RANGE_BYTES).is_ok());
        assert!(validate_range_length(MAX_GET_RANGE_BYTES + 1).is_err());
    }

    #[test]
    fn test_normalize_sftp_timeout() {
        assert_eq!(normalize_sftp_timeout(None), DEFAULT_SFTP_TIMEOUT_SECS);
        assert_eq!(normalize_sftp_timeout(Some(0)), MIN_SFTP_TIMEOUT_SECS);
        assert_eq!(normalize_sftp_timeout(Some(1)), MIN_SFTP_TIMEOUT_SECS);
        assert_eq!(normalize_sftp_timeout(Some(60)), 60);
        assert_eq!(normalize_sftp_timeout(Some(300)), MAX_SFTP_TIMEOUT_SECS);
        assert_eq!(normalize_sftp_timeout(Some(9999)), MAX_SFTP_TIMEOUT_SECS);
    }

    #[test]
    fn test_io_retry_error_other_is_retryable() {
        // russh-sftp collapses non-timeout SFTP errors into ErrorKind::Other
        let err = std::io::Error::other("Timeout");
        let retry = io_retry_error("write", "/test/path", err);
        assert!(retry.retryable, "ErrorKind::Other should be retryable");
    }

    /// russh-sftp 3.0 maps its `Timeout` error to `ErrorKind::TimedOut`,
    /// where 2.x collapsed it into `Other`. Both are retryable, so the
    /// upgrade did not silently make a transient timeout permanent.
    #[test]
    fn test_io_retry_error_timed_out_is_retryable() {
        let err = std::io::Error::from(std::io::ErrorKind::TimedOut);
        let retry = io_retry_error("read", "/test/path", err);
        assert!(retry.retryable, "ErrorKind::TimedOut should be retryable");
    }

    #[test]
    fn test_io_retry_error_permission_denied_is_not_retryable() {
        let err = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied");
        let retry = io_retry_error("write", "/test/path", err);
        assert!(!retry.retryable, "PermissionDenied should not be retryable");
    }

    #[test]
    fn record_pool_wait_under_limit_continues() {
        let mut state = RetryState::default();
        for i in 1..30 {
            assert!(!record_pool_wait(&mut state, 30));
            assert_eq!(state.pool_waits_used, i);
            assert_eq!(state.transport_retries_used, 0);
        }
    }

    #[test]
    fn record_pool_wait_at_limit_signals_wedged() {
        let mut state = RetryState {
            transport_retries_used: 0,
            pool_waits_used: 29,
        };
        assert!(record_pool_wait(&mut state, 30));
        assert_eq!(state.pool_waits_used, 30);
        assert_eq!(state.transport_retries_used, 0);
    }

    #[test]
    fn record_transient_under_budget_increments_and_continues() {
        let mut state = RetryState::default();
        for i in 1..=5 {
            assert!(!record_transient(&mut state, 5));
            assert_eq!(state.transport_retries_used, i);
        }
    }

    #[test]
    fn record_transient_at_budget_returns_exhausted_without_increment() {
        let mut state = RetryState {
            transport_retries_used: 5,
            pool_waits_used: 0,
        };
        assert!(record_transient(&mut state, 5));
        assert_eq!(state.transport_retries_used, 5);
    }

    #[test]
    fn pool_waits_do_not_consume_transport_budget() {
        let mut state = RetryState::default();
        // Interleave many pool waits with the transport retries.
        for _ in 0..10 {
            assert!(!record_pool_wait(&mut state, 30));
            assert_eq!(state.transport_retries_used, 0);
        }
        // The full transport budget is still available.
        for i in 1..=5 {
            assert!(!record_transient(&mut state, 5));
            assert_eq!(state.transport_retries_used, i);
        }
        // More pool waits in the middle do not free transport slots.
        for _ in 0..5 {
            assert!(!record_pool_wait(&mut state, 30));
        }
        // The 6th transient attempt exhausts the budget.
        assert!(record_transient(&mut state, 5));
    }

    // ── Atomic upload against an in-process server with injected faults ──

    use fault_server::FaultServer;
    use std::sync::atomic::Ordering;

    fn read(server: &FaultServer, key: &str) -> Vec<u8> {
        std::fs::read(server.path(key)).unwrap()
    }

    #[test]
    fn reads_work_without_posix_rename_but_put_refuses() {
        let server = FaultServer::start();
        backend_put_seed(&server);
        server
            .faults
            .hide_posix_rename
            .store(true, Ordering::SeqCst);
        let backend = server.backend(3);

        assert_eq!(backend.get("index").unwrap().unwrap(), b"old index");
        assert_eq!(backend.list("").unwrap(), vec!["index".to_string()]);
        assert!(backend.exists("index").unwrap());
        assert_eq!(backend.size("index").unwrap(), Some(9));

        let err = backend.put("index", b"new").unwrap_err();
        assert!(matches!(err, VykarError::UnsupportedBackend(_)), "{err}");
        assert!(err.to_string().contains("posix-rename"), "{err}");
        assert_eq!(read(&server, "index"), b"old index");
        assert!(server.temps_next_to("index").is_empty());
    }

    #[test]
    fn is_stale_uses_given_clock() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let hour = Duration::from_secs(3600);
        assert!(crate::is_stale(now, now - hour, hour));
        assert!(crate::is_stale(now, now - 2 * hour, hour));
        assert!(!crate::is_stale(
            now,
            now - hour + Duration::from_secs(1),
            hour
        ));
        assert!(
            !crate::is_stale(now, now + hour, hour),
            "future mtime is never stale"
        );
        assert!(crate::is_stale(now, now, Duration::ZERO));
    }

    #[test]
    fn sweep_uses_server_clock_not_client_clock() {
        let server = FaultServer::start();
        // Server clock two hours behind the client: by the client clock a
        // fresh temp would look two hours old.
        server.faults.mtime_skew_secs.store(-7200, Ordering::SeqCst);
        std::fs::write(server.path(".tmp.index.0123456789abcdef"), b"live").unwrap();

        let backend = server.backend(0);
        assert_eq!(
            backend
                .remove_stale_temp_files(Duration::from_secs(3600))
                .unwrap(),
            0
        );
        assert_eq!(
            server.temps_next_to("index"),
            vec![".tmp.index.0123456789abcdef".to_string()],
            "live temp kept and probe removed"
        );
    }

    #[test]
    fn put_replaces_existing_object_without_debris() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        backend.put("index", b"old index").unwrap();
        backend.put("index", b"new index bytes").unwrap();
        backend
            .put_owned("packs/ab/abcd", vec![7; 100_000])
            .unwrap();

        assert_eq!(read(&server, "index"), b"new index bytes");
        assert_eq!(read(&server, "packs/ab/abcd"), vec![7; 100_000]);
        assert!(server.temps_next_to("index").is_empty());
        assert!(server.temps_next_to("packs/ab/abcd").is_empty());
        assert_eq!(backend.get("index").unwrap().unwrap(), b"new index bytes");
    }

    #[test]
    fn refused_rename_keeps_old_object_and_removes_temp() {
        let server = FaultServer::start();
        let backend = server.backend(3);
        backend.put("index", b"old index").unwrap();

        server.faults.refuse_rename.store(true, Ordering::SeqCst);
        assert!(backend.put("index", b"new index").is_err());

        assert_eq!(read(&server, "index"), b"old index");
        assert!(server.temps_next_to("index").is_empty());
    }

    #[test]
    fn lost_rename_reply_is_retried_to_success() {
        let server = FaultServer::start();
        let backend = server.backend(3);
        backend.put("index", b"old index").unwrap();

        server
            .faults
            .drop_rename_reply_once
            .store(true, Ordering::SeqCst);
        backend.put("index", b"new index").unwrap();

        assert_eq!(read(&server, "index"), b"new index");
        // One rename whose reply was lost, one from the retry, plus the seed.
        assert_eq!(server.faults.renames.load(Ordering::SeqCst), 3);
        assert!(server.temps_next_to("index").is_empty());
    }

    #[test]
    fn dropped_connection_mid_write_leaves_destination_untouched() {
        let server = FaultServer::start();
        backend_put_seed(&server);

        server
            .faults
            .drop_on_write_once
            .store(true, Ordering::SeqCst);
        let backend = server.backend(0);
        assert!(backend.put("index", b"new index").is_err());

        assert_eq!(read(&server, "index"), b"old index");
        let temps = server.temps_next_to("index");
        assert_eq!(temps.len(), 1, "{temps:?}");
        assert!(temps[0].starts_with(".tmp.index."), "{temps:?}");

        // Listing hides the debris; the sweep removes it.
        let backend = server.backend(0);
        let listed = backend.list_sized("").unwrap();
        assert_eq!(
            listed,
            vec![ListedObject {
                key: "index".into(),
                size: Some(9),
                mtime: None,
            }]
        );
        assert_eq!(
            backend
                .remove_stale_temp_files(Duration::from_secs(3600))
                .unwrap(),
            0,
            "fresh debris is kept"
        );
        assert_eq!(backend.remove_stale_temp_files(Duration::ZERO).unwrap(), 1);
        assert!(server.temps_next_to("index").is_empty());
        assert_eq!(read(&server, "index"), b"old index");
    }

    #[test]
    fn retry_removes_temp_left_by_dropped_connection() {
        let server = FaultServer::start();
        backend_put_seed(&server);

        server
            .faults
            .drop_on_write_once
            .store(true, Ordering::SeqCst);
        let backend = server.backend(3);
        backend.put("index", b"new index").unwrap();

        assert_eq!(read(&server, "index"), b"new index");
        assert!(server.temps_next_to("index").is_empty());
    }

    #[test]
    fn sweep_leaves_foreign_directories_alone() {
        let server = FaultServer::start();
        backend_put_seed(&server);
        let foreign = server.path("other-app/.tmp.cache");
        std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
        std::fs::write(&foreign, b"x").unwrap();
        std::fs::create_dir_all(server.path("packs/ab")).unwrap();
        std::fs::write(server.path("packs/ab/.tmp.x.0"), b"x").unwrap();

        let backend = server.backend(0);
        assert_eq!(backend.remove_stale_temp_files(Duration::ZERO).unwrap(), 1);
        assert!(foreign.exists());
        assert!(server.temps_next_to("packs/ab/x").is_empty());
    }

    #[test]
    fn session_config_pipelines_two_mib_of_writes() {
        let cfg = sftp_session_config(42);
        assert_eq!(cfg.request_timeout_secs, 42);
        assert_eq!(cfg.max_concurrent_writes, 64);
        assert_eq!(cfg.max_write_packet_len, 32 * 1024);
        let in_flight = cfg.max_concurrent_writes as u64 * u64::from(cfg.max_write_packet_len);
        assert_eq!(
            in_flight,
            2 * 1024 * 1024,
            "in-flight upload bytes per connection match OpenSSH's channel window"
        );
        assert_eq!(
            in_flight / SFTP_WRITE_TIMEOUT_FACTOR,
            16 * 32 * 1024,
            "a queued WRITE gets the same byte budget per sftp_timeout as at the library default"
        );
        let lib = SftpConfig::default();
        assert_eq!(cfg.max_concurrent_reads, lib.max_concurrent_reads);
        assert_eq!(cfg.max_packet_len, lib.max_packet_len);
    }

    /// 3 MiB with a period that is not a power of two, so a WRITE applied at
    /// the wrong offset changes the bytes.
    fn patterned_payload() -> Vec<u8> {
        (0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn large_put_survives_deep_write_pipeline() {
        let server = FaultServer::start();
        let data = patterned_payload();
        let backend = server.backend(0);
        backend
            .put_owned("packs/ab/deadbeef", data.clone())
            .unwrap();

        assert_eq!(read(&server, "packs/ab/deadbeef"), data);
        assert!(server.temps_next_to("packs/ab/deadbeef").is_empty());
        // At least one WRITE per 32 KiB: the write size was not raised.
        let writes = server.faults.writes.load(Ordering::SeqCst);
        assert!(writes >= data.len().div_ceil(32 * 1024), "{writes} writes");
    }

    #[test]
    fn connection_drop_with_full_write_pipeline_retries_to_success() {
        let server = FaultServer::start();
        backend_put_seed(&server);
        let writes_now = server.faults.writes.load(Ordering::SeqCst);
        server
            .faults
            .drop_on_write_number
            .store(writes_now + 80, Ordering::SeqCst);

        let data = patterned_payload();
        let backend = server.backend(3);
        backend
            .put_owned("packs/ab/deadbeef", data.clone())
            .unwrap();

        assert_eq!(read(&server, "packs/ab/deadbeef"), data);
        assert!(server.temps_next_to("packs/ab/deadbeef").is_empty());
        assert_eq!(
            server.faults.drop_on_write_number.load(Ordering::SeqCst),
            0,
            "the fault fired"
        );
    }

    #[test]
    fn authenticates_with_ssh_agent() {
        use russh::keys::ssh_key::private::Ed25519Keypair;

        let server = FaultServer::start();
        let sock = server.start_agent();

        // No sftp_key: any agent key the server accepts.
        let backend = server.backend_with(0, None, Some(&sock));
        backend.put("index", b"no key").unwrap();
        assert_eq!(read(&server, "index"), b"no key");

        // A .pub sftp_key selects that agent key.
        let write_pub = |name: &str, key: PrivateKey| {
            let path = server.dir.path().join(name);
            std::fs::write(&path, key.public_key().to_openssh().unwrap()).unwrap();
            path
        };
        let held = write_pub("held.pub", fault_server::client_private_key());
        let absent = write_pub(
            "absent.pub",
            PrivateKey::from(Ed25519Keypair::from_seed(&[8; 32])),
        );

        let backend = server.backend_with(0, Some(&held), Some(&sock));
        backend.put("index", b"via agent").unwrap();
        assert_eq!(read(&server, "index"), b"via agent");

        // The agent holds an accepted key, but not the one named, so login fails.
        let err = server
            .backend_with(0, Some(&absent), Some(&sock))
            .get("index")
            .unwrap_err();
        assert!(err.to_string().contains("no accepted key"), "{err}");
    }

    #[test]
    #[ignore = "waits the full 30 s agent timeout"]
    fn ssh_agent_stall_times_out() {
        let server = FaultServer::start();
        let sock = server.start_agent();
        server.faults.stall_agent.store(true, Ordering::SeqCst);
        let backend = server.backend_with(0, None, Some(&sock));

        let result = ASYNC_RUNTIME.block_on(async {
            tokio::time::timeout(
                CONNECT_TIMEOUT + Duration::from_secs(5),
                SftpBackend::connect(&backend.params),
            )
            .await
        });
        let err = result
            .expect("agent authentication must have its own deadline")
            .err()
            .expect("a stalled agent must fail");
        assert!(err.retryable, "{err:?}");
        assert!(err.err.to_string().contains("timeout"), "{err:?}");
    }

    #[test]
    fn ssh_agent_disconnect_retries() {
        let server = FaultServer::start();
        let sock = server.start_agent();
        server.faults.drop_agent_once.store(true, Ordering::SeqCst);

        server
            .backend_with(1, None, Some(&sock))
            .put("index", b"retried agent")
            .unwrap();
        assert_eq!(read(&server, "index"), b"retried agent");
        assert!(!server.faults.drop_agent_once.load(Ordering::SeqCst));
    }

    /// Without SSH_AUTH_SOCK, the OpenSSH agent pipe or Pageant, there is no agent and auth
    /// falls back to key files, rather than failing with "early eof" from a Pageant stream.
    #[cfg(windows)]
    #[test]
    fn absent_windows_agent_falls_back_to_key_files() {
        let agent_present = std::env::var_os("SSH_AUTH_SOCK").is_some()
            || ASYNC_RUNTIME.block_on(pageant_running())
            || ASYNC_RUNTIME
                .block_on(russh::keys::agent::client::AgentClient::connect_named_pipe(
                    r"\\.\pipe\openssh-ssh-agent",
                ))
                .is_ok();
        if agent_present {
            eprintln!("skipped: an SSH agent is running");
            return;
        }
        let server = FaultServer::start();
        let params = server.backend_with(0, None, None).params;
        let mut conn = ASYNC_RUNTIME
            .block_on(SftpBackend::connect(&server.backend(0).params))
            .unwrap();
        assert!(
            !ASYNC_RUNTIME
                .block_on(auth_with_agent(&mut conn._session, &params, None))
                .unwrap()
        );
    }

    #[test]
    fn unreadable_pub_sftp_key_is_reported_as_public_key() {
        let dir = tempfile::tempdir().unwrap();
        let bad = dir.path().join("bad.pub");
        std::fs::write(&bad, "not a key\n").unwrap();
        for path in [bad, dir.path().join("missing.pub")] {
            let err = SftpBackend::new(
                "127.0.0.1",
                Some("vykar"),
                None,
                "/repo",
                path.to_str(),
                None,
                Some("/nonexistent/known_hosts"),
                Some(4),
                None,
                RetryConfig::default(),
            )
            .err()
            .expect("a .pub sftp_key that does not load must fail");
            assert!(err.to_string().contains("SSH public key"), "{err}");
        }
    }

    #[test]
    fn ssh_agent_auth_disconnect_is_permanent() {
        let server = FaultServer::start();
        let sock = server.start_agent();
        server
            .faults
            .disconnect_on_auth
            .store(true, Ordering::SeqCst);
        let backend = server.backend_with(0, None, Some(&sock));

        let err = ASYNC_RUNTIME
            .block_on(SftpBackend::connect(&backend.params))
            .err()
            .expect("a disconnect during agent auth must fail");
        assert!(!err.retryable, "{err:?}");
        assert!(err.err.to_string().contains("set sftp_key"), "{err:?}");
    }

    #[test]
    fn ssh_agent_connect_failure_retries_only_when_required() {
        let server = FaultServer::start();
        let sock = server.dir.path().join("no-agent.sock");
        let mut params = server.backend_with(0, None, Some(&sock)).params;
        let mut conn = ASYNC_RUNTIME
            .block_on(SftpBackend::connect(&server.backend(0).params))
            .unwrap();

        assert!(
            !ASYNC_RUNTIME
                .block_on(auth_with_agent(&mut conn._session, &params, None))
                .unwrap()
        );
        params.agent_key = Some(fault_server::client_private_key().public_key().clone());
        let err = ASYNC_RUNTIME
            .block_on(auth_with_agent(&mut conn._session, &params, None))
            .unwrap_err();
        assert!(err.retryable, "{err:?}");
    }

    fn backend_put_seed(server: &FaultServer) {
        server.backend(0).put("index", b"old index").unwrap();
    }

    const LONG_RETRY: crate::RetryConfig = crate::RetryConfig {
        max_retries: 5,
        retry_delay_ms: 60_000,
        retry_max_delay_ms: 60_000,
    };

    /// Far below the 60 s retry wait, loose enough for a loaded CI host.
    const CANCEL_BOUND: Duration = Duration::from_secs(5);

    fn wait_for(cond: impl Fn() -> bool) {
        let deadline = Instant::now() + CANCEL_BOUND;
        while !cond() {
            assert!(Instant::now() < deadline, "condition not reached");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn cancel_during_sftp_backoff_returns_interrupted() {
        let server = FaultServer::start();
        let token = CancelToken::new();
        let backend = server
            .backend_with_retry(LONG_RETRY)
            .with_cancel(token.clone());
        server
            .faults
            .drop_on_write_once
            .store(true, Ordering::SeqCst);

        std::thread::scope(|s| {
            let put = s.spawn(|| backend.put("snapshots/x", b"snapshot"));
            // The fault fired: the first attempt failed or is failing.
            wait_for(|| !server.faults.drop_on_write_once.load(Ordering::SeqCst));
            std::thread::sleep(Duration::from_millis(50));
            let cancelled_at = Instant::now();
            token.cancel();
            let err = put.join().unwrap().unwrap_err();
            let latency = cancelled_at.elapsed();
            assert!(matches!(err, VykarError::Interrupted), "{err}");
            assert!(latency < CANCEL_BOUND, "{latency:?}");
        });
    }

    #[test]
    fn cancel_abandons_inflight_sftp_read_and_frees_the_slot() {
        let server = FaultServer::start();
        let token = CancelToken::new();
        let backend = server
            .backend_with_retry(LONG_RETRY)
            .with_cancel(token.clone());
        server.faults.stat_delay_ms.store(60_000, Ordering::SeqCst);

        std::thread::scope(|s| {
            let exists = s.spawn(|| backend.exists("x"));
            wait_for(|| server.faults.stats.load(Ordering::SeqCst) >= 1);
            let cancelled_at = Instant::now();
            token.cancel();
            let err = exists.join().unwrap().unwrap_err();
            let latency = cancelled_at.elapsed();
            assert!(matches!(err, VykarError::Interrupted), "{err}");
            assert!(latency < CANCEL_BOUND, "{latency:?}");
        });

        // max_connections is 1: this only gets a connection if the abandoned
        // one released its slot, instead of waiting out the 60 s pool wait.
        server.faults.stat_delay_ms.store(0, Ordering::SeqCst);
        let started = Instant::now();
        assert!(!backend.exists("x").unwrap());
        assert!(started.elapsed() < CANCEL_BOUND, "{:?}", started.elapsed());
    }

    #[test]
    fn request_started_after_cancel_runs_to_completion() {
        let server = FaultServer::start();
        let token = CancelToken::new();
        let backend = server
            .backend_with_retry(LONG_RETRY)
            .with_cancel(token.clone());
        token.cancel();
        server.faults.stat_delay_ms.store(300, Ordering::SeqCst);

        let started = Instant::now();
        assert!(!backend.exists("x").unwrap());
        assert!(started.elapsed() >= Duration::from_millis(300));
    }
    // ── Put-if-absent (hardlink@openssh.com) and list_meta ──────────

    #[test]
    fn conformance_suite_passes() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        // Its own connection: `backend` builds a fresh `SftpBackend`.
        let second = server.backend(0);
        crate::conformance::run(
            &backend,
            &second,
            &crate::conformance::ConformanceOptions::default(),
        )
        .unwrap();
        // Every temp of the suite is gone.
        assert!(server.temps_next_to("sessions/x").is_empty());
    }

    /// Opt-in run against a real SFTP server (OpenSSH). Returns at once when
    /// `VYKAR_TEST_SFTP_URL` (`sftp://user@host[:port]/path`) is unset;
    /// `VYKAR_TEST_SFTP_KEY` and `VYKAR_TEST_SFTP_KNOWN_HOSTS` are optional.
    #[test]
    #[ignore = "set VYKAR_TEST_SFTP_URL to run against a real SFTP server"]
    fn conformance_real_sftp() {
        let Ok(url) = std::env::var("VYKAR_TEST_SFTP_URL") else {
            return;
        };
        let cfg = crate::StorageConfig {
            allow_insecure_http: false,
            region: None,
            access_key_id: None,
            secret_access_key: None,
            sftp_key: std::env::var("VYKAR_TEST_SFTP_KEY").ok(),
            sftp_agent: None,
            sftp_known_hosts: std::env::var("VYKAR_TEST_SFTP_KNOWN_HOSTS").ok(),
            max_connections: None,
            sftp_timeout: None,
            access_token: None,
            retry: crate::RetryConfig::default(),
            s3_soft_delete: false,
            s3_conditional_writes: crate::S3ConditionalWrites::Auto,
            cancel: CancelToken::new(),
            url,
        };
        let backend = crate::backend_from_config(&cfg).unwrap();
        let second = crate::backend_from_config(&cfg).unwrap();
        crate::conformance::run(
            &*backend,
            &*second,
            &crate::conformance::ConformanceOptions::default(),
        )
        .unwrap();
    }

    #[test]
    fn hidden_hardlink_makes_verify_unsupported() {
        let server = FaultServer::start();
        server.faults.hide_hardlink.store(true, Ordering::SeqCst);
        let backend = server.backend(0);
        let ConditionalSupport::Unsupported { reason } =
            backend.conditional().unwrap().verify().unwrap()
        else {
            panic!("no hardlink must be Unsupported");
        };
        assert!(reason.contains("hardlink@openssh.com"), "{reason}");
        assert!(backend.conditional().is_none());
        assert!(server.temps_next_to("sessions/x").is_empty());
    }

    /// Advertised but refused for an absent target: the capability is off
    /// for the instance instead of staying undecided.
    #[test]
    fn refused_hardlink_makes_verify_unsupported() {
        let server = FaultServer::start();
        server.faults.refuse_hardlink.store(true, Ordering::SeqCst);
        let backend = server.backend(2);
        let ConditionalSupport::Unsupported { reason } =
            backend.conditional().unwrap().verify().unwrap()
        else {
            panic!("a refused hardlink must be Unsupported");
        };
        assert!(reason.contains("refuses hardlink"), "{reason}");
        assert!(backend.conditional().is_none());
        assert_eq!(
            server.faults.hardlinks.load(Ordering::SeqCst),
            1,
            "not retried"
        );
        assert!(server.temps_next_to("sessions/x").is_empty());
    }

    /// A link whose reply is lost is retried; the retry finds the caller's
    /// own object and reports AlreadyExists.
    #[test]
    fn lost_hardlink_reply_retries_into_already_exists() {
        let server = FaultServer::start();
        let backend = server.backend(3);
        let cond = backend.conditional().unwrap();
        assert_eq!(cond.verify().unwrap(), ConditionalSupport::Verified);

        server
            .faults
            .drop_hardlink_reply_once
            .store(true, Ordering::SeqCst);
        assert_eq!(
            cond.put_if_absent("locks/k", b"mine").unwrap(),
            Created::AlreadyExists
        );
        assert_eq!(read(&server, "locks/k"), b"mine");
        // The first attempt's temp is removed by the retry (or the sweep).
        backend.remove_stale_temp_files(Duration::ZERO).unwrap();
        assert!(server.temps_next_to("locks/k").is_empty());
    }

    // ── Temp creation: open first, create the parent only on a status ──

    /// MKDIR requests the server has seen.
    fn mkdirs(server: &FaultServer) -> usize {
        server.faults.mkdirs.lock().unwrap().len()
    }

    #[test]
    fn puts_into_an_existing_directory_send_no_mkdir() {
        let server = FaultServer::start();
        std::fs::create_dir_all(server.path("packs/ab")).unwrap();
        let backend = server.backend(0);

        backend.put("packs/ab/one", b"one").unwrap();
        assert_eq!(
            backend.put_if_absent_raw("packs/ab/two", b"two").unwrap(),
            Created::Yes
        );

        assert_eq!(mkdirs(&server), 0);
        assert_eq!(read(&server, "packs/ab/one"), b"one");
        assert_eq!(read(&server, "packs/ab/two"), b"two");
        assert!(server.temps_next_to("packs/ab/one").is_empty());
    }

    #[test]
    fn puts_into_a_missing_directory_create_it() {
        let server = FaultServer::start();
        let backend = server.backend(0);

        backend.put("packs/ab/one", b"one").unwrap();
        assert!(mkdirs(&server) > 0);
        assert_eq!(
            backend.put_if_absent_raw("locks/x/two", b"two").unwrap(),
            Created::Yes
        );

        assert_eq!(read(&server, "packs/ab/one"), b"one");
        assert_eq!(read(&server, "locks/x/two"), b"two");
        assert!(server.temps_next_to("packs/ab/one").is_empty());
        assert!(server.temps_next_to("locks/x/two").is_empty());

        // Both parents are now cached: no further walks.
        let before = mkdirs(&server);
        backend.put("packs/ab/three", b"three").unwrap();
        backend.put_if_absent_raw("locks/x/four", b"four").unwrap();
        assert_eq!(mkdirs(&server), before);
    }

    /// A server that answers a missing parent with Failure instead of
    /// NoSuchFile still gets the parent created.
    #[test]
    fn missing_directory_reported_as_failure_is_created() {
        let server = FaultServer::start();
        server
            .faults
            .missing_as_failure
            .store(true, Ordering::SeqCst);
        let backend = server.backend(0);

        backend.put("packs/ab/one", b"one").unwrap();
        assert_eq!(
            backend.put_if_absent_raw("locks/x/two", b"two").unwrap(),
            Created::Yes
        );

        assert_eq!(read(&server, "packs/ab/one"), b"one");
        assert_eq!(read(&server, "locks/x/two"), b"two");
    }

    #[test]
    fn parent_that_is_a_file_fails_permanently() {
        let server = FaultServer::start();
        std::fs::write(server.path("packs"), b"not a dir").unwrap();
        let backend = server.backend(3);

        for result in [
            backend.put("packs/ab/one", b"one"),
            backend
                .put_if_absent_raw("packs/ab/two", b"two")
                .map(|_| ()),
        ] {
            let err = result.unwrap_err();
            assert!(
                err.to_string()
                    .contains("path exists but is not a directory"),
                "{err}"
            );
        }
        // One open per call: the permanent error is not retried.
        assert_eq!(server.faults.opens.load(Ordering::SeqCst), 2);
        assert_eq!(read(&server, "packs"), b"not a dir");
    }

    /// A lost OPEN reply goes to the retry path; it never starts a walk.
    #[test]
    fn transport_error_on_open_does_not_create_directories() {
        let server = FaultServer::start();
        server
            .faults
            .drop_on_open_once
            .store(true, Ordering::SeqCst);
        let backend = server.backend(0);
        assert!(backend.put("packs/ab/one", b"one").is_err());
        assert_eq!(mkdirs(&server), 0);
        assert!(!server.path("packs").exists());

        // Into an existing directory, the retry succeeds without a walk.
        server
            .faults
            .drop_on_open_once
            .store(true, Ordering::SeqCst);
        let backend = server.backend(3);
        backend.put("index", b"index").unwrap();
        assert_eq!(read(&server, "index"), b"index");
        assert_eq!(mkdirs(&server), 0);
    }

    #[test]
    fn list_meta_reports_mtime_with_the_server_clock() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        backend.put("locks/a", b"abc").unwrap();
        let plain = backend.list_meta("locks").unwrap()[0].mtime.unwrap();
        assert_eq!(backend.list_sized("locks").unwrap()[0].mtime, None);

        server.faults.mtime_skew_secs.store(-7200, Ordering::SeqCst);
        let skewed = backend.list_meta("locks").unwrap()[0].mtime.unwrap();
        assert_eq!(
            plain.duration_since(skewed).unwrap(),
            Duration::from_secs(7200)
        );
    }

    /// Ages measured against an object just written use the server's clock
    /// alone: a skewed server clock moves both mtimes, not the age.
    #[test]
    fn store_now_from_a_written_object_ignores_mtime_skew() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        for skew in [-7200_i64, 0, 7200] {
            server.faults.mtime_skew_secs.store(skew, Ordering::SeqCst);
            backend.put("locks/a.json", b"abc").unwrap();
            backend.put("locks/vykar-clock-x", b"probe").unwrap();
            let listing = backend.list_meta("locks").unwrap();
            let now = crate::StoreNow::of_written(&listing, "locks/vykar-clock-x").unwrap();
            let mtime = listing
                .iter()
                .find(|o| o.key == "locks/a.json")
                .and_then(|o| o.mtime)
                .unwrap();
            assert!(
                now.age_of(mtime) < Duration::from_secs(5),
                "skew {skew}: age {:?}",
                now.age_of(mtime)
            );
            // Against the client's clock the same object is off by the skew.
            let secs = |d: Duration| i64::try_from(d.as_secs()).unwrap();
            let by_client = SystemTime::now()
                .duration_since(mtime)
                .map_or_else(|e| -secs(e.duration()), secs);
            assert!(
                (by_client + skew).abs() < 5,
                "skew {skew}: client-clock age {by_client}"
            );
            backend.delete("locks/vykar-clock-x").unwrap();
        }
    }

    // ── Directory creation (mkdir_p) ──

    /// The MKDIR paths the server received since the last call.
    fn take_mkdirs(server: &FaultServer) -> Vec<String> {
        std::mem::take(&mut *server.faults.mkdirs.lock().unwrap())
    }

    fn take_stats(server: &FaultServer) -> usize {
        server.faults.stats.swap(0, Ordering::SeqCst)
    }

    /// The directory walk a put falls back to (`ops::mkdir_p`), driven
    /// directly with the backend's retry and known-dirs cache, as
    /// `create_dir` did before it became a no-op.
    fn mkdir(backend: &SftpBackend, key: &str) -> Result<()> {
        let path = backend.full_path(key.trim_end_matches('/'));
        if backend.is_known_dir(&path) {
            return Ok(());
        }
        backend.retry_op(&format!("MKDIR {key}"), |sftp| {
            ASYNC_RUNTIME.block_on(mkdir_p(sftp, &path))
        })?;
        backend.mark_dir_known(&path);
        Ok(())
    }

    /// The directories `Repo::init_at_format` passes to `create_dir`.
    fn init_dirs() -> Vec<String> {
        let mut dirs: Vec<String> = ["sessions/", "keys/", "index.d/", "index.h/", "snapshots/"]
            .into_iter()
            .map(String::from)
            .collect();
        dirs.extend((0u8..=255).map(|i| format!("packs/{i:02x}/")));
        dirs
    }

    /// The walk the first pack into each shard takes: one directory under the
    /// root, then 256 shards under a missing `packs/`. Bottom-up creation
    /// never revisits the root or its ancestors, and every shard after the
    /// first is a single MKDIR.
    #[test]
    fn mkdir_walk_issues_one_mkdir_per_sibling() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        mkdir(&backend, "sessions/").unwrap();
        assert_eq!(take_mkdirs(&server), vec!["/repo/sessions"]);
        assert_eq!(take_stats(&server), 0);

        mkdir(&backend, "packs/00/").unwrap();
        assert_eq!(
            take_mkdirs(&server),
            vec!["/repo/packs/00", "/repo/packs", "/repo/packs/00"],
            "the first shard finds packs/ missing and creates it"
        );
        assert_eq!(take_stats(&server), 1);

        for i in 1u8..=255 {
            mkdir(&backend, &format!("packs/{i:02x}/")).unwrap();
        }
        let mkdirs = take_mkdirs(&server);
        assert_eq!(mkdirs.len(), 255, "one MKDIR per further shard");
        assert!(
            mkdirs.iter().all(|p| p.starts_with("/repo/packs/")),
            "{mkdirs:?}"
        );
        assert_eq!(take_stats(&server), 0);
        assert!(server.path("packs/ff").is_dir());
    }

    /// Init's 261 `create_dir` calls send nothing; its writes create only the
    /// three directories they land in.
    #[test]
    fn init_creates_no_directory_up_front() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        for dir in init_dirs() {
            backend.create_dir(&dir).unwrap();
        }
        assert!(take_mkdirs(&server).is_empty());
        assert_eq!(take_stats(&server), 0);
        assert_eq!(server.faults.opens.load(Ordering::SeqCst), 0);
        assert!(!server.path("packs").exists());

        assert_eq!(
            backend
                .put_if_absent_raw("sessions/vykar-probe-test", b"p")
                .unwrap(),
            Created::Yes
        );
        backend.put("config", b"c").unwrap();
        backend.put("keys/repokey", b"k").unwrap();
        backend.put("keys/repokey.2", b"k").unwrap();
        backend.put("index.h/1", b"h").unwrap();
        assert_eq!(
            take_mkdirs(&server),
            vec!["/repo/sessions", "/repo/keys", "/repo/index.h"]
        );
        assert!(!server.path("snapshots").exists());
        assert!(!server.path("index.d").exists());
        assert!(!server.path("packs").exists());
    }

    /// A repository whose init created no directory: every read, listing,
    /// delete and sweep finds the missing ones empty, never an error.
    #[test]
    fn fresh_repository_reads_treat_missing_directories_as_empty() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        backend.put("config", b"c").unwrap();
        take_mkdirs(&server);
        for prefix in [
            "packs/",
            "packs/00/",
            "packs/ff/",
            "sessions/",
            "snapshots/",
            "index.d/",
            "index.h/",
            "packmaps/",
            "locks/",
            "keys/",
        ] {
            assert!(backend.list(prefix).unwrap().is_empty(), "{prefix}");
            assert!(backend.list_sized(prefix).unwrap().is_empty(), "{prefix}");
            assert!(backend.list_meta(prefix).unwrap().is_empty(), "{prefix}");
            let key = format!("{prefix}x");
            assert!(!backend.exists(&key).unwrap(), "{key}");
            assert_eq!(backend.size(&key).unwrap(), None, "{key}");
            assert_eq!(backend.get(&key).unwrap(), None, "{key}");
            assert_eq!(backend.get_range(&key, 0, 1).unwrap(), None, "{key}");
            backend.delete(&key).unwrap();
            assert!(take_mkdirs(&server).is_empty(), "{prefix}");
        }
        assert_eq!(backend.remove_stale_temp_files(Duration::ZERO).unwrap(), 0);
        assert_eq!(
            backend
                .remove_stale_temp_files(Duration::from_secs(3600))
                .unwrap(),
            0
        );
        assert_eq!(backend.list("").unwrap(), vec!["config".to_string()]);
        assert!(take_mkdirs(&server).is_empty());
    }

    #[test]
    fn mkdir_of_existing_directory_is_one_mkdir_and_one_stat() {
        let server = FaultServer::start();
        std::fs::create_dir(server.path("snapshots")).unwrap();
        let backend = server.backend(0);
        mkdir(&backend, "snapshots/").unwrap();
        assert_eq!(take_mkdirs(&server), vec!["/repo/snapshots"]);
        assert_eq!(take_stats(&server), 1);
        // Known now: no request at all.
        mkdir(&backend, "snapshots/").unwrap();
        assert!(take_mkdirs(&server).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn mkdir_accepts_symlink_to_directory() {
        let server = FaultServer::start();
        std::fs::create_dir(server.path("real-keys")).unwrap();
        std::os::unix::fs::symlink(server.path("real-keys"), server.path("keys")).unwrap();
        let backend = server.backend(0);
        mkdir(&backend, "keys/").unwrap();
        backend.put("keys/a", b"k").unwrap();
        assert_eq!(read(&server, "real-keys/a"), b"k");
    }

    #[test]
    fn mkdir_creates_missing_parents_and_root() {
        let server = FaultServer::start();
        std::fs::remove_dir(server.path("")).unwrap();
        let backend = server.backend(0);
        mkdir(&backend, "a/b/").unwrap();
        assert!(server.path("a/b").is_dir());
        assert_eq!(
            take_mkdirs(&server),
            vec!["/repo/a/b", "/repo/a", "/repo", "/repo/a", "/repo/a/b"],
            "walks up to the first existing ancestor, never to /"
        );
    }

    /// Some servers answer Failure for MKDIR under a missing parent, the
    /// same code as for an existing path; the STAT tells them apart.
    #[test]
    fn mkdir_and_put_survive_failure_status_for_missing_parent() {
        let server = FaultServer::start();
        server
            .faults
            .mkdir_missing_parent_as_failure
            .store(true, Ordering::SeqCst);
        let backend = server.backend(0);
        mkdir(&backend, "a/b/c/").unwrap();
        assert!(server.path("a/b/c").is_dir());
        backend.put("x/y/obj", b"data").unwrap();
        assert_eq!(read(&server, "x/y/obj"), b"data");
        // An existing leaf answers Failure too and stays a success.
        let backend = server.backend(0);
        mkdir(&backend, "a/b/c/").unwrap();
    }

    #[test]
    fn mkdir_over_regular_file_fails_permanently() {
        let server = FaultServer::start();
        std::fs::write(server.path("packs"), b"not a dir").unwrap();
        let backend = server.backend(3);
        for key in ["packs/", "packs/ab/"] {
            let err = mkdir(&backend, key).unwrap_err();
            assert!(err.to_string().contains("not a directory"), "{key}: {err}");
        }
        // Permanent: no retry repeated the requests.
        let mkdirs = take_mkdirs(&server);
        assert_eq!(
            mkdirs,
            vec!["/repo/packs", "/repo/packs/ab", "/repo/packs"],
            "{mkdirs:?}"
        );
    }

    #[test]
    fn concurrent_creators_of_one_directory_all_succeed() {
        let server = FaultServer::start();
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| mkdir(&server.backend(0), "packs/ab/").unwrap());
            }
        });
        assert!(server.path("packs/ab").is_dir());
    }

    /// The exact parent of a put is cached as known but was deleted
    /// server-side: the failed open still falls back to creating it.
    #[test]
    fn put_recreates_its_own_cached_parent() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        backend.put("packs/ab/one", b"1").unwrap();
        backend.put_if_absent_raw("locks/x/one", b"1").unwrap();
        std::fs::remove_dir_all(server.path("packs/ab")).unwrap();
        std::fs::remove_dir_all(server.path("locks/x")).unwrap();
        take_mkdirs(&server);

        backend.put("packs/ab/two", b"2").unwrap();
        assert_eq!(
            backend.put_if_absent_raw("locks/x/two", b"2").unwrap(),
            Created::Yes
        );
        assert_eq!(read(&server, "packs/ab/two"), b"2");
        assert_eq!(read(&server, "locks/x/two"), b"2");
        assert_eq!(
            take_mkdirs(&server),
            vec!["/repo/packs/ab", "/repo/locks/x"]
        );
    }

    /// A directory deleted server-side after this process saw it: the put
    /// path's fallback creates it again without trusting the cache, which
    /// still lists `packs/` as existing.
    #[test]
    fn put_recreates_directories_deleted_behind_the_cache() {
        let server = FaultServer::start();
        let backend = server.backend(0);
        mkdir(&backend, "packs/ab/").unwrap();
        backend.put("packs/ab/one", b"1").unwrap();
        std::fs::remove_dir_all(server.path("packs")).unwrap();
        take_mkdirs(&server);

        backend.put("packs/cd/two", b"2").unwrap();
        assert_eq!(read(&server, "packs/cd/two"), b"2");
        assert_eq!(
            take_mkdirs(&server),
            vec!["/repo/packs/cd", "/repo/packs", "/repo/packs/cd"]
        );
    }
}
