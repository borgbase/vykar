//! The bounded connection pool and the retry loop every SFTP operation runs in.

use std::time::{Duration, Instant};

use russh_sftp::client::SftpSession;
use vykar_types::error::{Result, VykarError};

use super::connect::SftpConn;
use super::{RetryError, RetryResult, SftpBackend};

#[derive(Default)]
pub(super) struct ConnPoolState {
    idle: Vec<SftpConn>,
    total: usize,
}

/// Timeout for acquiring a connection from the pool.
const POOL_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum number of consecutive pool-acquire timeouts within a single storage
/// operation before we declare the pool wedged and give up. Acts as a fuse for
/// connection-slot leaks; with `POOL_ACQUIRE_TIMEOUT = 60s`, the worst-case
/// wait is ~30 minutes.
const MAX_CONSECUTIVE_POOL_WAITS: usize = 30;

/// Outcome of `acquire_conn` after both pool contention and transport errors
/// are considered. Splits the two so the caller can apply different policies:
/// `PoolWait` does not consume the user-visible retry budget.
#[derive(Debug)]
enum AcquireError {
    /// Pool-acquire deadline elapsed without a slot becoming available.
    /// Indicates pool saturation, not a transport failure.
    PoolWait,
    /// Transport-level failure from `connect()` (transient or permanent).
    Transport(RetryError),
}

/// RAII guard that returns a connection slot to the pool on drop.
struct ConnGuard<'a> {
    conn: Option<SftpConn>,
    backend: &'a SftpBackend,
}

impl<'a> ConnGuard<'a> {
    fn sftp(&self) -> &SftpSession {
        &self
            .conn
            .as_ref()
            .expect("invariant: ConnGuard holds connection until release/discard")
            .sftp
    }

    /// Return connection to the idle pool (it's still healthy).
    fn release(mut self) {
        if let Some(conn) = self.conn.take() {
            self.backend.release_conn(conn);
        }
    }

    /// Discard connection (it's broken), free the slot.
    fn discard(mut self) {
        if let Some(conn) = self.conn.take() {
            drop(conn);
            self.backend.release_slot();
        }
    }
}

impl Drop for ConnGuard<'_> {
    fn drop(&mut self) {
        // If neither release() nor discard() was called, treat as broken.
        if let Some(conn) = self.conn.take() {
            drop(conn);
            self.backend.release_slot();
        }
    }
}

impl SftpBackend {
    fn lock_pool(&self) -> std::sync::MutexGuard<'_, ConnPoolState> {
        self.pool.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn acquire_conn(&self) -> std::result::Result<ConnGuard<'_>, AcquireError> {
        let deadline = Instant::now() + POOL_ACQUIRE_TIMEOUT;
        loop {
            let mut state = self.lock_pool();

            if let Some(conn) = state.idle.pop() {
                return Ok(ConnGuard {
                    conn: Some(conn),
                    backend: self,
                });
            }

            if state.total < self.max_connections {
                state.total += 1;
                drop(state);

                match self.block_on_op(true, Self::connect(&self.params)) {
                    Ok(conn) => {
                        return Ok(ConnGuard {
                            conn: Some(conn),
                            backend: self,
                        });
                    }
                    Err(e) => {
                        self.release_slot();
                        return Err(AcquireError::Transport(e));
                    }
                }
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(AcquireError::PoolWait);
            }

            let (new_state, _timeout) = self
                .pool_ready
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            drop(new_state);
        }
    }

    fn release_conn(&self, conn: SftpConn) {
        let mut state = self.lock_pool();
        state.idle.push(conn);
        drop(state);
        self.pool_ready.notify_one();
    }

    fn release_slot(&self) {
        let mut state = self.lock_pool();
        if state.total > 0 {
            state.total -= 1;
        }
        drop(state);
        self.pool_ready.notify_one();
    }

    /// Retry a synchronous SFTP operation with exponential backoff + jitter.
    /// The closure receives a pooled `&SftpSession`.
    ///
    /// Pool-acquire timeouts are tracked separately from transport retries:
    /// they do not consume the user-configured retry budget and do not trigger
    /// the exponential backoff sleep.
    pub(super) fn retry_op<T>(
        &self,
        op_name: &str,
        f: impl Fn(&SftpSession) -> RetryResult<T>,
    ) -> Result<T> {
        let mut state = RetryState::default();
        let mut backoff = crate::retry::Backoff::new(&self.retry, &self.cancel);
        let mut needs_backoff = false;

        loop {
            if needs_backoff {
                if backoff.wait().is_err() {
                    tracing::debug!("SFTP {op_name}: cancelled while waiting to retry");
                    return Err(VykarError::Interrupted);
                }
                needs_backoff = false;
            }

            let guard = match self.acquire_conn() {
                Ok(guard) => {
                    state.pool_waits_used = 0;
                    guard
                }
                Err(AcquireError::PoolWait) => {
                    if record_pool_wait(&mut state, MAX_CONSECUTIVE_POOL_WAITS) {
                        return Err(VykarError::Other(format!(
                            "SFTP {op_name}: connection pool wedged: no slot released after {} consecutive {}s waits",
                            MAX_CONSECUTIVE_POOL_WAITS,
                            POOL_ACQUIRE_TIMEOUT.as_secs(),
                        )));
                    }
                    tracing::warn!(
                        "SFTP {op_name}: waited {}s for connection pool slot (all {} connections busy); still waiting",
                        POOL_ACQUIRE_TIMEOUT.as_secs(),
                        self.max_connections,
                    );
                    continue;
                }
                Err(AcquireError::Transport(e)) => {
                    state.pool_waits_used = 0;
                    if !e.retryable {
                        return Err(e.err);
                    }
                    if record_transient(&mut state, self.retry.max_retries) {
                        return Err(e.err);
                    }
                    tracing::warn!(
                        "SFTP {op_name}: retry {} of {} after connection error: {}",
                        state.transport_retries_used,
                        self.retry.max_retries,
                        e.err,
                    );
                    needs_backoff = true;
                    continue;
                }
            };

            match f(guard.sftp()) {
                Ok(val) => {
                    guard.release();
                    return Ok(val);
                }
                Err(e) => {
                    // An abandoned request leaves the session with a reply
                    // still due: never hand it to another operation.
                    if matches!(e.err, VykarError::Interrupted) {
                        guard.discard();
                        return Err(e.err);
                    }
                    if !e.retryable {
                        guard.release();
                        return Err(e.err);
                    }
                    guard.discard();
                    if record_transient(&mut state, self.retry.max_retries) {
                        return Err(e.err);
                    }
                    tracing::warn!(
                        "SFTP {op_name}: retry {} of {} after transient error: {}",
                        state.transport_retries_used,
                        self.retry.max_retries,
                        e.err,
                    );
                    needs_backoff = true;
                }
            }
        }
    }
}

/// State machine bookkeeping for `retry_op`. Split from the loop so the
/// policy can be unit-tested without needing a real SFTP connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct RetryState {
    pub(super) transport_retries_used: usize,
    pub(super) pool_waits_used: usize,
}

/// Record a pool-acquire timeout. Returns `true` if the pool appears wedged
/// and the operation should give up. Pool waits never touch the transport
/// retry budget.
///
/// The caller is expected to reset `state.pool_waits_used` to 0 on any
/// non-pool-wait outcome (successful acquire or transport error), so the
/// counter measures *consecutive* pool waits rather than the lifetime total.
pub(super) fn record_pool_wait(state: &mut RetryState, max_pool_waits: usize) -> bool {
    state.pool_waits_used += 1;
    state.pool_waits_used >= max_pool_waits
}

/// Record a transient transport failure (from `acquire_conn` or the operation
/// closure). Returns `true` if the transport retry budget is exhausted and the
/// caller should propagate the error.
pub(super) fn record_transient(state: &mut RetryState, max_retries: usize) -> bool {
    if state.transport_retries_used >= max_retries {
        return true;
    }
    state.transport_retries_used += 1;
    false
}
