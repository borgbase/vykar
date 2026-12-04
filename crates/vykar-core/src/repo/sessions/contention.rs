//! Who else holds the repository, and waiting for it: the single-writer
//! check's listing and the retry and wait loops around a `Locked` refusal.

use tracing::{debug, info};
use vykar_storage::StorageBackend;
use vykar_types::error::{LockHolder, LockHolderDetails, Result, VykarError};

use super::reap::{ReapNow, reap_sessions};
use super::{SESSIONS_PREFIX, SessionEntry, format_age, group_session_markers, session_marker_key};
use crate::repo::control::CancelToken;
use crate::repo::host_env::{Clock, HostEnv};

/// A live session as a [`LockHolder`]: its marker key `key` and, when its
/// newest key was read, its host, PID and age.
pub(super) fn session_holder(
    key: String,
    entry: Option<&SessionEntry>,
    env: &HostEnv,
) -> LockHolder {
    LockHolder {
        key,
        details: entry.map(|e| LockHolderDetails {
            hostname: e.hostname.clone(),
            pid: e.pid,
            age: format_age(&env.now_utc(), &e.registered_at),
        }),
    }
}

/// Another live session that may write heads on a single-writer
/// repository (the single-writer check), from one listing of
/// `sessions/`.
#[derive(Debug)]
pub(crate) enum HeadWriter {
    /// Carries `writes_heads` (a compact), or its newest key is
    /// unreadable (fail closed).
    Compact(LockHolder),
    /// Carries `committing` (a backup), none carries `writes_heads`.
    Committing(LockHolder),
}

impl HeadWriter {
    pub(crate) fn into_holder(self) -> LockHolder {
        match self {
            HeadWriter::Compact(h) | HeadWriter::Committing(h) => h,
        }
    }
}

/// The single-writer check's listing (architecture.md, "Commit modes"):
/// one reap and listing of `sessions/` ([`reap_sessions`] with
/// [`ReapNow::OwnSession`]`(own)`, orphan journals kept: they are
/// maintenance's to delete), then the first other live session that may
/// write heads: `Compact` before `Committing`. A live session whose newest
/// key is malformed, or gone on GET (a rotation the listing half-saw, or a
/// deregistration), is listed and its newest key read once more; still
/// unreadable it counts as `Compact` (fail closed), and one with no key
/// left has deregistered. `Ok(None)`:
/// no other head writer is live. A failed listing is an error.
///
/// Why it is enough: every head writer writes its flag before the listing
/// it decides on (a backup its commit mark, a compact its registration),
/// so of two writers whose listings both passed, one listing started
/// after the other's flag was written and, by the LIST contract, saw it.
pub(crate) fn single_writer_listing(
    storage: &dyn StorageBackend,
    env: &HostEnv,
    own: &str,
) -> Result<Option<HeadWriter>> {
    let (cleaned, live, _) = reap_sessions(storage, env, ReapNow::OwnSession(own), false)?;
    if !cleaned.is_empty() {
        info!(count = cleaned.len(), sessions = ?cleaned, "cleaned up stale backup sessions");
    }
    let mut committing: Option<LockHolder> = None;
    let mut unread: Vec<&str> = Vec::new();
    for s in live.iter().filter(|s| s.session_id != own) {
        let key = || session_marker_key(&s.session_id);
        match &s.entry {
            Some(entry) if entry.writes_heads => {
                return Ok(Some(HeadWriter::Compact(session_holder(
                    key(),
                    Some(entry),
                    env,
                ))));
            }
            Some(entry) if entry.committing => {
                committing.get_or_insert_with(|| session_holder(key(), Some(entry), env));
            }
            Some(_) => {}
            None => unread.push(&s.session_id),
        }
    }
    if !unread.is_empty() {
        // Malformed, or gone since the LIST (a rotation the LIST half-saw,
        // or a deregistration): list again and read the newest key again.
        let keys = storage.list(SESSIONS_PREFIX)?;
        let sessions = group_session_markers(&keys);
        for id in unread {
            let Some(&(_, newest)) = sessions.get(id).and_then(|m| m.last()) else {
                debug!(
                    session_id = id,
                    "session deregistered during the single-writer listing"
                );
                continue;
            };
            let entry = storage
                .get(newest)?
                .and_then(|data| serde_json::from_slice::<SessionEntry>(&data).ok());
            match entry {
                Some(entry) if entry.writes_heads => {
                    return Ok(Some(HeadWriter::Compact(session_holder(
                        newest.to_string(),
                        Some(&entry),
                        env,
                    ))));
                }
                Some(entry) if entry.committing => {
                    committing.get_or_insert_with(|| {
                        session_holder(newest.to_string(), Some(&entry), env)
                    });
                }
                Some(_) => {}
                // Unreadable twice: fail closed, as a compact.
                None => {
                    return Ok(Some(HeadWriter::Compact(session_holder(
                        newest.to_string(),
                        None,
                        env,
                    ))));
                }
            }
        }
    }
    Ok(committing.map(HeadWriter::Committing))
}

/// Exponential backoff (cap 2^5 × base) with ±25 % jitter, minimum 100 ms.
fn backoff_delay(attempt: usize, base_delay_ms: u64) -> u64 {
    let delay = base_delay_ms * (1 << attempt.min(5));
    let jitter = (rand::random::<u64>() % (delay / 2).max(1)).wrapping_sub(delay / 4);
    delay.wrapping_add(jitter).max(100)
}

/// Compact holder description for log fields — `Display for LockHolder` is
/// the user-facing sentence, too verbose for a log field.
fn describe_holder(holder: &LockHolder) -> String {
    holder.details.as_ref().map_or_else(
        || holder.key.clone(),
        |d| format!("{} (PID {}, held {})", d.hostname, d.pid, d.age),
    )
}

/// Run `op` until it returns something other than `Locked`, with exponential
/// backoff + jitter between attempts. Returns the last `Locked` when attempts
/// run out. Blocks the calling thread on `clock`.
pub(crate) fn retry_while_contended<T>(
    max_attempts: usize,
    base_delay_ms: u64,
    clock: &dyn Clock,
    mut op: impl FnMut() -> Result<T>,
) -> Result<T> {
    for attempt in 0..max_attempts {
        match op() {
            Ok(v) => return Ok(v),
            Err(VykarError::Locked(holder)) => {
                if attempt + 1 < max_attempts {
                    let delay = backoff_delay(attempt, base_delay_ms);
                    debug!(
                        attempt = attempt + 1,
                        max_attempts,
                        holder = %describe_holder(&holder),
                        delay_ms = delay,
                        "another session holds the repository, retrying"
                    );
                    clock.sleep(std::time::Duration::from_millis(delay));
                } else {
                    return Err(VykarError::Locked(holder));
                }
            }
            Err(e) => return Err(e),
        }
    }
    // Loop only falls through when `max_attempts == 0`; every other path
    // returns inside the match.
    Err(VykarError::Other(
        "retry_while_contended called with max_attempts == 0".to_string(),
    ))
}

/// Longest single sleep between `cancel` checks.
const WAIT_SLICE: std::time::Duration = std::time::Duration::from_millis(500);

/// Run `attempt_once` until it returns something other than `Locked`, or
/// `max_wait` has elapsed (one final attempt after the deadline, so this
/// never gives up early). `cancel` is checked before every attempt
/// (including the first) and every 500 ms of a sleep (`Interrupted`);
/// `on_contended` is called once, on the first `Locked`, with the holder it
/// named.
///
/// The deadline bounds waiting, not the attempts: a slow attempt can
/// overrun it. No fairness: waiters do not queue.
///
/// Blocks the calling thread on `env.clock`. Callers running inside an async
/// runtime must invoke this via `tokio::task::spawn_blocking`.
pub(crate) fn wait_while_contended<T>(
    env: &HostEnv,
    max_wait: std::time::Duration,
    base_delay_ms: u64,
    cancel: &CancelToken,
    mut on_contended: impl FnMut(&LockHolder),
    mut attempt_once: impl FnMut() -> Result<T>,
) -> Result<T> {
    let start = env.clock.monotonic();
    let deadline = start + max_wait;
    let mut attempt: usize = 0;
    loop {
        if cancel.is_cancelled() {
            return Err(VykarError::Interrupted);
        }
        let holder = match attempt_once() {
            Ok(v) => return Ok(v),
            Err(VykarError::Locked(holder)) => holder,
            Err(e) => return Err(e),
        };
        let now = env.clock.monotonic();
        if now >= deadline {
            return Err(VykarError::Locked(holder));
        }
        let delay = std::time::Duration::from_millis(backoff_delay(attempt, base_delay_ms))
            .min(deadline - now);
        if attempt == 0 {
            info!(
                oldest_key_from = %describe_holder(&holder),
                max_wait_secs = max_wait.as_secs(),
                "another writer holds the repository; waiting"
            );
            on_contended(&holder);
        } else {
            debug!(
                attempt = attempt + 1,
                oldest_key_from = %describe_holder(&holder),
                delay_ms = delay.as_millis() as u64,
                waited_ms = now.duration_since(start).as_millis() as u64,
                "repository still held, retrying"
            );
        }
        let wake = now + delay;
        loop {
            let now = env.clock.monotonic();
            if now >= wake {
                break;
            }
            if cancel.is_cancelled() {
                return Err(VykarError::Interrupted);
            }
            env.clock.sleep((wake - now).min(WAIT_SLICE));
        }
        attempt += 1;
    }
}
