//! Registering and deregistering a session, shared or exclusive, and the
//! shared sessions' listing for a live exclusive session.

use tracing::{debug, info, warn};
use vykar_storage::{StorageBackend, StoreNow};
use vykar_types::error::{Result, VykarError};

use super::contention::{retry_while_contended, session_holder};
use super::marker::{MarkerFlags, MarkerStamp, put_marker};
use super::reap::{Judged, LiveSession, ReapNow, judge_session, reap_sessions};
use super::{
    SESSIONS_PREFIX, SessionEntry, default_stale_session_duration, exclusive_session_id,
    group_session_markers, is_exclusive_session, session_marker_key,
};
use crate::repo::host_env::HostEnv;

/// A registered session: what [`SessionGuard::adopt`](super::SessionGuard::adopt) needs.
#[derive(Debug)]
pub struct Registration {
    pub(super) session_id: String,
    pub(super) entry: SessionEntry,
    pub(super) written: MarkerStamp,
}

impl Registration {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

/// Register a shared session (a backup). Writes a session marker, then
/// lists `sessions/` (`exclusive_listing`) for a live exclusive session
/// (`check --repair`, `upgrade`, pack maps: the exclusive sessions).
///
/// While one is live, retries briefly (3 attempts, jittered backoff). If
/// still refused after retries, deletes the marker and returns
/// `Err(Locked)` naming the exclusive session's key.
///
/// Blocks the calling thread on `env.clock` between attempts. Callers running
/// inside an async runtime must invoke this via `tokio::task::spawn_blocking`.
pub fn register_session(
    storage: &dyn StorageBackend,
    session_id: &str,
    env: &HostEnv,
) -> Result<Registration> {
    register_session_inner(storage, session_id, 3, 2000, env, MarkerFlags::default())
}

/// [`register_session`] whose registration key already carries `flags` (a
/// maintenance session: a compact that may create index heads registers
/// with `writes_heads`, so the flag is written before its registration
/// lists `sessions/`). Every later key of the session carries the same
/// flags.
pub(crate) fn register_session_with(
    storage: &dyn StorageBackend,
    session_id: &str,
    env: &HostEnv,
    flags: MarkerFlags,
) -> Result<Registration> {
    register_session_inner(storage, session_id, 3, 2000, env, flags)
}

/// [`register_session`] with its retry policy: PUT the marker (deleted again
/// on a failed PUT), then [`exclusive_listing`] under [`retry_while_contended`]
/// (`max_attempts`, `base_delay_ms`); the marker is deleted on the final
/// error.
pub(crate) fn register_session_inner(
    storage: &dyn StorageBackend,
    session_id: &str,
    max_attempts: usize,
    base_delay_ms: u64,
    env: &HostEnv,
    flags: MarkerFlags,
) -> Result<Registration> {
    let key = session_marker_key(session_id);
    let now = env.now_utc();
    let entry = SessionEntry {
        committing: flags.committing,
        writes_heads: flags.writes_heads,
        ..SessionEntry::new(env, now, now)
    };
    let written = put_marker(storage, &key, &entry, env)?;

    match retry_while_contended(max_attempts, base_delay_ms, env.clock.as_ref(), || {
        exclusive_listing(storage, env, &key).map(|_| ())
    }) {
        Ok(()) => {
            debug!(session_id, "session registered, no exclusive session live");
            Ok(Registration {
                session_id: session_id.to_string(),
                entry,
                written,
            })
        }
        Err(e) => {
            // An exclusive session live, or an unexpected error: clean up
            // and propagate.
            let _ = storage.delete(&key);
            Err(e)
        }
    }
}

/// The shared sessions' check for a live exclusive session: one `list_meta`
/// of `sessions/`; "now" on the store's clock is the mtime of `own_key` (the
/// caller's marker key it has just written, or its current key) in it. Every
/// other session whose ID is exclusive is judged as [`reap_sessions`] judges
/// a session ([`judge_session`]); a stale one is reaped (its marker keys
/// deleted, best effort, a failed delete logged and the session still not
/// blocking; its journal kept); a live one, including one whose newest key
/// is unreadable while young or gone since the LIST (fail closed), fails
/// `Locked` naming its newest key. Shared sessions are not judged, not
/// reaped and not read. `Ok(now)` when no exclusive session is live. A
/// failed listing or GET is an error.
///
/// Why it is enough: an exclusive session writes its marker before the
/// listing it decides on ([`register_exclusive`]), and the caller wrote
/// `own_key` before this listing; of an exclusive and a shared registration
/// that both passed, one listing started after the other's PUT completed
/// and, by the LIST contract, saw it.
pub(crate) fn exclusive_listing(
    storage: &dyn StorageBackend,
    env: &HostEnv,
    own_key: &str,
) -> Result<Option<StoreNow>> {
    let local_now = env.now_utc();
    let listing = storage.list_meta(SESSIONS_PREFIX)?;
    let now = StoreNow::of_written(&listing, own_key);
    let mtimes: std::collections::HashMap<&str, Option<std::time::SystemTime>> =
        listing.iter().map(|o| (o.key.as_str(), o.mtime)).collect();
    let keys: Vec<String> = listing.iter().map(|o| o.key.clone()).collect();
    let max_age = default_stale_session_duration();
    for (session_id, markers) in group_session_markers(&keys) {
        if !is_exclusive_session(session_id) {
            continue;
        }
        let Some(&(_, newest)) = markers.last() else {
            continue;
        };
        match judge_session(
            storage, session_id, newest, &mtimes, now, env, local_now, max_age,
        )? {
            Judged::Stale => {
                for &(_, key) in &markers {
                    if let Err(e) = storage.delete(key) {
                        warn!(session_id, key, error = %e, "could not delete a stale exclusive session's marker");
                    }
                }
                info!(session_id, "reaped a stale exclusive session");
            }
            Judged::Live(live) => {
                return Err(VykarError::Locked(session_holder(
                    newest.to_string(),
                    live.entry.as_ref(),
                    env,
                )));
            }
        }
    }
    Ok(now)
}

/// What an exclusive registration found: the registration, the sessions it
/// reaped, the other sessions still live (an exclusive run refuses unless
/// empty), and "now" on the store's clock (its own key's mtime in the
/// listing).
pub(crate) struct ExclusiveRegistration {
    pub(crate) registration: Registration,
    pub(crate) cleaned: Vec<String>,
    pub(crate) live: Vec<LiveSession>,
    pub(crate) now: Option<StoreNow>,
}

/// Register an exclusive session (architecture.md, "Exclusive sessions"):
/// PUT `sessions/x-<hex>.json` (a registration body, no flags; a failed PUT
/// deletes it again and returns the error), then one reap and listing of
/// `sessions/` ([`reap_sessions`] with [`ReapNow::OwnSession`], orphan
/// journals deleted as maintenance always did). A failed listing deletes the
/// marker (best effort, [`deregister_session`]) and returns
/// `Other("cannot clean up stale backup sessions (storage error: …);
/// refusing maintenance to avoid data loss")`. No retry: two exclusive
/// registrations that see each other both refuse. The caller refuses on a
/// non-empty `live` and deregisters.
pub(crate) fn register_exclusive(
    storage: &dyn StorageBackend,
    env: &HostEnv,
) -> Result<ExclusiveRegistration> {
    let session_id = exclusive_session_id();
    let key = session_marker_key(&session_id);
    let now = env.now_utc();
    let entry = SessionEntry::new(env, now, now);
    let written = put_marker(storage, &key, &entry, env)?;
    let (cleaned, live, now) =
        match reap_sessions(storage, env, ReapNow::OwnSession(&session_id), true) {
            Ok(listed) => listed,
            Err(e) => {
                deregister_session(storage, &session_id, env);
                return Err(VykarError::Other(format!(
                    "cannot clean up stale backup sessions (storage error: {e}); \
                 refusing maintenance to avoid data loss"
                )));
            }
        };
    debug!(
        session_id,
        live = live.len(),
        "exclusive session registered"
    );
    Ok(ExclusiveRegistration {
        registration: Registration {
            session_id,
            entry,
            written,
        },
        cleaned,
        live,
        now,
    })
}

/// Deregister a session before a [`SessionGuard`](super::SessionGuard) exists: delete its
/// registration marker. Best-effort: retries twice on failure.
///
/// Blocks the calling thread on `env.clock` between retries. Callers running
/// inside an async runtime must invoke this via `tokio::task::spawn_blocking`.
pub fn deregister_session(storage: &dyn StorageBackend, session_id: &str, env: &HostEnv) {
    deregister_keys(storage, session_id, &[session_marker_key(session_id)], env);
}

/// Delete `keys` of session `session_id`, each with 3 attempts 500 ms apart
/// on `env.clock`, warning after the last.
pub(super) fn deregister_keys(
    storage: &dyn StorageBackend,
    session_id: &str,
    keys: &[String],
    env: &HostEnv,
) {
    for key in keys {
        for attempt in 0..3 {
            match storage.delete(key) {
                Ok(()) => {
                    debug!(session_id, key = %key, "session marker deleted");
                    break;
                }
                Err(e) => {
                    if attempt < 2 {
                        debug!(session_id, key = %key, error = %e, "retrying session deregister");
                        env.clock.sleep(std::time::Duration::from_millis(500));
                    } else {
                        warn!(session_id, key = %key, error = %e, "failed to deregister session after retries");
                    }
                }
            }
        }
    }
}
