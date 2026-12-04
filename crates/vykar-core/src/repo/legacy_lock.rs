//! The legacy lock key a v2/v3 upgrade holds ([`LegacyUpgradeLock`]):
//! vykar 0.24's advisory lock format under `locks/`, so 0.24 clients
//! refuse while `vykar upgrade` (`super::upgrade`) runs.

use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use super::host_env::HostEnv;
use super::sessions::{
    EntryAge, EntryHost, LEGACY_LOCKS_PREFIX, SameHost, format_age_since, same_host,
};
use super::writer::FenceFn;
use vykar_storage::{StorageBackend, StoreNow};
use vykar_types::error::{LockHolder, LockHolderDetails, Result, VykarError};

/// 0.24 reaps a lock whose `time` is older than this on its own clock
/// (v0.24.0 `DEFAULT_STALE_LOCK_SECS`); also the age after which the
/// acquisition reaps a foreign lock (on the store's clock).
const LEGACY_LOCK_STALE: chrono::Duration = chrono::Duration::hours(6);
/// A check rewrites the key with a fresh `time` once this long has passed
/// since its last rewrite, so at every write the key's `time` is at most
/// this old (well under an hour), and a lapse counted from the last rewrite
/// is counted from at most this long before the last check. Its cost: a
/// write after a gap of this long or more costs an EXISTS, a PUT of the key
/// and a LIST of `locks/` before it (at most 12 rewrites an hour).
const LEGACY_LOCK_REWRITE_SECS: i64 = 5 * 60;
/// A check fails once the last confirmed rewrite (a PUT whose LIST of
/// `locks/` found no other lock) is older than this
/// (0.24's limit for an unrefreshed lock: 6 h − 30 min).
const LEGACY_LOCK_MAX_UNREWRITTEN_SECS: i64 = 6 * 60 * 60 - 30 * 60;

/// The body of a lock key: exactly the JSON 0.24 parses (`hostname`,
/// `pid`, `time` as RFC 3339, `boot_id`) plus this binary's identity
/// fields, which 0.24 ignores, in the field order of 0.24's lock entry.
#[derive(Debug, Serialize, Deserialize)]
struct LegacyLockEntry {
    hostname: String,
    pid: u32,
    time: String,
    #[serde(default)]
    boot_id: Option<String>,
    #[serde(default)]
    installation_id: Option<String>,
    #[serde(default)]
    pid_ns: Option<u64>,
}

impl LegacyLockEntry {
    fn new(env: &HostEnv, time: chrono::DateTime<chrono::Utc>) -> Self {
        Self {
            hostname: env.host.hostname.clone(),
            pid: env.host.pid,
            time: time.to_rfc3339(),
            boot_id: env.host.boot_id.clone(),
            installation_id: env.host.installation_id.clone(),
            pid_ns: env.host.pid_ns,
        }
    }

    fn encode(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| VykarError::Other(format!("lock serialize: {e}")))
    }
}

/// The lock key a v2/v3 upgrade holds: a 0.24 advisory lock, so 0.24
/// backups, reads and maintenance refuse while the upgrade runs, and a
/// lock of any version makes the upgrade refuse. Its [check](Self::check)
/// runs before every write of the upgrade, after the exclusive session's
/// check (the writer's fence and the session's [`WriteChecked`](super::write_check::WriteChecked) storage
/// wrapper, `commands::session_run::with_exclusive_session_as`), rewrites the key every few minutes
/// and lists `locks/` after each rewrite. It fails once the key is gone, once
/// that listing shows another lock (deleting the key first), or once its last
/// confirmed rewrite is 5.5 h old.
///
/// Self-contained, apart from the age and same-host judgements it shares
/// with `sessions`: it outlived this binary's lock.
pub(crate) struct LegacyUpgradeLock {
    shared: Arc<LegacyKey>,
}

struct LegacyKey {
    /// The unwrapped backend: the lock's own requests are never checked.
    storage: Arc<dyn StorageBackend>,
    env: HostEnv,
    key: String,
    state: Mutex<LegacyKeyState>,
}

/// Why a check gave the key up; every later check fails with it.
enum Lost {
    /// A check's EXISTS found the key gone.
    Removed,
    /// The listing after a rewrite showed another lock (its key).
    Foreign(String),
}

struct LegacyKeyState {
    /// Unix seconds, on `env`'s clock, of the last rewrite whose LIST found no
    /// other lock (or of the acquisition).
    last_rewrite: i64,
    /// A check gave the key up: every later check fails, release sends nothing.
    lost: Option<Lost>,
    /// A rewrite (its PUT or its LIST) has failed (warned once).
    rewrite_failed: bool,
}

impl LegacyUpgradeLock {
    /// Write the key, list `locks/`, reap stale foreign locks and refuse
    /// (`Locked`, naming the first live one) beside a live one; the key is
    /// deleted again on every failure.
    ///
    /// The key is written before the listing, not after a listing that
    /// found no holder: judging a foreign lock's age needs "now" on the
    /// store's clock, which the key's own mtime gives. One listing is
    /// enough: a contender whose write completed before it is in it, one
    /// whose write came later lists after it and sees this key.
    pub(crate) fn acquire(storage: Arc<dyn StorageBackend>, env: &HostEnv) -> Result<Self> {
        let now = env.now_utc();
        let body = LegacyLockEntry::new(env, now).encode()?;
        // 0.24's and this binary's key shape; the prefix is kept across rewrites.
        let key = format!(
            "{LEGACY_LOCKS_PREFIX}{:020}-{:032x}.json",
            now.timestamp_micros(),
            rand::random::<u128>()
        );
        let undo = |e: VykarError| {
            // A PUT can land and still fail; the key is uniquely named.
            if let Err(del) = storage.delete(&key) {
                debug!(key, error = %del, "could not delete the upgrade's lock key");
            }
            e
        };
        storage.put(&key, &body).map_err(undo)?;
        let listing = storage.list_meta(LEGACY_LOCKS_PREFIX).map_err(undo)?;
        if !listing.iter().any(|o| o.key == key) {
            return Err(undo(VykarError::Other(
                "lock acquisition failed: written lock key not returned by LIST".into(),
            )));
        }
        let store_now = StoreNow::of_written(&listing, &key);
        let local_now = env.now_utc();
        let mut live = Vec::new();
        for object in listing.iter().filter(|o| o.key != key) {
            let other = object.key.as_str();
            // Not a lock (probe debris of development builds, say):
            // nothing to judge; `vykar clear-sessions` removes it.
            if !(other.starts_with(LEGACY_LOCKS_PREFIX) && other.ends_with(".json")) {
                continue;
            }
            let Some(data) = storage.get(other).map_err(undo)? else {
                continue;
            };
            let entry = serde_json::from_slice::<LegacyLockEntry>(&data).ok();
            let age = EntryAge::of(object.mtime, store_now, env, || {
                legacy_lock_timestamp(entry.as_ref(), other)
                    .map(|ts| local_now.signed_duration_since(ts))
            });
            let dead_here = entry.as_ref().is_some_and(|e| {
                matches!(
                    same_host(
                        &EntryHost {
                            hostname: &e.hostname,
                            pid: e.pid,
                            boot_id: e.boot_id.as_deref(),
                            installation_id: e.installation_id.as_deref(),
                            pid_ns: e.pid_ns,
                            age: age.as_std(),
                        },
                        env,
                    ),
                    SameHost::DeadProcess | SameHost::EarlierBoot
                )
            });
            if dead_here || age.exceeds(LEGACY_LOCK_STALE) {
                debug!(lock_key = other, "reaping a stale lock");
                storage.delete(other).map_err(undo)?;
            } else {
                live.push(other.to_string());
            }
        }
        live.sort();
        if let Some(holder) = live.first() {
            let holder = legacy_lock_holder(storage.as_ref(), holder, env);
            return Err(undo(VykarError::Locked(holder)));
        }
        Ok(Self {
            shared: Arc::new(LegacyKey {
                storage: Arc::clone(&storage),
                env: env.clone(),
                key,
                state: Mutex::new(LegacyKeyState {
                    last_rewrite: now.timestamp(),
                    lost: None,
                    rewrite_failed: false,
                }),
            }),
        })
    }

    pub(crate) fn key(&self) -> &str {
        &self.shared.key
    }

    /// Tests: one check ([`Self::check_fn`]).
    #[cfg(test)]
    pub(crate) fn check(&self) -> Result<()> {
        self.shared.check()
    }

    /// The check before every write, as a fence function: `LockExpired`
    /// once the key is gone (sticky, no further request), on a clock
    /// anomaly, or once the last confirmed rewrite is more than 5.5 h old
    /// (wall clock, so a suspended machine fails its next check); otherwise
    /// it rewrites the key when [`LEGACY_LOCK_REWRITE_SECS`] have passed
    /// since the last confirmed rewrite, then lists `locks/`. When that
    /// listing shows any other `locks/*.json` key the check deletes the key
    /// (best effort) and fails with `LockExpired`, sticky like a removed
    /// key. A failed rewrite (its PUT, or the LIST after it) is warned once
    /// and retried at the next check. Every function returned shares the
    /// state.
    pub(crate) fn check_fn(&self) -> FenceFn {
        let shared = Arc::clone(&self.shared);
        Arc::new(move || shared.check())
    }

    /// Delete the key; sends nothing when a check gave the key up. The error
    /// is the DELETE's.
    pub(crate) fn release(self) -> Result<()> {
        if self.shared.lock_state().lost.is_some() {
            return Ok(());
        }
        self.shared.storage.delete(&self.shared.key)
    }
}

impl LegacyKey {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, LegacyKeyState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lost_error(&self, lost: &Lost) -> VykarError {
        VykarError::LockExpired(match lost {
            Lost::Removed => format!(
                "the upgrade's lock key {} was removed (`vykar clear-sessions`, or a vykar 0.24 \
                 client on a machine with this hostname took it for stale); nothing more is \
                 written. Run `vykar upgrade` again",
                self.key
            ),
            Lost::Foreign(other) => format!(
                "another lock ({other}) appeared under locks/ beside the upgrade's lock key {} \
                 (a vykar 0.24 client on a machine with this hostname that took the upgrade's \
                 key for stale, or another `vykar upgrade` starting). The upgrade gave its key up \
                 and nothing more is written. Stop vykar 0.24 on machines with this \
                 hostname, then run `vykar upgrade` again",
                self.key
            ),
        })
    }

    /// The first (sorted) `locks/*.json` key other than this lock's own.
    fn foreign_lock(&self) -> Result<Option<String>> {
        let mut others: Vec<String> = self
            .storage
            .list(LEGACY_LOCKS_PREFIX)?
            .into_iter()
            .filter(|k| {
                *k != self.key && k.starts_with(LEGACY_LOCKS_PREFIX) && k.ends_with(".json")
            })
            .collect();
        others.sort();
        Ok(others.into_iter().next())
    }

    fn check(&self) -> Result<()> {
        // Held throughout: concurrent writes wait for one check.
        let mut state = self.lock_state();
        if let Some(lost) = &state.lost {
            return Err(self.lost_error(lost));
        }
        if !self.storage.exists(&self.key)? {
            let err = self.lost_error(&Lost::Removed);
            state.lost = Some(Lost::Removed);
            return Err(err);
        }
        let now_secs = self.env.now_utc().timestamp();
        let elapsed = now_secs - state.last_rewrite;
        if elapsed < 0 || now_secs < 0 {
            return Err(VykarError::LockExpired(
                "clock anomaly detected; refusing to write with a lock key vykar 0.24 may \
                 judge stale"
                    .into(),
            ));
        }
        if elapsed > LEGACY_LOCK_MAX_UNREWRITTEN_SECS {
            // The key is still ours: release deletes it.
            return Err(VykarError::LockExpired(format!(
                "the upgrade's lock key's last confirmed rewrite was {elapsed}s ago (limit \
                 {LEGACY_LOCK_MAX_UNREWRITTEN_SECS}s); a vykar 0.24 client may take it for \
                 stale. Nothing more is written; run `vykar upgrade` again"
            )));
        }
        if elapsed >= LEGACY_LOCK_REWRITE_SECS {
            let written = LegacyLockEntry::new(&self.env, self.env.now_utc())
                .encode()
                .and_then(|body| self.storage.put(&self.key, &body));
            if let Err(e) = written {
                if !state.rewrite_failed {
                    state.rewrite_failed = true;
                    warn!(
                        lock_key = %self.key,
                        "could not rewrite the upgrade's lock key ({e}); retrying at the \
                         next write"
                    );
                }
                return Ok(());
            }
            // A 0.24 client that reaped the key between the EXISTS and the
            // PUT and took its own lock is in this listing; the PUT brought
            // the key back beside it, so it is deleted again.
            match self.foreign_lock() {
                Ok(None) => {
                    state.last_rewrite = now_secs;
                    debug!(lock_key = %self.key, "upgrade lock key rewritten");
                }
                Ok(Some(other)) => {
                    if let Err(e) = self.storage.delete(&self.key) {
                        warn!(
                            lock_key = %self.key,
                            "could not delete the upgrade's lock key ({e}); remove it with \
                             `vykar clear-sessions`"
                        );
                    }
                    let lost = Lost::Foreign(other);
                    let err = self.lost_error(&lost);
                    state.lost = Some(lost);
                    return Err(err);
                }
                Err(e) => {
                    if !state.rewrite_failed {
                        state.rewrite_failed = true;
                        warn!(
                            lock_key = %self.key,
                            "could not list locks/ after rewriting the upgrade's lock key \
                             ({e}); retrying at the next write"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}

/// When a 0.24-shaped lock was written: its `time`, else the key's
/// 20-digit microsecond prefix.
fn legacy_lock_timestamp(
    entry: Option<&LegacyLockEntry>,
    key: &str,
) -> Option<chrono::DateTime<chrono::Utc>> {
    entry
        .and_then(|e| chrono::DateTime::parse_from_rfc3339(&e.time).ok())
        .map(|ts| ts.with_timezone(&chrono::Utc))
        .or_else(|| {
            let raw = key
                .strip_prefix(LEGACY_LOCKS_PREFIX)?
                .strip_suffix(".json")?;
            let (micros, _) = raw.split_once('-')?;
            if micros.len() != 20 || !micros.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            chrono::DateTime::from_timestamp_micros(micros.parse().ok()?)
        })
}

/// The holder of `key` for the `Locked` error:
/// no details when it cannot be read; its age since its `time` on `env`'s clock.
fn legacy_lock_holder(storage: &dyn StorageBackend, key: &str, env: &HostEnv) -> LockHolder {
    let entry = storage
        .get(key)
        .ok()
        .flatten()
        .and_then(|data| serde_json::from_slice::<LegacyLockEntry>(&data).ok());
    let details = entry.map(|entry| {
        let age = legacy_lock_timestamp(Some(&entry), key).map_or_else(
            || "unknown".to_string(),
            |ts| format_age_since(&env.now_utc(), &ts),
        );
        LockHolderDetails {
            hostname: entry.hostname,
            pid: entry.pid,
            age,
        }
    });
    LockHolder {
        key: key.to_string(),
        details,
    }
}
