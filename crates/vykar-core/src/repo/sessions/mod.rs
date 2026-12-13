//! Session markers: shared sessions (`sessions/<id>.json`) and exclusive
//! ones (`sessions/x-<id>.json`), their registration, heartbeat and
//! reaping, and the listings of the single-writer check and of the
//! exclusive refusal.
//!
//! The advisory lock of releases up to 0.24 and of development builds is
//! gone: `locks/` is read only by the v2/v3 upgrade's legacy key
//! (`legacy_lock::LegacyUpgradeLock`) and cleared by [`clear_legacy_locks`].

mod contention;
mod heartbeat;
mod host;
mod legacy;
mod marker;
mod reap;
mod register;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use super::host_env::HostEnv;

pub use heartbeat::SessionGuard;
pub use legacy::{LegacyLocks, clear_legacy_locks, legacy_locks};
#[cfg(any(test, feature = "testing"))]
pub use reap::list_sessions;
pub use reap::{
    LiveSession, StaleSessionsCleared, clear_all_sessions, clear_stale_sessions,
    list_session_entries,
};
pub use register::{Registration, deregister_session, register_session};

pub(crate) use contention::{retry_while_contended, single_writer_listing, wait_while_contended};
pub(crate) use host::{EntryAge, EntryHost, SameHost, same_host};
pub(crate) use legacy::LEGACY_LOCKS_PREFIX;
pub(crate) use marker::{
    EXCLUSIVE_CHECK_REUSE, MarkerFlags, MarkerReport, MarkerStamp, SessionMarker,
    commit_marker_check, head_landing_check,
};
pub(crate) use reap::{build_active_session_list, committing_sessions, reap_sessions_registered};
pub(crate) use register::{exclusive_listing, register_exclusive, register_session_with};

// Named outside this module only by tests (src/tests, sim): without the
// gate these re-exports are unused imports in the library build.
#[cfg(test)]
pub(crate) use contention::HeadWriter;
#[cfg(test)]
pub(crate) use heartbeat::{
    FAIL_HEARTBEAT_SPAWN, HEARTBEAT_POLL, HEARTBEAT_THREAD_NAME, HeartbeatAction, HeartbeatSchedule,
};
#[cfg(test)]
pub(crate) use marker::RefreshOutcome;
#[cfg(test)]
pub(crate) use reap::{cleanup_stale_sessions, cleanup_stale_sessions_keeping};
#[cfg(test)]
pub(crate) use register::register_session_inner;

/// Prefix of every session object: the markers `sessions/<id>.json`
/// (generation 0, written at registration, the shape every released binary
/// writes) and `sessions/<id>.<n>.json` (the `n`-th refresh attempt), and the
/// journal `sessions/<id>.index`. Of a session's markers the newest
/// generation is the live one.
pub(crate) const SESSIONS_PREFIX: &str = "sessions/";

/// Prefix of an exclusive session's ID (exclusive sessions): `x-` followed
/// by 32 hex. A shared session's ID is 32 hex and never starts with it, so a
/// listing alone tells an exclusive session's markers apart.
pub(crate) const EXCLUSIVE_ID_PREFIX: &str = "x-";

/// A fresh exclusive session ID: `x-` + 32 lowercase hex.
pub(crate) fn exclusive_session_id() -> String {
    format!("{EXCLUSIVE_ID_PREFIX}{:032x}", rand::random::<u128>())
}

/// Whether `session_id` (as `parse_session_marker_key` returns it) is an
/// exclusive session's.
pub fn is_exclusive_session(session_id: &str) -> bool {
    session_id.starts_with(EXCLUSIVE_ID_PREFIX)
}
/// Sessions whose newest marker was last written strictly longer ago than
/// this (by its mtime on the store's clock; by its `last_refresh` when the
/// listing reports no mtime) are treated as stale. Shared between maintenance cleanup
/// (`reap_sessions`) and pending-index recovery.
///
/// Set to 3× the 15-minute session heartbeat interval — two missed refreshes
/// still keep a session live, a third marks it dead.
pub(crate) const SESSION_STALE_SECS: i64 = 45 * 60;

/// Longest stretch without a successful marker write that the commit
/// rule tolerates ("not refreshed for more than 30 minutes"): two
/// refresh intervals, below the 45-minute staleness.
pub(crate) const MARKER_GAP_LIMIT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// How often the heartbeat refreshes the session marker.
pub(crate) const REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// How long a single-writer backup's commit protection waits for a compact
/// (and an exclusive session) before refusing.
///
/// A compact runs for hours on a large repository; a backup that finishes
/// uploading meanwhile waits for it rather than fail after all its uploads.
/// The cost: a backup waiting on a crashed session on another host waits
/// until the session's marker is stale (same-host dead sessions are reaped
/// at once) or this long, whichever comes first.
pub(crate) const COMMIT_MAX_WAIT: std::time::Duration = std::time::Duration::from_secs(2 * 3600);

/// Storage key of generation `generation` of a session's marker:
/// `sessions/<id>.json` for 0 (written at registration, the shape every
/// released binary writes), `sessions/<id>.<n>.json` for the `n`-th refresh
/// attempt. Session IDs contain no '.' (callers generate 32 hex digits, an
/// exclusive session `x-` + 32 hex).
pub(crate) fn session_marker_key_at(session_id: &str, generation: u64) -> String {
    if generation == 0 {
        format!("{SESSIONS_PREFIX}{session_id}.json")
    } else {
        format!("{SESSIONS_PREFIX}{session_id}.{generation}.json")
    }
}

/// [`session_marker_key_at`] for generation 0: `sessions/<id>.json`.
pub(crate) fn session_marker_key(session_id: &str) -> String {
    session_marker_key_at(session_id, 0)
}

/// Storage key for a session's pending index journal: `sessions/<id>.index`.
pub(crate) fn session_index_key(session_id: &str) -> String {
    format!("{SESSIONS_PREFIX}{session_id}.index")
}

/// The session and generation a `.json` key under `sessions/` names.
///
/// Total over such keys, so every marker counts (fail closed): a stem
/// `<x>.<n>` with `n` canonical decimal ≥ 1 (no leading zero) and `x`
/// non-empty is (`x`, n); any other stem is (stem, 0). `None` for keys
/// outside `sessions/`, without the `.json` suffix, or with an empty stem.
pub(crate) fn parse_session_marker_key(key: &str) -> Option<(&str, u64)> {
    let stem = key.strip_prefix(SESSIONS_PREFIX)?.strip_suffix(".json")?;
    if stem.is_empty() {
        return None;
    }
    if let Some((id, n)) = stem.rsplit_once('.')
        && !id.is_empty()
        && !n.is_empty()
        && !n.starts_with('0')
        && n.bytes().all(|b| b.is_ascii_digit())
        && let Ok(generation) = n.parse::<u64>()
    {
        return Some((id, generation));
    }
    Some((stem, 0))
}

/// GET marker key `key` and parse it. `Ok(None)` when the key is gone or
/// its body does not parse: callers that must tell the two apart (the
/// reap's `judge_session`, `committing_sessions`' first pass, pending
/// index recovery) read the key themselves. A failed GET is an error.
fn read_entry(
    storage: &dyn vykar_storage::StorageBackend,
    key: &str,
) -> vykar_types::error::Result<Option<SessionEntry>> {
    Ok(storage
        .get(key)?
        .and_then(|data| serde_json::from_slice::<SessionEntry>(&data).ok()))
}

/// The `.json` markers among `keys`, grouped by session ID (ascending), each
/// session's keys in ascending generation: the last is the live marker.
fn group_session_markers(keys: &[String]) -> std::collections::BTreeMap<&str, Vec<(u64, &str)>> {
    let mut sessions: std::collections::BTreeMap<&str, Vec<(u64, &str)>> =
        std::collections::BTreeMap::new();
    for key in keys {
        if let Some((id, generation)) = parse_session_marker_key(key) {
            sessions
                .entry(id)
                .or_default()
                .push((generation, key.as_str()));
        }
    }
    for markers in sessions.values_mut() {
        markers.sort_unstable();
    }
    sessions
}

/// A session marker stored at `sessions/<session_id>[.<n>].json`.
///
/// Its JSON, the marker key shapes and the timing constants (here and in
/// `ages`) are protocol between v6 clients, pinned in `tests::protocol_v6`:
/// changing them needs a new `config` feature name.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionEntry {
    pub hostname: String,
    pub pid: u32,
    pub registered_at: String,
    pub last_refresh: String,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub installation_id: Option<String>,
    #[serde(default)]
    pub pid_ns: Option<u64>,
    /// Time since the session's start (t0: its registration, pulled back by
    /// the store age of the oldest journal pack it recovered), suspend
    /// included, rounded up to a second, when this body was built. Compact
    /// reads it as the horizon mtime − elapsed_secs − M (the horizon rule).
    /// `None` from 0.24 and from development builds before this field:
    /// their horizon is unknown (−∞).
    #[serde(default)]
    pub elapsed_secs: Option<u64>,
    /// A backup from its commit mark until deregistration: it may create
    /// index heads, and its snapshot may not be listed yet. Absent when
    /// false, so an unflagged marker is what it was before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub committing: bool,
    /// A maintenance session that may create index heads, for its whole run
    /// (a compact that is not a dry run). Absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub writes_heads: bool,
}

impl SessionEntry {
    /// The marker of `env`'s process, registered at `registered_at`, last
    /// written at `last_refresh`. The one place that fills the identity
    /// fields. `elapsed_secs` is 0: registration's key is written before
    /// the session's start is stamped.
    pub(crate) fn new(
        env: &HostEnv,
        registered_at: DateTime<Utc>,
        last_refresh: DateTime<Utc>,
    ) -> Self {
        Self {
            hostname: env.host.hostname.clone(),
            pid: env.host.pid,
            registered_at: registered_at.to_rfc3339(),
            last_refresh: last_refresh.to_rfc3339(),
            boot_id: env.host.boot_id.clone(),
            installation_id: env.host.installation_id.clone(),
            pid_ns: env.host.pid_ns,
            elapsed_secs: Some(0),
            committing: false,
            writes_heads: false,
        }
    }

    /// When this marker says it was last written, on its writer's clock:
    /// `last_refresh`, or `registered_at` when `last_refresh` does not
    /// parse. `None` when neither parses (a malformed marker).
    pub(crate) fn written_at(&self) -> Option<DateTime<Utc>> {
        DateTime::parse_from_rfc3339(&self.last_refresh)
            .or_else(|_| DateTime::parse_from_rfc3339(&self.registered_at))
            .ok()
            .map(|ts| ts.with_timezone(&Utc))
    }
}

/// Default stale session threshold.
pub(crate) fn default_stale_session_duration() -> Duration {
    Duration::seconds(SESSION_STALE_SECS)
}

/// Format the age between `now` and an RFC3339 `timestamp` as a compact
/// human-readable string (e.g. `"2h"`, `"1d 3h"`, `"42m"`, `"12s"`).
///
/// Returns `"unknown"` if the timestamp fails to parse.
pub fn format_age(now: &chrono::DateTime<Utc>, timestamp: &str) -> String {
    let Ok(ts) = chrono::DateTime::parse_from_rfc3339(timestamp) else {
        return "unknown".to_string();
    };
    format_age_since(now, &ts.with_timezone(&Utc))
}

/// Same as [`format_age`] but for an already-parsed timestamp.
///
/// Sub-minute ages render in seconds: for session contention the difference
/// between a few-second commit and a minutes-long compact is the whole signal,
/// and flooring both to `"0m"` would erase it.
pub(crate) fn format_age_since(
    now: &chrono::DateTime<Utc>,
    then: &chrono::DateTime<Utc>,
) -> String {
    let dur = now.signed_duration_since(*then);
    let hours = dur.num_hours();
    if hours >= 24 {
        format!("{}d {}h", hours / 24, hours % 24)
    } else if hours > 0 {
        format!("{hours}h")
    } else {
        let mins = dur.num_minutes();
        if mins > 0 {
            format!("{mins}m")
        } else {
            format!("{}s", dur.num_seconds().max(0))
        }
    }
}
