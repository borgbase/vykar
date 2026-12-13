//! The stale-session reap and the listings built on it, `committing_sessions`,
//! and clearing sessions (`vykar clear-sessions`).

use chrono::{DateTime, Duration, Utc};
use tracing::debug;
use vykar_storage::{StorageBackend, StoreNow};
use vykar_types::error::{ActiveSessionDetails, ActiveSessionInfo, ActiveSessionList, Result};

use super::host::{EntryAge, EntryHost, SameHost, same_host};
use super::{
    SESSIONS_PREFIX, SessionEntry, default_stale_session_duration, format_age,
    group_session_markers, read_entry,
};
use crate::repo::ages::{CLOCK_PROBE_DEBRIS_AGE, MARGIN, is_probe_key};
use crate::repo::host_env::HostEnv;

/// List the IDs of all sessions with a marker, sorted, one per session.
#[cfg(any(test, feature = "testing"))]
pub fn list_sessions(storage: &dyn StorageBackend) -> Result<Vec<String>> {
    let keys = storage.list(SESSIONS_PREFIX)?;
    Ok(group_session_markers(&keys)
        .into_keys()
        .map(String::from)
        .collect())
}

/// [`reap_sessions`] by `max_age`, returning the IDs of the cleaned
/// sessions (tests).
#[cfg(test)]
pub(crate) fn cleanup_stale_sessions(
    storage: &dyn StorageBackend,
    max_age: Duration,
    env: &HostEnv,
    now: Option<StoreNow>,
) -> Result<Vec<String>> {
    cleanup_stale_sessions_keeping(storage, max_age, env, now).map(|(cleaned, _)| cleaned)
}

/// [`reap_sessions`] by `max_age`, returning the cleaned and the kept
/// sessions (tests).
#[cfg(test)]
pub(crate) fn cleanup_stale_sessions_keeping(
    storage: &dyn StorageBackend,
    max_age: Duration,
    env: &HostEnv,
    now: Option<StoreNow>,
) -> Result<(Vec<String>, Vec<LiveSession>)> {
    reap_sessions_aged(storage, max_age, env, ReapNow::Known(now), true)
        .map(|(cleaned, kept, _)| (cleaned, kept))
}

/// Where [`reap_sessions`] reads "now" on the store's clock.
pub(crate) enum ReapNow<'a> {
    /// Read already by the caller (the mtime of a key it wrote; `None`:
    /// unknown).
    Known(Option<StoreNow>),
    /// The caller's own registered session (a maintenance run): "now"
    /// is the mtime of its newest key in this listing, written before
    /// the listing; the session itself is neither reaped nor returned
    /// as live.
    OwnSession(&'a str),
}

/// The stale-session reap and live listing of a maintenance run
/// (compact's sessions #1): [`reap_sessions`] from one listing of
/// `sessions/`, "now" being the mtime of `own`'s newest key in it
/// ([`ReapNow::OwnSession`]). Returns the cleaned sessions, the live
/// ones other than `own`, and that "now" (`None` when the listing
/// reports no mtime for it).
pub(crate) fn reap_sessions_registered(
    storage: &dyn StorageBackend,
    env: &HostEnv,
    own: &str,
) -> Result<(Vec<String>, Vec<LiveSession>, Option<StoreNow>)> {
    reap_sessions(storage, env, ReapNow::OwnSession(own), true)
}

/// How one session's newest listed marker key is judged (the body of
/// [`reap_sessions`]' first pass).
pub(super) enum Judged {
    /// Stale by age, or left on this machine: every listed key of it may be
    /// deleted.
    Stale,
    /// Kept: live, or unreadable while young or without an mtime, or gone
    /// since the LIST.
    Live(LiveSession),
}

/// Judge session `session_id` by its newest listed marker key `newest`, the
/// listing's `mtimes`, "now" on the store's clock and `local_now`. GETs
/// `newest` once; a GET that finds nothing is live with no entry (the
/// session may still be live: a rotation or a deregistration). A malformed
/// body is judged by its mtime alone; otherwise the session is stale when
/// older than `max_age` or left on this machine ([`same_host`]).
#[allow(clippy::too_many_arguments)]
pub(super) fn judge_session(
    storage: &dyn StorageBackend,
    session_id: &str,
    newest: &str,
    mtimes: &std::collections::HashMap<&str, Option<std::time::SystemTime>>,
    now: Option<StoreNow>,
    env: &HostEnv,
    local_now: DateTime<Utc>,
    max_age: Duration,
) -> Result<Judged> {
    let mtime = mtimes.get(newest).copied().flatten();
    let keep = |entry: Option<SessionEntry>| {
        Judged::Live(LiveSession {
            session_id: session_id.to_string(),
            entry,
            mtime,
        })
    };
    let Some(data) = storage.get(newest)? else {
        // Gone since the LIST (a rotation or a deregistration): the
        // session may still be live, so its journal is kept.
        return Ok(keep(None));
    };
    let entry = serde_json::from_slice::<SessionEntry>(&data).ok();
    let ts = entry.as_ref().and_then(SessionEntry::written_at);
    let age = EntryAge::of(mtime, now, env, || {
        ts.map(|ts| local_now.signed_duration_since(ts))
    });
    let (Some(entry), Some(_)) = (entry, ts) else {
        // Unparseable .json or a bad timestamp: we cannot read who wrote
        // it. Judged by its mtime alone; while young (or without an
        // mtime) it is preserved, so compact's horizon is −∞ while it is
        // young (fail-closed), together with its `.index`.
        if matches!(age, EntryAge::Store(_)) && age.exceeds(max_age) {
            debug!(
                session_id,
                ?age,
                "cleaning malformed session marker, stale by its mtime"
            );
            return Ok(Judged::Stale);
        }
        return Ok(keep(None));
    };

    let is_stale_by_age = age.exceeds(max_age);
    let verdict = same_host(
        &EntryHost {
            hostname: &entry.hostname,
            pid: entry.pid,
            boot_id: entry.boot_id.as_deref(),
            installation_id: entry.installation_id.as_deref(),
            pid_ns: entry.pid_ns,
            age: age.as_std(),
        },
        env,
    );
    let is_left_local = matches!(verdict, SameHost::DeadProcess | SameHost::EarlierBoot);
    if is_stale_by_age {
        debug!(session_id, ?age, "cleaning stale session");
        Ok(Judged::Stale)
    } else if is_left_local {
        debug!(
            session_id,
            pid = entry.pid,
            ?verdict,
            "cleaning session left on this machine"
        );
        Ok(Judged::Stale)
    } else {
        Ok(keep(Some(entry)))
    }
}

/// Remove sessions whose marker is older than [`SESSION_STALE_SECS`](super::SESSION_STALE_SECS), or
/// left on this machine. Returns the IDs of the cleaned sessions, the
/// sessions it kept and the "now" it judged ages by. The kept sessions are
/// in ascending session ID order, from the same listing and GETs of each
/// session's newest key: one whose newest key is malformed, or gone since
/// the LIST, has `entry: None` (no horizon).
///
/// A session is judged by its newest listed marker key; when that one is
/// stale, every listed key of the session is deleted, and an older key of a
/// session whose newest key is fresh is kept.
///
/// Ages are on the store's clock: (`now` − the marker key's mtime), `now`
/// being the mtime of an object the caller has just written. The timestamps inside a marker are used only
/// when the listing reports no mtime; with an mtime but no `now` nothing is
/// stale by age (fail closed). A malformed marker (unparseable JSON or bad
/// timestamps) is judged by its mtime alone: it is preserved, and keeps
/// compact from deleting orphan packs, while younger than the stale age, and is reaped like any stale
/// marker after that; without an mtime it is preserved.
///
/// `delete_orphan_journals`: whether the second pass runs (a backup's
/// single-writer listing skips it, so a crashed session's journal keeps its
/// grace until the next maintenance, as before backups listed sessions at
/// their commit). `.index` journals for cleaned sessions are **preserved**
/// so the next backup can recover uploaded-but-uncommitted chunks via
/// `recover_pending_index()`. Orphaned `.index` files from a *prior*
/// cleanup run (no companion `.json` and not cleaned this invocation) are
/// deleted by the second pass — they already had their grace period. With
/// "now" known, the second pass also removes probes under `sessions/` (the
/// put-if-absent check's, the existing-pack clock's) older than
/// [`CLOCK_PROBE_DEBRIS_AGE`] (debris of a failed delete), best effort.
///
/// `env` gives the fallback time and enables same-host detection: if
/// `same_host` finds the session was left by a dead process or an earlier
/// boot of this machine, it is treated as stale regardless of age. Sessions
/// from other hosts, other installations and old clients are only cleaned
/// by the stale-age timeout.
pub(super) fn reap_sessions(
    storage: &dyn StorageBackend,
    env: &HostEnv,
    now: ReapNow<'_>,
    delete_orphan_journals: bool,
) -> Result<(Vec<String>, Vec<LiveSession>, Option<StoreNow>)> {
    reap_sessions_aged(
        storage,
        default_stale_session_duration(),
        env,
        now,
        delete_orphan_journals,
    )
}

/// [`reap_sessions`] judging staleness by `max_age` (tests pass other ages).
fn reap_sessions_aged(
    storage: &dyn StorageBackend,
    max_age: Duration,
    env: &HostEnv,
    now: ReapNow<'_>,
    delete_orphan_journals: bool,
) -> Result<(Vec<String>, Vec<LiveSession>, Option<StoreNow>)> {
    let local_now = env.now_utc();
    let listing = storage.list_meta(SESSIONS_PREFIX)?;
    let mtimes: std::collections::HashMap<&str, Option<std::time::SystemTime>> =
        listing.iter().map(|o| (o.key.as_str(), o.mtime)).collect();
    let keys: Vec<String> = listing.iter().map(|o| o.key.clone()).collect();
    let groups = group_session_markers(&keys);
    let (now, own) = match now {
        ReapNow::Known(now) => (now, None),
        ReapNow::OwnSession(own) => {
            let now = groups
                .get(own)
                .and_then(|m| m.last())
                .and_then(|&(_, key)| StoreNow::of_written(&listing, key));
            (now, Some(own))
        }
    };
    let mut cleaned = Vec::new();
    let mut kept = Vec::new();
    // Track which session IDs survived the first pass (not deleted).
    let mut surviving_markers: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Track session IDs cleaned in this invocation — their .index files get
    // a one-run grace period so the next backup can recover the journal.
    let mut cleaned_ids: std::collections::HashSet<String> = std::collections::HashSet::new();

    // First pass: the .json session markers, per session.
    for (session_id, markers) in groups {
        if Some(session_id) == own {
            surviving_markers.insert(session_id.to_string());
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
                    storage.delete(key)?;
                }
                cleaned_ids.insert(session_id.to_string());
                cleaned.push(session_id.to_string());
            }
            Judged::Live(live) => {
                surviving_markers.insert(session_id.to_string());
                kept.push(live);
            }
        }
    }

    // Second pass: clean orphaned .index files whose .json marker no longer exists
    // AND that were not cleaned in *this* invocation. Files cleaned this run get
    // a one-run grace period so the next backup can recover their journal via
    // `recover_pending_index()`.
    for key in keys.iter().filter(|_| delete_orphan_journals) {
        if let Some(id) = key
            .strip_prefix(SESSIONS_PREFIX)
            .and_then(|s| s.strip_suffix(".index"))
            && !surviving_markers.contains(id)
            && !cleaned_ids.contains(id)
        {
            storage.delete(key)?;
        }
        if let Some(now) = now
            && is_probe_key(key)
            && !key.ends_with(".json")
            && !key.ends_with(".index")
            && mtimes
                .get(key.as_str())
                .copied()
                .flatten()
                .is_some_and(|m| now.age_of(m) > CLOCK_PROBE_DEBRIS_AGE)
            && let Err(e) = storage.delete(key)
        {
            debug!(key, error = %e, "could not delete an old probe");
        }
    }

    Ok((cleaned, kept, now))
}

/// Sessions #2 of a compact (architecture.md, "Maintenance sessions"):
/// one listing of `sessions/` and a GET of each other session's newest
/// key. Returns the IDs of the sessions that are committing: their newest
/// key carries `committing`, or is malformed, or is gone on GET twice
/// (fail closed: a gone newest key can be a rotation the listing
/// half-saw). A key gone on GET is listed again once; a session with no
/// key left then has deregistered, which a backup does only after its
/// snapshot PUT. Reaps nothing. `own` is the caller's session.
pub(crate) fn committing_sessions(storage: &dyn StorageBackend, own: &str) -> Result<Vec<String>> {
    let keys = storage.list(SESSIONS_PREFIX)?;
    let mut committing = Vec::new();
    let mut unread: Vec<String> = Vec::new();
    for (session_id, markers) in group_session_markers(&keys) {
        if session_id == own {
            continue;
        }
        let Some(&(_, newest)) = markers.last() else {
            continue;
        };
        match storage.get(newest)? {
            None => unread.push(session_id.to_string()),
            Some(data) => match serde_json::from_slice::<SessionEntry>(&data) {
                Ok(entry) if !entry.committing => {}
                _ => committing.push(session_id.to_string()),
            },
        }
    }
    if !unread.is_empty() {
        let keys = storage.list(SESSIONS_PREFIX)?;
        let sessions = group_session_markers(&keys);
        for id in unread {
            let Some(&(_, newest)) = sessions.get(id.as_str()).and_then(|m| m.last()) else {
                debug!(
                    session_id = id,
                    "session deregistered during compact's second session listing"
                );
                continue;
            };
            let entry = read_entry(storage, newest)?;
            if entry.is_none_or(|e| e.committing) {
                committing.push(id);
            }
        }
    }
    committing.sort();
    Ok(committing)
}

/// List all sessions with their parsed marker, one per session, in
/// ascending session ID order.
///
/// Returns `(session_id, Option<SessionEntry>)` pairs for the newest listed
/// marker key of each session. The entry is `None` if that marker could not
/// be parsed (malformed JSON) or vanished since the LIST; a session with any
/// listed key is reported.
pub fn list_session_entries(
    storage: &dyn StorageBackend,
) -> Result<Vec<(String, Option<SessionEntry>)>> {
    let keys = storage.list(SESSIONS_PREFIX)?;
    let mut entries = Vec::new();
    for (session_id, markers) in group_session_markers(&keys) {
        let Some(&(_, newest)) = markers.last() else {
            continue;
        };
        let entry = read_entry(storage, newest)?;
        entries.push((session_id.to_string(), entry));
    }
    Ok(entries)
}

/// A session whose marker survived the stale-session cleanup, as one
/// listing of `sessions/` and a GET of its newest key saw it.
#[derive(Clone, Debug)]
pub struct LiveSession {
    pub session_id: String,
    /// The newest key's body; `None` when it does not parse or vanished
    /// since the listing.
    pub entry: Option<SessionEntry>,
    /// The newest key's mtime on the store's clock; `None` when the listing
    /// reports none.
    pub mtime: Option<std::time::SystemTime>,
}

impl LiveSession {
    /// The horizon: mtime − elapsed_secs − `MARGIN`. `None` (−∞: no
    /// orphan pack may go) when the body, its `elapsed_secs` or the mtime
    /// is unknown, or the subtraction underflows.
    pub(crate) fn horizon(&self) -> Option<std::time::SystemTime> {
        let elapsed = self.entry.as_ref()?.elapsed_secs?;
        let back = std::time::Duration::from_secs(elapsed).checked_add(MARGIN)?;
        self.mtime?.checked_sub(back)
    }
}

/// Build an [`ActiveSessionList`] from raw `list_session_entries` output.
///
/// Parseable entries are rendered with host/pid/age; entries with `None`
/// (malformed JSON) are passed through as `ActiveSessionInfo { details: None }`
/// so `ActiveSessionList`'s `Display` surfaces them to the operator instead
/// of silently dropping them — the fail-closed policy of
/// `Repo::refuse_live_sessions`.
pub(crate) fn build_active_session_list(
    entries: Vec<(String, Option<SessionEntry>)>,
    now: &chrono::DateTime<chrono::Utc>,
) -> ActiveSessionList {
    let infos = entries
        .into_iter()
        .map(|(id, entry)| ActiveSessionInfo {
            id,
            details: entry.map(|e| ActiveSessionDetails {
                hostname: e.hostname,
                pid: e.pid,
                age: format_age(now, &e.last_refresh),
            }),
        })
        .collect();
    ActiveSessionList(infos)
}

/// Delete all files under `sessions/` regardless of parse result.
///
/// Returns the number of files removed. This is a recovery mechanism that
/// cleans `.json` markers, `.index` journals, and any other stray files.
pub fn clear_all_sessions(storage: &dyn StorageBackend) -> Result<usize> {
    let keys = storage.list(SESSIONS_PREFIX)?;
    let mut removed = 0usize;
    for key in &keys {
        if key.starts_with(SESSIONS_PREFIX) {
            storage.delete(key)?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// What [`clear_stale_sessions`] did.
#[derive(Debug)]
pub struct StaleSessionsCleared {
    /// The sessions whose listed marker keys were deleted, ascending.
    pub removed: Vec<String>,
    /// The sessions kept, ascending: live, or not provably stale (an
    /// unreadable marker while young or listed without an mtime, a newest
    /// key gone since the listing).
    pub live: Vec<LiveSession>,
    /// Whether "now" on the store's clock was read. `false`: the clock
    /// probe failed or was listed without an mtime; no marker listed with an
    /// mtime is then stale by age (one of this machine whose process is
    /// provably gone still is removed, and one listed without an mtime is
    /// judged by its own timestamps, as reaping does).
    pub store_now_known: bool,
}

/// `vykar clear-sessions --stale`: remove exactly the session markers the
/// reaping of every backup and maintenance run would remove, and no other.
/// "Now" on the store's clock is read with a clock probe under `sessions/`
/// (`StoreClock::in_sessions`, the existing-pack check's: the mtime the
/// store gives an object this call writes), since this caller has no
/// marker of its own; a failed probe is "now unknown" (fail closed). Then
/// `reap_sessions` (the maintenance reap, without
/// its second pass) judges every session as the reapers do
/// (`judge_session`: stale past `SESSION_STALE_SECS` on that clock, or left
/// on this machine by a process that is provably gone, `same_host`) and
/// deletes only the listed keys of the sessions it judged stale. A heartbeat that writes a
/// session's next key after the listing is not deleted (no key is ever
/// written twice) and its writer sees its superseded key gone. A live
/// marker, committing, compacting or exclusive alike, is never touched.
/// Nothing else under `sessions/` is touched: a crash-recovery journal
/// (`sessions/<id>.index`) stays, also one whose marker is gone, so the
/// next backup can still recover from it (only maintenance's reap removes
/// orphan journals), and old probe debris stays for maintenance too. Needs
/// no passphrase and no registration.
///
/// # Errors
///
/// A failed listing, GET or DELETE of a stale marker key.
pub fn clear_stale_sessions(
    storage: &dyn StorageBackend,
    env: &HostEnv,
) -> Result<StaleSessionsCleared> {
    let now = crate::repo::ages::StoreClock::in_sessions()
        .now(storage, env)
        .0;
    let (removed, live, _) = reap_sessions(storage, env, ReapNow::Known(now), false)?;
    Ok(StaleSessionsCleared {
        removed,
        live,
        store_now_known: now.is_some(),
    })
}

#[cfg(test)]
mod tests {
    use crate::repo::sessions::{SessionEntry, build_active_session_list, read_entry};
    use crate::testutil::MemoryBackend;
    use vykar_storage::StorageBackend;

    fn entry(hostname: &str, pid: u32, last_refresh: &str) -> SessionEntry {
        SessionEntry {
            hostname: hostname.to_string(),
            pid,
            registered_at: last_refresh.to_string(),
            last_refresh: last_refresh.to_string(),
            boot_id: None,
            installation_id: None,
            pid_ns: None,
            elapsed_secs: None,
            committing: false,
            writes_heads: false,
        }
    }

    #[test]
    fn written_at_prefers_last_refresh_then_registered_at() {
        let refreshed = "2026-01-02T03:04:05Z";
        let registered = "2026-01-01T00:00:00Z";
        let at = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .unwrap()
                .with_timezone(&chrono::Utc)
        };
        let both = SessionEntry {
            registered_at: registered.into(),
            ..entry("h", 1, refreshed)
        };
        assert_eq!(both.written_at(), Some(at(refreshed)));
        let bad_refresh = SessionEntry {
            registered_at: registered.into(),
            ..entry("h", 1, "garbage")
        };
        assert_eq!(bad_refresh.written_at(), Some(at(registered)));
        assert_eq!(entry("h", 1, "garbage").written_at(), None);
        let offset = entry("h", 1, "2026-01-02T05:04:05+02:00").written_at();
        assert_eq!(offset, Some(at(refreshed)));
        assert_eq!(offset.unwrap().timezone(), chrono::Utc);
    }

    #[test]
    fn read_entry_merges_gone_and_malformed() {
        let storage = MemoryBackend::new();
        assert!(
            read_entry(&storage, "sessions/gone.json")
                .unwrap()
                .is_none()
        );
        storage.put("sessions/bad.json", b"not json").unwrap();
        assert!(read_entry(&storage, "sessions/bad.json").unwrap().is_none());
        let written = entry("host-a", 7, "2026-01-02T03:04:05Z");
        storage
            .put("sessions/ok.json", &serde_json::to_vec(&written).unwrap())
            .unwrap();
        let read = read_entry(&storage, "sessions/ok.json").unwrap().unwrap();
        assert_eq!((read.hostname.as_str(), read.pid), ("host-a", 7));
    }

    #[test]
    fn build_list_formats_parseable_entry() {
        let now = chrono::Utc::now();
        let fifteen_min_ago = (now - chrono::Duration::minutes(15)).to_rfc3339();
        let entries = vec![(
            "sess1".to_string(),
            Some(entry("host-a", 7, &fifteen_min_ago)),
        )];

        let list = build_active_session_list(entries, &now);

        assert_eq!(list.0.len(), 1);
        let d = list.0[0].details.as_ref().expect("should be parseable");
        assert_eq!(list.0[0].id, "sess1");
        assert_eq!(d.hostname, "host-a");
        assert_eq!(d.pid, 7);
        assert!(!d.age.is_empty() && d.age != "unknown");
        assert!(!list.0.iter().any(|s| s.details.is_none()));
    }

    #[test]
    fn build_list_preserves_malformed_entry() {
        let now = chrono::Utc::now();
        let entries = vec![("corrupt".to_string(), None)];

        let list = build_active_session_list(entries, &now);

        assert_eq!(list.0.len(), 1);
        assert_eq!(list.0[0].id, "corrupt");
        assert!(list.0[0].details.is_none(), "None must be preserved");
        assert!(list.0.iter().any(|s| s.details.is_none()));
    }

    #[test]
    fn build_list_mixed_entries() {
        let now = chrono::Utc::now();
        let recent = (now - chrono::Duration::minutes(5)).to_rfc3339();
        let entries = vec![
            ("live".to_string(), Some(entry("host-b", 99, &recent))),
            ("corrupt".to_string(), None),
        ];

        let list = build_active_session_list(entries, &now);

        assert_eq!(list.0.len(), 2);
        assert!(list.0[0].details.is_some());
        assert!(list.0[1].details.is_none());
        assert!(list.0.iter().any(|s| s.details.is_none()));
    }

    #[test]
    fn display_includes_remediation_hint() {
        let now = chrono::Utc::now();
        let recent = (now - chrono::Duration::minutes(5)).to_rfc3339();
        let list =
            build_active_session_list(vec![("s".to_string(), Some(entry("h", 1, &recent)))], &now);

        let rendered = format!("{list}");
        assert!(
            rendered.contains("vykar clear-sessions"),
            "display must mention the remediation command, got: {rendered}"
        );
        assert!(rendered.contains("host=h"));
        assert!(rendered.contains("pid=1"));
    }

    #[test]
    fn display_malformed_entry_is_not_awkward() {
        let now = chrono::Utc::now();
        let list = build_active_session_list(vec![("corrupt".to_string(), None)], &now);

        let rendered = format!("{list}");
        // Must not produce phrases like "last refresh unknown (malformed marker) ago".
        assert!(
            !rendered.contains("last refresh"),
            "malformed entries should use their own format, got: {rendered}"
        );
        assert!(rendered.contains("malformed marker"));
    }
}
