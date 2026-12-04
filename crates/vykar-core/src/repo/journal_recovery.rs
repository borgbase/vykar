use std::collections::HashMap as StdHashMap;

use tracing::{debug, warn};

use crate::compress;
use crate::index::{
    DecodedJournal, JournalPack, LiveIndex, PENDING_JOURNAL_V2, PENDING_JOURNAL_VERSION,
    PendingIndexJournal, PendingPackEntry, decode_pending_journal,
};
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::Result;
use vykar_types::pack_id::PackId;

use super::ages::RECOVERY_MAX_PACK_AGE;
use super::control::CancelToken;
use super::format::{ObjectType, unpack_object_expect_with_context};
use super::host_env::Clock;
use super::pack_lookup::pack_mtimes;
use super::pack_recovery::{
    read_journal_trailers, verify_journal_pack_lens, verify_journal_packs_trailers,
};
use super::pack_trailer::trailer_frame_len;
use super::session_chunks::SessionChunks;
use super::session_journal::PENDING_INDEX_OBJECT_CONTEXT;
use super::sessions::{
    SESSION_STALE_SECS, SESSIONS_PREFIX, SessionEntry, parse_session_marker_key, session_index_key,
};

/// Result of recovering pending index journals from interrupted sessions.
pub struct PendingIndexRecovery {
    /// Total number of chunk entries recovered.
    pub recovered_chunks: usize,
    /// Session IDs whose journals were successfully recovered.
    pub recovered_sessions: Vec<String>,
    /// Store age of the oldest pack adopted (`None` when none was): the
    /// session's start is pulled back by it.
    pub oldest_pack_age: Option<std::time::Duration>,
    /// Journal packs not adopted because they are older than
    /// `RECOVERY_MAX_PACK_AGE` or of unknown age; their chunks are uploaded
    /// again.
    pub packs_too_old: usize,
}

/// Result of attempting to recover a single session's pending index journal.
enum RecoverResult {
    /// No journal data found at key.
    NotFound,
    /// Journal was corrupt (decrypt/decompress/deserialize failed).
    Corrupt,
    /// Successfully recovered `chunks` chunk entries (may be 0 if all
    /// already indexed, or every pack was too old).
    Ok {
        chunks: usize,
        packs_too_old: usize,
        oldest_pack_age: Option<std::time::Duration>,
    },
    /// Versioned journal from a newer binary. Left in storage untouched so
    /// that binary can still recover it.
    UnknownVersion,
    /// Unversioned journal from an older binary, which listed packs before
    /// their upload was confirmed. Not trusted; deleted.
    Legacy,
}

/// Marker state for a session's `.json` files during recovery scanning.
/// A session with several marker keys (a refresh writes the next
/// generation's key before it deletes an older one) takes the strongest:
/// `Active` over `Unknown` over `Stale`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MarkerState {
    /// Marker exists and was last written strictly more than
    /// `SESSION_STALE_SECS` ago (by its mtime on the store's clock; by its
    /// `last_refresh` when the listing reports no mtime).
    Stale,
    /// Marker exists but its age cannot be read: unreadable, or malformed
    /// and not yet stale by its mtime, or listed with an mtime while this
    /// session's own marker was not (no reading of "now").
    Unknown,
    /// Marker exists and was written within `SESSION_STALE_SECS`.
    Active,
}

/// The parts of the write session that recovery fills in, and the clock it
/// judges marker staleness by when the listing reports no mtime.
pub(crate) struct RecoveryTarget<'a> {
    /// Read once, right after the LIST of `sessions/`; used only for markers
    /// listed without an mtime.
    pub(crate) clock: &'a dyn Clock,
    /// The session's cancel token: stops the pack age lookups (a pack not
    /// looked up is of unknown age, so not adopted).
    pub(crate) cancel: &'a CancelToken,
    /// The recovered chunks not in the index, as positions of `journal`.
    pub(crate) chunks: &'a mut SessionChunks,
    pub(crate) recovered_index_keys: &'a mut Vec<String>,
    /// Seeded with every accepted pack so a re-interruption preserves it.
    pub(crate) journal: &'a mut PendingIndexJournal,
    /// The trailer frame length of every accepted pack (0: none), for the
    /// index entries of promoted chunks.
    pub(crate) pack_trailers: &'a mut StdHashMap<vykar_types::pack_id::PackId, u32>,
}

/// Recover chunk→pack mappings from previous interrupted sessions'
/// `pending_index` files. Scans all `.index` files under `sessions/`,
/// classifying each by the state of its session's `.json` markers.
///
/// A journal is recoverable if it is **orphaned** (no companion `.json`)
/// or **stale** (no companion `.json` written for 45 min by the store's
/// clock: its mtime against the newest mtime of this session's own marker
/// keys in the same listing). Active sessions and sessions with unreadable
/// markers are skipped.
///
/// A journal pack is adopted only while it is at most
/// `RECOVERY_MAX_PACK_AGE` (T_pack/2) old on the same clock (the journal
/// rule); one older, or of unknown age (no mtime, or
/// this session's own marker not listed), stays an orphan for compact and
/// its chunks are uploaded again. The oldest adopted pack's age is returned
/// so the caller pulls the session's start back by it.
///
/// A version-3 journal names each pack's ID, length and blob count only:
/// its chunk lists are read from the packs' trailers after the size and age
/// checks.
///
/// Must be called after the session is registered, before any chunk is
/// stored.
/// Returns the total number of recovered chunk entries. `persisted_packs` and
/// `width` steer the pack lookups (see `pack_lookup`).
pub(crate) fn recover_pending_index(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    chunk_index: &LiveIndex,
    own_session_id: &str,
    persisted_packs: usize,
    width: usize,
    target: &mut RecoveryTarget<'_>,
) -> Result<PendingIndexRecovery> {
    let listing = storage.list_meta(SESSIONS_PREFIX)?;
    let now = target.clock.now_utc();
    // "Now" on the store's clock: the newest write of this session's own
    // marker, in the same listing.
    let store_now = listing
        .iter()
        .filter(|o| parse_session_marker_key(&o.key).is_some_and(|(id, _)| id == own_session_id))
        .filter_map(|o| o.mtime)
        .max()
        .map(vykar_storage::StoreNow::at);
    let mtimes: StdHashMap<&str, Option<std::time::SystemTime>> =
        listing.iter().map(|o| (o.key.as_str(), o.mtime)).collect();
    let all_keys: Vec<String> = listing.iter().map(|o| o.key.clone()).collect();

    // Collect .index keys, skip our own session.
    let my_key = session_index_key(own_session_id);
    let index_keys: Vec<(String, String)> = all_keys
        .iter()
        .filter_map(|key| {
            let session_id = key
                .strip_prefix(SESSIONS_PREFIX)
                .and_then(|s| s.strip_suffix(".index"))?;
            Some((key.clone(), session_id.to_string()))
        })
        .filter(|(key, _)| *key != my_key)
        .collect();

    // Build the marker state map from .json keys. Only markers of the
    // sessions collected above are ever consulted, so only those are
    // fetched — a marker without a foreign journal (our own included)
    // cannot change the outcome.
    let journal_sessions: std::collections::HashSet<&str> =
        index_keys.iter().map(|(_, id)| id.as_str()).collect();
    let mut marker_states: StdHashMap<String, MarkerState> = StdHashMap::new();
    for key in &all_keys {
        let Some((session_id, _)) = parse_session_marker_key(key) else {
            continue;
        };
        if !journal_sessions.contains(session_id) {
            continue;
        }
        let mtime = mtimes.get(key.as_str()).copied().flatten();
        let state = match storage.get(key) {
            Ok(Some(data)) => {
                let ts = serde_json::from_slice::<SessionEntry>(&data)
                    .ok()
                    .and_then(|entry| {
                        chrono::DateTime::parse_from_rfc3339(&entry.last_refresh)
                            .or_else(|_| chrono::DateTime::parse_from_rfc3339(&entry.registered_at))
                            .ok()
                    });
                marker_state(
                    mtime,
                    store_now,
                    ts.map(|ts| ts.with_timezone(&chrono::Utc)),
                    now,
                )
            }
            _ => MarkerState::Unknown,
        };
        marker_states
            .entry(session_id.to_string())
            .and_modify(|s| *s = (*s).max(state))
            .or_insert(state);
    }

    let mut total_recovered = 0usize;
    let mut recovered_sessions = Vec::new();
    let mut packs_too_old = 0usize;
    let mut oldest_pack_age: Option<std::time::Duration> = None;
    for (index_key, session_id) in &index_keys {
        match marker_states.get(session_id) {
            None => {}                     // orphan — no .json, recoverable
            Some(MarkerState::Stale) => {} // stale — recoverable
            Some(MarkerState::Active) => continue,
            Some(MarkerState::Unknown) => continue,
        };

        match recover_single_index(
            storage,
            crypto,
            chunk_index,
            index_key,
            store_now,
            persisted_packs,
            width,
            target,
        ) {
            Ok(RecoverResult::Ok {
                chunks,
                packs_too_old: too_old,
                oldest_pack_age: oldest,
            }) => {
                target.recovered_index_keys.push(index_key.clone());
                recovered_sessions.push(session_id.clone());
                total_recovered += chunks;
                packs_too_old += too_old;
                oldest_pack_age = oldest_pack_age.max(oldest);
            }
            Ok(RecoverResult::Corrupt) => {
                // Only delete the corrupt .index — never touch .json markers.
                // Session marker lifecycle is managed by deregister_session()
                // and the stale-session reap (`sessions::reap_sessions`)
                // (newest marker written >45 min ago by its mtime).
                warn!(key = %index_key, "corrupt pending index journal, deleting");
                let _ = storage.delete(index_key);
            }
            Ok(RecoverResult::Legacy) => {
                warn!(
                    key = %index_key,
                    "discarding pending index journal from an older vykar version; \
                     its chunks will be uploaded again"
                );
                let _ = storage.delete(index_key);
            }
            Ok(RecoverResult::NotFound | RecoverResult::UnknownVersion) => {}
            Err(e) => {
                warn!(key = %index_key, error = %e, "failed to recover pending index, skipping");
            }
        }
    }

    if total_recovered > 0 {
        warn!(
            recovered_chunks = total_recovered,
            journals = target.recovered_index_keys.len(),
            "recovered pending index entries from interrupted sessions"
        );
    }
    Ok(PendingIndexRecovery {
        recovered_chunks: total_recovered,
        recovered_sessions,
        oldest_pack_age,
        packs_too_old,
    })
}

/// The state of a marker listed with `mtime` whose timestamp parsed to `ts`
/// (`None`: malformed). With an mtime it is judged on the store's clock
/// alone: stale once more than `SESSION_STALE_SECS` older than `store_now`,
/// malformed or not, and `Unknown` without a reading of "now" (fail closed).
/// Without an mtime its timestamp is judged against `local_now`.
fn marker_state(
    mtime: Option<std::time::SystemTime>,
    store_now: Option<vykar_storage::StoreNow>,
    ts: Option<chrono::DateTime<chrono::Utc>>,
    local_now: chrono::DateTime<chrono::Utc>,
) -> MarkerState {
    let stale_after = std::time::Duration::from_secs(SESSION_STALE_SECS as u64);
    match (mtime, store_now, ts) {
        (Some(mtime), Some(now), _) if now.age_of(mtime) > stale_after => MarkerState::Stale,
        (Some(_), Some(_), Some(_)) => MarkerState::Active,
        (Some(_), _, _) => MarkerState::Unknown,
        (None, _, Some(ts)) => {
            if local_now.signed_duration_since(ts).num_seconds() > SESSION_STALE_SECS {
                MarkerState::Stale
            } else {
                MarkerState::Active
            }
        }
        (None, _, None) => MarkerState::Unknown,
    }
}

/// Attempt to recover a single session's pending index journal.
#[allow(clippy::too_many_arguments)]
fn recover_single_index(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    chunk_index: &LiveIndex,
    key: &str,
    store_now: Option<vykar_storage::StoreNow>,
    persisted_packs: usize,
    width: usize,
    target: &mut RecoveryTarget<'_>,
) -> Result<RecoverResult> {
    let data = match storage.get(key)? {
        Some(d) => d,
        None => return Ok(RecoverResult::NotFound),
    };

    let compressed = match unpack_object_expect_with_context(
        &data,
        ObjectType::PendingIndex,
        PENDING_INDEX_OBJECT_CONTEXT,
        crypto,
    ) {
        Ok(c) => c,
        Err(e) => {
            warn!(key = %key, error = %e, "pending_index: decrypt failed");
            return Ok(RecoverResult::Corrupt);
        }
    };
    // Each stage's input is dropped once consumed: the pack checks below
    // make round trips while only the decoded entries are needed.
    drop(data);

    let serialized = match compress::decompress_metadata(&compressed) {
        Ok(s) => s,
        Err(e) => {
            warn!(key = %key, error = %e, "pending_index: decompress failed");
            return Ok(RecoverResult::Corrupt);
        }
    };
    drop(compressed);

    let wire = match decode_pending_journal(&serialized) {
        Ok(DecodedJournal::V2(w)) => w,
        Ok(DecodedJournal::V3(packs)) => {
            drop(serialized);
            return Ok(recover_v3(
                storage,
                crypto,
                chunk_index,
                key,
                &packs,
                store_now,
                persisted_packs,
                width,
                target,
            ));
        }
        Ok(DecodedJournal::Legacy) => return Ok(RecoverResult::Legacy),
        Ok(DecodedJournal::Unknown(v)) => {
            warn!(
                "pending_index {key}: journal version {v} not understood by this binary; \
                 leaving it in place"
            );
            return Ok(RecoverResult::UnknownVersion);
        }
        Err(e) => {
            warn!(key = %key, error = %e, "pending_index: deserialize failed");
            return Ok(RecoverResult::Corrupt);
        }
    };
    drop(serialized);

    debug!(
        key = %key,
        version = PENDING_JOURNAL_V2,
        packs = wire.len(),
        "found pending index from interrupted session, verifying packs\u{2026}"
    );

    let mut accepted = verify_journal_packs_trailers(storage, &wire, persisted_packs, width);
    let ids: Vec<PackId> = accepted.keys().copied().collect();
    let (ages, packs_too_old) = packs_young_enough(storage, &ids, store_now, width, target.cancel);
    accepted.retain(|id, _| ages.contains_key(id));
    let oldest_pack_age = ages.values().max().copied();
    let none_adopted = warn_too_old(key, packs_too_old, accepted.is_empty());

    let mut recovered = 0usize;
    let pack_count = wire.len();
    for pack_entry in wire {
        // Rejected packs were already logged by `verify_journal_packs`
        // and are not re-seeded into this session's journal.
        let Some(&trailer_len) = accepted.get(&pack_entry.pack_id) else {
            continue;
        };
        target.pack_trailers.insert(pack_entry.pack_id, trailer_len);

        // Seed the journal so a re-interruption preserves the pack; only
        // chunks not already in the chunk index (e.g. from a successful
        // prior save that didn't delete pending_index) are recovered.
        recovered += target
            .chunks
            .record_recovered(target.journal, pack_entry, |id| chunk_index.contains(id));
    }

    if !none_adopted {
        debug!(
            key = %key,
            version = PENDING_JOURNAL_V2,
            packs = pack_count,
            recovered_chunks = recovered,
            "recovered pending_index entries"
        );
    }
    Ok(RecoverResult::Ok {
        chunks: recovered,
        packs_too_old,
        oldest_pack_age,
    })
}

/// Recover a version-3 journal: size check against the journaled lengths,
/// age filter, then each remaining pack's chunk list from its trailer.
/// Packs are re-seeded in journal order; every rejection is logged and none
/// aborts.
#[allow(clippy::too_many_arguments)]
fn recover_v3(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    chunk_index: &LiveIndex,
    key: &str,
    packs: &[JournalPack],
    store_now: Option<vykar_storage::StoreNow>,
    persisted_packs: usize,
    width: usize,
    target: &mut RecoveryTarget<'_>,
) -> RecoverResult {
    debug!(
        key = %key,
        version = PENDING_JOURNAL_VERSION,
        packs = packs.len(),
        "found pending index from interrupted session, verifying packs\u{2026}"
    );

    // One entry per pack, in journal order: `verify_journal_pack_lens`
    // owns the duplicate rule.
    let sized = verify_journal_pack_lens(storage, packs, persisted_packs, width);
    let ids: Vec<PackId> = sized.iter().map(|p| p.pack_id).collect();
    let (ages, packs_too_old) = packs_young_enough(storage, &ids, store_now, width, target.cancel);
    let to_read: Vec<JournalPack> = sized
        .into_iter()
        .filter(|p| ages.contains_key(&p.pack_id))
        .collect();
    let mut chunk_lists = read_journal_trailers(storage, crypto, &to_read, width, target.cancel);
    let oldest_pack_age = to_read
        .iter()
        .filter(|p| chunk_lists.contains_key(&p.pack_id))
        .filter_map(|p| ages.get(&p.pack_id).copied())
        .max();
    let none_adopted = warn_too_old(key, packs_too_old, chunk_lists.is_empty());

    let mut recovered = 0usize;
    for p in &to_read {
        // Rejected packs were logged by `verify_journal_pack_lens` or
        // `read_journal_trailers` and are not re-seeded.
        let Some(chunks) = chunk_lists.remove(&p.pack_id) else {
            continue;
        };
        target
            .pack_trailers
            .insert(p.pack_id, trailer_frame_len(chunks.len()));
        recovered += target.chunks.record_recovered(
            target.journal,
            PendingPackEntry {
                pack_id: p.pack_id,
                chunks,
            },
            |id| chunk_index.contains(id),
        );
    }

    if !none_adopted {
        debug!(
            key = %key,
            version = PENDING_JOURNAL_VERSION,
            packs = packs.len(),
            recovered_chunks = recovered,
            "recovered pending_index entries"
        );
    }
    RecoverResult::Ok {
        chunks: recovered,
        packs_too_old,
        oldest_pack_age,
    }
}

/// The packs of `ids` at most `RECOVERY_MAX_PACK_AGE` old on the store's
/// clock, with their ages, and how many were older or of unknown age.
fn packs_young_enough(
    storage: &dyn StorageBackend,
    ids: &[PackId],
    store_now: Option<vykar_storage::StoreNow>,
    width: usize,
    cancel: &CancelToken,
) -> (StdHashMap<PackId, std::time::Duration>, usize) {
    // The journal rule: only packs at most T_pack/2 old on the store's
    // clock; unknown age is too old (fail closed).
    let mtimes = pack_mtimes(storage, ids, width, cancel);
    let mut young = StdHashMap::with_capacity(ids.len());
    let mut too_old = 0usize;
    for id in ids {
        let age = store_now
            .zip(mtimes.get(id).copied().flatten())
            .map(|(now, mtime)| now.age_of(mtime));
        match age {
            Some(age) if age <= RECOVERY_MAX_PACK_AGE => {
                young.insert(*id, age);
            }
            _ => too_old += 1,
        }
    }
    (young, too_old)
}

/// Log the packs not adopted for their age. Returns whether the journal
/// was not adopted at all on that account (`too_old > 0` and nothing
/// adopted).
fn warn_too_old(key: &str, too_old: usize, nothing_adopted: bool) -> bool {
    let none_adopted = too_old > 0 && nothing_adopted;
    if none_adopted {
        warn!(
            key = %key,
            "pending index journal not adopted ({too_old} packs too old or of unknown age); \
             their chunks are uploaded again"
        );
    } else if too_old > 0 {
        warn!(
            key = %key,
            packs = too_old,
            "journal pack(s) older than T_pack/2 or of unknown age are not recovered; \
             their chunks are uploaded again"
        );
    }
    none_adopted
}

/// Delete recovered `.index` files from storage after successful commit.
/// Never deletes `.json` markers — their lifecycle is managed by
/// `deregister_session()` and the stale-session reap
/// (`sessions::reap_sessions`).
/// Best-effort: logs on failure.
pub(crate) fn delete_recovered_indices(storage: &dyn StorageBackend, keys: &mut Vec<String>) {
    for index_key in keys.drain(..) {
        if let Err(e) = storage.delete(&index_key) {
            warn!(key = %index_key, error = %e, "failed to delete recovered index journal");
        }
    }
}

#[cfg(test)]
mod tests;
