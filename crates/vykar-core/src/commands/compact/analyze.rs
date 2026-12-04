//! Phase 1 of compact's pack phase: live and dead space per pack, and the
//! orphan rule.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::{debug, info, warn};

use crate::repo::Repo;
use crate::repo::control::CancelToken;
use crate::repo::pack_listing::ListedPack;
use crate::repo::sessions::LiveSession;
use vykar_protocol::{BLOB_LEN_PREFIX_SIZE, PACK_HEADER_SIZE};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::Result;
use vykar_types::pack_id::PackId;

use super::CompactStats;

/// Whether an orphan with mtime `mtime` may go: always at zero grace;
/// otherwise only with an mtime, a reading of "now", and an age of at
/// least `grace`.
fn old_enough(
    mtime: Option<std::time::SystemTime>,
    now: Option<vykar_storage::StoreNow>,
    grace: std::time::Duration,
) -> bool {
    if grace.is_zero() {
        return true;
    }
    match (mtime, now) {
        (Some(mtime), Some(now)) => now.age_of(mtime) >= grace,
        _ => false,
    }
}

/// Whether an orphan with mtime `mtime` lies before every live session's
/// horizon (the horizon rule): always with no live session; never when a
/// horizon is unknown (`None`) or the pack has no mtime.
fn before_horizons(
    mtime: Option<std::time::SystemTime>,
    horizons: &Option<Vec<std::time::SystemTime>>,
) -> bool {
    match horizons {
        Some(h) if h.is_empty() => true,
        Some(h) => mtime.is_some_and(|m| h.iter().all(|h| m < *h)),
        None => false,
    }
}

/// A live blob entry with its location in the source pack.
pub(super) struct LiveEntry {
    pub(super) chunk_id: ChunkId,
    pub(super) offset: u64,
    pub(super) length: u32,
}

/// Per-pack analysis of live vs dead space.
pub(super) struct PackAnalysis {
    pub(super) pack_id: PackId,
    pub(super) storage_key: String,
    pub(super) live_entries: Vec<LiveEntry>,
    pub(super) total_bytes: u64,
    pub(super) dead_bytes: u64,
}

/// Phase 1's tallies, counted from the parallel pack visits.
#[derive(Default)]
struct PackCounters {
    packs_total: AtomicU64,
    packs_corrupt: AtomicU64,
    packs_orphan: AtomicU64,
    packs_orphan_young: AtomicU64,
    packs_orphan_unknown_age: AtomicU64,
    packs_orphan_live: AtomicU64,
    /// Over the threshold but held back by the orphan rule.
    packs_repack_held: AtomicU64,
    blobs_live: AtomicU64,
}

impl PackCounters {
    /// Copy the tallies into the fields of `stats` of the same names.
    fn store_into(&self, stats: &mut CompactStats) {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        stats.packs_total = get(&self.packs_total);
        stats.packs_corrupt = get(&self.packs_corrupt);
        stats.packs_orphan = get(&self.packs_orphan);
        stats.packs_orphan_young = get(&self.packs_orphan_young);
        stats.packs_orphan_unknown_age = get(&self.packs_orphan_unknown_age);
        stats.packs_orphan_live = get(&self.packs_orphan_live);
        stats.packs_repack_held = get(&self.packs_repack_held);
        stats.blobs_live = get(&self.blobs_live);
    }
}

/// Phase 1 of [`compact_packs`]: live and dead space of every listed pack
/// (`discovered`) against the swept index, `concurrency` packs at a time, with the
/// pack counts tallied into `stats`. Returns the packs to repack (entries left,
/// at least `threshold` percent unused) or delete (no entry left), both only
/// when the orphan rule lets them go, most dead bytes first. Checks `cancel`
/// before it returns.
///
/// [`compact_packs`]: super::repack::compact_packs
pub(super) fn analyze_packs(
    repo: &Repo,
    discovered: &[ListedPack],
    threshold: f64,
    concurrency: usize,
    stats: &mut CompactStats,
    cancel: &CancelToken,
) -> Result<Vec<PackAnalysis>> {
    // Phase 1: Analyze live/dead space using the chunk index + pack sizes.
    // A pack's trailer frame (its `trailer_len` in the index) counts as
    // overhead, not as dead bytes: otherwise every repack of a small pack
    // would leave a new trailer of the same relative size, and the next
    // compact would repack it again. A pack recorded without a trailer
    // (`trailer_len` 0) whose bytes hold one is repacked at most once.
    //
    // Build a per-pack lookup from the chunk index, which the mark-and-sweep
    // before this has already swept: the swept entries' bytes count as dead,
    // and a pack left without entries is an orphan (Case B), deleted whole.
    //   pack_id → Vec<(chunk_id, stored_size, pack_offset)>
    let mut per_pack_lookup: HashMap<PackId, Vec<(ChunkId, u32, u64)>> = HashMap::new();
    for (chunk_id, entry) in repo.chunk_index().iter() {
        per_pack_lookup.entry(entry.pack_id).or_default().push((
            chunk_id,
            entry.stored_size,
            entry.pack_offset,
        ));
    }
    let trailer_lens: HashMap<PackId, u64> = per_pack_lookup
        .keys()
        .map(|p| {
            let len = repo.chunk_index().pack_trailer_len(p).unwrap_or(0);
            (*p, u64::from(len))
        })
        .collect();

    // For each discovered pack, compute live/dead space from its size and the
    // index. The size comes from the listing; `size()` only where it has none.
    let pack_header_size = PACK_HEADER_SIZE as u64;

    let analyses_mu: Mutex<Vec<PackAnalysis>> = Mutex::new(Vec::new());
    let counters = PackCounters::default();
    // "Now" on the store's clock: the mtime of
    // this run's newest marker key in its session listing, written before
    // that listing and so before the head read and every delete (an age
    // judged by it is at most the pack's age at its delete). The horizons
    // need no "now": each is a marker key's mtime moved back.
    let store_now = repo.store_time();
    let pack_grace = repo.pack_grace();
    // The horizon rule: an orphan goes only before every live session's
    // horizon. None = some horizon is unknown: no orphan goes this run.
    let horizons: Option<Vec<std::time::SystemTime>> = repo
        .live_sessions()
        .iter()
        .map(LiveSession::horizon)
        .collect();
    if horizons.is_none() {
        warn!(
            "compact: a live backup session's marker gives no horizon (malformed, or written \
             by an older vykar); no orphan pack is deleted this run"
        );
    }

    let storage = repo.storage().as_ref();
    crate::repo::bounded::for_each_bounded(concurrency, discovered, cancel, |p: &ListedPack| {
        counters.packs_total.fetch_add(1, Ordering::Relaxed);
        let (key, pack_id) = (&p.key, &p.pack_id);

        // Sized listings (S3, SFTP, local, REST >= 0.22) need no extra request.
        let pack_size = match p.size {
            Some(sz) => sz,
            None => match storage.size(key) {
                Ok(Some(sz)) => sz,
                Ok(None) => {
                    // Pack disappeared between list and size.
                    warn!("Pack {} disappeared before size check, skipping", pack_id);
                    counters.packs_corrupt.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                Err(e) => {
                    warn!("Skipping pack {} (size check failed): {}", pack_id, e);
                    counters.packs_corrupt.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            },
        };

        let index_entries = per_pack_lookup.get(pack_id);

        if let Some(entries) = index_entries {
            // Case A: pack has index entries (normal pack).
            let live_bytes: u64 = entries
                .iter()
                .map(|(_, stored_size, _)| BLOB_LEN_PREFIX_SIZE + *stored_size as u64)
                .sum();

            let trailer = trailer_lens.get(pack_id).copied().unwrap_or(0);
            // Sanity check: live bytes and the trailer can't exceed the
            // pack payload.
            if pack_size < pack_header_size
                || live_bytes.saturating_add(trailer) > pack_size - pack_header_size
            {
                warn!(
                    "Pack {} has inconsistent size (pack_size={}, live_bytes={}, header={}, trailer={}), marking corrupt",
                    pack_id, pack_size, live_bytes, pack_header_size, trailer
                );
                counters.packs_corrupt.fetch_add(1, Ordering::Relaxed);
                return;
            }

            let payload = pack_size - pack_header_size;
            let dead_bytes = payload - live_bytes - trailer;

            counters
                .blobs_live
                .fetch_add(entries.len() as u64, Ordering::Relaxed);

            if dead_bytes == 0 {
                return;
            }

            if unused_percent(dead_bytes, payload) >= threshold {
                // A repack source obeys the orphan rule too (T_pack old on
                // the store's clock and before every live horizon), since a
                // backup can give it a new entry after this run's head
                // read: journal recovery adopts a chunk the index lacks
                // into the pack that holds it, also a pack with entries (a
                // chunk another session committed first, whose other copy
                // was swept since). Such a backup can commit after this
                // batch's head (its create taken, it rebases) and name the
                // pack this run deletes. It adopts a pack only while it is
                // at most T_pack/2 old, and pulls its start back by that
                // age at its next marker write. A session registered after
                // sessions #1 adopts after that listing, so the pack was
                // younger than T_pack/2 then: not old. One listed live did
                // not adopt before its listed key was written (that key
                // would carry the pull-back, and the pack would lie inside
                // its horizon), so it adopts after that key, which is
                // younger than the 45 min staleness: the pack was younger
                // than T_pack/2 + 45 min then, not old. Cost: compact does
                // not repack packs younger than T_pack (a young pack's
                // chunks are mostly a young segment's additions, which the
                // sweep keeps anyway) or newer than a live backup's start.
                if !(old_enough(p.mtime, store_now, pack_grace)
                    && before_horizons(p.mtime, &horizons))
                {
                    counters.packs_repack_held.fetch_add(1, Ordering::Relaxed);
                    debug!(%pack_id, "keeping a pack young or inside a live backup's horizon from the repack");
                    return;
                }
                let mut live_entries: Vec<LiveEntry> = entries
                    .iter()
                    .map(|(chunk_id, stored_size, pack_offset)| LiveEntry {
                        chunk_id: *chunk_id,
                        offset: *pack_offset,
                        length: *stored_size,
                    })
                    .collect();
                // Sort by offset for deterministic output and sequential reads.
                live_entries.sort_by_key(|e| e.offset);

                analyses_mu
                    .lock()
                    .expect("compact analyses lock not poisoned")
                    .push(PackAnalysis {
                        pack_id: *pack_id,
                        storage_key: key.clone(),
                        live_entries,
                        total_bytes: payload,
                        dead_bytes,
                    });
            }
        } else {
            // Case B: orphan pack (no index entries).
            counters.packs_orphan.fetch_add(1, Ordering::Relaxed);

            // A pack with no entry left (never committed, or emptied by this
            // run's sweep) goes only once T_pack old and before every live
            // horizon, and on a multi-writer repository after a head this run
            // created (the sweep head or the orphan fence in `compact_packs`). Its entries
            // were old (the sweep keeps young backup segments' additions),
            // but its own age is not bounded by theirs: a repack output, a
            // base folded from maintenance segments, or a zero test grace.
            if !old_enough(p.mtime, store_now, pack_grace) {
                if p.mtime.is_none() || store_now.is_none() {
                    counters
                        .packs_orphan_unknown_age
                        .fetch_add(1, Ordering::Relaxed);
                } else {
                    counters.packs_orphan_young.fetch_add(1, Ordering::Relaxed);
                }
                debug!(%pack_id, "keeping a young orphan pack");
                return;
            }
            // The horizon rule: not while a live backup may still name it.
            if !before_horizons(p.mtime, &horizons) {
                counters.packs_orphan_live.fetch_add(1, Ordering::Relaxed);
                debug!(%pack_id, "keeping an orphan pack inside a live backup's horizon");
                return;
            }

            let payload = pack_size.saturating_sub(pack_header_size);
            if payload > 0 {
                analyses_mu
                    .lock()
                    .expect("compact analyses lock not poisoned")
                    .push(PackAnalysis {
                        pack_id: *pack_id,
                        storage_key: key.clone(),
                        live_entries: Vec::new(),
                        total_bytes: payload,
                        dead_bytes: payload,
                    });
            }
        }
    });

    counters.store_into(stats);
    let repack_kept = stats.packs_repack_held;
    if repack_kept > 0 {
        info!(
            "compact: {repack_kept} pack(s) with unused space not repacked this run: younger \
             than the orphan grace (12 h) or inside a live backup's horizon"
        );
    }
    let unknown_age = stats.packs_orphan_unknown_age;
    if unknown_age > 0 {
        warn!(
            "compact: the storage reported no modification times; {unknown_age} orphan \
             pack(s) of unknown age are kept"
        );
    }

    // Bail before Phase 2 if shutdown was requested during analysis.
    cancel.check()?;

    let mut analyses = analyses_mu
        .into_inner()
        .expect("compact analyses lock not poisoned");

    if stats.packs_corrupt > 0 {
        tracing::debug!(
            "{} corrupt pack(s) found; run `vykar check --verify-data` for details",
            stats.packs_corrupt
        );
    }
    if stats.packs_orphan > 0 {
        tracing::debug!(
            "{} orphan pack(s) found (present on disk but not referenced by index)",
            stats.packs_orphan
        );
    }

    // Sort by most wasteful first (highest dead bytes)
    analyses.sort_by_key(|a| Reverse(a.dead_bytes));
    Ok(analyses)
}

/// Dead bytes as a percentage of `payload` (0 for an empty payload).
fn unused_percent(dead_bytes: u64, payload: u64) -> f64 {
    #[allow(
        clippy::cast_precision_loss,
        reason = "ratio for a threshold, precision loss acceptable"
    )]
    if payload > 0 {
        (dead_bytes as f64 / payload as f64) * 100.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod pack_counters_tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::PackCounters;
    use crate::commands::compact::CompactStats;

    #[test]
    fn store_into_copies_each_counter_to_its_own_field() {
        let counters = PackCounters::default();
        let fields: [&AtomicU64; 8] = [
            &counters.packs_total,
            &counters.packs_corrupt,
            &counters.packs_orphan,
            &counters.packs_orphan_young,
            &counters.packs_orphan_unknown_age,
            &counters.packs_orphan_live,
            &counters.packs_repack_held,
            &counters.blobs_live,
        ];
        for (n, c) in (1..).zip(fields) {
            c.store(n, Ordering::Relaxed);
        }
        let mut stats = CompactStats::default();
        counters.store_into(&mut stats);
        assert_eq!(stats.packs_total, 1);
        assert_eq!(stats.packs_corrupt, 2);
        assert_eq!(stats.packs_orphan, 3);
        assert_eq!(stats.packs_orphan_young, 4);
        assert_eq!(stats.packs_orphan_unknown_age, 5);
        assert_eq!(stats.packs_orphan_live, 6);
        assert_eq!(stats.packs_repack_held, 7);
        assert_eq!(stats.blobs_live, 8);
    }
}
