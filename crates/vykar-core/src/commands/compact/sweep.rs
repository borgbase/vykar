//! Compact's mark and sweep: the index entries no live snapshot references,
//! removed under a sweep head.

use std::collections::HashSet;

use tracing::{debug, info, warn};

use crate::commands::mark;
use crate::index::head::{SegmentKind, SegmentRef};
use crate::index::sweep_record::{SWEEP_RECORD_VERSION, SweepRecord};
use crate::repo::control::CancelToken;
use crate::repo::index_store;
use crate::repo::index_write::{MaintenanceWrite, PendingSweep};
use crate::repo::sessions;
use crate::repo::{Repo, RepoWriter};
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

use super::{COMPACT_MARK_ATTEMPTS, SweepSkipped, head_moved, mark_snapshots};

/// What the mark found, before anything is written.
struct SweepPlan {
    snapshots: Vec<vykar_types::snapshot_id::SnapshotId>,
    tree_set: mark::TreeChunkSet,
    /// Unmarked entries, in chunk-ID order, with their stored sizes.
    unreferenced: Vec<(ChunkId, u32)>,
    entries_live: u64,
    bytes_live: u64,
    references: u64,
    referenced_bytes: u64,
}

impl SweepPlan {
    fn bytes_removed(&self) -> u64 {
        self.unreferenced.iter().map(|(_, s)| u64::from(*s)).sum()
    }
}

/// The figures of a mark-and-sweep, for the stats.
#[derive(Default)]
pub(super) struct Swept {
    pub(super) snapshots: u64,
    pub(super) entries_removed: u64,
    pub(super) bytes_removed: u64,
    pub(super) kept_young: u64,
    pub(super) kept_young_bytes: u64,
    pub(super) skipped: Option<SweepSkipped>,
    /// The sweep head was created (this run's first head since its head
    /// read).
    pub(super) head_created: bool,
}

/// `e` framed as [`VykarError::MarkRefused`], unless [`mark::passes_through`].
fn mark_refused(e: VykarError) -> VykarError {
    if mark::passes_through(&e) {
        e
    } else {
        VykarError::MarkRefused(Box::new(e))
    }
}

/// The guards on a strict listing before a sweep may delete by it.
fn check_sweep_listing(repo: &Repo, snaps: &[mark::LiveSnapshot]) -> Result<()> {
    let entries = repo.chunk_index().len();
    // The storage contract allows a stale or empty listing; a sweep deletes
    // by it, so a listing that looks incomplete refuses.
    if snaps.is_empty() && entries > 0 {
        return Err(VykarError::Other(format!(
            "no snapshot was listed under snapshots/ while the index holds {entries} chunks; \
             this vykar does not sweep a repository to empty (`vykar delete` removes a \
             repository)"
        )));
    }
    check_listing_against_last_sweep(repo, snaps)
}

/// Drop from `unreferenced` (sorted by chunk ID) every chunk a young backup
/// segment of the loaded head adds (the young-segment rule: a backup
/// segment not yet [`ages::foldable`]); returns the count and stored bytes
/// dropped. A segment is read from the local cache, else GET; one decoded
/// segment is held at a time; its additions and `unreferenced` are both
/// sorted, so each is one merge pass. Nothing is read when `unreferenced`
/// is empty.
///
/// [`ages::foldable`]: crate::repo::ages::foldable
fn keep_young_additions(repo: &Repo, unreferenced: &mut Vec<(ChunkId, u32)>) -> Result<(u64, u64)> {
    let Some(head) = repo.index_head() else {
        return Ok((0, 0));
    };
    let young: Vec<&SegmentRef> = head
        .segments
        .iter()
        .filter(|s| {
            s.kind == SegmentKind::Backup
                && !crate::repo::ages::foldable(s, repo.segment_ages(), repo.segment_grace())
        })
        .collect();
    let (mut kept, mut kept_bytes) = (0u64, 0u64);
    let dir = repo.cache_dir();
    for r in young {
        if unreferenced.is_empty() {
            break;
        }
        let bytes = match dir
            .as_deref()
            .and_then(|d| crate::index::table::read_cached_segment(d, r))
        {
            Some(b) => b,
            None => {
                let key = index_store::object_key(&r.name);
                repo.storage()
                    .get(&key)?
                    .ok_or(VykarError::IndexObjectMissing {
                        kind: "segment",
                        key,
                    })?
            }
        };
        let body = index_store::decode_segment_v2(r, &bytes, repo.crypto().as_ref())?;
        drop(bytes);
        // Both sorted by chunk ID: one merge pass.
        let mut adds = body.additions.iter().map(|(id, _)| id).peekable();
        unreferenced.retain(|(id, size)| {
            while adds.next_if(|a| a.as_bytes() < id.as_bytes()).is_some() {}
            if adds.peek().is_some_and(|a| *a == id) {
                kept += 1;
                kept_bytes += u64::from(*size);
                false
            } else {
                true
            }
        });
    }
    Ok((kept, kept_bytes))
}

/// Refuse when a snapshot the previous sweep marked is missing from the
/// listing but still exists (the listing is stale or truncated). One
/// `exists` per snapshot deleted since the last sweep. The record only
/// feeds this refusal, never a deletion; a lost or damaged record
/// ([`index_store::is_object_damage`]) skips the check with a warning (the
/// check can only refuse more). Any other error on it (storage, a record of
/// another version) is returned, and the mark refuses.
fn check_listing_against_last_sweep(repo: &Repo, snaps: &[mark::LiveSnapshot]) -> Result<()> {
    let Some(head) = repo.index_head() else {
        return Ok(());
    };
    let record = match index_store::fetch_sweep_record(
        repo.storage().as_ref(),
        repo.crypto().as_ref(),
        head,
    ) {
        Ok(Some(r)) => r,
        Ok(None) => return Ok(()),
        Err(e) if index_store::is_object_damage(&e) => {
            warn!(
                "compact: the last sweep record is missing or damaged ({e}); not checking the listing against it"
            );
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    let listed: HashSet<[u8; 32]> = snaps.iter().map(|s| *s.id.as_bytes()).collect();
    for id in &record.snapshots {
        let Ok(bytes) = <[u8; 32]>::try_from(id.as_slice()) else {
            continue;
        };
        if listed.contains(&bytes) {
            continue;
        }
        let key = vykar_types::snapshot_id::SnapshotId::from_bytes(bytes).storage_key();
        if repo.storage().exists(&key)? {
            return Err(VykarError::Other(format!(
                "{key} exists but the listing of snapshots/ did not return it; the \
                 listing is stale or incomplete"
            )));
        }
    }
    Ok(())
}

/// A sweep's edits: `plan.unreferenced` removed from the index and the
/// pending sweep record (persisted with the sweep head: one maintenance
/// segment of removals plus the record and a head with
/// `sweep {gen: its own generation, record}`), not yet persisted.
fn stage_sweep(repo: &mut RepoWriter<'_>, plan: &SweepPlan) {
    let index = repo.chunk_index_mut();
    for (id, _) in &plan.unreferenced {
        index.remove(id);
    }
    let record = SweepRecord {
        version: SWEEP_RECORD_VERSION,
        generation: 0,
        time: repo.host_env().now_utc(),
        snapshots: plan
            .snapshots
            .iter()
            .map(|id| serde_bytes::ByteBuf::from(id.as_bytes().to_vec()))
            .collect(),
        tree_chunks: plan.tree_set.len() as u64,
        entries_live: plan.entries_live,
        bytes_live: plan.bytes_live,
        entries_removed: plan.unreferenced.len() as u64,
        bytes_removed: plan.bytes_removed(),
        references: plan.references,
        referenced_bytes: plan.referenced_bytes,
    };
    repo.set_pending_sweep(PendingSweep::Swept(record));
    repo.mark_index_dirty();
}

/// Drop the tree-chunk cache entries the mark did not reach (after a
/// persisted sweep).
fn trim_tree_cache(repo: &Repo, plan: &SweepPlan) {
    if let Some(cache) = repo.tree_cache() {
        let kept = cache.retain(|id| plan.tree_set.contains(id));
        debug!(?kept, "tree-chunk cache trimmed to the marked tree chunks");
    }
}

/// What a mark carries from one attempt to the next (the incremental
/// re-mark after a moved head).
struct MarkSoFar {
    /// The snapshots marked so far, by ID.
    marked: HashSet<[u8; 32]>,
    snapshots: Vec<vykar_types::snapshot_id::SnapshotId>,
    /// The `item_ptrs` of the snapshots marked so far.
    ptrs: Vec<Vec<ChunkId>>,
    /// The entries no snapshot marked so far references, sorted by chunk
    /// ID, with their stored sizes: every removal is one of them.
    candidates: Vec<(ChunkId, u32)>,
    references: u64,
    referenced_bytes: u64,
}

/// Drop the index edits and load the index at the latest head (a
/// mark that found the head moved).
fn reload_index(repo: &mut Repo) -> Result<()> {
    repo.discard_index_edits();
    repo.load_latest_chunk_index().map_err(mark_refused)
}

/// Mark and sweep (architecture.md, "Maintenance sessions"), after the pack
/// listing, sessions #1 and the head read, as session `own`. A dry run
/// removes the unreferenced entries from the in-memory index only, so that
/// the analysis after it shows what a real run would free; the caller
/// discards those edits. Each attempt:
///
/// 1. **sessions #2** ([`sessions::committing_sessions`]): another session
///    that is committing (or whose marker cannot be read) → this run
///    removes nothing (`SweepSkipped::Committing`): that backup's snapshot
///    may not be listed yet, and it may have reused a chunk the mark would
///    find unreferenced. A backup that deregistered before this listing had
///    PUT its snapshot, so the listing below shows it.
/// 2. the strict snapshot listing, then the head again: a head that moved
///    since the index was loaded (a backup committed in between) reloads
///    the index and starts the attempt again, so every listed snapshot's
///    head is in the index the mark runs on. The mark marks only the
///    snapshots no earlier attempt marked, and the candidates for removal
///    are the earlier attempts' unmarked entries that are still in the
///    index and unmarked by this one; entries added since are never
///    candidates (and are young backup additions anyway). A mark that fails
///    on a moved head (a chunk not in the index) is a moved head too.
/// 3. the sweep head, created with put-if-absent at the loaded head's
///    generation + 1 ([`RepoWriter::persist_maintenance`]): a moved head or
///    a taken generation discards the edits and goes to 1 again.
///
/// After [`COMPACT_MARK_ATTEMPTS`] the run removes nothing
/// (`SweepSkipped::Contention`); the index is then at the latest head
/// loaded. A skipped sweep writes no head, which leaves the orphan fence to
/// [`compact_packs`]. Why nothing a running backup reused can be removed:
/// a backup flags its marker `committing` before its head read and keeps
/// the flag until its snapshot is PUT, and a reuse-only commit creates a
/// head too.
/// If sessions #2 followed the flag, the run skips (or the backup had
/// deregistered and its snapshot is marked); otherwise the backup's head
/// read followed this run's head read, and either it reads this run's sweep
/// head (its reuse re-check fails it with `StaleChunksDuringCommit`) or one
/// of the two head creates at the same generation is taken (the backup
/// rebases onto the sweep and fails the same way, or this run marks again
/// and sees the flag or the snapshot), or a head newer than this run's
/// exists before its create (moved: marks again). Residual: a backup whose
/// marker was reaped by age (a 45-minute stall) while it commits (known
/// hazard `H-committing-reaped`). This run's own marker is checked before
/// the sweep head's create (the fence of the run,
/// `session_run::with_maintenance_session`): a reaped marker means another compact
/// may have taken this run for ended; only a stall inside that create
/// remains (`AgedSessionReaped`).
///
/// [`compact_packs`]: super::repack::compact_packs
pub(super) fn mark_and_sweep(
    repo: &mut RepoWriter<'_>,
    own: &str,
    dry_run: bool,
    cancel: &CancelToken,
) -> Result<Swept> {
    // The ages of the loaded head's backup segments, listed once; segments
    // of heads read later are unknown, hence young (kept).
    if let Some(head) = repo.index_head()
        && repo.needs_segment_ages(&head.segments)
    {
        repo.load_segment_ages()?;
    }
    let mut so_far: Option<MarkSoFar> = None;
    for attempt in 1..=COMPACT_MARK_ATTEMPTS {
        cancel.check()?;
        // 4. Sessions #2.
        let committing =
            sessions::committing_sessions(repo.storage().as_ref(), own).map_err(mark_refused)?;
        if !committing.is_empty() {
            info!(
                sessions = ?committing,
                "compact: a backup is committing; no index entry is removed this run"
            );
            return Ok(Swept {
                snapshots: so_far.as_ref().map_or(0, |m| m.marked.len() as u64),
                skipped: Some(SweepSkipped::Committing),
                ..Swept::default()
            });
        }
        // 5. The snapshots, then the head again.
        let snaps = mark::load_snapshots_strict(repo, cancel).map_err(mark_refused)?;
        if head_moved(repo).map_err(mark_refused)? {
            debug!(
                attempt,
                "the index head moved before the mark; marking on the latest head"
            );
            reload_index(repo)?;
            continue;
        }
        check_sweep_listing(repo, &snaps).map_err(mark_refused)?;
        let fresh: Vec<&mark::LiveSnapshot> = snaps
            .iter()
            .filter(|s| {
                so_far
                    .as_ref()
                    .is_none_or(|m| !m.marked.contains(s.id.as_bytes()))
            })
            .collect();
        let positions = repo.chunk_index().positions();
        let found = match mark_snapshots(repo, &fresh, &positions, true, cancel) {
            Ok((_, found)) => found,
            Err(e) if mark::passes_through(&e) => return Err(e),
            Err(e) => {
                drop(positions);
                if head_moved(repo).map_err(mark_refused)? {
                    debug!(attempt, error = %e, "the mark failed on a moved index head; marking again");
                    reload_index(repo)?;
                    continue;
                }
                return Err(mark_refused(e));
            }
        };
        // One pass over the index: its totals, the bytes this mark
        // references, and (first attempt) the unmarked entries.
        let first = so_far.is_none();
        let (mut entries, mut bytes, mut referenced_bytes) = (0u64, 0u64, 0u64);
        let mut unmarked: Vec<(ChunkId, u32)> = Vec::new();
        positions.for_each_live(|p, id, e| {
            entries += 1;
            bytes += u64::from(e.stored_size);
            if found.is_marked(p) {
                referenced_bytes +=
                    u64::from(e.stored_size) * u64::from(found.count(p).unwrap_or(0));
            } else if first {
                unmarked.push((id, e.stored_size));
            }
        });
        let mut m = match so_far.take() {
            None => {
                unmarked.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
                MarkSoFar {
                    marked: HashSet::new(),
                    snapshots: Vec::new(),
                    ptrs: Vec::new(),
                    candidates: unmarked,
                    references: 0,
                    referenced_bytes: 0,
                }
            }
            Some(mut m) => {
                // Still in the index (another sweep may have removed some)
                // and unmarked by the snapshots listed since.
                m.candidates
                    .retain(|(id, _)| positions.find(id).is_some_and(|p| !found.is_marked(p)));
                m
            }
        };
        drop(positions);
        for s in &fresh {
            m.marked.insert(*s.id.as_bytes());
            m.snapshots.push(s.id);
            m.ptrs.push(s.meta.item_ptrs.clone());
        }
        m.references += found.references;
        m.referenced_bytes += referenced_bytes;
        let candidate_bytes: u64 = m.candidates.iter().map(|(_, s)| u64::from(*s)).sum();
        let mut unreferenced = m.candidates.clone();
        let (kept_young, kept_young_bytes) =
            keep_young_additions(repo, &mut unreferenced).map_err(mark_refused)?;
        let mut snapshots = m.snapshots.clone();
        snapshots.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let all_ptrs: Vec<&[ChunkId]> = m.ptrs.iter().map(Vec::as_slice).collect();
        let plan = SweepPlan {
            snapshots,
            tree_set: mark::TreeChunkSet::build(&all_ptrs),
            unreferenced,
            entries_live: entries - m.candidates.len() as u64,
            bytes_live: bytes - candidate_bytes,
            references: m.references,
            referenced_bytes: m.referenced_bytes,
        };
        let swept = Swept {
            snapshots: plan.snapshots.len() as u64,
            entries_removed: plan.unreferenced.len() as u64,
            bytes_removed: plan.bytes_removed(),
            kept_young,
            kept_young_bytes,
            skipped: None,
            head_created: false,
        };
        debug!(
            attempt,
            snapshots = swept.snapshots,
            fresh = fresh.len(),
            removed = swept.entries_removed,
            bytes = swept.bytes_removed,
            kept_young,
            dry_run,
            "mark-and-sweep"
        );
        if dry_run {
            let index = repo.chunk_index_mut();
            for (id, _) in &plan.unreferenced {
                index.remove(id);
            }
            return Ok(swept);
        }
        // 6. The sweep head.
        stage_sweep(repo, &plan);
        match repo.persist_maintenance()? {
            MaintenanceWrite::Written => {
                trim_tree_cache(repo, &plan);
                return Ok(Swept {
                    head_created: true,
                    ..swept
                });
            }
            MaintenanceWrite::Moved => {
                debug!(
                    attempt,
                    "the sweep's index head was taken or moved; marking again"
                );
                so_far = Some(m);
                reload_index(repo)?;
            }
        }
    }
    warn!(
        "compact: the index changed during each of {COMPACT_MARK_ATTEMPTS} marks (backups \
         committing); no index entry is removed this run"
    );
    Ok(Swept {
        snapshots: so_far.as_ref().map_or(0, |m| m.marked.len() as u64),
        skipped: Some(SweepSkipped::Contention),
        ..Swept::default()
    })
}

#[cfg(test)]
mod mark_refused_tests {
    use super::mark_refused;
    use crate::sim::history::MARK_REFUSED;
    use vykar_types::error::VykarError;

    #[test]
    fn mark_refused_wraps_all_but_pass_through_errors() {
        let e = mark_refused(VykarError::Other("x".into()));
        assert!(matches!(e, VykarError::MarkRefused(_)), "{e:?}");
        assert!(e.to_string().starts_with(MARK_REFUSED), "{e}");
        assert!(matches!(
            mark_refused(VykarError::Interrupted),
            VykarError::Interrupted
        ));
    }
}
