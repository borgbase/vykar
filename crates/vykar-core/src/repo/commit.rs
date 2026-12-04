use tracing::warn;

use super::Repo;
#[cfg(test)]
use super::commit_machine::BackupCommit;
use super::commit_machine::Committed;
use super::control::{CancelToken, CommitEvent, EventSink};
use super::file_cache;
use super::machine::log_stage_elapsed;
#[cfg(test)]
use super::machine::{StepCx, drive_blocking};
use super::write_session::WriteSession;
use crate::index::head::{IndexHead, SegmentKind};
use crate::index::segment_v2::Location;
use crate::index::table::IndexState;
use crate::index::{IndexDelta, LiveIndex, ReusedChunks};
#[cfg(test)]
use std::sync::Arc;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
#[cfg(test)]
use vykar_types::pack_id::PackId;

/// `tracing::warn!` plus `CommitEvent::Warning`, always together.
fn post_commit_warning(events: &dyn EventSink<CommitEvent>, message: String) {
    warn!("{message}");
    events.emit(CommitEvent::Warning { message });
}

impl Repo {
    /// After a [`BackupCommit`] wrote the snapshot (the commit point): join
    /// `ws`'s journal write, run `on_commit_point`, update the manifest and
    /// the snapshot cache, then save the file cache and consume the write
    /// session. Returns nothing: no error may escape after the commit point.
    ///
    /// `on_commit_point` runs before that local post-commit work, so the
    /// caller can start remote cleanup that only a committed session may do
    /// (deregistering it, deleting its journal) while it runs. No journal
    /// write of this session is in flight when it is called.
    pub(crate) fn finish_backup_commit(
        &mut self,
        committed: Committed,
        mut ws: WriteSession,
        new_file_cache: &mut file_cache::FileCache,
        events: &dyn EventSink<CommitEvent>,
        cancel: &CancelToken,
        on_commit_point: impl FnOnce(),
    ) {
        // A journal PUT landing after the caller deleted the journal would
        // resurrect it, so none may still be running.
        ws.join_journal_write();
        on_commit_point();
        ws.release_committed();

        // Manifest update is a post-commit in-memory op. Keeping it inline keeps
        // the ordering visible next to the PUT; commit_finalize handles the rest.
        self.manifest.snapshots.push(committed.entry);
        // Keep the local snapshot list cache in step with the commit, so the
        // next open does not re-download this snapshot's blob. Best-effort:
        // the cache is pruned against `snapshots/` on every open.
        self.persist_snapshot_cache_from_manifest();

        self.commit_finalize(ws, new_file_cache, events, cancel);
    }

    /// Commit `ws` as `entry` with an unchecked fence: the backup
    /// commit driven to the end, then [`Self::finish_backup_commit`] (tests
    /// that commit at repository level). `RepoWriter::commit_session_blocking`
    /// runs it under the writer's fence.
    #[cfg(test)]
    pub(crate) fn commit_session_blocking(
        &mut self,
        ws: WriteSession,
        entry: super::manifest::SnapshotEntry,
        packed: Vec<u8>,
        new_file_cache: &mut file_cache::FileCache,
        events: &dyn EventSink<CommitEvent>,
    ) -> Result<()> {
        let fence = super::Fence::unchecked();
        self.commit_session_blocking_under(&fence, ws, entry, packed, new_file_cache, events)
    }

    /// [`Self::commit_session_blocking`] under `fence`.
    #[cfg(test)]
    pub(super) fn commit_session_blocking_under(
        &mut self,
        fence: &super::Fence,
        ws: WriteSession,
        entry: super::manifest::SnapshotEntry,
        packed: Vec<u8>,
        new_file_cache: &mut file_cache::FileCache,
        events: &dyn EventSink<CommitEvent>,
    ) -> Result<()> {
        let mut m = BackupCommit::new(ws, entry, packed, None);
        let result = drive_blocking(
            &mut m,
            &mut StepCx {
                repo: self,
                fence,
                events,
            },
        );
        let ws = m.into_write_session();
        self.finish_backup_commit(
            result?,
            ws,
            new_file_cache,
            events,
            &CancelToken::new(),
            || {},
        );
        Ok(())
    }

    /// Post-commit best-effort work. The `-> ()` return type is load-bearing:
    /// it statically forbids `?` from escaping a path that runs after the
    /// snapshot has already been durably committed. All internal failures
    /// must be reported via `post_commit_warning`.
    /// `cancel` only shortens the wait for the local file-cache lock.
    fn commit_finalize(
        &mut self,
        mut ws: WriteSession,
        new_file_cache: &mut file_cache::FileCache,
        events: &dyn EventSink<CommitEvent>,
        cancel: &CancelToken,
    ) {
        // Merge active sections if any were produced (filesystem backup).
        // Dump-only runs produce no active sections and skip this block.
        let sections = new_file_cache.take_active_sections();
        if !sections.is_empty() {
            for (key, section) in sections {
                self.file_cache.merge_section(&key, section);
                self.note_file_cache_written(&key);
            }
            self.file_cache_dirty = true;
        }

        // Persist if dirty — covers both the merge above AND any prior
        // invalidation that set the dirty flag (e.g., stale sections removed
        // at backup start).
        let ctx = (std::time::Instant::now(), "save file cache");
        if let Err(e) = self.save_file_cache_cancellable(cancel) {
            post_commit_warning(
                events,
                format!(
                    "snapshot was successfully committed, but saving the local file \
                     cache failed: {e}. The next backup run will fall back to a \
                     cold-start walk for any affected sources instead of using cached \
                     metadata."
                ),
            );
        }
        log_stage_elapsed(ctx);

        // Clean up recovered index journals from previous interrupted sessions.
        ws.cleanup_recovered_indices(&*self.storage);

        // Consume the write session.
        ws.finished = true;
    }
}

/// Whether entries a session reused can have been removed between the head
/// its view was built from (`from`: the view's objects and that head's
/// `sweep.gen`) and `now`: no view; another `sweep.gen`; another base; a
/// segment list that does not start with the view's; or any later segment
/// that is not a backup segment (backup segments only add).
pub(crate) fn needs_recheck(from: Option<(&IndexState, u64)>, now: &IndexHead) -> bool {
    let Some((state, sweep_gen)) = from else {
        return true;
    };
    if now.sweep.generation != sweep_gen
        || now.base.as_ref().map(|b| b.name) != state.base
        || now.segments.len() < state.segments.len()
    {
        return true;
    }
    let (old, new) = now.segments.split_at(state.segments.len());
    !old.iter()
        .map(|s| s.name)
        .eq(state.segments.iter().copied())
        || new.iter().any(|s| s.kind != SegmentKind::Backup)
}

/// Chunks with their locations.
pub(super) type Located = Vec<(ChunkId, Location)>;

/// A session's new entries as a commit's additions, taken out of `delta`:
/// in chunk-ID order, one per chunk (the first location recorded), without
/// the chunks `index` already holds. Also the entries left out for that, in
/// their order (normally none: another session committed the same chunks
/// first), which a retry after a taken generation needs again.
pub(super) fn commit_additions(delta: &mut IndexDelta, index: &LiveIndex) -> (Located, Located) {
    let dropped: Located = delta
        .new_entries()
        .filter(|(id, _)| index.contains(id))
        .collect();
    let mut additions = delta.take_first_locations();
    if !dropped.is_empty() {
        additions.retain(|(id, _)| !index.contains(id));
    }
    (additions, dropped)
}

/// Whether `id` is among `additions` (sorted by chunk ID, as
/// [`commit_additions`] returns them).
pub(super) fn is_addition(additions: &[(ChunkId, Location)], id: &ChunkId) -> bool {
    additions
        .binary_search_by(|(a, _)| a.as_bytes().cmp(id.as_bytes()))
        .is_ok()
}

/// Every chunk the session reused (`reused`) must be in `index` or among
/// its new entries (`is_new`); else [`VykarError::StaleChunksDuringCommit`].
/// A record whose addition bits were not turned into keys is refused as a
/// BUG (a missed resolution must not pass a re-check).
pub(super) fn check_reused_chunks(
    reused: &ReusedChunks,
    index: &LiveIndex,
    is_new: impl Fn(&ChunkId) -> bool,
) -> Result<()> {
    if reused.has_unresolved_added() {
        return Err(VykarError::Other(
            "BUG: reuse of segment additions checked before it was resolved".into(),
        ));
    }
    if reused.iter().any(|id| !index.contains(&id) && !is_new(&id)) {
        return Err(VykarError::StaleChunksDuringCommit);
    }
    Ok(())
}

/// Repair's save (`RepoWriter::save_session`): every chunk the session
/// reused must pass [`check_reused_chunks`], the backup commit's recheck,
/// and every chunk it stored (`stored`: closed, confirmed or promoted)
/// must be among its new entries (`new_entries`) or in `index`. A stored chunk without an entry
/// is in a pack whose upload was never confirmed. A backstop: a failed
/// upload already fails the session (`WriteSession::refuse_if_failed`).
pub(super) fn check_saved_chunks(
    stored: impl IntoIterator<Item = ChunkId>,
    new_entries: impl IntoIterator<Item = ChunkId>,
    reused: &ReusedChunks,
    index: &LiveIndex,
) -> Result<()> {
    let refuse = || {
        VykarError::Other(
            "refusing to save the write session: a chunk it stored or reused has no index \
             entry (a pack upload was lost); nothing was saved"
                .into(),
        )
    };
    let new: std::collections::HashSet<ChunkId> = new_entries.into_iter().collect();
    check_reused_chunks(reused, index, |id| new.contains(id)).map_err(|e| match e {
        VykarError::StaleChunksDuringCommit => refuse(),
        e => e,
    })?;
    if stored
        .into_iter()
        .any(|id| !new.contains(&id) && !index.contains(&id))
    {
        return Err(refuse());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::head::{BaseRef, ObjectName, SegmentRef};
    use crate::index::table::IndexState;

    fn name(b: u8) -> ObjectName {
        ObjectName([b; 32])
    }

    fn seg(b: u8, kind: SegmentKind) -> SegmentRef {
        SegmentRef {
            name: name(b),
            size: 1,
            kind,
            entries: 1,
        }
    }

    fn head(base: Option<u8>, segments: Vec<SegmentRef>, sweep: u64) -> IndexHead {
        let mut h = IndexHead::initial();
        h.generation = 10;
        h.base = base.map(|b| BaseRef {
            name: name(b),
            size: 1,
            entries: 1,
        });
        h.segments = segments;
        h.sweep.generation = sweep;
        h
    }

    /// BK-3: when reused chunks are checked again at commit.
    #[test]
    fn needs_recheck_matrix() {
        let from = head(Some(1), vec![seg(2, SegmentKind::Backup)], 3);
        let state = IndexState::of_head(&from);
        let view = Some((&state, 3));
        assert!(!needs_recheck(view, &from), "same head");
        let mut more = from.clone();
        more.segments.push(seg(3, SegmentKind::Backup));
        more.segments.push(seg(4, SegmentKind::Backup));
        assert!(!needs_recheck(view, &more), "only new backup segments");
        let mut swept = from.clone();
        swept.sweep.generation = 9;
        assert!(needs_recheck(view, &swept), "new sweep.gen");
        let rebased = head(Some(7), vec![seg(2, SegmentKind::Backup)], 3);
        assert!(needs_recheck(view, &rebased), "new base");
        let mut maint = from.clone();
        maint.segments.push(seg(3, SegmentKind::Maintenance));
        assert!(needs_recheck(view, &maint), "a new maintenance segment");
        let other = head(Some(1), vec![seg(5, SegmentKind::Backup)], 3);
        assert!(needs_recheck(view, &other), "segments not a prefix");
        let shorter = head(Some(1), vec![], 3);
        assert!(needs_recheck(view, &shorter), "segments dropped");
        assert!(needs_recheck(None, &from), "no view");
    }

    /// BK-4 (keyed and positional reuse): a reused chunk missing from the
    /// synced index is stale unless the session added it itself.
    #[test]
    fn reused_chunks_missing_from_the_index_are_stale() {
        let id = |b: u8| ChunkId::from_bytes([b; 32]);
        let pack = PackId::from_bytes([9; 32]);
        let mut session_start = crate::index::ChunkIndex::new();
        session_start.add(id(1), 10, pack, 0);
        session_start.add(id(2), 10, pack, 20);
        let table = crate::testutil::base_table_of(&session_start);
        let mut now = LiveIndex::from_table(Arc::clone(&table));

        let mut keyed = IndexDelta::new();
        keyed.reused.insert_key(&id(1));
        let mut positional = IndexDelta::with_table(Arc::clone(&table));
        let (p, _) = table.find(&id(2)).unwrap();
        positional.reused.insert_position(&id(2), p);
        assert!(
            positional
                .reused
                .positional()
                .is_some_and(|r| !r.is_empty())
        );
        let check = |delta: &IndexDelta, now: &LiveIndex| {
            let mut adds: Vec<(ChunkId, Location)> = delta.new_entries().collect();
            adds.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            check_reused_chunks(&delta.reused, now, |id| is_addition(&adds, id))
        };
        assert!(check(&keyed, &now).is_ok());
        assert!(check(&positional, &now).is_ok());

        now.remove(&id(1));
        now.remove(&id(2));
        for delta in [&keyed, &positional] {
            assert!(matches!(
                check(delta, &now),
                Err(VykarError::StaleChunksDuringCommit)
            ));
        }
        // A chunk the session itself stored again is not stale.
        keyed.add_new_entry(id(1), 10, pack, 40);
        assert!(check(&keyed, &now).is_ok());
        // The additions leave out what the index holds.
        let mut delta = IndexDelta::new();
        delta.add_new_entry(id(2), 10, pack, 0);
        delta.add_new_entry(id(3), 10, pack, 60);
        delta.add_new_entry(id(3), 10, pack, 80);
        let fresh = LiveIndex::from_table(Arc::clone(&table));
        let (adds, dropped) = commit_additions(&mut delta, &fresh);
        // CM-2: reuse a dropped file stage recorded is gone from the record,
        // so a chunk removed since does not fail the commit.
        let mut rolled = IndexDelta::with_table(Arc::clone(&table));
        rolled.reused.checkpoint();
        rolled
            .reused
            .insert_position(&id(1), table.find(&id(1)).unwrap().0);
        rolled.reused.insert_key(&id(2));
        rolled.reused.rollback();
        assert!(rolled.is_empty());
        assert!(check(&rolled, &now).is_ok());
        assert_eq!(adds.len(), 1);
        assert_eq!(
            (adds[0].0, adds[0].1.pack_offset),
            (id(3), 60),
            "the first location"
        );
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].0, id(2));
        assert!(delta.is_empty(), "the new entries are taken");
    }

    /// T6: a record whose addition bits were never resolved is refused as a
    /// BUG, neither passed nor reported stale.
    #[test]
    fn unresolved_addition_reuse_is_refused_as_a_bug() {
        let id = ChunkId::from_bytes([5; 32]);
        let pack = PackId::from_bytes([9; 32]);
        let mut live = LiveIndex::from_table(Arc::new(crate::index::table::ChunkTable::empty()));
        let seg = crate::index::segment_v2::SegmentBody {
            kind: SegmentKind::Backup,
            additions: vec![(
                id,
                Location {
                    pack_id: pack,
                    pack_offset: 0,
                    stored_size: 10,
                },
            )],
            removals: Vec::new(),
            relocations: Vec::new(),
            pack_trailers: vec![(pack, 12)],
        };
        live.apply_segment(name(1), &seg).unwrap();
        let view = live.view().unwrap();
        let mut delta = IndexDelta::for_view(&view);
        let (_, p) = view.find_added_at(&id).unwrap();
        delta.reused.insert_added(view.added(), &id, p);
        assert!(delta.reused.has_unresolved_added());
        match check_reused_chunks(&delta.reused, &live, |_| false) {
            Err(VykarError::Other(m)) => assert!(m.contains("BUG"), "{m}"),
            other => panic!("{other:?}"),
        }
        assert!(delta.reused.resolve_added(view.added()));
        assert!(check_reused_chunks(&delta.reused, &live, |_| false).is_ok());
    }

    /// The additions and the left-out entries are what a set of the chunks
    /// seen and an unstable sort gave (the code before), over entries with
    /// repeated chunks, some of them in the index.
    #[test]
    fn commit_additions_match_the_set_based_selection() {
        let pack = |n: u64| PackId::from_bytes([(n % 7) as u8; 32]);
        let mut index = LiveIndex::empty();
        let mut delta = IndexDelta::new();
        let mut state = 0x2545_f491_4f6c_dd1du64;
        for n in 0..20_000u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let mut b = [0u8; 32];
            b[..8].copy_from_slice(&(state % 6_000).to_le_bytes());
            let id = ChunkId::from_bytes(b);
            if state.is_multiple_of(11) && !index.contains(&id) {
                index.add(id, 1, pack(n), 0);
            }
            delta.add_new_entry(id, (n % 500) as u32, pack(n), n);
        }
        let mut seen = std::collections::HashSet::new();
        let mut expected: Vec<(ChunkId, Location)> = delta
            .new_entries()
            .filter(|(id, _)| seen.insert(*id))
            .filter(|(id, _)| !index.contains(id))
            .collect();
        expected.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        let expected_dropped: Vec<(ChunkId, Location)> = delta
            .new_entries()
            .filter(|(id, _)| index.contains(id))
            .collect();
        let (adds, dropped) = commit_additions(&mut delta, &index);
        assert!(!expected_dropped.is_empty() && expected.len() > 1_000);
        assert_eq!(adds, expected);
        assert_eq!(dropped, expected_dropped);
        for (id, _) in &expected {
            assert!(is_addition(&adds, id));
        }
        assert!(!is_addition(&adds, &ChunkId::from_bytes([0xff; 32])));
    }
}
