//! The chunks a write session reused from the index, which its commit
//! re-checks when the head changed in a way that can have removed entries
//! (the reuse re-check, architecture.md "Commit Check"; `repo/commit.rs`
//! `needs_recheck`). Presence only: how
//! often a chunk was reused is not recorded and nothing reads it.
//!
//! Reuse of the session's table is a bit per table position: on an
//! incremental backup almost every reference resolves to the table, and a
//! zero-initialised `Vec<u64>` costs one bit per repository chunk, with
//! pages no reuse touches never faulted in. The binary search that proves
//! the chunk exists already knows the position.
//!
//! Reuse of the view's segment additions is a bit per bucket of the view's
//! addition table. The record holds that state's stamp, never the overlay,
//! so it pins nothing; the commit turns the bits into keys
//! (`ReusedChunks::resolve_added`) from a state with the same stamp, and
//! only when it needs IDs (a re-check, a head that moved, a retry, repair's
//! save).

use std::collections::HashSet;
use std::sync::Arc;

use vykar_types::chunk_id::ChunkId;

use super::hasher::BuildChunkIdHasher;
use super::table::{AddedRef, ChunkTable, IndexView};

/// A set of positions below a fixed bound, with a rollback journal.
struct PositionBits {
    /// Bit `p` set: position `p` is in the set.
    bits: Vec<u64>,
    /// Number of set bits, so emptiness is O(1).
    set: u64,
    /// Positions whose bit was set (0 -> 1) since the armed checkpoint, one
    /// element each. `Some` <=> a checkpoint is armed. Rolling back clears
    /// each one, so the cost is proportional to the work being undone rather
    /// than to the repository size.
    journal: Option<Vec<u32>>,
}

impl PositionBits {
    /// The empty set of positions below `n`.
    fn new(n: usize) -> Self {
        // `vec![0; n]` allocates zeroed memory (calloc), so a backup that
        // records few positions only faults in the pages it touches.
        Self {
            bits: vec![0u64; n.div_ceil(64)],
            set: 0,
            journal: None,
        }
    }

    /// Add `position`; `false` when it is out of range.
    fn insert(&mut self, position: u32) -> bool {
        let mask = 1u64 << (position % 64);
        let Some(word) = self.bits.get_mut(position as usize / 64) else {
            return false;
        };
        if *word & mask == 0 {
            *word |= mask;
            self.set += 1;
            if let Some(journal) = self.journal.as_mut() {
                journal.push(position);
            }
        }
        true
    }

    fn contains(&self, position: u32) -> bool {
        self.bits
            .get(position as usize / 64)
            .is_some_and(|w| w & (1u64 << (position % 64)) != 0)
    }

    fn is_empty(&self) -> bool {
        self.set == 0
    }

    /// The set positions in ascending order.
    fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.bits.iter().enumerate().flat_map(|(w, &word)| {
            let mut rest = word;
            std::iter::from_fn(move || {
                if rest == 0 {
                    return None;
                }
                let bit = rest.trailing_zeros();
                rest &= rest - 1;
                Some((w * 64) as u32 + bit)
            })
        })
    }

    /// Arm a rollback checkpoint; `what` names the owner in the panic when
    /// one is already armed.
    fn checkpoint(&mut self, what: &str) {
        assert!(
            self.journal.is_none(),
            "{what}::checkpoint() called while another checkpoint is armed"
        );
        self.journal = Some(Vec::new());
    }

    /// Clear exactly the bits set since `checkpoint()`. No-op when none is
    /// armed.
    fn rollback(&mut self) {
        if let Some(journal) = self.journal.take() {
            for position in journal {
                if let Some(word) = self.bits.get_mut(position as usize / 64) {
                    *word &= !(1u64 << (position % 64));
                    self.set -= 1;
                }
            }
        }
    }

    /// Keep what was recorded since `checkpoint()` and disarm it.
    fn discard_checkpoint(&mut self) {
        self.journal = None;
    }
}

/// Reuse of one [`ChunkTable`], by entry position.
///
/// Logically a set of `table.chunk_id_at(position)`; every recorded position
/// is checked against the reused chunk ID when it is recorded, so the
/// equivalence does not depend on where the caller got the position from.
pub struct ReusedPositions {
    table: Arc<ChunkTable>,
    /// Length `table.len().div_ceil(64)` words.
    bits: PositionBits,
}

impl ReusedPositions {
    pub fn new(table: Arc<ChunkTable>) -> Self {
        let bits = PositionBits::new(table.len());
        Self { table, bits }
    }

    /// Record reuse of `id`, found at `position` in this table.
    ///
    /// Returns `false` (recording nothing) when the entry at `position` is not
    /// `id`, e.g. because the position came from a different table; the caller
    /// must then record it by key. The check reads the entry the caller's
    /// binary search just touched, so it costs one 32-byte compare.
    #[must_use]
    pub fn insert(&mut self, position: u32, id: &ChunkId) -> bool {
        if position as usize >= self.table.len()
            || self.table.chunk_id_bytes_at(position) != id.as_bytes().as_slice()
        {
            return false;
        }
        self.bits.insert(position)
    }

    /// Whether the entry at `position` was recorded.
    pub(crate) fn contains_position(&self, position: u32) -> bool {
        self.bits.contains(position)
    }

    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }

    /// The table the positions refer to.
    pub fn table(&self) -> &Arc<ChunkTable> {
        &self.table
    }

    /// The reused chunk IDs in table (chunk-ID) order. Scans the bitset word
    /// by word; meant for the commit check, not for per-chunk use.
    pub fn iter(&self) -> impl Iterator<Item = ChunkId> + '_ {
        self.bits.iter().map(|p| self.table.chunk_id_at(p))
    }

    /// Arm a rollback checkpoint. Panics if one is already armed.
    pub fn checkpoint(&mut self) {
        self.bits.checkpoint("ReusedPositions");
    }

    /// Clear exactly the bits set since `checkpoint()`. No-op when none is
    /// armed.
    pub fn rollback(&mut self) {
        self.bits.rollback();
    }

    /// Keep what was recorded since `checkpoint()` and disarm it.
    pub(crate) fn discard_checkpoint(&mut self) {
        self.bits.discard_checkpoint();
    }
}

/// Reuse of the additions of one overlay state, by bucket position. Holds
/// the state's stamp, never the overlay: positions are turned into keys
/// ([`ReusedChunks::resolve_added`]) from a state with the same stamp.
struct ReusedAdded {
    stamp: u64,
    bits: PositionBits,
}

/// Everything a session reused: by key (chunks stored earlier in the
/// session, chunks found in an edited index), by table position, and by
/// position among the view's segment additions.
#[derive(Default)]
pub struct ReusedChunks {
    keyed: HashSet<ChunkId, BuildChunkIdHasher>,
    positional: Option<ReusedPositions>,
    /// Reuse of the view's segment additions; `None` once resolved or when
    /// the record indexes no additions.
    added: Option<ReusedAdded>,
    /// Keys inserted (absent before) since the armed checkpoint. `Some` <=>
    /// a checkpoint is armed.
    keyed_journal: Option<Vec<ChunkId>>,
}

impl ReusedChunks {
    /// A record that keeps reuse of `table` by position.
    pub(crate) fn with_table(table: Arc<ChunkTable>) -> Self {
        Self {
            positional: Some(ReusedPositions::new(table)),
            ..Self::default()
        }
    }

    /// A record over `view`: its table by position, its additions by bucket
    /// position (when it has any, its state is stamped and it has at most
    /// 2^32 buckets).
    pub(crate) fn for_view(view: &IndexView) -> Self {
        let mut record = Self::with_table(Arc::clone(view.table()));
        let added = view.added();
        let n = added.num_positions();
        if added.stamp() != 0 && n > 0 && u64::try_from(n).is_ok_and(|n| n <= 1 << 32) {
            record.added = Some(ReusedAdded {
                stamp: added.stamp(),
                bits: PositionBits::new(n),
            });
        }
        record
    }

    /// Record reuse of `id` by key.
    pub(crate) fn insert_key(&mut self, id: &ChunkId) {
        if self.keyed.insert(*id)
            && let Some(journal) = self.keyed_journal.as_mut()
        {
            journal.push(*id);
        }
    }

    /// Record reuse of `id`, found at `position` in the session's table:
    /// positional when this record has a table and the position holds `id`,
    /// else by key. The recorded set is the same either way.
    pub(crate) fn insert_position(&mut self, id: &ChunkId, position: u32) {
        if let Some(positional) = self.positional.as_mut()
            && positional.insert(position, id)
        {
            return;
        }
        // Unreachable while positions come from lookups in the session's
        // table, the one this record indexes; the keyed fallback keeps the
        // set exact if that ever stops holding.
        self.insert_key(id);
    }

    /// Record reuse of `id`, found at `position` among the additions of
    /// `added` (the session's view): a bit when `added` is the state this
    /// record indexes and holds `id` there, else by key.
    pub(crate) fn insert_added(&mut self, added: AddedRef<'_>, id: &ChunkId, position: u32) {
        if let Some(r) = self.added.as_mut()
            && r.stamp == added.stamp()
            && added.id_at(position) == Some(*id)
            && r.bits.insert(position)
        {
            return;
        }
        // Unreachable while positions come from the session's view, the
        // state this record indexes; the keyed fallback keeps the set exact.
        self.insert_key(id);
    }

    /// Whether reuse recorded by position among additions is not yet keys
    /// (at least one bit is set).
    pub(crate) fn has_unresolved_added(&self) -> bool {
        self.added.as_ref().is_some_and(|r| !r.bits.is_empty())
    }

    /// Turn the addition bits into keys, reading `src`; `false` (the
    /// record must not be used) when `src` is another state than the one
    /// recorded against, or a set position holds no entry. `true` without
    /// bits, whatever `src` is. Not while a checkpoint is armed.
    #[must_use]
    pub(crate) fn resolve_added(&mut self, src: AddedRef<'_>) -> bool {
        debug_assert!(!self.is_armed(), "reuse resolved inside a staged scope");
        let Some(r) = self.added.as_ref() else {
            return true;
        };
        if r.bits.is_empty() {
            self.added = None;
            return true;
        }
        if r.stamp == 0 || r.stamp != src.stamp() {
            return false;
        }
        // Sized once: no doubling with two tables allocated.
        self.keyed
            .reserve(usize::try_from(r.bits.set).unwrap_or(usize::MAX));
        for p in r.bits.iter() {
            match src.id_at(p) {
                Some(id) => {
                    self.keyed.insert(id);
                }
                None => return false,
            }
        }
        self.added = None;
        true
    }

    pub fn is_empty(&self) -> bool {
        self.keyed.is_empty()
            && self
                .positional
                .as_ref()
                .is_none_or(ReusedPositions::is_empty)
            && !self.has_unresolved_added()
    }

    /// Whether `id` was recorded, by key or at its table position (tests).
    /// Addition bits are not consulted (`contains_added`).
    pub fn contains(&self, id: &ChunkId) -> bool {
        self.keyed.contains(id)
            || self.positional.as_ref().is_some_and(|p| {
                p.table
                    .find(id)
                    .is_some_and(|(position, _)| p.contains_position(position))
            })
    }

    /// Whether the addition at `position` was recorded by position (tests).
    #[cfg(test)]
    pub(crate) fn contains_added(&self, position: u32) -> bool {
        self.added
            .as_ref()
            .is_some_and(|r| r.bits.contains(position))
    }

    /// The positional part, when this record has a table.
    pub fn positional(&self) -> Option<&ReusedPositions> {
        self.positional.as_ref()
    }

    /// Every reused ID: keyed ones in unspecified order, then positional ones
    /// in table order. A chunk can appear twice; callers check membership,
    /// so duplicates are harmless. Addition bits not yet resolved are not
    /// included: the commit resolves them before it checks
    /// (`check_reused_chunks` refuses otherwise).
    pub fn iter(&self) -> impl Iterator<Item = ChunkId> + '_ {
        debug_assert!(
            !self.has_unresolved_added(),
            "reuse record read as IDs before its addition bits were resolved"
        );
        self.keyed
            .iter()
            .copied()
            .chain(self.positional.iter().flat_map(ReusedPositions::iter))
    }

    /// Arm a rollback checkpoint. Panics if one is already armed.
    pub fn checkpoint(&mut self) {
        assert!(
            self.keyed_journal.is_none(),
            "ReusedChunks::checkpoint() called while another checkpoint is armed"
        );
        self.keyed_journal = Some(Vec::new());
        if let Some(positional) = self.positional.as_mut() {
            positional.checkpoint();
        }
        if let Some(added) = self.added.as_mut() {
            added.bits.checkpoint("ReusedAdded");
        }
    }

    /// Restore the set recorded at `checkpoint()`: what was first recorded
    /// since is cleared, what was recorded before stays (also when the scope
    /// reused it again). No-op when none is armed.
    pub fn rollback(&mut self) {
        if let Some(journal) = self.keyed_journal.take() {
            for id in journal {
                self.keyed.remove(&id);
            }
        }
        if let Some(positional) = self.positional.as_mut() {
            positional.rollback();
        }
        if let Some(added) = self.added.as_mut() {
            added.bits.rollback();
        }
    }

    /// Keep what was recorded since `checkpoint()` and disarm it.
    pub(crate) fn discard_checkpoint(&mut self) {
        self.keyed_journal = None;
        if let Some(positional) = self.positional.as_mut() {
            positional.discard_checkpoint();
        }
        if let Some(added) = self.added.as_mut() {
            added.bits.discard_checkpoint();
        }
    }

    /// Whether `id` was recorded by key (tests).
    #[cfg(test)]
    pub(crate) fn is_keyed(&self, id: &ChunkId) -> bool {
        self.keyed.contains(id)
    }

    /// Whether a checkpoint is armed.
    pub(crate) fn is_armed(&self) -> bool {
        self.keyed_journal.is_some()
    }
}

impl std::fmt::Debug for ReusedChunks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReusedChunks")
            .field("keyed", &self.keyed.len())
            .field("positional", &self.positional.as_ref().map(|p| p.bits.set))
            .field("added", &self.added.as_ref().map(|r| r.bits.set))
            .field("checkpoint_armed", &self.keyed_journal.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    //! Positional recording must be indistinguishable from keyed recording:
    //! the proptest runs the same operations against a record with a table
    //! and one without, and compares what a commit reads (the reused set and
    //! the stale-chunk verdict).

    use std::collections::BTreeSet;

    use proptest::prelude::*;

    use super::*;
    use crate::index::ChunkIndex;
    use crate::index::head::{ObjectName, SegmentKind};
    use crate::index::segment_v2::{Location, SegmentBody};
    use crate::index::table::{LiveIndex, PrefilterVerdict};
    use vykar_types::pack_id::PackId;

    fn index_from(ids: &[ChunkId]) -> ChunkIndex {
        let mut index = ChunkIndex::new();
        for (i, id) in ids.iter().enumerate() {
            index.add(*id, 100 + i as u32, PackId::from_bytes([1; 32]), i as u64);
        }
        index
    }

    fn table_of(ids: &[ChunkId]) -> Arc<ChunkTable> {
        crate::testutil::base_table_of(&index_from(ids))
    }

    fn ids(bytes: &[u8]) -> Vec<ChunkId> {
        bytes
            .iter()
            .map(|&b| ChunkId::from_bytes([b; 32]))
            .collect()
    }

    fn set_of(record: &ReusedChunks) -> BTreeSet<[u8; 32]> {
        record.iter().map(|id| *id.as_bytes()).collect()
    }

    /// RU-1: a matching position sets the bit; a mismatching or
    /// out-of-range one records nothing positionally, and `ReusedChunks`
    /// then records it by key.
    #[test]
    fn insert_position_checks_the_id() {
        let ids = ids(&[0, 1, 2]);
        let table = table_of(&ids);
        let mut positions = ReusedPositions::new(Arc::clone(&table));
        assert!(positions.is_empty());
        assert!(!positions.insert(2, &ids[0]));
        assert!(!positions.insert(99, &ids[1]));
        assert!(positions.is_empty());
        assert!(positions.insert(1, &ids[1]));
        assert!(positions.contains_position(1));
        assert!(!positions.is_empty());

        let mut record = ReusedChunks::with_table(Arc::clone(&table));
        record.insert_position(&ids[0], 2);
        record.insert_position(&ids[1], 99);
        assert!(record.positional().unwrap().is_empty());
        assert!(record.contains(&ids[0]));
        assert!(record.contains(&ids[1]));
        assert!(!record.contains(&ids[2]));
        assert!(!record.is_empty());

        // A record without a table records by key.
        let mut plain = ReusedChunks::default();
        plain.insert_position(&ids[2], 2);
        assert!(plain.contains(&ids[2]));
    }

    /// RU-2: rollback clears exactly what the scope first recorded.
    #[test]
    fn rollback_restores_the_pre_checkpoint_set() {
        let ids = ids(&[0, 1, 2, 3, 4, 5]);
        let table = table_of(&ids[..4]);
        let mut record = ReusedChunks::with_table(Arc::clone(&table));

        record.insert_position(&ids[1], 1);
        record.insert_key(&ids[4]);
        record.checkpoint();
        record.insert_position(&ids[1], 1);
        record.insert_position(&ids[2], 2);
        record.insert_key(&ids[4]);
        record.insert_key(&ids[5]);
        record.rollback();
        assert!(!record.is_armed());
        assert_eq!(
            set_of(&record),
            [ids[1], ids[4]].iter().map(|i| *i.as_bytes()).collect()
        );

        record.checkpoint();
        record.insert_position(&ids[3], 3);
        record.insert_key(&ids[5]);
        record.discard_checkpoint();
        // Rollback without an armed checkpoint is a no-op.
        record.rollback();
        assert_eq!(
            set_of(&record),
            [ids[1], ids[3], ids[4], ids[5]]
                .iter()
                .map(|i| *i.as_bytes())
                .collect()
        );

        // A rolled-back scope that recorded the only reuse leaves it empty.
        let mut only = ReusedChunks::with_table(table);
        only.checkpoint();
        only.insert_position(&ids[0], 0);
        assert!(!only.is_empty());
        only.rollback();
        assert!(only.is_empty());
    }

    #[test]
    #[should_panic(expected = "checkpoint() called while another checkpoint is armed")]
    fn overlapping_checkpoints_panic() {
        let mut record = ReusedChunks::default();
        record.checkpoint();
        record.checkpoint();
    }

    /// RU-3: `iter` yields every recorded ID, positional ones in table order.
    #[test]
    fn iter_yields_positions_in_table_order() {
        let ids = ids(&[9, 3, 7, 1]);
        let table = table_of(&ids);
        let mut positions = ReusedPositions::new(Arc::clone(&table));
        for id in [&ids[0], &ids[2], &ids[3]] {
            let (position, _) = table.find(id).unwrap();
            assert!(positions.insert(position, id));
        }
        let got: Vec<ChunkId> = positions.iter().collect();
        assert_eq!(got, vec![ids[3], ids[2], ids[0]]);
    }

    /// A table with more than one bitset word.
    #[test]
    fn iter_crosses_words() {
        let ids: Vec<ChunkId> = (0u8..150).map(|b| ChunkId::from_bytes([b; 32])).collect();
        let table = table_of(&ids);
        let mut positions = ReusedPositions::new(Arc::clone(&table));
        for p in [0u32, 63, 64, 127, 128, 149] {
            assert!(positions.insert(p, &table.chunk_id_at(p)));
        }
        let got: Vec<ChunkId> = positions.iter().collect();
        let want: Vec<ChunkId> = [0u32, 63, 64, 127, 128, 149]
            .iter()
            .map(|&p| table.chunk_id_at(p))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn table_positions_follow_sorted_order() {
        let ids = ids(&[9, 3, 7, 1]);
        let table = table_of(&ids);
        for (expected_pos, byte) in [1u8, 3, 7, 9].iter().enumerate() {
            let id = ChunkId::from_bytes([*byte; 32]);
            let (pos, _) = table.find(&id).unwrap();
            assert_eq!(pos as usize, expected_pos);
            assert_eq!(table.chunk_id_at(pos), id);
        }
        assert!(table.find(&ChunkId::from_bytes([2; 32])).is_none());
    }

    #[derive(Debug, Clone)]
    enum Op {
        /// Reuse a chunk of the table (by position).
        ReuseExisting(usize),
        /// Reuse a repository chunk by key.
        ReuseExistingKeyed(usize),
        /// Reuse a chunk of the applied segment (by position among the
        /// additions).
        ReuseAdded(usize),
        /// The same with a wrong position: recorded by key instead.
        ReuseAddedBadPosition(usize, u32),
        /// Reuse a chunk outside the repository (session-new).
        ReuseOther([u8; 32]),
        Checkpoint,
        Rollback,
        Commit,
    }

    fn arb_op() -> impl Strategy<Value = Op> {
        prop_oneof![
            8 => any::<usize>().prop_map(Op::ReuseExisting),
            1 => any::<usize>().prop_map(Op::ReuseExistingKeyed),
            6 => any::<usize>().prop_map(Op::ReuseAdded),
            1 => (any::<usize>(), any::<u32>()).prop_map(|(i, p)| Op::ReuseAddedBadPosition(i, p)),
            2 => any::<[u8; 32]>().prop_map(Op::ReuseOther),
            2 => Just(Op::Checkpoint),
            1 => Just(Op::Rollback),
            1 => Just(Op::Commit),
        ]
    }

    fn arb_repo() -> impl Strategy<Value = Vec<ChunkId>> {
        prop::collection::btree_set(any::<[u8; 32]>(), 0..40)
            .prop_map(|s| s.into_iter().map(ChunkId::from_bytes).collect())
    }

    /// The repository as a table of its first half and a backup segment
    /// adding the rest (chunk-ID order).
    fn live_of(repo: &[ChunkId]) -> (LiveIndex, usize) {
        let half = repo.len() / 2;
        let mut live = LiveIndex::from_table(table_of(&repo[..half]));
        let pack = PackId::from_bytes([1; 32]);
        let seg = SegmentBody {
            kind: SegmentKind::Backup,
            additions: repo[half..]
                .iter()
                .enumerate()
                .map(|(i, id)| {
                    let loc = Location {
                        pack_id: pack,
                        pack_offset: i as u64,
                        stored_size: 100,
                    };
                    (*id, loc)
                })
                .collect(),
            removals: Vec::new(),
            relocations: Vec::new(),
            pack_trailers: vec![(pack, 12)],
        };
        live.apply_segment(ObjectName([7; 32]), &seg).unwrap();
        (live, half)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]

        /// RU-4 and RU-5: over random reuse / checkpoint / rollback / commit
        /// sequences, a positional record (table positions and addition
        /// positions), a keyed-only record and a `HashSet` model cloned at
        /// each checkpoint hold the same set after every step, and, once the
        /// addition bits are resolved, give the same stale-chunk verdict
        /// against an index that lost one of the chunks.
        #[test]
        fn positional_equals_keyed_equals_model(
            repo in arb_repo(),
            ops in prop::collection::vec(arb_op(), 0..120),
            drop in any::<Option<usize>>(),
        ) {
            let (live, half) = live_of(&repo);
            let view = live.view().unwrap();
            let table = Arc::clone(view.table());
            let (tabled, added) = repo.split_at(half);
            let mut positional = ReusedChunks::for_view(&view);
            let mut keyed = ReusedChunks::default();
            let mut model: BTreeSet<[u8; 32]> = BTreeSet::new();
            let mut saved: Option<BTreeSet<[u8; 32]>> = None;
            let member = |r: &ReusedChunks, id: &ChunkId| {
                r.contains(id)
                    || view
                        .find_added_at(id)
                        .is_some_and(|(_, p)| r.contains_added(p))
            };
            for op in &ops {
                match op {
                    Op::ReuseExisting(i) if !tabled.is_empty() => {
                        let id = tabled[i % tabled.len()];
                        let verdict = view.classify(None, &id);
                        let PrefilterVerdict::Present { position, .. } = verdict else {
                            return Err(TestCaseError::fail(format!("{verdict:?}")));
                        };
                        prop_assert_eq!(position, table.find(&id).unwrap().0);
                        positional.insert_position(&id, position);
                        keyed.insert_key(&id);
                        model.insert(*id.as_bytes());
                    }
                    Op::ReuseExistingKeyed(i) if !repo.is_empty() => {
                        let id = repo[i % repo.len()];
                        positional.insert_key(&id);
                        keyed.insert_key(&id);
                        model.insert(*id.as_bytes());
                    }
                    Op::ReuseAdded(i) if !added.is_empty() => {
                        let id = added[i % added.len()];
                        let verdict = view.classify(None, &id);
                        let PrefilterVerdict::PresentAdded { position, .. } = verdict else {
                            return Err(TestCaseError::fail(format!("{verdict:?}")));
                        };
                        prop_assert_eq!(position, view.find_added_at(&id).unwrap().1);
                        positional.insert_added(view.added(), &id, position);
                        keyed.insert_key(&id);
                        model.insert(*id.as_bytes());
                    }
                    Op::ReuseAddedBadPosition(i, p) if !added.is_empty() => {
                        let id = added[i % added.len()];
                        let (_, position) = view.find_added_at(&id).unwrap();
                        let wrong = if *p == position { p.wrapping_add(1) } else { *p };
                        positional.insert_added(view.added(), &id, wrong);
                        prop_assert!(positional.is_keyed(&id), "a wrong position falls back to the key");
                        keyed.insert_key(&id);
                        model.insert(*id.as_bytes());
                    }
                    Op::ReuseOther(bytes) => {
                        let id = ChunkId::from_bytes(*bytes);
                        // Recorded as `WriteSession::reuse_existing` does.
                        match view.classify(None, &id) {
                            PrefilterVerdict::Present { position, .. } => {
                                positional.insert_position(&id, position);
                            }
                            PrefilterVerdict::PresentAdded { position, .. } => {
                                positional.insert_added(view.added(), &id, position);
                            }
                            PrefilterVerdict::Absent => positional.insert_key(&id),
                        }
                        keyed.insert_key(&id);
                        model.insert(*bytes);
                    }
                    Op::Checkpoint if saved.is_none() => {
                        positional.checkpoint();
                        keyed.checkpoint();
                        saved = Some(model.clone());
                    }
                    Op::Rollback => {
                        if let Some(s) = saved.take() {
                            positional.rollback();
                            keyed.rollback();
                            model = s;
                        }
                    }
                    Op::Commit if saved.is_some() => {
                        saved = None;
                        positional.discard_checkpoint();
                        keyed.discard_checkpoint();
                    }
                    _ => {}
                }
                prop_assert_eq!(set_of(&keyed), model.clone());
                prop_assert_eq!(positional.is_empty(), model.is_empty());
                for b in &model {
                    prop_assert!(member(&positional, &ChunkId::from_bytes(*b)));
                }
                for id in &repo {
                    prop_assert_eq!(member(&positional, id), model.contains(id.as_bytes()));
                }
            }
            if saved.is_some() {
                positional.discard_checkpoint();
                keyed.discard_checkpoint();
            }

            prop_assert!(positional.resolve_added(view.added()));
            prop_assert!(!positional.has_unresolved_added());
            prop_assert_eq!(set_of(&positional), model.clone());
            prop_assert_eq!(positional.is_empty(), model.is_empty());

            let mut fresh = index_from(&repo);
            if let (Some(i), false) = (drop, repo.is_empty()) {
                fresh.remove(&repo[i % repo.len()]);
            }
            let stale = |r: &ReusedChunks| r.iter().any(|id| !fresh.contains(&id));
            prop_assert_eq!(stale(&positional), stale(&keyed));
        }
    }
}
