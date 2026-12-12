//! The repository's in-memory chunk index ([`LiveIndex`]): one mapped
//! `ChunkTable`, the head's segments applied over it, and this process's edits;
//! the read-only views a write session dedups against ([`IndexView`],
//! [`DedupPrefilter`]) and the dense positions marks use ([`IndexPositions`]).

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::sync::Arc;

use tracing::{debug, warn};
use xorf::{Filter, Xor8};

use super::ChunkIndexEntry;
use super::base_v2::BaseWriter;
use super::hasher::ChunkIdHashMap;
use super::head::{ObjectName, SegmentKind};
use super::overlay::{AddedEntries, AddedLoc, Overlay};
use super::segment_v2::{Location, SegmentBody, SegmentSections};
use super::table::{ChunkTable, TableEntry, invalid};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

/// The objects an index state was built from: what a head names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct IndexState {
    pub base: Option<ObjectName>,
    pub segments: Vec<ObjectName>,
}

impl IndexState {
    /// The state `head` names.
    pub(crate) fn of_head(head: &super::head::IndexHead) -> Self {
        Self {
            base: head.base.as_ref().map(|b| b.name),
            segments: head.segments.iter().map(|s| s.name).collect(),
        }
    }
}

/// Read access to one state of a layer's additions, for the reuse record:
/// its stamp and the chunk at a bucket position. Borrowed only for the call
/// that records or resolves; never stored.
#[derive(Clone, Copy)]
pub(crate) struct AddedRef<'a>(&'a AddedEntries);

impl AddedRef<'_> {
    /// The state's stamp; 0: no state positions can be recorded against.
    pub(crate) fn stamp(self) -> u64 {
        self.0.stamp()
    }

    /// The size of the position space.
    pub(crate) fn num_positions(self) -> usize {
        self.0.num_buckets()
    }

    /// The chunk at `position`; `None` for an empty bucket or one out of
    /// range.
    pub(crate) fn id_at(self, position: u32) -> Option<ChunkId> {
        self.0.id_at(position as usize)
    }
}

// ---------------------------------------------------------------------------
// LiveIndex
// ---------------------------------------------------------------------------

/// The repository's chunk index: one mapped table, the head's segments
/// applied over it, and this process's edits. No table means "not loaded"
/// and reads as the empty index. Cloning is cheap for an unedited index
/// (`Arc`s), and copies the edits otherwise.
#[derive(Clone, Default)]
pub struct LiveIndex {
    table: Option<Arc<ChunkTable>>,
    /// The head's state over the table; shared with write sessions, never
    /// edited in place except by [`Self::apply_segment`] (copy-on-write).
    pub(super) applied: Arc<Overlay>,
    /// Copy-on-write edits since install or the last write; `None` until
    /// the first mutation, which clones `applied`.
    edits: Option<Overlay>,
    state: IndexState,
}

impl std::fmt::Debug for LiveIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveIndex")
            .field("table", &self.table)
            .field("segments", &self.state.segments.len())
            .field("modified", &self.edits.is_some())
            .field("len", &self.len())
            .finish()
    }
}

/// An immutable index state for dedup: what a write session and its
/// workers resolve against.
#[derive(Clone)]
pub(crate) struct IndexView {
    table: Arc<ChunkTable>,
    applied: Arc<Overlay>,
}

impl IndexView {
    /// The table that positional reuse refers to.
    pub(crate) fn table(&self) -> &Arc<ChunkTable> {
        &self.table
    }

    /// Whether `self` and `other` are the same state (by identity).
    pub(crate) fn same_as(&self, other: &IndexView) -> bool {
        Arc::ptr_eq(&self.table, &other.table) && Arc::ptr_eq(&self.applied, &other.applied)
    }

    /// An addition of the view's segments, by key (tests).
    #[cfg(test)]
    pub(crate) fn find_added(&self, id: &ChunkId) -> Option<u32> {
        self.applied.added.stored_size(id)
    }

    /// An addition of the view's segments: its stored size and position
    /// among the view's additions ([`Self::added`]). The position is
    /// `u32::MAX` when the bucket index does not fit u32 (more than 2^32
    /// buckets); the reuse record then keeps it by key.
    pub(crate) fn find_added_at(&self, id: &ChunkId) -> Option<(u32, u32)> {
        let (stored_size, position) = self.applied.added.find_at(id)?;
        Some((stored_size, u32::try_from(position).unwrap_or(u32::MAX)))
    }

    /// The view's additions (their positions and stamp).
    pub(crate) fn added(&self) -> AddedRef<'_> {
        AddedRef(&self.applied.added)
    }

    /// A table hit already found at `position`, unless the view's segments
    /// removed it; the current stored size.
    pub(crate) fn table_hit(&self, position: u32, record: &TableEntry) -> Option<u32> {
        (!self.applied.is_removed(position)).then(|| self.applied.location(position, record).2)
    }

    /// Classify `id` against the view: its additions, then (with a `filter`
    /// over this view's table) the filter as a negative check, then the table
    /// (a hit the view's segments removed is `Absent`). The filter only
    /// saves binary searches for absent chunks; the verdict is the same
    /// without it (xor filters have no false negatives).
    pub(crate) fn classify(&self, filter: Option<&Xor8>, id: &ChunkId) -> PrefilterVerdict {
        if let Some((stored_size, position)) = self.find_added_at(id) {
            return PrefilterVerdict::PresentAdded {
                stored_size,
                position,
            };
        }
        if let Some(filter) = filter
            && !filter.contains(&chunk_id_to_u64(id))
        {
            return PrefilterVerdict::Absent;
        }
        match self.table.find(id) {
            Some((position, record)) => match self.table_hit(position, &record) {
                Some(stored_size) => PrefilterVerdict::Present {
                    stored_size,
                    position,
                },
                None => PrefilterVerdict::Absent,
            },
            None => PrefilterVerdict::Absent,
        }
    }
}

impl LiveIndex {
    /// The empty, unloaded index.
    pub fn empty() -> Self {
        Self::default()
    }

    /// `table` with nothing applied and no edits; its state is the table's
    /// base.
    pub(crate) fn from_table(table: Arc<ChunkTable>) -> Self {
        let state = IndexState {
            base: table.base_name(),
            segments: Vec::new(),
        };
        Self {
            table: Some(table),
            applied: Arc::default(),
            edits: None,
            state,
        }
    }

    /// Make an unloaded index the loaded empty index (keeping its edits):
    /// what an index over a head with no objects is.
    pub(crate) fn load_empty(&mut self) {
        if self.table.is_none() {
            self.table = Some(Arc::new(ChunkTable::empty()));
        }
    }

    /// The mapped table, when the index is loaded.
    pub fn table(&self) -> Option<&Arc<ChunkTable>> {
        self.table.as_ref()
    }

    pub fn is_loaded(&self) -> bool {
        self.table.is_some()
    }

    /// Whether anything was edited since the index was loaded or written.
    pub fn is_modified(&self) -> bool {
        self.edits.is_some()
    }

    /// Drop every edit: the index is its loaded state again.
    pub(crate) fn discard_edits(&mut self) {
        self.edits = None;
    }

    /// The loaded state without this process's edits (shares the table
    /// and the applied layer).
    pub(crate) fn loaded_state(&self) -> LiveIndex {
        Self {
            table: self.table.clone(),
            applied: Arc::clone(&self.applied),
            edits: None,
            state: self.state.clone(),
        }
    }

    /// The objects this index state was built from.
    pub(crate) fn state(&self) -> &IndexState {
        &self.state
    }

    /// The immutable state for a write session; `None` when not loaded or
    /// edited.
    pub(crate) fn view(&self) -> Option<IndexView> {
        if self.edits.is_some() {
            return None;
        }
        Some(IndexView {
            table: Arc::clone(self.table.as_ref()?),
            applied: Arc::clone(&self.applied),
        })
    }

    fn layer(&self) -> &Overlay {
        self.edits.as_ref().unwrap_or(&self.applied)
    }

    /// The applied layer's additions (not the edits): what a reuse record
    /// taken from a view of this index refers to.
    pub(crate) fn applied_added(&self) -> AddedRef<'_> {
        AddedRef(&self.applied.added)
    }

    /// The applied layer's address (tests: whether a change copied it).
    #[cfg(test)]
    pub(crate) fn applied_ptr(&self) -> *const () {
        Arc::as_ptr(&self.applied).cast()
    }

    /// The edits layer, created from `applied` on first use.
    fn edit_layer(&mut self) -> (Option<&ChunkTable>, &mut Overlay) {
        let applied = &self.applied;
        let edits = self.edits.get_or_insert_with(|| Overlay::clone(applied));
        (self.table.as_deref(), edits)
    }

    pub fn contains(&self, id: &ChunkId) -> bool {
        self.layer().slot(self.table.as_deref(), id).is_some()
    }

    pub fn get(&self, id: &ChunkId) -> Option<ChunkIndexEntry> {
        self.layer().get(self.table.as_deref(), id)
    }

    pub fn len(&self) -> usize {
        let layer = self.layer();
        self.table.as_ref().map_or(0, |t| t.len()) - layer.removed_count + layer.added.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every entry, in chunk-ID order.
    pub fn iter(&self) -> LiveIter<'_> {
        let mut added: Vec<(ChunkId, AddedLoc)> = self.layer().added.iter_compact().collect();
        added.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        LiveIter {
            index: self,
            position: 0,
            added: added.into_iter().peekable(),
        }
    }

    /// Distinct pack IDs, as a cost hint (pack sizing): the table's pack
    /// count plus the packs the current layer's added and relocated entries
    /// use that the table's pack table does not list. Exact when nothing
    /// was removed or moved; otherwise an upper bound (a pack whose entries
    /// were all removed or moved still counts). No walk over the table's
    /// records.
    pub fn count_distinct_packs(&self) -> usize {
        let layer = self.layer();
        let table = self.table.as_deref();
        let in_table = table.map_or(0, ChunkTable::distinct_packs);
        let mut outside: HashSet<PackId> = HashSet::new();
        for p in layer
            .added
            .distinct_packs()
            .into_iter()
            .chain(layer.relocated.values().map(|l| l.0))
        {
            if table.is_none_or(|t| t.pack_trailer_len(&p).is_none()) {
                outside.insert(p);
            }
        }
        in_table + outside.len()
    }

    /// `trailer_len` of `pack`: the current layer, then the table's pack
    /// table.
    pub(crate) fn pack_trailer_len(&self, pack: &PackId) -> Option<u32> {
        self.layer().pack_trailer_len(self.table.as_deref(), pack)
    }

    /// Record the trailer length of a pack this process introduces (an
    /// edit). A smaller value than one already known is ignored.
    pub(crate) fn set_pack_trailer(&mut self, pack: PackId, trailer_len: u32) {
        let (table, layer) = self.edit_layer();
        layer.note_pack_trailer(table, pack, trailer_len);
    }

    /// Add a chunk when it is absent; a present chunk is left as it is
    /// (location unchanged). Either way the edit layer exists afterwards.
    pub fn add(&mut self, id: ChunkId, stored_size: u32, pack_id: PackId, pack_offset: u64) {
        let (table, layer) = self.edit_layer();
        if layer.slot(table, &id).is_some() {
            return;
        }
        layer.insert_absent(
            table,
            id,
            Location {
                pack_id,
                pack_offset,
                stored_size,
            },
        );
    }

    /// Update the location of a present chunk (compact). `false` when absent.
    pub fn update_location(
        &mut self,
        id: &ChunkId,
        pack_id: PackId,
        pack_offset: u64,
        stored_size: u32,
    ) -> bool {
        if !self.contains(id) {
            return false;
        }
        let (table, layer) = self.edit_layer();
        layer.relocate(table, id, (pack_id, pack_offset, stored_size))
    }

    /// Remove a chunk; returns its entry when it was present.
    pub fn remove(&mut self, id: &ChunkId) -> Option<ChunkIndexEntry> {
        if !self.contains(id) {
            return None;
        }
        let (table, layer) = self.edit_layer();
        layer.remove(table, id)
    }

    /// Live table positions of the current layer, in order.
    fn live_positions(&self) -> Vec<u32> {
        let layer = self.layer();
        let len = self.table.as_ref().map_or(0, |t| t.len()) as u32;
        (0..len).filter(|&p| !layer.is_removed(p)).collect()
    }

    /// Remove every entry in `pack_id`; returns how many were removed.
    pub fn remove_by_pack(&mut self, pack_id: &PackId) -> usize {
        let positions = self.live_positions();
        let (table, layer) = self.edit_layer();
        let mut removed = 0;
        if let Some(table) = table {
            for position in positions {
                let record = table.entry_at(position);
                if layer.location(position, &record).0 == *pack_id {
                    layer.set_removed(table.len(), position, true);
                    removed += 1;
                }
            }
        }
        removed + layer.added.remove_pack(pack_id)
    }

    /// A `ChunkIndex` holding the same entries (tests, oracles).
    #[cfg(any(test, feature = "testing", feature = "fuzzing"))]
    pub fn to_chunk_index(&self) -> super::ChunkIndex {
        let mut index = super::ChunkIndex::with_capacity(self.len());
        for (id, e) in self.iter() {
            index.insert_entry(id, e);
        }
        index
    }

    /// Apply segment `seg` (object `name`) to the applied layer, as a sync
    /// does with the head's segments in order and a backup commit with its
    /// own. `Err("BUG ...")` when there are edits. Removals, then
    /// relocations, then additions:
    /// - removing or relocating an absent chunk is `InvalidFormat`;
    /// - an absent chunk is added;
    /// - adding a present chunk keeps the lower of the two locations by
    ///   (pack ID bytes, offset); the other copy's bytes are dead;
    /// - a pack known with another `trailer_len` takes the larger (logged).
    ///
    /// On error the layer is partly applied: the caller drops the index.
    pub(crate) fn apply_segment(
        &mut self,
        name: ObjectName,
        seg: &impl SegmentSections,
    ) -> Result<()> {
        if self.edits.is_some() {
            return Err(VykarError::Other(
                "BUG: a segment applied over unsaved index edits".into(),
            ));
        }
        let table = self.table.as_deref();
        let layer = Arc::make_mut(&mut self.applied);
        // Positions of the old state do not survive the change (a copy is
        // another state anyway); restamped once the segment is applied.
        layer.added.unstamp();
        let damaged = |what: &str, id: &ChunkId| {
            invalid(format!(
                "index segment {}: {what} absent chunk {id}",
                name.to_hex()
            ))
        };
        for id in seg.iter_removals() {
            if layer.remove(table, &id).is_none() {
                return Err(damaged("removes", &id));
            }
        }
        for (id, loc) in seg.iter_relocations() {
            if !layer.relocate(table, &id, (loc.pack_id, loc.pack_offset, loc.stored_size)) {
                return Err(damaged("relocates", &id));
            }
        }
        // Sized once for the additions (at most this many are absent), so
        // a large segment does not grow the map by doubling, with the old
        // and the new table both allocated at each step.
        layer.added.reserve(seg.addition_count());
        for (id, loc) in seg.iter_additions() {
            match layer.get(table, &id) {
                None => layer.insert_absent(table, id, loc),
                Some(e) => {
                    let lower = (loc.pack_id.as_bytes(), loc.pack_offset)
                        < (e.pack_id.as_bytes(), e.pack_offset);
                    if lower {
                        layer.relocate(table, &id, (loc.pack_id, loc.pack_offset, loc.stored_size));
                    }
                }
            }
        }
        for (pack, trailer_len) in seg.iter_pack_trailers() {
            if let Some(known) = layer.pack_trailer_len(table, &pack)
                && known != trailer_len
            {
                warn!(
                    pack = %pack,
                    known,
                    segment = trailer_len,
                    "index segment {} records another trailer length for a pack; using the larger",
                    name.to_hex()
                );
            }
            layer.note_pack_trailer(table, pack, trailer_len);
        }
        layer.added.restamp();
        self.state.segments.push(name);
        Ok(())
    }

    /// The keyed change from the applied layer to the edits (empty without
    /// edits): removals = present in applied, absent now; additions = absent
    /// in applied, present now; relocations = present in both, moved.
    /// `pack_trailers` names every pack of an
    /// addition or relocation; a pack whose trailer length this process does
    /// not know is a bug (an error), so a stored 0 always means "no
    /// trailer". Walks only the overlay structures (the removed bitsets word
    /// by word, the relocated and added maps), never the whole table.
    pub(crate) fn pending_segment(&self, kind: SegmentKind) -> Result<SegmentBody> {
        let mut seg = SegmentBody::empty(kind);
        let Some(edits) = self.edits.as_ref() else {
            return Ok(seg);
        };
        let applied = &*self.applied;
        let table = self.table.as_deref();
        let loc_of = |(pack_id, pack_offset, stored_size): (PackId, u64, u32)| Location {
            pack_id,
            pack_offset,
            stored_size,
        };
        if let Some(table) = table {
            let words = table.len().div_ceil(64);
            for word in 0..words {
                let a = applied.removed_word(word);
                let e = edits.removed_word(word);
                let mut changed = a ^ e;
                while changed != 0 {
                    let bit = changed.trailing_zeros();
                    changed &= changed - 1;
                    let position = (word * 64) as u32 + bit;
                    let record = table.entry_at(position);
                    if e & (1 << bit) != 0 {
                        seg.removals.push(record.chunk_id);
                    } else {
                        seg.additions
                            .push((record.chunk_id, loc_of(edits.location(position, &record))));
                    }
                }
            }
            let moved: std::collections::BTreeSet<u32> = applied
                .relocated
                .keys()
                .chain(edits.relocated.keys())
                .copied()
                .collect();
            for position in moved {
                if applied.is_removed(position) || edits.is_removed(position) {
                    continue;
                }
                let record = table.entry_at(position);
                let now = edits.location(position, &record);
                if applied.location(position, &record) != now {
                    seg.relocations.push((record.chunk_id, loc_of(now)));
                }
            }
        }
        // Decoded locations are compared, not pack slots.
        for (id, e) in edits.added.iter() {
            let now = (e.pack_id, e.pack_offset, e.stored_size);
            match applied.added.get(&id) {
                None => seg.additions.push((id, loc_of(now))),
                Some(a) if (a.pack_id, a.pack_offset, a.stored_size) != now => {
                    seg.relocations.push((id, loc_of(now)));
                }
                Some(_) => {}
            }
        }
        for id in applied.added.ids() {
            if !edits.added.contains(id) {
                seg.removals.push(*id);
            }
        }
        seg.additions
            .sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        seg.removals
            .sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        seg.relocations
            .sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        let packs: std::collections::BTreeSet<[u8; 32]> = seg
            .additions
            .iter()
            .chain(seg.relocations.iter())
            .map(|(_, l)| *l.pack_id.as_bytes())
            .collect();
        for pack in packs {
            let pack = PackId::from_bytes(pack);
            let trailer_len = edits
                .pack_trailer_len(table, &pack)
                .ok_or_else(|| unknown_trailer(&pack))?;
            seg.pack_trailers.push((pack, trailer_len));
        }
        Ok(seg)
    }

    /// After the head naming `segment` was written: the edits become the
    /// applied layer, so the index equals one loaded from the head.
    pub(crate) fn mark_written(&mut self, segment: ObjectName) {
        if let Some(mut edits) = self.edits.take() {
            edits.added.restamp();
            self.applied = Arc::new(edits);
        }
        self.state.segments.push(segment);
    }

    /// Stream the current state as a base body into `w` (a fold): the pack
    /// table first (with every pack's `trailer_len`; an unknown one is a
    /// bug), then the records in chunk-ID order. Returns `w` and the record
    /// count.
    pub(crate) fn write_base_body<W: Write>(&self, w: W) -> Result<(W, u64)> {
        let layer = self.layer();
        let table = self.table.as_deref();
        let mut packs: BTreeMap<[u8; 32], u32> = BTreeMap::new();
        let mut count = 0u32;
        for (_, e) in self.iter() {
            count = count
                .checked_add(1)
                .ok_or_else(|| invalid("index has more entries than a base can hold"))?;
            if let std::collections::btree_map::Entry::Vacant(v) =
                packs.entry(*e.pack_id.as_bytes())
            {
                let trailer_len = layer
                    .pack_trailer_len(table, &e.pack_id)
                    .ok_or_else(|| unknown_trailer(&e.pack_id))?;
                v.insert(trailer_len);
            }
        }
        let pack_table: Vec<(PackId, u32)> = packs
            .into_iter()
            .map(|(p, t)| (PackId::from_bytes(p), t))
            .collect();
        let mut writer = BaseWriter::new(w, &pack_table, count)?;
        for (id, e) in self.iter() {
            let slot = pack_table
                .binary_search_by(|(p, _)| p.as_bytes().cmp(e.pack_id.as_bytes()))
                .map_err(|_| unknown_trailer(&e.pack_id))? as u32;
            writer.push(&id, slot, e.pack_offset, e.stored_size)?;
        }
        Ok((writer.finish()?, u64::from(count)))
    }
}

/// The error for a pack whose `trailer_len` an index write does not know.
fn unknown_trailer(pack: &PackId) -> VykarError {
    VykarError::Other(format!(
        "BUG: the trailer length of pack {pack} is not known to the index write"
    ))
}

impl<'a> IntoIterator for &'a LiveIndex {
    type Item = (ChunkId, ChunkIndexEntry);
    type IntoIter = LiveIter<'a>;

    fn into_iter(self) -> LiveIter<'a> {
        self.iter()
    }
}

/// [`LiveIndex::iter`]: table positions merged with the sorted added entries.
pub struct LiveIter<'a> {
    index: &'a LiveIndex,
    position: u32,
    /// Sorted compact entries of the layer, decoded as they are returned.
    added: std::iter::Peekable<std::vec::IntoIter<(ChunkId, AddedLoc)>>,
}

impl Iterator for LiveIter<'_> {
    type Item = (ChunkId, ChunkIndexEntry);

    fn next(&mut self) -> Option<Self::Item> {
        let table = self.index.table.as_deref();
        let layer = self.index.layer();
        let len = table.map_or(0, ChunkTable::len) as u32;
        while self.position < len && layer.is_removed(self.position) {
            self.position += 1;
        }
        let from_table = (self.position < len).then_some(self.position);
        match (from_table, self.added.peek()) {
            (None, None) => None,
            (Some(p), next_added) => {
                let table = table.expect("position below the table length");
                if let Some((id, _)) = next_added
                    && id.as_bytes().as_slice() < table.chunk_id_bytes_at(p)
                {
                    return self
                        .added
                        .next()
                        .map(|(id, l)| (id, layer.added.decode(&id, l)));
                }
                self.position += 1;
                let record = table.entry_at(p);
                Some((record.chunk_id, layer.table_entry(p, &record)))
            }
            (None, Some(_)) => self
                .added
                .next()
                .map(|(id, l)| (id, layer.added.decode(&id, l))),
        }
    }
}

// ---------------------------------------------------------------------------
// Dense positions
// ---------------------------------------------------------------------------

/// Dense positions over the live entries of a [`LiveIndex`], for marks and
/// counts kept in flat arrays. Table entries keep their table position;
/// entries outside the table (added by segments or edits) follow at
/// `table_len + k`, `k` their rank in chunk-ID order. Valid for the index
/// it borrows (no edit can happen while it is borrowed).
pub(crate) struct IndexPositions<'a> {
    index: &'a LiveIndex,
    table_len: u32,
    /// Chunk ID of an added entry -> its position (`table_len + k`).
    added: ChunkIdHashMap<u32>,
    /// The added entries' chunk IDs, sorted.
    added_ids: Vec<ChunkId>,
}

impl LiveIndex {
    /// Dense positions over this index's live entries.
    pub(crate) fn positions(&self) -> IndexPositions<'_> {
        let table_len = self.table.as_ref().map_or(0, |t| t.len()) as u32;
        let mut added_ids: Vec<ChunkId> = self.layer().added.ids().copied().collect();
        added_ids.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let mut added = ChunkIdHashMap::default();
        added.reserve(added_ids.len());
        for (k, id) in added_ids.iter().enumerate() {
            added.insert(*id, table_len + k as u32);
        }
        IndexPositions {
            index: self,
            table_len,
            added,
            added_ids,
        }
    }
}

impl IndexPositions<'_> {
    /// Size of the position space (removed table positions included; they are
    /// never returned by `find` or `for_each_live`).
    pub(crate) fn len(&self) -> usize {
        self.table_len as usize + self.added_ids.len()
    }

    /// Position of a live entry; `None` when `id` is absent or removed.
    pub(crate) fn find(&self, id: &ChunkId) -> Option<u32> {
        if let Some(table) = &self.index.table
            && let Some((position, _)) = table.find(id)
        {
            return (!self.index.layer().is_removed(position)).then_some(position);
        }
        self.added.get(id).copied()
    }

    /// Every live entry with its position, in position order (table first,
    /// then additions in chunk-ID order).
    pub(crate) fn for_each_live(&self, mut f: impl FnMut(u32, ChunkId, ChunkIndexEntry)) {
        let layer = self.index.layer();
        if let Some(table) = &self.index.table {
            for position in 0..self.table_len {
                if layer.is_removed(position) {
                    continue;
                }
                let record = table.entry_at(position);
                f(
                    position,
                    record.chunk_id,
                    layer.table_entry(position, &record),
                );
            }
        }
        for (k, id) in self.added_ids.iter().enumerate() {
            if let Some(e) = layer.added.get(id) {
                f(self.table_len + k as u32, *id, e);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Dedup prefilter
// ---------------------------------------------------------------------------

/// What a backup worker learned about a chunk from the [`DedupPrefilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrefilterVerdict {
    /// Not in the session's view: neither added by its segments nor in its
    /// table (xor filters have no false negatives; a false positive is ruled
    /// out in the table). It may still be a chunk added earlier in this
    /// session.
    Absent,
    /// In the view's table at `position` and not removed by its segments
    /// (what the consumer records the reuse by).
    Present { stored_size: u32, position: u32 },
    /// Added by a segment of the view (not in the table), at `position`
    /// among its additions (what the consumer records the reuse by).
    PresentAdded { stored_size: u32, position: u32 },
}

/// Read-only dedup state that parallel backup workers can query without the
/// repository: the session's view, whose table's xor filter is built by the
/// first lookup (not before the walk: a backup whose files are all cache
/// hits never needs it). Cheap to clone.
///
/// Confirming a hit in the worker lets it drop the raw chunk bytes
/// immediately instead of holding them until the consumer resolves the hit.
/// Sound because the view is immutable: a chunk present here is still
/// present when the consumer records its reuse (see
/// `WriteSession::store`, arm `Existing`).
#[derive(Clone)]
pub(crate) struct DedupPrefilter {
    view: IndexView,
}

impl DedupPrefilter {
    /// The prefilter over `view`. Builds nothing.
    pub(crate) fn new(view: IndexView) -> Self {
        Self { view }
    }

    /// Classify `id` against the view through its table's filter (built
    /// on the first call; an empty table has none).
    pub(crate) fn lookup(&self, id: &ChunkId) -> PrefilterVerdict {
        self.view.classify(self.view.table.filter(), id)
    }

    /// The view the verdicts come from.
    pub(crate) fn view(&self) -> &IndexView {
        &self.view
    }
}

// ---------------------------------------------------------------------------
// Xor filter helpers
// ---------------------------------------------------------------------------

/// Extract the first 8 bytes of a ChunkId as a little-endian u64.
/// Keyed-hash output has excellent entropy, so this is a high-quality hash key.
pub(crate) fn chunk_id_to_u64(id: &ChunkId) -> u64 {
    u64::from_le_bytes(id.as_bytes()[..8].try_into().expect("ChunkId is 32 bytes"))
}

/// Build an Xor8 filter from pre-computed u64 keys.
/// Returns `None` if the slice is empty or construction fails.
///
/// The `catch_unwind` is still warranted after xorf 0.13. `Xor8::from` keeps a
/// `debug_assert!` that every key is distinct, and these keys are 64-bit
/// truncations of chunk IDs, so two distinct chunks can collide. 0.13's
/// construction fix was to BinaryFuse segment-length boundaries, which this
/// code does not use. It only catches in debug builds — the release profile
/// sets `panic = "abort"` and compiles the assertion out anyway — but a
/// missing filter is harmless either way: it is a probabilistic pre-filter, so
/// falling back to `None` re-checks chunks against the index rather than
/// losing data.
pub(crate) fn build_xor_filter_from_keys(keys: &[u64]) -> Option<Xor8> {
    if keys.is_empty() {
        return None;
    }
    match std::panic::catch_unwind(|| Xor8::from(keys)) {
        Ok(filter) => {
            debug!(entries = keys.len(), "built xor filter");
            Some(filter)
        }
        Err(_) => {
            warn!("xor filter construction panicked");
            None
        }
    }
}
