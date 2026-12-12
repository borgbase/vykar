//! The edit layers of the live chunk index: what the head's segments did to a
//! base table (`applied`) and this process's copy-on-write edits on top. An
//! [`Overlay`] records removed and relocated table positions, entries absent from
//! the table ([`AddedEntries`], packs interned as slots) and pack trailer lengths.

// Overlay columns have exactly the table's entry count; every position used
// to index them comes from a lookup in that table or a range over its length.
// Pack slots index their layer's own PackList, which hands out every slot it
// stores.
#![allow(clippy::indexing_slicing)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use hashbrown::{HashTable, hash_table};

use super::ChunkIndexEntry;
use super::hasher::ChunkIdHashMap;
use super::live::chunk_id_to_u64;
use super::segment_v2::Location;
use super::table::{ChunkTable, TableEntry};
use vykar_types::chunk_id::ChunkId;
use vykar_types::pack_id::PackId;

/// An overlay addition's location: its pack as a slot of the layer's
/// [`PackList`], its offset and stored size. 12 bytes, so a map bucket is
/// 44 (against 80 with the pack ID and a u64 offset).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AddedLoc {
    /// Slot in `AddedEntries::packs`; [`WIDE`]: the pack and offset are in
    /// `AddedEntries::wide`.
    pub(super) pack: u32,
    /// Offset in the pack; 0 for a [`WIDE`] entry.
    offset: u32,
    /// Always the entry's stored size, wide or not.
    stored_size: u32,
}

const _ADDED_BUCKET_SIZE_OK: () = assert!(std::mem::size_of::<(ChunkId, AddedLoc)>() == 44);

/// Pack slot of an entry whose offset does not fit u32 (only this
/// process's edits can make one: segments and bases hold u32 offsets, and
/// writing such an entry fails as before, in `offset_u32`).
pub(super) const WIDE: u32 = u32::MAX;

/// The packs the additions of one layer name, by slot. Append-only: a slot
/// is never reused or renumbered, and a clone (the edits layer, the
/// copy-on-write of `apply_segment`) keeps every slot of the original.
#[derive(Clone, Default)]
pub(super) struct PackList {
    ids: Vec<PackId>,
    slots: HashMap<PackId, u32>,
    /// The last pack interned (entries of one pack often arrive together).
    last: Option<(PackId, u32)>,
}

impl PackList {
    /// The slot of `pack`, added when new; `None` when the list is full
    /// (`WIDE` slots; the caller stores the entry wide).
    fn intern(&mut self, pack: PackId) -> Option<u32> {
        if let Some((last, slot)) = self.last
            && last == pack
        {
            return Some(slot);
        }
        let slot = match self.slots.get(&pack) {
            Some(&slot) => slot,
            None => {
                let slot = u32::try_from(self.ids.len()).ok().filter(|&s| s < WIDE)?;
                self.ids.push(pack);
                self.slots.insert(pack, slot);
                slot
            }
        };
        self.last = Some((pack, slot));
        Some(slot)
    }

    /// The slot of `pack` when listed.
    fn find(&self, pack: &PackId) -> Option<u32> {
        self.slots.get(pack).copied()
    }

    /// The pack of a slot this list handed out.
    fn id(&self, slot: u32) -> PackId {
        self.ids[slot as usize]
    }

    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }
}

/// Source of [`AddedEntries::stamp`] values: unique per process, never 0.
static NEXT_ADDED_STAMP: AtomicU64 = AtomicU64::new(1);

fn fresh_stamp() -> u64 {
    NEXT_ADDED_STAMP.fetch_add(1, Ordering::Relaxed)
}

fn added_hash(e: &(ChunkId, AddedLoc)) -> u64 {
    chunk_id_to_u64(&e.0)
}

/// The entries of one layer that are absent from the table, compactly.
/// Invariant: a key maps to `pack == WIDE` exactly when `wide` holds it;
/// every other slot is below `packs.len()`.
///
/// Positions: an entry's bucket index in `table`, fixed while the table is
/// unchanged. `stamp` names one state of the table: fresh on creation and
/// on every clone, 0 (no state) after any change that can move a bucket,
/// and fresh again once an applied layer is finished
/// ([`LiveIndex::apply_segment`](super::live::LiveIndex::apply_segment),
/// [`LiveIndex::mark_written`](super::live::LiveIndex::mark_written)). So equal
/// non-zero stamps mean the same table with the same positions.
pub(super) struct AddedEntries {
    pub(super) table: HashTable<(ChunkId, AddedLoc)>,
    pub(super) packs: PackList,
    /// Pack and offset of the [`WIDE`] entries (normally empty).
    pub(super) wide: ChunkIdHashMap<(PackId, u64)>,
    pub(super) stamp: u64,
}

impl Default for AddedEntries {
    fn default() -> Self {
        Self {
            table: HashTable::new(),
            packs: PackList::default(),
            wide: ChunkIdHashMap::default(),
            stamp: fresh_stamp(),
        }
    }
}

impl Clone for AddedEntries {
    /// A copy is another state: its positions are never trusted to be the
    /// original's.
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            packs: self.packs.clone(),
            wide: self.wide.clone(),
            stamp: fresh_stamp(),
        }
    }
}

impl AddedEntries {
    pub(super) fn len(&self) -> usize {
        self.table.len()
    }

    fn find(&self, id: &ChunkId) -> Option<&AddedLoc> {
        self.table
            .find(chunk_id_to_u64(id), |e| e.0 == *id)
            .map(|e| &e.1)
    }

    pub(super) fn contains(&self, id: &ChunkId) -> bool {
        self.find(id).is_some()
    }

    pub(super) fn reserve(&mut self, additional: usize) {
        self.stamp = 0;
        self.table.reserve(additional, added_hash);
    }

    /// The stored size alone (tests; the dedup path uses [`Self::find_at`]).
    #[cfg(test)]
    pub(super) fn stored_size(&self, id: &ChunkId) -> Option<u32> {
        self.find(id).map(|l| l.stored_size)
    }

    /// The stored size and bucket position of `id`.
    pub(super) fn find_at(&self, id: &ChunkId) -> Option<(u32, usize)> {
        let i = self
            .table
            .find_bucket_index(chunk_id_to_u64(id), |e| e.0 == *id)?;
        Some((self.table.get_bucket(i)?.1.stored_size, i))
    }

    /// The chunk in bucket `position`; `None` for an empty bucket or one
    /// out of range.
    pub(super) fn id_at(&self, position: usize) -> Option<ChunkId> {
        self.table.get_bucket(position).map(|e| e.0)
    }

    /// Buckets of the table: every position is below it.
    pub(super) fn num_buckets(&self) -> usize {
        self.table.num_buckets()
    }

    /// The state's stamp; 0 for none (changed since it was last stamped).
    pub(super) fn stamp(&self) -> u64 {
        self.stamp
    }

    /// Name the current state (an applied layer, once its change is done).
    pub(super) fn restamp(&mut self) {
        self.stamp = fresh_stamp();
    }

    /// Mark the state changing (no positions until restamped).
    pub(super) fn unstamp(&mut self) {
        self.stamp = 0;
    }

    pub(super) fn get(&self, id: &ChunkId) -> Option<ChunkIndexEntry> {
        self.find(id).map(|&l| self.decode(id, l))
    }

    /// The entry of a compact value of this layer.
    pub(super) fn decode(&self, id: &ChunkId, loc: AddedLoc) -> ChunkIndexEntry {
        let (pack_id, pack_offset) = if loc.pack == WIDE {
            *self.wide.get(id).expect("a wide entry has its location")
        } else {
            (self.packs.id(loc.pack), u64::from(loc.offset))
        };
        ChunkIndexEntry {
            stored_size: loc.stored_size,
            pack_id,
            pack_offset,
        }
    }

    /// The compact value of a location: interns the pack; a wide offset or
    /// a full pack list gives `WIDE` (the caller records `wide`).
    fn encode(&mut self, pack_id: PackId, pack_offset: u64, stored_size: u32) -> AddedLoc {
        if let Ok(offset) = u32::try_from(pack_offset)
            && let Some(pack) = self.packs.intern(pack_id)
        {
            return AddedLoc {
                pack,
                offset,
                stored_size,
            };
        }
        AddedLoc {
            pack: WIDE,
            offset: 0,
            stored_size,
        }
    }

    /// Insert or replace.
    pub(super) fn insert(
        &mut self,
        id: ChunkId,
        pack_id: PackId,
        pack_offset: u64,
        stored_size: u32,
    ) {
        self.stamp = 0;
        let loc = self.encode(pack_id, pack_offset, stored_size);
        if loc.pack == WIDE {
            self.wide.insert(id, (pack_id, pack_offset));
        } else if !self.wide.is_empty() {
            self.wide.remove(&id);
        }
        match self
            .table
            .entry(chunk_id_to_u64(&id), |e| e.0 == id, added_hash)
        {
            hash_table::Entry::Occupied(mut o) => o.get_mut().1 = loc,
            hash_table::Entry::Vacant(v) => {
                v.insert((id, loc));
            }
        }
    }

    pub(super) fn remove(&mut self, id: &ChunkId) -> Option<ChunkIndexEntry> {
        self.stamp = 0;
        let ((_, loc), _) = self
            .table
            .find_entry(chunk_id_to_u64(id), |e| e.0 == *id)
            .ok()?
            .remove();
        let entry = self.decode(id, loc);
        if loc.pack == WIDE {
            self.wide.remove(id);
        }
        Some(entry)
    }

    /// Move a present entry; `false` when absent.
    pub(super) fn set_location(&mut self, id: &ChunkId, loc: Location) -> bool {
        if !self.contains(id) {
            return false;
        }
        self.insert(*id, loc.pack_id, loc.pack_offset, loc.stored_size);
        true
    }

    /// Remove every entry in `pack`; how many were removed.
    pub(super) fn remove_pack(&mut self, pack: &PackId) -> usize {
        self.stamp = 0;
        let before = self.table.len();
        let slot = self.packs.find(pack);
        self.wide.retain(|_, (p, _)| p != pack);
        let wide = &self.wide;
        self.table.retain(|(id, l)| {
            if l.pack == WIDE {
                wide.contains_key(id)
            } else {
                Some(l.pack) != slot
            }
        });
        before - self.table.len()
    }

    /// Chunk IDs, in table order.
    pub(super) fn ids(&self) -> impl Iterator<Item = &ChunkId> + '_ {
        self.table.iter().map(|(id, _)| id)
    }

    /// Entries, in table order, decoded.
    pub(super) fn iter(&self) -> impl Iterator<Item = (ChunkId, ChunkIndexEntry)> + '_ {
        self.table.iter().map(|(id, l)| (*id, self.decode(id, *l)))
    }

    /// Compact entries, in table order (for `LiveIter`).
    pub(super) fn iter_compact(&self) -> impl Iterator<Item = (ChunkId, AddedLoc)> + '_ {
        self.table.iter().copied()
    }

    /// The distinct packs of the live entries (each once).
    pub(super) fn distinct_packs(&self) -> Vec<PackId> {
        let mut used = vec![false; self.packs.len()];
        for (_, l) in &self.table {
            if l.pack != WIDE {
                used[l.pack as usize] = true;
            }
        }
        let mut packs: Vec<PackId> = used
            .iter()
            .enumerate()
            .filter(|(_, u)| **u)
            .map(|(slot, _)| self.packs.id(slot as u32))
            .collect();
        let mut wide: HashSet<PackId> = HashSet::new();
        for (p, _) in self.wide.values() {
            // Each pack once: skip one its compact entries already give.
            if !self.packs.find(p).is_some_and(|s| used[s as usize]) {
                wide.insert(*p);
            }
        }
        packs.extend(wide);
        packs
    }
}

/// What the head's segments did to the base table, or this process's edits
/// on top: removed and relocated table positions, entries absent from the
/// table, and trailer lengths of packs the table does not list.
#[derive(Clone, Default)]
pub(super) struct Overlay {
    /// Bitset over table positions; set = removed.
    removed: Option<Vec<u64>>,
    pub(super) removed_count: usize,
    /// New location of a table position.
    pub(super) relocated: HashMap<u32, Location>,
    /// Entries for chunks absent from the table, with a pack slot instead of
    /// the pack ID.
    pub(super) added: AddedEntries,
    /// `trailer_len` of packs the table's pack table does not list (or
    /// lists with a smaller value).
    pack_trailers: HashMap<PackId, u32>,
}

/// A table record's own location.
fn record_location(record: &TableEntry) -> Location {
    Location {
        pack_id: record.pack_id,
        pack_offset: record.pack_offset,
        stored_size: record.stored_size,
    }
}

/// Where an entry lives in one layer.
pub(super) enum Slot {
    /// A live table position and its record.
    Table(u32, TableEntry),
    /// An entry of `Overlay::added`.
    Added,
}

impl Overlay {
    pub(super) fn is_removed(&self, position: u32) -> bool {
        self.removed
            .as_ref()
            .is_some_and(|bits| bits[position as usize / 64] & (1 << (position % 64)) != 0)
    }

    pub(super) fn removed_word(&self, word: usize) -> u64 {
        self.removed.as_ref().map_or(0, |bits| bits[word])
    }

    pub(super) fn slot(&self, table: Option<&ChunkTable>, id: &ChunkId) -> Option<Slot> {
        if let Some(table) = table
            && let Some((position, record)) = table.find(id)
        {
            return (!self.is_removed(position)).then_some(Slot::Table(position, record));
        }
        self.added.contains(id).then_some(Slot::Added)
    }

    /// The location of a live table position.
    pub(super) fn location(&self, position: u32, record: &TableEntry) -> Location {
        self.relocated
            .get(&position)
            .copied()
            .unwrap_or_else(|| record_location(record))
    }

    /// The entry of a live table position.
    pub(super) fn table_entry(&self, position: u32, record: &TableEntry) -> ChunkIndexEntry {
        let Location {
            pack_id,
            pack_offset,
            stored_size,
        } = self.location(position, record);
        ChunkIndexEntry {
            stored_size,
            pack_id,
            pack_offset,
        }
    }

    pub(super) fn get(&self, table: Option<&ChunkTable>, id: &ChunkId) -> Option<ChunkIndexEntry> {
        match self.slot(table, id)? {
            Slot::Table(position, record) => Some(self.table_entry(position, &record)),
            Slot::Added => self.added.get(id),
        }
    }

    pub(super) fn pack_trailer_len(
        &self,
        table: Option<&ChunkTable>,
        pack: &PackId,
    ) -> Option<u32> {
        if let Some(&t) = self.pack_trailers.get(pack) {
            return Some(t);
        }
        table.and_then(|t| t.pack_trailer_len(pack))
    }

    pub(super) fn set_removed(&mut self, table_len: usize, position: u32, removed: bool) {
        let bits = self
            .removed
            .get_or_insert_with(|| vec![0u64; table_len.div_ceil(64)]);
        let word = &mut bits[position as usize / 64];
        let mask = 1u64 << (position % 64);
        let was = *word & mask != 0;
        if removed && !was {
            *word |= mask;
            self.removed_count += 1;
            self.relocated.remove(&position);
        } else if !removed && was {
            *word &= !mask;
            self.removed_count -= 1;
        }
    }

    /// Set the location of a table position, recording a relocation only
    /// when it differs from the record.
    fn set_location(&mut self, position: u32, record: &TableEntry, loc: Location) {
        if loc == record_location(record) {
            self.relocated.remove(&position);
        } else {
            self.relocated.insert(position, loc);
        }
    }

    /// Insert an absent chunk (a removed table position comes back with the
    /// new location).
    pub(super) fn insert_absent(&mut self, table: Option<&ChunkTable>, id: ChunkId, loc: Location) {
        if let Some(table) = table
            && let Some((position, record)) = table.find(&id)
        {
            self.set_removed(table.len(), position, false);
            self.set_location(position, &record, loc);
            return;
        }
        self.added
            .insert(id, loc.pack_id, loc.pack_offset, loc.stored_size);
    }

    /// Remove a present chunk; its entry, `None` when absent.
    pub(super) fn remove(
        &mut self,
        table: Option<&ChunkTable>,
        id: &ChunkId,
    ) -> Option<ChunkIndexEntry> {
        match self.slot(table, id)? {
            Slot::Table(position, record) => {
                let entry = self.table_entry(position, &record);
                let len = table.map_or(0, ChunkTable::len);
                self.set_removed(len, position, true);
                Some(entry)
            }
            Slot::Added => self.added.remove(id),
        }
    }

    /// Move a present chunk; `false` when absent.
    pub(super) fn relocate(
        &mut self,
        table: Option<&ChunkTable>,
        id: &ChunkId,
        loc: Location,
    ) -> bool {
        match self.slot(table, id) {
            Some(Slot::Table(position, record)) => {
                self.set_location(position, &record, loc);
                true
            }
            Some(Slot::Added) => {
                self.added.set_location(id, loc);
                true
            }
            None => false,
        }
    }

    /// Record `trailer_len` for `pack` unless the layer already knows a
    /// value at least as large.
    pub(super) fn note_pack_trailer(
        &mut self,
        table: Option<&ChunkTable>,
        pack: PackId,
        trailer_len: u32,
    ) {
        match self.pack_trailer_len(table, &pack) {
            Some(known) if known >= trailer_len => {}
            _ => {
                self.pack_trailers.insert(pack, trailer_len);
            }
        }
    }
}
