pub mod base_v2;
pub mod cache_dir;
pub mod hasher;
pub mod head;
pub mod legacy;
pub mod reused;
pub mod segment_v2;
pub mod sweep_record;
pub mod table;

mod live;
mod overlay;

use std::collections::HashMap;
use std::sync::Arc;

#[cfg(any(test, feature = "testing", feature = "fuzzing"))]
use hasher::{BuildChunkIdHasher, ChunkIdHashMap};
pub use legacy::{IndexBlob, LegacyChunkIndex, LegacyIndexEntry};
pub use reused::{ReusedChunks, ReusedPositions};
pub use table::{ChunkTable, LiveIndex};

use segment_v2::Location;

use serde::{Deserialize, Serialize};

use vykar_types::chunk_decode::BlobLocation;
use vykar_types::chunk_id::ChunkId;
use vykar_types::pack_id::PackId;

/// An in-memory map of chunks to their locations, for tests, test oracles
/// and the fuzz corpus generator (not compiled into product builds). Never
/// serialized: the legacy wire type is [`LegacyChunkIndex`].
#[cfg(any(test, feature = "testing", feature = "fuzzing"))]
#[derive(Debug, Clone, Default)]
pub struct ChunkIndex {
    entries: ChunkIdHashMap<ChunkIndexEntry>,
}

/// Where a chunk is stored. In-memory only: never serialized (the legacy
/// wire type is [`LegacyIndexEntry`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkIndexEntry {
    pub stored_size: u32,
    pub pack_id: PackId,
    pub pack_offset: u64,
}

impl ChunkIndexEntry {
    /// This entry as the location of the blob stored under `chunk_id`.
    pub(crate) fn blob_location(&self, chunk_id: ChunkId) -> BlobLocation {
        BlobLocation {
            chunk_id,
            pack_id: self.pack_id,
            pack_offset: self.pack_offset,
            stored_size: self.stored_size,
        }
    }

    /// This entry as a segment location (pack, offset, stored size).
    pub(crate) fn location(&self) -> Location {
        Location {
            pack_id: self.pack_id,
            pack_offset: self.pack_offset,
            stored_size: self.stored_size,
        }
    }
}

#[cfg(any(test, feature = "testing", feature = "fuzzing"))]
impl ChunkIndex {
    pub fn new() -> Self {
        Self {
            entries: ChunkIdHashMap::default(),
        }
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: ChunkIdHashMap::with_capacity_and_hasher(
                capacity,
                BuildChunkIdHasher::default(),
            ),
        }
    }

    /// Returns `true` if this chunk already exists (dedup hit).
    pub fn contains(&self, id: &ChunkId) -> bool {
        self.entries.contains_key(id)
    }

    /// Add a chunk with its pack location; a present chunk keeps its entry.
    pub fn add(&mut self, id: ChunkId, stored_size: u32, pack_id: PackId, pack_offset: u64) {
        self.entries.entry(id).or_insert(ChunkIndexEntry {
            stored_size,
            pack_id,
            pack_offset,
        });
    }

    pub fn get(&self, id: &ChunkId) -> Option<&ChunkIndexEntry> {
        self.entries.get(id)
    }

    /// Insert or replace the entry of `id` as given.
    pub(crate) fn insert_entry(&mut self, id: ChunkId, entry: ChunkIndexEntry) {
        self.entries.insert(id, entry);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&ChunkId, &ChunkIndexEntry)> {
        self.entries.iter()
    }

    /// Update the storage location of an existing chunk.
    /// Returns `true` if the chunk was found and updated.
    #[cfg(test)]
    pub(crate) fn update_location(
        &mut self,
        id: &ChunkId,
        pack_id: PackId,
        pack_offset: u64,
        stored_size: u32,
    ) -> bool {
        if let Some(entry) = self.entries.get_mut(id) {
            entry.pack_id = pack_id;
            entry.pack_offset = pack_offset;
            entry.stored_size = stored_size;
            true
        } else {
            false
        }
    }

    /// Count distinct pack IDs across all entries.
    #[cfg(test)]
    pub(crate) fn count_distinct_packs(&self) -> usize {
        // Insert one by one rather than `collect()`: collecting pre-sizes the
        // set to the *chunk* count (the iterator's exact size hint), while it
        // only ever holds the pack count — hundreds of times fewer.
        let mut packs: std::collections::HashSet<PackId> = std::collections::HashSet::new();
        for entry in self.entries.values() {
            packs.insert(entry.pack_id);
        }
        packs.len()
    }

    /// Remove a single chunk entry. Returns the removed entry if found.
    pub fn remove(&mut self, id: &ChunkId) -> Option<ChunkIndexEntry> {
        self.entries.remove(id)
    }

    /// Remove all entries referencing the given pack. Returns the number of entries removed.
    #[cfg(test)]
    pub(crate) fn remove_by_pack(&mut self, pack_id: &PackId) -> usize {
        let before = self.entries.len();
        self.entries.retain(|_, entry| entry.pack_id != *pack_id);
        before - self.entries.len()
    }
}

// --- Pending index journal types (for interrupted backup recovery) ---

/// A single chunk's location within a pending pack.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingChunkEntry {
    pub chunk_id: ChunkId,
    pub stored_size: u32,
    pub pack_offset: u64,
}

/// All chunks belonging to a single pack in the pending index journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingPackEntry {
    pub pack_id: PackId,
    pub chunks: Vec<PendingChunkEntry>,
}

/// One pack of a version-3 journal: what recovery needs that the pack's
/// trailer cannot give. Encoded as the positional array
/// `[pack_id (bin 32), pack_len, blobs]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalPack {
    #[serde(with = "pack_id_bin")]
    pub pack_id: PackId,
    /// The pack's exact stored length, trailer frame included.
    pub pack_len: u64,
    /// Blobs in the pack: the entry count of its trailer.
    pub blobs: u32,
}

/// A `PackId` as msgpack bin of exactly 32 bytes. The 32-integer array form
/// of the derived encoding is refused when decoding; the journal body
/// around it is authenticated, so only a bin written by this code reaches
/// it.
mod pack_id_bin {
    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};
    use vykar_types::pack_id::PackId;

    pub(super) fn serialize<S: Serializer>(id: &PackId, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(id.as_bytes())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<PackId, D::Error> {
        struct Bin32;

        impl Visitor<'_> for Bin32 {
            type Value = PackId;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("32 bytes")
            }

            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<PackId, E> {
                let bytes: [u8; 32] = v
                    .try_into()
                    .map_err(|_| E::invalid_length(v.len(), &self))?;
                Ok(PackId::from_bytes(bytes))
            }
        }

        d.deserialize_bytes(Bin32)
    }
}

/// In-memory journal of pack→chunk mappings for packs flushed during an
/// incomplete backup session, in the order recorded. One entry per
/// `PackId` (the `slots` map), to prevent duplicate growth across
/// repeated interruption/recovery cycles.
///
/// Its chunks are numbered across packs in slot order (*positions*), so a
/// session can name a chunk of its journal by a `u32` instead of copying
/// its location (`SessionChunks`).
///
/// Written as version 3: one [`JournalPack`] per slot (zstd-compressed,
/// encrypted).
/// Entries are shared, so a [`snapshot`](Self::snapshot) for a background
/// write copies one pointer per pack instead of every chunk entry.
#[derive(Debug, Default)]
pub struct PendingIndexJournal {
    /// Packs in the order recorded; entries are shared with snapshots.
    packs: Vec<Arc<PendingPackEntry>>,
    /// Slot in `packs` of each pack ID (the newest, see `push_pack`).
    slots: HashMap<PackId, usize>,
    /// Position of each slot's first chunk: chunks are numbered across
    /// packs in slot order. `starts.len() == packs.len()`.
    starts: Vec<u32>,
    /// Total chunks over all slots (the next position).
    chunks: u32,
    /// Bumped on every mutation; not serialized. Used to skip rewriting an
    /// unchanged journal (length alone is not enough: removal + insertion
    /// leaves it unchanged).
    revision: u64,
}

impl PendingIndexJournal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.packs.is_empty()
    }

    /// Number of packs recorded in this journal.
    pub fn len(&self) -> usize {
        self.packs.len()
    }

    /// Remove a pack from the journal. Renumbers the positions of later
    /// packs; never called on a session's journal while `SessionChunks`
    /// indexes it (tests only).
    #[cfg(test)]
    pub fn remove_pack(&mut self, pack_id: &PackId) {
        if let Some(slot) = self.slots.remove(pack_id) {
            self.packs.remove(slot);
            for s in self.slots.values_mut() {
                if *s > slot {
                    *s -= 1;
                }
            }
            self.renumber_from(slot);
        }
        self.revision += 1;
    }

    /// Mutation counter, for dirty tracking by journal writers.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Record a pack and its chunk entries. Replaces any previous entry for
    /// the same `pack_id` in its slot (idempotent for recovery seeding).
    pub fn record_pack(&mut self, pack_id: PackId, chunks: Vec<PendingChunkEntry>) {
        let Some(&slot) = self.slots.get(&pack_id) else {
            self.push_pack(pack_id, chunks);
            return;
        };
        let entry = Arc::new(PendingPackEntry { pack_id, chunks });
        if let Some(old) = self.packs.get_mut(slot) {
            let renumber = old.chunks.len() != entry.chunks.len();
            *old = entry;
            if renumber {
                self.renumber_from(slot + 1);
            }
        }
        self.revision += 1;
    }

    /// Recompute `starts` for the slots from `slot` on (the ones before
    /// are kept) and `chunks`.
    fn renumber_from(&mut self, slot: usize) {
        self.starts.truncate(slot);
        let mut next = match (self.starts.last(), slot.checked_sub(1)) {
            (Some(&start), Some(prev)) => {
                start
                    + self
                        .packs
                        .get(prev)
                        .map_or(0, |p| chunk_count_u32(&p.chunks))
            }
            _ => 0,
        };
        for pack in self.packs.iter().skip(slot) {
            self.starts.push(next);
            next = next
                .checked_add(chunk_count_u32(&pack.chunks))
                .expect("a pending journal holds fewer than 2^32 chunks");
        }
        self.chunks = next;
    }

    /// Append a pack as a new slot (a confirmed upload, a recovered pack)
    /// and return the position of its first chunk. Never replaces: a
    /// confirmed pack's ID is the hash of new bytes, so it is not in the
    /// journal yet.
    ///
    /// Panics past `u32::MAX` chunks.
    pub(crate) fn push_pack(&mut self, pack_id: PackId, chunks: Vec<PendingChunkEntry>) -> u32 {
        let start = self.chunks;
        self.chunks = start
            .checked_add(chunk_count_u32(&chunks))
            .expect("a pending journal holds fewer than 2^32 chunks");
        self.slots.insert(pack_id, self.packs.len());
        self.packs
            .push(Arc::new(PendingPackEntry { pack_id, chunks }));
        self.starts.push(start);
        self.revision += 1;
        start
    }

    /// Total chunk positions (the next `push_pack` start).
    pub(crate) fn chunk_count(&self) -> u32 {
        self.chunks
    }

    /// Position of the first chunk of `pack_id`, if recorded.
    pub(crate) fn pack_start(&self, pack_id: &PackId) -> Option<u32> {
        self.starts.get(*self.slots.get(pack_id)?).copied()
    }

    /// The slot holding position `pos` and `pos`'s index in it.
    fn locate(&self, pos: u32) -> Option<(usize, usize)> {
        if pos >= self.chunks {
            return None;
        }
        // The last slot starting at or before `pos`; empty packs share their
        // start with the next slot, which holds `pos`.
        let slot = self.starts.partition_point(|&s| s <= pos).checked_sub(1)?;
        let start = *self.starts.get(slot)?;
        Some((slot, (pos - start) as usize))
    }

    /// The chunk at `pos` with its pack.
    pub(crate) fn chunk_at(&self, pos: u32) -> Option<(PackId, &PendingChunkEntry)> {
        let (slot, i) = self.locate(pos)?;
        let pack = self.packs.get(slot)?;
        Some((pack.pack_id, pack.chunks.get(i)?))
    }

    /// `len` chunks from `pos` on, crossing into later slots (fewer if the
    /// journal ends first).
    pub(crate) fn chunks_from(
        &self,
        pos: u32,
        len: u32,
    ) -> impl Iterator<Item = (PackId, &PendingChunkEntry)> + '_ {
        let (slot, skip) = self.locate(pos).unwrap_or((self.packs.len(), 0));
        self.packs
            .iter()
            .skip(slot)
            .enumerate()
            .flat_map(move |(k, p)| {
                let from = if k == 0 { skip } else { 0 };
                let chunks: &[PendingChunkEntry] = p.chunks.get(from..).unwrap_or_default();
                chunks.iter().map(move |c| (p.pack_id, c))
            })
            .take(len as usize)
    }

    /// The current entries, in wire order, sharing their chunk lists with
    /// the journal.
    pub fn snapshot(&self) -> Vec<Arc<PendingPackEntry>> {
        self.packs.clone()
    }

    /// Serialize to the wire format (`Vec<PendingPackEntry>`), in the order
    /// recorded.
    #[cfg(any(test, feature = "fuzzing"))]
    pub fn to_wire(&self) -> Vec<PendingPackEntry> {
        self.packs
            .iter()
            .map(|e| PendingPackEntry::clone(e))
            .collect()
    }

    /// Deserialize from the wire format. A later entry for a pack replaces
    /// the earlier one in its slot.
    #[cfg(test)]
    pub fn from_wire(entries: Vec<PendingPackEntry>) -> Self {
        let mut journal = Self::default();
        for e in entries {
            journal.record_pack(e.pack_id, e.chunks);
        }
        journal.revision = 0;
        journal
    }
}

/// A pack's chunk count as a position count.
fn chunk_count_u32(chunks: &[PendingChunkEntry]) -> u32 {
    u32::try_from(chunks.len()).expect("a pack holds fewer than 2^32 chunks")
}

/// Wire version of the journal this binary writes ([`encode_pending_journal`]):
/// version 3 lists each confirmed pack's ID, exact length and blob count; the
/// chunk lists are read back from the packs' trailers.
pub const PENDING_JOURNAL_VERSION: u8 = 3;

/// Version 2: each confirmed pack with its chunk list. Written by binaries
/// before version 3, still read (a session interrupted before an upgrade).
/// Version 2 journals list only packs whose upload was confirmed (atomic
/// publish), so recovery can trust them after a size check. Unversioned
/// (legacy) journals were written before that guarantee and are discarded.
pub const PENDING_JOURNAL_V2: u8 = 2;

/// A decoded `pending_index` journal, tagged by wire version.
#[derive(Debug)]
pub enum DecodedJournal {
    /// Bare `Vec<PendingPackEntry>` from binaries before the version marker.
    Legacy,
    V2(Vec<PendingPackEntry>),
    /// Version 3: packs in the order recorded.
    V3(Vec<JournalPack>),
    /// `[v, ...]` with a version this binary does not understand.
    Unknown(u8),
}

/// Serialize journal entries in the version-2 encoding older binaries
/// write, msgpack `[2, [...]]`; kept for tests, the fuzz corpus and
/// cross-version checks.
#[cfg(any(test, feature = "fuzzing"))]
pub fn encode_pending_journal_v2(
    entries: &[PendingPackEntry],
) -> Result<Vec<u8>, rmp_serde::encode::Error> {
    rmp_serde::to_vec(&(PENDING_JOURNAL_V2, entries))
}

/// Serialize a version-3 journal: msgpack `[3, [[pack_id, pack_len, blobs], ...]]`.
///
/// Every v6 binary before version 3 reads the first two bytes `0x92 0x03`
/// as a version it does not know and leaves the journal in place.
pub fn encode_pending_journal(packs: &[JournalPack]) -> Result<Vec<u8>, rmp_serde::encode::Error> {
    rmp_serde::to_vec(&(PENDING_JOURNAL_VERSION, packs))
}

/// Decode a journal written by any version. `Err` means neither the
/// versioned nor the legacy shape matched.
///
/// A versioned journal starts with a msgpack fixarray header followed by a
/// positive-fixint version. A legacy journal is an array of entry arrays, so
/// its second byte is an array header, never a fixint. Only the header is
/// inspected, so a future version with a different body shape is still
/// recognised as versioned.
pub fn decode_pending_journal(bytes: &[u8]) -> Result<DecodedJournal, rmp_serde::decode::Error> {
    if let [0x91..=0x9f, version @ 0x00..=0x7f, ..] = *bytes {
        return match version {
            PENDING_JOURNAL_V2 => {
                let (_, entries): (u8, Vec<PendingPackEntry>) = rmp_serde::from_slice(bytes)?;
                Ok(DecodedJournal::V2(entries))
            }
            PENDING_JOURNAL_VERSION => {
                let (_, packs): (u8, Vec<JournalPack>) = rmp_serde::from_slice(bytes)?;
                Ok(DecodedJournal::V3(packs))
            }
            v => Ok(DecodedJournal::Unknown(v)),
        };
    }
    rmp_serde::from_slice::<Vec<PendingPackEntry>>(bytes).map(|_| DecodedJournal::Legacy)
}

/// Records the index mutations of a write session: the entries it added and
/// the chunks it reused.
///
/// A backup commit re-checks the reused chunks when needed and writes the
/// additions as a backup segment; other writers apply the additions to the
/// repository's `LiveIndex` at save time.
#[derive(Debug, Default)]
pub struct IndexDelta {
    /// New chunk entries added during this session, in the order recorded.
    new_entries: Vec<NewChunkEntry>,
    /// The packs the new entries name, by slot.
    new_packs: Vec<PackId>,
    /// The slot of each pack of `new_packs`.
    pack_slots: HashMap<PackId, u32>,
    /// The chunks this session reused from the index (presence only).
    pub reused: ReusedChunks,
    /// `trailer_len` of every pack the session sealed or recovered, filled
    /// when the delta is taken from the session.
    pub pack_trailers: HashMap<PackId, u32>,
}

/// A new chunk entry recorded during a write session. Its pack is a slot
/// of the delta's `new_packs`, not the 32-byte ID: 48 bytes, not 80.
#[derive(Debug, Clone, Copy)]
struct NewChunkEntry {
    chunk_id: ChunkId,
    stored_size: u32,
    pack: u32,
    pack_offset: u64,
}

impl IndexDelta {
    pub fn new() -> Self {
        Self::default()
    }

    /// A delta that records reuse of `table` by position.
    #[cfg(test)]
    pub(crate) fn with_table(table: Arc<ChunkTable>) -> Self {
        Self {
            reused: ReusedChunks::with_table(table),
            ..Self::default()
        }
    }

    /// A delta whose reuse record indexes `view` (its table and its
    /// additions by position).
    pub(crate) fn for_view(view: &table::IndexView) -> Self {
        Self {
            reused: ReusedChunks::for_view(view),
            ..Self::default()
        }
    }

    /// Returns true if this delta records neither an addition nor a reuse.
    pub fn is_empty(&self) -> bool {
        self.new_entries.is_empty() && self.reused.is_empty()
    }

    /// Reserve room for exactly `additional` more new entries.
    pub(crate) fn reserve_new_entries(&mut self, additional: usize) {
        self.new_entries.reserve_exact(additional);
    }

    /// The capacity of the new entries (for testing).
    #[cfg(test)]
    pub(crate) fn new_entries_capacity(&self) -> usize {
        self.new_entries.capacity()
    }

    /// Record a new chunk entry.
    pub(crate) fn add_new_entry(
        &mut self,
        chunk_id: ChunkId,
        stored_size: u32,
        pack_id: PackId,
        pack_offset: u64,
    ) {
        let pack = match self.new_packs.last() {
            // A confirmed pack's entries are recorded one after another.
            Some(last) if *last == pack_id => (self.new_packs.len() - 1) as u32,
            _ => {
                let next = self.new_packs.len() as u32;
                let slot = *self.pack_slots.entry(pack_id).or_insert(next);
                if slot == next {
                    self.new_packs.push(pack_id);
                }
                slot
            }
        };
        self.new_entries.push(NewChunkEntry {
            chunk_id,
            stored_size,
            pack,
            pack_offset,
        });
    }

    /// The new entries in the order recorded, with their locations.
    pub(crate) fn new_entries(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        self.new_entries
            .iter()
            .map(|e| (e.chunk_id, self.location(e)))
    }

    /// Take the new entries out, in chunk-ID order and one per chunk: the
    /// first location recorded.
    pub(crate) fn take_first_locations(&mut self) -> Vec<(ChunkId, Location)> {
        let mut entries = std::mem::take(&mut self.new_entries);
        // Stable, so a chunk's entries stay in the order recorded and the
        // dedup keeps the first; in place, without a set of every chunk.
        entries.sort_by(|a, b| a.chunk_id.as_bytes().cmp(b.chunk_id.as_bytes()));
        entries.dedup_by(|later, first| later.chunk_id == first.chunk_id);
        let out = entries
            .iter()
            .map(|e| (e.chunk_id, self.location(e)))
            .collect();
        self.new_packs = Vec::new();
        self.pack_slots = HashMap::new();
        out
    }

    // Every slot was pushed by `add_new_entry` with its entry.
    #[allow(clippy::indexing_slicing)]
    fn location(&self, e: &NewChunkEntry) -> Location {
        Location {
            pack_id: self.new_packs[e.pack as usize],
            pack_offset: e.pack_offset,
            stored_size: e.stored_size,
        }
    }

    /// Apply this delta to the repository's index (the path of sessions
    /// that are not a backup commit). A new entry is added only when the
    /// index does not hold the chunk. Reuse is not persisted, so `reused`
    /// is ignored.
    pub(crate) fn apply_to(self, index: &mut LiveIndex) {
        for (pack, trailer_len) in &self.pack_trailers {
            index.set_pack_trailer(*pack, *trailer_len);
        }
        for (id, loc) in self.new_entries() {
            if !index.contains(&id) {
                index.add(id, loc.stored_size, loc.pack_id, loc.pack_offset);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_chunk_id(byte: u8) -> ChunkId {
        ChunkId::from_bytes([byte; 32])
    }

    fn make_pack_id(byte: u8) -> PackId {
        PackId::from_bytes([byte; 32])
    }

    #[test]
    fn pending_journal_round_trip() {
        let mut journal = PendingIndexJournal::new();
        assert!(journal.is_empty());
        assert_eq!(journal.len(), 0);

        let pack1 = make_pack_id(1);
        let pack2 = make_pack_id(2);

        journal.record_pack(
            pack1,
            vec![
                PendingChunkEntry {
                    chunk_id: make_chunk_id(10),
                    stored_size: 100,
                    pack_offset: 0,
                },
                PendingChunkEntry {
                    chunk_id: make_chunk_id(11),
                    stored_size: 200,
                    pack_offset: 100,
                },
            ],
        );
        journal.record_pack(
            pack2,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(20),
                stored_size: 300,
                pack_offset: 0,
            }],
        );

        assert_eq!(journal.len(), 2);
        assert!(!journal.is_empty());

        // Serialize → deserialize round-trip
        let wire = journal.to_wire();
        let serialized = rmp_serde::to_vec(&wire).unwrap();
        let deserialized: Vec<PendingPackEntry> = rmp_serde::from_slice(&serialized).unwrap();
        let restored = PendingIndexJournal::from_wire(deserialized);

        assert_eq!(restored.len(), 2);
        let restored_wire = restored.to_wire();

        // Both packs present, in the order recorded.
        let pack_ids: Vec<PackId> = restored_wire.iter().map(|e| e.pack_id).collect();
        assert_eq!(pack_ids, vec![pack1, pack2]);
    }

    fn chunks_of(ids: &[u8]) -> Vec<PendingChunkEntry> {
        ids.iter()
            .map(|&id| PendingChunkEntry {
                chunk_id: make_chunk_id(id),
                stored_size: u32::from(id),
                pack_offset: u64::from(id) * 10,
            })
            .collect()
    }

    /// The chunk IDs at every position, through `chunk_at`.
    fn positions(journal: &PendingIndexJournal) -> Vec<(PackId, ChunkId)> {
        (0..)
            .map_while(|pos| journal.chunk_at(pos))
            .map(|(pack, c)| (pack, c.chunk_id))
            .collect()
    }

    /// Packs come out in the order recorded, and chunks are numbered
    /// across them in that order: `chunk_at` and `chunks_from` cross pack
    /// boundaries (and skip empty packs); replacing a pack with another
    /// chunk count and removing one renumber the later positions.
    #[test]
    fn pending_journal_keeps_record_order_and_positions() {
        let (p1, p2, p3, p4) = (
            make_pack_id(1),
            make_pack_id(2),
            make_pack_id(3),
            make_pack_id(4),
        );
        let mut journal = PendingIndexJournal::new();
        assert_eq!(journal.push_pack(p3, chunks_of(&[30, 31])), 0);
        assert_eq!(journal.push_pack(p1, chunks_of(&[])), 2);
        assert_eq!(journal.push_pack(p2, chunks_of(&[20, 21, 22])), 2);
        journal.record_pack(p4, chunks_of(&[40]));
        assert_eq!(journal.pack_start(&p4), Some(5));
        let order = |j: &PendingIndexJournal| -> Vec<PackId> {
            j.snapshot().iter().map(|e| e.pack_id).collect()
        };
        assert_eq!(order(&journal), vec![p3, p1, p2, p4]);
        let wire: Vec<PackId> = journal.to_wire().iter().map(|e| e.pack_id).collect();
        assert_eq!(wire, vec![p3, p1, p2, p4]);
        let id = make_chunk_id;
        assert_eq!(
            positions(&journal),
            vec![
                (p3, id(30)),
                (p3, id(31)),
                (p2, id(20)),
                (p2, id(21)),
                (p2, id(22)),
                (p4, id(40)),
            ]
        );
        assert!(journal.chunk_at(6).is_none());
        let run: Vec<(PackId, ChunkId)> = journal
            .chunks_from(1, 4)
            .map(|(p, c)| (p, c.chunk_id))
            .collect();
        assert_eq!(
            run,
            vec![(p3, id(31)), (p2, id(20)), (p2, id(21)), (p2, id(22))]
        );
        assert_eq!(journal.chunks_from(5, 9).count(), 1);
        assert_eq!(journal.chunks_from(6, 1).count(), 0);

        // Replacing with another chunk count renumbers the later packs.
        journal.record_pack(p2, chunks_of(&[23]));
        assert_eq!(order(&journal), vec![p3, p1, p2, p4]);
        assert_eq!(
            positions(&journal),
            vec![(p3, id(30)), (p3, id(31)), (p2, id(23)), (p4, id(40))]
        );
        // So does a removal.
        journal.remove_pack(&p3);
        assert_eq!(order(&journal), vec![p1, p2, p4]);
        assert_eq!(positions(&journal), vec![(p2, id(23)), (p4, id(40))]);
        assert_eq!(journal.pack_start(&p4), Some(1));
        assert_eq!(journal.pack_start(&p3), None);

        // A pack listed twice on the wire is kept once, in its first slot,
        // with its later list.
        let mut wire = journal.to_wire();
        wire.push(PendingPackEntry {
            pack_id: p1,
            chunks: chunks_of(&[10]),
        });
        let back = PendingIndexJournal::from_wire(wire);
        assert_eq!(back.len(), 3);
        assert_eq!(order(&back), vec![p1, p2, p4]);
        assert_eq!(
            positions(&back),
            vec![(p1, id(10)), (p2, id(23)), (p4, id(40))]
        );
    }

    fn sample_entries() -> Vec<PendingPackEntry> {
        vec![PendingPackEntry {
            pack_id: make_pack_id(1),
            chunks: vec![PendingChunkEntry {
                chunk_id: make_chunk_id(10),
                stored_size: 100,
                pack_offset: 13,
            }],
        }]
    }

    #[test]
    fn pending_journal_v2_round_trip() {
        let bytes = encode_pending_journal_v2(&sample_entries()).unwrap();
        // msgpack: fixarray(2), positive fixint 2, ...
        assert_eq!(&bytes[..2], &[0x92, 0x02]);
        match decode_pending_journal(&bytes).unwrap() {
            DecodedJournal::V2(entries) => {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].pack_id, make_pack_id(1));
            }
            other => panic!("expected V2, got {other:?}"),
        }
    }

    #[test]
    fn pending_journal_legacy_decodes_as_legacy() {
        // 16 entries switch to the array16 header (0xdc).
        for n in [0, 1, 2, 3, 16] {
            let entries: Vec<PendingPackEntry> = (0..n)
                .map(|i| PendingPackEntry {
                    pack_id: make_pack_id(i),
                    chunks: Vec::new(),
                })
                .collect();
            let bytes = rmp_serde::to_vec(&entries).unwrap();
            match decode_pending_journal(&bytes).unwrap() {
                DecodedJournal::Legacy => {}
                other => panic!("expected Legacy for {n} entries, got {other:?}"),
            }
        }
    }

    #[test]
    fn pending_journal_unknown_version_is_not_decoded() {
        let bytes = rmp_serde::to_vec(&(4u8, sample_entries())).unwrap();
        assert!(matches!(
            decode_pending_journal(&bytes).unwrap(),
            DecodedJournal::Unknown(4)
        ));
        // A future body shape is still recognised as versioned.
        let bytes = rmp_serde::to_vec(&(7u8, "something else", 42u32)).unwrap();
        assert!(matches!(
            decode_pending_journal(&bytes).unwrap(),
            DecodedJournal::Unknown(7)
        ));
    }

    #[test]
    fn pending_journal_v2_rejected_by_legacy_reader() {
        // What a pre-v2 binary does with a v2 journal: a decode error, which
        // it handles as a corrupt journal (deleted, chunks re-uploaded).
        let bytes = encode_pending_journal_v2(&sample_entries()).unwrap();
        assert!(rmp_serde::from_slice::<Vec<PendingPackEntry>>(&bytes).is_err());
    }

    #[test]
    fn pending_journal_garbage_is_error() {
        assert!(decode_pending_journal(b"\xc1garbage").is_err());
    }

    /// Format pin of the version-3 journal. The first two bytes, fixarray(2)
    /// and positive fixint 3, are what every v6 reader since journal
    /// versioning (adc41036) refuses by version.
    #[test]
    fn pending_journal_v3_bytes_are_pinned() {
        let pack = JournalPack {
            pack_id: PackId::from_bytes([0x11; 32]),
            pack_len: 1000,
            blobs: 7,
        };
        let bytes = encode_pending_journal(&[pack]).unwrap();
        let mut expected = vec![0x92, 0x03, 0x91, 0x93, 0xc4, 0x20];
        expected.extend_from_slice(&[0x11; 32]);
        expected.extend_from_slice(&[0xcd, 0x03, 0xe8, 0x07]);
        assert_eq!(bytes, expected);
        match decode_pending_journal(&bytes).unwrap() {
            DecodedJournal::V3(packs) => assert_eq!(packs, vec![pack]),
            other => panic!("expected V3, got {other:?}"),
        }
    }

    #[test]
    fn pending_journal_v3_round_trip() {
        let lens = [0, 1 << 16, (1 << 32) + 5, u64::MAX];
        let blobs = [1, u32::MAX];
        for n in [0usize, 1, 16, 70_000] {
            let packs: Vec<JournalPack> = (0..n)
                .map(|i| {
                    let mut id = [0u8; 32];
                    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
                    JournalPack {
                        pack_id: PackId::from_bytes(id),
                        pack_len: lens[i % lens.len()],
                        blobs: blobs[i % blobs.len()],
                    }
                })
                .collect();
            let bytes = encode_pending_journal(&packs).unwrap();
            match decode_pending_journal(&bytes).unwrap() {
                DecodedJournal::V3(back) => assert_eq!(back, packs, "{n}"),
                other => panic!("{n}: expected V3, got {other:?}"),
            }
        }
    }

    #[test]
    fn pending_journal_v3_is_strict() {
        let id = [0x22u8; 32];
        let bin = |len: usize| serde_bytes_of(&vec![0x22u8; len]);
        let cases: Vec<(&str, Vec<u8>)> = vec![
            (
                "pack id as an integer array",
                rmp_serde::to_vec(&(3u8, vec![(id, 10u64, 1u32)])).unwrap(),
            ),
            ("31-byte id", journal_of(&[bin(31), uint(10), uint(1)])),
            ("33-byte id", journal_of(&[bin(33), uint(10), uint(1)])),
            ("2 fields", journal_of(&[bin(32), uint(10)])),
            (
                "4 fields",
                journal_of(&[bin(32), uint(10), uint(1), uint(1)]),
            ),
            (
                "negative length",
                journal_of(&[bin(32), vec![0xff], uint(1)]),
            ),
            (
                "string count",
                journal_of(&[bin(32), uint(10), vec![0xa1, b'x']]),
            ),
            (
                "v2 body under version 3",
                rmp_serde::to_vec(&(3u8, sample_entries())).unwrap(),
            ),
        ];
        for (what, bytes) in cases {
            assert!(decode_pending_journal(&bytes).is_err(), "{what}");
        }
        // The helpers build a valid journal from valid fields.
        assert!(matches!(
            decode_pending_journal(&journal_of(&[bin(32), uint(10), uint(1)])).unwrap(),
            DecodedJournal::V3(_)
        ));
    }

    /// msgpack bin8 of `bytes`.
    fn serde_bytes_of(bytes: &[u8]) -> Vec<u8> {
        let mut out = vec![0xc4, bytes.len() as u8];
        out.extend_from_slice(bytes);
        out
    }

    /// msgpack positive fixint.
    fn uint(v: u8) -> Vec<u8> {
        assert!(v < 0x80);
        vec![v]
    }

    /// `[3, [[fields...]]]` with the fields' encodings as given.
    fn journal_of(fields: &[Vec<u8>]) -> Vec<u8> {
        let mut out = vec![0x92, 0x03, 0x91, 0x90 | fields.len() as u8];
        for f in fields {
            out.extend_from_slice(f);
        }
        out
    }

    #[test]
    fn pending_journal_dedup_on_reinsert() {
        let mut journal = PendingIndexJournal::new();
        let pack = make_pack_id(1);

        journal.record_pack(
            pack,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(10),
                stored_size: 100,
                pack_offset: 0,
            }],
        );
        assert_eq!(journal.len(), 1);

        // Re-insert same pack_id — should replace, not duplicate
        journal.record_pack(
            pack,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(10),
                stored_size: 100,
                pack_offset: 0,
            }],
        );
        assert_eq!(journal.len(), 1);

        let wire = journal.to_wire();
        assert_eq!(wire.len(), 1);
    }

    // --- IndexDelta reuse stage tests ---

    #[test]
    fn index_delta_stage_keeps_reuse_recorded_before_the_stage() {
        // A key reused before the stage, then again in it, is still
        // recorded after the stage is dropped.
        let mut delta = IndexDelta::new();
        let chunk = make_chunk_id(1);
        delta.reused.insert_key(&chunk);

        delta.reused.checkpoint();
        delta.reused.insert_key(&chunk);
        delta.reused.rollback();
        assert!(delta.reused.contains(&chunk));
        assert!(!delta.reused.is_armed());
    }

    #[test]
    fn index_delta_stage_removes_key_first_reused_in_it() {
        let mut delta = IndexDelta::new();
        let chunk = make_chunk_id(1);

        delta.reused.checkpoint();
        delta.reused.insert_key(&chunk);
        delta.reused.insert_key(&chunk);
        assert!(delta.reused.contains(&chunk));

        delta.reused.rollback();
        assert!(!delta.reused.contains(&chunk));
        assert!(delta.is_empty());
    }

    /// DELTA-1: additions only, reuse only and both are non-empty; a delta
    /// whose only reuse was dropped with its stage is empty.
    #[test]
    fn index_delta_is_empty_matrix() {
        let id = make_chunk_id(1);
        let mut additions = IndexDelta::new();
        additions.add_new_entry(id, 1, make_pack_id(1), 0);
        assert!(!additions.is_empty());

        let mut reuse = IndexDelta::new();
        reuse.reused.insert_key(&id);
        assert!(!reuse.is_empty());

        let mut both = IndexDelta::new();
        both.add_new_entry(id, 1, make_pack_id(1), 0);
        both.reused.insert_key(&make_chunk_id(2));
        assert!(!both.is_empty());

        let mut rolled = IndexDelta::new();
        rolled.reused.checkpoint();
        rolled.reused.insert_key(&id);
        rolled.reused.rollback();
        assert!(rolled.is_empty());
    }

    /// A new entry names its pack by slot: 48 bytes. The entries come back
    /// with their packs in the order recorded, also when packs interleave;
    /// taken out they are in chunk-ID order, each at its first location.
    #[test]
    fn new_entries_keep_their_packs_by_slot() {
        assert_eq!(std::mem::size_of::<NewChunkEntry>(), 48);
        let mut delta = IndexDelta::new();
        let recorded = [(3, 1, 0), (1, 1, 10), (2, 2, 0), (3, 2, 20), (4, 1, 30)];
        for (id, pack, offset) in recorded {
            delta.add_new_entry(make_chunk_id(id), 7, make_pack_id(pack), offset);
        }
        let back: Vec<(ChunkId, PackId, u64)> = delta
            .new_entries()
            .map(|(id, loc)| (id, loc.pack_id, loc.pack_offset))
            .collect();
        let expected: Vec<(ChunkId, PackId, u64)> = recorded
            .iter()
            .map(|&(id, pack, offset)| (make_chunk_id(id), make_pack_id(pack), offset))
            .collect();
        assert_eq!(back, expected);
        let firsts: Vec<(ChunkId, PackId, u64)> = delta
            .take_first_locations()
            .into_iter()
            .map(|(id, loc)| (id, loc.pack_id, loc.pack_offset))
            .collect();
        let pick = |i: usize| expected[i];
        assert_eq!(firsts, vec![pick(1), pick(2), pick(0), pick(4)]);
        assert!(delta.is_empty());
        delta.add_new_entry(make_chunk_id(5), 7, make_pack_id(2), 40);
        assert_eq!(
            delta
                .new_entries()
                .map(|(_, loc)| loc.pack_id)
                .collect::<Vec<_>>(),
            vec![make_pack_id(2)]
        );
    }

    // --- PendingIndexJournal::remove_pack tests ---

    #[test]
    fn pending_journal_remove_pack() {
        let mut journal = PendingIndexJournal::new();
        let pack1 = make_pack_id(1);
        let pack2 = make_pack_id(2);
        let pack3 = make_pack_id(3);

        journal.record_pack(
            pack1,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(10),
                stored_size: 100,
                pack_offset: 0,
            }],
        );
        journal.record_pack(
            pack2,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(20),
                stored_size: 200,
                pack_offset: 0,
            }],
        );
        journal.record_pack(
            pack3,
            vec![PendingChunkEntry {
                chunk_id: make_chunk_id(30),
                stored_size: 300,
                pack_offset: 0,
            }],
        );
        assert_eq!(journal.len(), 3);

        // Remove the middle pack
        journal.remove_pack(&pack2);
        assert_eq!(journal.len(), 2);

        // Verify remaining packs
        let wire = journal.to_wire();
        let pack_ids: Vec<PackId> = wire.iter().map(|e| e.pack_id).collect();
        assert!(pack_ids.contains(&pack1));
        assert!(!pack_ids.contains(&pack2));
        assert!(pack_ids.contains(&pack3));

        // Remove non-existent pack — no-op
        journal.remove_pack(&make_pack_id(99));
        assert_eq!(journal.len(), 2);
    }

    // --- ChunkIndex mutation method tests ---

    #[test]
    fn chunk_index_remove_single() {
        let mut index = ChunkIndex::new();
        let c1 = make_chunk_id(1);
        let c2 = make_chunk_id(2);
        let pack = make_pack_id(10);
        index.add(c1, 100, pack, 0);
        index.add(c2, 200, pack, 100);
        assert_eq!(index.len(), 2);

        let removed = index.remove(&c1);
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().stored_size, 100);
        assert_eq!(index.len(), 1);
        assert!(!index.contains(&c1));
        assert!(index.contains(&c2));

        // Remove non-existent — returns None
        assert!(index.remove(&make_chunk_id(99)).is_none());
    }

    #[test]
    fn chunk_index_remove_by_pack() {
        let mut index = ChunkIndex::new();
        let pack_a = make_pack_id(1);
        let pack_b = make_pack_id(2);
        index.add(make_chunk_id(10), 100, pack_a, 0);
        index.add(make_chunk_id(11), 100, pack_a, 100);
        index.add(make_chunk_id(20), 200, pack_b, 0);
        assert_eq!(index.len(), 3);

        let removed = index.remove_by_pack(&pack_a);
        assert_eq!(removed, 2);
        assert_eq!(index.len(), 1);
        assert!(index.contains(&make_chunk_id(20)));

        // Remove pack with no entries — returns 0
        assert_eq!(index.remove_by_pack(&make_pack_id(99)), 0);
    }

    /// A new entry the index already holds leaves the existing one as it is,
    /// and reuse is not applied at all.
    #[test]
    fn apply_to_adds_each_new_chunk_once_and_ignores_reuse() {
        let mut index = LiveIndex::empty();
        let c1 = make_chunk_id(1);
        let c2 = make_chunk_id(2);
        let c3 = make_chunk_id(3);
        let pack = make_pack_id(10);
        index.add(c1, 100, pack, 0);

        let mut delta = IndexDelta::new();
        delta.add_new_entry(c2, 200, pack, 100);
        delta.add_new_entry(c1, 300, make_pack_id(11), 7);
        delta.add_new_entry(c2, 400, make_pack_id(12), 9);
        delta.reused.insert_key(&c1);
        delta.reused.insert_key(&c3);

        delta.apply_to(&mut index);
        assert_eq!(index.len(), 2);
        let e1 = index.get(&c1).unwrap();
        assert_eq!((e1.stored_size, e1.pack_id, e1.pack_offset), (100, pack, 0));
        let e2 = index.get(&c2).unwrap();
        assert_eq!(
            (e2.stored_size, e2.pack_id, e2.pack_offset),
            (200, pack, 100)
        );
        assert!(!index.contains(&c3));
    }
}
