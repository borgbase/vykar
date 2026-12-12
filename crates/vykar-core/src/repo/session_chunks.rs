//! A write session's per-chunk state beyond its journal.

use vykar_types::chunk_id::ChunkId;
use vykar_types::pack_id::PackId;

use hashbrown::HashTable;

use crate::index::hasher::ChunkIdHashMap;
#[cfg(test)]
use crate::index::segment_v2::Location;
use crate::index::table::chunk_id_to_u64;
use crate::index::{IndexDelta, PendingChunkEntry, PendingIndexJournal, PendingPackEntry};

use super::pack::PackedChunkEntry;

/// Bit set on the position of a recovered chunk not yet promoted.
const RECOVERED: u32 = 1 << 31;

/// Per-chunk state of a write session beyond its journal: which chunks it
/// stored or promoted (dedup hits), which it recovered, and the order its new
/// entries were recorded in. Locations live in the journal; this holds
/// positions into it.
#[derive(Debug, Default)]
pub(crate) struct SessionChunks {
    /// The new entries in the order recorded, as runs (first position, length)
    /// of journal positions. A confirmed pack is one run; a promotion is a
    /// run of 1; adjacent runs merge.
    order: Vec<(u32, u32)>,
    /// One journal position per chunk ID: of a confirmed or promoted chunk,
    /// or, with `RECOVERED` set, of a recovered one not yet promoted. Hashed
    /// by the ID the position names, so 4 bytes and a control byte a chunk.
    by_id: HashTable<u32>,
    /// Chunks of closed packs whose upload is not confirmed (they have no
    /// pack ID yet) -> stored size. Bounded by the packs in flight; a
    /// failed upload's chunks stay (the session is failed).
    unconfirmed: ChunkIdHashMap<u32>,
    /// Positions in `by_id` with `RECOVERED` set.
    recovered_left: usize,
    /// Set by `take_new_entries`: later confirmed packs are journaled only.
    released: bool,
}

/// The table hash of a chunk ID, as `ChunkIdHasher` hashes it.
fn hash(id: &ChunkId) -> u64 {
    chunk_id_to_u64(id)
}

/// The chunk at a table value's position.
fn chunk_at(journal: &PendingIndexJournal, v: u32) -> Option<&PendingChunkEntry> {
    journal.chunk_at(v & !RECOVERED).map(|(_, c)| c)
}

/// The chunk ID a table value names.
fn id_at(journal: &PendingIndexJournal, v: u32) -> ChunkId {
    chunk_at(journal, v)
        .expect("a session position names a journal chunk")
        .chunk_id
}

/// Whether table value `v` names `id`.
fn names(journal: &PendingIndexJournal, v: u32, id: &ChunkId) -> bool {
    chunk_at(journal, v).is_some_and(|c| c.chunk_id == *id)
}

/// Positions must leave the `RECOVERED` bit free.
fn check_positions(journal: &PendingIndexJournal) {
    assert!(
        journal.chunk_count() < RECOVERED,
        "a write session records fewer than 2^31 chunks"
    );
}

impl SessionChunks {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record `len` new entries from journal position `pos` on.
    fn push_run(&mut self, pos: u32, len: u32) {
        if len == 0 {
            return;
        }
        if let Some((start, run)) = self.order.last_mut()
            && *start + *run == pos
        {
            *run += len;
            return;
        }
        self.order.push((pos, len));
    }

    /// A closed pack's chunks are dedup hits from now on (their pack ID is
    /// not known yet).
    pub(crate) fn record_closed(&mut self, entries: &[PackedChunkEntry]) {
        for e in entries {
            self.unconfirmed.insert(e.chunk_id, e.stored_size);
        }
    }

    /// A confirmed upload: append the pack to `journal` and, unless
    /// released, record its chunks as new entries.
    pub(crate) fn record_confirmed(
        &mut self,
        journal: &mut PendingIndexJournal,
        pack_id: PackId,
        entries: &[PackedChunkEntry],
    ) {
        let start = journal.push_pack(pack_id, pending_chunks(entries));
        check_positions(journal);
        if self.released {
            return;
        }
        let hasher = |&v: &u32| hash(&id_at(journal, v));
        for (i, e) in entries.iter().enumerate() {
            let id = &e.chunk_id;
            let pos = start + run_len(i);
            self.unconfirmed.remove(id);
            match self
                .by_id
                .entry(hash(id), |&v| names(journal, v, id), hasher)
            {
                hashbrown::hash_table::Entry::Occupied(mut e) => {
                    if *e.get() & RECOVERED != 0 {
                        self.recovered_left -= 1;
                    }
                    *e.get_mut() = pos;
                }
                hashbrown::hash_table::Entry::Vacant(e) => {
                    e.insert(pos);
                }
            }
        }
        self.push_run(start, run_len(entries.len()));
    }

    /// A pack adopted from an interrupted session's journal: seed `journal`
    /// with it (a pack already there keeps its first list) and make its
    /// chunks that `indexed` does not hold recoverable, at the positions of
    /// the pack in the journal (a chunk recovered before from another pack,
    /// or from an earlier listing of this one, moves here: the later listing
    /// wins). Returns how many chunks of `entry` `indexed` does not hold,
    /// also for a pack already seeded.
    pub(crate) fn record_recovered(
        &mut self,
        journal: &mut PendingIndexJournal,
        entry: PendingPackEntry,
        indexed: impl Fn(&ChunkId) -> bool,
    ) -> usize {
        let fresh: Vec<(u32, ChunkId)> = entry
            .chunks
            .iter()
            .enumerate()
            .filter(|(_, c)| !indexed(&c.chunk_id))
            .map(|(i, c)| (run_len(i), c.chunk_id))
            .collect();
        let start = match journal.pack_start(&entry.pack_id) {
            Some(start) => start,
            None => journal.push_pack(entry.pack_id, entry.chunks),
        };
        check_positions(journal);
        let hasher = |&v: &u32| hash(&id_at(journal, v));
        for &(i, id) in &fresh {
            let pos = start + i;
            // The journal keeps a pack's first list; a later listing of the
            // same pack lists the same chunks.
            if !names(journal, pos, &id) {
                continue;
            }
            match self
                .by_id
                .entry(hash(&id), |&v| names(journal, v, &id), hasher)
            {
                // A stored or promoted chunk stays the session's own.
                hashbrown::hash_table::Entry::Occupied(mut e) => {
                    if *e.get() & RECOVERED != 0 {
                        *e.get_mut() = pos | RECOVERED;
                    }
                }
                hashbrown::hash_table::Entry::Vacant(e) => {
                    e.insert(pos | RECOVERED);
                    self.recovered_left += 1;
                }
            }
        }
        fresh.len()
    }

    /// Stored size of a chunk this session stored (closed or confirmed) or
    /// promoted.
    pub(crate) fn session_new(&self, journal: &PendingIndexJournal, id: &ChunkId) -> Option<u32> {
        if let Some(&stored_size) = self.unconfirmed.get(id) {
            return Some(stored_size);
        }
        let &v = self.by_id.find(hash(id), |&v| names(journal, v, id))?;
        if v & RECOVERED != 0 {
            return None;
        }
        chunk_at(journal, v).map(|c| c.stored_size)
    }

    /// Promote a recovered chunk: it becomes a new entry (recorded in order)
    /// and a session chunk. Its stored size; `None` if not recovered.
    pub(crate) fn promote_recovered(
        &mut self,
        journal: &PendingIndexJournal,
        id: &ChunkId,
    ) -> Option<u32> {
        if self.recovered_left == 0 {
            return None;
        }
        let v = self.by_id.find_mut(hash(id), |&v| names(journal, v, id))?;
        if *v & RECOVERED == 0 {
            return None;
        }
        *v &= !RECOVERED;
        let pos = *v;
        self.recovered_left -= 1;
        let stored_size = chunk_at(journal, pos)?.stored_size;
        if !self.released {
            self.push_run(pos, 1);
        }
        Some(stored_size)
    }

    /// Every chunk [`Self::session_new`] answers for (`check_saved_chunks`).
    pub(crate) fn stored_ids<'a>(
        &'a self,
        journal: &'a PendingIndexJournal,
    ) -> impl Iterator<Item = ChunkId> + 'a {
        let confirmed = self
            .by_id
            .iter()
            .filter(|&&v| v & RECOVERED == 0)
            .map(|&v| id_at(journal, v));
        self.unconfirmed.keys().copied().chain(confirmed)
    }

    /// The new entries' chunk IDs in the order recorded (`check_saved_chunks`).
    pub(crate) fn new_entry_ids<'a>(
        &'a self,
        journal: &'a PendingIndexJournal,
    ) -> impl Iterator<Item = ChunkId> + 'a {
        self.ordered(journal).map(|(_, c)| c.chunk_id)
    }

    /// The new entries in the order recorded, with their packs.
    fn ordered<'a>(
        &'a self,
        journal: &'a PendingIndexJournal,
    ) -> impl Iterator<Item = (PackId, &'a PendingChunkEntry)> + 'a {
        self.order
            .iter()
            .flat_map(move |&(pos, len)| journal.chunks_from(pos, len))
    }

    /// Free the lookup state, then append the new entries in the order
    /// recorded to `delta` (capacity reserved exactly). Later
    /// `record_confirmed` calls only journal.
    pub(crate) fn take_new_entries(
        &mut self,
        journal: &PendingIndexJournal,
        delta: Option<&mut IndexDelta>,
    ) {
        self.by_id = HashTable::new();
        self.unconfirmed = Default::default();
        self.recovered_left = 0;
        self.released = true;
        let order = std::mem::take(&mut self.order);
        let Some(delta) = delta else {
            return;
        };
        delta.reserve_new_entries(order.iter().map(|&(_, len)| len as usize).sum());
        for &(pos, len) in &order {
            for (pack_id, c) in journal.chunks_from(pos, len) {
                delta.add_new_entry(c.chunk_id, c.stored_size, pack_id, c.pack_offset);
            }
        }
    }

    /// The new entries in the order recorded, with their locations.
    #[cfg(test)]
    pub(crate) fn new_entries<'a>(
        &'a self,
        journal: &'a PendingIndexJournal,
    ) -> impl Iterator<Item = (ChunkId, Location)> + 'a {
        self.ordered(journal)
            .map(|(pack_id, c)| (c.chunk_id, location(pack_id, c)))
    }

    /// Where a recovered, not yet promoted chunk is.
    #[cfg(test)]
    pub(crate) fn recovered_location(
        &self,
        journal: &PendingIndexJournal,
        id: &ChunkId,
    ) -> Option<Location> {
        let &v = self.by_id.find(hash(id), |&v| names(journal, v, id))?;
        if v & RECOVERED == 0 {
            return None;
        }
        journal
            .chunk_at(v & !RECOVERED)
            .map(|(pack_id, c)| location(pack_id, c))
    }

    /// Whether a recovered chunk is not yet promoted.
    #[cfg(test)]
    pub(crate) fn has_recovered(&self) -> bool {
        self.recovered_left > 0
    }
}

/// A closed pack's entries as journal entries.
fn pending_chunks(entries: &[PackedChunkEntry]) -> Vec<PendingChunkEntry> {
    entries
        .iter()
        .map(|e| PendingChunkEntry {
            chunk_id: e.chunk_id,
            stored_size: e.stored_size,
            pack_offset: e.pack_offset,
        })
        .collect()
}

/// A count of chunks as a run of positions; the journal holds fewer than
/// 2^32 chunks (`PendingIndexJournal::push_pack`).
fn run_len(n: usize) -> u32 {
    u32::try_from(n).expect("a pack holds fewer than 2^32 chunks")
}

#[cfg(test)]
fn location(pack_id: PackId, c: &PendingChunkEntry) -> Location {
    Location {
        pack_id,
        pack_offset: c.pack_offset,
        stored_size: c.stored_size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(b: u8) -> ChunkId {
        ChunkId::from_bytes([b; 32])
    }

    fn pack(b: u8) -> PackId {
        PackId::from_bytes([b; 32])
    }

    /// A pack's entries: chunk `b` has stored size `b` and offset `10 * b`.
    fn entries(ids: &[u8]) -> Vec<PackedChunkEntry> {
        ids.iter()
            .map(|&b| PackedChunkEntry {
                chunk_id: id(b),
                stored_size: u32::from(b),
                pack_offset: u64::from(b) * 10,
            })
            .collect()
    }

    fn listing(p: u8, ids: &[u8]) -> PendingPackEntry {
        PendingPackEntry {
            pack_id: pack(p),
            chunks: pending_chunks(&entries(ids)),
        }
    }

    /// Confirmed packs out of close order and promotions in between: the
    /// new entries come out exactly in the order recorded, also through the
    /// delta (with exactly the capacity they need), and adjacent positions
    /// form one run.
    #[test]
    fn new_entries_follow_the_order_recorded() {
        let mut journal = PendingIndexJournal::new();
        let mut chunks = SessionChunks::new();
        assert_eq!(
            chunks.record_recovered(&mut journal, listing(9, &[91, 92, 93]), |_| false),
            3
        );
        chunks.record_closed(&entries(&[1, 2]));
        chunks.record_closed(&entries(&[3]));
        assert_eq!(chunks.session_new(&journal, &id(1)), Some(1));
        chunks.record_confirmed(&mut journal, pack(2), &entries(&[3]));
        assert_eq!(chunks.promote_recovered(&journal, &id(92)), Some(92));
        assert_eq!(chunks.promote_recovered(&journal, &id(93)), Some(93));
        chunks.record_confirmed(&mut journal, pack(1), &entries(&[1, 2]));
        assert_eq!(chunks.promote_recovered(&journal, &id(91)), Some(91));
        assert_eq!(chunks.promote_recovered(&journal, &id(92)), None);
        assert_eq!(chunks.promote_recovered(&journal, &id(1)), None);
        assert_eq!(chunks.session_new(&journal, &id(92)), Some(92));
        assert!(chunks.session_new(&journal, &id(91)).is_some());

        let expected = vec![
            (id(3), pack(2), 30),
            (id(92), pack(9), 920),
            (id(93), pack(9), 930),
            (id(1), pack(1), 10),
            (id(2), pack(1), 20),
            (id(91), pack(9), 910),
        ];
        // 92 and 93 are adjacent in the journal: one run.
        assert_eq!(chunks.order, vec![(3, 1), (1, 2), (4, 2), (0, 1)]);
        let seen: Vec<(ChunkId, PackId, u64)> = chunks
            .new_entries(&journal)
            .map(|(c, loc)| (c, loc.pack_id, loc.pack_offset))
            .collect();
        assert_eq!(seen, expected);
        let ids: Vec<ChunkId> = chunks.new_entry_ids(&journal).collect();
        assert_eq!(ids, expected.iter().map(|e| e.0).collect::<Vec<_>>());

        let mut delta = IndexDelta::new();
        chunks.take_new_entries(&journal, Some(&mut delta));
        let taken: Vec<(ChunkId, PackId, u64)> = delta
            .new_entries()
            .map(|(c, loc)| (c, loc.pack_id, loc.pack_offset))
            .collect();
        assert_eq!(taken, expected);
        assert_eq!(delta.new_entries_capacity(), expected.len());
        assert!(chunks.session_new(&journal, &id(1)).is_none());
    }

    /// The same pack recovered twice is seeded once and counted twice; a
    /// chunk in two recovered packs is found at the later one; an indexed
    /// chunk is not recoverable.
    #[test]
    fn recovered_duplicates() {
        let mut journal = PendingIndexJournal::new();
        let mut chunks = SessionChunks::new();
        let indexed = |c: &ChunkId| *c == id(3);
        assert_eq!(
            chunks.record_recovered(&mut journal, listing(1, &[1, 2, 3]), indexed),
            2
        );
        assert_eq!(
            chunks.record_recovered(&mut journal, listing(2, &[2, 4]), indexed),
            2
        );
        assert_eq!(
            chunks.record_recovered(&mut journal, listing(1, &[1, 2, 3]), indexed),
            2
        );
        assert_eq!(journal.len(), 2);
        let at = |c: u8| {
            chunks
                .recovered_location(&journal, &id(c))
                .map(|l| l.pack_id)
        };
        assert_eq!(at(1), Some(pack(1)));
        // Listed by pack 1, then pack 2, then pack 1 again: the later wins.
        assert_eq!(at(2), Some(pack(1)));
        assert_eq!(at(4), Some(pack(2)));
        assert_eq!(at(3), None, "an indexed chunk is not recovered");
        assert_eq!(chunks.promote_recovered(&journal, &id(3)), None);

        let mut journal = PendingIndexJournal::new();
        let mut chunks = SessionChunks::new();
        chunks.record_recovered(&mut journal, listing(1, &[1, 2]), |_| false);
        chunks.record_recovered(&mut journal, listing(2, &[2]), |_| false);
        assert_eq!(
            chunks
                .recovered_location(&journal, &id(2))
                .map(|l| l.pack_id),
            Some(pack(2))
        );
        assert_eq!(chunks.promote_recovered(&journal, &id(2)), Some(2));
        let mut delta = IndexDelta::new();
        chunks.take_new_entries(&journal, Some(&mut delta));
        let taken: Vec<PackId> = delta.new_entries().map(|(_, l)| l.pack_id).collect();
        assert_eq!(taken, vec![pack(2)]);
        assert!(!chunks.has_recovered());
    }

    /// Lookups resolve through the journal across many rehashes, misses stay
    /// misses, and the table costs about 5 bytes a chunk.
    #[test]
    fn lookups_survive_rehash() {
        let id_of = |n: u32| {
            let mut b = [0u8; 32];
            b[..4].copy_from_slice(&n.to_le_bytes());
            b[8..12].copy_from_slice(&n.wrapping_mul(0x9E37_79B9).to_le_bytes());
            ChunkId::from_bytes(b)
        };
        let size_of = |n: u32| n % 1000 + 1;
        let (packs, per_pack) = (50u32, 4000u32);
        let mut journal = PendingIndexJournal::new();
        let mut chunks = SessionChunks::new();
        for p in 0..packs {
            let entries: Vec<PackedChunkEntry> = (0..per_pack)
                .map(|i| {
                    let n = p * per_pack + i;
                    PackedChunkEntry {
                        chunk_id: id_of(n),
                        stored_size: size_of(n),
                        pack_offset: u64::from(i) * 100,
                    }
                })
                .collect();
            chunks.record_closed(&entries);
            let mut b = [0u8; 32];
            b[..4].copy_from_slice(&p.to_le_bytes());
            chunks.record_confirmed(&mut journal, PackId::from_bytes(b), &entries);
        }
        let len = (packs * per_pack) as usize;
        assert!(chunks.unconfirmed.is_empty());
        assert_eq!(chunks.by_id.len(), len);
        for n in 0..packs * per_pack {
            assert_eq!(chunks.session_new(&journal, &id_of(n)), Some(size_of(n)));
        }
        for n in packs * per_pack..packs * per_pack + 1000 {
            assert_eq!(chunks.session_new(&journal, &id_of(n)), None);
        }
        assert!(
            chunks.by_id.allocation_size() <= 12 * len,
            "{} bytes for {len} chunks",
            chunks.by_id.allocation_size()
        );
    }

    /// After the take, a confirmed pack is journaled but no new entry, and
    /// nothing is a session chunk any more.
    #[test]
    fn confirmed_after_take_is_journaled_only() {
        let mut journal = PendingIndexJournal::new();
        let mut chunks = SessionChunks::new();
        chunks.record_closed(&entries(&[1]));
        chunks.record_confirmed(&mut journal, pack(1), &entries(&[1]));
        chunks.record_closed(&entries(&[2]));
        let mut delta = IndexDelta::new();
        chunks.take_new_entries(&journal, Some(&mut delta));
        assert_eq!(delta.new_entries().count(), 1);

        chunks.record_confirmed(&mut journal, pack(2), &entries(&[2]));
        assert_eq!(journal.len(), 2);
        assert_eq!(chunks.new_entry_ids(&journal).count(), 0);
        assert_eq!(chunks.stored_ids(&journal).count(), 0);
        assert_eq!(chunks.session_new(&journal, &id(2)), None);
        assert_eq!(chunks.session_new(&journal, &id(1)), None);
        let mut again = IndexDelta::new();
        chunks.take_new_entries(&journal, Some(&mut again));
        assert!(again.is_empty());
    }
}
