//! The table a loaded file-cache section lives in: one fixed 92-byte record
//! per entry, sorted by path hash, with a small directory over the top key
//! bits. A hashbrown map of the same entries costs 97 bytes per bucket at a
//! load factor between 7/16 and 7/8 (111-222 bytes per entry); this table
//! costs 92 bytes plus 0.5-1 byte of directory per entry.
//!
//! A record holds a single chunk reference inline. Chunk lists that do not
//! fit (two or more refs, or one ref whose size collides with a sentinel)
//! live in a side list, addressed by index from the record.

use std::sync::{Arc, LazyLock};

use vykar_types::chunk_id::ChunkId;

use super::entry::{CachedChunkRef, CachedChunks, FileCacheEntry, PathHash};

/// `chunk_size` of a record without chunks (an empty file).
const CHUNKS_NONE: u32 = u32::MAX;
/// The chunk list every `CHUNKS_NONE` lookup returns, shared so a lookup of
/// an empty file does not allocate.
static NO_CHUNKS: LazyLock<Arc<Vec<CachedChunkRef>>> = LazyLock::new(|| Arc::new(Vec::new()));
/// `chunk_size` of a record whose refs are in the side list, at the index
/// stored in `chunk_id[0..4]`.
const CHUNKS_SIDE: u32 = u32::MAX - 1;

/// Largest section a dense table holds. Positions and side indices are
/// `u32`, and the side list holds at most `2 * len` lists between two
/// compactions (one push per entry at decode, at most one more per
/// `set`, which the walk calls once per re-read file).
pub(super) const MAX_DENSE_ENTRIES: usize = i32::MAX as usize;

/// One entry, in memory only: the key, the five metadata fields
/// (native-endian) and either one inline chunk ref or a sentinel.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub(super) struct DenseRecord {
    key: [u8; 16],
    device: [u8; 8],
    inode: [u8; 8],
    mtime_ns: [u8; 8],
    ctime_ns: [u8; 8],
    size: [u8; 8],
    /// Single chunk: its id. `CHUNKS_SIDE`: bytes 0..4 hold the side
    /// index, the rest zero. `CHUNKS_NONE`: zero.
    chunk_id: [u8; 32],
    /// Single chunk: its size, always below `CHUNKS_SIDE`; else a sentinel.
    chunk_size: [u8; 4],
}

const _: () = assert!(std::mem::size_of::<DenseRecord>() == 92);
const _: () = assert!(std::mem::align_of::<DenseRecord>() == 1);

/// The five metadata fields of an entry that lookups compare.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct EntryMeta {
    pub(super) device: u64,
    pub(super) inode: u64,
    pub(super) mtime_ns: i64,
    pub(super) ctime_ns: i64,
    pub(super) size: u64,
}

impl EntryMeta {
    pub(super) fn of(entry: &FileCacheEntry) -> Self {
        Self {
            device: entry.device,
            inode: entry.inode,
            mtime_ns: entry.mtime_ns,
            ctime_ns: entry.ctime_ns,
            size: entry.size,
        }
    }
}

/// Where a chunk list goes in a record.
enum Stored {
    None,
    Inline(CachedChunkRef),
    Side(Arc<Vec<CachedChunkRef>>),
}

impl Stored {
    fn of(chunks: CachedChunks) -> Self {
        match chunks {
            CachedChunks::Single(r) if r.size < CHUNKS_SIDE => Stored::Inline(r),
            CachedChunks::Single(r) => Stored::Side(Arc::new(vec![r])),
            CachedChunks::Many(refs) => match refs.as_slice() {
                [] => Stored::None,
                [r] if r.size < CHUNKS_SIDE => Stored::Inline(*r),
                _ => Stored::Side(refs),
            },
        }
    }
}

impl DenseRecord {
    fn new(key: PathHash, meta: EntryMeta) -> Self {
        let mut record = Self {
            key: key.0,
            device: [0; 8],
            inode: [0; 8],
            mtime_ns: [0; 8],
            ctime_ns: [0; 8],
            size: [0; 8],
            chunk_id: [0; 32],
            chunk_size: CHUNKS_NONE.to_ne_bytes(),
        };
        record.set_meta(meta);
        record
    }

    fn key(&self) -> PathHash {
        PathHash(self.key)
    }

    fn meta(&self) -> EntryMeta {
        EntryMeta {
            device: u64::from_ne_bytes(self.device),
            inode: u64::from_ne_bytes(self.inode),
            mtime_ns: i64::from_ne_bytes(self.mtime_ns),
            ctime_ns: i64::from_ne_bytes(self.ctime_ns),
            size: u64::from_ne_bytes(self.size),
        }
    }

    fn set_meta(&mut self, meta: EntryMeta) {
        self.device = meta.device.to_ne_bytes();
        self.inode = meta.inode.to_ne_bytes();
        self.mtime_ns = meta.mtime_ns.to_ne_bytes();
        self.ctime_ns = meta.ctime_ns.to_ne_bytes();
        self.size = meta.size.to_ne_bytes();
    }

    fn chunk_size(&self) -> u32 {
        u32::from_ne_bytes(self.chunk_size)
    }

    /// The side-list index of a record whose refs are in the side list.
    fn side_index(&self) -> Option<usize> {
        if self.chunk_size() != CHUNKS_SIDE {
            return None;
        }
        let [a, b, c, d, ..] = self.chunk_id;
        Some(u32::from_ne_bytes([a, b, c, d]) as usize)
    }

    fn set_none(&mut self) {
        self.chunk_id = [0; 32];
        self.chunk_size = CHUNKS_NONE.to_ne_bytes();
    }

    fn set_inline(&mut self, r: CachedChunkRef) {
        debug_assert!(r.size < CHUNKS_SIDE);
        self.chunk_id = *r.id.as_bytes();
        self.chunk_size = r.size.to_ne_bytes();
    }

    fn set_side(&mut self, index: usize) {
        let index = u32::try_from(index).expect("side list index fits u32 (MAX_DENSE_ENTRIES)");
        let [a, b, c, d] = index.to_ne_bytes();
        let mut id = [0u8; 32];
        if let Some(head) = id.first_chunk_mut::<4>() {
            *head = [a, b, c, d];
        }
        self.chunk_id = id;
        self.chunk_size = CHUNKS_SIDE.to_ne_bytes();
    }
}

/// Directory bucket of `key`: its top `bits` bits, big-endian, so bucket
/// order is the lexicographic order of the key bytes (`PathHash`'s `Ord`).
fn bucket(bits: u32, key: &[u8; 16]) -> usize {
    if bits == 0 {
        return 0;
    }
    (u128::from_be_bytes(*key) >> (128 - bits)) as usize
}

/// Directory size for `len` records: 4-8 records per bucket on average,
/// none below 8 records.
fn directory_bits(len: usize) -> u32 {
    if len < 8 { 0 } else { (len / 4).ilog2() }
}

/// A loaded section's entries: records sorted by key, keys unique; the
/// chunk lists that do not fit inline (see `CHUNKS_*`) in `side`; and a
/// directory over the top key bits.
#[derive(Clone, Default)]
pub(crate) struct DenseTable {
    records: Vec<DenseRecord>,
    side: Vec<Arc<Vec<CachedChunkRef>>>,
    /// `2^bits + 1` entries: `dir[b]..dir[b + 1]` are the records whose
    /// top `bits` key bits equal `b`. Empty when `records` is.
    dir: Vec<u32>,
    bits: u32,
}

impl std::fmt::Debug for DenseTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DenseTable")
            .field("len", &self.records.len())
            .field("side", &self.side.len())
            .finish()
    }
}

/// The error of a section that repeats a key.
pub(super) const DUPLICATE_KEY: &str = "duplicate path hash in file cache section";

impl DenseTable {
    /// Builder used by the decoder: append one decoded entry.
    pub(super) fn push_decoded(
        records: &mut Vec<DenseRecord>,
        side: &mut Vec<Arc<Vec<CachedChunkRef>>>,
        key: PathHash,
        entry: FileCacheEntry,
    ) {
        let mut record = DenseRecord::new(key, EntryMeta::of(&entry));
        match Stored::of(entry.chunk_refs) {
            Stored::None => {}
            Stored::Inline(r) => record.set_inline(r),
            Stored::Side(refs) => {
                record.set_side(side.len());
                side.push(refs);
            }
        }
        records.push(record);
    }

    /// Finish a decoded table: sort by key unless already strictly sorted
    /// (a file written by an older binary is in hash-map order), reject a
    /// repeated key, build the directory.
    pub(super) fn from_decoded(
        mut records: Vec<DenseRecord>,
        side: Vec<Arc<Vec<CachedChunkRef>>>,
    ) -> Result<Self, &'static str> {
        if records.len() > MAX_DENSE_ENTRIES {
            return Err("file cache section exceeds the dense table limit");
        }
        let mut sorted = true;
        for pair in records.windows(2) {
            if let [a, b] = pair {
                match a.key.cmp(&b.key) {
                    std::cmp::Ordering::Less => {}
                    std::cmp::Ordering::Equal => return Err(DUPLICATE_KEY),
                    std::cmp::Ordering::Greater => sorted = false,
                }
            }
        }
        if !sorted {
            // In place: the stable sort would allocate up to n/2 records.
            records.sort_unstable_by_key(|r| r.key);
            if records
                .windows(2)
                .any(|pair| matches!(pair, [a, b] if a.key == b.key))
            {
                return Err(DUPLICATE_KEY);
            }
        }
        let mut table = Self {
            records,
            side,
            dir: Vec::new(),
            bits: 0,
        };
        table.build_directory();
        Ok(table)
    }

    fn build_directory(&mut self) {
        let len = self.records.len();
        if len == 0 {
            self.dir = Vec::new();
            self.bits = 0;
            return;
        }
        let bits = directory_bits(len);
        let buckets = 1usize << bits;
        let mut dir = Vec::with_capacity(buckets + 1);
        for (i, record) in self.records.iter().enumerate() {
            let b = bucket(bits, &record.key);
            while dir.len() <= b {
                dir.push(i as u32);
            }
        }
        dir.resize(buckets + 1, len as u32);
        self.dir = dir;
        self.bits = bits;
    }

    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Record capacity (tests).
    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.records.capacity()
    }

    /// Side lists held, including garbage left by `set` (tests).
    #[cfg(test)]
    pub(super) fn side_len(&self) -> usize {
        self.side.len()
    }

    /// Position of `key`, if present.
    pub(super) fn find(&self, key: &PathHash) -> Option<usize> {
        let b = bucket(self.bits, &key.0);
        let lo = *self.dir.get(b)? as usize;
        let hi = *self.dir.get(b + 1)? as usize;
        let run = self.records.get(lo..hi)?;
        run.binary_search_by(|r| r.key.cmp(&key.0))
            .ok()
            .map(|i| lo + i)
    }

    fn record(&self, i: usize) -> &DenseRecord {
        self.records
            .get(i)
            .expect("dense table position comes from find or iteration")
    }

    pub(super) fn key(&self, i: usize) -> PathHash {
        self.record(i).key()
    }

    pub(super) fn meta(&self, i: usize) -> EntryMeta {
        self.record(i).meta()
    }

    pub(super) fn chunks(&self, i: usize) -> CachedChunks {
        self.chunks_of(self.record(i))
    }

    pub(super) fn entry(&self, i: usize) -> FileCacheEntry {
        self.entry_of(self.record(i))
    }

    fn chunks_of(&self, record: &DenseRecord) -> CachedChunks {
        if let Some(index) = record.side_index() {
            let refs = self
                .side
                .get(index)
                .expect("side index written by this table");
            return CachedChunks::Many(Arc::clone(refs));
        }
        match record.chunk_size() {
            // The shape the msgpack decoder gives an empty sequence.
            CHUNKS_NONE => CachedChunks::Many(Arc::clone(&NO_CHUNKS)),
            size => CachedChunks::Single(CachedChunkRef {
                id: ChunkId::from_bytes(record.chunk_id),
                size,
            }),
        }
    }

    fn entry_of(&self, record: &DenseRecord) -> FileCacheEntry {
        let meta = record.meta();
        FileCacheEntry {
            device: meta.device,
            inode: meta.inode,
            mtime_ns: meta.mtime_ns,
            ctime_ns: meta.ctime_ns,
            size: meta.size,
            chunk_refs: self.chunks_of(record),
        }
    }

    /// Overwrite entry `i` in place (its key unchanged). Never moves or
    /// reallocates the records; a side list the entry no longer needs stays
    /// as garbage until the next `retain_sorted`.
    pub(super) fn set(&mut self, i: usize, entry: FileCacheEntry) {
        let record = self
            .records
            .get_mut(i)
            .expect("dense table position comes from find");
        let old_side = record.side_index();
        record.set_meta(EntryMeta::of(&entry));
        match Stored::of(entry.chunk_refs) {
            Stored::None => record.set_none(),
            Stored::Inline(r) => record.set_inline(r),
            Stored::Side(refs) => match old_side.and_then(|index| self.side.get_mut(index)) {
                Some(slot) => *slot = refs,
                None => {
                    record.set_side(self.side.len());
                    self.side.push(refs);
                }
            },
        }
    }

    /// Keep the records whose key is in `keep` (sorted, may repeat) and
    /// whose position is not in `drop` (sorted); compact `side` and
    /// rebuild the directory. Returns the number kept.
    ///
    /// The record allocation is kept as it is: its pages were resident at
    /// the peak already, and a shrinking reallocation may copy.
    pub(super) fn retain_sorted(&mut self, keep: &[PathHash], drop: &[usize]) -> usize {
        debug_assert!(keep.is_sorted());
        debug_assert!(drop.is_sorted());
        let old_side = std::mem::take(&mut self.side);
        let mut side = Vec::new();
        let mut keep = keep.iter().peekable();
        let mut drop = drop.iter().peekable();
        let mut position = 0usize;
        // `retain_mut` visits every record once, in order.
        self.records.retain_mut(|record| {
            let i = position;
            position += 1;
            while keep.next_if(|k| k.0 < record.key).is_some() {}
            while drop.next_if(|&&d| d < i).is_some() {}
            let kept = keep.peek().is_some_and(|k| k.0 == record.key);
            let dropped = drop.peek().is_some_and(|&&d| d == i);
            if !kept || dropped {
                return false;
            }
            if let Some(index) = record.side_index() {
                let refs = old_side
                    .get(index)
                    .expect("side index written by this table");
                record.set_side(side.len());
                side.push(Arc::clone(refs));
            }
            true
        });
        self.side = side;
        self.build_directory();
        self.records.len()
    }

    /// The entries in key order (tests).
    #[cfg(test)]
    pub(super) fn iter(&self) -> impl Iterator<Item = (PathHash, FileCacheEntry)> + '_ {
        self.records
            .iter()
            .map(|record| (record.key(), self.entry_of(record)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(bytes: [u8; 16]) -> PathHash {
        PathHash(bytes)
    }

    fn meta(n: u64) -> EntryMeta {
        EntryMeta {
            device: n,
            inode: n + 1,
            mtime_ns: -(n as i64),
            ctime_ns: n as i64,
            size: n * 3,
        }
    }

    fn entry(n: u64, chunks: CachedChunks) -> FileCacheEntry {
        let m = meta(n);
        FileCacheEntry {
            device: m.device,
            inode: m.inode,
            mtime_ns: m.mtime_ns,
            ctime_ns: m.ctime_ns,
            size: m.size,
            chunk_refs: chunks,
        }
    }

    fn one(size: u32) -> CachedChunks {
        CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([size as u8; 32]),
            size,
        })
    }

    fn build(keys: &[PathHash]) -> DenseTable {
        let mut records = Vec::new();
        let mut side = Vec::new();
        for (n, k) in keys.iter().enumerate() {
            DenseTable::push_decoded(&mut records, &mut side, *k, entry(n as u64, one(n as u32)));
        }
        DenseTable::from_decoded(records, side).unwrap()
    }

    /// Keys around bucket boundaries: shared top bits, all-zero and
    /// all-one keys, neighbours differing in the last byte.
    fn boundary_keys(n: usize) -> Vec<PathHash> {
        let mut keys = vec![key([0x00; 16]), key([0xff; 16])];
        let mut last = [0xff; 16];
        last[15] = 0xfe;
        keys.push(key(last));
        for i in 0..n {
            let mut k = [0u8; 16];
            // Top bytes cycle through a few values, so many keys share them.
            k[0] = ((i % 4) as u8) << 6;
            k[1] = (i / 7) as u8;
            k[8..16].copy_from_slice(&(i as u64 * 0x9E37_79B9).to_be_bytes());
            keys.push(key(k));
        }
        keys.sort();
        keys.dedup();
        keys
    }

    #[test]
    fn dense_directory_buckets() {
        for n in [0usize, 1, 4, 5, 6, 7, 8, 9, 31, 32, 33, 1000, 5000] {
            let keys: Vec<PathHash> = boundary_keys(n);
            // Decode order is the reverse, so the sort runs too.
            let mut reversed = keys.clone();
            reversed.reverse();
            let table = build(&reversed);
            assert_eq!(table.len(), keys.len());
            if keys.len() < 8 {
                assert_eq!(table.bits, 0, "n {n}");
            }
            for (i, k) in keys.iter().enumerate() {
                assert_eq!(table.find(k), Some(i), "n {n}: key {i}");
                assert_eq!(table.key(i), *k);
                // Neighbours of a present key are absent unless present.
                for delta in [1u8, 2] {
                    let mut up = k.0;
                    up[15] = up[15].wrapping_add(delta);
                    let up = key(up);
                    assert_eq!(table.find(&up), keys.binary_search(&up).ok(), "n {n}");
                    let mut down = k.0;
                    down[15] = down[15].wrapping_sub(delta);
                    let down = key(down);
                    assert_eq!(table.find(&down), keys.binary_search(&down).ok(), "n {n}");
                }
            }
        }
        let empty = DenseTable::default();
        assert_eq!(empty.find(&key([0; 16])), None);
        assert_eq!(empty.find(&key([0xff; 16])), None);
    }

    #[test]
    fn repeated_key_is_rejected_sorted_or_not() {
        let a = key([1; 16]);
        let b = key([2; 16]);
        for keys in [vec![a, a], vec![a, b, a], vec![b, a, b]] {
            let mut records = Vec::new();
            let mut side = Vec::new();
            for k in keys {
                DenseTable::push_decoded(&mut records, &mut side, k, entry(1, one(1)));
            }
            assert_eq!(
                DenseTable::from_decoded(records, side).err(),
                Some(DUPLICATE_KEY)
            );
        }
    }

    #[test]
    fn chunk_shapes_round_trip_and_set_reuses_side_slots() {
        let refs = |sizes: &[u32]| {
            CachedChunks::Many(Arc::new(
                sizes
                    .iter()
                    .map(|&s| CachedChunkRef {
                        id: ChunkId::from_bytes([s as u8 ^ 0x5a; 32]),
                        size: s,
                    })
                    .collect(),
            ))
        };
        let shapes = [
            refs(&[]),
            one(0),
            one(CHUNKS_SIDE - 1),
            one(CHUNKS_SIDE),
            one(CHUNKS_NONE),
            refs(&[7]),
            refs(&[CHUNKS_NONE]),
            refs(&[1, 2]),
            refs(&[1, 2, 3, 4]),
        ];
        let keys: Vec<PathHash> = (0..shapes.len() as u8).map(|i| key([i; 16])).collect();
        let mut records = Vec::new();
        let mut side = Vec::new();
        for (k, shape) in keys.iter().zip(&shapes) {
            DenseTable::push_decoded(&mut records, &mut side, *k, entry(9, shape.clone()));
        }
        let mut table = DenseTable::from_decoded(records, side).unwrap();
        // Five lists need the side: both sentinel-sized singles, the
        // sentinel-sized one-element list and the two longer lists.
        assert_eq!(table.side_len(), 5);
        for (i, shape) in shapes.iter().enumerate() {
            assert_eq!(table.meta(i), meta(9));
            assert_eq!(table.chunks(i).as_slice(), shape.as_slice(), "shape {i}");
        }
        assert!(matches!(table.chunks(1), CachedChunks::Single(_)));
        assert!(matches!(table.chunks(5), CachedChunks::Single(_)));
        assert!(matches!(table.chunks(3), CachedChunks::Many(_)));

        // Every shape over every shape.
        for (to, new_shape) in shapes.iter().enumerate() {
            for i in 0..shapes.len() {
                let before = table.side_len();
                let had_side = table.records[i].side_index().is_some();
                table.set(i, entry(to as u64, new_shape.clone()));
                assert_eq!(table.key(i), keys[i]);
                assert_eq!(table.meta(i), meta(to as u64));
                assert_eq!(table.chunks(i).as_slice(), new_shape.as_slice());
                let needs_side = table.records[i].side_index().is_some();
                // A side slot is reused in place; only an inline record
                // that now needs the side list pushes one.
                let pushed = usize::from(needs_side && !had_side);
                assert_eq!(table.side_len(), before + pushed);
            }
        }
        // Compaction keeps exactly the live lists.
        let live = (0..shapes.len())
            .filter(|&i| table.records[i].side_index().is_some())
            .count();
        let snapshot: Vec<_> = (0..shapes.len())
            .map(|i| table.chunks(i).as_slice().to_vec())
            .collect();
        assert_eq!(table.retain_sorted(&keys, &[]), shapes.len());
        assert_eq!(table.side_len(), live);
        for (i, refs) in snapshot.iter().enumerate() {
            assert_eq!(table.chunks(i).as_slice(), refs.as_slice());
        }
    }

    #[test]
    fn retain_sorted_keeps_hits_minus_dropped_positions() {
        let keys = boundary_keys(200);
        let mut table = build(&keys);
        let capacity = table.capacity();
        // Every third key, each twice, plus keys that are not in the table.
        let mut keep: Vec<PathHash> = keys.iter().step_by(3).flat_map(|k| [*k, *k]).collect();
        keep.push(key([0x33; 16]));
        keep.sort();
        let drop: Vec<usize> = (0..keys.len()).step_by(6).collect();
        let expected: Vec<PathHash> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 3 == 0 && i % 6 != 0)
            .map(|(_, k)| *k)
            .collect();
        assert_eq!(table.retain_sorted(&keep, &drop), expected.len());
        assert_eq!(table.capacity(), capacity, "no shrinking reallocation");
        let got: Vec<PathHash> = table.iter().map(|(k, _)| k).collect();
        assert_eq!(got, expected);
        for (i, k) in expected.iter().enumerate() {
            assert_eq!(table.find(k), Some(i));
        }
        for (i, k) in keys.iter().enumerate() {
            if i % 3 != 0 || i % 6 == 0 {
                assert_eq!(table.find(k), None);
            }
        }
        assert_eq!(table.retain_sorted(&[], &[]), 0);
        assert!(table.is_empty());
        assert_eq!(table.find(&keys[0]), None);
    }
}
