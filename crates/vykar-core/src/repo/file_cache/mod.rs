use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::cache_paths::repo_cache_dir;
use crate::compress;
use crate::platform::fs::path_starts_with;
use crate::repo::control::CancelToken;
use crate::repo::host_env::Clock;
use crate::snapshot::item::ChunkRef;
use vykar_crypto::CryptoEngine;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::Result;
use vykar_types::snapshot_id::SnapshotId;

mod dense;

use dense::{DenseTable, EntryMeta};

/// Filecache on-disk plaintext format marker. The v2 layout is
/// `[FORMAT_VERSION_BYTE][compress_stream_zstd(msgpack)]`.
///
/// The value is chosen so it can never collide with either the three
/// compression codec tags (`TAG_NONE=0x00`, `TAG_LZ4=0x01`,
/// `TAG_ZSTD=0x02`) or with any msgpack array/map header byte (the
/// 0x80–0x8f / 0xdc / 0xdd / 0xde / 0xdf ranges). That makes the
/// dispatch unambiguous: a legacy v1 plaintext (raw msgpack starting
/// with a fix-array/fix-map header) can never be misread as v2, and a
/// v2 plaintext can never be misread as raw compressed data.
///
/// `0x11` keys entries by BLAKE3 path hashes; `0x10` used BLAKE2b-128 and is
/// rejected on load, costing one backup that re-reads every file.
const FORMAT_VERSION_BYTE: u8 = 0x11;

/// The BLAKE2b-128-keyed predecessor of [`FORMAT_VERSION_BYTE`].
const LEGACY_BLAKE2B_FORMAT_BYTE: u8 = 0x10;

/// Atomic write via temp file + fsync + rename. On error the temp file is
/// cleaned up automatically (NamedTempFile drops on panic/early return).
pub(crate) fn atomic_write(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let dir = path.parent().unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(data)?;
    vykar_common::fs::fdatasync_file(tmp.as_file())?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// Identity of the on-disk file cache as this process read or wrote it:
/// enough to tell whether another process replaced it since.
/// [`atomic_write`]'s rename gives every save a new inode on Unix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileCacheStamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    /// (dev, ino) on Unix; None elsewhere.
    inode: Option<(u64, u64)>,
}

impl FileCacheStamp {
    /// The stamp of the file at `path` now; None when it is absent or
    /// cannot be stat'ed.
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            Some((meta.dev(), meta.ino()))
        };
        #[cfg(not(unix))]
        let inode = None;
        Some(Self {
            len: meta.len(),
            modified: meta.modified().ok(),
            inode,
        })
    }
}

/// How long a file-cache save waits for another process's save on the same
/// cache directory before it saves without the lock. The save runs after the
/// commit point, inside the commit's post-commit work, so it must never
/// block for long.
pub(crate) const FILE_CACHE_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Interval of the polls of [`FileCacheLock::acquire`].
const FILE_CACHE_LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// The local advisory lock that serialises the file-cache saves of the
/// processes sharing one cache directory: an OS file lock on
/// `<cache dir>/filecache.lock`, released on drop (and by the OS when the
/// process dies). The lock file is never deleted: deleting a lock file
/// others may hold open defeats it.
#[derive(Debug)]
pub(crate) struct FileCacheLock {
    _file: std::fs::File,
}

/// Why [`FileCacheLock::acquire`] returned without the lock.
#[derive(Debug)]
pub(crate) enum FileCacheLockError {
    /// Another process held it for the whole wait.
    TimedOut,
    /// The caller's token was cancelled while waiting.
    Cancelled,
    /// The lock file cannot be opened or locked here (e.g. a filesystem
    /// without locks).
    Unavailable(std::io::Error),
}

impl FileCacheLock {
    /// Name of the lock file in the repository's cache directory.
    pub(crate) const FILE_NAME: &'static str = "filecache.lock";

    /// Take the lock in `dir`, polling a non-blocking attempt every 100 ms
    /// for at most `max_wait` on `clock`; stops early when `cancel` is
    /// cancelled.
    pub(crate) fn acquire(
        dir: &Path,
        clock: &dyn Clock,
        cancel: &CancelToken,
        max_wait: std::time::Duration,
    ) -> std::result::Result<Self, FileCacheLockError> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(dir.join(Self::FILE_NAME))
            .map_err(FileCacheLockError::Unavailable)?;
        let start = clock.monotonic();
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(e)) => {
                    return Err(FileCacheLockError::Unavailable(e));
                }
            }
            if cancel.is_cancelled() {
                return Err(FileCacheLockError::Cancelled);
            }
            let waited = clock.elapsed(start);
            if waited >= max_wait {
                return Err(FileCacheLockError::TimedOut);
            }
            clock.sleep(FILE_CACHE_LOCK_POLL.min(max_wait - waited));
        }
    }
}

use super::format::{
    ObjectType, pack_object_streaming_with_context, unpack_object_expect_with_context,
};

/// 16-byte BLAKE3 hash of a file path, the key of a file-cache entry.
/// `Ord` (lexicographic over the bytes) is the order of a loaded section's
/// [`DenseTable`], of the saved file and of the sorted retained-hit list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PathHash([u8; 16]);

impl serde::Serialize for PathHash {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for PathHash {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct PathHashVisitor;

        impl<'de> serde::de::Visitor<'de> for PathHashVisitor {
            type Value = PathHash;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("16-byte path hash")
            }

            fn visit_bytes<E: serde::de::Error>(
                self,
                v: &[u8],
            ) -> std::result::Result<PathHash, E> {
                if v.len() != 16 {
                    return Err(E::invalid_length(v.len(), &"16 bytes"));
                }
                let mut arr = [0u8; 16];
                arr.copy_from_slice(v);
                Ok(PathHash(arr))
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<PathHash, E> {
                Ok(hash_path(v))
            }
        }

        deserializer.deserialize_any(PathHashVisitor)
    }
}

/// Hash a path to its 16-byte file-cache key: the first 16 bytes of
/// `BLAKE3(path)`.
fn hash_path(path: &str) -> PathHash {
    let digest = blake3::hash(path.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest.as_bytes()[..16]);
    PathHash(out)
}

/// Compact chunk reference used only in the local filecache. Drops the
/// `csize` field that `ChunkRef` carries — it's recomputed authoritatively
/// from the repo index at commit time via `reuse_cached_chunk_ref`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CachedChunkRef {
    pub id: ChunkId,
    pub size: u32,
}

/// Inline-single-chunk container for cached chunk refs. The common case for
/// million-small-file backups is one chunk per file; `Single` avoids both
/// the heap allocation and the `Arc` refcount for that path.
#[derive(Debug, Clone)]
pub enum CachedChunks {
    Single(CachedChunkRef),
    Many(Arc<Vec<CachedChunkRef>>),
}

impl CachedChunks {
    /// Build from a `Vec`, picking the inline variant for 1-chunk entries.
    pub fn from_vec(v: Vec<CachedChunkRef>) -> Self {
        match v.as_slice() {
            [only] => CachedChunks::Single(*only),
            _ => CachedChunks::Many(Arc::new(v)),
        }
    }

    /// Build from a snapshot-wire `ChunkRef` slice, dropping `csize` (the
    /// filecache no longer carries it — it's rehydrated at commit time).
    ///
    /// The single-chunk path is intentionally allocation-free: it does not
    /// build an intermediate `Vec<CachedChunkRef>`, which matters because
    /// this is the hot insert path for every regular file in a backup.
    pub fn from_chunk_refs(refs: &[ChunkRef]) -> Self {
        match refs {
            [cr] => CachedChunks::Single(CachedChunkRef {
                id: cr.id,
                size: cr.size,
            }),
            _ => CachedChunks::Many(Arc::new(
                refs.iter()
                    .map(|cr| CachedChunkRef {
                        id: cr.id,
                        size: cr.size,
                    })
                    .collect(),
            )),
        }
    }

    /// Owning counterpart to `from_chunk_refs`, consuming the source `Vec`.
    /// Same zero-alloc fast path for the single-chunk case — the caller's
    /// `Vec` is dropped without a second walk.
    pub fn from_owned_chunk_refs(mut refs: Vec<ChunkRef>) -> Self {
        if refs.len() == 1 {
            let cr = refs.pop().expect("checked exactly one chunk ref");
            CachedChunks::Single(CachedChunkRef {
                id: cr.id,
                size: cr.size,
            })
        } else {
            CachedChunks::Many(Arc::new(
                refs.into_iter()
                    .map(|cr| CachedChunkRef {
                        id: cr.id,
                        size: cr.size,
                    })
                    .collect(),
            ))
        }
    }

    pub fn as_slice(&self) -> &[CachedChunkRef] {
        match self {
            CachedChunks::Single(r) => std::slice::from_ref(r),
            CachedChunks::Many(arc) => arc.as_slice(),
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}

/// Serde codec for `CachedChunks` that serializes both variants as a plain
/// msgpack sequence of `CachedChunkRef`. Crucially this does NOT add any
/// enum-variant framing — the wire format is identical to a
/// `Vec<CachedChunkRef>`. A derived enum `Serialize` would emit a tag and
/// erase the per-entry byte savings.
///
/// The deserializer is a hand-written `SeqAccess` visitor rather than
/// `Vec::<CachedChunkRef>::deserialize`: for million-entry single-chunk
/// workloads that avoids a million transient `Vec` allocations on load.
///
/// A list of two or more refs is pre-sized from its msgpack length prefix
/// only within the input budget of `compress::decode_metadata_msgpack` (or
/// serde's 1 MiB cautious clamp when no budget is installed, e.g. a direct
/// `rmp_serde` decode), never from the bare prefix: a corrupt prefix can
/// claim up to `u32::MAX` refs in 5 bytes.
mod cached_chunks_serde {
    use super::{Arc, CachedChunkRef, CachedChunks, ChunkId};
    use serde::de::{Deserializer, SeqAccess, Visitor};
    use serde::{Serialize, Serializer};
    use std::fmt;

    pub fn serialize<S: Serializer>(
        c: &CachedChunks,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match c {
            CachedChunks::Single(r) => [*r][..].serialize(s),
            CachedChunks::Many(arc) => arc.as_slice().serialize(s),
        }
    }

    /// Capacity for a chunk-ref list of two or more, after the first two
    /// refs were read and the prefix claims `remaining` more. The prefix is
    /// untrusted, so the reservation goes through the decode's input budget
    /// (see `crate::compress::presize`): a genuine ref costs at least its
    /// 32-byte chunk id in the input, so honest data is pre-sized exactly,
    /// while a lying prefix reserves at most budget / 32 refs, shared with
    /// every other claim of the decode.
    pub(super) fn many_capacity(remaining: Option<usize>) -> usize {
        crate::compress::presize::claim_vec_capacity::<CachedChunkRef>(
            remaining,
            std::mem::size_of::<ChunkId>(),
        )
        .saturating_add(2)
    }

    struct CachedChunksVisitor;

    impl<'de> Visitor<'de> for CachedChunksVisitor {
        type Value = CachedChunks;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a sequence of CachedChunkRef")
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let Some(first) = seq.next_element::<CachedChunkRef>()? else {
                // Empty sequence: rare, but preserves round-trip symmetry
                // with `from_vec(Vec::new())`.
                return Ok(CachedChunks::Many(Arc::new(Vec::new())));
            };
            let Some(second) = seq.next_element::<CachedChunkRef>()? else {
                return Ok(CachedChunks::Single(first));
            };
            // Two or more: pre-size from the length prefix, within the
            // decode's input budget. The prefix is not trusted (a corrupt one
            // claims up to u32::MAX refs for 5 bytes); see `many_capacity`.
            let mut v = Vec::with_capacity(many_capacity(seq.size_hint()));
            v.push(first);
            v.push(second);
            while let Some(next) = seq.next_element::<CachedChunkRef>()? {
                v.push(next);
            }
            // A list that outgrew its claim (budget short: repeated ids
            // compress below 32 bytes per ref) grew by doubling; don't keep
            // the slack.
            if v.capacity() > v.len() {
                v.shrink_to_fit();
            }
            Ok(CachedChunks::Many(Arc::new(v)))
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<CachedChunks, D::Error> {
        d.deserialize_seq(CachedChunksVisitor)
    }
}

/// Cached filesystem metadata for a file, used to skip re-reading unchanged files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCacheEntry {
    pub device: u64,
    pub inode: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub size: u64,
    #[serde(with = "cached_chunks_serde")]
    pub chunk_refs: CachedChunks,
}

/// A per-source section of the file cache, keyed by source paths.
///
/// Entries decoded from disk live in `base`, a dense table sorted by path
/// hash; entries this process inserts live in `overlay`. The two never share
/// a key: an insert of a key in `base` overwrites it there (`put`),
/// `insert_reread` writes the read cache's copy wherever it is, and
/// `merge_retained` drops the base copy of a key the run inserted. The
/// section is written sorted by path hash with each entry encoded as the
/// derived `Serialize` of earlier binaries did, which read it unchanged.
#[derive(Debug, Clone)]
pub struct CacheSection {
    /// The snapshot ID that anchors this section's validity.
    pub anchor_snapshot_id: SnapshotId,
    /// Loaded entries (decoded from disk; after `absorb_read_sections` the
    /// kept loaded entries), dense and sorted.
    base: DenseTable,
    /// Entries inserted in memory by this process; never shares a key with
    /// `base`.
    overlay: HashMap<PathHash, FileCacheEntry>,
}

/// Where a section holds an entry.
enum Slot<'a> {
    Overlay(&'a FileCacheEntry),
    Base(usize),
}

impl CacheSection {
    fn new_empty(anchor_snapshot_id: SnapshotId) -> Self {
        Self {
            anchor_snapshot_id,
            base: DenseTable::default(),
            overlay: HashMap::new(),
        }
    }

    fn len(&self) -> usize {
        self.base.len() + self.overlay.len()
    }

    fn is_empty(&self) -> bool {
        self.base.is_empty() && self.overlay.is_empty()
    }

    fn slot(&self, key: &PathHash) -> Option<Slot<'_>> {
        if !self.overlay.is_empty()
            && let Some(entry) = self.overlay.get(key)
        {
            return Some(Slot::Overlay(entry));
        }
        self.base.find(key).map(Slot::Base)
    }

    fn meta_of(&self, slot: &Slot<'_>) -> EntryMeta {
        match slot {
            Slot::Overlay(entry) => EntryMeta::of(entry),
            Slot::Base(i) => self.base.meta(*i),
        }
    }

    fn chunks_of(&self, slot: &Slot<'_>) -> CachedChunks {
        match slot {
            Slot::Overlay(entry) => entry.chunk_refs.clone(),
            Slot::Base(i) => self.base.chunks(*i),
        }
    }

    /// Insert or overwrite: in `base` when the key is there, else in
    /// `overlay`.
    fn put(&mut self, key: PathHash, entry: FileCacheEntry) {
        match self.base.find(&key) {
            Some(i) => self.base.set(i, entry),
            None => {
                self.overlay.insert(key, entry);
            }
        }
    }

    /// Every entry, in key order (tests).
    #[cfg(test)]
    fn iter_entries(&self) -> Vec<(PathHash, FileCacheEntry)> {
        let mut all: Vec<(PathHash, FileCacheEntry)> = self.base.iter().collect();
        all.extend(self.overlay.iter().map(|(k, e)| (*k, e.clone())));
        all.sort_unstable_by_key(|(k, _)| *k);
        all
    }
}

impl Serialize for CacheSection {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("CacheSection", 2)?;
        st.serialize_field("anchor_snapshot_id", &self.anchor_snapshot_id)?;
        st.serialize_field(
            "entries",
            &SortedEntries {
                base: &self.base,
                overlay: &self.overlay,
            },
        )?;
        st.end()
    }
}

/// A section's entries as one msgpack map sorted by key: the encoding of
/// the derived `HashMap` field of earlier binaries, entry by entry, in
/// key order instead of hash-map order.
struct SortedEntries<'a> {
    base: &'a DenseTable,
    overlay: &'a HashMap<PathHash, FileCacheEntry>,
}

/// One entry of a merge walk over [`SortedEntries`].
enum SortedItem<'a> {
    Base(usize),
    Overlay(&'a FileCacheEntry),
}

/// Visit the entries of `base` and of the sorted `overlay` in key order. A
/// key in both (which the disjointness of a section rules out) is visited
/// once, with the overlay's value.
fn walk_sorted<'a, E>(
    base: &DenseTable,
    overlay: &[(PathHash, &'a FileCacheEntry)],
    mut f: impl FnMut(PathHash, SortedItem<'a>) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let mut i = 0;
    let mut overlay = overlay.iter().peekable();
    loop {
        let base_key = (i < base.len()).then(|| base.key(i));
        match (base_key, overlay.peek()) {
            (None, None) => return Ok(()),
            (Some(bk), None) => {
                f(bk, SortedItem::Base(i))?;
                i += 1;
            }
            (None, Some(&&(ok, entry))) => {
                f(ok, SortedItem::Overlay(entry))?;
                overlay.next();
            }
            (Some(bk), Some(&&(ok, entry))) => match bk.cmp(&ok) {
                std::cmp::Ordering::Less => {
                    f(bk, SortedItem::Base(i))?;
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    f(ok, SortedItem::Overlay(entry))?;
                    overlay.next();
                }
                std::cmp::Ordering::Equal => {
                    debug_assert_ne!(bk, ok, "file cache section: key in base and overlay");
                    f(ok, SortedItem::Overlay(entry))?;
                    i += 1;
                    overlay.next();
                }
            },
        }
    }
}

impl Serialize for SortedEntries<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        // Keys copied inline, so the sort compares contiguous bytes.
        let mut overlay: Vec<(PathHash, &FileCacheEntry)> =
            self.overlay.iter().map(|(k, e)| (*k, e)).collect();
        overlay.sort_unstable_by_key(|(k, _)| *k);
        // Count with the same walk that writes, so the length prefix always
        // matches the entries written.
        let mut count = 0usize;
        walk_sorted::<std::convert::Infallible>(self.base, &overlay, |_, _| {
            count += 1;
            Ok(())
        })
        .unwrap_or_else(|never| match never {});
        let mut map = s.serialize_map(Some(count))?;
        walk_sorted(self.base, &overlay, |key, item| match item {
            SortedItem::Base(i) => map.serialize_entry(&key, &self.base.entry(i)),
            SortedItem::Overlay(entry) => map.serialize_entry(&key, entry),
        })?;
        map.end()
    }
}

/// The wire shape of a [`CacheSection`] (array or map form, as the derive
/// of earlier binaries read and wrote it).
#[derive(Deserialize)]
#[serde(rename = "CacheSection")]
struct CacheSectionWire {
    anchor_snapshot_id: SnapshotId,
    #[serde(deserialize_with = "deserialize_dense_entries")]
    entries: DenseTable,
}

impl<'de> Deserialize<'de> for CacheSection {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let wire = CacheSectionWire::deserialize(d)?;
        Ok(CacheSection {
            anchor_snapshot_id: wire.anchor_snapshot_id,
            base: wire.entries,
            overlay: HashMap::new(),
        })
    }
}

/// Decode a section's entry map into a [`DenseTable`], pre-sized from the
/// msgpack length prefix so the records are allocated once. Keys are
/// distinct 16-byte path hashes (incompressible), so a genuine section
/// costs at least 16 input bytes per entry; see [`compress::presize`] for
/// the bound. A file in an older binary's hash-map order is sorted once
/// here; a repeated key fails the decode.
///
/// The chunk lists of the section's entries claim from the same budget (32
/// bytes per ref of a list of two or more, see
/// `cached_chunks_serde::many_capacity`), after this table's claim. A
/// genuine input pays for both: each entry carries its 16-byte path hash and
/// each listed ref its 32-byte chunk id, all random, so honest data whose
/// ids are distinct cannot exhaust the budget. Repeated chunk ids (duplicate
/// files, long runs of identical chunks) can compress below that under zstd;
/// claims past the budget then fall back to growing by doubling, never to a
/// decode error. A chunk list that grew is shrunk to its length, so its
/// resident size stays exact; only a later section's table can still end up
/// grown by doubling.
fn deserialize_dense_entries<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<DenseTable, D::Error> {
    struct EntriesVisitor;

    impl<'de> serde::de::Visitor<'de> for EntriesVisitor {
        type Value = DenseTable;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of file cache entries")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut access: A,
        ) -> std::result::Result<DenseTable, A::Error> {
            let cap = compress::presize::claim_vec_capacity::<dense::DenseRecord>(
                access.size_hint(),
                std::mem::size_of::<PathHash>(),
            );
            let mut records = Vec::with_capacity(cap);
            let mut side = Vec::new();
            while let Some((key, entry)) = access.next_entry::<PathHash, FileCacheEntry>()? {
                if records.len() >= dense::MAX_DENSE_ENTRIES {
                    return Err(serde::de::Error::custom(
                        "file cache section exceeds the dense table limit",
                    ));
                }
                DenseTable::push_decoded(&mut records, &mut side, key, entry);
            }
            DenseTable::from_decoded(records, side).map_err(serde::de::Error::custom)
        }
    }

    deserializer.deserialize_map(EntriesVisitor)
}

/// Proof that a read-cache lookup matched the stored entry on every metadata
/// field (`device`, `inode`, `mtime_ns`, `ctime_ns`, `size`) and returned its
/// chunk refs unchanged. The entry a backup writes for such a file is then
/// identical to the loaded one, so the write cache records only this path
/// hash and keeps the loaded entry instead of building a second copy (see
/// [`FileCache::insert_cache_hit`] and [`FileCache::absorb_read_sections`]).
/// It is a path hash, not a position in the loaded section's dense table,
/// so it stays valid however that table is edited.
///
/// Produced only by [`FileCache::lookup_retainable`]. Hits that do not come
/// from the read cache (parent-reuse index) or that do not compare every
/// field (dataless lookups ignore ctime) carry no token and are inserted.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RetainedHit(PathHash);

/// Write-cache bookkeeping for one section's retained hits (runtime only).
#[derive(Debug, Clone, Default)]
struct RetainedHits {
    /// Path hashes of read-cache hits and of re-read files whose loaded
    /// entry was overwritten in place (see [`FileCache::insert_reread`]),
    /// in walk order (may repeat).
    hashes: Vec<PathHash>,
    /// Entry count of the loaded section for this root: the size today's
    /// code pre-sized the write map to. Used to grow the miss map in one
    /// step when a run turns out to be mostly misses.
    loaded_len: usize,
}

impl RetainedHits {
    /// Called before inserting a miss. Once the misses outnumber the hits
    /// and reach 1/16 of the loaded section, the run is mostly changed
    /// files: grow the map to the loaded size in one step, as the old
    /// pre-sized map was, rather than doubling up to it (each doubling holds
    /// the old and the new table at once). Earlier triggering is cheap even
    /// when wrong: an untouched reservation costs address space, not RSS.
    fn reserve_for_miss(&self, entries: &mut HashMap<PathHash, FileCacheEntry>) {
        let misses = entries.len();
        if misses == entries.capacity()
            && misses > self.hashes.len()
            && misses >= self.loaded_len / 16
            && self.loaded_len > misses
        {
            entries.reserve(self.loaded_len - misses);
        }
    }
}

/// One section's final contents for `absorb_read_sections`: the loaded
/// entries whose key is in `hits`, minus the keys this run inserted, plus
/// `inserted`. The insert wins on a shared key: `insert_cache_hit` and
/// `insert_reread` remove earlier inserts, so a key in both was inserted
/// after its hit. Returns (base, overlay, loaded entries kept); a loaded key
/// the run also inserted counts as inserted, not as kept.
///
/// The loaded base is filtered in place (one merge walk), so a mostly
/// unchanged tree keeps the loaded table. A loaded overlay (only caches
/// built in memory have one) is retained the same way and paired with the
/// inserts by folding the smaller map into the larger allocation. The base
/// and the overlay returned are disjoint by construction.
fn merge_retained(
    loaded: Option<CacheSection>,
    mut hits: Vec<PathHash>,
    inserted: HashMap<PathHash, FileCacheEntry>,
) -> (DenseTable, HashMap<PathHash, FileCacheEntry>, usize) {
    let Some(loaded) = loaded else {
        // Hits only come from a loaded section, which nothing removes
        // before this point.
        debug_assert!(hits.is_empty(), "retained hits without a loaded section");
        if !hits.is_empty() {
            warn!(
                hits = hits.len(),
                "file cache: retained hits without a loaded section; those files will be re-read next run"
            );
        }
        return (DenseTable::default(), inserted, 0);
    };
    if hits.is_empty() {
        return (DenseTable::default(), inserted, 0);
    }
    hits.sort_unstable();
    hits.dedup();
    let CacheSection {
        mut base,
        overlay: mut kept,
        ..
    } = loaded;
    // Only an inserted key that is also a hit would survive the retain, so
    // only those need their base position dropped.
    let mut shadowed: Vec<usize> = inserted
        .keys()
        .filter(|key| hits.binary_search(key).is_ok())
        .filter_map(|key| base.find(key))
        .collect();
    shadowed.sort_unstable();
    let kept_base = base.retain_sorted(&hits, &shadowed);
    drop(shadowed);
    kept.retain(|key, _| hits.binary_search(key).is_ok());
    drop(hits);
    let kept_overlay = kept
        .keys()
        .filter(|key| !inserted.contains_key(*key))
        .count();
    let overlay = if kept.capacity() >= inserted.capacity() {
        // Plain inserts, not `extend`: its size-hint reservation could
        // reallocate a table whose freed slots already fit the inserts.
        for (key, entry) in inserted {
            kept.insert(key, entry);
        }
        kept
    } else {
        let mut inserted = inserted;
        for (key, entry) in kept {
            inserted.entry(key).or_insert(entry);
        }
        inserted
    };
    (base, overlay, kept_base + kept_overlay)
}

/// Maps path hashes to their cached metadata and chunk references,
/// scoped by individual canonicalized source paths.
///
/// A loaded section keeps its entries in a dense table sorted by path hash
/// and the entries inserted by this process in a disjoint overlay (see
/// [`CacheSection`]); the file lists each section's entries sorted by path
/// hash.
///
/// Each canonicalized source path gets its own `CacheSection` so that
/// adding or removing paths preserves cache for unchanged paths.
/// Legacy joined-key sections from prior format will linger as orphans
/// until their anchor snapshot is pruned by `invalidate_missing_snapshots`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FileCache {
    sections: BTreeMap<String, CacheSection>,
    /// Runtime-only: the canonicalized source paths currently active for
    /// `insert`/`lookup`. Sorted by length descending for longest-prefix-match.
    #[serde(skip)]
    active_keys: Vec<String>,
    /// Runtime-only, **write** cache: per active section, the read-cache hits
    /// (and the re-read files written over their loaded entries) whose
    /// loaded entries are carried over by `absorb_read_sections` instead of
    /// being re-inserted into `sections`.
    #[serde(skip)]
    retained_hits: BTreeMap<String, RetainedHits>,
}

/// Deserializes a [`FileCache`] like its derived `Deserialize`, but consumes
/// the value of every section whose key is in `skip` as
/// [`serde::de::IgnoredAny`], so those sections are never built (the merged
/// save of `Repo::save_file_cache_if_dirty`).
struct CacheExcept<'a> {
    skip: &'a BTreeSet<String>,
}

/// The `sections` map of [`CacheExcept`].
struct SectionsExcept<'a> {
    skip: &'a BTreeSet<String>,
}

impl<'de> serde::de::DeserializeSeed<'de> for CacheExcept<'_> {
    type Value = FileCache;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<FileCache, D::Error> {
        deserializer.deserialize_struct("FileCache", &["sections"], self)
    }
}

impl<'de> serde::de::Visitor<'de> for CacheExcept<'_> {
    type Value = FileCache;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("struct FileCache")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<FileCache, A::Error> {
        let sections = seq
            .next_element_seed(SectionsExcept { skip: self.skip })?
            .ok_or_else(|| serde::de::Error::invalid_length(0, &"struct FileCache"))?;
        Ok(FileCache {
            sections,
            ..FileCache::new()
        })
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<FileCache, A::Error> {
        let mut sections = None;
        while let Some(key) = map.next_key::<String>()? {
            if key == "sections" {
                if sections.is_some() {
                    return Err(serde::de::Error::duplicate_field("sections"));
                }
                sections = Some(map.next_value_seed(SectionsExcept { skip: self.skip })?);
            } else {
                map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        let sections = sections.ok_or_else(|| serde::de::Error::missing_field("sections"))?;
        Ok(FileCache {
            sections,
            ..FileCache::new()
        })
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for SectionsExcept<'_> {
    type Value = BTreeMap<String, CacheSection>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> serde::de::Visitor<'de> for SectionsExcept<'_> {
    type Value = BTreeMap<String, CacheSection>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a map of file cache sections")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut sections = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            if self.skip.contains(&key) {
                map.next_value::<serde::de::IgnoredAny>()?;
            } else {
                let section = map.next_value::<CacheSection>()?;
                sections.insert(key, section);
            }
        }
        Ok(sections)
    }
}

/// Structured outcome of decoding an on-disk cache blob. `load` matches on
/// this so a rejected-to-empty result does not masquerade as a legitimately
/// empty decode in the logs.
enum CacheDecode {
    Loaded(FileCache),
    Rejected { reason: &'static str },
    Malformed { error: String },
}

impl FileCache {
    pub fn new() -> Self {
        Self {
            sections: BTreeMap::new(),
            active_keys: Vec::new(),
            retained_hits: BTreeMap::new(),
        }
    }

    /// Find the section key for a given path by longest-prefix-match.
    /// Iterates `active_keys` (sorted longest first), returns the first key
    /// where `Path::new(path).starts_with(key)` (via the byte-level fast path
    /// [`path_starts_with`], which gives the same answer).
    fn find_section_key(&self, path: &str) -> Option<&str> {
        let p = Path::new(path);
        self.active_keys
            .iter()
            .find(|key| path_starts_with(p, Path::new(key.as_str())))
            .map(|s| s.as_str())
    }

    /// Start new sections for the given canonicalized roots on the **write** cache.
    /// Creates one section per root and sets all as active.
    ///
    /// `capacity_hints` are the entry counts of the loaded (read-cache)
    /// sections for the same roots. They pre-size the retained-hit list, not
    /// the entry map: on an incremental run most files are retained hits, so
    /// the map holds only the misses. If misses come to outnumber hits, the
    /// map grows straight to the hint (see `insert`).
    pub fn begin_sections(&mut self, roots: &[String], capacity_hints: &[usize]) {
        assert_eq!(roots.len(), capacity_hints.len());
        self.active_keys.clear();
        self.retained_hits.clear();
        for (root, &hint) in roots.iter().zip(capacity_hints.iter()) {
            self.sections.insert(
                root.clone(),
                CacheSection::new_empty(SnapshotId::from_bytes([0u8; 32])),
            );
            self.retained_hits.insert(
                root.clone(),
                RetainedHits {
                    hashes: Vec::with_capacity(hint),
                    loaded_len: hint,
                },
            );
            self.active_keys.push(root.clone());
        }
        // Sort by length descending for longest-prefix-match.
        self.active_keys.sort_by_key(|k| std::cmp::Reverse(k.len()));
    }

    /// Activate sections matching the given canonicalized roots for lookup.
    /// Returns `true` if ALL roots have a matching section.
    /// Partial activation is fine — lookup returns `None` for paths without a
    /// cached section. Sets `active_keys` to the found keys (sorted by length desc).
    pub fn activate_for_walk_roots(&mut self, roots: &[String]) -> bool {
        self.active_keys.clear();
        let mut all_found = true;
        for root in roots {
            if self.sections.contains_key(root) {
                self.active_keys.push(root.clone());
            } else {
                all_found = false;
            }
        }
        self.active_keys.sort_by_key(|k| std::cmp::Reverse(k.len()));
        all_found
    }

    /// Look up a file in the active section. Returns the cached chunk refs only if all
    /// metadata fields match exactly (device, inode, mtime_ns, ctime_ns, size).
    pub fn lookup(
        &self,
        path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
    ) -> Option<CachedChunks> {
        self.lookup_retainable(path, device, inode, mtime_ns, ctime_ns, size)
            .map(|(chunks, _)| chunks)
    }

    /// [`lookup`](Self::lookup) that also returns a [`RetainedHit`] for the
    /// matched entry. The comparison below covers every metadata field of
    /// `FileCacheEntry`, which is what makes the token sound: an entry built
    /// from these arguments plus the returned chunk refs equals the stored one.
    pub(crate) fn lookup_retainable(
        &self,
        path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
    ) -> Option<(CachedChunks, RetainedHit)> {
        if self.active_keys.is_empty() {
            return None;
        }
        let key = self.find_section_key(path)?;
        let section = self.sections.get(key)?;
        let key = hash_path(path);
        let slot = section.slot(&key)?;
        let m = section.meta_of(&slot);
        if m.device == device
            && m.inode == inode
            && m.mtime_ns == mtime_ns
            && m.ctime_ns == ctime_ns
            && m.size == size
        {
            Some((section.chunks_of(&slot), RetainedHit(key)))
        } else {
            None
        }
    }

    /// Look up a dataless (macOS FileProvider placeholder) file. Matches on
    /// `(device, inode, mtime_ns, size)` and intentionally **ignores ctime**:
    /// toggling the `SF_DATALESS` flag bumps ctime even when the logical
    /// content is unchanged, so requiring ctime equality would force every
    /// dataless file to fall through to the (weaker) parent-reuse path or be
    /// skipped entirely on the warm-cache path.
    ///
    /// This identity is strictly stronger than
    /// [`ParentReuseIndex::lookup_dataless`]'s `(path, size, mtime)` because
    /// device+inode pin the on-disk inode rather than just the path string.
    pub fn lookup_dataless(
        &self,
        path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        size: u64,
    ) -> Option<CachedChunks> {
        if self.active_keys.is_empty() {
            return None;
        }
        let section_key = self.find_section_key(path)?;
        let section = self.sections.get(section_key)?;
        let slot = section.slot(&hash_path(path))?;
        let m = section.meta_of(&slot);
        if m.device == device && m.inode == inode && m.mtime_ns == mtime_ns && m.size == size {
            Some(section.chunks_of(&slot))
        } else {
            None
        }
    }

    /// Insert or update a file's cache entry in all matching active sections.
    ///
    /// With overlapping roots (e.g. `["/data", "/data/sub"]`), a file under
    /// `/data/sub/` is inserted into both sections. This ensures that removing
    /// the more-specific root in a later backup does not cause cache misses for
    /// files still covered by the broader root.
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
        chunk_refs: CachedChunks,
    ) {
        let p = Path::new(path);
        let path_hash = hash_path(path);
        let entry = FileCacheEntry {
            device,
            inode,
            mtime_ns,
            ctime_ns,
            size,
            chunk_refs,
        };
        let mut matching = self
            .active_keys
            .iter()
            .filter(|key| path_starts_with(p, Path::new(key.as_str())))
            .peekable();
        assert!(
            matching.peek().is_some(),
            "insert called without matching active section"
        );
        // Insert into all matching sections (handles overlapping roots).
        // Clone for all but the last, move for the last.
        while let Some(key) = matching.next() {
            let section = self
                .sections
                .get_mut(key.as_str())
                .expect("insert called without active section");
            if let Some(retained) = self.retained_hits.get(key.as_str()) {
                retained.reserve_for_miss(&mut section.overlay);
            }
            if matching.peek().is_some() {
                section.put(path_hash, entry.clone());
            } else {
                section.put(path_hash, entry);
                break;
            }
        }
    }

    /// Record a cache hit on the **write** cache.
    ///
    /// With a [`RetainedHit`] and exactly one matching active section, only
    /// the path hash is recorded: the loaded entry is carried over by
    /// [`absorb_read_sections`](Self::absorb_read_sections), and is equal to
    /// what [`insert`](Self::insert) would store (see `RetainedHit`). The
    /// read lookup picks the longest matching key among the loaded sections,
    /// which are a subset of this cache's roots, so with a single matching
    /// root the hit is known to come from that root's loaded section. Any
    /// other case (no token, overlapping or duplicated roots) falls back to
    /// a plain `insert` of the hit's entry, as before.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_cache_hit(
        &mut self,
        path: &str,
        retained: Option<RetainedHit>,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
        chunk_refs: CachedChunks,
    ) {
        if let Some(RetainedHit(path_hash)) = retained {
            let p = Path::new(path);
            let mut matching = self
                .active_keys
                .iter()
                .filter(|key| path_starts_with(p, Path::new(key.as_str())));
            if let (Some(key), None) = (matching.next(), matching.next())
                && let (Some(section), Some(hits)) = (
                    self.sections.get_mut(key.as_str()),
                    self.retained_hits.get_mut(key.as_str()),
                )
            {
                // Last write wins, as with `insert`: drop an entry this run
                // already wrote for the same path so it cannot shadow the
                // retained one at absorb time. A write section has no base
                // before absorb.
                debug_assert!(section.base.is_empty());
                section.overlay.remove(&path_hash);
                hits.hashes.push(path_hash);
                return;
            }
        }
        self.insert(path, device, inode, mtime_ns, ctime_ns, size, chunk_refs);
    }

    /// Record a file whose content this run read on the **write** cache.
    ///
    /// With exactly one matching active section whose loaded section in the
    /// **read** cache `read` holds an entry for the path, that loaded entry
    /// is overwritten in place and the path hash is recorded as retained, so
    /// [`absorb_read_sections`](Self::absorb_read_sections) keeps it: a run
    /// that re-reads most files (mtimes touched, inodes changed) fills the
    /// loaded table instead of building a second one beside it. The
    /// overwrite replaces an existing record of the dense table in place
    /// (or an entry of a section built in memory), so the table never grows
    /// or moves. Each path is looked up in `read` once per walk, by the walk
    /// thread, before its content is read, so no lookup sees the new entry.
    /// Any other case (a new path, overlapping or duplicated roots, no
    /// loaded section) falls back to a plain [`insert`](Self::insert).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_reread(
        &mut self,
        read: &mut FileCache,
        path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
        chunk_refs: CachedChunks,
    ) {
        let p = Path::new(path);
        let mut matching = self
            .active_keys
            .iter()
            .filter(|key| path_starts_with(p, Path::new(key.as_str())));
        if let (Some(key), None) = (matching.next(), matching.next())
            && let (Some(section), Some(hits), Some(loaded)) = (
                self.sections.get_mut(key.as_str()),
                self.retained_hits.get_mut(key.as_str()),
                read.sections.get_mut(key.as_str()),
            )
        {
            let path_hash = hash_path(path);
            let position = loaded.base.find(&path_hash);
            if position.is_some() || loaded.overlay.contains_key(&path_hash) {
                let entry = FileCacheEntry {
                    device,
                    inode,
                    mtime_ns,
                    ctime_ns,
                    size,
                    chunk_refs,
                };
                match position {
                    Some(i) => loaded.base.set(i, entry),
                    None => {
                        loaded.overlay.insert(path_hash, entry);
                    }
                }
                // Last write wins, as with `insert_cache_hit`.
                debug_assert!(section.base.is_empty());
                section.overlay.remove(&path_hash);
                hits.hashes.push(path_hash);
                return;
            }
        }
        self.insert(path, device, inode, mtime_ns, ctime_ns, size, chunk_refs);
    }

    /// Complete the active **write**-cache sections after the walk, taking
    /// the loaded sections for the same roots out of the **read** cache
    /// `read` (whose lookups are deactivated).
    ///
    /// Each resulting section holds the loaded entries of its retained hits
    /// (for a re-read file, the entry `insert_reread` wrote over the loaded
    /// one) plus every entry inserted during the run, the latter winning on a
    /// shared key (`insert_cache_hit` and `insert_reread` remove earlier
    /// inserts, so a key in both was inserted after). That is exactly the
    /// section the previous re-insert-everything code built. Loaded entries
    /// of files that were neither retained hits nor re-read (deleted,
    /// excluded, changed under overlapping roots, skipped, or inserted
    /// instead) are dropped. Sections of `read` for other roots are left
    /// alone, and commit replaces exactly these keys via `merge_section`.
    ///
    /// Must run after the walk: it is the last reader of the loaded
    /// sections. A failed backup never saves the file cache, so `read`
    /// being depleted afterwards, or written over by `insert_reread`
    /// during the walk, only affects memory.
    ///
    /// The kept loaded entries stay in the loaded section's dense table,
    /// which becomes the write section's base; the inserts stay in its
    /// overlay.
    ///
    /// Returns the number of loaded entries carried over (a loaded key this
    /// run also inserted counts as inserted, not as carried over).
    pub(crate) fn absorb_read_sections(&mut self, read: &mut FileCache) -> usize {
        read.active_keys.clear();
        let mut retained_hits = std::mem::take(&mut self.retained_hits);
        let mut carried = 0;
        for key in &self.active_keys {
            let Some(section) = self.sections.get_mut(key) else {
                continue;
            };
            let loaded = read.sections.remove(key);
            let hits = retained_hits
                .remove(key)
                .map(|r| r.hashes)
                .unwrap_or_default();
            debug_assert!(section.base.is_empty());
            let inserted = std::mem::take(&mut section.overlay);
            let (base, overlay, n) = merge_retained(loaded, hits, inserted);
            carried += n;
            section.base = base;
            section.overlay = overlay;
        }
        carried
    }

    /// Check if the active section has an entry for this path.
    pub fn contains(&self, path: &str) -> bool {
        let Some(key) = self.find_section_key(path) else {
            return false;
        };
        let Some(section) = self.sections.get(key) else {
            return false;
        };
        section.slot(&hash_path(path)).is_some()
    }

    /// Finalize all active sections with a snapshot ID.
    /// Called on the **write** cache after the snapshot ID is generated.
    pub fn finalize_sections(&mut self, snapshot_id: SnapshotId) {
        for key in &self.active_keys {
            let section = self
                .sections
                .get_mut(key)
                .expect("finalize_sections: active key missing from sections");
            section.anchor_snapshot_id = snapshot_id;
        }
    }

    /// Extract all finalized active sections for merging into the persistent cache.
    pub fn take_active_sections(&mut self) -> Vec<(String, CacheSection)> {
        debug_assert!(
            self.retained_hits.values().all(|r| r.hashes.is_empty()),
            "take_active_sections: retained hits were never absorbed"
        );
        let keys = std::mem::take(&mut self.active_keys);
        keys.into_iter()
            .filter_map(|key| self.sections.remove(&key).map(|s| (key, s)))
            .collect()
    }

    /// Replace one section in the persistent cache, leaving others untouched.
    pub fn merge_section(&mut self, label: &str, section: CacheSection) {
        self.sections.insert(label.to_string(), section);
    }

    /// Remove sections whose anchor snapshot no longer exists.
    /// Returns the number of sections invalidated.
    pub fn invalidate_missing_snapshots(&mut self, exists: &dyn Fn(&SnapshotId) -> bool) -> usize {
        self.invalidate_missing_snapshots_collect(exists).len()
    }

    /// [`Self::invalidate_missing_snapshots`], returning the anchors of the
    /// removed sections (what a merged save must not take back from another
    /// process's copy, see `Repo::save_file_cache_if_dirty`).
    pub(crate) fn invalidate_missing_snapshots_collect(
        &mut self,
        exists: &dyn Fn(&SnapshotId) -> bool,
    ) -> Vec<SnapshotId> {
        let mut removed = Vec::new();
        self.sections.retain(|_label, section| {
            let keep = exists(&section.anchor_snapshot_id);
            if !keep {
                removed.push(section.anchor_snapshot_id);
            }
            keep
        });
        removed
    }

    /// Keep only the sections whose key is in `keys`: before a merged save,
    /// the copies of the sections this process did not write are stale (the
    /// disk holds the other process's current ones).
    pub(crate) fn retain_sections_in(&mut self, keys: &BTreeSet<String>) {
        self.sections.retain(|key, _| keys.contains(key));
    }

    /// Take over the sections of `other` (another process's saved copy,
    /// decoded without the sections this process wrote), except those
    /// anchored at a snapshot this process invalidated. Returns how many
    /// were taken.
    pub(crate) fn adopt_sections(
        &mut self,
        other: FileCache,
        dropped: &HashSet<SnapshotId>,
    ) -> usize {
        let mut adopted = 0;
        for (key, section) in other.sections {
            if dropped.contains(&section.anchor_snapshot_id) {
                continue;
            }
            self.sections.insert(key, section);
            adopted += 1;
        }
        adopted
    }

    /// The section keys, in order (tests).
    #[cfg(test)]
    pub(crate) fn section_keys(&self) -> Vec<String> {
        self.sections.keys().cloned().collect()
    }

    /// The anchor of the section for `root` (tests).
    #[cfg(test)]
    pub(crate) fn section_anchor(&self, root: &str) -> Option<SnapshotId> {
        self.sections.get(root).map(|s| s.anchor_snapshot_id)
    }

    /// Return a human-readable reason why sections are missing for some roots.
    /// Returns `None` if all canonicalized roots have matching sections.
    pub fn diagnose_sections(&self, roots: &[String]) -> Option<String> {
        let missing: Vec<&str> = roots
            .iter()
            .filter(|root| !self.sections.contains_key(root.as_str()))
            .map(|root| root.as_str())
            .collect();
        if missing.is_empty() {
            None
        } else {
            Some(format!(
                "no section for paths {:?} (available sections: {})",
                missing,
                self.sections.len()
            ))
        }
    }

    /// Entry count for the section matching `root`, or 0 if absent.
    pub fn section_len(&self, root: &str) -> usize {
        self.sections.get(root).map_or(0, CacheSection::len)
    }

    /// Total entries across all sections.
    pub fn len(&self) -> usize {
        self.sections.values().map(CacheSection::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.sections.values().all(CacheSection::is_empty)
    }

    /// Minimum plaintext bytes per serialized entry. Used as a post-decode
    /// plausibility ratio (16-byte key + metadata ≥ ~40 bytes).
    const MIN_BYTES_PER_ENTRY: usize = 40;

    /// Decode from msgpack plaintext. Old format (flat HashMap) and bogus
    /// input collapse to an empty cache so the one-time migration path is
    /// non-fatal.
    ///
    /// Thin wrapper over the private `decode_from_plaintext_outcome` helper
    /// for callers that only need a `FileCache` and can treat rejected and
    /// malformed input alike as "start fresh".
    pub fn decode_from_plaintext(plaintext: &[u8]) -> Result<Self> {
        Ok(match Self::decode_from_plaintext_outcome(plaintext) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { .. } | CacheDecode::Malformed { .. } => Self::new(),
        })
    }

    /// [`Self::decode_from_plaintext`] without building the sections named in
    /// `skip` (the decode of a merged save); exposed for the fuzz target.
    #[doc(hidden)]
    pub fn decode_from_plaintext_skipping(plaintext: &[u8], skip: &BTreeSet<String>) -> Self {
        match Self::decode_from_plaintext_outcome_except(plaintext, Some(skip)) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { .. } | CacheDecode::Malformed { .. } => Self::new(),
        }
    }

    /// Structured decode: lets callers distinguish "decoded fine" from
    /// "rejected to empty" from "malformed input", so log sites aren't
    /// forced to claim every empty cache was legitimately empty.
    ///
    /// The v2 plaintext layout is
    /// `[FORMAT_VERSION_BYTE][compress_stream_zstd(msgpack)]`. Legacy v1
    /// blobs, truncated plaintext, or any future version we don't recognise
    /// all route through `Malformed` and collapse to an empty cache — the
    /// same UX as cache corruption today.
    ///
    /// The ratio check below runs *after* decoding has already allocated,
    /// so it doesn't prevent allocation — it only
    /// catches msgpack containers whose inflated length headers rmp_serde
    /// happened to fill with garbage.
    fn decode_from_plaintext_outcome(plaintext: &[u8]) -> CacheDecode {
        Self::decode_from_plaintext_outcome_except(plaintext, None)
    }

    /// [`Self::decode_from_plaintext_outcome`]; with `skip`, the sections
    /// named in it are consumed without being built (`CacheExcept`).
    fn decode_from_plaintext_outcome_except(
        plaintext: &[u8],
        skip: Option<&BTreeSet<String>>,
    ) -> CacheDecode {
        let Some((&first, rest)) = plaintext.split_first() else {
            return CacheDecode::Malformed {
                error: "empty plaintext".into(),
            };
        };
        if first == LEGACY_BLAKE2B_FORMAT_BYTE {
            return CacheDecode::Rejected {
                reason: "pre-BLAKE3 path keys",
            };
        }
        if first != FORMAT_VERSION_BYTE {
            return CacheDecode::Malformed {
                error: format!("unrecognised filecache format byte 0x{first:02x}"),
            };
        }
        // Decode straight out of the zstd stream: the decompressed msgpack
        // (larger than the cache itself) is never materialized.
        let decoded = match skip {
            None => compress::decode_metadata_msgpack::<FileCache>(rest),
            Some(skip) => compress::decode_metadata_msgpack_seed(rest, CacheExcept { skip }),
        };
        match decoded {
            Ok((cache, raw_len)) => {
                let max_entries =
                    usize::try_from(raw_len).unwrap_or(usize::MAX) / Self::MIN_BYTES_PER_ENTRY;
                if cache.len() > max_entries {
                    return CacheDecode::Rejected {
                        reason: "entry count exceeds plausible ratio",
                    };
                }
                CacheDecode::Loaded(cache)
            }
            Err(e) => CacheDecode::Malformed {
                error: e.to_string(),
            },
        }
    }

    /// Return the local filesystem path for the cache file.
    pub(crate) fn cache_path(repo_id: &[u8], cache_dir_override: Option<&Path>) -> Option<PathBuf> {
        repo_cache_dir(repo_id, cache_dir_override).map(|d| d.join("filecache"))
    }

    /// Load the file cache from local disk. Returns an empty cache if the
    /// file doesn't exist or can't be read (backward-compatible).
    pub fn load(
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> Self {
        Self::load_stamped(repo_id, crypto, cache_dir_override).0
    }

    /// [`Self::load`], with the stamp of the file as loaded (None: no file).
    /// The file is stat'ed **before** it is read: a replacement between the
    /// two makes the stamp older than the content, so the next save merges
    /// needlessly, never loses.
    pub(crate) fn load_stamped(
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> (Self, Option<FileCacheStamp>) {
        let Some(path) = Self::cache_path(repo_id, cache_dir_override) else {
            return (Self::new(), None);
        };
        let stamp = FileCacheStamp::of(&path);
        let Some(plaintext) = Self::read_plaintext(&path, crypto) else {
            return (Self::new(), stamp);
        };
        (Self::decode_logged(&path, &plaintext), stamp)
    }

    /// The plaintext of the cache at `path` as another process saved it
    /// (still compressed), when it reads, decrypts and carries this binary's
    /// format byte; None (logged) otherwise. A merged save checks this
    /// before it drops anything, so a file it cannot merge (another
    /// binary's format, garbage) leaves this process's copy whole.
    pub(crate) fn read_mergeable(path: &Path, crypto: &dyn CryptoEngine) -> Option<Vec<u8>> {
        let plaintext = Self::read_plaintext(path, crypto)?;
        match plaintext.first() {
            Some(&FORMAT_VERSION_BYTE) => Some(plaintext),
            first => {
                warn!(
                    path = %path.display(),
                    format_byte = ?first,
                    "file cache on disk has another format; not merged"
                );
                None
            }
        }
    }

    /// The plaintext [`Self::read_mergeable`] returned for `path`, decoded
    /// without the sections named in `skip` (never built: the caller is about
    /// to replace them). Empty when the decode fails.
    pub(crate) fn decode_except(path: &Path, plaintext: &[u8], skip: &BTreeSet<String>) -> Self {
        match Self::decode_from_plaintext_outcome_except(plaintext, Some(skip)) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { reason } => {
                info!(path = %path.display(), reason, "file cache on disk rejected; not merged");
                Self::new()
            }
            CacheDecode::Malformed { error } => {
                warn!(path = %path.display(), error, "file cache on disk cannot be decoded; not merged");
                Self::new()
            }
        }
    }

    /// The decrypted plaintext of the cache file; None (logged) when it is
    /// absent or does not decrypt.
    fn read_plaintext(path: &Path, crypto: &dyn CryptoEngine) -> Option<Vec<u8>> {
        let data = match std::fs::read(path) {
            Ok(d) => d,
            Err(_) => {
                debug!(path = %path.display(), "file cache: no cache file on disk, starting fresh");
                return None;
            }
        };
        match unpack_object_expect_with_context(&data, ObjectType::FileCache, b"filecache", crypto)
        {
            Ok(pt) => Some(pt),
            Err(e) => {
                warn!(path = %path.display(), error = %e, "file cache: failed to decrypt (stale or corrupt cache file?), starting fresh");
                None
            }
        }
    }

    /// Decode `plaintext` read from `path`, logging the outcome as
    /// [`Self::load`] does.
    fn decode_logged(path: &Path, plaintext: &[u8]) -> Self {
        match Self::decode_from_plaintext_outcome(plaintext) {
            CacheDecode::Loaded(cache) => {
                let total_entries = cache.len();
                info!(
                    sections = cache.sections.len(),
                    entries = total_entries,
                    "file cache loaded from disk"
                );
                for (key, section) in &cache.sections {
                    info!(
                        key,
                        anchor = %hex::encode(&section.anchor_snapshot_id.as_bytes()[..8]),
                        entries = section.len(),
                        "file cache section"
                    );
                }
                cache
            }
            CacheDecode::Rejected { reason } => {
                info!(
                    path = %path.display(),
                    plaintext_bytes = plaintext.len(),
                    reason,
                    "file cache rejected, starting fresh"
                );
                Self::new()
            }
            CacheDecode::Malformed { error } => {
                warn!(
                    path = %path.display(),
                    plaintext_bytes = plaintext.len(),
                    error,
                    "file cache: failed to deserialize (corrupt or legacy format?), starting fresh"
                );
                Self::new()
            }
        }
    }

    /// Save the file cache to local disk.
    pub fn save(
        &self,
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> Result<()> {
        let Some(path) = Self::cache_path(repo_id, cache_dir_override) else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let estimated = self.len().saturating_mul(120);
        let packed = pack_object_streaming_with_context(
            ObjectType::FileCache,
            b"filecache",
            estimated,
            crypto,
            |buf| {
                buf.push(FORMAT_VERSION_BYTE);
                compress::compress_stream_zstd(buf, 3, |encoder| {
                    rmp_serde::encode::write(encoder, self)?;
                    Ok(())
                })
            },
        )?;
        debug!(
            entries = self.len(),
            sections = self.sections.len(),
            estimated_bytes = estimated,
            actual_bytes = packed.len(),
            "file cache serialized"
        );
        atomic_write(&path, &packed)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Parent reuse index — runtime-only cold-start fallback
// ---------------------------------------------------------------------------

use crate::snapshot::item::{Item, ItemType};

/// Runtime-only reuse index built from the latest matching snapshot.
/// Not persisted. Used as fallback when no valid local cache section exists.
pub struct ParentReuseIndex {
    entries: HashMap<PathHash, ParentEntry>,
}

struct ParentEntry {
    mtime_ns: i64,
    ctime_ns: i64,
    size: u64,
    chunk_refs: CachedChunks,
}

/// Root emission policy for a single parent-reuse source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParentReusePolicy {
    /// Descendants are emitted relative to `abs_root`; no synthetic root entry
    /// is present in the snapshot.
    SkipRoot,
    /// Snapshot paths are prefixed with `prefix`; when the item path equals
    /// `prefix` exactly, the "remainder" is empty (file source). The `prefix`
    /// may be multi-component (e.g. `var/lib/machines/base/etc`).
    EmitRoot { prefix: String },
}

/// One root plus its policy, used to invert snapshot item paths back into
/// filesystem absolute paths at parent-reuse time.
#[derive(Debug, Clone)]
pub struct ParentReuseRoot {
    pub abs_root: String,
    pub policy: ParentReusePolicy,
}

impl ParentReuseRoot {
    fn invert(&self, item_path: &str) -> Option<PathBuf> {
        match &self.policy {
            ParentReusePolicy::SkipRoot => Some(Path::new(&self.abs_root).join(item_path)),
            ParentReusePolicy::EmitRoot { prefix } => {
                if item_path == prefix {
                    Some(PathBuf::from(&self.abs_root))
                } else {
                    item_path
                        .strip_prefix(prefix.as_str())
                        .and_then(|r| r.strip_prefix('/'))
                        .map(|rest| Path::new(&self.abs_root).join(rest))
                }
            }
        }
    }
}

/// Incremental builder for `ParentReuseIndex`.
///
/// Fed items one at a time inside a streaming callback. Call `finish()` to
/// obtain the index if the legacy gate was never tripped.
pub struct ParentReuseBuilder {
    entries: HashMap<PathHash, ParentEntry>,
    roots: Vec<ParentReuseRoot>,
    /// Set to true when a filesystem file lacks ctime (legacy gate).
    legacy_abort: bool,
}

impl ParentReuseBuilder {
    /// Create a builder from a list of `ParentReuseRoot`s. Each root carries
    /// the canonical filesystem root plus its emission policy, so inversion
    /// is uniform across SkipRoot / EmitRoot / EmitRoot-with-empty-remainder
    /// cases. Nested canonical roots and equal prefixes are rejected at
    /// source resolution, so first-match traversal is unambiguous here.
    pub fn new(roots: Vec<ParentReuseRoot>) -> Self {
        Self {
            entries: HashMap::new(),
            roots,
            legacy_abort: false,
        }
    }

    /// Feed a single item. Takes ownership to avoid cloning chunk_refs.
    /// Returns `false` if the legacy gate was tripped (caller may stop early).
    pub fn push(&mut self, item: Item) -> bool {
        if self.legacy_abort {
            return false;
        }
        if item.entry_type != ItemType::RegularFile {
            return true;
        }
        if item.path.starts_with("vykar-dumps/") {
            return true;
        }
        // Non-UTF8 paths are keyed lossily here, so a raw item could collide
        // with a different file (the U+FFFD case). Never index raw items; their
        // lookups are bypassed too (see `resolve_cache_hit`'s `raw_path`).
        if item.has_raw_path() {
            return true;
        }
        let Some(ctime_ns) = item.ctime else {
            self.legacy_abort = true;
            return false;
        };

        let abs_path = reconstruct_abs_path(&item.path, &self.roots);
        let cached = CachedChunks::from_owned_chunk_refs(item.chunks);
        self.entries.insert(
            hash_path(&abs_path),
            ParentEntry {
                mtime_ns: item.mtime,
                ctime_ns,
                size: item.size,
                chunk_refs: cached,
            },
        );
        true
    }

    /// Consume the builder and return the index, or `None` if the legacy gate
    /// was tripped.
    pub fn finish(self) -> Option<ParentReuseIndex> {
        if self.legacy_abort {
            None
        } else {
            Some(ParentReuseIndex {
                entries: self.entries,
            })
        }
    }
}

impl ParentReuseIndex {
    /// Look up a file in the parent index. Matches on (path, size, mtime, ctime).
    /// No device/inode check (not available in snapshots).
    pub fn lookup(
        &self,
        abs_path: &str,
        size: u64,
        mtime_ns: i64,
        ctime_ns: i64,
    ) -> Option<CachedChunks> {
        let entry = self.entries.get(&hash_path(abs_path))?;
        if entry.size == size && entry.mtime_ns == mtime_ns && entry.ctime_ns == ctime_ns {
            Some(entry.chunk_refs.clone())
        } else {
            None
        }
    }

    /// Look up a dataless (macOS FileProvider placeholder) file. Matches on
    /// `(path_hash, size, mtime)` and intentionally **ignores ctime** because
    /// `SF_DATALESS` flag toggles bump ctime even when the logical content is
    /// unchanged; ctime is unreliable across hydration transitions.
    ///
    /// Used so a previously backed-up file that has since become dataless
    /// continues to flow into subsequent snapshots without re-reading the
    /// (now placeholder) bytes.
    ///
    /// # Identity caveat
    ///
    /// This identity is weaker than the warm-cache check in
    /// [`FileCache::lookup_dataless`], which adds device+inode. The failure
    /// mode this does not catch: a placeholder swapped in at the same path
    /// with an identical `(size, mtime)` triple inherits the previous file's
    /// chunks. Adding inode would require a snapshot wire-format change
    /// (snapshot `Item` does not carry inode) and is out of scope.
    ///
    /// The exposure surface is narrow because this path is only hit on a
    /// cold start where the local file cache section is invalid; warm-cache
    /// dataless lookups go through the stronger
    /// `(device, inode, size, mtime)` check first.
    pub fn lookup_dataless(
        &self,
        abs_path: &str,
        size: u64,
        mtime_ns: i64,
    ) -> Option<CachedChunks> {
        let entry = self.entries.get(&hash_path(abs_path))?;
        if entry.size == size && entry.mtime_ns == mtime_ns {
            Some(entry.chunk_refs.clone())
        } else {
            None
        }
    }
}

/// Reconstruct the absolute path that the walker will use for cache lookups,
/// given a snapshot item path and a list of `ParentReuseRoot`s. Returns the
/// first root that matches — equal prefixes and nested canonical roots are
/// rejected up front at source resolution, so first-match is unambiguous for
/// current snapshots.
///
/// Uses `Path::join` + `to_string_lossy` to produce the same string form
/// as the walker's `abs_path.to_string_lossy()`.
fn reconstruct_abs_path(item_path: &str, roots: &[ParentReuseRoot]) -> String {
    for root in roots {
        if let Some(abs) = root.invert(item_path) {
            return abs.to_string_lossy().to_string();
        }
    }
    item_path.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_types::chunk_id::ChunkId;

    /// Build an absolute path string using OS-native separators, matching what
    /// `Path::join` (and therefore `reconstruct_abs_path`) produces.
    fn native_join(root: &str, rel: &str) -> String {
        Path::new(root).join(rel).to_string_lossy().to_string()
    }

    fn sample_chunk_refs() -> CachedChunks {
        CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0xAA; 32]),
            size: 1024,
        })
    }

    /// Raw Vec variant for constructing `Item` structs in tests.
    fn sample_chunk_refs_vec() -> Vec<ChunkRef> {
        vec![ChunkRef {
            id: ChunkId::from_bytes([0xAA; 32]),
            size: 1024,
            csize: 512,
        }]
    }

    /// Encode a cache to the v2 plaintext layout used on disk, without
    /// encryption. Used by the persistence-roundtrip tests that want to
    /// exercise `decode_from_plaintext_outcome` without spinning up a
    /// `CryptoEngine`.
    fn encode_plaintext_v2(cache: &FileCache) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(FORMAT_VERSION_BYTE);
        crate::compress::compress_stream_zstd(&mut buf, 3, |enc| {
            rmp_serde::encode::write(enc, cache)?;
            Ok(())
        })
        .unwrap();
        buf
    }

    /// Fill all 32 bytes of a ChunkId with a splitmix64 stream seeded
    /// from `i`. A weaker pattern (only populating the lower half)
    /// makes the test look artificially good — zstd compresses the
    /// run of zeroes in the upper 16 B, understating bytes/entry.
    fn random_id(i: u32) -> ChunkId {
        let mut out = [0u8; 32];
        let mut x = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
        for chunk in out.chunks_mut(8) {
            x = x
                .wrapping_add(0x9E37_79B9_7F4A_7C15)
                .wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x ^= x >> 30;
            x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^= x >> 27;
            chunk.copy_from_slice(&x.to_le_bytes());
        }
        ChunkId::from_bytes(out)
    }

    /// Helper to build a Vec<String> from path literals.
    fn roots(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    /// Sections /a, /b, /c, each with one entry and its own anchor.
    fn three_sections() -> FileCache {
        let mut cache = FileCache::new();
        for (i, root) in ["/a", "/b", "/c"].into_iter().enumerate() {
            let mut write = FileCache::new();
            write.begin_sections(&roots(&[root]), &[0]);
            write.insert(&format!("{root}/f"), 1, 1, 1, 1, 1, sample_chunk_refs());
            write.finalize_sections(SnapshotId::from_bytes([i as u8 + 1; 32]));
            for (key, section) in write.take_active_sections() {
                cache.merge_section(&key, section);
            }
        }
        cache
    }

    fn decoded_except(plaintext: &[u8], skip: &[&str]) -> FileCache {
        let skip: BTreeSet<String> = skip.iter().map(|s| s.to_string()).collect();
        match FileCache::decode_from_plaintext_outcome_except(plaintext, Some(&skip)) {
            CacheDecode::Loaded(cache) => cache,
            _ => panic!("not loaded"),
        }
    }

    #[test]
    fn decode_except_skips_named_sections() {
        let plaintext = encode_plaintext_v2(&three_sections());
        let cache = decoded_except(&plaintext, &["/b"]);
        assert_eq!(
            cache.section_keys(),
            vec!["/a".to_string(), "/c".to_string()]
        );
        assert_eq!(cache.section_len("/a"), 1);
        assert_eq!(
            cache.section_anchor("/c"),
            Some(SnapshotId::from_bytes([3; 32]))
        );
        // Skipping nothing decodes what the derived decode does.
        let all = decoded_except(&plaintext, &[]);
        let derived = FileCache::decode_from_plaintext(&plaintext).unwrap();
        assert_eq!(all.section_keys(), derived.section_keys());
        assert_eq!(all.len(), derived.len());

        // The map form of the struct (field names) decodes too.
        let mut named = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut named, 3, |enc| {
            three_sections().serialize(&mut rmp_serde::Serializer::new(enc).with_struct_map())?;
            Ok(())
        })
        .unwrap();
        let cache = decoded_except(&named, &["/a", "/c"]);
        assert_eq!(cache.section_keys(), vec!["/b".to_string()]);

        // A malformed or absent file is not mergeable; a stream that fails
        // mid-decode contributes nothing.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("filecache");
        std::fs::write(&path, b"not a file cache").unwrap();
        let crypto = vykar_crypto::testing::DeterministicEngine::new(
            crate::testutil::chunk_hasher_for([0xAA; 32]),
        );
        assert!(FileCache::read_mergeable(&path, &crypto).is_none());
        assert!(FileCache::read_mergeable(&dir.path().join("absent"), &crypto).is_none());
        let truncated = &plaintext[..plaintext.len() / 2];
        assert!(FileCache::decode_except(&path, truncated, &BTreeSet::new()).is_empty());
    }

    #[test]
    fn section_based_insert_and_lookup() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 1);
    }

    #[test]
    fn lookup_requires_active_section() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        // Activate a different path — should not find the entry.
        assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
        let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
        assert!(result.is_none());

        // Switch back — should find it again.
        assert!(cache.activate_for_walk_roots(&roots(&["/tmp"])));
        let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
        assert!(result.is_some());
    }

    #[test]
    fn lookup_miss_wrong_path() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/other.txt", 1, 1000, 1234567890, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_miss_changed_mtime() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 1, 1000, 9999999999, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_miss_changed_ctime() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 9999999999, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_miss_changed_size() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 8192);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_miss_changed_inode() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 1, 2000, 1234567890, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_miss_changed_device() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup("/tmp/test.txt", 2, 1000, 1234567890, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_ignores_ctime() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        // (device, inode, mtime, size) match — ctime difference must be
        // ignored, since SF_DATALESS toggles bump ctime.
        let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 4096);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 1);
    }

    #[test]
    fn lookup_dataless_miss_changed_size() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 8192);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_miss_changed_mtime() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 9999999999, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_miss_changed_inode() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        // Inode change must miss — the placeholder is a different on-disk
        // inode even if path/size/mtime collide.
        let result = cache.lookup_dataless("/tmp/test.txt", 1, 2000, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_miss_changed_device() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        // Device change must miss — same inode number on a different device
        // is a different file.
        let result = cache.lookup_dataless("/tmp/test.txt", 2, 1000, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_miss_unknown_path() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        let result = cache.lookup_dataless("/tmp/other.txt", 1, 1000, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn lookup_dataless_miss_no_active_section() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );

        // Activating an unrelated path leaves no section matching /tmp.
        assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
        let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 4096);
        assert!(result.is_none());
    }

    #[test]
    fn insert_overwrites_existing() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );
        cache.insert(
            "/tmp/test.txt",
            1,
            1000,
            9999999999,
            9999999999,
            8192,
            CachedChunks::from_vec(Vec::new()),
        );

        assert_eq!(cache.len(), 1);
        assert!(
            cache
                .lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096)
                .is_none()
        );
        assert!(
            cache
                .lookup("/tmp/test.txt", 1, 1000, 9999999999, 9999999999, 8192)
                .is_some()
        );
    }

    #[test]
    fn empty_cache() {
        let cache = FileCache::new();
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn independent_sections() {
        let mut cache = FileCache::new();

        cache.begin_sections(&roots(&["/a"]), &[0]);
        cache.insert("/a/file.txt", 1, 100, 111, 111, 4096, sample_chunk_refs());

        cache.begin_sections(&roots(&["/b"]), &[0]);
        cache.insert("/b/file.txt", 1, 200, 222, 222, 8192, sample_chunk_refs());

        // Looking up in /b should not find /a's entry.
        assert!(
            cache
                .lookup("/a/file.txt", 1, 100, 111, 111, 4096)
                .is_none()
        );
        assert!(
            cache
                .lookup("/b/file.txt", 1, 200, 222, 222, 8192)
                .is_some()
        );

        // Switch to /a.
        assert!(cache.activate_for_walk_roots(&roots(&["/a"])));
        assert!(
            cache
                .lookup("/a/file.txt", 1, 100, 111, 111, 4096)
                .is_some()
        );
        assert!(
            cache
                .lookup("/b/file.txt", 1, 200, 222, 222, 8192)
                .is_none()
        );

        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn invalidate_missing_snapshots() {
        let mut cache = FileCache::new();
        let id_a = SnapshotId::from_bytes([0xAA; 32]);
        let id_b = SnapshotId::from_bytes([0xBB; 32]);

        let key_a = "/a".to_string();
        let key_b = "/b".to_string();
        cache
            .sections
            .insert(key_a.clone(), CacheSection::new_empty(id_a));
        cache
            .sections
            .insert(key_b.clone(), CacheSection::new_empty(id_b));

        // Only id_a exists — id_b's section should be invalidated.
        let removed = cache.invalidate_missing_snapshots(&|id| *id == id_a);
        assert_eq!(removed, 1);
        assert!(cache.sections.contains_key(&key_a));
        assert!(!cache.sections.contains_key(&key_b));
    }

    #[test]
    fn activate_for_walk_roots_finds_sections() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data", "/config"]), &[0, 0]);
        cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

        // Both paths activate.
        assert!(cache.activate_for_walk_roots(&roots(&["/data", "/config"])));
        // Subset activates (all requested roots found).
        assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
        // Superset returns false (not all found), but partial activation works.
        assert!(!cache.activate_for_walk_roots(&roots(&["/data", "/config", "/other"])));
        // Unrelated paths do not match.
        assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
    }

    #[test]
    fn activate_for_walk_roots_is_label_independent() {
        // Sections are keyed by canonicalized paths, not label.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data"]), &[0]);
        cache.insert("/data/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x22; 32]));

        // Activate by the same path (regardless of what label was used).
        assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
        assert!(cache.lookup("/data/a.txt", 1, 1, 1, 1, 100).is_some());
    }

    #[test]
    fn merge_section_replaces_only_target() {
        let mut cache = FileCache::new();
        let id_a = SnapshotId::from_bytes([0xAA; 32]);
        let id_b = SnapshotId::from_bytes([0xBB; 32]);

        let key_a = "/a".to_string();
        let key_b = "/b".to_string();
        cache
            .sections
            .insert(key_a.clone(), CacheSection::new_empty(id_a));

        let new_section = CacheSection::new_empty(id_b);
        cache.merge_section(&key_b, new_section);

        assert_eq!(cache.sections.len(), 2);
        assert!(cache.sections.contains_key(&key_a));
        assert!(cache.sections.contains_key(&key_b));
    }

    #[test]
    fn merge_section_overwrites_same_paths() {
        let mut cache = FileCache::new();
        let id_old = SnapshotId::from_bytes([0xAA; 32]);
        let id_new = SnapshotId::from_bytes([0xBB; 32]);
        let key = "/data".to_string();

        cache
            .sections
            .insert(key.clone(), CacheSection::new_empty(id_old));

        let new_section = CacheSection::new_empty(id_new);
        cache.merge_section(&key, new_section);

        // Only one section — natural key overwrite, no duplicates.
        assert_eq!(cache.sections.len(), 1);
        assert_eq!(cache.sections[&key].anchor_snapshot_id, id_new);
    }

    #[test]
    fn take_active_sections() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/src"]), &[0]);
        cache.insert("/src/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x42; 32]));

        let taken = cache.take_active_sections();
        assert_eq!(taken.len(), 1);
        let (key, section) = &taken[0];
        assert_eq!(key, "/src");
        assert_eq!(section.len(), 1);
        assert_eq!(
            section.anchor_snapshot_id,
            SnapshotId::from_bytes([0x42; 32])
        );
        assert!(cache.sections.is_empty());
    }

    #[test]
    fn absorb_moves_only_the_backed_up_roots_out_of_the_read_cache() {
        // Read cache with sections /a, /b; this run backs up /a and /new.
        // Built by `insert`, so its entries are in the overlay: this covers
        // `merge_retained`'s loaded-overlay branch. A loaded section from
        // disk (base only) is covered by `reread_writes_over_the_dense_base`,
        // `later_insert_drops_the_base_copy` and the decoded variant of
        // `retained_hits_match_reinsert_randomized`.
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        read.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        read.insert("/a/g.txt", 1, 2, 2, 2, 100, sample_chunk_refs());
        read.insert("/b/h.txt", 1, 3, 3, 3, 200, sample_chunk_refs());
        read.finalize_sections(SnapshotId::from_bytes([0x42; 32]));
        read.activate_for_walk_roots(&roots(&["/a", "/new"]));

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a", "/new"]), &[2, 0]);
        let (chunks, hit) = read
            .lookup_retainable("/a/f.txt", 1, 1, 1, 1, 100)
            .expect("unchanged file hits");
        write.insert_cache_hit("/a/f.txt", Some(hit), 1, 1, 1, 1, 100, chunks);
        // The hit is only recorded, not copied.
        assert_eq!(write.section_len("/a"), 0);
        write.insert("/new/n.txt", 1, 9, 9, 9, 10, sample_chunk_refs());

        assert_eq!(write.absorb_read_sections(&mut read), 1);
        // /a/g.txt was not walked (deleted): gone. /a/f.txt carried over.
        assert_eq!(write.section_len("/a"), 1);
        assert!(section_has(&write, "/a", "/a/f.txt"));
        assert_eq!(write.section_len("/new"), 1);
        // Read cache: /a moved out, /b (not part of this run) kept, lookups off.
        assert!(!read.sections.contains_key("/a"));
        assert_eq!(read.section_len("/b"), 1);
        assert!(read.lookup("/b/h.txt", 1, 3, 3, 3, 200).is_none());

        write.finalize_sections(SnapshotId::from_bytes([0x43; 32]));
        let taken = write.take_active_sections();
        assert_eq!(taken.len(), 2);
        assert!(
            taken
                .iter()
                .all(|(_, s)| s.anchor_snapshot_id == SnapshotId::from_bytes([0x43; 32]))
        );
    }

    /// Comparable view of a section: key -> every stored field.
    type SectionView = BTreeMap<PathHash, (u64, u64, i64, i64, u64, Vec<CachedChunkRef>)>;

    fn section_view(cache: &FileCache, key: &str) -> Option<SectionView> {
        cache.sections.get(key).map(|s| {
            s.iter_entries()
                .into_iter()
                .map(|(k, e)| {
                    (
                        k,
                        (
                            e.device,
                            e.inode,
                            e.mtime_ns,
                            e.ctime_ns,
                            e.size,
                            e.chunk_refs.as_slice().to_vec(),
                        ),
                    )
                })
                .collect()
        })
    }

    /// The entry `cache` holds for `path` in section `root`, in its base or
    /// its overlay.
    fn section_entry(cache: &FileCache, root: &str, path: &str) -> Option<FileCacheEntry> {
        let section = cache.sections.get(root)?;
        match section.slot(&hash_path(path))? {
            Slot::Overlay(e) => Some(e.clone()),
            Slot::Base(i) => Some(section.base.entry(i)),
        }
    }

    fn section_has(cache: &FileCache, root: &str, path: &str) -> bool {
        section_entry(cache, root, path).is_some()
    }

    /// Deterministic xorshift so a failure reproduces from the printed seed.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn random_refs(rng: &mut Rng) -> CachedChunks {
        let n = 1 + rng.below(3) as usize;
        CachedChunks::from_vec(
            (0..n)
                .map(|_| {
                    let mut id = [0u8; 32];
                    id[..8].copy_from_slice(&rng.next().to_le_bytes());
                    CachedChunkRef {
                        id: ChunkId::from_bytes(id),
                        size: rng.below(1 << 20) as u32,
                    }
                })
                .collect(),
        )
    }

    /// One file's metadata as the walk sees it.
    #[derive(Clone)]
    struct Meta {
        device: u64,
        inode: u64,
        mtime_ns: i64,
        ctime_ns: i64,
        size: u64,
    }

    /// The metadata of the read cache's entry for `path` as its lookups
    /// see it now (`insert_reread` may have written over the loaded one).
    fn read_meta(read: &FileCache, path: &str) -> Option<Meta> {
        let key = read.find_section_key(path)?;
        let section = read.sections.get(key)?;
        let e = section.meta_of(&section.slot(&hash_path(path))?);
        Some(Meta {
            device: e.device,
            inode: e.inode,
            mtime_ns: e.mtime_ns,
            ctime_ns: e.ctime_ns,
            size: e.size,
        })
    }

    /// Where the entries of the read cache in
    /// [`check_retained_matches_reinsert`] live.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum ReadShape {
        /// Built in memory by `insert`: overlay only.
        Built,
        /// Round-tripped through the encoding: base only, as in a backup.
        Decoded,
        /// Decoded, then inserted into: both a base and an overlay, the
        /// shape `merge_section` can leave on a handle that runs a second
        /// backup.
        DecodedWithOverlay,
    }

    /// Feed one randomized backup walk over a loaded cache through both the
    /// previous code path (every walked file, hit or not, `insert`ed into a
    /// fresh write cache; loaded sections dropped afterwards) and the
    /// retained-hit path (`insert_cache_hit` and `insert_reread` +
    /// `absorb_read_sections`). The sections must be identical field by
    /// field for every root.
    ///
    /// `shape` picks where the read cache's entries live (see [`ReadShape`]).
    fn check_retained_matches_reinsert(
        seed: u64,
        read_roots: &[&str],
        walk_roots: &[&str],
        shape: ReadShape,
    ) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let walk_roots = roots(walk_roots);
        // Paths under each walk root (overlapping roots share some).
        let mut paths: Vec<String> = Vec::new();
        for (r, root) in walk_roots.iter().enumerate() {
            let root = root.trim_end_matches('/');
            for i in 0..40 {
                paths.push(format!("{root}/f{r}_{i}"));
            }
        }
        paths.sort();
        paths.dedup();

        // Loaded cache: a section per `read_roots`, plus one for a root this
        // run does not back up.
        let mut all_read_roots = roots(read_roots);
        all_read_roots.push("/other".into());
        let mut read = FileCache::new();
        read.begin_sections(&all_read_roots, &vec![0; all_read_roots.len()]);
        for path in &paths {
            let p = Path::new(path);
            if !read.active_keys.iter().any(|k| p.starts_with(k)) || rng.below(5) == 0 {
                continue; // no loaded entry: a new file
            }
            let m = Meta {
                device: 1 + rng.below(2),
                inode: rng.next(),
                mtime_ns: rng.next() as i64,
                ctime_ns: rng.next() as i64,
                size: 1 + rng.below(1 << 30),
            };
            let refs = random_refs(&mut rng);
            read.insert(
                path, m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size, refs,
            );
        }
        read.insert("/other/x", 1, 1, 1, 1, 1, sample_chunk_refs());
        read.finalize_sections(SnapshotId::from_bytes([0x10; 32]));
        // Round-trip so the read cache is a loaded one, as in a backup.
        if shape != ReadShape::Built {
            read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
            assert!(read.sections.values().all(|s| s.overlay.is_empty()));
        }
        if shape == ReadShape::DecodedWithOverlay {
            // Insert into the loaded sections, as a second backup on the
            // same handle does after `merge_section`: a loaded path is
            // written over in the base, a new path (walked or not) goes to
            // the overlay.
            read.activate_for_walk_roots(&all_read_roots);
            let extra: Vec<String> = all_read_roots
                .iter()
                .flat_map(|root| {
                    let root = root.trim_end_matches('/');
                    (0..5).map(move |i| format!("{root}/extra{i}"))
                })
                .collect();
            for path in paths.iter().chain(&extra) {
                let p = Path::new(path);
                if !read.active_keys.iter().any(|k| p.starts_with(k)) || rng.below(3) != 0 {
                    continue;
                }
                let refs = random_refs(&mut rng);
                let (d, i, mt, ct) = (1 + rng.below(2), rng.next(), rng.next() as i64, 0);
                read.insert(path, d, i, mt, ct, 1 + rng.below(1 << 30), refs);
            }
            for (key, s) in &read.sections {
                if key != "/other" {
                    assert!(
                        !s.base.is_empty() && !s.overlay.is_empty(),
                        "seed {seed}: {key}"
                    );
                }
            }
        }
        read.activate_for_walk_roots(&walk_roots);
        let other_before = section_view(&read, "/other");

        let hints: Vec<usize> = walk_roots.iter().map(|r| read.section_len(r)).collect();
        let mut old = FileCache::new();
        old.begin_sections(&walk_roots, &hints);
        let mut new = FileCache::new();
        new.begin_sections(&walk_roots, &hints);

        // Arbitrary walk order; a few paths are visited twice to pin
        // last-write-wins between hits and inserts.
        let mut events: Vec<String> = paths.clone();
        for _ in 0..8 {
            let i = rng.below(paths.len() as u64) as usize;
            events.push(paths[i].clone());
        }
        for i in (1..events.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            events.swap(i, j);
        }

        for path in &events {
            let loaded = read_meta(&read, path);
            match rng.below(8) {
                // Deleted, excluded or skipped (soft error, drift): no insert.
                0 => continue,
                // Changed: one field the lookup compares differs, or new.
                1 | 2 => {
                    let mut m = loaded.unwrap_or(Meta {
                        device: 1,
                        inode: rng.next(),
                        mtime_ns: 0,
                        ctime_ns: 0,
                        size: 1,
                    });
                    match rng.below(5) {
                        0 => m.device += 1,
                        1 => m.inode = m.inode.wrapping_add(1),
                        2 => m.mtime_ns = m.mtime_ns.wrapping_add(1),
                        3 => m.ctime_ns = m.ctime_ns.wrapping_add(1),
                        _ => m.size += 1,
                    }
                    assert!(
                        read.lookup_retainable(
                            path, m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size
                        )
                        .is_none()
                    );
                    let refs = random_refs(&mut rng);
                    let (d, i, mt, ct, sz) = (m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size);
                    old.insert(path, d, i, mt, ct, sz, refs.clone());
                    new.insert_reread(&mut read, path, d, i, mt, ct, sz, refs);
                }
                // A hit not taken from the read cache (parent reuse, or a
                // dataless lookup with a fresh ctime): no token.
                3 => {
                    let m = loaded.unwrap_or(Meta {
                        device: 2,
                        inode: 5,
                        mtime_ns: 6,
                        ctime_ns: 7,
                        size: 8,
                    });
                    let ct = m.ctime_ns.wrapping_add(rng.below(2) as i64);
                    let refs = random_refs(&mut rng);
                    let (d, i, mt, sz) = (m.device, m.inode, m.mtime_ns, m.size);
                    old.insert(path, d, i, mt, ct, sz, refs.clone());
                    new.insert_cache_hit(path, None, d, i, mt, ct, sz, refs);
                }
                // Unchanged: an exact read-cache hit, when there is an entry.
                _ => {
                    let Some(m) = loaded else { continue };
                    let (d, i, mt, ct, sz) = (m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size);
                    let (refs, hit) = read
                        .lookup_retainable(path, d, i, mt, ct, sz)
                        .expect("unchanged file must hit");
                    old.insert(path, d, i, mt, ct, sz, refs.clone());
                    new.insert_cache_hit(path, Some(hit), d, i, mt, ct, sz, refs);
                }
            }
        }

        new.absorb_read_sections(&mut read);
        for root in &walk_roots {
            assert_eq!(
                section_view(&new, root),
                section_view(&old, root),
                "seed {seed}, roots {walk_roots:?}: section {root} differs"
            );
            assert!(
                !read.sections.contains_key(root),
                "seed {seed}: {root} kept"
            );
        }
        assert_eq!(section_view(&read, "/other"), other_before);
        let anchor = SnapshotId::from_bytes([0x77; 32]);
        old.finalize_sections(anchor);
        new.finalize_sections(anchor);
        let old_taken = old.take_active_sections();
        let new_taken = new.take_active_sections();
        assert_eq!(old_taken.len(), new_taken.len());
        for ((ok, os), (nk, ns)) in old_taken.iter().zip(&new_taken) {
            assert_eq!(ok, nk);
            assert_eq!(os.anchor_snapshot_id, ns.anchor_snapshot_id);
        }
    }

    #[test]
    fn retained_hits_match_reinsert_randomized() {
        let layouts: &[(&[&str], &[&str])] = &[
            // Warm cache for every root.
            (&["/a", "/b"], &["/a", "/b"]),
            // Partial activation: /b is new this run.
            (&["/a"], &["/a", "/b"]),
            // Cold start: nothing loaded.
            (&[], &["/a"]),
            // Overlapping roots, loaded for both or only the outer one.
            (&["/data", "/data/sub"], &["/data", "/data/sub"]),
            (&["/data"], &["/data", "/data/sub"]),
            // The same canonical root twice.
            (&["/a"], &["/a", "/a"]),
            // Filesystem root.
            (&["/"], &["/"]),
        ];
        for seed in 1..=60u64 {
            for (read_roots, walk_roots) in layouts {
                for shape in [
                    ReadShape::Built,
                    ReadShape::Decoded,
                    ReadShape::DecodedWithOverlay,
                ] {
                    check_retained_matches_reinsert(seed, read_roots, walk_roots, shape);
                }
            }
        }
    }

    #[test]
    fn hit_after_insert_of_same_path_wins() {
        // Both a read cache built in memory (loaded overlay) and one decoded
        // from disk (base).
        for decoded in [false, true] {
            let mut read = FileCache::new();
            read.begin_sections(&roots(&["/a"]), &[0]);
            read.insert("/a/f", 1, 1, 1, 1, 10, sample_chunk_refs());
            if decoded {
                read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
            }
            read.activate_for_walk_roots(&roots(&["/a"]));

            let mut write = FileCache::new();
            write.begin_sections(&roots(&["/a"]), &[1]);
            write.insert("/a/f", 9, 9, 9, 9, 99, sample_chunk_refs());
            let (refs, hit) = read.lookup_retainable("/a/f", 1, 1, 1, 1, 10).unwrap();
            write.insert_cache_hit("/a/f", Some(hit), 1, 1, 1, 1, 10, refs);
            assert_eq!(write.absorb_read_sections(&mut read), 1);
            let e = section_entry(&write, "/a", "/a/f").unwrap();
            assert_eq!((e.device, e.inode, e.size), (1, 1, 10));
            assert_eq!(write.section_len("/a"), 1);
        }
    }

    /// The read cache here is built by `insert` (loaded overlay); what this
    /// pins is the sizing of the write overlay, which does not depend on
    /// where the loaded entries are.
    #[test]
    fn mostly_misses_grow_the_write_map_to_the_loaded_size() {
        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[100_000]);
        for i in 0..20_000u64 {
            write.insert(&format!("/a/f{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
        }
        // Reserved in one step instead of doubling up to it.
        assert!(write.sections["/a"].overlay.capacity() >= 100_000);

        // With hits keeping pace, misses stay in a small map.
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a"]), &[0]);
        for i in 0..2_000u64 {
            read.insert(&format!("/a/h{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
        }
        read.activate_for_walk_roots(&roots(&["/a"]));
        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[100_000]);
        for i in 0..2_000u64 {
            let path = format!("/a/h{i}");
            let (refs, hit) = read.lookup_retainable(&path, 1, i, 1, 1, 1).unwrap();
            write.insert_cache_hit(&path, Some(hit), 1, i, 1, 1, 1, refs);
            write.insert(&format!("/a/m{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
        }
        assert!(write.sections["/a"].overlay.capacity() < 100_000);
        assert_eq!(write.absorb_read_sections(&mut read), 2_000);
        assert_eq!(write.section_len("/a"), 4_000);
    }

    #[test]
    fn rereads_write_over_the_loaded_table() {
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a"]), &[0]);
        for i in 0..20_000u64 {
            read.insert(&format!("/a/f{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
        }
        // Loaded from disk, as in a backup: every entry is in the base.
        let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        read.activate_for_walk_roots(&roots(&["/a"]));
        let loaded_len = read.sections["/a"].base.len();
        let loaded_capacity = read.sections["/a"].base.capacity();

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[20_000]);
        for i in 0..20_000u64 {
            let path = format!("/a/f{i}");
            assert!(read.lookup(&path, 1, i, 2, 1, 1).is_none(), "mtime changed");
            write.insert_reread(&mut read, &path, 1, i, 2, 1, 1, sample_chunk_refs());
        }
        write.insert_reread(&mut read, "/a/new", 1, 0, 2, 1, 1, sample_chunk_refs());
        // Only the new path went to the write map; the loaded table took
        // the rest in place, without growing.
        assert_eq!(write.sections["/a"].overlay.len(), 1);
        assert!(write.sections["/a"].overlay.capacity() < 20_000);
        assert_eq!(read.sections["/a"].base.len(), loaded_len);
        assert_eq!(read.sections["/a"].base.capacity(), loaded_capacity);
        assert!(read.sections["/a"].overlay.is_empty());
        assert!(read.contains("/a/f7"), "verbose New/Modified still sees it");

        assert_eq!(write.absorb_read_sections(&mut read), 20_000);
        assert_eq!(write.section_len("/a"), 20_001);
        assert!(write.lookup("/a/f7", 1, 7, 2, 1, 1).is_some());
        assert!(write.lookup("/a/f7", 1, 7, 1, 1, 1).is_none());
        assert!(write.lookup("/a/new", 1, 0, 2, 1, 1).is_some());
    }

    #[test]
    fn reread_under_overlapping_roots_inserts() {
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);
        read.insert("/data/sub/f", 1, 1, 1, 1, 1, sample_chunk_refs());
        read.activate_for_walk_roots(&roots(&["/data", "/data/sub"]));

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/data", "/data/sub"]), &[1, 1]);
        write.insert_reread(&mut read, "/data/sub/f", 1, 1, 2, 1, 1, sample_chunk_refs());
        assert!(
            read.lookup("/data/sub/f", 1, 1, 1, 1, 1).is_some(),
            "loaded entry kept"
        );
        assert_eq!(write.section_len("/data"), 1);
        assert_eq!(write.section_len("/data/sub"), 1);
        assert_eq!(write.absorb_read_sections(&mut read), 0);
        assert!(write.lookup("/data/sub/f", 1, 1, 2, 1, 1).is_some());
    }

    /// A chunk list of 0-4 refs with random ids and sizes, including the
    /// sizes the dense table cannot keep inline.
    fn random_refs_any(rng: &mut Rng) -> CachedChunks {
        let refs = |rng: &mut Rng, n: usize| -> Vec<CachedChunkRef> {
            (0..n)
                .map(|_| {
                    let mut id = [0u8; 32];
                    id[..8].copy_from_slice(&rng.next().to_le_bytes());
                    id[24..].copy_from_slice(&rng.next().to_be_bytes());
                    CachedChunkRef {
                        id: ChunkId::from_bytes(id),
                        size: rng.next() as u32,
                    }
                })
                .collect()
        };
        match rng.below(8) {
            0 => CachedChunks::Many(Arc::new(Vec::new())),
            1..=3 => CachedChunks::from_vec(refs(rng, 1)),
            4 => {
                let mut one = refs(rng, 1);
                one[0].size = u32::MAX - rng.below(2) as u32;
                CachedChunks::from_vec(one)
            }
            _ => {
                let n = 2 + rng.below(3) as usize;
                CachedChunks::from_vec(refs(rng, n))
            }
        }
    }

    fn random_entry(rng: &mut Rng) -> FileCacheEntry {
        FileCacheEntry {
            device: rng.next(),
            inode: rng.next(),
            mtime_ns: rng.next() as i64,
            ctime_ns: rng.next() as i64,
            size: rng.next(),
            chunk_refs: random_refs_any(rng),
        }
    }

    fn insert_entry(cache: &mut FileCache, path: &str, e: &FileCacheEntry) {
        cache.insert(
            path,
            e.device,
            e.inode,
            e.mtime_ns,
            e.ctime_ns,
            e.size,
            e.chunk_refs.clone(),
        );
    }

    fn refs_of(c: Option<CachedChunks>) -> Option<Vec<CachedChunkRef>> {
        c.map(|c| c.as_slice().to_vec())
    }

    #[test]
    fn dense_lookups_match_inserted_randomized() {
        for n in [0usize, 1, 7, 8, 9, 1000, 50_000] {
            for seed in 1..=3u64 {
                let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ n as u64 | 1);
                let mut inserted = FileCache::new();
                inserted.begin_sections(&roots(&["/r"]), &[0]);
                let mut entries = Vec::with_capacity(n);
                for i in 0..n {
                    let path = format!("/r/f{i}");
                    let e = random_entry(&mut rng);
                    insert_entry(&mut inserted, &path, &e);
                    entries.push((path, e));
                }
                inserted.finalize_sections(SnapshotId::from_bytes([0x31; 32]));
                let mut decoded =
                    FileCache::decode_from_plaintext(&encode_plaintext_v2(&inserted)).unwrap();
                assert_eq!(decoded.len(), n);
                if n > 0 {
                    let section = &decoded.sections["/r"];
                    assert!(section.overlay.is_empty());
                    assert_eq!(section.base.len(), n);
                }
                assert!(inserted.activate_for_walk_roots(&roots(&["/r"])) || n == 0);
                decoded.activate_for_walk_roots(&roots(&["/r"]));
                let check = |path: &str, e: &FileCacheEntry| {
                    let (dev, ino, mt, ct, sz) =
                        (e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size);
                    assert_eq!(
                        refs_of(decoded.lookup(path, dev, ino, mt, ct, sz)),
                        refs_of(inserted.lookup(path, dev, ino, mt, ct, sz)),
                        "n {n} seed {seed} {path}"
                    );
                    assert_eq!(
                        refs_of(
                            decoded
                                .lookup_retainable(path, dev, ino, mt, ct, sz)
                                .map(|(c, _)| c)
                        ),
                        refs_of(
                            inserted
                                .lookup_retainable(path, dev, ino, mt, ct, sz)
                                .map(|(c, _)| c)
                        ),
                    );
                    assert_eq!(
                        refs_of(decoded.lookup_dataless(path, dev, ino, mt, sz)),
                        refs_of(inserted.lookup_dataless(path, dev, ino, mt, sz)),
                    );
                    // A changed field misses.
                    assert!(
                        decoded
                            .lookup(path, dev, ino, mt, ct, sz.wrapping_add(1))
                            .is_none()
                    );
                    assert_eq!(decoded.contains(path), inserted.contains(path));
                };
                for (path, e) in &entries {
                    assert!(decoded.contains(path));
                    assert_eq!(
                        refs_of(
                            decoded.lookup(path, e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)
                        ),
                        Some(e.chunk_refs.as_slice().to_vec())
                    );
                    check(path, e);
                }
                for i in 0..1000 {
                    let path = format!("/r/absent{i}");
                    let e = random_entry(&mut rng);
                    assert!(!decoded.contains(&path));
                    check(&path, &e);
                }
            }
        }
    }

    /// The derived encoding of earlier binaries, with the entries of each
    /// section in key order.
    #[derive(Serialize)]
    #[serde(rename = "CacheSection")]
    struct OldSection {
        anchor_snapshot_id: SnapshotId,
        entries: BTreeMap<PathHash, FileCacheEntry>,
    }

    #[derive(Serialize)]
    #[serde(rename = "FileCache")]
    struct OldCache {
        sections: BTreeMap<String, OldSection>,
    }

    /// Model of a cache: per root, path hash -> entry.
    type Model = BTreeMap<String, (SnapshotId, BTreeMap<PathHash, FileCacheEntry>)>;

    fn old_cache(model: &Model) -> OldCache {
        OldCache {
            sections: model
                .iter()
                .map(|(root, (anchor, entries))| {
                    (
                        root.clone(),
                        OldSection {
                            anchor_snapshot_id: *anchor,
                            entries: entries.clone(),
                        },
                    )
                })
                .collect(),
        }
    }

    fn assert_same_encoding(cache: &FileCache, model: &Model) {
        let old = old_cache(model);
        assert_eq!(
            rmp_serde::to_vec(cache).unwrap(),
            rmp_serde::to_vec(&old).unwrap()
        );
        assert_eq!(
            rmp_serde::to_vec_named(cache).unwrap(),
            rmp_serde::to_vec_named(&old).unwrap()
        );
    }

    fn many(ids: &[u8]) -> CachedChunks {
        CachedChunks::Many(Arc::new(
            ids.iter()
                .map(|&b| CachedChunkRef {
                    id: ChunkId::from_bytes([b; 32]),
                    size: u32::from(b) * 10,
                })
                .collect(),
        ))
    }

    fn single(b: u8) -> CachedChunks {
        CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([b; 32]),
            size: u32::from(b),
        })
    }

    fn entry_with(n: u64, chunk_refs: CachedChunks) -> FileCacheEntry {
        FileCacheEntry {
            device: 1,
            inode: n,
            mtime_ns: n as i64,
            ctime_ns: n as i64,
            size: n * 100,
            chunk_refs,
        }
    }

    /// A cache of three sections: `/o` built by `insert` (overlay only),
    /// `/b` decoded (base only) and `/m` after an absorb (base and overlay,
    /// with hits, re-reads across chunk shapes and new paths); and its model.
    fn mixed_cache() -> (FileCache, Model) {
        let mut model = Model::new();
        let mut cache = FileCache::new();

        // /o: overlay only.
        let anchor_o = SnapshotId::from_bytes([0x0a; 32]);
        let mut o = FileCache::new();
        o.begin_sections(&roots(&["/o"]), &[0]);
        let mut entries = BTreeMap::new();
        for i in 0..40u64 {
            let e = entry_with(
                i,
                if i % 3 == 0 {
                    many(&[1, 2, 3])
                } else {
                    single(i as u8)
                },
            );
            insert_entry(&mut o, &format!("/o/f{i}"), &e);
            entries.insert(hash_path(&format!("/o/f{i}")), e);
        }
        o.finalize_sections(anchor_o);
        for (key, section) in o.take_active_sections() {
            assert!(section.base.is_empty());
            cache.merge_section(&key, section);
        }
        model.insert("/o".into(), (anchor_o, entries));

        // /b: base only.
        let anchor_b = SnapshotId::from_bytes([0x0b; 32]);
        let mut b = FileCache::new();
        b.begin_sections(&roots(&["/b"]), &[0]);
        let mut entries = BTreeMap::new();
        for i in 0..40u64 {
            let e = entry_with(
                i,
                if i % 4 == 0 {
                    many(&[])
                } else {
                    single(i as u8)
                },
            );
            insert_entry(&mut b, &format!("/b/f{i}"), &e);
            entries.insert(hash_path(&format!("/b/f{i}")), e);
        }
        b.finalize_sections(anchor_b);
        let mut b = FileCache::decode_from_plaintext(&encode_plaintext_v2(&b)).unwrap();
        let section = b.sections.remove("/b").unwrap();
        assert!(section.overlay.is_empty());
        cache.merge_section("/b", section);
        model.insert("/b".into(), (anchor_b, entries));

        // /m: base and overlay after an absorb.
        let anchor_m = SnapshotId::from_bytes([0x0c; 32]);
        let shapes = [
            single(1),
            many(&[2, 3]),
            many(&[4, 5]),
            single(6),
            many(&[7, 8]),
        ];
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/m"]), &[0]);
        for i in 0..50u64 {
            let e = entry_with(i, shapes[i as usize % shapes.len()].clone());
            insert_entry(&mut read, &format!("/m/f{i}"), &e);
        }
        read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
        let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        read.activate_for_walk_roots(&roots(&["/m"]));
        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/m"]), &[50]);
        let mut entries = BTreeMap::new();
        // New values by old shape: single -> many, many -> single,
        // many -> many, single -> none, many -> none.
        let reread_to = [
            many(&[9, 10]),
            single(11),
            many(&[12, 13, 14]),
            many(&[]),
            many(&[]),
        ];
        for i in 0..50u64 {
            let path = format!("/m/f{i}");
            match i % 5 {
                // Not walked (deleted): dropped.
                0 if i % 10 == 0 => {}
                // Unchanged hit.
                0 | 1 => {
                    let (refs, hit) = read
                        .lookup_retainable(&path, 1, i, i as i64, i as i64, i * 100)
                        .unwrap();
                    write.insert_cache_hit(
                        &path,
                        Some(hit),
                        1,
                        i,
                        i as i64,
                        i as i64,
                        i * 100,
                        refs,
                    );
                    entries.insert(
                        hash_path(&path),
                        entry_with(i, shapes[i as usize % 5].clone()),
                    );
                }
                // Re-read with new content.
                _ => {
                    let mut e = entry_with(i, reread_to[(i as usize + i as usize / 5) % 5].clone());
                    e.mtime_ns += 1;
                    write.insert_reread(
                        &mut read,
                        &path,
                        e.device,
                        e.inode,
                        e.mtime_ns,
                        e.ctime_ns,
                        e.size,
                        e.chunk_refs.clone(),
                    );
                    entries.insert(hash_path(&path), e);
                }
            }
        }
        for i in 0..10u64 {
            let path = format!("/m/new{i}");
            let e = entry_with(
                1000 + i,
                if i % 2 == 0 {
                    single(20)
                } else {
                    many(&[21, 22])
                },
            );
            write.insert_reread(
                &mut read,
                &path,
                e.device,
                e.inode,
                e.mtime_ns,
                e.ctime_ns,
                e.size,
                e.chunk_refs.clone(),
            );
            entries.insert(hash_path(&path), e);
        }
        write.absorb_read_sections(&mut read);
        write.finalize_sections(anchor_m);
        for (key, section) in write.take_active_sections() {
            assert_eq!(section.overlay.len(), 10);
            assert_eq!(section.base.len(), 45);
            cache.merge_section(&key, section);
        }
        model.insert("/m".into(), (anchor_m, entries));
        (cache, model)
    }

    /// The view of a section through its entries, for comparison with a
    /// model.
    fn model_of(cache: &FileCache) -> Vec<(String, SnapshotId, SectionView)> {
        cache
            .sections
            .iter()
            .map(|(root, s)| {
                (
                    root.clone(),
                    s.anchor_snapshot_id,
                    section_view(cache, root).unwrap(),
                )
            })
            .collect()
    }

    fn view_of_model(model: &Model) -> Vec<(String, SnapshotId, SectionView)> {
        model
            .iter()
            .map(|(root, (anchor, entries))| {
                let view = entries
                    .iter()
                    .map(|(k, e)| {
                        let fields = (
                            e.device,
                            e.inode,
                            e.mtime_ns,
                            e.ctime_ns,
                            e.size,
                            e.chunk_refs.as_slice().to_vec(),
                        );
                        (*k, fields)
                    })
                    .collect();
                (root.clone(), *anchor, view)
            })
            .collect()
    }

    #[test]
    fn section_encoding_matches_sorted_derive() {
        let (cache, model) = mixed_cache();
        assert_eq!(model_of(&cache), view_of_model(&model));
        assert_same_encoding(&cache, &model);
        // And so does the cache decoded from those bytes.
        let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();
        assert_eq!(model_of(&decoded), view_of_model(&model));
        assert_same_encoding(&decoded, &model);
    }

    #[test]
    fn unsorted_old_file_is_sorted_on_load() {
        /// What earlier binaries wrote: each section's map in hash-map order.
        #[derive(Serialize)]
        #[serde(rename = "CacheSection")]
        struct HashMapSection {
            anchor_snapshot_id: SnapshotId,
            entries: HashMap<PathHash, FileCacheEntry>,
        }
        #[derive(Serialize)]
        #[serde(rename = "FileCache")]
        struct HashMapCache {
            sections: BTreeMap<String, HashMapSection>,
        }

        let (_, model) = mixed_cache();
        let old = (0..20)
            .map(|_| HashMapCache {
                sections: model
                    .iter()
                    .map(|(root, (anchor, entries))| {
                        let entries: HashMap<PathHash, FileCacheEntry> =
                            entries.iter().map(|(k, e)| (*k, e.clone())).collect();
                        let section = HashMapSection {
                            anchor_snapshot_id: *anchor,
                            entries,
                        };
                        (root.clone(), section)
                    })
                    .collect(),
            })
            .find(|old| old.sections.values().all(|s| !s.entries.keys().is_sorted()))
            .expect("a hash-map order that is not sorted");
        let mut plaintext = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut plaintext, 3, |enc| {
            rmp_serde::encode::write(enc, &old)?;
            Ok(())
        })
        .unwrap();
        let mut decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
        assert_eq!(model_of(&decoded), view_of_model(&model));
        assert!(decoded.sections.values().all(|s| s.overlay.is_empty()));
        assert_same_encoding(&decoded, &model);
        decoded.activate_for_walk_roots(&roots(&["/m"]));
        let e = &model["/m"].1[&hash_path("/m/new3")];
        assert_eq!(
            refs_of(decoded.lookup("/m/new3", e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)),
            Some(e.chunk_refs.as_slice().to_vec())
        );
    }

    #[test]
    fn duplicate_path_hash_is_malformed() {
        let section_bytes = |keys: &[&str]| {
            let mut msgpack = Vec::new();
            // FileCache [ {"/a": CacheSection [anchor, {entries}]} ]
            rmp::encode::write_array_len(&mut msgpack, 1).unwrap();
            rmp::encode::write_map_len(&mut msgpack, 1).unwrap();
            rmp::encode::write_str(&mut msgpack, "/a").unwrap();
            rmp::encode::write_array_len(&mut msgpack, 2).unwrap();
            msgpack.extend(rmp_serde::to_vec(&SnapshotId::from_bytes([1; 32])).unwrap());
            rmp::encode::write_map_len(&mut msgpack, keys.len() as u32).unwrap();
            for (i, path) in keys.iter().enumerate() {
                msgpack.extend(rmp_serde::to_vec(&hash_path(path)).unwrap());
                let e = entry_with(i as u64, single(i as u8));
                msgpack.extend(rmp_serde::to_vec(&e).unwrap());
            }
            let mut blob = vec![FORMAT_VERSION_BYTE];
            crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
                std::io::Write::write_all(enc, &msgpack)?;
                Ok(())
            })
            .unwrap();
            blob
        };
        // The hand-written layout decodes with distinct keys ...
        match FileCache::decode_from_plaintext_outcome(&section_bytes(&["/a/x", "/a/y"])) {
            CacheDecode::Loaded(cache) => assert_eq!(cache.section_len("/a"), 2),
            _ => panic!("distinct keys must load"),
        }
        // ... and is malformed with a repeated one, adjacent or not.
        for keys in [&["/a/x", "/a/x"][..], &["/a/x", "/a/y", "/a/x"]] {
            assert!(matches!(
                FileCache::decode_from_plaintext_outcome(&section_bytes(keys)),
                CacheDecode::Malformed { .. }
            ));
        }
    }

    #[test]
    fn reread_writes_over_the_dense_base() {
        // Paths f0..f6 with chunk shapes; the re-reads move them through
        // single -> many, many -> single, many -> many, single -> none,
        // many -> none and none -> many; f6 is an unchanged hit and f7 is
        // not walked.
        let before = [
            single(1),
            many(&[2, 3]),
            many(&[4, 5]),
            single(6),
            many(&[7, 8]),
            many(&[]),
            single(9),
            many(&[10, 11]),
        ];
        let after = [
            many(&[20, 21]),
            single(22),
            many(&[23, 24, 25]),
            many(&[]),
            many(&[]),
            many(&[26, 27]),
        ];
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a"]), &[0]);
        for (i, shape) in before.iter().enumerate() {
            insert_entry(
                &mut read,
                &format!("/a/f{i}"),
                &entry_with(i as u64, shape.clone()),
            );
        }
        read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
        let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        read.activate_for_walk_roots(&roots(&["/a"]));
        assert_eq!(read.sections["/a"].base.len(), 8);
        // f1, f2, f4 and f7 use the side list.
        assert_eq!(read.sections["/a"].base.side_len(), 4);

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[8]);
        let reread = |i: usize, shape: &CachedChunks| {
            let mut e = entry_with(i as u64, shape.clone());
            e.mtime_ns += 1;
            e
        };
        for (i, shape) in after.iter().enumerate() {
            let e = reread(i, shape);
            write.insert_reread(
                &mut read,
                &format!("/a/f{i}"),
                e.device,
                e.inode,
                e.mtime_ns,
                e.ctime_ns,
                e.size,
                e.chunk_refs.clone(),
            );
        }
        let (refs, hit) = read.lookup_retainable("/a/f6", 1, 6, 6, 6, 600).unwrap();
        write.insert_cache_hit("/a/f6", Some(hit), 1, 6, 6, 6, 600, refs);
        let new = entry_with(99, many(&[30, 31]));
        write.insert_reread(
            &mut read,
            "/a/new",
            new.device,
            new.inode,
            new.mtime_ns,
            new.ctime_ns,
            new.size,
            new.chunk_refs.clone(),
        );

        // The base took the re-reads in place; only the new path went to
        // the write overlay.
        assert_eq!(read.sections["/a"].base.len(), 8);
        assert!(read.sections["/a"].overlay.is_empty());
        assert_eq!(write.sections["/a"].overlay.len(), 1);
        assert!(write.sections["/a"].base.is_empty());
        for (i, shape) in after.iter().enumerate() {
            let e = reread(i, shape);
            let path = format!("/a/f{i}");
            assert_eq!(
                refs_of(read.lookup(&path, e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)),
                Some(shape.as_slice().to_vec()),
                "{path}"
            );
            assert!(
                read.lookup(&path, 1, i as u64, i as i64, i as i64, i as u64 * 100)
                    .is_none()
            );
        }

        assert_eq!(write.absorb_read_sections(&mut read), 7);
        let section = &write.sections["/a"];
        assert_eq!(section.base.len(), 7);
        assert_eq!(section.overlay.len(), 1);
        // The kept lists: f0, f2 and f5 (re-read to many). The lists of
        // f1 and f4 (re-read to single or none) and of f7 (dropped) are gone.
        assert_eq!(section.base.side_len(), 3);
        assert!(!section_has(&write, "/a", "/a/f7"));

        let check = |cache: &FileCache| {
            for (i, shape) in after.iter().enumerate() {
                let e = section_entry(cache, "/a", &format!("/a/f{i}")).unwrap();
                assert_eq!(e.mtime_ns, i as i64 + 1);
                assert_eq!(e.chunk_refs.as_slice(), shape.as_slice());
            }
            let e = section_entry(cache, "/a", "/a/f6").unwrap();
            assert_eq!(e.chunk_refs.as_slice(), before[6].as_slice());
            let e = section_entry(cache, "/a", "/a/new").unwrap();
            assert_eq!(e.chunk_refs.as_slice(), new.chunk_refs.as_slice());
            assert_eq!(cache.section_len("/a"), 8);
        };
        check(&write);
        write.finalize_sections(SnapshotId::from_bytes([0x02; 32]));
        let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&write)).unwrap();
        check(&decoded);
        assert_eq!(decoded.sections["/a"].base.len(), 8);
    }

    #[test]
    fn later_insert_drops_the_base_copy() {
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a"]), &[0]);
        insert_entry(&mut read, "/a/p", &entry_with(1, single(1)));
        insert_entry(&mut read, "/a/q", &entry_with(2, many(&[2, 3])));
        read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
        let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        read.activate_for_walk_roots(&roots(&["/a"]));

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[2]);
        for (path, n) in [("/a/p", 1u64), ("/a/q", 2)] {
            let (refs, hit) = read
                .lookup_retainable(path, 1, n, n as i64, n as i64, n * 100)
                .unwrap();
            write.insert_cache_hit(path, Some(hit), 1, n, n as i64, n as i64, n * 100, refs);
        }
        // A later insert of the same path (overlapping walk, say) wins.
        let other = entry_with(7, many(&[8, 9]));
        insert_entry(&mut write, "/a/p", &other);

        // q was kept; p counts as inserted.
        assert_eq!(write.absorb_read_sections(&mut read), 1);
        let section = &write.sections["/a"];
        assert_eq!(section.base.len(), 1);
        assert!(section.base.find(&hash_path("/a/p")).is_none());
        assert_eq!(section.overlay.len(), 1);
        assert_eq!(write.section_len("/a"), 2);
        let check = |cache: &FileCache| {
            let p = section_entry(cache, "/a", "/a/p").unwrap();
            assert_eq!(
                (p.inode, p.chunk_refs.as_slice()),
                (7, other.chunk_refs.as_slice())
            );
            let q = section_entry(cache, "/a", "/a/q").unwrap();
            assert_eq!(q.chunk_refs.as_slice(), many(&[2, 3]).as_slice());
        };
        check(&write);
        let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&write)).unwrap();
        assert_eq!(decoded.section_len("/a"), 2);
        check(&decoded);
    }

    #[test]
    fn take_active_sections_multi() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x42; 32]));

        let taken = cache.take_active_sections();
        assert_eq!(taken.len(), 2);
        assert!(cache.sections.is_empty());
    }

    #[test]
    fn contains_checks_active_section() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        cache.insert("/tmp/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());

        assert!(cache.contains("/tmp/a.txt"));
        assert!(!cache.contains("/tmp/b.txt"));
    }

    #[test]
    fn round_trip_serialization() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);
        for i in 0..10 {
            cache.insert(
                &format!("/tmp/file_{i}.txt"),
                1,
                1000 + i as u64,
                1234567890,
                1234567890,
                4096,
                sample_chunk_refs(),
            );
        }
        cache.finalize_sections(SnapshotId::from_bytes([0xDD; 32]));

        let key = "/tmp".to_string();
        let plaintext = encode_plaintext_v2(&cache);
        let decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
        assert_eq!(decoded.sections.len(), 1);
        assert!(decoded.sections.contains_key(&key));
        let section = &decoded.sections[&key];
        assert_eq!(section.len(), 10);
        assert!(section.overlay.is_empty());
        assert_eq!(section.base.len(), 10);
        assert_eq!(
            section.anchor_snapshot_id,
            SnapshotId::from_bytes([0xDD; 32])
        );
    }

    #[test]
    fn v1_blob_yields_empty_cache() {
        // v1-shape plaintext: raw msgpack, no FORMAT_VERSION_BYTE prefix.
        // A first load after upgrade will trip the version-byte mismatch
        // and degrade to a one-time cold walk.
        #[derive(Serialize)]
        struct OldFileCache {
            entries: HashMap<String, FileCacheEntry>,
        }
        let mut entries = HashMap::new();
        entries.insert(
            "/tmp/old.txt".to_string(),
            FileCacheEntry {
                device: 1,
                inode: 1,
                mtime_ns: 1,
                ctime_ns: 1,
                size: 100,
                chunk_refs: sample_chunk_refs(),
            },
        );
        let old = OldFileCache { entries };
        let plaintext = rmp_serde::to_vec(&old).unwrap();
        let decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn corrupt_after_version_byte_yields_empty_cache() {
        // Version byte followed by non-zstd garbage must collapse to empty
        // cache (no panic), same as any other corruption.
        let mut blob = vec![FORMAT_VERSION_BYTE];
        blob.extend_from_slice(b"\xFF\xFE\xFD not a zstd frame");
        let decoded = FileCache::decode_from_plaintext(&blob).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn decoded_sections_are_presized_from_length_prefix() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        for i in 0..20_000 {
            cache.insert(&format!("/a/f{i}"), 1, i, 1, 1, 10, sample_chunk_refs());
            if i % 4 == 0 {
                cache.insert(&format!("/b/f{i}"), 1, i, 1, 1, 10, sample_chunk_refs());
            }
        }
        cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));
        let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();
        assert_eq!(decoded.len(), 25_000);
        for (key, n) in [("/a", 20_000), ("/b", 5_000)] {
            let section = &decoded.sections[key];
            assert!(section.overlay.is_empty());
            assert_eq!(section.base.len(), n);
            // Allocated once at the exact size rather than grown by doubling
            // from serde's cautious hint.
            assert_eq!(section.base.capacity(), n);
        }
    }

    #[test]
    fn forged_section_length_yields_empty_cache() {
        // A section map whose length prefix claims u32::MAX entries must be a
        // clean decode failure (bounded pre-size), not an allocation abort.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a"]), &[0]);
        let mut msgpack = rmp_serde::to_vec(&cache).unwrap();
        // The empty entries map (fixmap 0x80) is the last byte.
        assert_eq!(msgpack.pop(), Some(0x80));
        msgpack.push(0xdf);
        msgpack.extend_from_slice(&u32::MAX.to_be_bytes());
        let mut blob = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
            std::io::Write::write_all(enc, &msgpack)?;
            Ok(())
        })
        .unwrap();
        assert!(matches!(
            FileCache::decode_from_plaintext_outcome(&blob),
            CacheDecode::Malformed { .. }
        ));
    }

    #[test]
    fn forged_chunk_ref_length_yields_empty_cache() {
        // A chunk-ref list whose length prefix claims u32::MAX refs must be a
        // clean decode failure (budget-bounded pre-size), not an allocation
        // abort: without the bound this asks for u32::MAX x 36 bytes.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a"]), &[0]);
        let refs = vec![
            CachedChunkRef {
                id: random_id(1),
                size: 10,
            },
            CachedChunkRef {
                id: random_id(2),
                size: 20,
            },
        ];
        cache.insert("/a/f", 1, 1, 1, 1, 30, CachedChunks::from_vec(refs.clone()));
        let mut msgpack = rmp_serde::to_vec(&cache).unwrap();
        // The list is the last field of the last entry of the last section.
        let tail = rmp_serde::to_vec(&refs).unwrap();
        assert!(msgpack.ends_with(&tail));
        let at = msgpack.len() - tail.len();
        assert_eq!(msgpack[at], 0x92);

        let wrap = |msgpack: &[u8]| {
            let mut blob = vec![FORMAT_VERSION_BYTE];
            crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
                std::io::Write::write_all(enc, msgpack)?;
                Ok(())
            })
            .unwrap();
            blob
        };
        // Unpatched, the same wrapping decodes, so the failure below is the patch.
        assert_eq!(
            FileCache::decode_from_plaintext(&wrap(&msgpack))
                .unwrap()
                .len(),
            1
        );

        msgpack.splice(at..=at, [0xdd, 0xff, 0xff, 0xff, 0xff]);
        let blob = wrap(&msgpack);
        assert!(matches!(
            FileCache::decode_from_plaintext_outcome(&blob),
            CacheDecode::Malformed { .. }
        ));
        assert!(FileCache::decode_from_plaintext(&blob).unwrap().is_empty());
    }

    #[test]
    fn chunk_ref_capacity_is_bounded_by_budget() {
        use crate::compress::presize::with_input_budget;
        // A lying prefix claims at most budget / 32 refs, and the claim is
        // deducted from the budget shared by the whole decode.
        with_input_budget(3200, || {
            assert_eq!(
                cached_chunks_serde::many_capacity(Some(usize::MAX)),
                3200 / 32 + 2
            );
            assert_eq!(cached_chunks_serde::many_capacity(Some(usize::MAX)), 2);
        });
        // An honest hint within the budget is claimed exactly.
        assert_eq!(
            with_input_budget(3200, || cached_chunks_serde::many_capacity(Some(5))),
            7
        );
        // Without a budget, serde's cautious 1 MiB clamp applies.
        assert_eq!(
            cached_chunks_serde::many_capacity(Some(usize::MAX)),
            (1024 * 1024) / std::mem::size_of::<CachedChunkRef>() + 2
        );
        assert_eq!(cached_chunks_serde::many_capacity(None), 2);
    }

    #[test]
    fn decoded_chunk_lists_have_exact_capacity() {
        // Honest chunk lists (distinct, incompressible ids) keep no spare
        // capacity after a decode, also in a later section. That the honest
        // length is claimed in one allocation is pinned by
        // `chunk_ref_capacity_is_bounded_by_budget`.
        let list = |base: u32, n: u32| -> Vec<CachedChunkRef> {
            (0..n)
                .map(|i| CachedChunkRef {
                    id: random_id(base + i),
                    size: i,
                })
                .collect()
        };
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        let expected = [
            ("/a", "/a/big", list(0, 1000)),
            ("/a", "/a/small", list(10_000, 3)),
            ("/b", "/b/small", list(20_000, 3)),
        ];
        for (_, path, refs) in &expected {
            cache.insert(path, 1, 1, 1, 1, 1, CachedChunks::from_vec(refs.clone()));
        }
        cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));
        let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();

        for key in ["/a", "/b"] {
            let base = &decoded.sections[key].base;
            let mut lens: Vec<usize> = (0..base.len())
                .map(|i| {
                    let CachedChunks::Many(arc) = base.chunks(i) else {
                        panic!("expected a multi-ref list");
                    };
                    assert_eq!(arc.capacity(), arc.len());
                    arc.len()
                })
                .collect();
            lens.sort_unstable();
            let mut want: Vec<usize> = expected
                .iter()
                .filter(|(s, _, _)| *s == key)
                .map(|(_, _, refs)| refs.len())
                .collect();
            want.sort_unstable();
            assert_eq!(lens, want);
        }

        let mut decoded = decoded;
        assert!(decoded.activate_for_walk_roots(&roots(&["/a", "/b"])));
        for (_, path, refs) in &expected {
            let got = decoded.lookup(path, 1, 1, 1, 1, 1).unwrap();
            assert_eq!(got.as_slice(), refs.as_slice());
        }
    }

    #[test]
    fn chunk_list_past_budget_is_shrunk() {
        // With no budget left the list grows by doubling; the decoded list
        // must not keep the slack.
        let refs: Vec<CachedChunkRef> = (0..100)
            .map(|i| CachedChunkRef {
                id: random_id(i),
                size: i,
            })
            .collect();
        let bytes = rmp_serde::to_vec(&refs).unwrap();
        let decoded = crate::compress::presize::with_input_budget(0, || {
            cached_chunks_serde::deserialize(&mut rmp_serde::Deserializer::new(&bytes[..])).unwrap()
        });
        let CachedChunks::Many(arc) = decoded else {
            panic!("expected a multi-ref list");
        };
        assert_eq!(arc.as_slice(), refs.as_slice());
        assert_eq!(arc.capacity(), arc.len());
    }

    #[test]
    fn bogus_data_returns_empty_cache() {
        let garbage = vec![0xFF, 0xFE, 0xFD];
        let result = FileCache::decode_from_plaintext(&garbage);
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    #[test]
    fn v2_roundtrip_single_and_many_chunks() {
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/tmp"]), &[0]);

        // Single-chunk entry.
        cache.insert(
            "/tmp/one.txt",
            1,
            10,
            1,
            1,
            100,
            CachedChunks::Single(CachedChunkRef {
                id: ChunkId::from_bytes([0xAA; 32]),
                size: 100,
            }),
        );
        // Many-chunk entry.
        let many = CachedChunks::from_vec(vec![
            CachedChunkRef {
                id: ChunkId::from_bytes([0xBB; 32]),
                size: 200,
            },
            CachedChunkRef {
                id: ChunkId::from_bytes([0xCC; 32]),
                size: 300,
            },
            CachedChunkRef {
                id: ChunkId::from_bytes([0xDD; 32]),
                size: 400,
            },
        ]);
        cache.insert("/tmp/many.txt", 1, 11, 2, 2, 900, many);
        cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));

        let plaintext = encode_plaintext_v2(&cache);
        let mut decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
        assert!(decoded.activate_for_walk_roots(&roots(&["/tmp"])));

        let one = decoded.lookup("/tmp/one.txt", 1, 10, 1, 1, 100).unwrap();
        assert!(matches!(one, CachedChunks::Single(_)));
        assert_eq!(one.len(), 1);
        assert_eq!(one.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));

        let many = decoded.lookup("/tmp/many.txt", 1, 11, 2, 2, 900).unwrap();
        assert!(matches!(many, CachedChunks::Many(_)));
        assert_eq!(many.len(), 3);
        assert_eq!(many.as_slice()[2].id, ChunkId::from_bytes([0xDD; 32]));
    }

    #[test]
    fn cached_chunks_serde_no_enum_framing() {
        // Guard: the custom codec must emit the same bytes as a plain
        // `Vec<CachedChunkRef>`. A derived enum Serialize would add a
        // variant tag, defeating the wire-format compatibility goal.
        #[derive(Serialize, Deserialize)]
        struct Wrap(#[serde(with = "cached_chunks_serde")] CachedChunks);

        let single = CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0x33; 32]),
            size: 42,
        });
        let wrapped_bytes = rmp_serde::to_vec(&Wrap(single)).unwrap();
        let vec_bytes = rmp_serde::to_vec(&vec![CachedChunkRef {
            id: ChunkId::from_bytes([0x33; 32]),
            size: 42,
        }])
        .unwrap();
        assert_eq!(wrapped_bytes, vec_bytes);
    }

    #[test]
    fn size_regression_unique_chunks_10k() {
        // Pessimal 1-chunk-per-file workload: every entry carries a random
        // PathHash + ChunkId. Target: well under 88 B/entry on disk after
        // zstd level 3. The 48 B random-bytes floor (16 B PathHash + 32 B
        // ChunkId) is incompressible; the ~30 B metadata/framing is what
        // zstd trims.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/r"]), &[10_000]);
        for i in 0u32..10_000 {
            cache.insert(
                &format!("/r/file_{i:08}"),
                1,
                i as u64,
                i as i64,
                i as i64,
                4096,
                CachedChunks::Single(CachedChunkRef {
                    id: random_id(i),
                    size: 4096,
                }),
            );
        }
        cache.finalize_sections(SnapshotId::from_bytes([0x99; 32]));

        let bytes = encode_plaintext_v2(&cache);
        assert!(
            bytes.len() <= 880_000,
            "cache plaintext {} > 88 B/entry budget for 10k unique chunks",
            bytes.len(),
        );
    }

    // Compile-time guards: the inline container must stay cheap and the
    // entry-level record must not regress in size if fields grow.
    const _CACHED_CHUNK_REF_SIZE_OK: () = assert!(std::mem::size_of::<CachedChunkRef>() == 36);
    const _CACHED_CHUNKS_SIZE_OK: () = assert!(std::mem::size_of::<CachedChunks>() <= 48);
    const _PARENT_ENTRY_SIZE_OK: () = assert!(std::mem::size_of::<ParentEntry>() <= 88);
    const _DENSE_RECORD_SIZE_OK: () = assert!(std::mem::size_of::<dense::DenseRecord>() == 92);
    const _DENSE_RECORD_ALIGN_OK: () = assert!(std::mem::align_of::<dense::DenseRecord>() == 1);

    /// Pins the 16-byte file-cache path key (truncated BLAKE3). A change here
    /// silently invalidates every user's local file cache, so this is a
    /// compatibility assertion, not a stale expectation to regenerate.
    #[test]
    fn path_hash_known_answer() {
        assert_eq!(
            hex::encode(hash_path("/var/lib/vykar/example.bin").0),
            "a1e0b61df2afa5f0d0d44a12737d088c"
        );
    }

    #[test]
    fn blake2b_keyed_cache_is_rejected() {
        let mut blob = vec![LEGACY_BLAKE2B_FORMAT_BYTE];
        crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
            std::io::Write::write_all(enc, &rmp_serde::to_vec(&FileCache::new()).unwrap())?;
            Ok(())
        })
        .unwrap();
        assert!(matches!(
            FileCache::decode_from_plaintext_outcome(&blob),
            CacheDecode::Rejected { .. }
        ));
    }

    /// Helper: build a ParentReuseIndex from a Vec<Item> using the builder.
    /// Accepts raw source paths and derives ParentReuseRoot (prefix =
    /// last component of the path).
    fn build_parent_index(
        items: Vec<Item>,
        source_paths: &[String],
        multi_path: bool,
    ) -> Option<ParentReuseIndex> {
        let parent_roots: Vec<ParentReuseRoot> = source_paths
            .iter()
            .map(|sp| {
                let p = Path::new(sp);
                let prefix = p
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| sp.clone());
                let policy = if multi_path {
                    ParentReusePolicy::EmitRoot { prefix }
                } else {
                    ParentReusePolicy::SkipRoot
                };
                ParentReuseRoot {
                    abs_root: sp.clone(),
                    policy,
                }
            })
            .collect();
        let mut builder = ParentReuseBuilder::new(parent_roots);
        for item in items {
            builder.push(item);
        }
        builder.finish()
    }

    #[test]
    fn parent_reuse_index_basic() {
        let items = vec![
            Item {
                mtime: 1000,
                ctime: Some(2000),
                size: 4096,
                chunks: sample_chunk_refs_vec(),
                ..Item::test_file("a.txt")
            },
            Item {
                entry_type: ItemType::Directory,
                mode: 0o755,
                ..Item::test_file("dir")
            },
        ];

        let idx = build_parent_index(items, &["/src".into()], false).unwrap();
        let path = native_join("/src", "a.txt");
        // Should find the file
        let hit = idx.lookup(&path, 4096, 1000, 2000);
        assert!(hit.is_some());
        assert_eq!(hit.unwrap().len(), 1);

        // Wrong mtime — miss
        assert!(idx.lookup(&path, 4096, 9999, 2000).is_none());
        // Wrong ctime — miss
        assert!(idx.lookup(&path, 4096, 1000, 9999).is_none());
    }

    /// A raw-path item is never indexed by the parent-reuse builder — its
    /// lossy path key could collide with a different file (the U+FFFD case).
    #[test]
    fn parent_reuse_index_skips_raw_path_item() {
        use crate::snapshot::item::ItemRawNames;
        let raw = b"a-\x80.txt".to_vec();
        let display = String::from_utf8_lossy(&raw).into_owned();
        let item = Item {
            path: display.clone(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: Some(ItemRawNames {
                path: Some(raw),
                link_target: None,
            }),
            hardlink: None,
        };
        // A normal sibling so the index is non-empty and the builder is valid.
        let sibling = Item {
            path: "ok.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };
        let idx = build_parent_index(vec![item, sibling], &["/src".into()], false).unwrap();
        // The raw item must be absent (its lossy display path is not indexed).
        let raw_path = native_join("/src", &display);
        assert!(idx.lookup(&raw_path, 4096, 1000, 2000).is_none());
        // The normal sibling is still indexed.
        let ok_path = native_join("/src", "ok.txt");
        assert!(idx.lookup(&ok_path, 4096, 1000, 2000).is_some());
    }

    #[test]
    fn parent_reuse_index_legacy_gate() {
        let items = vec![Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: None, // No ctime — legacy
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        }];

        let result = build_parent_index(items, &["/src".into()], false);
        assert!(result.is_none(), "legacy gate should prevent parent index");
    }

    #[test]
    fn parent_reuse_index_ignores_dumps() {
        let items = vec![
            Item {
                mtime: 1000,
                // Dumps have no ctime — must not trip the legacy gate.
                ctime: None,
                size: 4096,
                chunks: sample_chunk_refs_vec(),
                ..Item::test_file("vykar-dumps/pg_dump")
            },
            Item {
                mtime: 2000,
                ctime: Some(3000),
                size: 8192,
                chunks: sample_chunk_refs_vec(),
                ..Item::test_file("real.txt")
            },
        ];

        let idx = build_parent_index(items, &["/src".into()], false).unwrap();
        // Dump item should not be indexed
        assert!(
            idx.lookup(&native_join("/src", "vykar-dumps/pg_dump"), 4096, 1000, 0)
                .is_none()
        );
        // Real file should be indexed
        assert!(
            idx.lookup(&native_join("/src", "real.txt"), 8192, 2000, 3000)
                .is_some()
        );
    }

    #[test]
    fn parent_reuse_index_lookup_dataless_ignores_ctime() {
        let items = vec![Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        }];

        let idx = build_parent_index(items, &["/src".into()], false).unwrap();
        let path = native_join("/src", "a.txt");

        // Matching size + mtime — hit, even with a wildly different ctime
        // (the dataless flag toggle would bump ctime).
        assert!(idx.lookup_dataless(&path, 4096, 1000).is_some());

        // Wrong size — miss.
        assert!(idx.lookup_dataless(&path, 1, 1000).is_none());

        // Wrong mtime — miss.
        assert!(idx.lookup_dataless(&path, 4096, 9999).is_none());

        // Wrong path — miss.
        assert!(
            idx.lookup_dataless(&native_join("/src", "other.txt"), 4096, 1000)
                .is_none()
        );
    }

    /// Documents the intentional identity tradeoff for cold-start dataless
    /// reuse: only `(path, size, mtime)` is checked. Inode is not available
    /// in `Item` (snapshot wire format) and adding it is out of scope for
    /// this path. Warm-cache dataless lookups use the stronger
    /// `(device, inode, size, mtime)` check; this test exists so a future
    /// reader does not silently tighten the parent-reuse identity without
    /// also revisiting the wire-format question.
    #[test]
    fn parent_reuse_lookup_dataless_matches_on_path_size_mtime_only() {
        let items = vec![Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        }];

        let idx = build_parent_index(items, &["/src".into()], false).unwrap();
        let path = native_join("/src", "a.txt");

        // `(path, size, mtime)` match — hit, even though ctime differs from
        // what was stored. Intentional: ctime is not part of the dataless
        // identity check.
        assert!(idx.lookup_dataless(&path, 4096, 1000).is_some());
    }

    #[test]
    fn parent_reuse_index_multi_path() {
        let items = vec![Item {
            path: "home/a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        }];

        let idx =
            build_parent_index(items, &["/mnt/home".into(), "/mnt/data".into()], true).unwrap();
        // "home/a.txt" → matches source_path "/mnt/home" (basename "home"), reconstructs to "/mnt/home/a.txt"
        assert!(
            idx.lookup(&native_join("/mnt/home", "a.txt"), 4096, 1000, 2000)
                .is_some()
        );
    }

    fn skiproot(abs_root: &str) -> ParentReuseRoot {
        ParentReuseRoot {
            abs_root: abs_root.to_string(),
            policy: ParentReusePolicy::SkipRoot,
        }
    }

    fn emitroot(abs_root: &str, prefix: &str) -> ParentReuseRoot {
        ParentReuseRoot {
            abs_root: abs_root.to_string(),
            policy: ParentReusePolicy::EmitRoot {
                prefix: prefix.to_string(),
            },
        }
    }

    #[test]
    fn reconstruct_abs_path_single() {
        let roots = vec![skiproot("/data")];
        let p = reconstruct_abs_path("dir/file.txt", &roots);
        assert_eq!(p, native_join("/data", "dir/file.txt"));
    }

    #[test]
    fn reconstruct_abs_path_single_trailing_slash() {
        // Trailing slash in walk_root must not produce double-slash.
        let roots = vec![skiproot("/data/")];
        let p = reconstruct_abs_path("dir/file.txt", &roots);
        assert_eq!(p, native_join("/data/", "dir/file.txt"));
    }

    #[test]
    fn reconstruct_abs_path_multi() {
        let roots = vec![emitroot("/mnt/data", "data"), emitroot("/mnt/home", "home")];
        let p = reconstruct_abs_path("data/sub/file.txt", &roots);
        assert_eq!(p, native_join("/mnt/data", "sub/file.txt"));
    }

    #[test]
    fn reconstruct_abs_path_multi_trailing_slash() {
        let roots = vec![
            emitroot("/mnt/data/", "data"),
            emitroot("/mnt/home/", "home"),
        ];
        let p = reconstruct_abs_path("data/sub/file.txt", &roots);
        assert_eq!(p, native_join("/mnt/data/", "sub/file.txt"));
    }

    #[test]
    fn reconstruct_abs_path_symlink_multi() {
        // Symlink: docs -> /mnt/real-docs. The snapshot uses "docs" as prefix
        // (original basename), but the walk root is the canonicalized target.
        let roots = vec![
            emitroot("/mnt/real-docs", "docs"),
            emitroot("/etc", "config"),
        ];
        let p = reconstruct_abs_path("docs/readme.txt", &roots);
        assert_eq!(p, native_join("/mnt/real-docs", "readme.txt"));
    }

    #[test]
    fn parent_reuse_file_source_inversion() {
        // File source: EmitRoot with empty remainder. item_path == basename
        // → abs_root is returned as-is (no trailing component).
        let root = emitroot("/data/notes.txt", "notes.txt");
        let abs = root.invert("notes.txt").unwrap();
        assert_eq!(abs, PathBuf::from("/data/notes.txt"));

        // And longer paths don't falsely match.
        assert!(root.invert("notes.txt.bak").is_none());
        assert!(root.invert("notesXtxt").is_none());
    }

    #[test]
    fn parent_reuse_skiproot_inversion() {
        let root = skiproot("/data");
        let abs = root.invert("dir/file.txt").unwrap();
        assert_eq!(abs.to_string_lossy(), native_join("/data", "dir/file.txt"));
    }

    #[test]
    fn parent_reuse_multi_root_dispatches_correctly() {
        let roots = vec![emitroot("/mnt/data", "data"), emitroot("/mnt/home", "home")];
        let d = reconstruct_abs_path("data/file.txt", &roots);
        assert_eq!(d, native_join("/mnt/data", "file.txt"));
        let h = reconstruct_abs_path("home/file.txt", &roots);
        assert_eq!(h, native_join("/mnt/home", "file.txt"));
    }

    #[test]
    fn parent_reuse_unknown_path_returns_none() {
        let roots = vec![emitroot("/mnt/data", "data")];
        // A path whose prefix matches no root falls back to item_path as-is.
        let out = reconstruct_abs_path("other/file.txt", &roots);
        assert_eq!(out, "other/file.txt");
    }

    #[test]
    fn parent_reuse_multi_component_prefix_inversion() {
        // Issue #143 layout: paths like /var/lib/machines/base/etc end up
        // with a multi-component snapshot prefix. invert() must strip the
        // full prefix and reassemble the abs path correctly.
        let root = emitroot("/var/lib/machines/base/etc", "var/lib/machines/base/etc");
        let abs = root.invert("var/lib/machines/base/etc/hosts").unwrap();
        assert_eq!(
            abs.to_string_lossy(),
            native_join("/var/lib/machines/base/etc", "hosts")
        );
        // Root entry itself (item_path == prefix).
        let abs = root.invert("var/lib/machines/base/etc").unwrap();
        assert_eq!(abs, PathBuf::from("/var/lib/machines/base/etc"));
        // Paths outside the prefix don't match.
        assert!(root.invert("var/lib/machines/base/etcXXX").is_none());
        assert!(root.invert("other/file.txt").is_none());
    }

    #[test]
    fn parent_reuse_no_nested_prefixes_invariant() {
        // Belt-and-suspenders invariant check: ResolvedSource::resolve_all
        // rejects nested canonical roots up front, so by the time a
        // ParentReuseBuilder is constructed no two EmitRoot prefixes should
        // be nested. Verify directly on a representative set.
        let roots = [
            emitroot("/mnt/a/etc", "mnt/a/etc"),
            emitroot("/mnt/b/etc", "mnt/b/etc"),
            emitroot("/var/log", "var/log"),
        ];
        let prefixes: Vec<&str> = roots
            .iter()
            .filter_map(|r| match &r.policy {
                ParentReusePolicy::EmitRoot { prefix } => Some(prefix.as_str()),
                _ => None,
            })
            .collect();
        for (i, a) in prefixes.iter().enumerate() {
            for (j, b) in prefixes.iter().enumerate() {
                if i == j {
                    continue;
                }
                // Neither is a strict path-component prefix of the other.
                let a_path = Path::new(a);
                let b_path = Path::new(b);
                if a_path.strip_prefix(b_path).is_ok() {
                    assert_eq!(a, b, "prefix {a} is nested under {b}");
                }
                if b_path.strip_prefix(a_path).is_ok() {
                    assert_eq!(a, b, "prefix {b} is nested under {a}");
                }
            }
        }
    }

    #[test]
    fn parent_reuse_single_chunk_returns_inline_variant() {
        // Single-chunk items must round-trip through ParentReuseIndex as
        // the inline `Single` variant, guaranteeing no heap Vec allocation
        // on the cold-start parent-reuse path for the dominant 1-chunk case.
        let items = vec![Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            ctime: Some(2000),
            size: 4096,
            chunks: sample_chunk_refs_vec(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        }];
        let idx = build_parent_index(items, &["/src".into()], false).unwrap();
        let hit = idx.lookup(&native_join("/src", "a.txt"), 4096, 1000, 2000);
        match hit {
            Some(CachedChunks::Single(_)) => {}
            other => panic!("expected CachedChunks::Single, got {other:?}"),
        }
    }

    // ── Per-path section tests ──────────────────────────────────────────

    #[test]
    fn add_path_preserves_existing_sections() {
        // Build cache with ["/a", "/b"], persist, then activate with ["/a", "/b", "/c"].
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

        // Simulate persistence round-trip.
        let plaintext = encode_plaintext_v2(&cache);
        let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

        // Activate with a superset: /a and /b should activate, /c should not.
        let all_found = cache.activate_for_walk_roots(&roots(&["/a", "/b", "/c"]));
        assert!(!all_found, "not all found because /c is new");

        // /a and /b lookups still work.
        assert!(cache.lookup("/a/f.txt", 1, 1, 1, 1, 100).is_some());
        assert!(cache.lookup("/b/g.txt", 1, 2, 2, 2, 200).is_some());
        // /c has no section — lookups return None.
        assert!(cache.lookup("/c/h.txt", 1, 3, 3, 3, 300).is_none());
    }

    #[test]
    fn remove_path_leaves_remaining_sections() {
        // Build cache with ["/a", "/b"], persist, then activate with ["/a"] only.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
        cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

        let plaintext = encode_plaintext_v2(&cache);
        let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

        // Activate with subset ["/a"].
        let all_found = cache.activate_for_walk_roots(&roots(&["/a"]));
        assert!(all_found, "all requested roots found");

        // /a lookups work.
        assert!(cache.lookup("/a/f.txt", 1, 1, 1, 1, 100).is_some());
        // /b is not active — lookups miss (but section still in persistent cache).
        assert!(cache.lookup("/b/g.txt", 1, 2, 2, 2, 200).is_none());
        assert_eq!(
            cache.sections.len(),
            2,
            "/b section still in persistent cache"
        );
    }

    #[test]
    fn longest_prefix_match_routing() {
        // Active keys ["/data", "/data/sub"]. Lookup routes to longest match.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);

        let refs_a = CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0xAA; 32]),
            size: 100,
        });
        let refs_b = CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0xBB; 32]),
            size: 200,
        });

        cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, refs_a.clone());
        cache.insert("/data/other.txt", 1, 2, 2, 2, 200, refs_b.clone());

        // Lookup routes to longest-prefix section.
        let hit = cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).unwrap();
        assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));
        let hit = cache.lookup("/data/other.txt", 1, 2, 2, 2, 200).unwrap();
        assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xBB; 32]));

        // Insert wrote to ALL matching sections, so /data/sub/foo.txt is also
        // in the /data section. Verify by switching to /data only.
        assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
        let hit = cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).unwrap();
        assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));
    }

    #[test]
    fn overlapping_roots_remove_specific() {
        // Build cache with ["/data", "/data/sub"], persist, then activate
        // with just ["/data"]. Files under /data/sub/ should still be found
        // in the /data section.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);
        cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.insert("/data/sub/bar.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
        cache.insert("/data/top.txt", 1, 3, 3, 3, 300, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

        // Persistence round-trip.
        let plaintext = encode_plaintext_v2(&cache);
        let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

        // Activate with just /data (removed /data/sub from config).
        assert!(cache.activate_for_walk_roots(&roots(&["/data"])));

        // All files still hit via the /data section.
        assert!(cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).is_some());
        assert!(cache.lookup("/data/sub/bar.txt", 1, 2, 2, 2, 200).is_some());
        assert!(cache.lookup("/data/top.txt", 1, 3, 3, 3, 300).is_some());
    }

    #[test]
    fn overlapping_roots_add_specific() {
        // Build cache with ["/data"] only, persist, then activate with
        // ["/data", "/data/sub"]. Files under /data/sub/ should still hit
        // via the /data section (partial activation — /data/sub is new).
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data"]), &[0]);
        cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
        cache.insert("/data/top.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
        cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

        let plaintext = encode_plaintext_v2(&cache);
        let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

        // Activate with superset ["/data", "/data/sub"].
        // Returns false because /data/sub section doesn't exist.
        let all_found = cache.activate_for_walk_roots(&roots(&["/data", "/data/sub"]));
        assert!(!all_found);

        // /data is partially activated; lookups for /data/sub/foo.txt still
        // route to /data (the only active key) and hit.
        assert!(cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).is_some());
        assert!(cache.lookup("/data/top.txt", 1, 2, 2, 2, 200).is_some());
    }

    #[test]
    fn root_source_matches_all() {
        // Active key ["/"] — should match any absolute path.
        let mut cache = FileCache::new();
        // Root path: basename is "", use "/" as walk_root.
        cache.begin_sections(&roots(&["/"]), &[0]);
        cache.insert("/etc/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());

        assert!(cache.lookup("/etc/foo.txt", 1, 1, 1, 1, 100).is_some());
        assert!(cache.lookup("/var/bar.txt", 1, 1, 1, 1, 100).is_none());
    }

    #[test]
    fn begin_sections_applies_capacity_hints() {
        // The hint pre-sizes each root's retained-hit list; the entry map,
        // which holds only misses, starts empty.
        let mut cache = FileCache::new();
        cache.begin_sections(&roots(&["/data", "/data/sub"]), &[100, 50]);

        assert!(cache.retained_hits["/data"].hashes.capacity() >= 100);
        assert!(cache.retained_hits["/data/sub"].hashes.capacity() >= 50);
        assert_eq!(cache.sections["/data"].overlay.capacity(), 0);

        // Zero hint produces no allocation (same as cold start).
        let mut cache2 = FileCache::new();
        cache2.begin_sections(&roots(&["/x"]), &[0]);
        assert_eq!(cache2.sections["/x"].overlay.capacity(), 0);
        assert_eq!(cache2.retained_hits["/x"].hashes.capacity(), 0);
    }
}
