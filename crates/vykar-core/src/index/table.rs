//! The repository's chunk index: one write-once table file per base, memory-
//! mapped, the head's segments applied over it in memory, and this
//! process's edits on top.
//!
//! A [`ChunkTable`] is the decoded body of one base object (index base v2,
//! [`super::base_v2`]) in a local file named after that object,
//! `index_base.<64 hex object name>` in the per-repo cache dir:
//!
//! ```text
//! magic "VYKTBL02" | body_len u64 LE | body | BLAKE3(body) [32]
//! ```
//!
//! It is written once through a unique temp name and published with a
//! no-clobber link, so a table file is never modified, renamed over or
//! replaced, and any number of processes can map it. A table that is not in
//! the cache dir (no cache dir, `check`'s verifying sync, a rebuilt or
//! upgraded index no head names yet) lives in a temp file deleted with it.
//! The raw segment objects of the head are cached beside it as
//! `index_segment.<64 hex object name>`, exactly as storage returned them,
//! and are read back only after the name check every `index.d/` read makes.
//!
//! Rules for the files (two processes sharing one cache dir):
//!
//! - a file is only ever created under a new inode and never written again;
//! - a base name that is already taken is adopted when its content
//!   verifies, and replaced only when it does not;
//! - a file is deleted only when the current head does not name it, no
//!   [`ChunkTable`] in this process maps it, and its mtime is more than
//!   `TABLE_KEEP_AGE` old (`prune_local_index_files`). On Unix a deleted
//!   file stays readable through every mapping; a process that later looks
//!   for it finds it gone and fetches the object again;
//! - every open verifies the content (checksum and canonical body), and a
//!   cached segment is checked against its name.
//!
//! [`LiveIndex`] is the in-memory index of a repository: one mapped table,
//! the `applied` overlay (what the head's segments did to it, shared with
//! write sessions and never edited in place) and the copy-on-write `edits`
//! of this process. It and its layers live in the sibling modules `live`
//! and `overlay`.

// `verify_mapped` checks a file's length before it slices the header, body and
// checksum, and `body()` slices only a verified mapping; the writer slices its
// input by the count the inner write returned; a chunk ID is 32 bytes.
#![allow(clippy::indexing_slicing)]

use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use memmap2::Mmap;
use tempfile::{NamedTempFile, TempPath};
use tracing::debug;
use xorf::Xor8;

use super::base_v2::{BaseView, BaseWriter, validate_base_body};
use super::cache_dir;
use super::head::{ObjectName, SegmentRef};
use super::live::build_xor_filter_from_keys;
use super::{ChunkIndexEntry, LegacyChunkIndex, LegacyIndexEntry};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

pub(crate) use super::live::{
    AddedRef, DedupPrefilter, IndexPositions, IndexState, IndexView, PrefilterVerdict,
    chunk_id_to_u64,
};
pub use super::live::{LiveIndex, LiveIter};

/// File name prefix of a table: `index_base.<64 hex base object name>`.
pub(crate) const BASE_PREFIX: &str = "index_base.";

/// File name prefix of a cached segment object.
pub(crate) const SEGMENT_PREFIX: &str = "index_segment.";

/// File name prefix of the 80-byte tables of development builds, which no
/// code reads any more; [`prune_local_index_files`] deletes them by age.
pub(crate) const LEGACY_TABLE_PREFIX: &str = "chunk_table.";

/// Target name temp files of a table are created beside
/// (`.index_base.<random>.tmp`); see [`table_anchor`].
pub(crate) const BASE_TEMP_TARGET: &str = "index_base";

/// Target name temp files of a cached segment are created beside.
pub(crate) const SEGMENT_TEMP_TARGET: &str = "index_segment";

/// The temp target of the 80-byte tables (swept like the others).
pub(crate) const TABLE_TEMP_TARGET: &str = "chunk_table";

/// A local index file another process may still be about to open is not
/// deleted until it is this old (mtime).
pub(crate) const TABLE_KEEP_AGE: Duration = Duration::from_secs(60 * 60);

const TABLE_MAGIC: &[u8; 8] = b"VYKTBL02";
const TABLE_HEADER_LEN: usize = 16;
const TABLE_CHECKSUM_LEN: usize = 32;

/// The body of the empty index: a base v2 header with no packs and no records.
static EMPTY_BODY: [u8; super::base_v2::BASE_V2_HEADER_LEN] = [
    super::base_v2::BASE_V2_VERSION,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
];

/// Path of the table of base `name` in `dir`.
pub(crate) fn base_table_path(dir: &Path, name: &ObjectName) -> PathBuf {
    dir.join(format!("{BASE_PREFIX}{}", name.to_hex()))
}

/// Path of the cached segment object `name` in `dir`.
pub(crate) fn segment_cache_path(dir: &Path, name: &ObjectName) -> PathBuf {
    dir.join(format!("{SEGMENT_PREFIX}{}", name.to_hex()))
}

/// The path temp files of tables in `dir` are created beside.
pub(crate) fn table_anchor(dir: &Path) -> PathBuf {
    dir.join(BASE_TEMP_TARGET)
}

/// The object name a file name with `prefix` says, if it is one.
fn name_with_prefix(name: &str, prefix: &str) -> Option<ObjectName> {
    let hex_part = name.strip_prefix(prefix)?;
    if hex_part.len() != 64 {
        return None;
    }
    Some(ObjectName(hex::decode(hex_part).ok()?.try_into().ok()?))
}

/// Base names and paths of the table files in `dir` (names only, nothing
/// opened). Empty when `dir` cannot be listed.
pub(crate) fn list_base_tables(dir: &Path) -> Vec<(ObjectName, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name();
            let base = name_with_prefix(name.to_str()?, BASE_PREFIX)?;
            Some((base, entry.path()))
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Process-wide registry of mapped table files
// ---------------------------------------------------------------------------

/// Table files mapped by a [`ChunkTable`] of this process, with the number
/// of tables mapping each. [`prune_local_index_files`] leaves them alone, so
/// two repository handles in one process (a daemon, the tests) never delete
/// each other's table, on Windows as on Unix.
static MAPPED: Mutex<Option<HashMap<PathBuf, usize>>> = Mutex::new(None);

fn is_mapped(path: &Path) -> bool {
    MAPPED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .is_some_and(|m| m.contains_key(path))
}

/// A registry entry for one mapped table file; removed on drop.
struct MappedGuard(Option<PathBuf>);

impl MappedGuard {
    fn none() -> Self {
        Self(None)
    }

    fn new(path: &Path) -> Self {
        let mut mapped = MAPPED.lock().unwrap_or_else(PoisonError::into_inner);
        *mapped
            .get_or_insert_with(HashMap::new)
            .entry(path.to_path_buf())
            .or_insert(0) += 1;
        Self(Some(path.to_path_buf()))
    }
}

impl Drop for MappedGuard {
    fn drop(&mut self) {
        let Some(path) = self.0.take() else {
            return;
        };
        let mut mapped = MAPPED.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(map) = mapped.as_mut()
            && let Some(count) = map.get_mut(&path)
        {
            *count -= 1;
            if *count == 0 {
                map.remove(&path);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Table files
// ---------------------------------------------------------------------------

/// Writes a table file (magic, length, body, checksum) into a unique temp
/// file; the body is written through [`Write`] (a [`BaseWriter`], or the
/// decompressed bytes of a base object).
pub(crate) struct TableFileWriter {
    w: BufWriter<NamedTempFile>,
    hasher: blake3::Hasher,
    len: u64,
    /// Refuse bodies longer than this (a decompression bound).
    limit: u64,
}

impl TableFileWriter {
    /// A writer into a temp file beside `anchor`.
    pub(crate) fn new_beside(anchor: &Path) -> Result<Self> {
        Self::with_limit(anchor, u64::MAX)
    }

    /// [`Self::new_beside`], refusing a body longer than `limit` bytes.
    pub(crate) fn with_limit(anchor: &Path, limit: u64) -> Result<Self> {
        let mut w = BufWriter::new(cache_dir::temp_file_beside(anchor)?);
        w.write_all(&[0u8; TABLE_HEADER_LEN])?;
        Ok(Self {
            w,
            hasher: blake3::Hasher::new(),
            len: 0,
            limit,
        })
    }

    /// Append the checksum and the header; the temp file holds a complete
    /// table file (not yet verified).
    pub(crate) fn finish(mut self) -> Result<TempPath> {
        let checksum = self.hasher.finalize();
        self.w.write_all(checksum.as_bytes())?;
        self.w.seek(SeekFrom::Start(0))?;
        self.w.write_all(TABLE_MAGIC)?;
        self.w.write_all(&self.len.to_le_bytes())?;
        let tmp = self
            .w
            .into_inner()
            .map_err(|e| VykarError::from(e.into_error()))?;
        Ok(tmp.into_temp_path())
    }
}

impl Write for TableFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.len + buf.len() as u64 > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "index base body longer than its head allows",
            ));
        }
        let n = self.w.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.len += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.w.flush()
    }
}

/// Map and verify a table file: magic, length, checksum and a canonical
/// body. `None` when any of it fails, or the file cannot be opened or
/// mapped.
fn map_verified(path: &Path) -> Option<(Mmap, u32, u32)> {
    map_checked(path).ok().flatten()
}

/// [`map_verified`], telling the two failures apart: an error when the file
/// cannot be opened or mapped (a local I/O error), `Ok(None)` when its
/// bytes fail verification.
// memmap2::Mmap::map of the verified, write-once table files.
#[allow(unsafe_code)]
fn map_checked(path: &Path) -> std::io::Result<Option<(Mmap, u32, u32)>> {
    let file = std::fs::File::open(path)?;
    // SAFETY: table files are written once under a fresh inode and never
    // modified (module docs); a concurrent truncation would need another
    // writer to violate that rule.
    let mmap = unsafe { Mmap::map(&file) }?;
    Ok(verify_mapped(path, mmap))
}

fn verify_mapped(path: &Path, mmap: Mmap) -> Option<(Mmap, u32, u32)> {
    if mmap.len() < TABLE_HEADER_LEN + TABLE_CHECKSUM_LEN || &mmap[..8] != TABLE_MAGIC {
        debug!(path = %path.display(), "chunk table: bad magic or short file");
        return None;
    }
    let body_len = u64::from_le_bytes(mmap[8..16].try_into().ok()?);
    if body_len != (mmap.len() - TABLE_HEADER_LEN - TABLE_CHECKSUM_LEN) as u64 {
        debug!(path = %path.display(), "chunk table: length mismatch");
        return None;
    }
    let body_end = mmap.len() - TABLE_CHECKSUM_LEN;
    let body = &mmap[TABLE_HEADER_LEN..body_end];
    if blake3::hash(body).as_bytes()[..] != mmap[body_end..] {
        debug!(path = %path.display(), "chunk table: checksum mismatch");
        return None;
    }
    match validate_base_body(body) {
        Ok((packs, entries)) => Some((mmap, packs, entries)),
        Err(e) => {
            debug!(path = %path.display(), "chunk table: {e}");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// ChunkTable
// ---------------------------------------------------------------------------

/// Where a table's bytes live.
enum TableBacking {
    /// `index_base.<hex>` in the cache dir; never modified, never renamed over.
    File(PathBuf),
    /// A temp file (no cache dir, a sync that ignores local files, a state
    /// no head names, or a name that could not be published); deleted when
    /// the table is dropped.
    Scratch(#[allow(dead_code, reason = "held for its Drop, which deletes the file")] TempPath),
    /// The empty table: no file.
    None,
}

/// One entry of a table, its location resolved through the pack table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableEntry {
    pub chunk_id: ChunkId,
    pub stored_size: u32,
    pub pack_id: PackId,
    pub pack_offset: u64,
}

/// One base, memory-mapped: a verified table file.
pub struct ChunkTable {
    /// Declared before `backing`: unmapped before a scratch file is deleted.
    mmap: Option<Mmap>,
    pack_count: u32,
    entry_count: u32,
    /// The base object this is the body of; `None` for the empty table and
    /// for unnamed scratch tables.
    name: Option<ObjectName>,
    backing: TableBacking,
    filter: OnceLock<Option<Xor8>>,
    _mapped: MappedGuard,
}

impl std::fmt::Debug for ChunkTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkTable")
            .field("entries", &self.entry_count)
            .field("packs", &self.pack_count)
            .field("base", &self.name.map(ObjectName::to_hex))
            .field("file", &self.file_path())
            .finish()
    }
}

pub(super) fn invalid(msg: impl Into<String>) -> VykarError {
    VykarError::InvalidFormat(msg.into())
}

impl ChunkTable {
    fn from_parts(
        mmap: Mmap,
        pack_count: u32,
        entry_count: u32,
        name: Option<ObjectName>,
        backing: TableBacking,
    ) -> Self {
        let _mapped = match &backing {
            TableBacking::File(path) => MappedGuard::new(path),
            _ => MappedGuard::none(),
        };
        Self {
            mmap: Some(mmap),
            pack_count,
            entry_count,
            name,
            backing,
            filter: OnceLock::new(),
            _mapped,
        }
    }

    /// Map and verify the table file at `path`; `None` when it is absent,
    /// damaged, or not named `index_base.<hex>`.
    pub(crate) fn open_file(path: &Path) -> Option<Self> {
        let name = path
            .file_name()?
            .to_str()
            .and_then(|n| name_with_prefix(n, BASE_PREFIX))?;
        let (mmap, packs, entries) = map_verified(path)?;
        Some(Self::from_parts(
            mmap,
            packs,
            entries,
            Some(name),
            TableBacking::File(path.to_path_buf()),
        ))
    }

    /// The empty table: no file, no mapping.
    pub(crate) fn empty() -> Self {
        Self {
            mmap: None,
            pack_count: 0,
            entry_count: 0,
            name: None,
            backing: TableBacking::None,
            filter: OnceLock::new(),
            _mapped: MappedGuard::none(),
        }
    }

    /// Verify the table file in `tmp` (a decoded base, a fold, a rebuild)
    /// and, with both a `name` and a `dir`, publish it as
    /// `index_base.<name>` without replacing anything. A table already under
    /// that name is adopted when it verifies and holds as many records (`tmp`
    /// is dropped), and replaced once when it does not. A name that cannot be
    /// published keeps the table as scratch. The mapping is taken from `tmp`
    /// before it is linked, so it never depends on what is at the name.
    /// Fails with `InvalidFormat` when `tmp` fails verification, and with
    /// an I/O error when it cannot be opened or mapped.
    pub(crate) fn install(
        tmp: TempPath,
        name: Option<ObjectName>,
        dir: Option<&Path>,
    ) -> Result<Self> {
        let (mmap, packs, entries) =
            map_checked(&tmp)?.ok_or_else(|| invalid("index state failed verification"))?;
        Ok(match name {
            Some(name) => Self::publish_parts(mmap, packs, entries, name, tmp, dir),
            None => Self::from_parts(mmap, packs, entries, None, TableBacking::Scratch(tmp)),
        })
    }

    /// A scratch table published as base `name` in `dir`, as [`Self::install`]
    /// would publish its temp file, keeping its mapping. A published or empty
    /// table is returned as is, named `name`.
    pub(crate) fn publish(self, name: ObjectName, dir: Option<&Path>) -> Self {
        let Self {
            mmap,
            pack_count,
            entry_count,
            backing,
            filter,
            _mapped,
            ..
        } = self;
        match (backing, mmap) {
            (TableBacking::Scratch(tmp), Some(mmap)) => {
                drop(_mapped);
                Self::publish_parts(mmap, pack_count, entry_count, name, tmp, dir)
            }
            (backing, mmap) => Self {
                mmap,
                pack_count,
                entry_count,
                name: Some(name),
                backing,
                filter,
                _mapped,
            },
        }
    }

    fn publish_parts(
        mmap: Mmap,
        packs: u32,
        entries: u32,
        name: ObjectName,
        tmp: TempPath,
        dir: Option<&Path>,
    ) -> Self {
        let Some(dir) = dir else {
            return Self::from_parts(mmap, packs, entries, Some(name), TableBacking::Scratch(tmp));
        };
        let scratch = |mmap, tmp| {
            Self::from_parts(mmap, packs, entries, Some(name), TableBacking::Scratch(tmp))
        };
        let path = base_table_path(dir, &name);
        let tmp = match tmp.persist_noclobber(&path) {
            Ok(()) => {
                return Self::from_parts(
                    mmap,
                    packs,
                    entries,
                    Some(name),
                    TableBacking::File(path),
                );
            }
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                if let Some(existing) = Self::open_file(&path)
                    && existing.entry_count == entries
                    && existing.pack_count == packs
                {
                    // Another process (or handle) published this base first.
                    return existing;
                }
                debug!(path = %path.display(), "chunk table: replacing a damaged table");
                if let Err(err) = std::fs::remove_file(&path) {
                    debug!(error = %err, "chunk table: cannot remove the damaged table, keeping a scratch copy");
                    return scratch(mmap, e.path);
                }
                e.path.persist_noclobber(&path)
            }
            // No hard links on this filesystem: rename when the name is free.
            Err(e) if !path.exists() => e.path.persist(&path),
            Err(e) => Err(e),
        };
        match tmp {
            Ok(()) => Self::from_parts(mmap, packs, entries, Some(name), TableBacking::File(path)),
            Err(e) => {
                debug!(error = %e.error, "chunk table: keeping the table in its temp file");
                scratch(mmap, e.path)
            }
        }
    }

    /// The decoded base body.
    pub(crate) fn body(&self) -> &[u8] {
        match &self.mmap {
            Some(m) => &m[TABLE_HEADER_LEN..m.len() - TABLE_CHECKSUM_LEN],
            None => &EMPTY_BODY,
        }
    }

    fn view(&self) -> BaseView<'_> {
        BaseView::trusted(self.body(), self.pack_count, self.entry_count)
    }

    /// The base object this table is the body of; `None` for the empty
    /// table and unnamed scratch tables.
    pub(crate) fn base_name(&self) -> Option<ObjectName> {
        self.name
    }

    pub fn len(&self) -> usize {
        self.entry_count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    fn entry_of(&self, view: &BaseView<'_>, position: u32) -> TableEntry {
        let (chunk_id, slot, offset, stored_size) = view.record_at(position);
        TableEntry {
            chunk_id,
            stored_size,
            pack_id: view.pack_at(slot).0,
            pack_offset: u64::from(offset),
        }
    }

    /// Binary search: position and record.
    pub fn find(&self, id: &ChunkId) -> Option<(u32, TableEntry)> {
        let view = self.view();
        let position = view.find(id)?;
        Some((position, self.entry_of(&view, position)))
    }

    /// The record at `position`. Panics when `position >= len()`.
    pub(crate) fn entry_at(&self, position: u32) -> TableEntry {
        self.entry_of(&self.view(), position)
    }

    /// The 32 chunk ID bytes at `position`. Panics when `position >= len()`.
    pub(crate) fn chunk_id_bytes_at(&self, position: u32) -> &[u8] {
        let view = BaseView::trusted(self.body(), self.pack_count, self.entry_count);
        view.chunk_id_bytes_at(position)
    }

    /// The chunk ID at `position`. Panics when `position >= len()`.
    pub(crate) fn chunk_id_at(&self, position: u32) -> ChunkId {
        ChunkId::from_bytes(
            self.chunk_id_bytes_at(position)
                .try_into()
                .expect("32-byte ChunkId slice"),
        )
    }

    /// Xor filter over [`chunk_id_to_u64`] of every chunk ID, built on the
    /// first call (a concurrent caller blocks until it is built); `None` for
    /// an empty table or a failed construction. Only backup workers use it
    /// ([`DedupPrefilter`]): other lookups binary-search the table, so a backup
    /// whose workers see no chunk never builds it.
    pub(crate) fn filter(&self) -> Option<&Xor8> {
        self.filter
            .get_or_init(|| {
                let keys: Vec<u64> = (0..self.entry_count)
                    .map(|p| chunk_id_to_u64(&self.chunk_id_at(p)))
                    .collect();
                build_xor_filter_from_keys(&keys)
            })
            .as_ref()
    }

    /// Whether [`Self::filter`] has been built (tests).
    #[cfg(test)]
    pub(crate) fn filter_is_built(&self) -> bool {
        self.filter.get().is_some()
    }

    /// The pack table's length: no walk over the records.
    pub(crate) fn distinct_packs(&self) -> usize {
        self.pack_count as usize
    }

    /// `trailer_len` of `pack` by binary search in the pack table.
    pub(crate) fn pack_trailer_len(&self, pack: &PackId) -> Option<u32> {
        let view = self.view();
        view.find_pack(pack).map(|slot| view.pack_at(slot).1)
    }

    /// The table file, when the table is published in a cache dir.
    pub(crate) fn file_path(&self) -> Option<&Path> {
        match &self.backing {
            TableBacking::File(path) => Some(path),
            _ => None,
        }
    }
}

/// Best-effort, debug-logged. Deletes from `dir`, when older than
/// `keep_age` and not mapped by this process: every `index_base.*` other
/// than `keep_base`; every `index_segment.*` not in `keep_segments`; every
/// `chunk_table.*` (the 80-byte tables of development builds). Errors (a
/// sharing violation on a file another process maps on Windows, a race with
/// another pruner) are skipped; the next prune retries. Returns how many
/// were deleted.
pub(crate) fn prune_local_index_files(
    dir: &Path,
    keep_base: Option<&ObjectName>,
    keep_segments: &HashSet<ObjectName>,
    keep_age: Duration,
) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut deleted = 0;
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let candidate = if let Some(base) = name_with_prefix(name, BASE_PREFIX) {
            keep_base != Some(&base)
        } else if let Some(seg) = name_with_prefix(name, SEGMENT_PREFIX) {
            !keep_segments.contains(&seg)
        } else {
            name.strip_prefix(LEGACY_TABLE_PREFIX)
                .is_some_and(|h| h.len() == 64)
        };
        let path = entry.path();
        if !candidate || is_mapped(&path) {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_file() {
            continue;
        }
        // A future mtime (clock skew) makes `elapsed` fail: young.
        let old = meta
            .modified()
            .ok()
            .and_then(|m| m.elapsed().ok())
            .is_some_and(|age| age > keep_age);
        if !old {
            continue;
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {
                deleted += 1;
                debug!(path = %path.display(), "deleted an old local index file");
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                debug!(path = %path.display(), error = %e, "cannot delete an old local index file")
            }
        }
    }
    deleted
}

/// `index` (a test index) as a base body in a table file beside `anchor`,
/// every pack at `trailer_len` 0. Returns the temp file and the record
/// count.
#[cfg(test)]
pub(crate) fn base_body_from_chunk_index(
    index: &super::ChunkIndex,
    anchor: &Path,
) -> Result<(TempPath, u64)> {
    base_body_from_entries(index.iter().collect(), |e| *e, anchor)
}

/// The live entries of `legacy` (refcount above 0, see
/// [`LegacyIndexEntry::is_live`]) as a base body, like
/// [`base_body_from_chunk_index`]: what the upgrade writes.
pub(crate) fn base_body_from_legacy(
    legacy: &LegacyChunkIndex,
    anchor: &Path,
) -> Result<(TempPath, u64)> {
    let entries = legacy.iter().filter(|(_, e)| e.is_live()).collect();
    base_body_from_entries(
        entries,
        |e: &LegacyIndexEntry| ChunkIndexEntry {
            stored_size: e.stored_size,
            pack_id: e.pack_id,
            pack_offset: e.pack_offset,
        },
        anchor,
    )
}

/// `entries` (borrowed, so the caller's map is not copied) as a base body.
fn base_body_from_entries<E>(
    mut entries: Vec<(&ChunkId, &E)>,
    entry: impl Fn(&E) -> ChunkIndexEntry,
    anchor: &Path,
) -> Result<(TempPath, u64)> {
    entries.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let mut packs: Vec<PackId> = entries.iter().map(|(_, e)| entry(e).pack_id).collect();
    packs.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    packs.dedup();
    let pack_table: Vec<(PackId, u32)> = packs.iter().map(|p| (*p, 0)).collect();
    let count = u32::try_from(entries.len())
        .map_err(|_| invalid("index has more entries than a base can hold"))?;
    let mut w = BaseWriter::new(TableFileWriter::new_beside(anchor)?, &pack_table, count)?;
    for (id, e) in entries {
        let e = entry(e);
        let slot = packs
            .binary_search_by(|p| p.as_bytes().cmp(e.pack_id.as_bytes()))
            .map_err(|_| invalid("BUG: pack missing from the pack table"))?
            as u32;
        w.push(id, slot, e.pack_offset, e.stored_size)?;
    }
    Ok((w.finish()?.finish()?, u64::from(count)))
}

// ---------------------------------------------------------------------------
// Segment cache
// ---------------------------------------------------------------------------

/// The cached bytes of segment `r`, when `dir` holds them and they match
/// its name and size. A file that does not match is deleted (best-effort).
pub(crate) fn read_cached_segment(dir: &Path, r: &SegmentRef) -> Option<Vec<u8>> {
    let path = segment_cache_path(dir, &r.name);
    let bytes = std::fs::read(&path).ok()?;
    if bytes.len() as u64 == r.size && ObjectName::of(&bytes) == r.name {
        return Some(bytes);
    }
    debug!(path = %path.display(), "cached index segment does not match its name; deleting it");
    let _ = std::fs::remove_file(&path);
    None
}

/// Whether `dir` holds a file for segment `r` of its size: a presence
/// check that reads nothing. [`read_cached_segment`] verifies the bytes
/// when they are used.
pub(crate) fn cached_segment_present(dir: &Path, r: &SegmentRef) -> bool {
    std::fs::metadata(segment_cache_path(dir, &r.name))
        .is_ok_and(|m| m.is_file() && m.len() == r.size)
}

/// [`cached_segment_present`]; a file of another size is deleted (as
/// [`read_cached_segment`] deletes one that does not match its name), so
/// that the fetched copy can be cached in its place.
pub(crate) fn cached_segment_usable(dir: &Path, r: &SegmentRef) -> bool {
    let path = segment_cache_path(dir, &r.name);
    match std::fs::metadata(&path) {
        Ok(m) if m.is_file() && m.len() == r.size => true,
        Ok(m) if m.is_file() => {
            debug!(path = %path.display(), "cached index segment has another size; deleting it");
            let _ = std::fs::remove_file(&path);
            false
        }
        _ => false,
    }
}

/// Cache the bytes of segment `name` in `dir` (written once through a temp
/// file, never over an existing file). Best-effort.
pub(crate) fn write_cached_segment(dir: &Path, name: &ObjectName, bytes: &[u8]) {
    let path = segment_cache_path(dir, name);
    if path.exists() {
        return;
    }
    let result = (|| -> Result<()> {
        std::fs::create_dir_all(dir)?;
        let mut tmp = cache_dir::temp_file_beside(&dir.join(SEGMENT_TEMP_TARGET))?;
        tmp.write_all(bytes)?;
        match tmp.into_temp_path().persist_noclobber(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) if !path.exists() => e.path.persist(&path).map_err(|e| e.error.into()),
            Err(e) => Err(e.error.into()),
        }
    })();
    if let Err(e) = result {
        debug!(path = %path.display(), "cannot cache an index segment: {e}");
    }
}

#[cfg(test)]
mod tests;
