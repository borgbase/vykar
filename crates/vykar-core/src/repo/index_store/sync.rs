//! Fetching `index.d/` objects, and bringing an in-memory index to a head
//! ([`sync_index`]).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tracing::debug;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::head::fetch_head;
use super::objects::{decode_base_v2_to_temp, open_segment_v2_in_place};
use super::{MAX_HEAD_RETRIES, invalid, object_key};
use crate::cache_paths::TEMP_ANCHOR_FILE;
use crate::index::LiveIndex;
use crate::index::head::{IndexHead, ObjectName};
use crate::index::table::{self, ChunkTable, IndexState};

/// What [`fetch_all`] got.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Fetched {
    /// Every object, in key order.
    All(Vec<Vec<u8>>),
    /// The position in `keys` of the first absent object.
    Absent(usize),
}

/// GET `keys` with up to `width` requests in flight. Absence and errors
/// are reported for the first failing key in key order.
pub(crate) fn fetch_all(
    storage: &dyn StorageBackend,
    keys: &[String],
    width: usize,
) -> Result<Fetched> {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let width = width.clamp(1, keys.len().max(1));
    if width == 1 {
        let mut out = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            match storage.get(key)? {
                Some(bytes) => out.push(bytes),
                None => return Ok(Fetched::Absent(i)),
            }
        }
        return Ok(Fetched::All(out));
    }
    /// `None`: skipped after another key failed or was absent.
    type Slot = Option<Result<Option<Vec<u8>>>>;
    let next = AtomicUsize::new(0);
    let results: Mutex<Vec<Slot>> = Mutex::new((0..keys.len()).map(|_| None).collect());
    std::thread::scope(|scope| {
        for _ in 0..width {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(key) = keys.get(i) else { break };
                    let r = storage.get(key);
                    let failed = !matches!(r, Ok(Some(_)));
                    if let Some(slot) = results.lock().unwrap_or_else(|e| e.into_inner()).get_mut(i)
                    {
                        *slot = Some(r);
                    }
                    if failed {
                        // Let the other workers drain; nothing more is needed.
                        next.store(keys.len(), Ordering::Relaxed);
                        break;
                    }
                }
            });
        }
    });
    let mut out = Vec::with_capacity(keys.len());
    let results = results.into_inner().unwrap_or_else(|e| e.into_inner());
    for (i, r) in results.into_iter().enumerate() {
        match r {
            Some(Ok(Some(bytes))) => out.push(bytes),
            Some(Ok(None)) => return Ok(Fetched::Absent(i)),
            Some(Err(e)) => return Err(e),
            // Dispatch is in key order, so a skipped key lies after one that
            // failed or was absent, which returned above.
            None => {
                let key = keys.get(i).map_or("an index object", String::as_str);
                return Err(VykarError::Other(format!(
                    "index object fetch stopped before {key}"
                )));
            }
        }
    }
    Ok(Fetched::All(out))
}

/// What [`sync_index`] had to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncSource {
    /// The live index or a local table already held the head's state.
    UpToDate,
    /// The base was local; `segments` were applied (from the local cache or
    /// fetched).
    CaughtUp { segments: usize },
    /// The base was downloaded, and `segments` applied over it.
    Downloaded { segments: usize },
}

/// Where the local index files live for one sync.
pub(crate) struct CacheLocation<'a> {
    /// The per-repo cache dir holding `index_base.*` and `index_segment.*`,
    /// when the repository has one and local files may be used. A base the
    /// sync downloads is published there.
    pub dir: Option<&'a Path>,
    /// The repository's index, when one is loaded: its table and applied
    /// segments are used without re-verification (verified when loaded).
    pub live: Option<&'a LiveIndex>,
    /// Whether local files may be used at all (`false` for `check`, which
    /// verifies every object the head names; nothing local is read or
    /// written).
    pub use_local: bool,
}

/// An index at a head's state, with no edits.
pub(crate) struct SyncedIndex {
    /// The head synced to; a re-read one if a named object vanished.
    pub head: IndexHead,
    pub index: LiveIndex,
    pub source: SyncSource,
}

/// Path of the anchor named by [`TEMP_ANCHOR_FILE`].
fn temp_anchor() -> PathBuf {
    std::env::temp_dir().join(TEMP_ANCHOR_FILE)
}

/// Where temp files of a table go: in `dir` when it exists or can be
/// created, otherwise in the system temp dir.
pub(crate) fn cache_anchor(dir: Option<&Path>) -> PathBuf {
    match dir {
        Some(d) if std::fs::create_dir_all(d).is_ok() => table::table_anchor(d),
        _ => temp_anchor(),
    }
}

/// Delete the local index files in `dir` that `head` does not name, by the
/// rules of [`table::prune_local_index_files`].
pub(crate) fn prune_local_files(dir: Option<&Path>, head: &IndexHead) {
    let Some(dir) = dir else {
        return;
    };
    let base = head.base.as_ref().map(|b| b.name);
    let segments: HashSet<ObjectName> = head.segments.iter().map(|s| s.name).collect();
    let deleted =
        table::prune_local_index_files(dir, base.as_ref(), &segments, table::TABLE_KEEP_AGE);
    if deleted > 0 {
        debug!(deleted, "deleted old local index files");
    }
}

/// Bring an index to `head`:
/// 1. the table: the live index's when its base is `head`'s, else
///    `index_base.<name>` in `location.dir`, else the base object (fetched,
///    decoded, published in the dir); the empty table without a base;
/// 2. the applied segments: the live index's when it has the same base and
///    its segments are a prefix of `head`'s (only the rest is applied),
///    else every segment of `head`;
/// 3. each needed segment: fetched unless the local cache holds it (all
///    at once, up to `width` requests in flight) and cached; read from the
///    local cache when its turn comes, decoded and applied in the head's
///    order.
///
/// Readers take no lock, so a fold may delete the objects of the head they
/// read. A missing object is answered by re-reading the head: a head that
/// still names it as live means it is lost (no writer deletes an object the
/// current head names), and the read fails with
/// [`VykarError::IndexObjectMissing`]; otherwise a fold moved the head and
/// the read is retried on the new one, at most [`MAX_HEAD_RETRIES`] times.
pub(crate) fn sync_index(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    head: IndexHead,
    location: CacheLocation<'_>,
    width: usize,
) -> Result<SyncedIndex> {
    sync_index_gated(storage, crypto, head, location, width, &mut || {})
}

/// [`sync_index`]; each attempt calls `before_apply` once it holds its
/// table and the bytes of every segment it fetches, before the first segment
/// is read from the local cache, decrypted or applied. On a retry it is
/// called again: callers make the later calls no-ops.
pub(crate) fn sync_index_gated(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    mut head: IndexHead,
    location: CacheLocation<'_>,
    width: usize,
    before_apply: &mut dyn FnMut(),
) -> Result<SyncedIndex> {
    let mut retries = 0;
    loop {
        let missing = match sync_once(storage, crypto, &head, &location, width, before_apply)? {
            Attempt::Synced(index, source) => {
                if location.use_local {
                    prune_local_files(location.dir, &head);
                }
                return Ok(SyncedIndex {
                    head,
                    index: *index,
                    source,
                });
            }
            Attempt::Missing(missing) => missing,
        };
        let fresh = fetch_head(storage, crypto)?;
        if fresh.live_objects().any(|n| n == missing.name) {
            return Err(VykarError::IndexObjectMissing {
                kind: missing.kind,
                key: object_key(&missing.name),
            });
        }
        if retries == MAX_HEAD_RETRIES {
            return Err(VykarError::IndexHeadUnstable);
        }
        retries += 1;
        debug!(
            attempt = retries,
            object = %missing.name.to_hex(),
            "index object vanished, the head moved; retrying on the new head"
        );
        head = fresh;
    }
}

/// An object a head names that storage does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MissingObject {
    name: ObjectName,
    /// `"base"` or `"segment"`.
    kind: &'static str,
}

/// One attempt of [`sync_index`].
enum Attempt {
    Synced(Box<LiveIndex>, SyncSource),
    /// An object named live by the attempted head is absent.
    Missing(MissingObject),
}

fn sync_once(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    head: &IndexHead,
    location: &CacheLocation<'_>,
    width: usize,
    before_apply: &mut dyn FnMut(),
) -> Result<Attempt> {
    let dir = location.dir.filter(|_| location.use_local);
    let live = location
        .live
        .filter(|l| location.use_local && l.is_loaded());
    let base_name = head.base.as_ref().map(|b| b.name);
    let base_entries = head.base.as_ref().map_or(0, |b| b.entries);

    // 1-2. The starting index and the segments still to apply; `None`: the
    // base must be downloaded (after the segments, so that a missing segment
    // costs no base download).
    let start: Option<(LiveIndex, usize)> = match live.filter(|l| l.state().base == base_name) {
        Some(l)
            if l.state().segments.len() <= head.segments.len()
                && head
                    .segments
                    .iter()
                    .map(|s| s.name)
                    .zip(l.state().segments.iter())
                    .all(|(a, b)| a == *b) =>
        {
            Some((l.loaded_state(), l.state().segments.len()))
        }
        Some(l) => l.table().map(|t| (LiveIndex::from_table(Arc::clone(t)), 0)),
        None => match &head.base {
            None => Some((LiveIndex::from_table(Arc::new(ChunkTable::empty())), 0)),
            Some(base_ref) => dir
                .and_then(|d| ChunkTable::open_file(&table::base_table_path(d, &base_ref.name)))
                .filter(|t| t.len() as u64 == base_ref.entries)
                .map(|t| (LiveIndex::from_table(Arc::new(t)), 0)),
        },
    };
    let from = start.as_ref().map_or(0, |(_, k)| *k);
    let pending = head
        .segments
        .get(from..)
        .ok_or_else(|| invalid("index segment position out of range"))?;

    // 3. The segments: which the local cache holds (read when applied, one
    // at a time), then one fetch for the rest.
    let local: Vec<bool> = pending
        .iter()
        .map(|r| dir.is_some_and(|d| table::cached_segment_usable(d, r)))
        .collect();
    let mut bytes: Vec<Option<Vec<u8>>> = vec![None; pending.len()];
    let wanted: Vec<usize> = (0..pending.len())
        .filter(|&i| !local.get(i).copied().unwrap_or(false))
        .collect();
    if !wanted.is_empty() {
        let keys: Vec<String> = wanted
            .iter()
            .filter_map(|&i| pending.get(i))
            .map(|r| object_key(&r.name))
            .collect();
        match fetch_all(storage, &keys, width)? {
            Fetched::All(fetched) => {
                for (&i, b) in wanted.iter().zip(fetched) {
                    if let Some(slot) = bytes.get_mut(i) {
                        *slot = Some(b);
                    }
                }
            }
            Fetched::Absent(k) => {
                let seg = wanted.get(k).and_then(|&i| pending.get(i)).ok_or_else(|| {
                    VykarError::Other(format!(
                        "index object fetch reported position {k} out of range"
                    ))
                })?;
                return Ok(Attempt::Missing(MissingObject {
                    name: seg.name,
                    kind: "segment",
                }));
            }
        }
    }

    let downloaded = start.is_none();
    let mut index = match start {
        Some((index, _)) => index,
        None => {
            let base_ref = head
                .base
                .as_ref()
                .ok_or_else(|| VykarError::Other("BUG: no base to download".into()))?;
            let Some(object) = storage.get(&object_key(&base_ref.name))? else {
                return Ok(Attempt::Missing(MissingObject {
                    name: base_ref.name,
                    kind: "base",
                }));
            };
            let tmp = decode_base_v2_to_temp(base_ref, object, crypto, &cache_anchor(dir))?;
            // Only a failed verification is damage; a local I/O error
            // (opening or mapping the decoded file) stays one.
            let table =
                ChunkTable::install(tmp, Some(base_ref.name), dir).map_err(|e| match e {
                    VykarError::InvalidFormat(_) => {
                        invalid("decoded index base failed verification")
                    }
                    e => e,
                })?;
            LiveIndex::from_table(Arc::new(table))
        }
    };
    if index.table().map_or(0, |t| t.len() as u64) != base_entries {
        return Err(invalid(
            "index base holds another entry count than its head names",
        ));
    }
    // Everything this attempt fetches is held: the caller's wait (the file
    // cache load at open) ends before the segments' buffers are built.
    before_apply();
    for (r, b) in pending.iter().zip(bytes) {
        let mut b = match b {
            Some(b) => b,
            // Found locally above; it can have gone, or not match its name
            // (read_cached_segment deletes such a file): fetch it.
            None => match dir.and_then(|d| table::read_cached_segment(d, r)) {
                Some(b) => b,
                None => match storage.get(&object_key(&r.name))? {
                    Some(b) => b,
                    None => {
                        return Ok(Attempt::Missing(MissingObject {
                            name: r.name,
                            kind: "segment",
                        }));
                    }
                },
            },
        };
        // A fetched segment is cached once it matches its name: it is then
        // the object storage holds, byte for byte.
        let seg = open_segment_v2_in_place(r, &mut b, crypto, |verified| {
            if let Some(d) = dir {
                table::write_cached_segment(d, &r.name, verified);
            }
        })?;
        drop(b);
        index.apply_segment(r.name, &seg)?;
    }
    if *index.state() != IndexState::of_head(head) {
        return Err(invalid("index state after sync differs from the head"));
    }
    let source = if downloaded {
        SyncSource::Downloaded {
            segments: pending.len(),
        }
    } else if pending.is_empty() {
        SyncSource::UpToDate
    } else {
        SyncSource::CaughtUp {
            segments: pending.len(),
        }
    };
    Ok(Attempt::Synced(Box::new(index), source))
}
