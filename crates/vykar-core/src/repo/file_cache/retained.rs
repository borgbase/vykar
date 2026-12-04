//! Retained read-cache hits: the write cache keeps loaded entries instead of
//! copying them.

use std::collections::HashMap;

use tracing::warn;

use super::dense::DenseTable;
use super::entry::{FileCacheEntry, PathHash};
use super::section::CacheSection;

/// Proof that a read-cache lookup matched the stored entry on every metadata
/// field (`device`, `inode`, `mtime_ns`, `ctime_ns`, `size`) and returned its
/// chunk refs unchanged. The entry a backup writes for such a file is then
/// identical to the loaded one, so the write cache records only this path
/// hash and keeps the loaded entry instead of building a second copy (see
/// [`FileCache::insert_cache_hit`](super::FileCache::insert_cache_hit) and [`FileCache::absorb_read_sections`](super::FileCache::absorb_read_sections)).
/// It is a path hash, not a position in the loaded section's dense table,
/// so it stays valid however that table is edited.
///
/// Produced only by [`FileCache::lookup_retainable`](super::FileCache::lookup_retainable). Hits that do not come
/// from the read cache (parent-reuse index) or that do not compare every
/// field (dataless lookups ignore ctime) carry no token and are inserted.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RetainedHit(pub(super) PathHash);

/// Write-cache bookkeeping for one section's retained hits (runtime only).
#[derive(Debug, Clone, Default)]
pub(super) struct RetainedHits {
    /// Path hashes of read-cache hits and of re-read files whose loaded
    /// entry was overwritten in place (see [`FileCache::insert_reread`](super::FileCache::insert_reread)),
    /// in walk order (may repeat).
    pub(super) hashes: Vec<PathHash>,
    /// Entry count of the loaded section for this root: the size today's
    /// code pre-sized the write map to. Used to grow the miss map in one
    /// step when a run turns out to be mostly misses.
    pub(super) loaded_len: usize,
}

impl RetainedHits {
    /// Called before inserting a miss. Once the misses outnumber the hits
    /// and reach 1/16 of the loaded section, the run is mostly changed
    /// files: grow the map to the loaded size in one step, as the old
    /// pre-sized map was, rather than doubling up to it (each doubling holds
    /// the old and the new table at once). Earlier triggering is cheap even
    /// when wrong: an untouched reservation costs address space, not RSS.
    pub(super) fn reserve_for_miss(&self, entries: &mut HashMap<PathHash, FileCacheEntry>) {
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
pub(super) fn merge_retained(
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
