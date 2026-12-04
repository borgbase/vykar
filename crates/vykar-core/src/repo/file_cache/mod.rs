use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::platform::fs::path_starts_with;
use vykar_types::snapshot_id::SnapshotId;

mod dense;
mod entry;
mod parent_reuse;
mod persist;
mod retained;
mod section;

pub use entry::{CachedChunkRef, CachedChunks, FileCacheEntry};
pub use parent_reuse::{ParentReuseBuilder, ParentReuseIndex, ParentReusePolicy, ParentReuseRoot};
pub(crate) use persist::{FILE_CACHE_LOCK_WAIT, FileCacheLock, FileCacheLockError, FileCacheStamp};
pub(crate) use retained::RetainedHit;
pub use section::CacheSection;

use entry::hash_path;
use retained::{RetainedHits, merge_retained};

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

    /// Remove sections whose anchor snapshot no longer exists; returns the
    /// anchors of the removed sections (what a merged save must not take back
    /// from another process's copy, see `Repo::save_file_cache_if_dirty`).
    pub(crate) fn invalidate_missing_snapshots(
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
}

#[cfg(test)]
mod tests;
