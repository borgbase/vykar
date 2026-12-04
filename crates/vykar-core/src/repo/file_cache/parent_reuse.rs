//! Parent reuse index: runtime-only cold-start fallback.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::entry::{CachedChunks, PathHash, hash_path};
use crate::snapshot::item::{Item, ItemType};

/// Runtime-only reuse index built from the latest matching snapshot.
/// Not persisted. Used as fallback when no valid local cache section exists.
pub struct ParentReuseIndex {
    entries: HashMap<PathHash, ParentEntry>,
}

pub(super) struct ParentEntry {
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
    pub(super) fn invert(&self, item_path: &str) -> Option<PathBuf> {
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

    /// Feed a single item. Takes the item by value (the caller does not need
    /// it again).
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
        let cached = CachedChunks::from_chunk_refs(&item.chunks);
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
    /// [`FileCache::lookup_dataless`](super::FileCache::lookup_dataless), which adds device+inode. The failure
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
pub(super) fn reconstruct_abs_path(item_path: &str, roots: &[ParentReuseRoot]) -> String {
    for root in roots {
        if let Some(abs) = root.invert(item_path) {
            return abs.to_string_lossy().to_string();
        }
    }
    item_path.to_string()
}
