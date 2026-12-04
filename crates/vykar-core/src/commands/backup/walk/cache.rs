//! The walk's file-cache lookup: reuse a regular file's chunks from the
//! local file cache or the parent snapshot instead of reading it.

use crate::platform::fs;
use crate::repo::file_cache::{CachedChunks, FileCache, ParentReuseIndex, RetainedHit};

/// Outcome of looking up a file in the local file cache and parent reuse index.
///
/// Tri-state so the caller can route dataless (cloud-only macOS placeholder)
/// files into a never-open code path: hit reuses chunks from a prior snapshot
/// without touching the file, miss-with-dataless skips the file outright
/// rather than falling through to a normal `read()` which would trigger
/// asynchronous hydration via `fileproviderd`.
#[derive(Debug)]
pub(crate) enum CacheResolution {
    /// Reuse cached chunks; the file is not opened. The token is present
    /// when the chunks come from an exact match in the local file cache, so
    /// the write cache can keep the loaded entry instead of a copy.
    Hit(CachedChunks, Option<RetainedHit>),
    /// No reuse — caller should open + chunk normally.
    Miss,
    /// File is dataless and neither the local file cache nor the parent
    /// reuse index has a matching entry. Caller must skip the file (no
    /// hydration, no read).
    SkipDataless,
}

/// Resolve a cache hit by checking the file cache, falling back to the parent
/// reuse index.
///
/// Dataless files (`summary.is_dataless == true`) use a ctime-tolerant lookup
/// path: ctime is dropped from the equality check because `SF_DATALESS` flag
/// toggles bump ctime even when content is unchanged. They first try the
/// warm `FileCache` (matches on `(device, inode, size, mtime)`) and then fall
/// back to the parent-reuse index (matches on `(path, size, mtime)`); if both
/// miss, the result is `SkipDataless` — **never** `Miss`, so the caller
/// cannot accidentally read and hydrate.
pub(super) fn resolve_cache_hit(
    file_cache: &FileCache,
    parent_reuse_index: Option<&ParentReuseIndex>,
    abs_path: &str,
    summary: &fs::MetadataSummary,
    raw_path: bool,
) -> CacheResolution {
    // The parent-reuse index is keyed on the lossy display path (no inode), so
    // a non-UTF8 name could collide with a different file's entry — including a
    // valid-UTF8 name that contains U+FFFD. Bypass it entirely for raw-path
    // items; the inode-keyed local cache below is still safe.
    if summary.is_dataless {
        if let Some(chunks) = file_cache.lookup_dataless(
            abs_path,
            summary.device,
            summary.inode,
            summary.mtime_ns,
            summary.size,
        ) {
            // ctime was not compared, so the entry written for this file can
            // differ from the loaded one: no retain token.
            return CacheResolution::Hit(chunks, None);
        }
        if raw_path {
            return CacheResolution::SkipDataless;
        }
        return match parent_reuse_index
            .and_then(|idx| idx.lookup_dataless(abs_path, summary.size, summary.mtime_ns))
        {
            Some(chunks) => CacheResolution::Hit(chunks, None),
            None => CacheResolution::SkipDataless,
        };
    }

    let local = file_cache.lookup_retainable(
        abs_path,
        summary.device,
        summary.inode,
        summary.mtime_ns,
        summary.ctime_ns,
        summary.size,
    );
    if let Some((chunks, retained)) = local {
        return CacheResolution::Hit(chunks, Some(retained));
    }

    if raw_path {
        return CacheResolution::Miss;
    }

    let parent = parent_reuse_index
        .and_then(|idx| idx.lookup(abs_path, summary.size, summary.mtime_ns, summary.ctime_ns));
    match parent {
        Some(chunks) => CacheResolution::Hit(chunks, None),
        None => CacheResolution::Miss,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dataless_metadata(size: u64, mtime_ns: i64) -> fs::MetadataSummary {
        fs::MetadataSummary {
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime_ns,
            // ctime drifts when SF_DATALESS toggles — must NOT influence
            // the dataless-tolerant lookup.
            ctime_ns: 999_999,
            device: 0,
            inode: 0,
            nlink: 1,
            size,
            is_dataless: true,
        }
    }

    #[test]
    fn resolve_cache_hit_dataless_no_parent_returns_skip() {
        let file_cache = FileCache::new();
        let summary = dataless_metadata(4096, 1000);
        let res = resolve_cache_hit(&file_cache, None, "/src/a.txt", &summary, false);
        assert!(matches!(res, CacheResolution::SkipDataless));
    }

    #[test]
    fn resolve_cache_hit_dataless_with_parent_match_returns_hit() {
        use crate::repo::file_cache::{ParentReuseBuilder, ParentReusePolicy, ParentReuseRoot};
        use crate::snapshot::item::{Item, ItemType};
        use vykar_types::chunk_id::ChunkId;

        let item = Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1000,
            atime: None,
            // Parent ctime differs from the dataless one — the lookup must
            // ignore ctime and still hit.
            ctime: Some(2000),
            size: 4096,
            chunks: vec![crate::snapshot::item::ChunkRef {
                id: ChunkId::from_bytes([0xCC; 32]),
                size: 4096,
                csize: 2048,
            }],
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };
        let mut builder = ParentReuseBuilder::new(vec![ParentReuseRoot {
            abs_root: "/src".into(),
            policy: ParentReusePolicy::SkipRoot,
        }]);
        builder.push(item);
        let parent_index = builder.finish().unwrap();

        let file_cache = FileCache::new();
        let summary = dataless_metadata(4096, 1000);
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();
        let res = resolve_cache_hit(&file_cache, Some(&parent_index), &abs, &summary, false);
        match res {
            CacheResolution::Hit(chunks, retained) => {
                assert_eq!(chunks.len(), 1);
                assert!(retained.is_none(), "only exact local hits are retainable");
            }
            other => panic!("expected Hit, got {other:?}"),
        }
    }

    /// A raw-path item must bypass the (lossy-keyed) parent-reuse index on
    /// lookup: with a matching parent entry, `raw_path=false` hits but
    /// `raw_path=true` returns `Miss` — the U+FFFD-collision protection.
    #[test]
    fn resolve_cache_hit_raw_path_bypasses_parent_reuse() {
        use crate::repo::file_cache::{ParentReuseBuilder, ParentReusePolicy, ParentReuseRoot};
        use crate::snapshot::item::{Item, ItemType};
        use vykar_types::chunk_id::ChunkId;

        let item = Item {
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
            chunks: vec![crate::snapshot::item::ChunkRef {
                id: ChunkId::from_bytes([0xCC; 32]),
                size: 4096,
                csize: 2048,
            }],
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };
        let mut builder = ParentReuseBuilder::new(vec![ParentReuseRoot {
            abs_root: "/src".into(),
            policy: ParentReusePolicy::SkipRoot,
        }]);
        builder.push(item);
        let parent_index = builder.finish().unwrap();

        let file_cache = FileCache::new();
        let mut summary = dataless_metadata(4096, 1000);
        summary.is_dataless = false;
        summary.ctime_ns = 2000;
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();

        // Non-raw path: parent reuse hits.
        match resolve_cache_hit(&file_cache, Some(&parent_index), &abs, &summary, false) {
            CacheResolution::Hit(chunks, retained) => {
                assert_eq!(chunks.len(), 1);
                assert!(retained.is_none(), "only exact local hits are retainable");
            }
            other => panic!("expected Hit, got {other:?}"),
        }
        // Raw path: parent reuse bypassed → Miss.
        assert!(matches!(
            resolve_cache_hit(&file_cache, Some(&parent_index), &abs, &summary, true),
            CacheResolution::Miss
        ));
    }

    /// Helper: build a `FileCache` with a single warm dataless-eligible entry
    /// under `/src` keyed at `abs_path`. The stored ctime is intentionally
    /// far from any value the caller will pass in `summary.ctime_ns` so that
    /// any test asserting reuse must be ignoring ctime.
    fn warm_file_cache_with(
        abs_path: &str,
        device: u64,
        inode: u64,
        mtime_ns: i64,
        size: u64,
    ) -> FileCache {
        use crate::repo::file_cache::{CachedChunkRef, CachedChunks};
        use vykar_types::chunk_id::ChunkId;

        let mut cache = FileCache::new();
        cache.begin_sections(&["/src".to_string()], &[1]);
        cache.insert(
            abs_path,
            device,
            inode,
            mtime_ns,
            // Stored ctime far from the dataless summary's ctime — the
            // dataless lookup must ignore it.
            123_456_789,
            size,
            CachedChunks::Single(CachedChunkRef {
                id: ChunkId::from_bytes([0xAB; 32]),
                size: size as u32,
            }),
        );
        cache
    }

    #[test]
    fn resolve_cache_hit_warm_dataless_uses_local_cache() {
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();
        let device = 42;
        let inode = 7;
        let mtime_ns = 1_000;
        let size = 4096;

        let cache = warm_file_cache_with(&abs, device, inode, mtime_ns, size);
        let mut summary = dataless_metadata(size, mtime_ns);
        summary.device = device;
        summary.inode = inode;

        let res = resolve_cache_hit(&cache, None, &abs, &summary, false);
        match res {
            CacheResolution::Hit(chunks, retained) => {
                assert_eq!(chunks.len(), 1);
                assert!(retained.is_none(), "only exact local hits are retainable");
            }
            other => panic!("expected Hit from warm cache, got {other:?}"),
        }
    }

    /// An exact (non-dataless) local hit carries a retain token, unlike the
    /// dataless hit above, whose lookup does not compare ctime.
    #[test]
    fn resolve_cache_hit_exact_local_hit_is_retainable() {
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();
        let cache = warm_file_cache_with(&abs, 42, 7, 1_000, 4096);
        let mut summary = dataless_metadata(4096, 1_000);
        summary.device = 42;
        summary.inode = 7;
        summary.ctime_ns = 123_456_789;
        summary.is_dataless = false;
        match resolve_cache_hit(&cache, None, &abs, &summary, false) {
            CacheResolution::Hit(chunks, retained) => {
                assert_eq!(chunks.len(), 1);
                assert!(retained.is_some());
            }
            other => panic!("expected Hit, got {other:?}"),
        }
        // Any differing compared field is a miss, never a retained hit.
        summary.ctime_ns += 1;
        assert!(matches!(
            resolve_cache_hit(&cache, None, &abs, &summary, false),
            CacheResolution::Miss
        ));
    }

    #[test]
    fn resolve_cache_hit_warm_dataless_falls_back_to_parent() {
        use crate::repo::file_cache::{ParentReuseBuilder, ParentReusePolicy, ParentReuseRoot};
        use crate::snapshot::item::{Item, ItemType};
        use vykar_types::chunk_id::ChunkId;

        // Empty file cache — nothing matches in the warm path.
        let file_cache = FileCache::new();

        let item = Item {
            path: "a.txt".into(),
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: 1_000,
            atime: None,
            ctime: Some(2_000),
            size: 4096,
            chunks: vec![crate::snapshot::item::ChunkRef {
                id: ChunkId::from_bytes([0xCC; 32]),
                size: 4096,
                csize: 2048,
            }],
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };
        let mut builder = ParentReuseBuilder::new(vec![ParentReuseRoot {
            abs_root: "/src".into(),
            policy: ParentReusePolicy::SkipRoot,
        }]);
        builder.push(item);
        let parent_index = builder.finish().unwrap();

        let summary = dataless_metadata(4096, 1_000);
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();
        let res = resolve_cache_hit(&file_cache, Some(&parent_index), &abs, &summary, false);
        match res {
            CacheResolution::Hit(chunks, retained) => {
                assert_eq!(chunks.len(), 1);
                assert!(retained.is_none(), "only exact local hits are retainable");
            }
            other => panic!("expected Hit from parent index, got {other:?}"),
        }
    }

    #[test]
    fn resolve_cache_hit_warm_dataless_skips_when_neither_matches() {
        let file_cache = FileCache::new();
        let summary = dataless_metadata(4096, 1_000);
        let abs = std::path::Path::new("/src")
            .join("a.txt")
            .to_string_lossy()
            .to_string();
        let res = resolve_cache_hit(&file_cache, None, &abs, &summary, false);
        assert!(matches!(res, CacheResolution::SkipDataless));
    }
}
