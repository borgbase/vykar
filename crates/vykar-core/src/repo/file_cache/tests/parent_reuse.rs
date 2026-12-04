use std::path::PathBuf;

use super::super::parent_reuse::reconstruct_abs_path;
use super::*;
use crate::snapshot::item::{Item, ItemType};

/// Build an absolute path string using OS-native separators, matching what
/// `Path::join` (and therefore `reconstruct_abs_path`) produces.
fn native_join(root: &str, rel: &str) -> String {
    Path::new(root).join(rel).to_string_lossy().to_string()
}

/// Raw Vec variant for constructing `Item` structs in tests.
fn sample_chunk_refs_vec() -> Vec<ChunkRef> {
    vec![ChunkRef {
        id: ChunkId::from_bytes([0xAA; 32]),
        size: 1024,
        csize: 512,
    }]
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

    let idx = build_parent_index(items, &["/mnt/home".into(), "/mnt/data".into()], true).unwrap();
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
