use super::*;
use crate::commands::restore::test_support::{
    make_dir_item, make_file_item, make_file_item_with_size, make_symlink_item, serialize_items,
};
use crate::snapshot::item::Item;
use tempfile::tempdir;

/// Drains every batch into local accumulators so existing assertions can
/// keep operating on a single (files, chunks, verified_dirs) tuple.
#[allow(clippy::type_complexity)]
fn collect_all<F: FnMut(&str) -> bool>(
    stream: &[u8],
    dest: &Path,
    mut filter: F,
    xattrs_enabled: bool,
    stats: &mut RestoreStats,
) -> Result<(
    Vec<PlannedFile>,
    HashMap<ChunkId, ChunkTargets>,
    VerifiedDirs,
)> {
    let mut all_files: Vec<PlannedFile> = Vec::new();
    let mut all_chunks: HashMap<ChunkId, ChunkTargets> = HashMap::new();
    let mut all_verified = VerifiedDirs::new();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    stream_and_plan(
        stream,
        dest,
        &mut filter,
        xattrs_enabled,
        stats,
        usize::MAX,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |files, chunks, verified, _stats| {
            all_files.extend(files);
            for (k, v) in chunks {
                all_chunks.insert(k, v);
            }
            all_verified.clone_from(verified);
            Ok(())
        },
    )?;
    Ok((all_files, all_chunks, all_verified))
}

/// Like `collect_all` but also surfaces the hard-link tracking state
/// (`group_reps`, `pending_links`) for plan-level assertions.
#[allow(clippy::type_complexity)]
fn collect_with_hardlinks<F: FnMut(&str) -> bool>(
    stream: &[u8],
    dest: &Path,
    mut filter: F,
    stats: &mut RestoreStats,
) -> Result<(
    Vec<PlannedFile>,
    HashMap<HardlinkId, RepInfo>,
    Vec<PendingLink>,
)> {
    let mut all_files: Vec<PlannedFile> = Vec::new();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    stream_and_plan(
        stream,
        dest,
        &mut filter,
        false,
        stats,
        usize::MAX,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |files, _chunks, _verified, _stats| {
            all_files.extend(files);
            Ok(())
        },
    )?;
    Ok((all_files, group_reps, pending_links))
}

/// Build a regular-file Item carrying a hard-link group key.
fn hardlinked_file_item(path: &str, chunks: Vec<(u8, u32)>, dev: u64, ino: u64) -> Item {
    let mut item = make_file_item(path, chunks);
    item.hardlink = Some(HardlinkId { dev, ino });
    item
}

/// Two members of one group with matching size+mtime: the first is the
/// content-bearing representative (a `PlannedFile`); the second is queued in
/// `pending_links` and produces no second `PlannedFile`.
#[test]
fn stream_and_plan_matching_hardlink_member_is_pending_link() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let rep = hardlinked_file_item("a.txt", vec![(0xAA, 100)], 7, 42);
    // Identical size+mtime (both 0 / 100 bytes) → genuine link.
    let link = hardlinked_file_item("b.txt", vec![(0xAA, 100)], 7, 42);
    let stream = serialize_items(&[rep, link]);

    let mut stats = RestoreStats::default();
    let (files, group_reps, pending_links) =
        collect_with_hardlinks(&stream, dest, |_| true, &mut stats).unwrap();

    assert_eq!(files.len(), 1, "only the representative is a PlannedFile");
    assert_eq!(*files[0].rel_path, *Path::new("a.txt"));
    assert_eq!(group_reps.len(), 1);
    assert_eq!(pending_links.len(), 1);
    assert_eq!(pending_links[0].link_rel, Path::new("b.txt"));
    assert_eq!(pending_links[0].id, HardlinkId { dev: 7, ino: 42 });
}

/// Divergence guard (finding 1): two items share a `HardlinkId` but the
/// second's size/mtime diverge (simulated inode reuse / mid-backup
/// mutation) → it is NOT linked; it is planned as an independent file from
/// its own chunks. `pending_links` stays empty.
#[test]
fn stream_and_plan_divergent_hardlink_member_materialized_independently() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let rep = hardlinked_file_item("a.txt", vec![(0xAA, 100)], 7, 42);
    // Same id, but different content size → divergent member.
    let mut diverged = hardlinked_file_item("b.txt", vec![(0xBB, 200)], 7, 42);
    diverged.mtime = 999; // and a different mtime
    let stream = serialize_items(&[rep, diverged]);

    let mut stats = RestoreStats::default();
    let (files, group_reps, pending_links) =
        collect_with_hardlinks(&stream, dest, |_| true, &mut stats).unwrap();

    assert_eq!(files.len(), 2, "both members are content-bearing files");
    assert!(
        pending_links.is_empty(),
        "divergent member must not be linked"
    );
    assert_eq!(group_reps.len(), 1, "only the representative is recorded");
}

/// Finding 2: two members share a `HardlinkId` **and** the same `size`, but
/// carry different content (different chunk ids). The old `size + mtime`
/// gate would have linked them and silently discarded the second's content;
/// the chunk-fingerprint gate must reject the link and materialize the
/// member from its own chunks. This is the precise data-loss case the
/// weaker check missed.
#[test]
fn stream_and_plan_same_size_different_content_not_linked() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    // Identical size (100) and identical mtime (both 0), but different
    // chunk content (0xAA vs 0xBB) → divergent under the fingerprint gate.
    let rep = hardlinked_file_item("a.txt", vec![(0xAA, 100)], 7, 42);
    let collision = hardlinked_file_item("b.txt", vec![(0xBB, 100)], 7, 42);
    assert_eq!(rep.size, collision.size, "sizes must match for this test");
    assert_eq!(
        rep.mtime, collision.mtime,
        "mtimes must match for this test"
    );
    let stream = serialize_items(&[rep, collision]);

    let mut stats = RestoreStats::default();
    let (files, group_reps, pending_links) =
        collect_with_hardlinks(&stream, dest, |_| true, &mut stats).unwrap();

    assert_eq!(
        files.len(),
        2,
        "same-size-different-content member must materialize independently"
    );
    assert!(
        pending_links.is_empty(),
        "differing content must not be linked (would discard the member's own bytes)"
    );
    assert_eq!(group_reps.len(), 1, "only the representative is recorded");
}

/// Representative filtered out: when the first group member is excluded by
/// the filter, the first *surviving* member becomes the representative and
/// self-materializes from its own chunks — no dangling pending link.
#[test]
fn stream_and_plan_filtered_representative_promotes_survivor() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let excluded = hardlinked_file_item("excluded/a.txt", vec![(0xAA, 100)], 7, 42);
    let included = hardlinked_file_item("included/b.txt", vec![(0xAA, 100)], 7, 42);
    let stream = serialize_items(&[excluded, included]);

    let mut stats = RestoreStats::default();
    let (files, group_reps, pending_links) =
        collect_with_hardlinks(&stream, dest, |p| p.starts_with("included"), &mut stats).unwrap();

    assert_eq!(files.len(), 1, "the survivor self-materializes");
    assert_eq!(*files[0].rel_path, *Path::new("included/b.txt"));
    assert!(
        pending_links.is_empty(),
        "no link to a filtered representative"
    );
    assert_eq!(group_reps.len(), 1);
    assert_eq!(
        group_reps[&HardlinkId { dev: 7, ino: 42 }].rel_path,
        Path::new("included/b.txt")
    );
}

#[test]
fn classify_symlink_target_safe_relative() {
    assert_eq!(classify_symlink_target("foo/bar"), SymlinkSafety::Safe);
    assert_eq!(classify_symlink_target("file.txt"), SymlinkSafety::Safe);
    assert_eq!(classify_symlink_target("./foo"), SymlinkSafety::Safe);
}

#[cfg(unix)]
#[test]
fn classify_symlink_target_absolute_unix() {
    assert_eq!(
        classify_symlink_target("/etc/passwd"),
        SymlinkSafety::Absolute
    );
    assert_eq!(classify_symlink_target("/"), SymlinkSafety::Absolute);
}

#[test]
fn classify_symlink_target_dotdot_traversal() {
    assert_eq!(
        classify_symlink_target("../etc/passwd"),
        SymlinkSafety::EscapesParent
    );
    assert_eq!(
        classify_symlink_target("../../escape"),
        SymlinkSafety::EscapesParent
    );
}

#[test]
fn classify_symlink_target_dotdot_in_middle() {
    // Even targets that net-resolve inside warrant a warning — we do not
    // canonicalize because the snapshot's paths are not on disk yet.
    assert_eq!(
        classify_symlink_target("foo/../bar"),
        SymlinkSafety::EscapesParent
    );
}

#[cfg(unix)]
#[test]
fn stream_and_plan_warns_on_absolute_symlink() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![make_symlink_item("link", "/etc/passwd")];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    assert_eq!(stats.symlinks, 1);
    assert_eq!(stats.warnings.len(), 1);
    assert!(
        stats.warnings[0].contains("absolute target"),
        "got: {}",
        stats.warnings[0]
    );
    // Symlink was still created.
    assert!(
        dest.join("link")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn stream_and_plan_warns_on_dotdot_symlink() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![make_symlink_item("link", "../../escape")];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    assert_eq!(stats.symlinks, 1);
    assert_eq!(stats.warnings.len(), 1);
    assert!(
        stats.warnings[0].contains("outside its parent"),
        "got: {}",
        stats.warnings[0]
    );
}

#[test]
fn stream_and_plan_no_warning_on_safe_symlink() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![
        make_dir_item("d", 0o755),
        make_symlink_item("d/link", "sibling.txt"),
    ];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    assert_eq!(stats.symlinks, 1);
    assert!(stats.warnings.is_empty(), "got: {:?}", stats.warnings);
}

#[test]
fn sanitize_rejects_traversal_and_degenerate_paths() {
    // Each rejected input must carry the phrase identifying its rule.
    let rejected = [
        ("../etc/passwd", "unsafe path"),
        ("a/../etc/passwd", "unsafe path"),
        ("", "empty path"),
        ("./", "empty path"),
        (".", "empty path"),
    ];
    for (raw, phrase) in rejected {
        let err = sanitize_item_path(raw).unwrap_err().to_string();
        assert!(err.contains(phrase), "{raw:?}: got {err:?}");
    }

    // Slash-rooted: absolute on Unix, a bare RootDir component on Windows —
    // rejected either way.
    let err = sanitize_item_path("/etc/passwd").unwrap_err().to_string();
    assert!(
        err.contains("absolute path") || err.contains("unsafe path"),
        "got {err:?}"
    );

    // Drive-prefix components only exist on Windows ("C:x" parses as a
    // single Normal component on Unix).
    #[cfg(windows)]
    {
        let err = sanitize_item_path("C:evil").unwrap_err().to_string();
        assert!(err.contains("unsafe path"), "got {err:?}");
        let err = sanitize_item_path("C:\\evil").unwrap_err().to_string();
        assert!(err.contains("absolute path"), "got {err:?}");
    }
}

#[test]
fn sanitize_strips_cur_dir_components() {
    assert_eq!(
        sanitize_item_path("./a/./b").unwrap(),
        std::path::PathBuf::from("a/b")
    );
    assert_eq!(
        sanitize_item_path("a/b/").unwrap(),
        std::path::PathBuf::from("a/b")
    );
}

/// Build a regular-file Item carrying a raw (non-UTF8) path shadow.
#[cfg(unix)]
fn raw_path_item(raw: &[u8]) -> Item {
    use crate::snapshot::item::ItemRawNames;
    Item {
        raw_names: Some(ItemRawNames {
            path: Some(raw.to_vec()),
            link_target: None,
        }),
        ..Item::test_file(&String::from_utf8_lossy(raw))
    }
}

/// The byte sanitizer runs the same traversal checks as the string one:
/// absolute and `..` raw byte paths are rejected; a benign non-UTF8 name is
/// accepted and produces the exact bytes.
#[cfg(unix)]
#[test]
fn sanitize_item_into_byte_path_traversal_checks() {
    use std::os::unix::ffi::OsStrExt;
    let mut out = PathBuf::new();

    // Absolute byte path → rejected.
    let abs = raw_path_item(b"/etc/\x80pwd");
    assert!(
        sanitize_item_into(&abs, &mut out)
            .unwrap_err()
            .to_string()
            .contains("absolute path")
    );

    // `..` traversal in bytes → rejected.
    let dotdot = raw_path_item(b"../\x80escape");
    assert!(
        sanitize_item_into(&dotdot, &mut out)
            .unwrap_err()
            .to_string()
            .contains("unsafe path")
    );

    // Benign non-UTF8 relative name → accepted, exact bytes preserved.
    let benign = raw_path_item(b"sub/\x80ok.bin");
    sanitize_item_into(&benign, &mut out).unwrap();
    assert_eq!(out.as_os_str().as_bytes(), b"sub/\x80ok.bin");
}

/// Two distinct non-UTF8 names restore to two distinct files (no lossy
/// merge) — they appear as two separate planned files with the right bytes.
#[cfg(unix)]
#[test]
fn stream_and_plan_distinct_raw_names_two_files() {
    use std::os::unix::ffi::OsStrExt;
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![raw_path_item(b"\x80a.bin"), raw_path_item(b"\x80b.bin")];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (planned_files, _chunks, _verified) =
        collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    assert_eq!(planned_files.len(), 2);
    let mut names: Vec<Vec<u8>> = planned_files
        .iter()
        .map(|f| f.rel_path.as_os_str().as_bytes().to_vec())
        .collect();
    names.sort();
    assert_eq!(names, vec![b"\x80a.bin".to_vec(), b"\x80b.bin".to_vec()]);
}

/// A symlink with a non-UTF8 target is created with byte-identical target.
#[cfg(unix)]
#[test]
fn stream_and_plan_raw_symlink_target() {
    use crate::snapshot::item::{ItemRawNames, ItemType};
    use std::os::unix::ffi::OsStrExt;
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let raw_target = b"target-\x80";
    let item = Item {
        path: "link".into(),
        entry_type: ItemType::Symlink,
        mode: 0o777,
        uid: 0,
        gid: 0,
        user: None,
        group: None,
        mtime: 0,
        atime: None,
        ctime: None,
        size: 0,
        chunks: Vec::new(),
        link_target: Some(String::from_utf8_lossy(raw_target).into_owned()),
        xattrs: None,
        raw_names: Some(ItemRawNames {
            path: None,
            link_target: Some(raw_target.to_vec()),
        }),
        hardlink: None,
    };
    let stream = serialize_items(&[item]);

    let mut stats = RestoreStats::default();
    collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    let link = dest.join("link");
    let target = std::fs::read_link(&link).unwrap();
    assert_eq!(target.as_os_str().as_bytes(), raw_target);
}

// -----------------------------------------------------------------------
// stream_and_plan tests
// -----------------------------------------------------------------------

#[test]
fn stream_and_plan_dirs_before_files() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    // Serialize in reverse order: file before its parent dir.
    let items = vec![
        make_file_item("mydir/a.txt", vec![(0xAA, 100)]),
        make_dir_item("mydir", 0o755),
    ];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (planned_files, chunk_targets, _verified_dirs) =
        collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    // Directory was created (pass 1 runs before pass 2).
    assert!(dest.join("mydir").is_dir());
    assert_eq!(stats.dirs, 1);

    // File is in planned_files.
    assert_eq!(planned_files.len(), 1);
    assert_eq!(*planned_files[0].rel_path, *Path::new("mydir/a.txt"));
    assert_eq!(chunk_targets.len(), 1);
}

#[test]
fn stream_and_plan_respects_filter() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![
        make_dir_item("included", 0o755),
        make_dir_item("excluded", 0o755),
        make_file_item("included/a.txt", vec![(0xAA, 100)]),
        make_file_item("excluded/b.txt", vec![(0xBB, 200)]),
    ];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (planned_files, _chunk_targets, _verified_dirs) = collect_all(
        &stream,
        dest,
        |p: &str| p.starts_with("included"),
        false,
        &mut stats,
    )
    .unwrap();

    // Only the included directory was created.
    assert!(dest.join("included").is_dir());
    assert!(!dest.join("excluded").exists());
    assert_eq!(stats.dirs, 1);

    // Only the included file is planned.
    assert_eq!(planned_files.len(), 1);
    assert_eq!(*planned_files[0].rel_path, *Path::new("included/a.txt"));
}

#[test]
fn stream_and_plan_only_retains_files() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let n_dirs = 5;
    let m_files = 3;
    let mut items: Vec<Item> = Vec::new();
    for i in 0..n_dirs {
        items.push(make_dir_item(&format!("dir{i}"), 0o755));
    }
    for i in 0..m_files {
        items.push(make_file_item(
            &format!("dir0/file{i}.txt"),
            vec![((0xA0 + i) as u8, 100)],
        ));
    }
    // Add a symlink too — should not be in planned_files.
    items.push(make_symlink_item("dir0/link", "file0.txt"));
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (planned_files, _chunk_targets, _verified_dirs) =
        collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    assert_eq!(planned_files.len(), m_files as usize);
    assert_eq!(stats.dirs, n_dirs);
    assert_eq!(stats.symlinks, 1);
}

#[test]
fn stream_and_plan_decode_failure_leaves_partial_dirs() {
    // Extraction is not transactional: a decode error partway through the
    // stream may leave already-created directories on disk.  This test
    // documents that behavior as intentional.
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let mut stream = serialize_items(&[make_dir_item("aaa", 0o755)]);
    // Append garbage bytes to trigger a decode error after the first item.
    stream.extend_from_slice(&[0xFF, 0xFF, 0xFF]);

    let mut stats = RestoreStats::default();
    let result = collect_all(&stream, dest, |_| true, false, &mut stats);
    assert!(result.is_err());
    // The directory from before the corrupt bytes was still created.
    assert!(dest.join("aaa").is_dir());
}

#[test]
fn stream_and_plan_symlink_before_parent_dir() {
    // Symlink appears before its parent directory in the stream.
    // Single-pass should handle this via ensure_parent_exists_within_root
    // and then apply the correct mode when the directory item arrives.
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![
        make_symlink_item("mydir/link", "target"),
        make_dir_item("mydir", 0o750),
    ];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (_planned_files, _chunk_targets, verified_dirs) =
        collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    // Directory exists and is in verified_dirs.
    assert!(dest.join("mydir").is_dir());
    assert!(verified_dirs.contains(dest.join("mydir").as_path()));

    // Symlink was created and points to the right target.
    let link_path = dest.join("mydir/link");
    assert!(
        link_path
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read_link(&link_path).unwrap().to_str().unwrap(),
        "target"
    );

    // Directory has the correct mode from the directory item (not default).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dest.join("mydir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o750);
    }

    assert_eq!(stats.dirs, 1);
    assert_eq!(stats.symlinks, 1);
}

#[test]
fn stream_and_plan_file_before_parent_dir() {
    // File item appears before its parent directory in the stream.
    // The directory should still get its mode applied when the dir item
    // is processed later.
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![
        make_file_item("mydir/a.txt", vec![(0xAA, 100)]),
        make_dir_item("mydir", 0o750),
    ];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let (planned_files, chunk_targets, verified_dirs) =
        collect_all(&stream, dest, |_| true, false, &mut stats).unwrap();

    // Directory exists with correct mode.
    assert!(dest.join("mydir").is_dir());
    assert!(verified_dirs.contains(dest.join("mydir").as_path()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dest.join("mydir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o750);
    }

    // File is in planned_files.
    assert_eq!(planned_files.len(), 1);
    assert_eq!(*planned_files[0].rel_path, *Path::new("mydir/a.txt"));
    assert_eq!(chunk_targets.len(), 1);
    assert_eq!(stats.dirs, 1);
}

// -----------------------------------------------------------------------
// validate_and_prepare_dest tests
// -----------------------------------------------------------------------

#[test]
fn validate_dest_rejects_non_empty_directory() {
    let temp = tempdir().unwrap();
    // Create a file inside so it's non-empty.
    std::fs::write(temp.path().join("existing.txt"), b"data").unwrap();
    let err = validate_and_prepare_dest(temp.path().to_str().unwrap())
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("not empty"),
        "expected 'not empty' error, got: {err}"
    );
}

#[test]
fn validate_dest_sweeps_lone_reserved_temp_dir() {
    let temp = tempdir().unwrap();
    // A valid reserved temp dir (with nested content) is the only entry.
    let leftover = temp.path().join(".vykar-restore-0123456789abcdef");
    std::fs::create_dir_all(leftover.join("sub")).unwrap();
    std::fs::write(leftover.join("sub/f.txt"), b"data").unwrap();

    let dest = validate_and_prepare_dest(temp.path().to_str().unwrap()).unwrap();
    assert!(dest.is_dir());
    assert!(!leftover.exists());
    assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 0);
}

#[test]
fn validate_dest_preserves_near_miss_entries() {
    let temp = tempdir().unwrap();
    // A genuinely stale reserved temp dir — should be swept.
    std::fs::create_dir_all(temp.path().join(".vykar-restore-0123456789abcdef")).unwrap();
    // Near-miss directories — wrong suffix, wrong length.
    std::fs::create_dir_all(temp.path().join(".vykar-restore-notes")).unwrap();
    std::fs::create_dir_all(temp.path().join(".vykar-restore-0123456789abcde")).unwrap(); // 15
    std::fs::create_dir_all(temp.path().join(".vykar-restore-0123456789abcdef0")).unwrap(); // 17
    // A *file* named exactly like the valid pattern — not a directory.
    std::fs::write(
        temp.path().join(".vykar-restore-fedcba9876543210"),
        b"not a dir",
    )
    .unwrap();

    let err = validate_and_prepare_dest(temp.path().to_str().unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("not empty"), "got: {err}");
    // The valid reserved dir was still swept; the near-misses remain.
    assert!(!temp.path().join(".vykar-restore-0123456789abcdef").exists());
    assert!(temp.path().join(".vykar-restore-notes").exists());
    assert!(temp.path().join(".vykar-restore-0123456789abcde").exists());
    assert!(
        temp.path()
            .join(".vykar-restore-0123456789abcdef0")
            .exists()
    );
    assert!(
        temp.path()
            .join(".vykar-restore-fedcba9876543210")
            .is_file()
    );
}

#[cfg(unix)]
#[test]
fn validate_dest_preserves_symlink_named_like_pattern() {
    let temp = tempdir().unwrap();
    // A symlink whose name matches the valid pattern must not be followed
    // or swept (file_type does not follow it; is_dir() is false).
    std::os::unix::fs::symlink("/tmp", temp.path().join(".vykar-restore-aaaaaaaaaaaaaaaa"))
        .unwrap();
    let err = validate_and_prepare_dest(temp.path().to_str().unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("not empty"), "got: {err}");
    assert!(
        temp.path()
            .join(".vykar-restore-aaaaaaaaaaaaaaaa")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn validate_dest_accepts_empty_directory() {
    let temp = tempdir().unwrap();
    let dest = validate_and_prepare_dest(temp.path().to_str().unwrap()).unwrap();
    assert!(dest.is_dir());
}

#[test]
fn validate_dest_creates_non_existing_directory() {
    let temp = tempdir().unwrap();
    let new_dir = temp.path().join("brand-new");
    assert!(!new_dir.exists());
    let dest = validate_and_prepare_dest(new_dir.to_str().unwrap()).unwrap();
    assert!(dest.is_dir());
}

#[test]
fn validate_dest_creates_nested_non_existing_directory() {
    let temp = tempdir().unwrap();
    let new_dir = temp.path().join("a/b/c");
    assert!(!new_dir.exists());
    let dest = validate_and_prepare_dest(new_dir.to_str().unwrap()).unwrap();
    assert!(dest.is_dir());
}

// -----------------------------------------------------------------------
// item.size invariant tests
// -----------------------------------------------------------------------

#[test]
fn stream_and_plan_rejects_size_without_chunks() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![make_file_item_with_size("a.txt", 100, vec![])];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let err = match collect_all(&stream, dest, |_| true, false, &mut stats) {
        Ok(_) => panic!("expected size-vs-chunks mismatch error"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("chunk sizes sum to"),
        "expected size-vs-chunks mismatch error, got: {err}"
    );
}

#[test]
fn stream_and_plan_rejects_size_mismatch_with_chunks() {
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    // item.size = 100 but chunk sums to 50.
    let items = vec![make_file_item_with_size("a.txt", 100, vec![(0xAA, 50)])];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let err = match collect_all(&stream, dest, |_| true, false, &mut stats) {
        Ok(_) => panic!("expected size-vs-chunks mismatch error"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("chunk sizes sum to"),
        "expected size-vs-chunks mismatch error, got: {err}"
    );
}

// -----------------------------------------------------------------------
// batch boundary tests
// -----------------------------------------------------------------------

#[test]
fn stream_and_plan_invokes_flush_on_batch_boundary() {
    // batch_size = 2, 5 file items → flushes of size 2, 2, 1.
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items: Vec<Item> = (0..5)
        .map(|i| make_file_item(&format!("f{i}.txt"), vec![(0xA0 + i as u8, 100)]))
        .collect();
    let stream = serialize_items(&items);

    let mut sizes: Vec<usize> = Vec::new();
    let mut stats = RestoreStats::default();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    stream_and_plan(
        &stream,
        dest,
        &mut |_| true,
        false,
        &mut stats,
        2,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |files, _chunks, _verified, _stats| {
            sizes.push(files.len());
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(sizes, vec![2, 2, 1]);
}

#[cfg(unix)]
#[test]
fn stream_and_plan_staging_dir_mode_preserves_setgid_and_owner_rwx() {
    // The staged dir must be owner-rwx (writable during population) AND
    // keep setgid — a bare 0o700 would strip setgid and change non-root gid
    // inheritance. The deferred node still carries the captured final mode.
    use std::os::unix::fs::PermissionsExt;

    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![make_dir_item("d", 0o2775)];
    let stream = serialize_items(&items);

    let mut stats = RestoreStats::default();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    let plan = stream_and_plan(
        &stream,
        dest,
        &mut |_| true,
        false,
        &mut stats,
        usize::MAX,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |_files, _chunks, _verified, _stats| Ok(()),
    )
    .unwrap();

    let staged = dest.join("d");
    let mode = std::fs::metadata(&staged).unwrap().permissions().mode();
    assert_eq!(mode & 0o2000, 0o2000, "setgid lost during population");
    assert_eq!(
        mode & 0o700,
        0o700,
        "owner-rwx not forced during population"
    );

    // The captured (final) mode is held on the node, not the staging mode.
    assert_eq!(plan.dirs.len(), 1);
    assert_eq!(plan.dirs[0].mode, 0o2775);
}

#[test]
fn stream_and_plan_final_flush_invoked_with_no_files() {
    // No regular file items — final flush still invoked once with empty
    // contents so callers see post-stream verified_dirs for dir-only
    // restores.
    let temp = tempdir().unwrap();
    let dest = &temp.path().canonicalize().unwrap();

    let items = vec![make_dir_item("only-a-dir", 0o755)];
    let stream = serialize_items(&items);

    let mut flush_calls = 0usize;
    let mut last_verified = VerifiedDirs::new();
    let mut stats = RestoreStats::default();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    stream_and_plan(
        &stream,
        dest,
        &mut |_| true,
        false,
        &mut stats,
        100,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |files, chunks, verified, _stats| {
            flush_calls += 1;
            assert!(files.is_empty());
            assert!(chunks.is_empty());
            last_verified.clone_from(verified);
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(flush_calls, 1);
    assert!(last_verified.contains(dest.join("only-a-dir").as_path()));
}

// -----------------------------------------------------------------------
// Duplicate-path conflicts
// -----------------------------------------------------------------------

/// Plan + stage `items` into `<base>/dest` with the given batch size.
/// `<base>/outside/victim` exists as a write target a symlink can aim at.
struct ConflictFixture {
    _temp: tempfile::TempDir,
    dest: PathBuf,
    victim: PathBuf,
}

const VICTIM_BYTES: &[u8] = b"victim-original";

fn conflict_fixture() -> ConflictFixture {
    let temp = tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let dest = base.join("dest");
    std::fs::create_dir(&dest).unwrap();
    std::fs::create_dir(base.join("outside")).unwrap();
    let victim = base.join("outside/victim");
    std::fs::write(&victim, VICTIM_BYTES).unwrap();
    ConflictFixture {
        _temp: temp,
        dest,
        victim,
    }
}

fn plan_and_stage(items: &[Item], dest: &Path, batch_size: usize) -> Result<StreamPlan> {
    let stream = serialize_items(items);
    let mut stats = RestoreStats::default();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    stream_and_plan(
        &stream,
        dest,
        &mut |_| true,
        false,
        &mut stats,
        batch_size,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |files, _chunks, verified, _stats| {
            stage_batch_files(&files, dest, verified, &CancelToken::new())
        },
    )
}

fn assert_conflict(res: Result<StreamPlan>, rel: &str) {
    let err = match res {
        Ok(_) => panic!("expected a conflict at '{rel}'"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains(&format!("conflicting entries at '{rel}'")),
        "got: {err}"
    );
}

#[cfg(unix)]
fn victim_link(fx_victim: &Path) -> Item {
    make_symlink_item("x", fx_victim.to_str().unwrap())
}

/// The reported finding: file then symlink at one path, one batch.
#[cfg(unix)]
#[test]
fn conflict_file_then_symlink_same_batch() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item("x", vec![(0xAA, 100)]),
        victim_link(&fx.victim),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
    assert_eq!(std::fs::read(&fx.victim).unwrap(), VICTIM_BYTES);
}

#[cfg(unix)]
#[test]
fn conflict_symlink_then_file() {
    let fx = conflict_fixture();
    let items = vec![
        victim_link(&fx.victim),
        make_file_item("x", vec![(0xAA, 100)]),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
    assert_eq!(std::fs::read(&fx.victim).unwrap(), VICTIM_BYTES);
}

#[cfg(unix)]
#[test]
fn conflict_empty_file_then_symlink() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item_with_size("x", 0, vec![]),
        victim_link(&fx.victim),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
    assert_eq!(std::fs::read(&fx.victim).unwrap(), VICTIM_BYTES);
}

/// File staged in batch 1; the symlink in batch 2 must not replace it.
#[cfg(unix)]
#[test]
fn conflict_file_then_symlink_across_batches() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item("x", vec![(0xAA, 100)]),
        victim_link(&fx.victim),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, 1), "x");
    assert_eq!(std::fs::read(&fx.victim).unwrap(), VICTIM_BYTES);
    assert!(
        std::fs::symlink_metadata(fx.dest.join("x"))
            .unwrap()
            .is_file()
    );
}

#[test]
fn conflict_file_then_file() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item("x", vec![(0xAA, 100)]),
        make_file_item("x", vec![(0xBB, 50)]),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
}

/// A declared dir must not land on a symlink: `create_dir_all` would follow
/// it and the dir's mode would be applied to the link target.
#[cfg(unix)]
#[test]
fn conflict_dir_onto_symlink_to_dir() {
    use std::os::unix::fs::PermissionsExt;
    let fx = conflict_fixture();
    let items = vec![
        make_dir_item("d", 0o750),
        make_symlink_item("x", "d"),
        make_dir_item("x", 0o777),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
    let mode = std::fs::metadata(fx.dest.join("d"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o750, "'d' must keep its own staging mode");
}

#[test]
fn conflict_dir_then_dir() {
    let fx = conflict_fixture();
    let items = vec![make_dir_item("x", 0o755), make_dir_item("x", 0o755)];
    assert_conflict(plan_and_stage(&items, &fx.dest, usize::MAX), "x");
}

#[test]
fn conflict_dir_onto_file() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item("x", vec![(0xAA, 100)]),
        make_dir_item("x", 0o755),
    ];
    assert_conflict(plan_and_stage(&items, &fx.dest, 1), "x");
}

/// An implicit parent created for an earlier child may still be declared.
#[test]
fn implicit_parent_then_declared_dir_is_not_a_conflict() {
    let fx = conflict_fixture();
    let items = vec![
        make_file_item("a/f", vec![(0xAA, 100)]),
        make_dir_item("a", 0o755),
    ];
    let plan = plan_and_stage(&items, &fx.dest, usize::MAX).unwrap();
    assert_eq!(plan.dirs.len(), 1);
    let md = std::fs::symlink_metadata(fx.dest.join("a/f")).unwrap();
    assert!(md.is_file());
    assert_eq!(md.len(), 100, "staging sizes non-empty files");
}

/// Continue mode: plan + stage with every file treated as damaged, i.e.
/// truncated to a tombstone right after its batch, as the orchestrator does.
fn plan_and_tombstone(items: &[Item], dest: &Path) -> Result<StreamPlan> {
    let stream = serialize_items(items);
    let mut stats = RestoreStats::default();
    let mut group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let mut pending_links: Vec<PendingLink> = Vec::new();
    let mut tombstones: HashSet<PathBuf> = HashSet::new();
    stream_and_plan(
        &stream,
        dest,
        &mut |_| true,
        false,
        &mut stats,
        1,
        &mut group_reps,
        &mut pending_links,
        &CancelToken::new(),
        |mut files, _chunks, verified, stats| {
            stage_batch_files(&files, dest, verified, &CancelToken::new())?;
            let failed = (0..files.len())
                .map(|i| (i, "damaged".to_string()))
                .collect();
            super::super::discard_damaged(&mut files, &failed, dest, &mut tombstones, stats)
        },
    )
}

/// A dropped file keeps its name as a tombstone, so a later file, symlink
/// or directory at the same path still aborts, as in strict mode.
#[test]
fn conflict_after_damaged_file_is_still_detected() {
    let later = [
        make_file_item("x", vec![(0xBB, 50)]),
        make_symlink_item("x", "elsewhere"),
        make_dir_item("x", 0o755),
    ];
    for item in later {
        let fx = conflict_fixture();
        let items = vec![make_file_item("x", vec![(0xAA, 100)]), item];
        assert_conflict(plan_and_tombstone(&items, &fx.dest), "x");
        let md = std::fs::symlink_metadata(fx.dest.join("x")).unwrap();
        assert!(md.is_file() && md.len() == 0, "the tombstone must stay");
    }
}

/// Plan state is held for up to `RESTORE_BATCH_FILES` files (and every
/// directory of the restore), so per-entry size is a memory budget.
#[test]
#[cfg(target_pointer_width = "64")]
fn plan_entry_sizes() {
    assert_eq!(std::mem::size_of::<PlannedFile>(), 56);
    assert_eq!(std::mem::size_of::<PlannedNode>(), 48);
    assert_eq!(std::mem::size_of::<ChunkTargets>(), 32);
    assert_eq!(
        std::mem::size_of::<super::super::read_groups::PlannedBlob>(),
        72
    );
}
