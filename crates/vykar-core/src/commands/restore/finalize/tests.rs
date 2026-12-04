use super::*;
use std::path::PathBuf;
use tempfile::tempdir;

/// Reserved-shape temp dir name for a test staging root inside `dest`.
fn temp_name() -> &'static str {
    ".vykar-restore-0123456789abcdef"
}

/// Build a `PlannedFile` for a file already written at `temp_root/rel`.
fn planned(rel: &str, size: u64) -> PlannedFile {
    PlannedFile {
        rel_path: PathBuf::from(rel).into(),
        total_size: size,
        mode: 0o644,
        mtime: 0,
        uid: 0,
        gid: 0,
        xattrs: None,
    }
}

/// True if `dir` still contains any `.vykar-restore-*` entry.
fn has_reserved_temp(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .unwrap()
        .any(|e| super::super::is_reserved_temp_dir_name(&e.unwrap().file_name()))
}

/// Mirror the restore orchestrator's finalization phase: apply metadata,
/// then move into dest. A metadata error triggers the pre-finalization
/// `cleanup` (force-remove the temp root); `move_temp_to_dest` owns its
/// own cleanup (rollback).
fn finalize_phase(files: &[PlannedFile], temp_root: &Path, dest_root: &Path) -> Result<()> {
    let mut stats = RestoreStats::default();
    if let Err(e) = apply_file_metadata(
        files,
        temp_root,
        false,
        false,
        &mut stats,
        &CancelToken::new(),
    ) {
        let _ = force_remove_temp_tree(temp_root);
        return Err(e);
    }
    move_temp_to_dest(temp_root, dest_root)
}

#[test]
fn round_trip_nested_dirs_and_symlinks_land_in_dest() {
    let dest = tempdir().unwrap();
    let dest_root = dest.path();
    let temp_root = dest_root.join(temp_name());
    std::fs::create_dir_all(temp_root.join("sub/deep")).unwrap();
    std::fs::write(temp_root.join("top.txt"), b"top-data").unwrap();
    std::fs::write(temp_root.join("sub/a.txt"), b"a-data").unwrap();
    std::fs::write(temp_root.join("sub/deep/b.txt"), b"b-data").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("a.txt", temp_root.join("sub/link")).unwrap();

    let files = [
        planned("top.txt", 8),
        planned("sub/a.txt", 6),
        planned("sub/deep/b.txt", 6),
    ];
    finalize_phase(&files, &temp_root, dest_root).unwrap();

    assert_eq!(
        std::fs::read(dest_root.join("top.txt")).unwrap(),
        b"top-data"
    );
    assert_eq!(
        std::fs::read(dest_root.join("sub/a.txt")).unwrap(),
        b"a-data"
    );
    assert_eq!(
        std::fs::read(dest_root.join("sub/deep/b.txt")).unwrap(),
        b"b-data"
    );
    #[cfg(unix)]
    assert_eq!(
        std::fs::read_link(dest_root.join("sub/link")).unwrap(),
        Path::new("a.txt")
    );
    // Temp dir is gone.
    assert!(!has_reserved_temp(dest_root));
}

#[test]
fn dest_fsync_failure_rolls_back_and_cleans_dest() {
    let _guard = FaultGuard;
    FAULT_DIR_FSYNC.with(|c| c.set(true));

    let dest = tempdir().unwrap();
    let dest_root = dest.path();
    let temp_root = dest_root.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    std::fs::write(temp_root.join("f.txt"), b"data").unwrap();

    let files = [planned("f.txt", 4)];
    let err = finalize_phase(&files, &temp_root, dest_root).unwrap_err();
    assert!(err.to_string().contains("fsync"), "got: {err}");
    // Rollback moved the entry back into temp_root, then discarded it.
    assert_eq!(std::fs::read_dir(dest_root).unwrap().count(), 0);
}

#[test]
fn forward_rename_failure_after_one_move_rolls_back() {
    let _guard = FaultGuard;
    // Two top-level entries: first rename succeeds, second fails.
    FAULT_FORWARD_RENAME.with(|c| c.set(Some(1)));

    let dest = tempdir().unwrap();
    let dest_root = dest.path();
    let temp_root = dest_root.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    std::fs::write(temp_root.join("a.txt"), b"aa").unwrap();
    std::fs::write(temp_root.join("b.txt"), b"bb").unwrap();

    let files = [planned("a.txt", 2), planned("b.txt", 2)];
    let err = finalize_phase(&files, &temp_root, dest_root).unwrap_err();
    assert!(err.to_string().contains("failed to move"), "got: {err}");
    // Rollback restored an empty dest.
    assert_eq!(std::fs::read_dir(dest_root).unwrap().count(), 0);
}

#[test]
fn rollback_rename_failure_leaves_both_and_reports() {
    let _guard = FaultGuard;
    FAULT_FORWARD_RENAME.with(|c| c.set(Some(1)));
    FAULT_ROLLBACK_RENAME.with(|c| c.set(true));

    let dest = tempdir().unwrap();
    let dest_root = dest.path();
    let temp_root = dest_root.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    std::fs::write(temp_root.join("a.txt"), b"aa").unwrap();
    std::fs::write(temp_root.join("b.txt"), b"bb").unwrap();

    let files = [planned("a.txt", 2), planned("b.txt", 2)];
    let err = finalize_phase(&files, &temp_root, dest_root).unwrap_err();
    assert!(
        err.to_string().contains("remove them before retrying"),
        "got: {err}"
    );
    // Both locations remain: one entry moved into dest, the temp dir stays.
    assert!(temp_root.is_dir());
    // dest has the temp dir plus exactly one moved entry.
    let names: Vec<_> = std::fs::read_dir(dest_root)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(has_reserved_temp(dest_root));
    assert_eq!(
        names.len(),
        2,
        "expected temp dir + one moved entry, got: {names:?}"
    );
}

#[cfg(unix)]
#[test]
fn force_remove_handles_restrictive_dirs() {
    use std::os::unix::fs::PermissionsExt;

    // (i) reserved leftover containing an empty 000 subdir.
    let dest = tempdir().unwrap();
    let leftover = dest.path().join(temp_name());
    let locked_sub = leftover.join("locked");
    std::fs::create_dir_all(&locked_sub).unwrap();
    std::fs::set_permissions(&locked_sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Plain remove_dir_all EACCESes on the 000 subdir.
    assert!(std::fs::remove_dir_all(&leftover).is_err());
    force_remove_temp_tree(&leftover).unwrap();
    assert!(!leftover.exists());

    // (ii) the reserved leftover dir itself is mode 000.
    let dest2 = tempdir().unwrap();
    let leftover2 = dest2.path().join(temp_name());
    std::fs::create_dir_all(&leftover2).unwrap();
    std::fs::write(leftover2.join("inner.txt"), b"x").unwrap();
    std::fs::set_permissions(&leftover2, std::fs::Permissions::from_mode(0o000)).unwrap();
    assert!(std::fs::remove_dir_all(&leftover2).is_err());
    force_remove_temp_tree(&leftover2).unwrap();
    assert!(!leftover2.exists());
}

#[cfg(windows)]
#[test]
fn force_remove_does_not_follow_dir_symlink() {
    let dest = tempdir().unwrap();
    // A target directory outside the leftover, with a file we must not lose.
    let target = dest.path().join("target");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("keep.txt"), b"keep").unwrap();

    let leftover = dest.path().join(temp_name());
    std::fs::create_dir_all(&leftover).unwrap();
    // Directory symlink inside the leftover pointing at `target`.
    std::os::windows::fs::symlink_dir(&target, leftover.join("link")).unwrap();

    force_remove_temp_tree(&leftover).unwrap();
    assert!(!leftover.exists());
    // The symlink target and its contents are untouched.
    assert_eq!(std::fs::read(target.join("keep.txt")).unwrap(), b"keep");
}

/// `create_hardlinks` links a queued member to its representative inside
/// `temp_root`: the link shares the representative's inode and content, and
/// `stats.hardlinks` is incremented.
#[cfg(unix)]
#[test]
fn create_hardlinks_links_member_to_representative() {
    use std::os::unix::fs::MetadataExt;

    let dest = tempdir().unwrap();
    // Canonicalize the base: production derives temp_root from the
    // canonicalized dest_root, and the containment check compares against
    // it (matters on macOS where /var is a symlink to /private/var).
    let temp_root = dest.path().canonicalize().unwrap().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    // Representative already materialized in temp_root.
    std::fs::write(temp_root.join("a.txt"), b"shared-content").unwrap();

    let id = HardlinkId { dev: 1, ino: 2 };
    let mut group_reps = HashMap::new();
    group_reps.insert(
        id,
        RepInfo {
            rel_path: PathBuf::from("a.txt"),
            size: 14,
            // create_hardlinks does not read the fingerprint (the gate is in
            // stream_and_plan); a placeholder is sufficient here.
            chunks_fp: [0u8; 32],
        },
    );
    let pending = [PendingLink {
        link_rel: PathBuf::from("b.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        false,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();

    assert_eq!(stats.hardlinks, 1);
    let a_ino = std::fs::metadata(temp_root.join("a.txt")).unwrap().ino();
    let b_ino = std::fs::metadata(temp_root.join("b.txt")).unwrap().ino();
    assert_eq!(a_ino, b_ino, "link must share the representative's inode");
    assert_eq!(
        std::fs::read(temp_root.join("b.txt")).unwrap(),
        b"shared-content"
    );
}

/// A pending link whose representative is missing is a (theoretically
/// unreachable) internal-consistency violation: it must be fatal, not a
/// silently-dropped file. Asserts `create_hardlinks` returns `Err` and
/// counts no link.
#[test]
fn create_hardlinks_missing_representative_is_fatal() {
    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();

    let id = HardlinkId { dev: 9, ino: 9 };
    let group_reps: HashMap<HardlinkId, RepInfo> = HashMap::new();
    let pending = [PendingLink {
        link_rel: PathBuf::from("orphan.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    let err = create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        false,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert_eq!(stats.hardlinks, 0);
    assert!(err.contains("no recorded representative"), "got: {err}");
}

/// Finding 1: a pending link whose parent is a symlink escaping `temp_root`
/// must be rejected — the containment check runs unconditionally, even when
/// the (symlinked) parent already exists. Asserts `create_hardlinks` returns
/// `Err` and that nothing is written through the symlink to the outside dir.
#[cfg(unix)]
#[test]
fn create_hardlinks_rejects_symlinked_parent_escape() {
    let dest = tempdir().unwrap();
    let base = dest.path().canonicalize().unwrap();
    let temp_root = base.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    // A directory outside temp_root that the planted symlink resolves to.
    let outside = base.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    // Representative inside temp_root.
    std::fs::write(temp_root.join("a.txt"), b"shared-content").unwrap();
    // Planted symlink: temp_root/evil -> outside (exists, resolves out).
    std::os::unix::fs::symlink(&outside, temp_root.join("evil")).unwrap();

    let id = HardlinkId { dev: 1, ino: 2 };
    let mut group_reps = HashMap::new();
    group_reps.insert(
        id,
        RepInfo {
            rel_path: PathBuf::from("a.txt"),
            size: 14,
            chunks_fp: [0u8; 32],
        },
    );
    let pending = [PendingLink {
        link_rel: PathBuf::from("evil/payload.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    let result = create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        false,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    );

    assert!(result.is_err(), "escaping parent must be rejected");
    assert_eq!(stats.hardlinks, 0);
    assert!(
        !outside.join("payload.txt").exists(),
        "nothing may be written through the escaping symlink"
    );
}

/// Findings 3 + 4: when `hard_link` fails, the copy fallback produces an
/// independent inode that (a) carries the representative's mode — including
/// setgid — and xattrs via the normal finalization path, and (b) is counted
/// as a `hardlink_copy`, never a `hardlink`.
#[cfg(unix)]
#[test]
fn create_hardlinks_copy_fallback_preserves_mode_and_counts_as_copy() {
    use std::os::unix::fs::MetadataExt;

    let _guard = FaultGuard;
    FAULT_HARD_LINK.with(|c| c.set(true)); // force the copy fallback

    let dest = tempdir().unwrap();
    let temp_root = dest.path().canonicalize().unwrap().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    let rep_abs = temp_root.join("a.txt");
    std::fs::write(&rep_abs, b"shared-content").unwrap();
    // Representative carries a distinctive mode (setgid + 0o750).
    let rep_mode = 0o2750;
    fs::apply_mode(&rep_abs, rep_mode).unwrap();
    // Best-effort xattr on the representative; only asserted if it stuck
    // (tmpfs/overlay in CI may not support user xattrs).
    let xattr_ok = xattr::set(&rep_abs, "user.vykar_test", b"v1").is_ok();

    let id = HardlinkId { dev: 1, ino: 2 };
    let mut group_reps = HashMap::new();
    group_reps.insert(
        id,
        RepInfo {
            rel_path: PathBuf::from("a.txt"),
            size: 14,
            chunks_fp: [0u8; 32],
        },
    );
    let pending = [PendingLink {
        link_rel: PathBuf::from("b.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    // xattrs_enabled = true so the copy carries the rep's xattrs.
    let copied = create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        true,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();

    // Counted as a copy, not a hard link.
    assert_eq!(stats.hardlink_copies, 1);
    assert_eq!(stats.hardlinks, 0);
    // Finding 3: copied bytes are returned so the caller can add them to
    // total_bytes (a true hard link would return 0).
    assert_eq!(copied, b"shared-content".len() as u64);

    let link_abs = temp_root.join("b.txt");
    let rep_meta = std::fs::metadata(&rep_abs).unwrap();
    let link_meta = std::fs::metadata(&link_abs).unwrap();
    // Separate inode (a real copy, not a shared one).
    assert_ne!(rep_meta.ino(), link_meta.ino(), "copy must be a new inode");
    // Same content.
    assert_eq!(std::fs::read(&link_abs).unwrap(), b"shared-content");
    // Mode (incl. setgid) carried over.
    assert_eq!(
        link_meta.mode() & 0o7777,
        rep_mode,
        "copy must carry the representative's mode (setgid preserved)"
    );
    if xattr_ok {
        assert_eq!(
            xattr::get(&link_abs, "user.vykar_test").unwrap().as_deref(),
            Some(&b"v1"[..]),
            "copy must carry the representative's xattrs"
        );
    }
}

/// Plant a symlink to an external secret at the link's exact path, run
/// `create_hardlinks`, and return its error plus the secret's path.
#[cfg(unix)]
fn hardlink_onto_planted_symlink(force_copy: bool) -> (VykarError, PathBuf, tempfile::TempDir) {
    let _guard = FaultGuard;
    FAULT_HARD_LINK.with(|c| c.set(force_copy));

    let dest = tempdir().unwrap();
    let base = dest.path().canonicalize().unwrap();
    let temp_root = base.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();

    let outside = base.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let secret = outside.join("secret.txt");
    std::fs::write(&secret, b"DO-NOT-OVERWRITE").unwrap();

    std::fs::write(temp_root.join("a.txt"), b"rep-content").unwrap();
    std::os::unix::fs::symlink(&secret, temp_root.join("b.txt")).unwrap();

    let id = HardlinkId { dev: 1, ino: 2 };
    let mut group_reps = HashMap::new();
    group_reps.insert(
        id,
        RepInfo {
            rel_path: PathBuf::from("a.txt"),
            size: 11,
            chunks_fp: [0u8; 32],
        },
    );
    let pending = [PendingLink {
        link_rel: PathBuf::from("b.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    let err = create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        false,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap_err();
    assert!(
        std::fs::symlink_metadata(temp_root.join("b.txt"))
            .unwrap()
            .file_type()
            .is_symlink(),
        "the existing entry must not be unlinked"
    );
    assert_eq!(stats.hardlink_copies, 0);
    (err, secret, dest)
}

/// A symlink at the link's exact path (two snapshot entries at one path)
/// aborts the restore. With `hard_link` forced to fail, the copy fallback's
/// `O_EXCL` refuses the existing entry, and the secret stays untouched.
#[cfg(unix)]
#[test]
fn create_hardlinks_copy_fallback_does_not_follow_symlink_at_dest() {
    let (err, secret, _dest) = hardlink_onto_planted_symlink(true);
    assert!(
        err.to_string().contains("conflicting entries at 'b.txt'"),
        "got: {err}"
    );
    assert_eq!(std::fs::read(&secret).unwrap(), b"DO-NOT-OVERWRITE");
}

/// Without the fault, `hard_link` itself fails `EEXIST`, which aborts as a
/// conflict and never reaches the copy fallback.
#[cfg(unix)]
#[test]
fn create_hardlinks_eexist_aborts_without_copy_fallback() {
    let (err, secret, _dest) = hardlink_onto_planted_symlink(false);
    assert!(
        err.to_string().contains("conflicting entries at 'b.txt'"),
        "got: {err}"
    );
    assert_eq!(std::fs::read(&secret).unwrap(), b"DO-NOT-OVERWRITE");
}

// -----------------------------------------------------------------------
// Continue mode: links to damaged representatives
// -----------------------------------------------------------------------

/// Staging root with healthy rep `c.txt` and damaged (tombstoned) reps
/// `a.txt` and `d.txt`. Ids: 1 → a, 2 → c, 3 → d.
struct DamagedFixture {
    _dest: tempfile::TempDir,
    temp_root: PathBuf,
    group_reps: HashMap<HardlinkId, RepInfo>,
    tombstones: HashSet<PathBuf>,
}

fn hid(n: u64) -> HardlinkId {
    HardlinkId { dev: 1, ino: n }
}

fn damaged_fixture() -> DamagedFixture {
    let dest = tempdir().unwrap();
    let temp_root = dest.path().canonicalize().unwrap().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    std::fs::write(temp_root.join("a.txt"), b"").unwrap();
    std::fs::write(temp_root.join("c.txt"), b"healthy").unwrap();
    std::fs::write(temp_root.join("d.txt"), b"").unwrap();
    let rep = |p: &str, size| RepInfo {
        rel_path: PathBuf::from(p),
        size,
        chunks_fp: [0u8; 32],
    };
    let group_reps = HashMap::from([
        (hid(1), rep("a.txt", 9)),
        (hid(2), rep("c.txt", 7)),
        (hid(3), rep("d.txt", 9)),
    ]);
    let tombstones = HashSet::from([PathBuf::from("a.txt"), PathBuf::from("d.txt")]);
    DamagedFixture {
        _dest: dest,
        temp_root,
        group_reps,
        tombstones,
    }
}

fn link(rel: &str, id: HardlinkId) -> PendingLink {
    PendingLink {
        link_rel: PathBuf::from(rel),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }
}

fn run_links(fx: &mut DamagedFixture, links: &[PendingLink]) -> (Result<u64>, RestoreStats) {
    let mut stats = RestoreStats::default();
    let res = create_hardlinks(
        links,
        &fx.group_reps,
        &fx.temp_root,
        false,
        false,
        &mut fx.tombstones,
        &mut stats,
        &CancelToken::new(),
    );
    (res, stats)
}

fn assert_conflict_at_b(res: Result<u64>) {
    let err = res.unwrap_err().to_string();
    assert!(err.contains("conflicting entries at 'b.txt'"), "got: {err}");
}

#[test]
fn damaged_link_free_path_is_reported_and_tombstoned() {
    let mut fx = damaged_fixture();
    let (res, stats) = run_links(&mut fx, &[link("sub/b.txt", hid(1))]);
    res.unwrap();
    assert_eq!(stats.hardlinks, 0);
    assert_eq!(stats.damaged_total, 1);
    assert_eq!(stats.damaged[0].path, PathBuf::from("sub/b.txt"));
    assert!(stats.damaged[0].reason.contains("a.txt"));
    assert!(fx.tombstones.contains(Path::new("sub/b.txt")));
    assert_eq!(
        std::fs::metadata(fx.temp_root.join("sub/b.txt"))
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn damaged_link_onto_staged_file_conflicts() {
    let mut fx = damaged_fixture();
    std::fs::write(fx.temp_root.join("b.txt"), b"other").unwrap();
    let (res, _) = run_links(&mut fx, &[link("b.txt", hid(1))]);
    assert_conflict_at_b(res);
    assert_eq!(std::fs::read(fx.temp_root.join("b.txt")).unwrap(), b"other");
}

#[test]
fn damaged_and_healthy_link_at_same_path_conflict_in_either_order() {
    for links in [
        [link("b.txt", hid(1)), link("b.txt", hid(2))],
        [link("b.txt", hid(2)), link("b.txt", hid(1))],
    ] {
        let mut fx = damaged_fixture();
        let (res, _) = run_links(&mut fx, &links);
        assert_conflict_at_b(res);
    }
}

#[test]
fn two_damaged_links_at_same_path_conflict() {
    let mut fx = damaged_fixture();
    let (res, _) = run_links(&mut fx, &[link("b.txt", hid(1)), link("b.txt", hid(3))]);
    assert_conflict_at_b(res);
}

#[cfg(unix)]
#[test]
fn damaged_link_rejects_symlinked_parent_escape() {
    let mut fx = damaged_fixture();
    let outside = fx.temp_root.parent().unwrap().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, fx.temp_root.join("evil")).unwrap();
    let (res, stats) = run_links(&mut fx, &[link("evil/b.txt", hid(1))]);
    let err = res.unwrap_err().to_string();
    assert!(err.contains("outside destination"), "got: {err}");
    assert_eq!(stats.damaged_total, 0);
    assert!(!outside.join("b.txt").exists());
}

/// The metadata pass never follows a symlink at a file's leaf: `O_NOFOLLOW`
/// fails the open, and the target's mode and mtime stay unchanged.
#[cfg(unix)]
#[test]
fn apply_file_metadata_does_not_follow_symlink_leaf() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dest = tempdir().unwrap();
    let base = dest.path().canonicalize().unwrap();
    let temp_root = base.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    let victim = base.join("victim");
    std::fs::write(&victim, b"victim").unwrap();
    std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o640)).unwrap();
    let before = std::fs::metadata(&victim).unwrap();
    std::os::unix::fs::symlink(&victim, temp_root.join("x")).unwrap();

    let mut pf = planned("x", 6);
    pf.mode = 0o4777;
    pf.mtime = 1_000_000_000;
    let mut stats = RestoreStats::default();
    let res = apply_file_metadata(
        std::slice::from_ref(&pf),
        &temp_root,
        false,
        false,
        &mut stats,
        &CancelToken::new(),
    );
    assert!(res.is_err(), "open through a symlink leaf must fail");
    let after = std::fs::metadata(&victim).unwrap();
    assert_eq!(after.mode(), before.mode());
    assert_eq!(after.mtime(), before.mtime());
    assert_eq!(after.mtime_nsec(), before.mtime_nsec());
    assert_eq!(std::fs::read(&victim).unwrap(), b"victim");
}

/// Finding (representative replacement): a malformed snapshot replaces the
/// representative's path with a symlink to an external file before relinking.
/// `create_hardlinks` must refuse — never following the symlink to copy host
/// data, never linking it — and leave the external file untouched.
#[cfg(unix)]
#[test]
fn create_hardlinks_rejects_symlink_replaced_representative() {
    let dest = tempdir().unwrap();
    let base = dest.path().canonicalize().unwrap();
    let temp_root = base.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();

    // External file the (replaced) representative now points at.
    let outside = base.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let secret = outside.join("secret.txt");
    std::fs::write(&secret, b"HOST-SECRET").unwrap();

    // The representative path is a symlink, not the regular file we planned.
    std::os::unix::fs::symlink(&secret, temp_root.join("a.txt")).unwrap();

    let id = HardlinkId { dev: 1, ino: 2 };
    let mut group_reps = HashMap::new();
    group_reps.insert(
        id,
        RepInfo {
            rel_path: PathBuf::from("a.txt"),
            size: 11,
            chunks_fp: [0u8; 32],
        },
    );
    let pending = [PendingLink {
        link_rel: PathBuf::from("b.txt"),
        id,
        mtime: 0,
        uid: 0,
        gid: 0,
    }];

    let mut stats = RestoreStats::default();
    let err = create_hardlinks(
        &pending,
        &group_reps,
        &temp_root,
        false,
        false,
        &mut HashSet::new(),
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();

    assert!(err.contains("was replaced before relinking"), "got: {err}");
    // External data was neither read into a copy nor linked.
    assert_eq!(std::fs::read(&secret).unwrap(), b"HOST-SECRET");
    assert!(
        !temp_root.join("b.txt").exists(),
        "no link/copy may be produced from a replaced representative"
    );
    assert_eq!(stats.hardlinks, 0);
    assert_eq!(stats.hardlink_copies, 0);
}

#[test]
fn split_unix_nanos_handles_negative_values() {
    let (secs, nanos) = split_unix_nanos(-1);
    assert_eq!(secs, -1);
    assert_eq!(nanos, 999_999_999);
}

#[test]
fn split_unix_nanos_handles_positive_values() {
    let (secs, nanos) = split_unix_nanos(1_500_000_000);
    assert_eq!(secs, 1);
    assert_eq!(nanos, 500_000_000);
}

// -----------------------------------------------------------------------
// Metadata ordering + ownership args (recorder seam, runs unprivileged).
// -----------------------------------------------------------------------

fn recorded_ops() -> Vec<(&'static str, u32, u32)> {
    METADATA_OPS.with(|c| c.borrow().clone())
}

fn recorded_tags() -> Vec<&'static str> {
    recorded_ops().into_iter().map(|(t, _, _)| t).collect()
}

#[test]
fn apply_file_metadata_root_order_and_chown_args() {
    let _guard = FaultGuard;
    METADATA_OPS.with(|c| c.borrow_mut().clear());

    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    std::fs::write(temp_root.join("f.txt"), b"data").unwrap();

    let mut pf = planned("f.txt", 4);
    pf.uid = 4242;
    pf.gid = 8484;
    let files = [pf];

    let mut stats = RestoreStats::default();
    // restore_as_root = true exercises the privileged branch even though the
    // test process is unprivileged (fchown fails → warning, op recorded).
    apply_file_metadata(
        &files,
        &temp_root,
        false,
        true,
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();

    assert_eq!(recorded_tags(), vec!["chown", "xattr", "chmod", "mtime"]);
    let chown = recorded_ops()
        .into_iter()
        .find(|(t, _, _)| *t == "chown")
        .unwrap();
    assert_eq!((chown.1, chown.2), (4242, 8484));
}

#[test]
fn apply_dir_metadata_root_order_and_chown_args() {
    let _guard = FaultGuard;
    METADATA_OPS.with(|c| c.borrow_mut().clear());

    let dest = tempdir().unwrap();
    let d = dest.path().join("d");
    std::fs::create_dir_all(&d).unwrap();

    let mut dirs = vec![PlannedNode {
        path: d.into(),
        mode: 0o755,
        mtime: 0,
        uid: 11,
        gid: 22,
        xattrs: None,
    }];
    let mut stats = RestoreStats::default();
    apply_dir_metadata(&mut dirs, true, &mut stats);

    assert_eq!(recorded_tags(), vec!["chown", "xattr", "chmod", "mtime"]);
    let chown = recorded_ops()
        .into_iter()
        .find(|(t, _, _)| *t == "chown")
        .unwrap();
    assert_eq!((chown.1, chown.2), (11, 22));
}

#[cfg(unix)]
#[test]
fn apply_symlink_metadata_root_order_and_chown_args() {
    let _guard = FaultGuard;
    METADATA_OPS.with(|c| c.borrow_mut().clear());

    let dest = tempdir().unwrap();
    let link = dest.path().join("l");
    std::os::unix::fs::symlink("target", &link).unwrap();

    let syms = vec![PlannedNode {
        path: link.into(),
        mode: 0,
        mtime: 0,
        uid: 33,
        gid: 44,
        xattrs: None,
    }];
    let mut stats = RestoreStats::default();
    apply_symlink_metadata(&syms, true, &mut stats, &CancelToken::new()).unwrap();

    // No chmod for symlinks.
    assert_eq!(recorded_tags(), vec!["lchown", "xattr", "mtime"]);
    let chown = recorded_ops()
        .into_iter()
        .find(|(t, _, _)| *t == "lchown")
        .unwrap();
    assert_eq!((chown.1, chown.2), (33, 44));
}

#[test]
fn apply_dir_metadata_sorts_deepest_first() {
    let _guard = FaultGuard;
    let dest = tempdir().unwrap();
    // Build nested staging dirs so apply_mode/utimes don't error.
    std::fs::create_dir_all(dest.path().join("a/b/c")).unwrap();

    let node = |rel: &str| PlannedNode {
        path: dest.path().join(rel).into(),
        mode: 0o755,
        mtime: 0,
        uid: 0,
        gid: 0,
        xattrs: None,
    };
    // Intentionally shallow-first input order.
    let mut dirs = vec![node("a"), node("a/b"), node("a/b/c")];
    let mut stats = RestoreStats::default();
    apply_dir_metadata(&mut dirs, false, &mut stats);

    let order: Vec<_> = dirs.iter().map(|d| d.path.to_path_buf()).collect();
    assert_eq!(order[0], dest.path().join("a/b/c"));
    assert_eq!(order[2], dest.path().join("a"));
}

// -----------------------------------------------------------------------
// Umask-robust reopen (the PermissionDenied → chmod 0o600 → retry branch).
// -----------------------------------------------------------------------

#[cfg(unix)]
#[test]
fn apply_file_metadata_recovers_from_permission_denied_reopen() {
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;

    let _guard = FaultGuard;
    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    let fpath = temp_root.join("f.txt");
    std::fs::write(&fpath, b"data").unwrap();
    // Stage the file at a genuinely owner-unwritable mode (simulating a
    // restrictive-umask create). This makes the recovery `chmod 0o600`
    // load-bearing: without it, the *retry* open would hit the real 0o400
    // file and fail EACCES on a non-root process — so the test would only
    // pass because the recovery chmod actually grants owner-write.
    std::fs::set_permissions(&fpath, std::fs::Permissions::from_mode(0o400)).unwrap();

    // Reset the call counter — earlier (unguarded) tests on a reused thread
    // may have incremented it.
    OPEN_WRITABLE_CALLS.with(|c| c.set(0));
    // Force the FIRST open to PermissionDenied (the umask outcome we cannot
    // reproduce without mutating the global umask); the retry (call 1) opens
    // the real file, which only succeeds because recovery chmod'd it 0o600.
    OPEN_WRITABLE_FAULT.with(|c| c.set(Some((0, io::ErrorKind::PermissionDenied))));

    // Probe whether this fs accepts a user.* xattr; if so we assert it lands.
    let xattr_ok = {
        let probe = temp_root.join(".probe");
        std::fs::write(&probe, b"p").unwrap();
        let ok = xattr::set(&probe, "user.vykar.test", b"1").is_ok();
        let _ = std::fs::remove_file(&probe);
        ok
    };

    let mut pf = planned("f.txt", 4);
    pf.mode = 0o400; // captured final mode is read-only
    let mut x = HashMap::new();
    x.insert("user.vykar.test".to_string(), b"v".to_vec());
    pf.xattrs = Some(Box::new(x));
    let files = [pf];

    let mut stats = RestoreStats::default();
    // (1) reopen recovers → Ok.
    apply_file_metadata(
        &files,
        &temp_root,
        true,
        false,
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(
        OPEN_WRITABLE_CALLS.with(|c| c.get()),
        2,
        "expected one retry"
    );

    // (3) final captured mode is applied (not the 0o600 staging mode).
    let mode = std::fs::metadata(&fpath).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o400);

    // (2) xattr restored — proves staging to 0o600 let setxattr succeed.
    if xattr_ok {
        assert_eq!(
            xattr::get(&fpath, "user.vykar.test").unwrap(),
            Some(b"v".to_vec())
        );
    }
}

#[cfg(unix)]
#[test]
fn apply_file_metadata_non_permission_open_error_not_retried() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = FaultGuard;
    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    let fpath = temp_root.join("f.txt");
    std::fs::write(&fpath, b"data").unwrap();
    // A distinctive mode to detect any staging chmod (which would set 0o600).
    std::fs::set_permissions(&fpath, std::fs::Permissions::from_mode(0o642)).unwrap();

    OPEN_WRITABLE_CALLS.with(|c| c.set(0));
    // (4) Non-PermissionDenied error on the first open must NOT be retried.
    OPEN_WRITABLE_FAULT.with(|c| c.set(Some((0, io::ErrorKind::NotFound))));

    let files = [planned("f.txt", 4)];
    let mut stats = RestoreStats::default();
    let err = apply_file_metadata(
        &files,
        &temp_root,
        false,
        false,
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("to apply metadata"), "got: {err}");
    // Open attempted exactly once.
    assert_eq!(OPEN_WRITABLE_CALLS.with(|c| c.get()), 1);
    // No staging chmod occurred (mode unchanged).
    let mode = std::fs::metadata(&fpath).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o642);
}

// -----------------------------------------------------------------------
// Multi-file finalize, driven by *real* failures (a missing file, an
// unprivileged chown) rather than injected ones.
// -----------------------------------------------------------------------

/// A hard error (here: a planned file missing on disk, so the finalize open
/// fails) aborts the whole pass, and the phase-level cleanup sweeps the
/// temp tree.
#[test]
fn apply_file_metadata_missing_file_is_hard_error() {
    let dest = tempdir().unwrap();
    let dest_root = dest.path();
    let temp_root = dest_root.join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();
    let mut files: Vec<PlannedFile> = (0..8)
        .map(|i| {
            let rel = format!("f{i}.txt");
            std::fs::write(temp_root.join(&rel), b"data").unwrap();
            planned(&rel, 4)
        })
        .collect();
    // Planned but never written — its finalize open fails NotFound.
    files.push(planned("missing.txt", 4));

    let err = finalize_phase(&files, &temp_root, dest_root).unwrap_err();
    assert!(err.to_string().contains("to apply metadata"), "got: {err}");
    // dest is empty (temp swept by cleanup).
    assert_eq!(std::fs::read_dir(dest_root).unwrap().count(), 0);
}

#[test]
fn apply_file_metadata_finalizes_all() {
    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();

    let files: Vec<PlannedFile> = (0..32)
        .map(|i| {
            let rel = format!("f{i}.txt");
            std::fs::write(temp_root.join(&rel), b"data").unwrap();
            let mut pf = planned(&rel, 4);
            // A distinct whole-second mtime per file: proves each file was
            // finalized exactly once (a skipped file keeps its write-time
            // mtime, which cannot match).
            pf.mtime = (1_600_000_000 + i as i64) * 1_000_000_000;
            pf.mode = 0o640;
            pf
        })
        .collect();

    let mut stats = RestoreStats::default();
    apply_file_metadata(
        &files,
        &temp_root,
        false,
        false,
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();

    for (i, pf) in files.iter().enumerate() {
        let meta = std::fs::metadata(temp_root.join(&pf.rel_path)).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(meta.mode() & 0o777, 0o640, "{}", pf.rel_path.display());
            assert_eq!(
                meta.mtime(),
                1_600_000_000 + i as i64,
                "{}",
                pf.rel_path.display()
            );
        }
        #[cfg(not(unix))]
        let _ = (i, meta);
    }
    assert!(stats.warnings.is_empty(), "{:?}", stats.warnings);
}

/// Warnings respect the global budget: every file yields exactly one chown
/// warning (unprivileged fchown fails), the retained vec caps at
/// `MAX_RESTORE_WARNINGS`, and the remainder is counted as suppressed.
#[cfg(unix)]
#[test]
fn apply_file_metadata_warnings_respect_global_budget() {
    // chown as the deterministic warning source only fails unprivileged.
    if fs::is_effective_root() {
        return;
    }

    let dest = tempdir().unwrap();
    let temp_root = dest.path().join(temp_name());
    std::fs::create_dir_all(&temp_root).unwrap();

    let cap = super::super::MAX_RESTORE_WARNINGS;
    let n = cap + 16;
    let files: Vec<PlannedFile> = (0..n)
        .map(|i| {
            let rel = format!("f{i}.txt");
            std::fs::write(temp_root.join(&rel), b"data").unwrap();
            let mut pf = planned(&rel, 4);
            pf.uid = 4242; // fchown → EPERM → one warning per file
            pf.gid = 4242;
            pf
        })
        .collect();

    let mut stats = RestoreStats::default();
    // restore_as_root = true exercises the chown branch unprivileged.
    apply_file_metadata(
        &files,
        &temp_root,
        false,
        true,
        &mut stats,
        &CancelToken::new(),
    )
    .unwrap();

    assert_eq!(stats.warnings.len(), cap);
    assert_eq!(
        stats.warnings.len() as u64 + stats.warnings_suppressed,
        n as u64
    );
}
