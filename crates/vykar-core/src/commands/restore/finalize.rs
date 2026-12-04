//! Phase 5a (rename) and 5b (chmod/utimes/xattrs): apply file metadata in the
//! temp restore tree per batch, then rename top-level entries into the final
//! destination once all batches have been written.

use std::fs::OpenOptions;
use std::io;
use std::path::{Path, PathBuf};

use crate::platform::fs;
use crate::repo::control::CancelToken;
use vykar_types::error::{Result, VykarError};

use super::plan::{PendingLink, PlannedFile, PlannedNode, RepInfo};
use super::{
    RestoreStats, apply_item_xattrs, push_damaged, push_metadata_warning, warn_metadata_err,
};
use crate::snapshot::item::HardlinkId;
use std::collections::{HashMap, HashSet};

#[cfg(test)]
use std::cell::{Cell, RefCell};

/// Phase 5b: apply file metadata (mode, mtime, xattrs) to a batch of files
/// while they still live inside `temp_root`.  Doing this before the final
/// rename closes a path-based reopen window — the inode keeps its metadata
/// after `move_temp_to_dest` because `rename(2)` only changes directory
/// entries, not inodes.  On Unix, mode and mtime go through the fd only — a
/// path-based retry would follow a symlink at the leaf and adds nothing for the
/// regular file already open.
///
/// Serial: each file costs a handful of cheap metadata syscalls, so there is
/// nothing to overlap. Restored files are *not* fsync'd — a restored tree is a
/// derived artifact reproducible by re-running the restore, so the durability
/// budget stays with the repository (matching restic and borg, which likewise
/// never sync extracted files).
///
/// What that costs, stated plainly: [`move_temp_to_dest`] still fsyncs
/// `dest_root`, but a directory fsync makes the moved *names* durable — never
/// the file contents or inode metadata behind them. A power loss shortly after
/// a restore can therefore leave a structurally *complete* tree whose files are
/// zero-length, truncated, or stale. Presence is not evidence of integrity: a
/// destination whose restore was interrupted by power loss must be discarded
/// and the restore re-run (`dest` is non-empty at that point, so
/// `validate_and_prepare_dest` requires clearing it first anyway). A SIGKILL is
/// the weaker case — the writes are already in the page cache, so only the
/// process dies, not the data.
pub(super) fn apply_file_metadata(
    planned_files: &[PlannedFile],
    temp_root: &Path,
    xattrs_enabled: bool,
    restore_as_root: bool,
    stats: &mut RestoreStats,
    cancel: &CancelToken,
) -> Result<()> {
    // Per-file poll: the pass is short per file but runs up to
    // `RESTORE_BATCH_FILES` times, each opening an fd and applying
    // chown -> xattrs -> chmod -> mtime.
    for pf in planned_files {
        cancel.check()?;
        finalize_one_file(pf, temp_root, xattrs_enabled, restore_as_root, stats)?;
    }
    Ok(())
}

/// Finalize a single restored file: open an fd for it, then apply
/// chown → xattrs → chmod → mtime.
fn finalize_one_file(
    pf: &PlannedFile,
    temp_root: &Path,
    xattrs_enabled: bool,
    restore_as_root: bool,
    stats: &mut RestoreStats,
) -> Result<()> {
    let target_path = temp_root.join(&pf.rel_path);
    let (mtime_secs, mtime_nanos) = split_unix_nanos(pf.mtime);

    // Open a writable handle on every platform, *before* mode application so a
    // to-be-read-only file is still writable at open time. A failure here is a
    // hard error: this fd is the handle `chown_fd` needs, and unlike mode and
    // mtime, ownership has no path-based fallback below — a tolerated open
    // failure would silently skip ownership restoration. Self-heals a
    // restrictive-umask owner-write strip on `PermissionDenied` (chmod 0o600,
    // retry once).
    let file = open_writable_for_finalize(&target_path)?;

    // Uniform metadata order: chown → xattrs → chmod → mtime. chown clears
    // setuid/setgid + `security.capability`, so it must precede xattrs and
    // the final chmod; xattrs run while the inode is still owner-writable
    // (before a possibly read-only final mode); the captured mode is
    // applied last; mtime is last because chown/chmod/setxattr bump ctime,
    // not mtime.
    if restore_as_root {
        warn_metadata_err(
            stats,
            fs::chown_fd(&file, pf.uid, pf.gid),
            &target_path,
            "owner",
        );
        #[cfg(test)]
        record_op("chown", pf.uid, pf.gid);
    }

    // xattrs remain path-based (no fd-based xattr API in std).
    if xattrs_enabled {
        apply_item_xattrs(&target_path, pf.xattrs.as_deref(), stats);
    }
    #[cfg(test)]
    record_op("xattr", 0, 0);

    // Mode before mtime. Unix applies both through the fd; other platforms use
    // the path (the leaf is a regular file staging created). On Unix an fd
    // failure is recorded as-is: a path retry would follow the leaf.
    warn_metadata_err(
        stats,
        fs::apply_mode_open(&file, &target_path, pf.mode),
        &target_path,
        "mode",
    );
    warn_metadata_err(
        stats,
        fs::set_mtime_open(&file, &target_path, mtime_secs, mtime_nanos),
        &target_path,
        "mtime",
    );
    // Recorded after both calls so the ordering test sees `chmod` then `mtime`.
    #[cfg(test)]
    {
        record_op("chmod", 0, 0);
        record_op("mtime", 0, 0);
    }

    Ok(())
}

/// Deepest-first directory metadata pass. Sorts in place so a parent's
/// mode/mtime is the last write to that inode after all its children land.
/// Each dir is still at staging mode `item.mode | 0o700` (owner-writable)
/// during the xattr step; the captured mode is applied after. Infallible —
/// failures become non-fatal warnings.
pub(super) fn apply_dir_metadata(
    dirs: &mut [PlannedNode],
    restore_as_root: bool,
    stats: &mut RestoreStats,
) {
    // Reverse by component count → deepest paths first.
    dirs.sort_by_key(|d| std::cmp::Reverse(d.path.components().count()));

    for d in dirs.iter() {
        if restore_as_root {
            warn_metadata_err(
                stats,
                fs::chown_path(&d.path, d.uid, d.gid),
                &d.path,
                "owner",
            );
            #[cfg(test)]
            record_op("chown", d.uid, d.gid);
        }
        // `xattrs` is already `None` when the restore disabled xattrs, so this
        // honors `xattrs_enabled` without a flag.
        apply_item_xattrs(&d.path, d.xattrs.as_deref(), stats);
        #[cfg(test)]
        record_op("xattr", 0, 0);
        warn_metadata_err(stats, fs::apply_mode(&d.path, d.mode), &d.path, "mode");
        #[cfg(test)]
        record_op("chmod", 0, 0);
        let (secs, nanos) = split_unix_nanos(d.mtime);
        warn_metadata_err(
            stats,
            fs::set_file_mtime(&d.path, secs, nanos),
            &d.path,
            "mtime",
        );
        #[cfg(test)]
        record_op("mtime", 0, 0);
    }
}

/// Symlink metadata pass. No chmod — symlink permission bits are ignored on
/// Linux. Order: lchown → xattrs → mtime. Individual metadata failures are
/// non-fatal (warnings); the only `Err` is a cancellation.
pub(super) fn apply_symlink_metadata(
    symlinks: &[PlannedNode],
    restore_as_root: bool,
    stats: &mut RestoreStats,
    cancel: &CancelToken,
) -> Result<()> {
    for s in symlinks {
        cancel.check()?;
        if restore_as_root {
            warn_metadata_err(
                stats,
                fs::lchown_path(&s.path, s.uid, s.gid),
                &s.path,
                "owner",
            );
            #[cfg(test)]
            record_op("lchown", s.uid, s.gid);
        }
        apply_item_xattrs(&s.path, s.xattrs.as_deref(), stats);
        #[cfg(test)]
        record_op("xattr", 0, 0);
        let (secs, nanos) = split_unix_nanos(s.mtime);
        warn_metadata_err(
            stats,
            fs::set_symlink_mtime(&s.path, secs, nanos),
            &s.path,
            "mtime",
        );
        #[cfg(test)]
        record_op("mtime", 0, 0);
    }
    Ok(())
}

/// Relink hard-link group members to their representatives. Runs after all
/// representatives are materialized in `temp_root` and before the final move,
/// so both operands of every `hard_link` live on the same filesystem and the
/// resulting link survives `move_temp_to_dest` as an ordinary directory entry.
///
/// A pending link is *file content the caller asked to restore*, so a failure
/// to place that content is fatal (`Err`) — the same contract as a normal
/// file's write in [`apply_file_metadata`]. Only a successful copy
/// fallback (content placed, fidelity degraded to a separate inode) is a
/// warning.
///
/// Fallback ladder (single, concrete — distinct from the plan-time divergence
/// path which materializes from a member's own chunks):
///   1. `hard_link(rep, link)` — the common path; one inode, N names.
///   2. On failure (unsupported fs, `EMLINK` link-count cap, cross-device):
///      `copy(rep, link)` — the representative is already on disk with identical
///      content, so no chunk re-fetch is needed. The copy is then finalized
///      through the **same** [`apply_file_metadata`] path a normal file uses
///      (chown → xattrs → chmod → mtime), so it carries
///      the representative's mode/owner/xattrs, and preserves setuid/setgid
///      (mode is re-applied after the ownership change clears it). It is counted
///      as a `file` (separate inode), not a hard link.
///   3. On copy failure: **fatal** — the requested path would otherwise be
///      silently absent from a "successful" restore.
///
/// Metadata policy for genuine links (step 1): a hard link is one inode, so all
/// of mode/uid/gid/mtime/xattrs are inode attributes shared by every name. A
/// member only reaches `pending_links` after matching the representative's
/// content fingerprint, i.e. it *is* a genuine link, so it necessarily shares
/// the representative's metadata — inheriting it is the only physically possible
/// outcome, not a silent collapse. (If the same `(dev, ino)` was captured twice
/// with divergent metadata mid-backup, that is an inherent hard-link/TOCTOU
/// limitation shared with borg/restic, not something splitting into two inodes
/// could fix.)
///
/// Containment: the link target's parent is validated against `temp_root`
/// **unconditionally** (not gated on `!parent.exists()`). A pre-existing parent
/// can be a symlink the snapshot planted that resolves outside the restore root;
/// skipping the check there would let `hard_link`/`copy` write through it. The
/// link's own final component is never replaced: any pre-existing entry there
/// (a snapshot with two entries at one path) makes `hard_link` fail `EEXIST`,
/// which aborts the restore as a conflict instead of falling back to a copy.
/// The copy fallback itself creates a fresh file (`O_EXCL`, never following a
/// symlink) as a backstop. A containment violation is fatal, matching the
/// normal-file path's `ensure_path_within_root`.
///
/// Continue mode: a link whose representative is a tombstone (damaged) shares
/// its chunks and is therefore damaged too. It still claims its name with an
/// `O_EXCL` placeholder, so any other entry at that path — staged before, or a
/// later pending link — aborts as a conflict exactly as in strict mode. The
/// placeholder joins `tombstones` and is swept before publish.
///
/// Returns the number of bytes physically written by copy fallbacks (a true
/// hard link writes none), so the caller can fold them into `total_bytes`.
#[allow(clippy::too_many_arguments)]
pub(super) fn create_hardlinks(
    pending_links: &[PendingLink],
    group_reps: &HashMap<HardlinkId, RepInfo>,
    temp_root: &Path,
    xattrs_enabled: bool,
    restore_as_root: bool,
    tombstones: &mut HashSet<PathBuf>,
    stats: &mut RestoreStats,
    cancel: &CancelToken,
) -> Result<u64> {
    let mut copied_bytes: u64 = 0;
    // Per-link poll: not a cheap metadata pass — the EMLINK fallback copies the
    // representative's whole content for each link it cannot make.
    for link in pending_links {
        cancel.check()?;
        let Some(rep) = group_reps.get(&link.id) else {
            // A link is only ever queued after its representative is recorded,
            // and representatives are never evicted — so this is unreachable.
            // Treat a violation as fatal rather than dropping requested content:
            // returning Ok here would mean a "successful" restore missing a file.
            return Err(VykarError::Other(format!(
                "internal error: hard link '{}' has no recorded representative",
                link.link_rel.display()
            )));
        };
        let rep_abs = temp_root.join(&rep.rel_path);
        let link_abs = temp_root.join(&link.link_rel);

        if tombstones.contains(&rep.rel_path) {
            super::plan::ensure_parent_exists_within_root(&link_abs, temp_root)?;
            super::plan::create_exclusive(&link_abs).map_err(|e| {
                if e.kind() == io::ErrorKind::AlreadyExists {
                    super::plan::conflicting_entries(&link.link_rel)
                } else {
                    VykarError::Other(format!("failed to create {}: {e}", link_abs.display()))
                }
            })?;
            tombstones.insert(link.link_rel.clone());
            push_damaged(
                stats,
                link.link_rel.clone(),
                format!("hard link to damaged file '{}'", rep.rel_path.display()),
            );
            continue;
        }

        // The representative is resolved by *path* at finalize time, so guard
        // against a malformed snapshot that replaced it between planning and
        // now. Planning and staging refuse to replace an existing entry, so
        // this is a backstop. Were a replacement allowed to stand, `copy_into_new`'s source `File::open` would
        // follow the symlink and read external host data into the restore, and
        // `hard_link` would link the symlink itself. Require the exact regular
        // file we materialized (type + size); anything else is a corrupt
        // snapshot and fatal. Safe without TOCTOU concern: this pass is
        // single-threaded and nothing mutates `temp_root` between here and the
        // link/copy below.
        let rep_meta = std::fs::symlink_metadata(&rep_abs).map_err(|e| {
            VykarError::Other(format!(
                "hard-link representative '{}' is unreadable before relinking: {e}",
                rep.rel_path.display()
            ))
        })?;
        if !rep_meta.file_type().is_file() || rep_meta.len() != rep.size {
            return Err(VykarError::Other(format!(
                "hard-link representative '{}' was replaced before relinking \
                 (expected a {}-byte regular file); refusing to link '{}'",
                rep.rel_path.display(),
                rep.size,
                link.link_rel.display()
            )));
        }

        // Always validate (and create) the parent within `temp_root`. The check
        // canonicalizes the nearest existing ancestor, so a planted symlinked
        // parent resolving outside the root is rejected here even though it
        // "exists". A violation or creation failure is fatal — we will not write
        // a link target whose parent we cannot prove is contained.
        super::plan::ensure_parent_exists_within_root(&link_abs, temp_root)?;

        // An existing entry at the link's own path means the snapshot holds
        // two entries there. Abort; never unlink it, and never let the copy
        // fallback run against it.
        match inj_hard_link(&rep_abs, &link_abs) {
            Ok(()) => {
                stats.hardlinks += 1;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                return Err(super::plan::conflicting_entries(&link.link_rel));
            }
            Err(link_err) => {
                // Fallback: independent copy of the representative's content.
                // The plan-time fingerprint gate (`RepInfo::chunks_fp`)
                // guarantees the representative's content equals what this
                // member declared, so copying from it is not a substitution.
                // `copy_into_new` creates the destination with `O_EXCL`, so it
                // never follows or overwrites a symlink racing back in.
                match copy_into_new(&rep_abs, &link_abs) {
                    Ok(bytes) => {
                        // Finalize the copy through the exact normal-file path:
                        // a single `PlannedFile` built from the representative's
                        // on-disk metadata, so the copy owns the
                        // representative's mode/owner/xattrs, and keeps
                        // setuid/setgid (mode re-applied after chown). A failure
                        // in this metadata pass is fatal, same as for a normal
                        // file.
                        let xattrs = if xattrs_enabled {
                            read_xattrs_map(&rep_abs, stats).map(Box::new)
                        } else {
                            None
                        };
                        let pf = PlannedFile {
                            rel_path: link.link_rel.as_path().into(),
                            total_size: 0, // unused by apply_file_metadata
                            mode: rep_mode_on_disk(&rep_abs),
                            mtime: link.mtime,
                            uid: link.uid,
                            gid: link.gid,
                            xattrs,
                        };
                        apply_file_metadata(
                            std::slice::from_ref(&pf),
                            temp_root,
                            xattrs_enabled,
                            restore_as_root,
                            stats,
                            cancel,
                        )?;
                        // Separate inode → a file, not a hard link. Its bytes
                        // were physically written, so they count toward
                        // total_bytes (a true hard link writes none).
                        copied_bytes += bytes;
                        stats.hardlink_copies += 1;
                        push_metadata_warning(
                            stats,
                            format!(
                                "could not hard-link '{}' to '{}' ({link_err}); restored as an \
                                 independent copy (separate inode)",
                                link.link_rel.display(),
                                rep.rel_path.display()
                            ),
                        );
                    }
                    Err(copy_err) if copy_err.kind() == io::ErrorKind::AlreadyExists => {
                        return Err(super::plan::conflicting_entries(&link.link_rel));
                    }
                    Err(copy_err) => {
                        // Both paths failed: the requested content cannot be
                        // placed. Fatal — never report success with a file
                        // missing from the destination.
                        return Err(VykarError::Other(format!(
                            "failed to restore hard link '{}': hard_link failed ({link_err}) \
                             and copy fallback failed ({copy_err})",
                            link.link_rel.display()
                        )));
                    }
                }
            }
        }
    }
    Ok(copied_bytes)
}

/// Copy `src`'s contents into a freshly created `dst`, returning bytes written.
/// `dst` is created through [`super::plan::create_exclusive`] (`O_CREAT |
/// O_EXCL`, plus `O_NOFOLLOW` on Unix), as staged files and tombstone
/// placeholders are: it refuses to open an existing path and never follows a
/// symlink at the final component, so a planted symlink at the link's own
/// filename cannot redirect the write outside `temp_root`. Mode/owner/mtime
/// are applied separately by the caller's `apply_file_metadata` pass.
fn copy_into_new(src: &Path, dst: &Path) -> io::Result<u64> {
    let mut input = std::fs::File::open(src)?;
    let mut out = super::plan::create_exclusive(dst)?;
    io::copy(&mut input, &mut out)
}

/// The representative's permission bits as stored on disk, for stamping onto a
/// copy-fallback sibling. On Unix this includes setuid/setgid/sticky; falls
/// back to `0o644` if the stat fails. Non-Unix has no comparable bits.
fn rep_mode_on_disk(rep_abs: &Path) -> u32 {
    fs::lstat_mode(rep_abs).unwrap_or(0o644)
}

/// Read the representative's extended attributes into the map shape
/// [`apply_item_xattrs`] consumes, so a copy-fallback sibling carries them too.
/// Failures (list error, per-name get error, non-UTF8 name) emit restore
/// warnings rather than silently dropping attributes, matching the backup-side
/// xattr reader. Returns `None` when there are no xattrs or no platform support.
fn read_xattrs_map(rep_abs: &Path, stats: &mut RestoreStats) -> Option<HashMap<String, Vec<u8>>> {
    let names = match fs::xattr_list(rep_abs) {
        Ok(names) => names,
        Err(e) => {
            push_metadata_warning(
                stats,
                format!(
                    "failed to list xattrs of '{}' for hard-link copy: {e}",
                    rep_abs.display()
                ),
            );
            return None;
        }
    };
    let mut map = HashMap::new();
    for name in names {
        let Some(name_str) = name.to_str() else {
            push_metadata_warning(
                stats,
                format!(
                    "skipping non-UTF8 xattr name on '{}' for hard-link copy",
                    rep_abs.display()
                ),
            );
            continue;
        };
        match fs::xattr_get(rep_abs, &name) {
            Ok(Some(value)) => {
                map.insert(name_str.to_string(), value);
            }
            Ok(None) => {}
            Err(e) => push_metadata_warning(
                stats,
                format!(
                    "failed to read xattr {name_str} of '{}' for hard-link copy: {e}",
                    rep_abs.display()
                ),
            ),
        }
    }
    (!map.is_empty()).then_some(map)
}

/// Open `path` writable for the finalize metadata pass, self-healing on a
/// restrictive-umask owner-write strip. Staging forces `0o600` on every file it
/// creates, but the hard-link copy fallback creates its file with the default
/// mode filtered by the process umask, so an exotic owner-write-stripping umask
/// (e.g. `0o277`) yields a `0o400` file and this reopen fails `EACCES`. On `PermissionDenied` only, a
/// path chmod (not umask-filtered) grants `0o600` and the open is retried once;
/// the caller's final fchmod still applies the captured mode. Zero cost on
/// normal umasks (first open succeeds).
fn open_writable_for_finalize(path: &Path) -> Result<std::fs::File> {
    let open_err = |e: io::Error| {
        VykarError::Other(format!(
            "failed to open {} to apply metadata: {e}",
            path.display()
        ))
    };
    match inj_open_writable(path) {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            let _ = fs::apply_mode(path, 0o600);
            inj_open_writable(path).map_err(open_err)
        }
        Err(e) => Err(open_err(e)),
    }
}

/// Phase 5a: move all top-level entries from `temp_root` into `dest_root`, then
/// fsync `dest_root` so the moved entry names are durable (F3-b), then remove
/// the now-empty temp root.
///
/// That fsync covers directory *entries* only. It does not flush the file data
/// or inode metadata those entries point at — restored files are deliberately
/// never synced (see [`apply_file_metadata`]) — so it keeps the temp→dest
/// rename from being reordered away, and buys nothing about the durability of
/// the contents now reachable through it.
///
/// A *graceful* failure (disk-full, EIO) during the rename loop or the dest
/// fsync is rolled back: every entry already moved is renamed back into
/// `temp_root`, which is then discarded so `dest` is empty and a retry starts
/// clean. If even the rollback fails, both locations are left in place and a
/// distinct error tells the operator to remove them before retrying.
///
/// A SIGKILL landing *mid-loop* is the documented limitation (see the module
/// plan): partially-moved entries can be stranded in `dest_root` that the sweep
/// cannot safely remove → manual cleanup before retry.
pub(super) fn move_temp_to_dest(temp_root: &Path, dest_root: &Path) -> Result<()> {
    // Snapshot the entries before mutating the tree — renaming entries out of
    // `temp_root` while iterating its `read_dir` is undefined on some
    // filesystems.
    let entries: Vec<std::fs::DirEntry> =
        std::fs::read_dir(temp_root)?.collect::<io::Result<Vec<_>>>()?;

    let mut moved: Vec<PathBuf> = Vec::new();
    for entry in &entries {
        let from = entry.path();
        let to = dest_root.join(entry.file_name());
        if let Err(e) = inj_rename(&from, &to) {
            let err = VykarError::Other(format!(
                "failed to move '{}' into '{}': {e}",
                from.display(),
                dest_root.display()
            ));
            return rollback_finalization(temp_root, dest_root, &moved, err);
        }
        moved.push(to);
    }

    // F3-b: persist the moved top-level entry names (accepted durability
    // boundary — intermediate directory names are left to the filesystem).
    if let Err(e) = inj_fsync_dir(dest_root) {
        let err = VykarError::Other(format!(
            "failed to fsync restore destination '{}': {e}",
            dest_root.display()
        ));
        return rollback_finalization(temp_root, dest_root, &moved, err);
    }

    // Success: best-effort removal of the (now empty) temp root. If it lingers,
    // the next run's sweep reclaims it — don't fail the restore over it.
    if let Err(e) = std::fs::remove_dir(temp_root) {
        tracing::warn!(
            "restore succeeded but temp dir '{}' could not be removed (will be swept next run): {e}",
            temp_root.display()
        );
    }
    Ok(())
}

/// Reverse-rename every already-moved entry back into `temp_root` (newest
/// first). On full success, discard `temp_root` so `dest` is empty and a retry
/// is clean, then return the underlying error. If any reverse-rename fails,
/// leave both locations and return a distinct, actionable error.
fn rollback_finalization(
    temp_root: &Path,
    dest_root: &Path,
    moved: &[PathBuf],
    orig: VykarError,
) -> Result<()> {
    for final_path in moved.iter().rev() {
        let Some(name) = final_path.file_name() else {
            continue;
        };
        let back = temp_root.join(name);
        if inj_rollback_rename(final_path, &back).is_err() {
            return Err(VykarError::Other(format!(
                "restore could not be finalized or rolled back; '{}' is partially \
                 populated and '{}' remains — remove them before retrying",
                dest_root.display(),
                temp_root.display()
            )));
        }
    }
    // All entries are back in `temp_root`; discard the staged tree.
    force_remove_temp_tree(temp_root)?;
    Err(orig)
}

// ---------------------------------------------------------------------------
// Restrictive-safe, symlink-correct removal
// ---------------------------------------------------------------------------

/// Recursively remove a restore temp tree, tolerating restrictive (`000`) dir
/// modes a killed restore can leave behind (dir modes are applied during
/// streaming). `std::fs::remove_dir_all` opens each directory before removing
/// it, so it `EACCES`es on a mode-`000` dir even when empty; this helper grants
/// itself owner `rwx` on **every** directory it is about to clear — `dir` and
/// each subdirectory alike — before reading it.
///
/// `DirEntry::file_type()` never follows symlinks, so a directory symlink is
/// removed as a link (Unix: `remove_file`; Windows: `remove_dir` on the reparse
/// point) and its target is never touched.
pub(super) fn force_remove_temp_tree(dir: &Path) -> io::Result<()> {
    // Grant owner rwx so our own read_dir/remove_dir can't EACCES on this dir.
    let _ = fs::grant_owner_rwx(dir);

    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry.file_type()?;

        if file_type.is_dir() {
            // Real subdirectory — recurse (grants + clears it).
            force_remove_temp_tree(&path)?;
            continue;
        }

        if fs::is_symlink_dir(file_type) {
            // Directory symlink / junction: remove the reparse point
            // itself, never the target.
            std::fs::remove_dir(&path)?;
            continue;
        }

        // File, or a file/Unix symlink — `remove_file` unlinks the entry
        // (the link, not its target).
        std::fs::remove_file(&path)?;
    }

    std::fs::remove_dir(dir)
}

// ---------------------------------------------------------------------------
// Injectable fsync/rename wrappers — the only fsync/rename calls restore makes.
// `platform/fs.rs` stays fault-unaware; the fault hooks live here, above it.
// ---------------------------------------------------------------------------

fn inj_fsync_dir(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    if FAULT_DIR_FSYNC.with(|c| c.get()) {
        return Err(io::Error::other("injected dest_root fsync failure"));
    }

    vykar_common::fs::fsync_dir(path)
}

fn inj_rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    {
        // Semantics: "fail after N successful moves". `Some(1)` lets the first
        // rename succeed and fails the second; one-shot (consumed on firing).
        let fail = FAULT_FORWARD_RENAME.with(|c| match c.get() {
            Some(0) => {
                c.set(None);
                true
            }
            Some(n) => {
                c.set(Some(n - 1));
                false
            }
            None => false,
        });
        if fail {
            return Err(io::Error::other("injected forward rename failure"));
        }
    }
    std::fs::rename(from, to)
}

/// `hard_link` with a test-only fault hook so the copy fallback in
/// [`create_hardlinks`] can be exercised without an exotic filesystem.
fn inj_hard_link(original: &Path, link: &Path) -> io::Result<()> {
    #[cfg(test)]
    {
        if FAULT_HARD_LINK.with(|c| c.get()) {
            return Err(io::Error::other("injected hard_link failure"));
        }
    }
    fs::hard_link(original, link)
}

fn inj_rollback_rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    if FAULT_ROLLBACK_RENAME.with(|c| c.get()) {
        return Err(io::Error::other("injected rollback rename failure"));
    }
    std::fs::rename(from, to)
}

/// The single open-for-write seam used by `open_writable_for_finalize`. Tests
/// can force a given `ErrorKind` on the Nth (0-indexed) call and count calls,
/// driving the `PermissionDenied → chmod → retry` recovery and asserting that
/// non-`PermissionDenied` errors are not retried.
fn inj_open_writable(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(test)]
    {
        let call = OPEN_WRITABLE_CALLS.with(|c| {
            let v = c.get();
            c.set(v + 1);
            v
        });
        if let Some((target, kind)) = OPEN_WRITABLE_FAULT.with(|c| c.get())
            && call == target
        {
            return Err(io::Error::from(kind));
        }
    }
    let mut opts = OpenOptions::new();
    opts.write(true);
    // Never follow a symlink at the leaf: a symlink fails `ELOOP`, so the
    // `PermissionDenied` self-heal only ever chmods a regular file.
    fs::set_nofollow(&mut opts);
    opts.open(path)
}

// ---------------------------------------------------------------------------
// Thread-local fault state (tests only).
//
// Thread-locals, not globals+mutex: every injected op runs on the test's own
// calling thread — `move_temp_to_dest`, `create_hardlinks`, and
// `apply_file_metadata` are all serial passes executing there — so
// thread-locals isolate unrelated tests (including the parallel Phase 4
// restore tests) from each other.
// ---------------------------------------------------------------------------

#[cfg(test)]
thread_local! {
    static FAULT_DIR_FSYNC: Cell<bool> = const { Cell::new(false) };
    /// Forces `inj_hard_link` to fail (exercising the copy fallback) while set.
    static FAULT_HARD_LINK: Cell<bool> = const { Cell::new(false) };
    static FAULT_FORWARD_RENAME: Cell<Option<usize>> = const { Cell::new(None) };
    static FAULT_ROLLBACK_RENAME: Cell<bool> = const { Cell::new(false) };
    /// `Some((call_index, kind))` forces `inj_open_writable` to return `kind`
    /// on its `call_index`-th (0-based) invocation; `None` disables the fault.
    static OPEN_WRITABLE_FAULT: Cell<Option<(usize, io::ErrorKind)>> = const { Cell::new(None) };
    /// Count of `inj_open_writable` invocations since the last reset.
    static OPEN_WRITABLE_CALLS: Cell<usize> = const { Cell::new(0) };
    /// Ordered metadata-op trace `(tag, uid, gid)` recorded by the three
    /// finalize passes. Lets a non-root test assert the exact apply order and
    /// the uid/gid passed to chown.
    static METADATA_OPS: RefCell<Vec<(&'static str, u32, u32)>> = const { RefCell::new(Vec::new()) };
}

#[cfg(test)]
fn record_op(tag: &'static str, uid: u32, gid: u32) {
    METADATA_OPS.with(|c| c.borrow_mut().push((tag, uid, gid)));
}

#[cfg(test)]
struct FaultGuard;

#[cfg(test)]
impl Drop for FaultGuard {
    fn drop(&mut self) {
        FAULT_DIR_FSYNC.with(|c| c.set(false));
        FAULT_HARD_LINK.with(|c| c.set(false));
        FAULT_FORWARD_RENAME.with(|c| c.set(None));
        FAULT_ROLLBACK_RENAME.with(|c| c.set(false));
        OPEN_WRITABLE_FAULT.with(|c| c.set(None));
        OPEN_WRITABLE_CALLS.with(|c| c.set(0));
        METADATA_OPS.with(|c| c.borrow_mut().clear());
    }
}

fn split_unix_nanos(total_nanos: i64) -> (i64, u32) {
    let secs = total_nanos.div_euclid(1_000_000_000);
    let nanos = total_nanos.rem_euclid(1_000_000_000) as u32;
    (secs, nanos)
}

#[cfg(test)]
mod tests;
