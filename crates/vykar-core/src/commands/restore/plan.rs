//! Phase 2: stream snapshot items, create dirs/symlinks immediately, build the
//! file plan + chunk-target map for the parallel restore phases.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use smallvec::SmallVec;

use crate::platform::fs;
use crate::repo::control::CancelToken;
use crate::snapshot::item::{ChunkRef, HardlinkId, Item, ItemType};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

use super::{MAX_HARDLINK_TRACKED, RestoreStats, push_metadata_warning, warn_metadata_err};

/// Recorded identity of a hard-link group's representative (the first member
/// that passed the include filter). Later members of the same group are linked
/// to it only when their **content** matches — identity is the ordered chunk-id
/// list (`chunks_fp`), which is authoritative: chunk ids are content-addressed,
/// so an equal fingerprint means byte-identical content, and a divergence
/// (inode-number reuse handing the same `(dev, ino)` to a different file)
/// declines to link and materializes that member from its own chunks instead.
/// `size` is kept only as a cheap pre-filter. Metadata (mtime/ctime) is
/// deliberately **not** part of the match: hard links share one inode and
/// therefore one mtime, so a content match is the genuine-link signal;
/// requiring an mtime match would false-negative legitimately-linked members
/// whenever the shared inode's timestamps were touched between reads.
pub(super) struct RepInfo {
    pub(super) rel_path: PathBuf,
    pub(super) size: u64,
    /// BLAKE3 over the representative's ordered chunk ids — the content
    /// identity a candidate member must match to be linked rather than
    /// independently materialized. See [`chunks_fingerprint`].
    pub(super) chunks_fp: [u8; 32],
}

/// Fingerprint a file's content as BLAKE3 over its ordered chunk ids.
/// Chunk ids are content-addressed, so two files with the same fingerprint
/// have byte-identical content. Used to gate hard-link relinking: only members
/// whose fingerprint matches their group representative are linked (one inode,
/// one content); a mismatch — produced by inode-number reuse during the walk —
/// is materialized independently from its own chunks, never silently replaced
/// by the representative's content. Runtime-only, never persisted.
pub(super) fn chunks_fingerprint(chunks: &[ChunkRef]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for c in chunks {
        hasher.update(c.id.as_bytes());
    }
    hasher.finalize().into()
}

/// A non-representative hard-link member queued for relinking after all
/// representatives are materialized. `uid`/`gid` are carried for the copy
/// fallback's root-restore chown (`finalize::create_hardlinks`).
pub(super) struct PendingLink {
    pub(super) link_rel: PathBuf,
    pub(super) id: HardlinkId,
    pub(super) mtime: i64,
    pub(super) uid: u32,
    pub(super) gid: u32,
}

/// Classification of a symlink's stored target for restore-time auditing.
/// Used to warn the operator when a snapshot carries symlinks that escape the
/// restore root or point at absolute system paths. The link itself is still
/// restored as-is — these are flags, not rejections.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SymlinkSafety {
    Safe,
    Absolute,
    EscapesParent,
}

/// Classify a symlink's stored target string using host-platform path
/// semantics. Assumes snapshots are restored on the same platform they were
/// captured on (a Linux snapshot is restored on Linux, etc.); cross-platform
/// restore is unsupported.
#[cfg(test)]
fn classify_symlink_target(target: &str) -> SymlinkSafety {
    classify_symlink_target_path(Path::new(target))
}

/// Path-based classifier, so non-UTF8 byte-derived targets are audited with the
/// same rules as UTF-8 ones.
pub(crate) fn classify_symlink_target_path(path: &Path) -> SymlinkSafety {
    if path.is_absolute() {
        return SymlinkSafety::Absolute;
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return SymlinkSafety::EscapesParent;
    }
    SymlinkSafety::Safe
}

/// Build the symlink target path, byte-faithfully when the item carries a raw
/// (non-UTF8) target shadow (Unix; see `platform::fs::path_from_bytes`), else
/// from the lossy display string.
pub(crate) fn symlink_target_path(item: &Item) -> PathBuf {
    if let Some(raw) = item
        .raw_names
        .as_ref()
        .and_then(|r| r.link_target.as_deref())
        .and_then(fs::path_from_bytes)
    {
        return raw.to_path_buf();
    }
    PathBuf::from(item.link_target.as_deref().unwrap_or_default())
}

/// Where to write a chunk's decompressed data.
#[derive(Clone)]
pub(super) struct WriteTarget {
    pub(super) file_idx: usize,
    pub(super) file_offset: u64,
}

/// Output file metadata for post-restore attribute application.
pub(super) struct PlannedFile {
    /// `Box<Path>`, not `PathBuf`: an exact-size allocation (no growth slack)
    /// and 8 bytes smaller per entry.
    pub(super) rel_path: Box<Path>,
    pub(super) total_size: u64,
    pub(super) mode: u32,
    pub(super) mtime: i64,
    pub(super) uid: u32,
    pub(super) gid: u32,
    /// Boxed: most files carry no xattrs, and an inline `HashMap` would add
    /// 40 bytes to each of up to `RESTORE_BATCH_FILES` entries. `None` when
    /// xattrs are disabled for this restore.
    pub(super) xattrs: Option<Box<Xattrs>>,
}

/// Extended attributes of one restored entry.
pub(super) type Xattrs = HashMap<String, Vec<u8>>;

/// A directory or symlink node whose ownership/xattrs/mode/mtime are applied in
/// a deferred, deepest-first pass after all children have landed. `path` is the
/// absolute temp path (built from `dest_root` == `temp_root`), so finalizers
/// need no re-join. A directory's path is shared with its [`VerifiedDirs`]
/// entry rather than stored twice.
pub(super) struct PlannedNode {
    pub(super) path: Arc<Path>,
    pub(super) mode: u32,
    pub(super) mtime: i64,
    pub(super) uid: u32,
    pub(super) gid: u32,
    /// `None` when xattrs are disabled for this restore, so the deferred passes
    /// honor `xattrs_enabled` without needing the flag threaded in. Boxed like
    /// [`PlannedFile::xattrs`].
    pub(super) xattrs: Option<Box<Xattrs>>,
}

/// Absolute temp paths of the directories this restore created or validated
/// (plus the root); lookups take a plain `&Path`.
pub(super) type VerifiedDirs = HashSet<Arc<Path>>;

/// Deferred directory/symlink metadata accumulated during streaming, applied
/// after the file passes complete (see `finalize::apply_dir_metadata` /
/// `apply_symlink_metadata`).
pub(super) struct StreamPlan {
    pub(super) dirs: Vec<PlannedNode>,
    pub(super) symlinks: Vec<PlannedNode>,
}

/// Aggregated write targets and expected logical size for a single chunk.
pub(super) struct ChunkTargets {
    pub(super) expected_size: u32,
    pub(super) targets: SmallVec<[WriteTarget; 1]>,
}

/// Keep an item's xattrs only when this restore applies them; the finalizers
/// skip xattrs entirely when they are disabled.
fn boxed_xattrs(xattrs: Option<Xattrs>, xattrs_enabled: bool) -> Option<Box<Xattrs>> {
    xattrs.filter(|_| xattrs_enabled).map(Box::new)
}

/// Stream items from raw bytes: create dirs/symlinks immediately, accumulate
/// regular files into bounded batches, and invoke `flush_batch` whenever a
/// batch fills up. After the stream ends a final flush is always invoked
/// (even with empty batch contents) so callers see the post-stream state.
///
/// Bounded batching keeps peak memory proportional to `batch_size` rather than
/// to total file count — a 10M-file restore that would otherwise allocate
/// gigabytes of `PlannedFile` state stays well-bounded. Cross-batch chunk
/// reuse pays a re-download cost for chunks referenced from files in
/// different batches; pack locality within a `walkdir`-ordered window keeps
/// this cost small in practice.
///
/// Directories in the snapshot stream typically precede their children (natural
/// `walkdir` order), so `verified_dirs` is populated before files/symlinks that
/// need it.  When a file or symlink appears before its parent directory item,
/// `ensure_parent_exists_within_root` handles it (the later directory item's
/// `create_dir_all` is a no-op, but mode/xattrs are still applied).
/// `verified_dirs` lives across batches and is passed to `flush_batch` by
/// reference so phase 3 can skip canonicalize for already-verified parents.
///
/// Because directories are created during decoding, a malformed item stream
/// that fails to decode partway through may leave partial directories on disk.
/// This is acceptable — directory creation is idempotent and restore is not
/// transactional.
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub(super) fn stream_and_plan<F, B>(
    items: impl crate::commands::list::ItemSource,
    dest_root: &Path,
    include_path: &mut F,
    xattrs_enabled: bool,
    stats: &mut RestoreStats,
    batch_size: usize,
    group_reps: &mut HashMap<HardlinkId, RepInfo>,
    pending_links: &mut Vec<PendingLink>,
    cancel: &CancelToken,
    mut flush_batch: B,
) -> Result<StreamPlan>
where
    F: FnMut(&str) -> bool,
    B: FnMut(
        Vec<PlannedFile>,
        HashMap<ChunkId, ChunkTargets>,
        &VerifiedDirs,
        &mut RestoreStats,
    ) -> Result<()>,
{
    let mut verified_dirs = VerifiedDirs::new();
    verified_dirs.insert(Arc::from(dest_root));
    let mut planned_files: Vec<PlannedFile> = Vec::new();
    let mut chunk_targets: HashMap<ChunkId, ChunkTargets> = HashMap::new();
    let mut planned_dirs: Vec<PlannedNode> = Vec::new();
    let mut planned_symlinks: Vec<PlannedNode> = Vec::new();
    let mut rel_scratch = PathBuf::new();
    // Emit the bounded-tracking overflow warning at most once per restore.
    let mut hardlink_cap_warned = false;

    items.for_each_item(|item| {
        // Per-item poll: this is what makes "stop between files" real, since
        // `RESTORE_BATCH_FILES` batch boundaries are far too coarse. A relaxed
        // load is negligible against per-item decode + filesystem work.
        cancel.check()?;
        if !include_path(&item.path) {
            return Ok(());
        }
        item.validate()?;
        match item.entry_type {
            ItemType::Directory => {
                sanitize_item_into(&item, &mut rel_scratch)?;
                let target = dest_root.join(&rel_scratch);
                ensure_path_within_root(&target, dest_root)?;
                // A declared dir may only land on nothing or on an implicit
                // parent created for an earlier child. `create_dir_all` alone
                // would follow a symlink at `target` and accept it as a dir.
                match std::fs::symlink_metadata(&target) {
                    Ok(md) if md.is_dir() && !verified_dirs.contains(target.as_path()) => {}
                    Ok(_) => return Err(conflicting_entries(&rel_scratch)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        std::fs::create_dir_all(&target)?;
                    }
                    Err(e) => return Err(e.into()),
                }
                ensure_path_within_root(&target, dest_root)?;
                // Hold a temporary owner-rwx mode so children can be written
                // into a captured-read-only dir; setgid/setuid/sticky and all
                // captured bits are preserved. The final captured mode is
                // applied later in the deepest-first dir pass.
                warn_metadata_err(
                    stats,
                    fs::apply_mode(&target, item.mode | 0o700),
                    &target,
                    "mode",
                );
                let target: Arc<Path> = Arc::from(target);
                planned_dirs.push(PlannedNode {
                    path: Arc::clone(&target),
                    mode: item.mode,
                    mtime: item.mtime,
                    uid: item.uid,
                    gid: item.gid,
                    xattrs: boxed_xattrs(item.xattrs, xattrs_enabled),
                });
                verified_dirs.insert(target);
                stats.dirs += 1;
            }
            ItemType::Symlink => {
                if let Some(ref link_target) = item.link_target {
                    sanitize_item_into(&item, &mut rel_scratch)?;
                    let target = dest_root.join(&rel_scratch);
                    if target.parent().is_none_or(|p| !verified_dirs.contains(p)) {
                        ensure_parent_exists_within_root(&target, dest_root)?;
                    }
                    // Byte-faithful target on Unix when the name is non-UTF8.
                    let link_target_path = symlink_target_path(&item);
                    match classify_symlink_target_path(&link_target_path) {
                        SymlinkSafety::Safe => {}
                        SymlinkSafety::Absolute => push_metadata_warning(
                            stats,
                            format!(
                                "symlink '{}' points to absolute target '{}' (restored as-is)",
                                item.path, link_target
                            ),
                        ),
                        SymlinkSafety::EscapesParent => push_metadata_warning(
                            stats,
                            format!(
                                "symlink '{}' points outside its parent ('..') target '{}' (restored as-is)",
                                item.path, link_target
                            ),
                        ),
                    }
                    // Never replace an existing entry: a duplicate path aborts.
                    fs::create_symlink(&link_target_path, &target).map_err(|e| {
                        if e.kind() == std::io::ErrorKind::AlreadyExists {
                            conflicting_entries(&rel_scratch)
                        } else {
                            e.into()
                        }
                    })?;
                    // xattrs/lchown/mtime are deferred to the symlink pass so
                    // ownership lands before xattrs (chown clears capabilities)
                    // and mtime is the last write to the inode.
                    planned_symlinks.push(PlannedNode {
                        path: Arc::from(target),
                        mode: 0,
                        mtime: item.mtime,
                        uid: item.uid,
                        gid: item.gid,
                        xattrs: boxed_xattrs(item.xattrs, xattrs_enabled),
                    });
                    stats.symlinks += 1;
                }
            }
            ItemType::RegularFile => {
                sanitize_item_into(&item, &mut rel_scratch)?;

                // Hard-link grouping. Each node carries its full chunk list, so
                // anything that is *not* recorded as a pure link falls through
                // to the normal planned-file path below and materializes from
                // its own content — the key robustness property: a lone
                // surviving member of a partially-restored group is just a file.
                if let Some(id) = item.hardlink {
                    let tracked = group_reps.len() + pending_links.len();
                    match group_reps.get(&id) {
                        // First passing member of this group → representative.
                        // Record its identity (under the cap) and materialize it
                        // as a normal file by falling through.
                        None => {
                            if tracked < MAX_HARDLINK_TRACKED {
                                group_reps.insert(
                                    id,
                                    RepInfo {
                                        rel_path: rel_scratch.clone(),
                                        size: item.size,
                                        chunks_fp: chunks_fingerprint(&item.chunks),
                                    },
                                );
                            } else if !hardlink_cap_warned {
                                hardlink_cap_warned = true;
                                push_metadata_warning(
                                    stats,
                                    format!(
                                        "hard-link tracking limit ({MAX_HARDLINK_TRACKED}) reached; \
                                         further hard-linked files are restored as independent \
                                         copies (sharing storage but not inodes)"
                                    ),
                                );
                            }
                            // fall through → materialize as a normal file.
                        }
                        // A representative exists. Link only when identity
                        // matches and we are still within the tracking budget;
                        // otherwise materialize this member from its own chunks.
                        Some(rep) => {
                            // Content identity is authoritative: equal chunk-id
                            // fingerprint ⇒ byte-identical content. `size` is a
                            // cheap pre-check. A mismatch means the same
                            // `(dev, ino)` was reused for different content
                            // during the walk — never link it (that would
                            // discard this member's own content); fall through
                            // and materialize it independently.
                            let identity_matches = item.size == rep.size
                                && chunks_fingerprint(&item.chunks) == rep.chunks_fp;
                            if identity_matches && tracked < MAX_HARDLINK_TRACKED {
                                pending_links.push(PendingLink {
                                    link_rel: std::mem::take(&mut rel_scratch),
                                    id,
                                    mtime: item.mtime,
                                    uid: item.uid,
                                    gid: item.gid,
                                });
                                // Pure link: no chunk_targets, no PlannedFile,
                                // no metadata application (the shared inode
                                // already carries the representative's).
                                return Ok(());
                            }
                            if identity_matches && !hardlink_cap_warned {
                                hardlink_cap_warned = true;
                                push_metadata_warning(
                                    stats,
                                    format!(
                                        "hard-link tracking limit ({MAX_HARDLINK_TRACKED}) reached; \
                                         further hard-linked files are restored as independent \
                                         copies (sharing storage but not inodes)"
                                    ),
                                );
                            }
                            // Divergent identity (inode reuse / mid-backup
                            // mutation) or over-cap → fall through to normal
                            // materialization from this member's own chunks.
                        }
                    }
                }

                let file_offset =
                    push_chunk_targets(&mut chunk_targets, planned_files.len(), &item)?;
                // One exact-size copy of the scratch path, which keeps its
                // allocation for the next item (handing the scratch buffer
                // over instead would keep its push-growth slack per file).
                planned_files.push(PlannedFile {
                    rel_path: rel_scratch.as_path().into(),
                    total_size: file_offset,
                    mode: item.mode,
                    mtime: item.mtime,
                    uid: item.uid,
                    gid: item.gid,
                    xattrs: boxed_xattrs(item.xattrs, xattrs_enabled),
                });
                if planned_files.len() >= batch_size {
                    let batch_files = std::mem::take(&mut planned_files);
                    let batch_chunks = std::mem::take(&mut chunk_targets);
                    flush_batch(batch_files, batch_chunks, &verified_dirs, stats)?;
                }
            }
        }
        Ok(())
    })?;

    // Final flush — always invoked so the caller observes terminal
    // verified_dirs / dir-only restores even if no files remain.
    flush_batch(planned_files, chunk_targets, &verified_dirs, stats)?;
    Ok(StreamPlan {
        dirs: planned_dirs,
        symlinks: planned_symlinks,
    })
}

/// Record each chunk of regular file `item` as a write target of file
/// `file_idx`, at its running offset, and return the file's total logical
/// size. Rejects a chunk referenced with two different logical sizes and an
/// offset that overflows `u64`.
pub(super) fn push_chunk_targets(
    chunk_targets: &mut HashMap<ChunkId, ChunkTargets>,
    file_idx: usize,
    item: &Item,
) -> Result<u64> {
    let mut file_offset: u64 = 0;
    for chunk_ref in &item.chunks {
        let entry = chunk_targets
            .entry(chunk_ref.id)
            .or_insert_with(|| ChunkTargets {
                expected_size: chunk_ref.size,
                targets: SmallVec::new(),
            });
        if entry.expected_size != chunk_ref.size {
            return Err(VykarError::InvalidFormat(format!(
                "chunk {} has inconsistent logical sizes in snapshot metadata: {} vs {}",
                chunk_ref.id, entry.expected_size, chunk_ref.size
            )));
        }
        entry.targets.push(WriteTarget {
            file_idx,
            file_offset,
        });
        file_offset = file_offset
            .checked_add(chunk_ref.size as u64)
            .ok_or_else(|| {
                VykarError::InvalidFormat(format!(
                    "file offset overflow building restore plan for {:?}",
                    item.path
                ))
            })?;
    }
    Ok(file_offset)
}

/// Validate the restore destination: must be non-existing or empty (after
/// sweeping any stale Vykar-reserved temp dirs). Creates the directory if it
/// doesn't exist. Returns the canonicalized path.
///
/// F4-a — stale-temp sweep: a killed restore can leave a
/// `.vykar-restore-<16hex>` directory that would otherwise trip the
/// non-empty check on the next run. Real directories whose names pass the
/// strict [`super::is_reserved_temp_dir_name`] shape are removed
/// (`force_remove_temp_tree`, hard error on failure). Everything else —
/// near-miss names, non-directory entries named like the pattern, symlinks —
/// is preserved and still triggers the non-empty error.
///
/// Caveat (accepted): two concurrent restores into the same `dest` are already
/// unsupported (both demand an empty `dest`); the second would sweep the
/// first's in-flight temp dir.
pub(super) fn validate_and_prepare_dest(dest: &str) -> Result<PathBuf> {
    let dest_path = Path::new(dest);
    if dest_path.exists() {
        // Snapshot entries before mutating the tree — removing entries while
        // iterating the same `read_dir` is undefined on some filesystems.
        let entries: Vec<std::fs::DirEntry> = dest_path
            .read_dir()
            .map_err(|e| VykarError::Other(format!("cannot read destination '{}': {e}", dest)))?
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|e| VykarError::Other(format!("cannot read destination '{}': {e}", dest)))?;

        let mut non_temp_remains = false;
        for entry in &entries {
            let file_type = entry.file_type().map_err(|e| {
                VykarError::Other(format!("cannot stat entry in destination '{}': {e}", dest))
            })?;
            if file_type.is_dir() && super::is_reserved_temp_dir_name(&entry.file_name()) {
                super::finalize::force_remove_temp_tree(&entry.path()).map_err(|e| {
                    VykarError::Other(format!(
                        "failed to remove stale restore temp dir '{}': {e}",
                        entry.path().display()
                    ))
                })?;
            } else {
                non_temp_remains = true;
            }
        }

        if non_temp_remains {
            return Err(VykarError::Config(format!(
                "restore destination '{}' is not empty; use an empty or non-existing directory",
                dest
            )));
        }
    } else {
        std::fs::create_dir_all(dest_path)?;
    }
    dest_path
        .canonicalize()
        .map_err(|e| VykarError::Other(format!("invalid destination '{}': {e}", dest)))
}

pub(super) fn conflicting_entries(rel_path: &Path) -> VykarError {
    VykarError::InvalidFormat(format!(
        "snapshot contains conflicting entries at '{}'",
        rel_path.display()
    ))
}

/// Phase 3: create every planned file of a batch, empty or not, exactly once.
///
/// `O_CREAT|O_EXCL` (`CREATE_NEW` on Windows) never follows a symlink and fails
/// on any existing entry, so a snapshot that holds two entries at the same path
/// aborts here instead of writing through whatever the first one left behind.
/// Later opens (Phase 4 data, Phase 5b metadata) only open existing files, with
/// `O_NOFOLLOW` on Unix as a second guard.
///
/// Non-empty files pay one extra open/ftruncate/close here, negligible next to
/// the range download, so that no later phase ever has to create a file.
///
/// Parents verified during directory creation are trusted (single-process
/// restore, no concurrent tampering); unverified parents get the full
/// canonicalize check. Polls `cancel` per file: a snapshot of empty files is
/// restored entirely here, with no Phase 4 work to poll on its behalf.
pub(super) fn stage_batch_files(
    files: &[PlannedFile],
    temp_root: &Path,
    verified_dirs: &VerifiedDirs,
    cancel: &CancelToken,
) -> Result<()> {
    for pf in files {
        cancel.check()?;
        #[cfg(test)]
        super::fault_staging_loop(cancel);
        let full_path = temp_root.join(&pf.rel_path);
        if full_path
            .parent()
            .is_none_or(|p| !verified_dirs.contains(p))
        {
            ensure_parent_exists_within_root(&full_path, temp_root)?;
        }
        let file = create_exclusive(&full_path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                conflicting_entries(&pf.rel_path)
            } else {
                VykarError::Other(format!("failed to create {}: {e}", full_path.display()))
            }
        })?;
        // The creation mode is umask-filtered; force owner rw so Phase 4 and
        // 5b can reopen it for writing. The captured mode lands in 5b.
        fs::apply_mode_fd(&file, 0o600)?;
        if pf.total_size > 0 {
            file.set_len(pf.total_size)?;
        }
    }
    Ok(())
}

pub(super) fn create_exclusive(path: &Path) -> std::io::Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    fs::set_nofollow(&mut opts);
    opts.open(path)
}

pub(super) fn ensure_parent_exists_within_root(target: &Path, root: &Path) -> Result<()> {
    if let Some(parent) = target.parent() {
        ensure_path_within_root(parent, root)?;
        std::fs::create_dir_all(parent)?;
        ensure_path_within_root(parent, root)?;
    }
    Ok(())
}

fn ensure_path_within_root(path: &Path, root: &Path) -> Result<()> {
    let mut cursor = Some(path);
    while let Some(candidate) = cursor {
        if candidate.exists() {
            let canonical = candidate
                .canonicalize()
                .map_err(|e| VykarError::Other(format!("path check failed: {e}")))?;
            if !canonical.starts_with(root) {
                return Err(VykarError::InvalidFormat(format!(
                    "refusing to restore outside destination: {}",
                    path.display()
                )));
            }
            return Ok(());
        }
        cursor = candidate.parent();
    }
    Err(VykarError::InvalidFormat(format!(
        "invalid restore target path: {}",
        path.display()
    )))
}

/// Sanitize and write a snapshot item path into a caller-provided scratch
/// buffer, reusing the `PathBuf` allocation across calls (~387K items).
///
/// Uses the byte-faithful path when
/// the item carries a non-UTF8 raw shadow (Unix) and the lossy display path
/// otherwise. The same traversal checks (reject absolute / `..` / root /
/// prefix) run on both branches — this is security-sensitive.
pub(crate) fn sanitize_item_into(item: &Item, out: &mut PathBuf) -> Result<()> {
    if let Some(raw) = item
        .raw_names
        .as_ref()
        .and_then(|r| r.path.as_deref())
        .and_then(fs::path_from_bytes)
    {
        return sanitize_path_into(raw, &item.path, out);
    }
    sanitize_path_into(Path::new(&item.path), &item.path, out)
}

/// Core path sanitizer over an already-built `Path`. `display` is used only for
/// error messages (the lossy path string).
fn sanitize_path_into(path: &Path, display: &str, out: &mut PathBuf) -> Result<()> {
    if path.is_absolute() {
        return Err(VykarError::InvalidFormat(format!(
            "refusing to restore absolute path: {display}"
        )));
    }
    out.clear();
    for component in path.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(VykarError::InvalidFormat(format!(
                    "refusing to restore unsafe path: {display}"
                )));
            }
        }
    }
    if out.as_os_str().is_empty() {
        return Err(VykarError::InvalidFormat(format!(
            "refusing to restore empty path: {display}"
        )));
    }
    Ok(())
}

/// Allocating wrapper around the production sanitizer, so traversal tests
/// exercise `sanitize_path_into` itself rather than a copy of its rules
/// (house style: `classify_symlink_target`).
#[cfg(test)]
fn sanitize_item_path(raw: &str) -> Result<PathBuf> {
    let mut out = PathBuf::new();
    sanitize_path_into(Path::new(raw), raw, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests;
