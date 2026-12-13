//! `vykar restore`: reconstruct files from a snapshot.
//!
//! The implementation is split into a set of focused submodules; this file
//! is the orchestrator that wires them together and exposes the public API.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use tracing::info;

use crate::commands::list::{
    ItemSource, LazyItemStream, narrowable_display_path, resolve_from_index,
};
use crate::commands::listing::{ListingRead, ListingView};
use crate::config::VykarConfig;
use crate::index::ChunkIndexEntry;
use crate::platform::fs;
use crate::repo::Repo;
use crate::repo::control::{CancelToken, EventSink};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::Item;
use vykar_common::display::{format_bytes, format_count};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

mod finalize;
mod parallel;
mod plan;
#[cfg(feature = "fuzzing")]
pub(crate) use plan::{
    SymlinkSafety, classify_symlink_target_path, sanitize_item_into, symlink_target_path,
};
mod read_groups;
#[cfg(test)]
mod test_support;

/// Scan an item stream for entries carrying a byte-faithful `raw_names`
/// shadow (non-UTF8 names). Returns `Some((count, first_example_display_path))`
/// when any are present, else `None`.
///
/// Pure (no filesystem access), so the non-Unix preflight can call it *before*
/// any destination mutation — guaranteeing the abort leaves the filesystem
/// untouched. Used by the pre-flight where raw names are unsupported, and
/// unit-tested everywhere.
fn detect_raw_entries(items: impl super::list::ItemSource) -> Result<Option<(usize, String)>> {
    let mut count = 0usize;
    let mut example: Option<String> = None;
    items.for_each_item(|item| {
        if item.raw_names.is_some() {
            count += 1;
            if example.is_none() {
                example = Some(item.path.clone());
            }
        }
        Ok(())
    })?;
    Ok(example.map(|e| (count, e)))
}

// ---------------------------------------------------------------------------
// Constants for parallel restore
// ---------------------------------------------------------------------------

/// Maximum number of simultaneously open output files per restore worker.
/// Caps fd usage while still avoiding per-chunk open/close churn.
pub(super) const MAX_OPEN_FILES_PER_GROUP: usize = 16;

/// Maximum size (in bytes) of the write accumulator before flushing.
/// Batching consecutive same-file writes into a single `pwrite64` reduces
/// syscall count and inode rwsem contention.
pub(super) const MAX_WRITE_BATCH: usize = 1024 * 1024; // 1 MiB

/// Maximum number of regular-file `PlannedFile` entries kept in memory at
/// once during a restore.  Each batch goes through plan → read groups →
/// write → metadata, then is dropped before the next batch begins.  This
/// keeps peak `PlannedFile` memory bounded regardless of snapshot size — a
/// 10M-file snapshot no longer requires gigabytes of plan state up front,
/// and a malicious snapshot cannot DoS the host before any data is read.
const RESTORE_BATCH_FILES: usize = 100_000;

#[cfg(test)]
thread_local! {
    /// Batch size override for tests (0: [`RESTORE_BATCH_FILES`]).
    static BATCH_FILES_OVERRIDE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Tests: restore in batches of `n` files while the guard lives (this thread).
#[cfg(test)]
pub(crate) fn override_batch_files(n: usize) -> impl Drop {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            BATCH_FILES_OVERRIDE.with(|c| c.set(0));
        }
    }
    BATCH_FILES_OVERRIDE.with(|c| c.set(n));
    Guard
}

/// Regular files per restore batch.
#[cfg(test)]
fn batch_files() -> usize {
    match BATCH_FILES_OVERRIDE.with(std::cell::Cell::get) {
        0 => RESTORE_BATCH_FILES,
        n => n,
    }
}

#[cfg(not(test))]
fn batch_files() -> usize {
    RESTORE_BATCH_FILES
}

/// Upper bound on the combined number of hard-link tracking entries
/// (`group_reps` + `pending_links`) held during a restore. `group_reps` is
/// inherently `O(distinct hardlinked inodes)` — a link may reference a
/// representative seen arbitrarily earlier, so the map must persist for the
/// whole stream. To keep a huge or malicious snapshot from exhausting memory,
/// tracking stops once this cap is reached: further hard-linked members are
/// materialized as independent files (always safe — every node carries its own
/// chunks), degrading only link-sharing, never correctness. Set to a multiple
/// of [`RESTORE_BATCH_FILES`].
pub(super) const MAX_HARDLINK_TRACKED: usize = 4 * RESTORE_BATCH_FILES;

/// Vykar-reserved prefix for the hidden directory restore stages writes into
/// (`{RESTORE_TEMP_PREFIX}{16 lowercase hex}`). A directory matching this exact
/// shape is owned by Vykar and is swept by `validate_and_prepare_dest` on the
/// next restore run; see [`is_reserved_temp_dir_name`].
pub(super) const RESTORE_TEMP_PREFIX: &str = ".vykar-restore-";

/// Cap on non-fatal metadata warnings retained in `RestoreStats.warnings`.
/// Failures past this cap are counted in `warnings_suppressed` only — this
/// prevents an unbounded `Vec` (and matching unbounded `tracing::warn!`
/// stream) when the destination filesystem rejects every metadata call.
const MAX_RESTORE_WARNINGS: usize = 64;

/// Cap on damaged paths listed in `RestoreStats.damaged`; `damaged_total`
/// stays exact past it.
const MAX_DAMAGED_REPORTED: usize = 10_000;

/// Read-group workers for a restore against a backend with `profile`: its
/// [`vykar_storage::BackendProfile::restore_width`].
fn restore_readers(profile: vykar_storage::BackendProfile) -> usize {
    profile.restore_width.max(1)
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub struct RestoreStats {
    pub files: u64,
    pub dirs: u64,
    pub symlinks: u64,
    /// True hard links created — extra names on a representative's inode
    /// (`hard_link(2)` succeeded). Disjoint from `files`: representatives count
    /// in `files`, their links count here.
    pub hardlinks: u64,
    /// Members that *could not* be hard-linked (e.g. `EMLINK`, or a filesystem
    /// without hard-link support) and were restored as independent copies of
    /// the representative's content — separate inodes, so they are counted as
    /// `files`, not `hardlinks`. Tracked separately only for transparency.
    pub hardlink_copies: u64,
    pub total_bytes: u64,
    pub warnings: Vec<String>,
    pub warnings_suppressed: u64,
    /// Entries left out because their data could not be read (continue mode
    /// only). Capped at `MAX_DAMAGED_REPORTED`; none of them is in `dest`.
    pub damaged: Vec<DamagedFile>,
    /// Exact number of damaged entries, including those past the cap.
    pub damaged_total: u64,
}

/// A file omitted from a continue-on-error restore.
#[derive(Debug, Clone)]
pub struct DamagedFile {
    /// Snapshot-relative path.
    pub path: PathBuf,
    pub reason: String,
}

/// Progress of a restore, delivered on the thread that called [`run`] or
/// [`run_on_repo`]. Counts are cumulative over the whole restore and
/// never decrease. [`RestoreStats`] stays the authoritative result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreEvent {
    /// A batch of regular files was planned. `files`/`bytes`: all files
    /// planned so far and their sizes, including files a continue-on-error
    /// restore later reports as damaged. Sent before the batch's files are
    /// created, so before any of its bytes are written. `more` is true when
    /// the batch was full, so further batches may follow and the totals can
    /// still grow.
    Planned { files: u64, bytes: u64, more: bool },
    /// File data written so far: `files` regular files whose data is
    /// complete (empty files count once staged), `bytes` written to disk.
    /// In continue-on-error mode `bytes` includes data of damaged files
    /// written before their damage was found; such files are not counted.
    Written { files: u64, bytes: u64 },
    /// All file data is written; symlink metadata, hard links, the move into
    /// the destination and directory metadata follow.
    Finishing,
}

/// Knobs of a [`RestoreRequest`].
#[derive(Debug, Clone, Copy, Default)]
pub struct RestoreOptions {
    pub xattrs_enabled: bool,
    /// Recompute chunk IDs even for encrypted repositories.
    pub verify_chunks: bool,
    /// Omit files whose data cannot be read or decoded, and report them in
    /// [`RestoreStats::damaged`], instead of aborting the whole restore.
    /// Everything that lands in `dest` is still fully read and verified.
    pub continue_on_error: bool,
}

/// What a restore takes from the snapshot.
#[derive(Debug, Clone, Copy)]
pub enum RestoreSelection<'a> {
    /// Every item.
    All,
    /// Items whose path matches this glob (`vykar restore <snapshot> <dest> <pattern>`).
    Pattern(&'a str),
    /// These paths and everything under them (the GUI's selection).
    ///
    /// An item is included if its path exactly matches one of them, or if any
    /// prefix of its path does (a parent directory was selected).
    Paths(&'a HashSet<String>),
}

impl RestoreSelection<'_> {
    /// Fail on an invalid glob, as the restore would, without opening
    /// anything: callers that open first check the selection before the open.
    pub fn validate(&self) -> Result<()> {
        if let Self::Pattern(p) = self {
            compile_pattern(p)?;
        }
        Ok(())
    }
}

/// One restore.
#[derive(Debug, Clone, Copy)]
pub struct RestoreRequest<'a> {
    /// Snapshot name, or `latest`.
    pub snapshot: &'a str,
    pub dest: &'a str,
    pub selection: RestoreSelection<'a>,
    pub options: RestoreOptions,
}

/// Run `vykar restore`. `events` receive [`RestoreEvent`]s on the calling
/// thread; `None` costs nothing. An invalid glob fails before the open.
///
/// Every restored chunk's plaintext is matched against its stored `chunk_id`
/// via `ChunkId::compute` when `verify_chunks` is true. AEAD already
/// authenticates the data, so `verify_chunks` only guards against writer-side
/// bugs.
pub fn run(
    config: &VykarConfig,
    passphrase: &str,
    req: &RestoreRequest<'_>,
    events: Option<&dyn EventSink<RestoreEvent>>,
    cancel: &CancelToken,
) -> Result<RestoreStats> {
    req.selection.validate()?;
    cancel.check()?;
    let mut repo =
        super::util::open_repo(config, passphrase, crate::repo::OpenOptions::new(), cancel)?;
    run_on_repo(&mut repo, req, events, cancel)
}

/// [`run`] on a repository opened with `OpenOptions::new()`.
pub fn run_on_repo(
    repo: &mut Repo,
    req: &RestoreRequest<'_>,
    events: Option<&dyn EventSink<RestoreEvent>>,
    cancel: &CancelToken,
) -> Result<RestoreStats> {
    cancel.check()?;
    restore_selection(repo, req, false, events, cancel).map(|(stats, _)| stats)
}

/// The glob filter of a [`RestoreSelection::Pattern`].
fn compile_pattern(pattern: &str) -> Result<globset::GlobMatcher> {
    globset::GlobBuilder::new(pattern)
        .literal_separator(false)
        .build()
        .map(|g| g.compile_matcher())
        .map_err(|e| VykarError::Config(format!("invalid pattern: {e}")))
}

/// Restore `req` on an open repository, reading the scope its selection
/// implies (or the whole listing when `whole`). Also returns what the
/// subtree reads cost (`None`: the lazy whole-listing read).
fn restore_selection(
    repo: &mut Repo,
    req: &RestoreRequest<'_>,
    whole: bool,
    events: Option<&dyn EventSink<RestoreEvent>>,
    cancel: &CancelToken,
) -> Result<(RestoreStats, Option<ListingRead>)> {
    let RestoreRequest {
        snapshot,
        dest,
        selection,
        options,
    } = *req;
    let narrowed = |scope: ReadScope| if whole { ReadScope::Whole } else { scope };
    match selection {
        RestoreSelection::All => restore_on_repo_with_filter(
            repo,
            snapshot,
            dest,
            options,
            ReadScope::Whole,
            |_| true,
            events,
            cancel,
        ),
        RestoreSelection::Pattern(pattern) => {
            let matcher = compile_pattern(pattern)?;
            restore_on_repo_with_filter(
                repo,
                snapshot,
                dest,
                options,
                narrowed(pattern_scope(Some(pattern))),
                move |path| matcher.is_match(path),
                events,
                cancel,
            )
        }
        RestoreSelection::Paths(selected) => restore_on_repo_with_filter(
            repo,
            snapshot,
            dest,
            options,
            narrowed(selection_scope(selected)),
            |path| path_matches_selection(path, selected),
            events,
            cancel,
        ),
    }
}

/// Restore `selection` with default options on an open repository, reading
/// the scope it implies (or the whole listing when `whole`). Also returns
/// what the subtree reads cost (`None`: the lazy whole-listing read).
#[cfg(test)]
pub(crate) fn restore_on_repo_for_test(
    repo: &mut Repo,
    snapshot_name: &str,
    dest: &str,
    selection: RestoreSelection<'_>,
    whole: bool,
    cancel: &CancelToken,
) -> Result<(RestoreStats, Option<ListingRead>)> {
    let req = RestoreRequest {
        snapshot: snapshot_name,
        dest,
        selection,
        options: RestoreOptions::default(),
    };
    restore_selection(repo, &req, whole, None, cancel)
}

// ---------------------------------------------------------------------------
// Read scope
// ---------------------------------------------------------------------------

/// What restore reads of the listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadScope {
    /// The whole listing, lazily.
    Whole,
    /// Only the subtrees of these display paths: each clean, without
    /// U+FFFD, none equal to or under another, sorted by bytes. Empty: read
    /// nothing.
    Subtrees(Vec<String>),
}

/// The scope of a selection restore: its paths without the ones under
/// another selected path, or `Whole` when one of them is empty, not clean
/// or holds U+FFFD (its subtree by raw bytes might miss an entry the
/// display-path predicate matches).
fn selection_scope(selected: &HashSet<String>) -> ReadScope {
    if !selected.iter().all(|p| narrowable_display_path(p)) {
        return ReadScope::Whole;
    }
    let mut by_len: Vec<&String> = selected.iter().collect();
    by_len.sort_by_key(|p| p.len());
    let mut kept: HashSet<&str> = HashSet::new();
    for p in by_len {
        if !path_matches_selection(p, &kept) {
            kept.insert(p);
        }
    }
    let mut dirs: Vec<String> = kept.into_iter().map(String::from).collect();
    dirs.sort();
    ReadScope::Subtrees(dirs)
}

/// Characters with a meaning in a glob (`globset` syntax).
const GLOB_SYNTAX: &[char] = &['*', '?', '[', ']', '{', '}', '\\'];

/// The scope of a glob restore: the glob's leading components up to the
/// first one holding any of `*?[]{}\`, or the whole glob when none does.
/// `Whole` when that prefix is empty, not clean or holds U+FFFD, and on
/// non-Unix platforms (globset normalizes `\` in candidate paths there).
fn pattern_scope(pattern: Option<&str>) -> ReadScope {
    let Some(pattern) = pattern else {
        return ReadScope::Whole;
    };
    if !fs::backslash_is_literal() {
        return ReadScope::Whole;
    }
    let literal: Vec<&str> = pattern
        .split('/')
        .take_while(|c| !c.contains(GLOB_SYNTAX))
        .collect();
    let prefix = literal.join("/");
    if prefix.is_empty() || !narrowable_display_path(&prefix) {
        return ReadScope::Whole;
    }
    ReadScope::Subtrees(vec![prefix])
}

/// Whether reading `n` subtrees through an index of `stride` clearly pays
/// against the whole listing of `n_ptrs` tree chunks: each subtree read
/// costs up to two key searches of about `stride + 1` chunks, and the
/// subtree reads must stay well below the listing (a factor of 4 on top).
fn subtree_reads_pay(n: usize, stride: u32, n_ptrs: usize) -> bool {
    n.saturating_mul(8).saturating_mul(stride as usize + 1) < n_ptrs
}

#[cfg(test)]
thread_local! {
    /// Take the subtree read whenever the index is usable, whatever the cost.
    static FORCE_SUBTREE_READS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Tests: force subtree reads while the guard lives (this thread).
#[cfg(test)]
pub(crate) fn force_subtree_reads() -> impl Drop {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            FORCE_SUBTREE_READS.with(|c| c.set(false));
        }
    }
    FORCE_SUBTREE_READS.with(|c| c.set(true));
    Guard
}

#[cfg(test)]
fn forced() -> bool {
    FORCE_SUBTREE_READS.with(std::cell::Cell::get)
}

#[cfg(not(test))]
fn forced() -> bool {
    false
}

/// Where restore streams items from.
enum RestoreSource<'a> {
    Lazy(Box<LazyItemStream<'a>>),
    Subtrees {
        view: ListingView<'a>,
        meta: &'a SnapshotMeta,
        repo: &'a Repo,
        dirs: Vec<String>,
        cancel: &'a CancelToken,
        read: ListingRead,
    },
}

impl ItemSource for &mut RestoreSource<'_> {
    fn for_each_item(self, mut visit: impl FnMut(Item) -> Result<()>) -> Result<()> {
        match self {
            RestoreSource::Lazy(s) => s.for_each_item(visit),
            RestoreSource::Subtrees {
                view,
                meta,
                repo,
                dirs,
                cancel,
                read,
            } => {
                let mut rest = dirs.as_slice();
                while let Some((dir, tail)) = rest.split_first() {
                    let r = view.subtree(repo, dir.as_bytes(), cancel, &mut visit)?;
                    let fell_back = !r.via_index;
                    read.absorb(r);
                    rest = tail;
                    if fell_back && !rest.is_empty() {
                        // The index failed once: one scan for every remaining
                        // directory instead of one per directory.
                        let scan = scan_subtrees(repo, meta, rest, cancel, &mut visit)?;
                        read.absorb(scan);
                        break;
                    }
                }
                Ok(())
            }
        }
    }
}

/// Every entry under one of `dirs` (raw paths, as `ListingView::subtree`
/// matches them), by one lazy scan of the whole listing, in stream order.
fn scan_subtrees(
    repo: &Repo,
    meta: &SnapshotMeta,
    dirs: &[String],
    cancel: &CancelToken,
    visit: &mut dyn FnMut(Item) -> Result<()>,
) -> Result<ListingRead> {
    let wanted: HashSet<&[u8]> = dirs.iter().map(|d| d.as_bytes()).collect();
    let mut read = ListingRead {
        fallback: Some("one scan after an index fallback".into()),
        chunks_read: meta.item_ptrs.len(),
        stored_bytes: meta
            .item_ptrs
            .iter()
            .filter_map(|id| repo.chunk_index().get(id))
            .map(|e| u64::from(e.stored_size))
            .sum(),
        queries: dirs.len(),
        ..ListingRead::default()
    };
    let mut stream = LazyItemStream::open(repo, &meta.item_ptrs, cancel)?;
    stream.for_each_item(|item| {
        let p = item.path_bytes();
        let under = wanted.contains(p)
            || p.iter()
                .enumerate()
                .filter(|(_, b)| **b == b'/')
                .any(|(i, _)| p.get(..i).is_some_and(|a| wanted.contains(a)));
        if !under {
            return Ok(());
        }
        read.matches += 1;
        visit(item)
    })?;
    Ok(read)
}

// ---------------------------------------------------------------------------
// Core restore logic — phased approach
// ---------------------------------------------------------------------------

/// The restore. Also returns what the subtree reads cost (`None` for the
/// lazy whole-listing read).
///
/// A chunk missing from the index because the snapshot was deleted and
/// compacted before the index load fails as `ChunkRemovedDuringRead`
/// (`ReadOrigin::explain`).
#[allow(clippy::too_many_arguments)]
fn restore_on_repo_with_filter<F>(
    repo: &mut Repo,
    snapshot_name: &str,
    dest: &str,
    opts: RestoreOptions,
    scope: ReadScope,
    include_path: F,
    events: Option<&dyn EventSink<RestoreEvent>>,
    cancel: &CancelToken,
) -> Result<(RestoreStats, Option<ListingRead>)>
where
    F: FnMut(&str) -> bool,
{
    let resolved = repo
        .manifest()
        .resolve_snapshot(snapshot_name)?
        .name
        .clone();
    let origin = super::list::ReadOrigin::of(repo, &resolved)?;
    restore_planned(
        repo,
        snapshot_name,
        &resolved,
        dest,
        opts,
        scope,
        include_path,
        events,
        cancel,
    )
    .map_err(|e| origin.explain(repo, e))
}

/// The body of [`restore_on_repo_with_filter`]: `resolved_name` is the
/// snapshot `snapshot_name` resolved to (by `Manifest::resolve_snapshot`).
#[allow(clippy::too_many_arguments)]
fn restore_planned<F>(
    repo: &mut Repo,
    snapshot_name: &str,
    resolved_name: &str,
    dest: &str,
    opts: RestoreOptions,
    scope: ReadScope,
    mut include_path: F,
    events: Option<&dyn EventSink<RestoreEvent>>,
    cancel: &CancelToken,
) -> Result<(RestoreStats, Option<ListingRead>)>
where
    F: FnMut(&str) -> bool,
{
    let readers = restore_readers(repo.storage().profile());
    let RestoreOptions {
        xattrs_enabled,
        verify_chunks,
        continue_on_error,
    } = opts;
    let mut stats = RestoreStats::default();
    let xattrs_enabled = if xattrs_enabled && !fs::xattrs_supported() {
        push_metadata_warning(
            &mut stats,
            "xattrs requested but not supported on this platform; continuing without xattrs"
                .to_string(),
        );
        false
    } else {
        xattrs_enabled
    };

    if resolved_name != snapshot_name {
        info!("Resolved '{}' to snapshot {}", snapshot_name, resolved_name);
    }

    // The item stream is read lazily, one range read at a time, while it is
    // planned and restored (see `LazyItemStream`), resolved through the local
    // chunk table of the open head where there is one. Opening it performs the
    // first read, so an interruption or an unreadable stream head propagates
    // before anything is written (`temp_root` does not exist yet), leaving the
    // filesystem untouched. A failure further into the stream surfaces from
    // `stream_and_plan` and is cleaned up like any other mid-restore error.
    //
    // Selected paths and a glob with literal leading components read only
    // their subtrees through the listing's key index when it is usable and
    // that clearly pays. Every pointer is still resolved before `dest` is
    // touched, but the first listing read then happens inside
    // `stream_and_plan`: a read failure there leaves a `dest` that did not
    // exist behind, empty.
    //
    // Byte-faithful restore of non-UTF8 names is only possible where
    // `fs::raw_names_supported()` (Unix). On other platforms
    // run a separate read-only metadata pass over the whole stream *before*
    // any filesystem mutation (dest prep / temp-root creation) and refuse if
    // the snapshot carries any raw (non-UTF8) entry. The stream is not kept, so
    // this pass reads it once more than on Unix. It deliberately does not
    // apply the user filter (the real streaming filter is a stateful FnMut that
    // cannot be safely re-invoked), so a non-Unix restore is refused if *any*
    // entry is non-UTF8, even one a filter would exclude — acceptable for this
    // extreme edge.
    cancel.check()?;
    let meta = super::list::load_snapshot_meta(repo, resolved_name)?;
    super::list::ensure_snapshot_view_index(repo)?;
    if !fs::raw_names_supported() {
        let mut preflight = LazyItemStream::open(repo, &meta.item_ptrs, cancel)?;
        if let Some((raw_count, example)) = detect_raw_entries(&mut preflight)? {
            return Err(VykarError::Other(format!(
                "snapshot contains {raw_count} entr{} with non-UTF8 name(s) \
                 (e.g. '{}') that cannot be restored byte-faithfully on this \
                 platform; restore on a Unix host",
                if raw_count == 1 { "y" } else { "ies" },
                example
            )));
        }
        cancel.check()?;
    }
    // Shared until the source is dropped.
    let ro: &Repo = repo;
    let view = ListingView::new(&meta);
    let dirs = match (&scope, view.index()) {
        (ReadScope::Subtrees(d), Ok(ix))
            if forced() || subtree_reads_pay(d.len(), ix.stride, meta.item_ptrs.len()) =>
        {
            Some(d.clone())
        }
        _ => None,
    };
    let mut source = match dirs {
        None => RestoreSource::Lazy(Box::new(LazyItemStream::open(ro, &meta.item_ptrs, cancel)?)),
        Some(dirs) => {
            // A pointer the chunk index lacks is refused before anything is
            // written, as the lazy read refuses it, even where the subtree
            // reads would not reach it.
            resolve_from_index(ro.chunk_index(), &meta.item_ptrs)?;
            RestoreSource::Subtrees {
                view,
                meta: &meta,
                repo: ro,
                dirs,
                cancel,
                read: ListingRead::default(),
            }
        }
    };

    let dest_root = plan::validate_and_prepare_dest(dest)?;

    // Create a hidden temp directory inside dest so all writes happen there.
    // On success we rename top-level entries into dest; on failure we
    // remove_dir_all the temp root so no partial files are left at dest.
    let temp_dir_name = format!(
        "{}{:016x}",
        RESTORE_TEMP_PREFIX,
        rand::RngExt::random::<u64>(&mut rand::rng())
    );
    let temp_root = dest_root.join(&temp_dir_name);
    std::fs::create_dir_all(&temp_root)?;
    // Staging is private to this process; don't let a umask that strips
    // owner-write make it unwritable.
    fs::apply_mode(&temp_root, 0o700)?;

    // Cleanup for failures *before* finalization (stream/plan/write errors).
    // `force_remove_temp_tree` (not `remove_dir_all`) so restrictive `000`
    // dirs applied during streaming can't make cleanup itself `EACCES`.
    // Finalization decides its own cleanup (rollback); see `move_temp_to_dest`.
    let cleanup = |e: VykarError| -> VykarError {
        let _ = finalize::force_remove_temp_tree(&temp_root);
        e
    };

    // Stream items in bounded batches.  Each batch goes through plan → read
    // groups → write → metadata, then is dropped before the next batch
    // begins, keeping peak memory bounded by `RESTORE_BATCH_FILES`.
    // Per-batch metadata application happens inside `temp_root` before the
    // final rename, so the inode already carries mode/mtime/xattrs by the
    // time it lands at `dest_root` — no path-based reopen window.
    let mut total_bytes: u64 = 0;
    let mut total_files: u64 = 0;
    // Progress totals (only reported with a sink): files and bytes planned,
    // and files complete and raw bytes written, over all batches so far.
    let (mut planned_files, mut planned_bytes) = (0u64, 0u64);
    let (mut done_files, mut done_bytes) = (0u64, 0u64);
    let batch_size = batch_files();
    // Ownership is reassigned only under an effective-root restore (tar/restic
    // gate); non-root restores skip chown entirely (behavior unchanged).
    let restore_as_root = fs::is_effective_root();
    // Hard-link grouping state, owned here and threaded into the streaming
    // planner: `group_reps` maps each hard-link group to its materialized
    // representative; `pending_links` queues the non-representative members to
    // relink after all representatives are on disk (see `create_hardlinks`).
    let mut group_reps: HashMap<crate::snapshot::item::HardlinkId, plan::RepInfo> = HashMap::new();
    let mut pending_links: Vec<plan::PendingLink> = Vec::new();
    // Continue mode: relative paths of damaged entries. Each keeps its
    // `O_EXCL`-created name as a zero-length placeholder until just before
    // publish, so a later entry at the same path still aborts as a conflict
    // exactly as in strict mode. Removed by `sweep_tombstones`.
    let mut tombstones: HashSet<PathBuf> = HashSet::new();
    let mut plan_out = plan::stream_and_plan(
        &mut source,
        &temp_root,
        &mut include_path,
        xattrs_enabled,
        &mut stats,
        batch_size,
        &mut group_reps,
        &mut pending_links,
        cancel,
        |mut batch_files, mut batch_chunks, verified_dirs, stats| -> Result<()> {
            cancel.check()?;
            if batch_files.is_empty() {
                return Ok(());
            }

            // Chunks resolve through the chunk index loaded above (the
            // local table at the open head, mapped once for the item stream).
            let failures = continue_on_error.then(parallel::BatchFailures::default);
            let groups = if batch_chunks.is_empty() {
                Vec::new()
            } else {
                let lookup = |id: &ChunkId| ro.chunk_index().get(id);
                if let (true, Some(f)) = (continue_on_error, &failures) {
                    batch_chunks.retain(|id, ct| {
                        let present = lookup(id).is_some();
                        if !present {
                            f.record(&ct.targets, &VykarError::ChunkNotInIndex(*id));
                        }
                        present
                    });
                }
                sorted_read_groups(batch_chunks, lookup)?
            };

            tracing::debug!(
                "batch: {} coalesced read groups for {} files",
                groups.len(),
                batch_files.len(),
            );

            if let Some(sink) = events {
                planned_files += batch_files.len() as u64;
                planned_bytes += batch_files.iter().map(|pf| pf.total_size).sum::<u64>();
                sink.emit(RestoreEvent::Planned {
                    files: planned_files,
                    bytes: planned_bytes,
                    more: batch_files.len() >= batch_size,
                });
            }

            // Phase 3: create every file of the batch exclusively.
            plan::stage_batch_files(&batch_files, &temp_root, verified_dirs, cancel)?;

            // Phase 4: Parallel restore — download ranges, decrypt, decompress,
            // write. A pack a concurrent compact removed is re-resolved
            // (`repo::relocate`).
            let relocator = ro.relocator();
            let progress = events.map(|sink| parallel::BatchProgress {
                sink,
                base_files: done_files,
                base_bytes: done_bytes,
            });
            let bytes = parallel::execute_parallel_restore(
                &batch_files,
                groups,
                ro.storage(),
                ro.crypto().as_ref(),
                &temp_root,
                readers,
                verify_chunks,
                cancel,
                Some(&relocator),
                failures.as_ref(),
                progress.as_ref(),
            )
            .map_err(restore_error)?;
            // Raw bytes written, damaged files included: progress must not
            // go backwards when the count below drops them.
            let written = bytes;

            let failed = failures
                .map(parallel::BatchFailures::into_map)
                .unwrap_or_default();
            let bytes = if failed.is_empty() {
                bytes
            } else {
                discard_damaged(
                    &mut batch_files,
                    &failed,
                    &temp_root,
                    &mut tombstones,
                    stats,
                )?;
                batch_files.iter().map(|pf| pf.total_size).sum()
            };

            // `batch_files` now holds exactly the files whose data is complete.
            done_files += batch_files.len() as u64;
            done_bytes += written;
            if let Some(sink) = events {
                sink.emit(RestoreEvent::Written {
                    files: done_files,
                    bytes: done_bytes,
                });
            }

            // Phase 5b: apply per-file metadata in temp_root.
            finalize::apply_file_metadata(
                &batch_files,
                &temp_root,
                xattrs_enabled,
                restore_as_root,
                stats,
                cancel,
            )?;

            total_bytes += bytes;
            total_files += batch_files.len() as u64;
            Ok(())
        },
    )
    .map_err(cleanup)?;
    if let Some(sink) = events {
        sink.emit(RestoreEvent::Finishing);
    }

    let listing_read = match source {
        RestoreSource::Subtrees { dirs, read, .. } => {
            tracing::debug!(
                "restore read: {} subtrees, via index {}, fallback {:?}, {} tree chunks, {} B stored",
                dirs.len(),
                read.via_index,
                read.fallback,
                read.chunks_read,
                read.stored_bytes
            );
            Some(read)
        }
        RestoreSource::Lazy(stream) => {
            tracing::debug!("restore read: whole listing");
            drop(stream);
            None
        }
    };
    repo.clear_chunk_index();

    // Symlink metadata (lchown → xattrs → mtime) is applied while the links
    // still live in `temp_root` — the no-reopen property holds for the
    // security-sensitive lchown, and a `rename` never disturbs a symlink's own
    // metadata.
    finalize::apply_symlink_metadata(&plan_out.symlinks, restore_as_root, &mut stats, cancel)
        .map_err(cleanup)?;

    // Relink hard-link group members now that every representative is written
    // and still in `temp_root` — both link operands share the temp filesystem,
    // so the links survive the move below as ordinary directory entries.
    // `hard_link` bumps only ctime (not preserved), leaving the representative's
    // restored mtime untouched.
    // Like the streaming/write phase above, a failure here is *before*
    // finalization (nothing has been moved into `dest`), so route it through
    // `cleanup` to remove the populated staging directory. Copy-fallback
    // siblings physically write bytes; fold them into the restored byte total.
    total_bytes += finalize::create_hardlinks(
        &pending_links,
        &group_reps,
        &temp_root,
        xattrs_enabled,
        restore_as_root,
        &mut tombstones,
        &mut stats,
        cancel,
    )
    .map_err(cleanup)?;

    // Remove the damaged placeholders now that no later entry can be staged
    // at their paths. A failure must abort: publishing would put an empty file
    // at a path reported as damaged. Directory mtimes are unaffected, as
    // `apply_dir_metadata` runs after the move.
    sweep_tombstones(&temp_root, &tombstones, cancel).map_err(cleanup)?;

    // Phase 5a: rename temp subtrees into the final destination.  All file
    // metadata is already on the inodes, so the rename has no observable TOCTOU
    // window.  Directories are still at their staging mode (`item.mode | 0o700`,
    // owner-writable) so a captured read-only top-level dir can be moved: a
    // cross-parent `rename` of a directory updates its `..` entry and therefore
    // needs write permission on the directory itself.
    // No `cleanup` here: `move_temp_to_dest` owns finalization cleanup — it
    // rolls a graceful failure back to an empty `dest`, or returns a distinct
    // "remove before retrying" error if even rollback fails.
    //
    // Last cancellable point. The metadata/hard-link passes above poll
    // `cancel` per item, but a flag raised during the *final* batch's passes
    // would otherwise go unobserved and publish the staging tree anyway; this
    // guard turns that into a clean abort with `dest` left empty. Once
    // `move_temp_to_dest` is entered there is no resumable mid-state, so it
    // (and the post-publication `apply_dir_metadata` pass) deliberately do not
    // poll the flag.
    #[cfg(test)]
    fault_pre_publish_shutdown(&temp_root, cancel);
    cancel.check().map_err(cleanup)?;
    finalize::move_temp_to_dest(&temp_root, &dest_root)?;

    // Directory metadata (chown → xattrs → mode → mtime, deepest-first) is
    // applied *after* the move, for two reasons: the captured restrictive mode
    // must follow the cross-parent rename above, and a parent's mtime/mode must
    // be the last write to its inode (after every child, including file
    // batches, has landed).  Rebase the staged temp paths onto `dest_root`; the
    // single-process, validated-empty-dest model (see Phase 3) makes the
    // path-based application safe.
    //
    // Crash window (accepted): a SIGKILL between `move_temp_to_dest` and the end
    // of this pass leaves a *complete* tree at `dest` whose directories still
    // carry their owner-writable staging mode (`item.mode | 0o700`) and may lack
    // ownership/xattrs/mtimes.  File data and metadata survive a SIGKILL — the
    // writes are already in the page cache and only the process died — so only
    // directory attributes are degraded.  A *power loss* is the stronger case
    // and is not covered: restored files are never fsync'd (see
    // `finalize::apply_file_metadata`), so their contents can be lost even when
    // the tree looks complete, and such a destination must be discarded rather
    // than trusted.  This extends the documented
    // mid-rename limitation (`move_temp_to_dest`): once any entry has moved,
    // `dest` is non-empty and a retry is rejected by `validate_and_prepare_dest`
    // until the operator clears it, so re-running restore into a fresh
    // destination is the recovery path.  All failures inside the pass itself are
    // already non-fatal warnings, so a partial pass never aborts the restore.
    for node in &mut plan_out.dirs {
        if let Ok(rel) = node.path.strip_prefix(&temp_root) {
            node.path = dest_root.join(rel).into();
        }
    }
    finalize::apply_dir_metadata(&mut plan_out.dirs, restore_as_root, &mut stats);

    // Copy-fallback siblings are independent inodes, so they are files, not
    // hard links. They were never `PlannedFile`s (and so are absent from
    // `total_files`); fold them into the file count here for an honest total.
    stats.files = total_files + stats.hardlink_copies;
    stats.total_bytes = total_bytes;

    info!(
        "Restored {} files, {} dirs, {} symlinks, {} hard links ({})",
        format_count(stats.files),
        format_count(stats.dirs),
        format_count(stats.symlinks),
        format_count(stats.hardlinks),
        format_bytes(stats.total_bytes)
    );

    if stats.warnings_suppressed > 0 {
        tracing::warn!(
            "{} additional metadata warnings suppressed",
            stats.warnings_suppressed
        );
    }
    if stats.damaged_total > 0 {
        info!(
            "{} damaged entries were not restored",
            format_count(stats.damaged_total)
        );
    }

    Ok((stats, listing_read))
}

/// Coalesce `chunk_targets` into read groups at the locations `lookup` gives,
/// sorted by pack ID (shard-aligned) then offset for sequential I/O.
fn sorted_read_groups<L>(
    chunk_targets: HashMap<ChunkId, plan::ChunkTargets>,
    lookup: L,
) -> Result<Vec<read_groups::ReadGroup>>
where
    L: Fn(&ChunkId) -> Option<ChunkIndexEntry>,
{
    let mut groups =
        read_groups::build_read_groups(chunk_targets, lookup).map_err(|e| match e {
            VykarError::ChunkNotInIndex(_) => VykarError::RestoreSourceUnreadable(Box::new(e)),
            e => e,
        })?;
    groups.sort_by(|a, b| {
        a.pack_id
            .as_bytes()
            .cmp(b.pack_id.as_bytes())
            .then(a.read_start.cmp(&b.read_start))
    });
    Ok(groups)
}

/// Surface a worker-pass error: source failures are wrapped so the caller can
/// tell "repository data unreadable" apart; everything else is returned as is.
fn restore_error(e: parallel::ReadError) -> VykarError {
    match e {
        parallel::ReadError::Source(e) => VykarError::RestoreSourceUnreadable(Box::new(e)),
        parallel::ReadError::Fatal(e) => e,
    }
}

/// Continue mode: truncate every damaged file of a batch to a zero-length
/// tombstone, record it, and drop it from `batch_files` so no metadata is
/// applied to it. Any failure here is fatal.
fn discard_damaged(
    batch_files: &mut Vec<plan::PlannedFile>,
    failed: &HashMap<usize, String>,
    temp_root: &Path,
    tombstones: &mut HashSet<PathBuf>,
    stats: &mut RestoreStats,
) -> Result<()> {
    let mut indices: Vec<usize> = failed.keys().copied().collect();
    indices.sort_unstable();
    for idx in indices {
        let pf = batch_files
            .get(idx)
            .ok_or_else(|| VykarError::Other(format!("file_idx {idx} out of range")))?;
        let full_path = temp_root.join(&pf.rel_path);
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true);
        fs::set_nofollow(&mut opts);
        opts.open(&full_path)
            .and_then(|f| f.set_len(0))
            .map_err(|e| {
                VykarError::Other(format!(
                    "failed to discard damaged file {}: {e}",
                    full_path.display()
                ))
            })?;
        let reason = failed.get(&idx).cloned().unwrap_or_default();
        push_damaged(stats, pf.rel_path.to_path_buf(), reason);
        tombstones.insert(pf.rel_path.to_path_buf());
    }
    let mut idx = 0;
    batch_files.retain(|_| {
        let keep = !failed.contains_key(&idx);
        idx += 1;
        keep
    });
    Ok(())
}

/// Remove every tombstone left by continue mode. Polls `cancel`.
fn sweep_tombstones(
    temp_root: &Path,
    tombstones: &HashSet<PathBuf>,
    cancel: &CancelToken,
) -> Result<()> {
    for rel in tombstones {
        cancel.check()?;
        let path = temp_root.join(rel);
        std::fs::remove_file(&path).map_err(|e| {
            VykarError::Other(format!(
                "failed to remove placeholder for damaged file {}: {e}",
                path.display()
            ))
        })?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers shared across submodules
// ---------------------------------------------------------------------------

/// True only when `name` is [`RESTORE_TEMP_PREFIX`] followed by exactly 16
/// lowercase hex digits — the strict shape `validate_and_prepare_dest` produces
/// via `format!("{}{:016x}", ...)`. Near-miss names (wrong length, uppercase,
/// non-hex, a different suffix) return `false` and are preserved. Whether the
/// entry is actually a directory is the caller's responsibility (via
/// `file_type`), so a *file* or symlink bearing this name is never swept.
pub(super) fn is_reserved_temp_dir_name(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    let Some(suffix) = name.strip_prefix(RESTORE_TEMP_PREFIX) else {
        return false;
    };
    suffix.len() == 16
        && suffix
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Check if a path matches the selection set.
/// A path matches if it's exactly in the set, or any prefix (ancestor) is in the set.
fn path_matches_selection<S>(path: &str, selected: &HashSet<S>) -> bool
where
    S: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    if selected.contains(path) {
        return true;
    }
    // Check if any ancestor is selected
    let mut current = path;
    while let Some(slash_idx) = current.rfind('/') {
        current = &current[..slash_idx];
        if selected.contains(current) {
            return true;
        }
    }
    false
}

/// Record an entry omitted as damaged. The first `MAX_DAMAGED_REPORTED` are
/// listed; `damaged_total` counts all of them.
pub(super) fn push_damaged(stats: &mut RestoreStats, path: PathBuf, reason: String) {
    stats.damaged_total += 1;
    if stats.damaged.len() < MAX_DAMAGED_REPORTED {
        tracing::debug!("damaged: {}: {reason}", path.display());
        stats.damaged.push(DamagedFile { path, reason });
    }
}

/// Record a non-fatal metadata failure. Up to `MAX_RESTORE_WARNINGS` are
/// both logged via `tracing::warn!` and stored in `stats.warnings`; beyond
/// that, only `stats.warnings_suppressed` is incremented.
pub(super) fn push_metadata_warning(stats: &mut RestoreStats, msg: String) {
    if stats.warnings.len() < MAX_RESTORE_WARNINGS {
        tracing::warn!("{msg}");
        stats.warnings.push(msg);
    } else {
        stats.warnings_suppressed += 1;
    }
}

/// Apply `xattrs` to `target` by path (directories and symlinks; the path
/// call does not follow a symlink at the leaf). A failure becomes a warning.
pub(super) fn apply_item_xattrs(
    target: &Path,
    xattrs: Option<&HashMap<String, Vec<u8>>>,
    stats: &mut RestoreStats,
) {
    apply_item_xattrs_with(target, xattrs, stats, |name, value| {
        fs::xattr_set(target, name, value)
    });
}

/// Apply `xattrs` in name order through `set`; `target` only names the file
/// in a warning. A failure becomes a warning, never an error.
pub(super) fn apply_item_xattrs_with(
    target: &Path,
    xattrs: Option<&HashMap<String, Vec<u8>>>,
    stats: &mut RestoreStats,
    mut set: impl FnMut(&str, &[u8]) -> std::io::Result<()>,
) {
    let Some(xattrs) = xattrs else {
        return;
    };

    let mut names: Vec<&str> = xattrs.keys().map(String::as_str).collect();
    names.sort_unstable();

    for name in names {
        let Some(value) = xattrs.get(name) else {
            continue;
        };

        if let Err(e) = set(name, value) {
            push_metadata_warning(
                stats,
                format!("failed to apply xattr {name} on {}: {e}", target.display()),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Pre-publish cancellation fault (tests only).
//
// `plan::stream_and_plan` calls the final `flush_batch` after
// `ItemSource::for_each_item` returns, so a filter-driven cancel on the last
// item is not seen by the per-item guard but by the flush closure's entry guard
// (its `cancel.check()`). Neither reaches the window between "staging complete"
// and "rename into dest". This hook opens that window deliberately: it fires
// once, records how much was staged, and cancels the token. Thread-local for
// the same reason as `finalize`'s fault state — the restore orchestration is a
// serial pass on the test's own thread.
// ---------------------------------------------------------------------------

#[cfg(test)]
thread_local! {
    /// While set, the pre-publish guard's cancellation point fires.
    static FAULT_PRE_PUBLISH_CANCEL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Regular files present under `temp_root` when the fault last fired.
    static PRE_PUBLISH_STAGED_FILES: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// `Some(n)` cancels the token on the n-th staging-loop iteration.
    static FAULT_CANCEL_AT_STAGED_FILE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// Staging-loop iterations run since the fault was armed.
    static STAGING_LOOP_ITERATIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
struct PrePublishFaultGuard;

#[cfg(test)]
impl PrePublishFaultGuard {
    /// Fire the cancellation point between "staging complete" and the rename.
    fn arm_pre_publish() -> Self {
        FAULT_PRE_PUBLISH_CANCEL.with(|c| c.set(true));
        PRE_PUBLISH_STAGED_FILES.with(|c| c.set(0));
        PrePublishFaultGuard
    }

    /// Cancel the token on the `n`-th (0-based) staging-loop iteration,
    /// simulating a signal that arrives while Phase 3 is creating files.
    fn arm_staging_cancel(n: usize) -> Self {
        FAULT_CANCEL_AT_STAGED_FILE.with(|c| c.set(Some(n)));
        STAGING_LOOP_ITERATIONS.with(|c| c.set(0));
        PrePublishFaultGuard
    }

    /// Number of staged files observed when the pre-publish fault fired.
    fn staged_files(&self) -> usize {
        PRE_PUBLISH_STAGED_FILES.with(std::cell::Cell::get)
    }

    /// Number of staging-loop iterations that actually ran.
    fn staging_iterations(&self) -> usize {
        STAGING_LOOP_ITERATIONS.with(std::cell::Cell::get)
    }
}

#[cfg(test)]
impl Drop for PrePublishFaultGuard {
    fn drop(&mut self) {
        FAULT_PRE_PUBLISH_CANCEL.with(|c| c.set(false));
        PRE_PUBLISH_STAGED_FILES.with(|c| c.set(0));
        FAULT_CANCEL_AT_STAGED_FILE.with(|c| c.set(None));
        STAGING_LOOP_ITERATIONS.with(|c| c.set(0));
    }
}

#[cfg(test)]
fn fault_pre_publish_shutdown(temp_root: &Path, cancel: &CancelToken) {
    if !FAULT_PRE_PUBLISH_CANCEL.with(std::cell::Cell::get) {
        return;
    }
    PRE_PUBLISH_STAGED_FILES.with(|c| c.set(count_staged_files(temp_root)));
    cancel.cancel();
}

/// Counts staging-loop iterations and, when armed, cancels the token on
/// the chosen one. Called *after* that iteration's guard, so the armed
/// iteration still completes and the following one is the first to abort.
#[cfg(test)]
pub(super) fn fault_staging_loop(cancel: &CancelToken) {
    let idx = STAGING_LOOP_ITERATIONS.with(|c| {
        let v = c.get();
        c.set(v + 1);
        v
    });
    if FAULT_CANCEL_AT_STAGED_FILE.with(std::cell::Cell::get) == Some(idx) {
        cancel.cancel();
    }
}

#[cfg(test)]
fn count_staged_files(root: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.file_type() {
            Ok(ft) if ft.is_dir() => count_staged_files(&e.path()),
            Ok(ft) if ft.is_file() => 1,
            _ => 0,
        })
        .sum()
}

/// If `result` is `Err`, record a metadata warning describing the failure.
pub(super) fn warn_metadata_err<T>(
    stats: &mut RestoreStats,
    result: std::io::Result<T>,
    path: &Path,
    op: &str,
) {
    if let Err(e) = result {
        push_metadata_warning(
            stats,
            format!("failed to apply {op} on {}: {e}", path.display()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::helpers::pass;

    /// Open `config`'s repository and restore with the filter `include_path`
    /// (the tests' injection point) over `scope`.
    #[allow(clippy::too_many_arguments)]
    fn restore_with_filter<F>(
        config: &VykarConfig,
        passphrase: &str,
        snapshot_name: &str,
        dest: &str,
        opts: RestoreOptions,
        scope: ReadScope,
        include_path: F,
        events: Option<&dyn EventSink<RestoreEvent>>,
        cancel: &CancelToken,
    ) -> Result<RestoreStats>
    where
        F: FnMut(&str) -> bool,
    {
        cancel.check()?;
        let mut repo = crate::commands::util::open_repo(
            config,
            passphrase,
            crate::repo::OpenOptions::new(),
            cancel,
        )?;
        restore_on_repo_with_filter(
            &mut repo,
            snapshot_name,
            dest,
            opts,
            scope,
            include_path,
            events,
            cancel,
        )
        .map(|(stats, _)| stats)
    }

    #[test]
    fn restore_readers_follow_restore_width() {
        let profile = |restore_width| vykar_storage::BackendProfile {
            local: false,
            staged_put: false,
            request_width: 9,
            transfer_width: 2,
            restore_width,
        };
        assert_eq!(restore_readers(profile(5)), 5);
        assert_eq!(restore_readers(profile(0)), 1);
    }

    #[test]
    fn path_matches_selection_ancestors() {
        let mut selected = HashSet::new();
        selected.insert("docs/notes".to_string());
        assert!(path_matches_selection("docs/notes/todo.txt", &selected));
        assert!(path_matches_selection("docs/notes", &selected));
        assert!(!path_matches_selection("docs/other", &selected));
        assert!(!path_matches_selection("documents", &selected));
        let borrowed: HashSet<&str> = ["docs/notes"].into();
        assert!(path_matches_selection("docs/notes/x", &borrowed));
        assert!(!path_matches_selection("docs", &borrowed));
    }

    fn subtrees(dirs: &[&str]) -> ReadScope {
        ReadScope::Subtrees(dirs.iter().map(|d| d.to_string()).collect())
    }

    #[test]
    fn pattern_scope_cases() {
        for p in [
            None,
            Some(""),
            Some("*.pdf"),
            Some("reports*"),
            Some("a\\*b"),
            Some("/x/*"),
            Some("a//b/*"),
            Some("dir/"),
            Some("n\u{FFFD}/*"),
        ] {
            assert_eq!(pattern_scope(p), ReadScope::Whole, "{p:?}");
        }
        let narrowed = [
            (
                "home/user/documents/reports*",
                subtrees(&["home/user/documents"]),
            ),
            ("a/b/c", subtrees(&["a/b/c"])),
            ("a/[bc]/d", subtrees(&["a"])),
            ("a/{b,c}", subtrees(&["a"])),
            ("é/x?", subtrees(&["é"])),
        ];
        for (p, want) in narrowed {
            let want = if cfg!(unix) { want } else { ReadScope::Whole };
            assert_eq!(pattern_scope(Some(p)), want, "{p:?}");
        }
    }

    #[test]
    fn selection_scope_cases() {
        let set =
            |paths: &[&str]| -> HashSet<String> { paths.iter().map(|p| p.to_string()).collect() };
        assert_eq!(
            selection_scope(&set(&["docs/notes", "docs", "docs-x", "docs/notes/a"])),
            subtrees(&["docs", "docs-x"])
        );
        assert_eq!(selection_scope(&set(&[])), subtrees(&[]));
        for bad in ["", "a//b", "n\u{FFFD}", "/a", "a/"] {
            assert_eq!(
                selection_scope(&set(&[bad, "x"])),
                ReadScope::Whole,
                "{bad:?}"
            );
        }
        assert_eq!(selection_scope(&set(&["é/x"])), subtrees(&["é/x"]));
        assert_eq!(
            selection_scope(&set(&["b", "a/x", "a"])),
            subtrees(&["a", "b"])
        );
    }

    #[test]
    fn subtree_reads_pay_bounds() {
        assert!(!subtree_reads_pay(1, 32, 264));
        assert!(subtree_reads_pay(1, 32, 265));
        assert!(!subtree_reads_pay(0, 32, 0));
        assert!(subtree_reads_pay(0, 32, 1));
        assert!(!subtree_reads_pay(usize::MAX, 32, usize::MAX));
        assert!(!subtree_reads_pay(usize::MAX / 4, 32, usize::MAX));
    }

    #[test]
    fn is_reserved_temp_dir_name_strict_shape() {
        let ok = |s: &str| is_reserved_temp_dir_name(OsStr::new(s));
        // Exactly prefix + 16 lowercase hex digits.
        assert!(ok(".vykar-restore-0123456789abcdef"));
        assert!(ok(".vykar-restore-ffffffffffffffff"));
        assert!(ok(".vykar-restore-0000000000000000"));
        // Wrong length (15 / 17).
        assert!(!ok(".vykar-restore-0123456789abcde"));
        assert!(!ok(".vykar-restore-0123456789abcdef0"));
        // Uppercase / non-hex.
        assert!(!ok(".vykar-restore-0123456789ABCDEF"));
        assert!(!ok(".vykar-restore-0123456789abcdeg"));
        // Different / missing suffix.
        assert!(!ok(".vykar-restore-notes"));
        assert!(!ok(".vykar-restore-"));
        assert!(!ok(".vykar-restore"));
        assert!(!ok("vykar-restore-0123456789abcdef"));
    }

    /// The non-Unix preflight's detection helper is pure (no fs) and reports the
    /// count + first example for raw entries, or `None` when the stream is clean.
    /// Running it before any destination prep is what makes the non-Unix abort a
    /// no-write operation; this pins the detection logic on every platform.
    #[test]
    fn detect_raw_entries_reports_raw_items_only() {
        use crate::snapshot::item::{Item, ItemRawNames};

        fn item(path: &str, raw: Option<ItemRawNames>) -> Item {
            Item {
                raw_names: raw,
                ..Item::test_file(path)
            }
        }

        fn encode(items: &[Item]) -> Vec<u8> {
            let mut buf = Vec::new();
            for it in items {
                rmp_serde::encode::write(&mut buf, it).unwrap();
            }
            buf
        }

        // Clean stream → None.
        let clean = encode(&[item("a.txt", None), item("b.txt", None)]);
        assert!(detect_raw_entries(&clean).unwrap().is_none());

        // One raw entry among normal ones → Some((1, that path)).
        let raw_names = ItemRawNames {
            path: Some(b"r-\x80.bin".to_vec()),
            link_target: None,
        };
        let raw_display = String::from_utf8_lossy(b"r-\x80.bin").into_owned();
        let mixed = encode(&[
            item("a.txt", None),
            item(&raw_display, Some(raw_names)),
            item("c.txt", None),
        ]);
        let (count, example) = detect_raw_entries(&mixed).unwrap().unwrap();
        assert_eq!(count, 1);
        assert_eq!(example, raw_display);
    }

    // -----------------------------------------------------------------------
    // Cancellation
    // -----------------------------------------------------------------------

    /// Like [`restore_fixture`] but every source file is zero-length, so the
    /// whole restore happens in the Phase 3 staging loop and Phase 4 has no
    /// read groups at all.
    fn restore_fixture_empty_files(
        tmp: &Path,
        files: usize,
    ) -> (crate::config::VykarConfig, std::path::PathBuf) {
        let repo_dir = tmp.join("repo");
        let source_dir = tmp.join("source");
        let dest = tmp.join("dest");
        std::fs::create_dir_all(&repo_dir).unwrap();
        std::fs::create_dir_all(&source_dir).unwrap();

        let config = crate::tests::helpers::init_repo(&repo_dir);
        for i in 0..files {
            std::fs::write(source_dir.join(format!("e{i:03}.txt")), b"").unwrap();
        }
        crate::tests::helpers::backup_single_source(&config, &source_dir, "src", "snap-cancel");
        (config, dest)
    }

    /// Repo + populated source + empty destination, ready for a restore.
    fn restore_fixture(
        tmp: &Path,
        files: usize,
    ) -> (crate::config::VykarConfig, std::path::PathBuf) {
        let repo_dir = tmp.join("repo");
        let source_dir = tmp.join("source");
        let dest = tmp.join("dest");
        std::fs::create_dir_all(&repo_dir).unwrap();
        std::fs::create_dir_all(&source_dir).unwrap();

        let config = crate::tests::helpers::init_repo(&repo_dir);
        for i in 0..files {
            std::fs::write(
                source_dir.join(format!("f{i}.txt")),
                format!("restore-cancel-payload-{i}"),
            )
            .unwrap();
        }
        crate::tests::helpers::backup_single_source(&config, &source_dir, "src", "snap-cancel");
        (config, dest)
    }

    /// `dest` holds nothing at all — in particular no `.vykar-restore-<16 hex>`
    /// staging directory, which is what a killed restore leaves behind.
    fn assert_dest_clean(dest: &Path) {
        let entries: Vec<String> = std::fs::read_dir(dest)
            .map(|it| {
                it.flatten()
                    .filter_map(|e| e.file_name().into_string().ok())
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            entries.is_empty(),
            "destination must be empty after a cancelled restore, found: {entries:?}"
        );
        assert!(
            !entries
                .iter()
                .any(|n| is_reserved_temp_dir_name(OsStr::new(n))),
            "a staging directory survived: {entries:?}"
        );
    }

    /// Cancelling part-way through the item stream aborts the restore and leaves
    /// the destination untouched. The filter closure is the injection point: it
    /// runs once per item, so raising the flag on the third item cancels
    /// deterministically mid-stream through the real code path.
    #[test]
    fn restore_cancelled_mid_stream_leaves_destination_clean() {
        let tmp = tempfile::tempdir().unwrap();
        let (config, dest) = restore_fixture(tmp.path(), 8);

        let flag = CancelToken::new();
        let mut seen = 0usize;
        let err = restore_with_filter(
            &config,
            pass(&config),
            "snap-cancel",
            dest.to_str().unwrap(),
            RestoreOptions::default(),
            ReadScope::Whole,
            |_path| {
                seen += 1;
                if seen == 3 {
                    flag.cancel();
                }
                true
            },
            None,
            &flag,
        )
        .unwrap_err();

        assert!(
            matches!(err, VykarError::Interrupted),
            "expected Interrupted, got: {err}"
        );
        // Exactly three: the walk must stop at the very next item, not run the
        // stream to completion and only notice at the batch boundary. The
        // snapshot has 9 items (8 files + the source directory), so a missing
        // per-item guard shows up here as `seen == 9`.
        assert_eq!(
            seen, 3,
            "cancellation must be observed between files, not per batch"
        );
        assert_dest_clean(&dest);
    }

    /// A signal arriving *during* Phase 3 must stop the staging loop at the next
    /// file, not let it create the rest of the batch first. A snapshot of empty
    /// files is restored entirely in this loop — there are no read groups, so
    /// Phase 4 never runs and cannot poll on its behalf.
    ///
    /// The assertion is on the iteration count, not just the error: the
    /// `flush_batch` entry guard already turns a flag raised *before* the batch
    /// into `Interrupted`, so an error alone would pass with the per-file guard
    /// deleted. Without it the loop runs all 12 iterations.
    #[test]
    fn restore_cancelled_during_staging_stops_at_next_file() {
        let tmp = tempfile::tempdir().unwrap();
        let (config, dest) = restore_fixture_empty_files(tmp.path(), 12);

        let fault = PrePublishFaultGuard::arm_staging_cancel(4);
        let flag = CancelToken::new();
        let err = restore_with_filter(
            &config,
            pass(&config),
            "snap-cancel",
            dest.to_str().unwrap(),
            RestoreOptions::default(),
            ReadScope::Whole,
            |_path| true,
            None,
            &flag,
        )
        .unwrap_err();

        assert!(
            matches!(err, VykarError::Interrupted),
            "expected Interrupted, got: {err}"
        );
        assert_eq!(
            fault.staging_iterations(),
            5,
            "the staging loop must abort at the file after the signal"
        );
        assert_dest_clean(&dest);
    }

    /// The window a filter-driven cancel can never reach: staging is complete
    /// and the only thing left is the rename into `dest`. `stream_and_plan`
    /// calls the final `flush_batch` after `for_each_item` returns, so a flag
    /// set on the last item is caught by that closure's entry guard — hence the
    /// injection hook. Deleting the pre-publish guard makes this test fail with
    /// a fully populated `dest`.
    #[test]
    fn restore_cancelled_after_staging_does_not_publish() {
        let tmp = tempfile::tempdir().unwrap();
        let (config, dest) = restore_fixture(tmp.path(), 8);

        let fault = PrePublishFaultGuard::arm_pre_publish();
        let flag = CancelToken::new();
        let err = restore_with_filter(
            &config,
            pass(&config),
            "snap-cancel",
            dest.to_str().unwrap(),
            RestoreOptions::default(),
            ReadScope::Whole,
            |_path| true,
            None,
            &flag,
        )
        .unwrap_err();

        assert_eq!(
            fault.staged_files(),
            8,
            "the staging tree must be fully populated at the moment of injection"
        );
        assert!(
            matches!(err, VykarError::Interrupted),
            "expected Interrupted, got: {err}"
        );
        assert_dest_clean(&dest);
    }

    /// An invalid glob fails as a config error before the repository is
    /// opened, and the destination is never created.
    #[test]
    fn invalid_pattern_fails_before_the_open() {
        let tmp = tempfile::tempdir().unwrap();
        let (config, dest) = restore_fixture(tmp.path(), 1);
        let req = RestoreRequest {
            snapshot: "snap-cancel",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::Pattern("[unclosed"),
            options: RestoreOptions::default(),
        };
        assert!(matches!(
            req.selection.validate(),
            Err(VykarError::Config(m)) if m.starts_with("invalid pattern")
        ));
        let (res, opens) = crate::testing::count_repo_opens(|| {
            run(&config, pass(&config), &req, None, &CancelToken::new())
        });
        assert!(
            matches!(&res, Err(VykarError::Config(m)) if m.starts_with("invalid pattern")),
            "{res:?}"
        );
        assert_eq!(opens, 0);
        assert!(!dest.exists());
    }

    #[test]
    fn restore_error_wraps_only_source_failures() {
        let src = restore_error(parallel::ReadError::Source(VykarError::InvalidFormat(
            "hash mismatch".into(),
        )));
        assert!(
            matches!(&src, VykarError::RestoreSourceUnreadable(inner)
                if matches!(&**inner, VykarError::InvalidFormat(m) if m == "hash mismatch")),
            "got: {src:?}"
        );
        let fatal = restore_error(parallel::ReadError::Fatal(VykarError::Io(
            std::io::Error::other("disk full"),
        )));
        assert!(
            matches!(&fatal, VykarError::Io(e) if e.to_string() == "disk full"),
            "got: {fatal:?}"
        );
    }

    #[test]
    fn push_damaged_caps_list_but_counts_all() {
        let mut stats = RestoreStats::default();
        for i in 0..MAX_DAMAGED_REPORTED + 2 {
            push_damaged(&mut stats, PathBuf::from(format!("f{i}")), "bad".into());
        }
        assert_eq!(stats.damaged.len(), MAX_DAMAGED_REPORTED);
        assert_eq!(stats.damaged_total, MAX_DAMAGED_REPORTED as u64 + 2);
    }

    #[test]
    fn sweep_tombstones_removes_every_placeholder() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir(root.join("d")).unwrap();
        let tombstones: HashSet<PathBuf> = ["a", "d/b"].iter().map(PathBuf::from).collect();
        for t in &tombstones {
            std::fs::write(root.join(t), b"").unwrap();
        }
        std::fs::write(root.join("keep"), b"x").unwrap();
        sweep_tombstones(root, &tombstones, &CancelToken::new()).unwrap();
        assert!(!root.join("a").exists());
        assert!(!root.join("d/b").exists());
        assert!(root.join("keep").exists());
    }

    /// A placeholder that cannot be removed must abort rather than be
    /// published at a path reported as damaged.
    #[test]
    fn sweep_tombstones_failure_is_fatal() {
        let tmp = tempfile::tempdir().unwrap();
        let tombstones: HashSet<PathBuf> = [PathBuf::from("gone")].into();
        let err = sweep_tombstones(tmp.path(), &tombstones, &CancelToken::new()).unwrap_err();
        assert!(err.to_string().contains("placeholder"), "got: {err}");
    }

    #[test]
    fn push_metadata_warning_caps_vec_and_counts_suppressed() {
        let mut stats = RestoreStats::default();
        for i in 0..MAX_RESTORE_WARNINGS + 1 {
            push_metadata_warning(&mut stats, format!("msg {i}"));
        }
        assert_eq!(stats.warnings.len(), MAX_RESTORE_WARNINGS);
        assert_eq!(stats.warnings_suppressed, 1);
        // The 65th message is the one that should have been suppressed, not a
        // replacement of an earlier one.
        let suppressed = format!("msg {}", MAX_RESTORE_WARNINGS);
        assert!(!stats.warnings.iter().any(|w| w == &suppressed));
    }

    /// A umask that strips owner-write must not break restore: staging forces
    /// `0o600` on each new file so Phase 4 can reopen it. Runs in a child
    /// process so the runner's umask is untouched.
    #[cfg(unix)]
    #[test]
    #[allow(unsafe_code)]
    fn restore_under_owner_write_stripping_umask() {
        const CHILD_ENV: &str = "VYKAR_TEST_UMASK_CHILD";
        const NAME: &str = "commands::restore::tests::restore_under_owner_write_stripping_umask";
        if std::env::var_os(CHILD_ENV).is_none() {
            if fs::is_effective_root() {
                // Root bypasses DAC; the test would prove nothing.
                return;
            }
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME, "--nocapture", "--include-ignored"])
                .env(CHILD_ENV, "1")
                .status()
                .unwrap();
            assert!(status.success(), "child restore failed: {status}");
            return;
        }

        let tmp = tempfile::tempdir().unwrap();
        let (config, dest) = restore_fixture(tmp.path(), 4);
        // `dest` is the caller's; only the restore's own creations are tested.
        std::fs::create_dir(&dest).unwrap();
        // SAFETY: umask only swaps the process file-creation mask.
        unsafe { libc::umask(0o277) };
        let res = restore_with_filter(
            &config,
            pass(&config),
            "snap-cancel",
            dest.to_str().unwrap(),
            RestoreOptions::default(),
            ReadScope::Whole,
            |_path| true,
            None,
            &CancelToken::new(),
        );
        // SAFETY: as above.
        unsafe { libc::umask(0o022) };
        res.unwrap();
        for i in 0..4 {
            let got = std::fs::read(dest.join(format!("f{i}.txt"))).unwrap();
            assert_eq!(got, format!("restore-cancel-payload-{i}").into_bytes());
        }
    }

    // -----------------------------------------------------------------------
    // Progress events
    // -----------------------------------------------------------------------

    /// Back up `files` (relative path, size) as snapshot `snap-progress`,
    /// plus a symlink on Unix.
    fn progress_fixture(tmp: &Path, files: &[(&str, usize)]) -> crate::config::VykarConfig {
        let repo_dir = tmp.join("repo");
        let source_dir = tmp.join("source");
        std::fs::create_dir_all(&repo_dir).unwrap();
        std::fs::create_dir_all(&source_dir).unwrap();
        let config = crate::tests::helpers::init_repo(&repo_dir);
        for (i, (name, size)) in files.iter().enumerate() {
            let path = source_dir.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, vec![b'a' + i as u8; *size]).unwrap();
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink("target-of-link", source_dir.join("link")).unwrap();
        crate::tests::helpers::backup_single_source(&config, &source_dir, "src", "snap-progress");
        config
    }

    /// Restore `snap-progress` into `dest`, recording every event.
    fn restore_recorded(
        config: &crate::config::VykarConfig,
        dest: &Path,
    ) -> (RestoreStats, Vec<RestoreEvent>) {
        let mut events = Vec::new();
        let stats = {
            let sink = crate::repo::control::FnMutSink::new(|e| events.push(e));
            run(
                config,
                pass(config),
                &RestoreRequest {
                    snapshot: "snap-progress",
                    dest: dest.to_str().unwrap(),
                    selection: RestoreSelection::All,
                    options: RestoreOptions::default(),
                },
                Some(&sink),
                &CancelToken::new(),
            )
            .unwrap()
        };
        (stats, events)
    }

    /// The `Written` events in order; asserts they never decrease.
    fn monotonic_written(events: &[RestoreEvent]) -> Vec<(u64, u64)> {
        let written: Vec<(u64, u64)> = events
            .iter()
            .filter_map(|e| match *e {
                RestoreEvent::Written { files, bytes } => Some((files, bytes)),
                _ => None,
            })
            .collect();
        for w in written.windows(2) {
            assert!(
                w[1].0 >= w[0].0 && w[1].1 >= w[0].1,
                "Written went backwards: {events:?}"
            );
        }
        written
    }

    #[test]
    fn restore_events_cover_one_batch() {
        let tmp = tempfile::tempdir().unwrap();
        let files: &[(&str, usize)] = &[
            ("empty.txt", 0),
            ("small.txt", 17),
            ("sub/mid.bin", 40_000),
            ("sub/big.bin", 300_000),
        ];
        let config = progress_fixture(tmp.path(), files);
        let sum: u64 = files.iter().map(|(_, n)| *n as u64).sum();

        let (stats, events) = restore_recorded(&config, &tmp.path().join("dest"));
        assert_eq!(
            events.first(),
            Some(&RestoreEvent::Planned {
                files: files.len() as u64,
                bytes: sum,
                more: false,
            }),
            "{events:?}"
        );
        assert_eq!(events.last(), Some(&RestoreEvent::Finishing), "{events:?}");
        let written = monotonic_written(&events);
        assert_eq!(
            written.last(),
            Some(&(stats.files, stats.total_bytes)),
            "{events:?}"
        );
        assert_eq!(stats.files, files.len() as u64);
        assert_eq!(stats.total_bytes, sum);

        let plain = run(
            &config,
            pass(&config),
            &RestoreRequest {
                snapshot: "snap-progress",
                dest: tmp.path().join("dest-plain").to_str().unwrap(),
                selection: RestoreSelection::All,
                options: RestoreOptions::default(),
            },
            None,
            &CancelToken::new(),
        )
        .unwrap();
        assert_eq!(
            (stats.files, stats.dirs, stats.symlinks, stats.hardlinks),
            (plain.files, plain.dirs, plain.symlinks, plain.hardlinks)
        );
        assert_eq!(
            (
                stats.hardlink_copies,
                stats.total_bytes,
                stats.damaged_total
            ),
            (
                plain.hardlink_copies,
                plain.total_bytes,
                plain.damaged_total
            )
        );
        assert_eq!(stats.warnings, plain.warnings);
    }

    /// Totals accumulate across batches: `Planned` grows a batch at a time
    /// and flags every full batch, `Written` never decreases.
    #[test]
    fn restore_events_accumulate_across_batches() {
        let tmp = tempfile::tempdir().unwrap();
        let files: &[(&str, usize)] = &[
            ("f0.bin", 1_000),
            ("f1.bin", 2_000),
            ("f2.bin", 3_000),
            ("f3.bin", 4_000),
            ("f4.bin", 5_000),
        ];
        let config = progress_fixture(tmp.path(), files);
        let _batch = override_batch_files(2);

        let (stats, events) = restore_recorded(&config, &tmp.path().join("dest"));
        let planned: Vec<(u64, bool)> = events
            .iter()
            .filter_map(|e| match *e {
                RestoreEvent::Planned { files, more, .. } => Some((files, more)),
                _ => None,
            })
            .collect();
        assert_eq!(
            planned,
            vec![(2, true), (4, true), (5, false)],
            "{events:?}"
        );
        let last_planned_bytes = events.iter().rev().find_map(|e| match *e {
            RestoreEvent::Planned { bytes, .. } => Some(bytes),
            _ => None,
        });
        assert_eq!(last_planned_bytes, Some(15_000));
        let written = monotonic_written(&events);
        assert_eq!(
            written.last(),
            Some(&(stats.files, stats.total_bytes)),
            "{events:?}"
        );
        assert_eq!(stats.files, 5);
        assert_eq!(events.last(), Some(&RestoreEvent::Finishing), "{events:?}");
    }
}
