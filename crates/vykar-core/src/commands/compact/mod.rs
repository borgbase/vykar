use std::collections::HashSet;

use tracing::{debug, info, warn};

use super::compact_refusal;
use super::mark;
use super::session_run::{
    MaintenanceSession, list_live_sessions_registered, with_maintenance_session,
};
use super::util::{open_repo, refuse_on_append_only_server};
use crate::config::VykarConfig;
use crate::index::table::IndexPositions;
use crate::repo::OpenOptions;
use crate::repo::control::CancelToken;
use crate::repo::index_store;
use crate::repo::pack_listing::{ListedPack, list_packs};
use crate::repo::sessions::{self, MarkerFlags};
use crate::repo::{Repo, RepoWriter, TreeChunkSource, WriterMode};
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

mod analyze;
mod repack;
mod report;
mod server_repack;
mod sweep;

use repack::{PackRun, compact_packs};
pub use report::{UnreferencedReport, report_unreferenced, report_unreferenced_on_repo};
use sweep::mark_and_sweep;

/// Statistics returned by the compact command. Serialized in `vykar compact
/// --json` (schema 1): the field names are JSON names, so only add fields.
#[derive(Debug, Default, serde::Serialize)]
pub struct CompactStats {
    pub packs_total: u64,
    pub packs_repacked: u64,
    pub packs_deleted_empty: u64,
    pub blobs_live: u64,
    pub space_freed: u64,
    pub packs_corrupt: u64,
    /// Packs no index entry names: never committed, or emptied by this
    /// run's sweep.
    pub packs_orphan: u64,
    /// Orphan packs (no index entry: never committed, or emptied by this
    /// run's sweep) kept because they are younger than
    /// [`ORPHAN_PACK_GRACE`] on the store's clock (counted in
    /// `packs_orphan` too).
    pub packs_orphan_young: u64,
    /// Orphan packs kept because their age is unknown: the listing gave no
    /// mtime, or there was no reading of "now" (counted in `packs_orphan`
    /// too). On a storage that reports no modification times this is
    /// every orphan pack, every run.
    pub packs_orphan_unknown_age: u64,
    /// Orphan packs kept because they lie inside a live backup's horizon
    /// (its marker's mtime − elapsed − M), or because a live marker gives no
    /// horizon (counted in `packs_orphan` too; not in the young or
    /// unknown-age counts).
    pub packs_orphan_live: u64,
    /// Old orphan packs kept because this run's orphan fence (on a
    /// multi-writer repository, a head of the loaded state at the next
    /// generation, created before the first orphan delete of a run that
    /// skipped its sweep) found its generation taken or the head moved
    /// since the run read it: a late head create of a failed backup may have
    /// landed and name them (counted in `packs_orphan` too). A later compact
    /// judges them again.
    pub packs_orphan_unfenced: u64,
    /// Stale `.tmp.*` upload debris removed by the sweep.
    pub temp_files_removed: u64,
    /// Repack outputs this run wrote that no index entry names at its end,
    /// because a rebase dropped every relocation into them (another compact
    /// had moved those chunks first). Young orphans, which a compact
    /// deletes once they are 12 h old; their sources are not counted in
    /// `packs_repacked` or `space_freed`.
    pub packs_abandoned: u64,
    /// Packs with unused space over the threshold that this run did not
    /// repack because the source rule held them back: younger than
    /// [`ORPHAN_PACK_GRACE`] on the store's clock, of unknown age, or inside
    /// a live backup's horizon. A later compact repacks them.
    pub packs_repack_held: u64,
    /// Snapshots the mark covered.
    pub snapshots_marked: u64,
    /// Index entries no live snapshot references, removed by the sweep
    /// (dry run: that would be removed), and their stored bytes.
    pub chunks_unreferenced: u64,
    pub bytes_unreferenced: u64,
    /// Unmarked index entries the sweep kept because a backup segment
    /// younger than T_pack added them (the young-segment rule), and their
    /// stored bytes; a compact once those segments are T_pack old removes
    /// them.
    pub chunks_unreferenced_young: u64,
    pub bytes_unreferenced_young: u64,
    /// A compact that removed no index entry this run, and why; `None` when
    /// the sweep ran (or nothing was unreferenced).
    pub sweep_skipped: Option<SweepSkipped>,
}

/// Why a compact removed no index entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SweepSkipped {
    /// A backup was committing (its session marker says so, or cannot be
    /// read): its snapshot may not be listed yet, so this run's mark would
    /// decide nothing.
    Committing,
    /// The index head moved during each of [`COMPACT_MARK_ATTEMPTS`] marks
    /// (backups committing all the time).
    Contention,
}

/// Marks a compact makes before it gives up on its sweep for this run: each
/// further one marks only the snapshots listed since the one before (an
/// incremental re-mark).
pub const COMPACT_MARK_ATTEMPTS: u32 = 3;

const STALE_TEMP_FILE_AGE: std::time::Duration = std::time::Duration::from_secs(3600);

/// How old on the store's clock a pack no index entry names must be before
/// compact deletes it (T_pack, `repo/ages.rs`).
pub const ORPHAN_PACK_GRACE: std::time::Duration = crate::repo::ages::T_PACK;

/// One compact run's knobs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompactRequest {
    /// Repack packs with at least this percentage of unused space (0–100).
    pub threshold: f64,
    pub max_repack_size: Option<u64>,
    pub dry_run: bool,
}

impl CompactRequest {
    /// `config.compact.threshold`, no repack cap, not a dry run (the cycle's
    /// compact).
    pub fn from_config(config: &VykarConfig) -> Self {
        Self {
            threshold: config.compact.threshold,
            max_repack_size: None,
            dry_run: false,
        }
    }
}

/// `threshold` when it is a finite percentage in 0–100, else `fallback`
/// (warned).
pub fn checked_threshold(threshold: f64, fallback: f64) -> f64 {
    if !threshold.is_finite() || !(0.0..=100.0).contains(&threshold) {
        warn!(
            value = threshold,
            default = fallback,
            "compact threshold out of range (0–100), using config default"
        );
        fallback
    } else {
        threshold
    }
}

/// Open the repository and run [`run_on_repo`], with `req.threshold` passed
/// through [`checked_threshold`] against `config.compact.threshold`.
pub fn run(
    config: &VykarConfig,
    passphrase: Option<&str>,
    req: &CompactRequest,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let req = CompactRequest {
        threshold: checked_threshold(req.threshold, config.compact.threshold),
        ..*req
    };

    // The backend observes `cancel` in its retry waits. `persist_and_delete`
    // does not poll it, so after a cancel its requests get one attempt each
    // and no retries, and on SFTP a read in flight is abandoned; it is
    // crash-safe by design.
    let mut repo = open_repo(config, passphrase, OpenOptions::new(), cancel)?;
    run_on_repo(&mut repo, &req, cancel)
}

/// Whether the latest head on storage is not the one the index was loaded
/// at (a compact's or report's mark).
fn head_moved(repo: &Repo) -> Result<bool> {
    let latest = index_store::fetch_head(repo.storage().as_ref(), repo.crypto().as_ref())?;
    Ok(repo.index_head() != Some(&latest))
}

/// Mark the index entries `snaps` reference, reading their tree chunks from the
/// tree-chunk cache first and aborting on a reference the index lacks:
/// the snapshots' tree-chunk set and the mark. `count`: also count reference
/// multiplicities (the sweep record's referenced bytes).
fn mark_snapshots(
    repo: &Repo,
    snaps: &[&mark::LiveSnapshot],
    positions: &IndexPositions<'_>,
    count: bool,
    cancel: &CancelToken,
) -> Result<(mark::TreeChunkSet, mark::Mark)> {
    let names: Vec<String> = snaps.iter().map(|s| s.label()).collect();
    let ptrs: Vec<&[ChunkId]> = snaps.iter().map(|s| s.meta.item_ptrs.as_slice()).collect();
    let set = mark::TreeChunkSet::build(&ptrs);
    let found = mark::mark_live(
        repo,
        &set,
        &names,
        positions,
        TreeChunkSource::CacheFirst,
        mark::MarkOptions {
            count,
            missing_refs: mark::MissingRefs::Abort,
            decode_threads: mark::default_decode_threads(),
        },
        cancel,
    )?;
    Ok((set, found))
}

/// [`run`] on a repository opened with `OpenOptions::new()`;
/// `req.threshold` is used as given.
/// The chunk index is loaded in the run's session, so any index loaded at
/// open is replaced. On an append-only server a non-dry run is refused
/// before the registration.
///
/// The run registers a session marker (`writes_heads` unless a dry run) and
/// lists in compact's listing order: the packs first, then the sessions (reap
/// and live listing, the horizons; "now" is its own marker key's mtime in that
/// listing), then the head (and, in the mark, the ages of `index.d/` objects).
/// Why this order is correct: let P be a pack the listing shows as an old
/// orphan that a head H' compact's head read does not see will name. If P's
/// session S is in the session listing, P lies after S's horizon (or is a
/// recovered journal pack S's pull-back covers) and is kept. If S is not in it,
/// either S registered after the session listing, so it PUT P after the pack
/// listing, which then does not show P (a recovered journal pack adopted after
/// the listing is younger than T_pack/2 in it and kept by age); or S
/// deregistered before it. S deregisters after its snapshot PUT, after H',
/// which then precedes the head read: a contradiction; or after a failed commit
/// whose head create H' may still be in flight. That create was built on a head
/// S read before it deregistered, so its generation is at most the loaded
/// generation + 1. On a multi-writer repository the run's first head since
/// its head read, the sweep head or else the orphan fence
/// (`compact_packs`), is created put-if-absent at or above that
/// generation before any orphan delete, so H' is refused or lands below
/// the latest head, which no reader loads; a taken fence, or a head that
/// moved since the head read, deletes no orphan this run. On a
/// single-writer repository heads are plain PUTs and a late PUT can still
/// replace the run's head (`H3-compact`). A pack H' names through a
/// reused chunk was named by the head S loaded; if this run's head no longer names it, a
/// sweep or repack removed it and S's commit re-checks
/// (`StaleChunksDuringCommit`). The argument needs object names a writer
/// cannot re-create after the listing saw them (random nonces); listings
/// that show every object PUT before them (the storage contract); and a
/// session whose marker was reaped while it still commits left to the post-PUT
/// pack-age check and to the commit's marker probe before its snapshot PUT.
/// Other writers may move the head while compact works: `mark_and_sweep` (the
/// second session listing, the re-read head, the incremental re-mark) and
/// `persist_batch` (the relocation rebase) handle that.
///
/// On a single-writer repository it first makes the single-writer check
/// (`single_writer_compact_check`): it never waits, and refuses beside a
/// committing backup or another compact, so that only one writer writes
/// heads at a time.
///
/// A mark refused because a live snapshot needs a chunk the index lacks
/// ([`VykarError::MarkRefused`] of [`VykarError::LiveChunkNotInIndex`]) is
/// recorded in this machine's repository cache dir, and a compact whose
/// mark completed clears the record ([`compact_refusal`]).
pub fn run_on_repo(
    repo: &mut Repo,
    req: &CompactRequest,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let result = run_on_repo_inner(repo, req, cancel);
    let dir = repo.cache_dir();
    match &result {
        Err(e @ VykarError::MarkRefused(cause))
            if matches!(**cause, VykarError::LiveChunkNotInIndex { .. }) =>
        {
            compact_refusal::record(dir.as_deref(), &e.to_string());
        }
        Ok(stats) if stats.sweep_skipped.is_none() => compact_refusal::clear(dir.as_deref()),
        _ => {}
    }
    result
}

fn run_on_repo_inner(
    repo: &mut Repo,
    req: &CompactRequest,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let CompactRequest {
        threshold,
        max_repack_size,
        dry_run,
    } = *req;
    if !dry_run {
        refuse_on_append_only_server(repo.storage().as_ref(), "vykar compact")?;
    }
    let concurrency = repo.storage().profile().request_width;
    let opts = CompactOpts {
        threshold,
        max_repack_size,
        dry_run,
        concurrency,
    };

    // Refuses `MultiWriterUnsupported` before anything is written.
    repo.commit_mode()?;
    // A dry run writes no head: single-writer backups do not wait for it.
    let flags = MarkerFlags {
        writes_heads: !dry_run,
        ..MarkerFlags::default()
    };
    with_maintenance_session(repo, flags, |repo, own| {
        // The mode of the re-read after the registration (cached).
        if repo.commit_mode()? == WriterMode::Single && !dry_run {
            single_writer_compact_check(repo, own)?; // compact never waits
        }
        let listing = take_pack_listing(repo, dry_run, concurrency)?; // 1. packs
        list_live_sessions_registered(repo, own)?; // 2. sessions #1, "now"
        repo.load_latest_chunk_index()?; // 3. head
        compact_repo_listed(repo, own.id(), listing, opts, cancel)
    })
}

/// A single-writer compact (the single-writer check): registered with
/// `writes_heads` (its flag is written before this listing), it refuses
/// beside a live committing backup or another flagged compact, after
/// three listings with jittered backoff (`retry_while_contended(3, 2000)`, as
/// registration retries). `Locked` names the other session; nothing was
/// written but the registration (the stale temp sweep runs after this
/// check, in the pack listing).
fn single_writer_compact_check(repo: &Repo, own: &MaintenanceSession) -> Result<()> {
    let storage = repo.storage().as_ref();
    let env = repo.host_env();
    sessions::retry_while_contended(3, 2000, env.clock.as_ref(), || {
        match sessions::single_writer_listing(storage, env, own.id())? {
            None => Ok(()),
            Some(writer) => Err(VykarError::Locked(writer.into_holder())),
        }
    })
}

/// The knobs of one compact run.
#[derive(Clone, Copy)]
struct CompactOpts {
    threshold: f64,
    max_repack_size: Option<u64>,
    dry_run: bool,
    concurrency: usize,
}

/// What compact's pack listing returned, taken before the session listing
/// and the head read (architecture.md, "Compact", Listing order). The
/// analysis, the repack and the orphan decisions use it; a pack PUT after
/// it is not considered by this run.
pub(crate) struct PackListing {
    discovered: Vec<ListedPack>,
    temp_files_removed: u64,
}

/// Sweep stale temp files (not in a dry run), then list the packs: one
/// listing on a vykar-server, else 256 per-shard listings in parallel.
/// The sweep runs before the session listing and the mark, so a compact that
/// then refuses ("nothing was changed") has already removed the temp files
/// older than `STALE_TEMP_FILE_AGE`: upload debris only, never an object.
fn take_pack_listing(repo: &Repo, dry_run: bool, concurrency: usize) -> Result<PackListing> {
    // Sweep upload debris once, from the root, before listing shards. Temp
    // files younger than this may belong to a live upload.
    let mut temp_files_removed = 0;
    if !dry_run {
        match repo.storage().remove_stale_temp_files(STALE_TEMP_FILE_AGE) {
            Ok(n) => temp_files_removed = n as u64,
            Err(e) => tracing::warn!("compact: failed to sweep stale temp files: {e}"),
        }
    }
    let discovered = list_packs(repo.storage().as_ref(), concurrency)?;
    Ok(PackListing {
        discovered,
        temp_files_removed,
    })
}

/// Compact's work after its listings (`run_on_repo`), as session
/// `session` over a pack listing its caller took and an index it loaded,
/// in this order:
///
/// 1. mark every live snapshot and sweep the unmarked entries from the
///    index (a dry run removes them from the in-memory index only):
///    [`mark_and_sweep`];
/// 2. analyse, repack and delete packs over the swept index; on a
///    multi-writer repository, unless the sweep head was created, the
///    orphan fence before the first orphan delete ([`compact_packs`]);
/// 3. unless `dry_run`: the index upkeep (a fold at the soft limit, the
///    age-gated garbage collection), then the deletion of pack maps whose
///    packs are all gone.
///
/// Nothing is deleted or repacked without a completed mark of the same run.
/// A dry run writes nothing and leaves the handle's index as it was loaded.
fn compact_repo_listed(
    repo: &mut RepoWriter<'_>,
    session: &str,
    listing: PackListing,
    opts: CompactOpts,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let swept = mark_and_sweep(repo, session, opts.dry_run, cancel)?;
    let mut stats = compact_after_mark(repo, session, listing, opts, swept.head_created, cancel)?;
    stats.snapshots_marked = swept.snapshots;
    stats.chunks_unreferenced = swept.entries_removed;
    stats.bytes_unreferenced = swept.bytes_removed;
    stats.chunks_unreferenced_young = swept.kept_young;
    stats.bytes_unreferenced_young = swept.kept_young_bytes;
    stats.sweep_skipped = swept.skipped;
    Ok(stats)
}

/// The session ID the test seams pass: never registered; compact uses it
/// only to exclude itself from sessions #2 and to seed its retry jitter.
#[cfg(test)]
pub(crate) const UNREGISTERED_TEST_SESSION: &str = "test-unregistered-compact";

/// Tests: [`run_on_repo`]'s mark, sweep and pack work on a writer the caller
/// set up (index loaded, store time and live sessions as the test wants),
/// as session `session`; lists the packs itself (head, then packs).
#[cfg(test)]
pub(crate) fn compact_in_session(
    repo: &mut RepoWriter<'_>,
    session: &str,
    threshold: f64,
    max_repack_size: Option<u64>,
    dry_run: bool,
    concurrency: usize,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let listing = take_pack_listing(repo, dry_run, concurrency)?;
    let opts = CompactOpts {
        threshold,
        max_repack_size,
        dry_run,
        concurrency,
    };
    compact_repo_listed(repo, session, listing, opts, cancel)
}

/// Tests: [`compact_in_session`] without the mark (pack analysis and repack
/// over a hand-built index), as `UNREGISTERED_TEST_SESSION`. No mark and no
/// head read of its own (its callers hand-build the index), so no orphan
/// fence either: its tests' subject is the repack, and the fence is tested
/// through `run_on_repo`.
#[cfg(test)]
pub(crate) fn compact_repo_without_mark(
    repo: &mut RepoWriter<'_>,
    threshold: f64,
    max_repack_size: Option<u64>,
    dry_run: bool,
    concurrency: usize,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let listing = take_pack_listing(repo, dry_run, concurrency)?;
    let opts = CompactOpts {
        threshold,
        max_repack_size,
        dry_run,
        concurrency,
    };
    compact_after_mark(repo, UNREGISTERED_TEST_SESSION, listing, opts, true, cancel)
}

/// Everything [`compact_repo_listed`] does after the mark-and-sweep, as
/// session `session`. `orphans_fenced`: a head this run created since its
/// head read (the sweep head) already fences pending head creates;
/// otherwise the run creates its orphan fence before it deletes an orphan
/// ([`compact_packs`]).
fn compact_after_mark(
    repo: &mut RepoWriter<'_>,
    session: &str,
    listing: PackListing,
    opts: CompactOpts,
    orphans_fenced: bool,
    cancel: &CancelToken,
) -> Result<CompactStats> {
    let CompactOpts {
        dry_run,
        concurrency,
        ..
    } = opts;
    let run = compact_packs(repo, session, listing, opts, orphans_fenced, cancel);
    if dry_run {
        repo.discard_index_edits();
    }
    let PackRun {
        mut stats,
        listed,
        deleted,
        written,
    } = run?;
    if !dry_run && !written.is_empty() {
        // Outputs no entry names: a rebase dropped every relocation into
        // them (another compact moved those chunks first).
        let named: HashSet<PackId> = repo.chunk_index().iter().map(|(_, e)| e.pack_id).collect();
        stats.packs_abandoned = written.iter().filter(|p| !named.contains(p)).count() as u64;
        if stats.packs_abandoned > 0 {
            info!(
                abandoned = stats.packs_abandoned,
                "compact: repack outputs abandoned (another compact repacked their chunks \
                 first); a compact deletes them once they are 12 h old"
            );
        }
    }
    if !dry_run {
        repo.maintain_segmented_index()?;
        let alive =
            |p: &PackId| (listed.contains(p) && !deleted.contains(p)) || written.contains(p);
        repo.check_fence()?;
        match crate::repo::pack_map::delete_dead_pack_maps(
            repo.storage().as_ref(),
            repo.crypto().as_ref(),
            concurrency,
            &alive,
            cancel,
        ) {
            Ok(n) => debug!("deleted {n} pack maps"),
            Err(e) => warn!("compact: pack maps were not cleaned up: {e}"),
        }
    }
    Ok(stats)
}
