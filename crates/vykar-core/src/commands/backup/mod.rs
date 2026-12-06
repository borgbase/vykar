mod chunk_process;
pub(crate) mod command_dump;
mod commit;
mod drift;
mod finish;
mod instrument;
mod phase1;
mod progress;
mod protect;
#[cfg(test)]
pub(crate) use finish::CommitInProgress;
pub(crate) use protect::PendingCommit;
#[cfg(test)]
pub(crate) use protect::Protection;
pub(crate) mod pipeline;
mod source;
mod walk;

pub(crate) mod read_source;

pub(crate) use chunk_process::WorkerChunk;

use std::sync::Arc;

use tracing::{debug, warn};

use crate::compress::Compression;
use crate::config::{CommandDump, VykarConfig};

use crate::limits;
use crate::platform::fs;
use crate::repo::control::{CancelToken, CommitEvent, EventSink};
use crate::repo::sessions;
use crate::repo::{HostEnv, Repo, WriteSessionOptions};
use crate::snapshot::SnapshotStats;
use crate::snapshot::item::Item;
use crate::storage;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

pub(crate) use crate::snapshot::listing_writer::ListingWriter;
pub use progress::{BackupProgressEvent, FileStatus};
pub(crate) use progress::{
    emit_dataless_summary, emit_progress, emit_stats_progress, emit_warning,
};

pub(crate) use crate::platform::fs::normalize_rel_path;

/// Run-local tally of cloud-only (macOS `FileProvider`) content that could not
/// be captured, accumulated across all sources of one backup run.
///
/// Deliberately **not** part of `SnapshotStats` — see the note on that type for
/// why these counters cannot live in the snapshot wire format.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DatalessTally {
    /// Dataless placeholder files skipped with no prior backup to carry forward.
    pub files: u64,
    /// Dataless directories whose listing failed — each one omits a subtree.
    pub dirs: u64,
}

/// Result of a backup run, containing stats and partial-success flag.
#[derive(Debug, Clone)]
pub struct BackupOutcome {
    pub stats: SnapshotStats,
    /// `true` when one or more files were skipped due to soft errors.
    pub is_partial: bool,
    /// Cloud-only files omitted from the snapshot because neither the local
    /// file cache nor the parent snapshot could supply their content. Run-local
    /// (never persisted) and deliberately **not** folded into `is_partial`:
    /// a machine with iCloud Drive would then report every nightly run as
    /// failed forever.
    pub dataless_files_skipped: u64,
    /// Cloud-only directories whose listing could not be materialized. Each one
    /// means an entire subtree is missing from the snapshot. Same reporting
    /// rules as `dataless_files_skipped`.
    pub dataless_dirs_skipped: u64,
    /// Diagnostic counters and timings (also logged at debug on `vykar::stats`).
    #[cfg_attr(
        not(test),
        allow(dead_code, reason = "read by tests; logged by the run")
    )]
    pub(crate) instrumentation: instrument::BackupInstrumentation,
}

/// Render a soft per-file error for a `skipping file '<path>': <reason>`
/// warning. Drift errors embed the offending path in their `Display`, which
/// would repeat the path the warning template already names — render those
/// without it.
pub(crate) fn skip_reason(e: &VykarError) -> String {
    match e {
        VykarError::FileChangedDuringRead { dataless, .. } => {
            let suffix = if *dataless {
                " (cloud-only file, hydration in progress)"
            } else {
                ""
            };
            format!("file changed during read{suffix}")
        }
        other => other.to_string(),
    }
}

/// Replace an item's walk-time metadata with the pre-read `fstat`.
///
/// Every path that commits file content does this before persisting the
/// `Item`: the descriptor-based stat is the one the drift checks validated,
/// so it — not the walk's path-based stat — is what the stored chunks
/// correspond to.
pub(crate) fn stamp_item_metadata(item: &mut Item, meta: &fs::MetadataSummary) {
    item.mode = meta.mode;
    item.uid = meta.uid;
    item.gid = meta.gid;
    item.size = meta.size;
    item.mtime = meta.mtime_ns;
    item.ctime = Some(meta.ctime_ns);
}

/// Run `vykar backup` for one or more source directories.
pub struct BackupRequest<'a> {
    pub snapshot_name: &'a str,
    pub passphrase: Option<&'a str>,
    pub source_paths: &'a [String],
    pub source_label: &'a str,
    pub exclude_patterns: &'a [String],
    pub exclude_if_present: &'a [String],
    pub one_file_system: bool,
    pub git_ignore: bool,
    pub xattrs_enabled: bool,
    pub compression: Compression,
    pub command_dumps: &'a [CommandDump],
    /// When true, emit `FileProcessed` events for per-file verbose output.
    pub verbose: bool,
}

pub fn run(config: &VykarConfig, req: BackupRequest<'_>) -> Result<BackupOutcome> {
    run_with_progress(config, req, None, &CancelToken::new())
}

pub fn run_with_progress(
    config: &VykarConfig,
    req: BackupRequest<'_>,
    events: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
) -> Result<BackupOutcome> {
    run_impl(config, req, events, cancel, None, HostEnv::system())
}

/// Wraps the storage backend before the backup uses it (tests only).
pub(crate) type BackendWrapper<'a> =
    &'a dyn Fn(Box<dyn vykar_storage::StorageBackend>) -> Box<dyn vykar_storage::StorageBackend>;

/// Where a backup failed, decided at the call site because error variants
/// don't identify scope (a corrupt key is `Other`, bad stored chunker params
/// are `Config` like a missing source).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureScope {
    /// Before any repository I/O: the source itself is unusable.
    Source,
    /// Repository open, upload or commit (including interrupts).
    Repository,
}

/// [`run_with_progress`] with an optional backend wrapper, so tests can
/// observe or fault-inject storage traffic.
pub(crate) fn run_impl(
    config: &VykarConfig,
    req: BackupRequest<'_>,
    events: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    wrap_backend: Option<BackendWrapper<'_>>,
    host_env: HostEnv,
) -> Result<BackupOutcome> {
    run_scoped(config, req, events, cancel, wrap_backend, host_env, None).map_err(|(_, e)| e)
}

/// [`run_impl`] that also reports whether a failure was source-local.
/// `key_memo` carries keys unwrapped by earlier sources of the same run.
pub(crate) fn run_scoped(
    config: &VykarConfig,
    req: BackupRequest<'_>,
    events: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    wrap_backend: Option<BackendWrapper<'_>>,
    host_env: HostEnv,
    key_memo: Option<&crate::repo::KeyMemo>,
) -> std::result::Result<BackupOutcome, (FailureScope, VykarError)> {
    let pending = upload_with_key_memo(
        config,
        &req,
        events,
        cancel,
        wrap_backend,
        host_env,
        key_memo,
    )?;

    // ── Phase 2: Commit (the marker handshake, and the single-writer
    // check on a single-writer repository) ──────────────────────────────
    let mut pending = pending;
    if let Err(e) = pending.protect_commit(events, cancel) {
        pending.abandon();
        return Err((FailureScope::Repository, e));
    }
    let mut commit = pending.begin_commit();
    let result = {
        let commit_events = |e: CommitEvent| emit_progress(events, e.into());
        commit.drive(&commit_events)
    };
    commit
        .finish(result, events, cancel)
        .map_err(|e| (FailureScope::Repository, e))
}

/// [`upload_with_key_memo`] without a memo: every open derives the key.
/// The simulator and the tests drive a backup's two halves through this.
#[cfg(test)]
pub(crate) fn upload(
    config: &VykarConfig,
    req: &BackupRequest<'_>,
    events: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    wrap_backend: Option<BackendWrapper<'_>>,
    host_env: HostEnv,
) -> std::result::Result<PendingCommit, (FailureScope, VykarError)> {
    upload_with_key_memo(config, req, events, cancel, wrap_backend, host_env, None)
}

/// A backup's first half: `prepare` (failures are `FailureScope::Source`),
/// then session registration, open and Phase 1 (`Repo`). On a Phase 1
/// failure the packs are flushed (`flush_on_abort`) and the session
/// deregistered. The commit is [`PendingCommit`]'s.
///
/// The open reuses keys that `key_memo` holds from earlier sources of the
/// same run.
fn upload_with_key_memo(
    config: &VykarConfig,
    req: &BackupRequest<'_>,
    events: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    wrap_backend: Option<BackendWrapper<'_>>,
    host_env: HostEnv,
    key_memo: Option<&crate::repo::KeyMemo>,
) -> std::result::Result<PendingCommit, (FailureScope, VykarError)> {
    let prepared = prepare(config, req).map_err(|e| (FailureScope::Source, e))?;
    upload_prepared(
        config,
        req,
        &prepared,
        events,
        cancel,
        wrap_backend,
        host_env,
        key_memo,
    )
    .map_err(|e| (FailureScope::Repository, e))
}

/// Source-local setup that touches no repository state.
struct Prepared<'a> {
    xattrs_enabled: bool,
    exclude_patterns: std::borrow::Cow<'a, [String]>,
    resolved_sources: Vec<source::ResolvedSource>,
}

fn prepare<'a>(config: &VykarConfig, req: &BackupRequest<'a>) -> Result<Prepared<'a>> {
    let source_paths = req.source_paths;
    let command_dumps = req.command_dumps;
    let xattrs_enabled = if req.xattrs_enabled && !fs::xattrs_supported() {
        warn!("xattrs requested but not supported on this platform; continuing without xattrs");
        false
    } else {
        req.xattrs_enabled
    };

    if source_paths.is_empty() && command_dumps.is_empty() {
        return Err(VykarError::Other(
            "no source paths or command dumps specified".into(),
        ));
    }
    if req.one_file_system && !fs::device_ids_supported() {
        warn!("one_file_system filtering has limited support on this platform");
    }

    // When command dumps are active, exclude the vykar-dumps/ directory from
    // the filesystem walk to prevent duplicate paths in the snapshot. diff
    // relies on this exclusion: `commands::diff::roots_nested` treats the
    // segment of a single-directory source (root "") next to the dumps
    // segment as not nested. Keep the two in step.
    let exclude_patterns = if command_dumps.is_empty() {
        std::borrow::Cow::Borrowed(req.exclude_patterns)
    } else {
        let mut v = req.exclude_patterns.to_vec();
        v.push("/vykar-dumps".to_string());
        warn!("excluding vykar-dumps/ from filesystem walk (reserved for command dump output)");
        std::borrow::Cow::Owned(v)
    };

    let multi_path = source_paths.len() > 1;

    // Resolve every configured source up-front: stat, canonicalize, derive
    // snapshot prefix + emission policy, and reject equal-prefix or nested-
    // canonical-root collisions. This runs BEFORE opening the repo so any
    // source-validation failure short-circuits with no session registered.
    let resolved_sources = source::ResolvedSource::resolve_all(source_paths, multi_path)?;

    if let Err(e) = limits::apply_process_nice(config.limits.nice) {
        warn!("could not apply limits.nice={}: {e}", config.limits.nice);
    }

    Ok(Prepared {
        xattrs_enabled,
        exclude_patterns,
        resolved_sources,
    })
}

#[allow(clippy::too_many_arguments)]
fn upload_prepared(
    config: &VykarConfig,
    req: &BackupRequest<'_>,
    prepared: &Prepared<'_>,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    wrap_backend: Option<BackendWrapper<'_>>,
    host_env: HostEnv,
    key_memo: Option<&crate::repo::KeyMemo>,
) -> Result<PendingCommit> {
    let snapshot_name = req.snapshot_name;
    let passphrase = req.passphrase;
    let source_paths = req.source_paths;

    // The backend observes `cancel` in its retry waits. Phase 2 (past the
    // commit point) does not poll it, so after a cancel its requests get one
    // attempt each and no retries, and on SFTP a read in flight is abandoned;
    // it is crash-safe by design.
    let backend = storage::backend_from_config(
        &config
            .repository
            .storage_config(config.limits.connections)
            .with_cancel(cancel.clone()),
    )?;
    let backend = limits::wrap_storage_backend(backend, &config.limits);
    let backend = match wrap_backend {
        Some(wrap) => wrap(backend),
        None => backend,
    };
    let backend: Arc<dyn StorageBackend> = Arc::from(backend);
    let profile = backend.profile();
    let num_workers = config.limits.effective_backup_threads(profile.local);

    // Generate a unique session ID for this backup.
    let session_id = format!("{:032x}", rand::random::<u128>());
    let session_opts = WriteSessionOptions::for_backup(session_id.clone(), profile);

    // ── Phase 1: Register session and upload ────────────────────────────
    //
    // Ends with all packs durable in storage (and recorded in the session's
    // pending_index journal), so Phase 2 has no uploads left to wait for.

    // Register the session marker; the registration lists `sessions/` for a
    // live exclusive session.
    let registration = sessions::register_session(backend.as_ref(), &session_id, &host_env)?;
    debug!(session_id, "backup session registered");

    // Open repo after session registration (minimizes T0→commit window).
    // If open fails, deregister through the same backend so the session
    // doesn't block maintenance until the marker ages out (45 min).
    //
    // When there are no filesystem source paths (command-dump-only backup),
    // skip loading the file cache — it's never consulted for command dumps
    // and can be large (~736K entries).
    let open_req = super::util::open_request(config);
    let cache_dir = open_req.cache_dir.clone();
    let opts = if source_paths.is_empty() {
        crate::repo::OpenOptions::new()
            .with_index()
            .host_env(host_env.clone())
    } else {
        crate::repo::OpenOptions::new()
            .with_index()
            .with_file_cache()
            .host_env(host_env.clone())
    };
    let opts = super::util::with_identity_context(opts, &open_req);
    let opts = match key_memo {
        Some(memo) => opts.key_memo(memo.clone()),
        None => opts,
    };
    let open_result = Repo::open_shared(Arc::clone(&backend), passphrase, cache_dir, opts);
    let mut repo = match open_result {
        Ok(mut r) => {
            if let Err(e) = super::util::verify_repo_identity(&open_req, &r) {
                sessions::deregister_session(backend.as_ref(), &session_id, &host_env);
                return Err(e);
            }
            // The mode is decided before any upload: a multi-writer
            // repository whose storage this client cannot use refuses with
            // nothing but its marker written (and removed).
            if let Err(e) = r.commit_mode() {
                sessions::deregister_session(backend.as_ref(), &session_id, &host_env);
                return Err(e);
            }
            r
        }
        Err(e) => {
            let e = super::util::enrich_repo_not_found(e, &open_req.url);
            sessions::deregister_session(backend.as_ref(), &session_id, &host_env);
            return Err(e);
        }
    };
    drop(backend);

    // Adopt the session into a guard so the heartbeat thread is independent
    // of the upload pipeline. `BackupSession` owns the guard, and every
    // deregistration is the guard's Drop (stop-thread → join-thread →
    // deregister). Error returns rely on `session` dropping at the return,
    // after `flush_on_abort`; Phase 2 ends it explicitly after a failed
    // commit, or hands it to the cleanup thread at the commit point.
    // `session` is declared after `repo` so it drops before `repo`; those
    // error returns depend on that order, and so does `PendingCommit`'s
    // field order.
    let session =
        protect::BackupSession::adopt(repo.storage(), registration, repo.host_env().clone())?;

    // The write session, with the backup's options (no I/O). Every error
    // return below consumes it with `flush_on_abort` first.
    let mut ws = repo.begin_write_session(&session_opts);

    // Run-local tally of unreachable cloud-only content. Declared here because
    // Phase 1 below borrows it while `BackupOutcome` is built after the
    // commit. Never persisted into the snapshot (see `SnapshotStats`).
    let mut dataless = DatalessTally::default();

    // Write session, command dumps, walk and uploads.
    let phase1_result = phase1::phase1_upload(
        &mut repo,
        &mut ws,
        config,
        req,
        prepared,
        num_workers,
        progress,
        cancel,
        &mut dataless,
        session.marker(),
    );

    // On Phase 1 error: flush packs, then deregister (`session` drops at the return).
    let phase1::Phase1Output {
        snapshot_entry,
        snapshot_packed,
        new_file_cache,
        stats,
        instrumentation,
    } = match phase1_result {
        Ok(result) => result,
        Err(e) => {
            ws.flush_on_abort(&repo);
            // Do NOT save file cache on abort — the on-disk cache from the last
            // successful run is still valid. Saving here would persist the
            // depleted (invalidated) cache and destroy future cache hits.
            return Err(e);
        }
    };

    Ok(PendingCommit {
        session,
        repo,
        write: ws,
        snapshot_entry,
        snapshot_packed,
        report: finish::RunReport {
            new_file_cache,
            stats,
            instrumentation,
            dataless,
            snapshot_name: snapshot_name.to_string(),
        },
        mode: None,
        marked: false,
        restarted: false,
        mode_changes: 0,
    })
}
