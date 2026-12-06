//! The end of Phase 2: [`CommitInProgress`] (the commit machine, then the
//! post-commit work or the abort), and [`RunReport`], what a run reports.

use std::sync::Arc;

use tracing::{info, warn};

use super::instrument::BackupInstrumentation;
use super::protect::BackupSession;
use super::{BackupOutcome, BackupProgressEvent, DatalessTally, emit_progress};
use crate::repo::control::{CancelToken, CommitEvent, EventSink};
use crate::repo::file_cache::FileCache;
#[cfg(test)]
use crate::repo::machine::{Machine, StepKind};
use crate::repo::machine::{StepCx, drive_blocking};
use crate::repo::sessions;
use crate::repo::{BackupCommit, Committed, Fence, Repo};
use crate::snapshot::SnapshotStats;
use vykar_common::display::{format_bytes, format_count};
use vykar_types::error::Result;

/// What the end of a run reports, carried from Phase 1 through the commit.
pub(super) struct RunReport {
    pub(super) new_file_cache: FileCache,
    pub(super) stats: SnapshotStats,
    pub(super) instrumentation: BackupInstrumentation,
    pub(super) dataless: DatalessTally,
    pub(super) snapshot_name: String,
}

/// Phase 2 in progress: the marker flagged and the commit machine.
/// Production drives it with [`Self::drive`], the simulator one
/// step at a time with [`Self::step`]; either way [`Self::finish`] ends it.
/// Dropped without `finish` (a crashed client in the simulator), the
/// session deregisters.
pub(crate) struct CommitInProgress {
    pub(super) session: BackupSession,
    pub(super) repo: Repo,
    /// The exclusion the commit's steps run under: `Fence::backup_commit`.
    pub(super) fence: Fence,
    pub(super) machine: BackupCommit,
    pub(super) report: RunReport,
}

impl CommitInProgress {
    /// The steps the commit machine can run next; empty once it ended.
    #[cfg(test)]
    pub(crate) fn enabled(&self) -> Vec<StepKind> {
        self.machine.enabled()
    }

    /// Run enabled step `pick` of the commit machine (the simulator).
    #[cfg(test)]
    pub(crate) fn step(&mut self, pick: usize, events: &dyn EventSink<CommitEvent>) -> Result<()> {
        self.machine.step(
            &mut StepCx {
                repo: &mut self.repo,
                fence: &self.fence,
                events,
            },
            pick,
        )
    }

    /// Tests: the fence the commit's steps run under.
    #[cfg(test)]
    pub(crate) fn fence(&self) -> &Fence {
        &self.fence
    }

    /// Tests: whether the commit re-checks its reused chunks on every
    /// attempt (the suspend rule restarted its record).
    #[cfg(test)]
    pub(crate) fn rechecks_reuse_always(&self) -> bool {
        self.machine.rechecks_reuse_always()
    }

    /// The machine's output once it finished without error.
    #[cfg(test)]
    pub(crate) fn take_output(&mut self) -> Option<Committed> {
        self.machine.take_output()
    }

    /// Production: run the commit machine to the end.
    pub(crate) fn drive(&mut self, events: &dyn EventSink<CommitEvent>) -> Result<Committed> {
        drive_blocking(
            &mut self.machine,
            &mut StepCx {
                repo: &mut self.repo,
                fence: &self.fence,
                events,
            },
        )
    }

    /// End Phase 2 once the machine ended with `result`: the post-commit
    /// work and deregistration on success; on failure, deregistration, then
    /// `flush_on_abort`.
    /// `cancel` only shortens the post-commit wait for the local
    /// file-cache lock.
    pub(crate) fn finish(
        self,
        result: Result<Committed>,
        progress: Option<&dyn EventSink<BackupProgressEvent>>,
        cancel: &CancelToken,
    ) -> Result<BackupOutcome> {
        let Self {
            mut session,
            mut repo,
            fence: _,
            machine,
            mut report,
        } = self;
        // Handed to the post-commit work on success, flushed on failure.
        let mut write = Some(machine.into_write_session());

        // Once the snapshot is committed, deregister the session and delete
        // its journal on a helper thread while the commit finishes its local
        // post-commit work (the file cache save), instead of after it.
        // Deregistration, which ends the `committing` flag, may run this
        // early: it follows the snapshot PUT, which is all the marker handshake, the
        // single-writer check and a compact's mark need. The guard's Drop
        // stops the heartbeat thread and joins it before the markers are
        // deleted, so no concurrent refresh call can race with this delete.
        let repo_storage = Arc::clone(repo.storage());
        let mut cleanup: Option<std::thread::JoinHandle<()>> = None;
        // Set by the helper once the guard is dropped: a panic after it
        // came from the journal's delete, which is not retried below.
        let guard_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = result.map(|committed| {
            let events = |e: CommitEvent| emit_progress(progress, e.into());
            let write = write.take().expect("the session is taken once");
            repo.finish_backup_commit(
                committed,
                write,
                &mut report.new_file_cache,
                &events,
                cancel,
                || {
                    let guard = session.guard.take();
                    let storage = Arc::clone(&repo_storage);
                    let session_id = session.id.clone();
                    let dropped = Arc::clone(&guard_dropped);
                    let spawned = std::thread::Builder::new()
                        .name("session-cleanup".into())
                        .spawn(move || {
                            drop(guard);
                            dropped.store(true, std::sync::atomic::Ordering::Release);
                            // All entries are in the persisted index now. Best-effort —
                            // a stale journal is harmless.
                            crate::repo::session_journal::clear_pending_index(
                                storage.as_ref(),
                                &session_id,
                            );
                        });
                    match spawned {
                        Ok(handle) => cleanup = Some(handle),
                        Err(e) => warn!("failed to spawn session cleanup thread: {e}"),
                    }
                },
            );
        });
        let mut journal_cleared = false;
        if let Some(handle) = cleanup.take() {
            match handle.join() {
                Ok(()) => journal_cleared = true,
                // The snapshot is committed, so the backup still succeeds.
                // The marker is not deleted again here: a guard that failed
                // to join its heartbeat cannot tell that it stopped, and a
                // marker deleted before its last refresh comes back. It is
                // left as a crashed run leaves it, to go stale. A panic
                // before the journal step leaves the journal to be cleared
                // below; one in it (the guard was dropped) is not retried,
                // since a stale journal is harmless and the same delete
                // could panic again here, on the backup's own thread.
                Err(panic) => {
                    journal_cleared = guard_dropped.load(std::sync::atomic::Ordering::Acquire);
                    warn!(
                        session_id = %session.id,
                        "session cleanup failed after the commit ({}): this session's marker may \
                         stay until it is stale ({} min); until then other backups to a \
                         single-writer repository wait at their commit, and compact, \
                         check --repair and upgrade may refuse to run or keep its packs",
                        panic_message(panic.as_ref()),
                        sessions::SESSION_STALE_SECS / 60,
                    );
                }
            }
        }
        // Not reached by the helper (failed commit, or no thread): the same
        // cleanup, inline.
        session.end();

        // The store time, live sessions and segment ages.
        repo.clear_session_state();

        if let Err(e) = result {
            // flush_on_abort writes the remote sessions/<id>.index so the next
            // run's recover_pending_index() can discover our packs. A failed
            // commit has deregistered the session first; `session` drops after this flush.
            if let Some(write) = write.take() {
                write.flush_on_abort(&repo);
            }
            return Err(e);
        }
        if !journal_cleared {
            crate::repo::session_journal::clear_pending_index(repo.storage().as_ref(), &session.id);
        }

        let RunReport {
            stats,
            instrumentation,
            dataless,
            snapshot_name,
            ..
        } = report;
        if stats.errors > 0 {
            info!(
                "Snapshot '{}' created: {} files, {} errors, {} original, {} compressed, {} deduplicated",
                snapshot_name,
                format_count(stats.nfiles),
                format_count(stats.errors),
                format_bytes(stats.original_size),
                format_bytes(stats.compressed_size),
                format_bytes(stats.deduplicated_size)
            );
        } else {
            info!(
                "Snapshot '{}' created: {} files, {} original, {} compressed, {} deduplicated",
                snapshot_name,
                format_count(stats.nfiles),
                format_bytes(stats.original_size),
                format_bytes(stats.compressed_size),
                format_bytes(stats.deduplicated_size)
            );
        }

        // `is_partial` intentionally ignores the dataless tally: skipped cloud-only
        // content is reported, not treated as a failure (see `BackupOutcome`).
        let is_partial = stats.errors > 0;
        Ok(BackupOutcome {
            stats,
            is_partial,
            dataless_files_skipped: dataless.files,
            dataless_dirs_skipped: dataless.dirs,
            instrumentation,
        })
    }
}

/// A panic payload's message (`panic!` with a literal or a format string).
pub(super) fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a panic without a message")
}
