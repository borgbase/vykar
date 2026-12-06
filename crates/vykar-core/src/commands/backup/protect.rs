//! Phase 2's protection of the commit: the session both phases share
//! ([`BackupSession`]) and [`PendingCommit`], which runs the marker
//! handshake, and on a single-writer repository the single-writer check,
//! before [`PendingCommit::begin_commit`] hands over to the commit machine.

use std::sync::Arc;

use tracing::{debug, info};

use super::finish::{CommitInProgress, RunReport};
use super::{BackupProgressEvent, emit_progress};
use crate::repo::ages::HEAD_LANDING_ALLOWANCE;
use crate::repo::control::{CancelToken, EventSink};
use crate::repo::manifest::SnapshotEntry;
use crate::repo::sessions;
use crate::repo::{BackupCommit, Fence, HostEnv, Repo, WriteSession, WriterMode};
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

/// The backup's registered session. Owns the heartbeat guard until the
/// commit point hands it to the cleanup thread; dropping this struct (or
/// `end()`) runs the guard's Drop: stop-thread → join-thread → deregister.
pub(super) struct BackupSession {
    pub(super) id: String,
    pub(super) guard: Option<sessions::SessionGuard>,
}

impl BackupSession {
    /// Adopt the already-registered session into a heartbeat guard. On
    /// failure the marker is deregistered before the error is returned.
    pub(super) fn adopt(
        storage: &Arc<dyn StorageBackend>,
        registration: sessions::Registration,
        env: HostEnv,
    ) -> Result<Self> {
        let id = registration.session_id().to_string();
        match sessions::SessionGuard::adopt(Arc::clone(storage), registration, env.clone()) {
            Ok(g) => Ok(Self { id, guard: Some(g) }),
            Err(e) => {
                sessions::deregister_session(storage.as_ref(), &id, &env);
                Err(e)
            }
        }
    }

    /// The session's marker record; `None` once the guard was handed off.
    pub(super) fn marker(&self) -> Option<Arc<sessions::SessionMarker>> {
        self.guard.as_ref().map(sessions::SessionGuard::marker)
    }

    /// Deregister now. A no-op once the guard was handed off or ended.
    pub(super) fn end(&mut self) {
        drop(self.guard.take());
    }
}

/// A backup between its phases: session registered, packs uploaded,
/// snapshot packed. `session` is the first field so it drops
/// (and deregisters) before `repo` and `write` (whose journal joins its
/// background write on drop), as the locals of the upload did. One protocol
/// protects its commit in both modes ([`Self::protect_commit`]): the
/// commit mark and the pre-head listing of `sessions/`, and on a single-writer
/// repository the single-writer check around the mark.
pub(crate) struct PendingCommit {
    pub(super) session: BackupSession,
    pub(super) repo: Repo,
    pub(super) write: WriteSession,
    pub(super) snapshot_entry: SnapshotEntry,
    pub(super) snapshot_packed: Vec<u8>,
    pub(super) report: RunReport,
    /// The mode the protection runs in ([`Self::decide_mode`]; the suspend
    /// rule may change it).
    pub(super) mode: Option<WriterMode>,
    /// The marker's current key carries `committing`.
    pub(super) marked: bool,
    /// The suspend rule restarted the marker record at the mark: every
    /// attempt of the commit re-checks its reused chunks.
    pub(super) restarted: bool,
    /// How often the suspend rule changed the mode in this protection.
    pub(super) mode_changes: u8,
}

/// What [`PendingCommit::suspend_rule`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protection {
    /// The commit may begin.
    Proceed,
    /// The re-read named the other mode: the protection runs again from its
    /// start in it (the marker is unmarked).
    Restart,
}

impl PendingCommit {
    #[cfg(test)]
    pub(crate) fn repo_mut(&mut self) -> &mut Repo {
        &mut self.repo
    }

    /// The handle's mode ([`Repo::commit_mode`]), decided right after open
    /// (`backup::upload_with_key_memo`); here it hits the cache.
    pub(crate) fn decide_mode(&mut self) -> Result<WriterMode> {
        let mode = self.repo.commit_mode()?;
        self.mode = Some(mode);
        Ok(mode)
    }

    /// The simulator's driver: the mode the protection runs in.
    #[cfg(test)]
    pub(crate) fn protection_mode(&self) -> Option<WriterMode> {
        self.mode
    }

    /// The simulator's driver: whether the marker's current key carries
    /// `committing`.
    #[cfg(test)]
    pub(crate) fn is_marked(&self) -> bool {
        self.marked
    }

    fn mode(&self) -> Result<WriterMode> {
        self.mode.ok_or_else(|| {
            VykarError::Other("BUG: a commit protection before its mode was decided".into())
        })
    }

    /// Production: the whole protection of the commit, with one deadline
    /// (`COMMIT_MAX_WAIT` from its start), reporting "waiting for
    /// another writer" once contended. Each attempt:
    /// - single-writer: unless marked, the listing before the mark
    ///   ([`Self::list_before_mark`]) and the mark; the listing after it
    ///   ([`Self::list_after_mark`], which unmarks on contention); the
    ///   pre-head listing of `sessions/` ([`Self::list_before_head`]; a live
    ///   exclusive session keeps the mark and waits); the suspend rule
    ///   ([`Self::suspend_rule`]);
    /// - multi-writer: unless marked, the mark; the pre-head listing; the
    ///   suspend rule.
    ///
    /// A `Restart` of the suspend rule runs the attempt again at once in the
    /// new mode. `cancel` is checked before every attempt and during the
    /// waits (`Interrupted`).
    pub(crate) fn protect_commit(
        &mut self,
        progress: Option<&dyn EventSink<BackupProgressEvent>>,
        cancel: &CancelToken,
    ) -> Result<()> {
        if self.mode.is_none() {
            self.decide_mode()?;
        }
        let env = self.repo.host_env().clone();
        sessions::wait_while_contended(
            &env,
            sessions::COMMIT_MAX_WAIT,
            500,
            cancel,
            |_| {
                emit_progress(
                    progress,
                    BackupProgressEvent::CommitStage {
                        stage: "waiting for another writer",
                    },
                );
            },
            || self.attempt(),
        )
    }

    /// One attempt of [`Self::protect_commit`].
    fn attempt(&mut self) -> Result<()> {
        loop {
            match self.mode()? {
                WriterMode::Single => {
                    if !self.marked {
                        self.list_before_mark()?;
                        self.mark_committing()?;
                    }
                    self.list_after_mark()?;
                }
                WriterMode::Multi => {
                    if !self.marked {
                        self.mark_committing()?;
                    }
                }
            }
            self.list_before_head()?;
            match self.suspend_rule()? {
                Protection::Proceed => return Ok(()),
                Protection::Restart => {}
            }
        }
    }

    /// Single-writer, before the mark (unflagged): `Err(Locked(holder))`
    /// while another live session may write heads (a compact, a committing
    /// backup), so that two backups do not both mark and back off.
    pub(crate) fn list_before_mark(&mut self) -> Result<()> {
        match sessions::single_writer_listing(
            self.repo.storage().as_ref(),
            self.repo.host_env(),
            &self.session.id,
        )? {
            None => Ok(()),
            Some(writer) => Err(VykarError::Locked(writer.into_holder())),
        }
    }

    /// Write a marker key with `committing` (the first half of the marker
    /// handshake, both modes). A failed PUT fails the commit.
    pub(crate) fn mark_committing(&mut self) -> Result<()> {
        let marker = self.marker()?;
        let key = marker.mark(
            self.repo.storage().as_ref(),
            self.repo.host_env().clock.as_ref(),
            sessions::MarkerFlags {
                committing: true,
                writes_heads: false,
            },
        )?;
        self.marked = true;
        debug!(key, "session marked committing");
        Ok(())
    }

    /// Single-writer, after the mark: another live head writer → write a key
    /// without flags and `Err(Locked(holder))` (the protection waits
    /// unflagged and marks again); none → `Ok`. A failed unmark PUT fails
    /// the commit.
    pub(crate) fn list_after_mark(&mut self) -> Result<()> {
        let Some(writer) = sessions::single_writer_listing(
            self.repo.storage().as_ref(),
            self.repo.host_env(),
            &self.session.id,
        )?
        else {
            return Ok(());
        };
        self.unmark()?;
        Err(VykarError::Locked(writer.into_holder()))
    }

    /// Write a marker key without flags.
    fn unmark(&mut self) -> Result<()> {
        let marker = self.marker()?;
        let key = marker.mark(
            self.repo.storage().as_ref(),
            self.repo.host_env().clock.as_ref(),
            sessions::MarkerFlags::default(),
        )?;
        self.marked = false;
        debug!(key, "session unmarked");
        Ok(())
    }

    /// The pre-head listing of `sessions/` after the mark
    /// ([`sessions::exclusive_listing`] with the marker's current key), both
    /// modes: `Ok` records "now" (the key's mtime, for the fold's segment
    /// ages); `Err(Locked)` while an exclusive session is live (the mark
    /// stays, the commit waits).
    pub(crate) fn list_before_head(&mut self) -> Result<()> {
        let (_, key) = self.marker()?.current();
        let now =
            sessions::exclusive_listing(self.repo.storage().as_ref(), self.repo.host_env(), &key)?;
        self.repo.set_store_time(now);
        Ok(())
    }

    /// The suspend rule (architecture.md, "Commit modes"), after a successful
    /// pre-head listing. `Proceed` for a session whose marker record is
    /// [continuous](sessions::MarkerReport::continuous) (no request). A record
    /// that is not (a machine suspended over `MARKER_GAP_LIMIT`, marker
    /// writes failing that long, a slow marker write, a miss) means another
    /// client may have taken the session for ended, so it missed what ran
    /// meanwhile. Then, in order:
    /// 1. read `config` again ([`Repo::reread_writer_mode`]; another
    ///    identity or format refuses). A mode other than the one the
    ///    protection ran in: decide it ([`Repo::commit_mode`]; a
    ///    multi-writer one runs the put-if-absent check), unmark and return
    ///    `Restart` (once; a second change in one protection refuses);
    /// 2. the pack-age term at the mark ([`sessions::head_landing_check`] with
    ///    [`HEAD_LANDING_ALLOWANCE`] on the record as it is:
    ///    `StaleChunksDuringCommit` when the packs may be too old);
    /// 3. restart the record from the mark ([`sessions::SessionMarker::restart_record`]),
    ///    which keeps the term binding at the fences around the head PUT,
    ///    and have every attempt of the commit re-check its reused chunks;
    ///    `Proceed`.
    pub(crate) fn suspend_rule(&mut self) -> Result<Protection> {
        let marker = self.marker()?;
        let clock = Arc::clone(&self.repo.host_env().clock);
        let report = marker.report(clock.as_ref());
        if report.continuous() {
            return Ok(Protection::Proceed);
        }
        info!(
            session_id = %self.session.id,
            ?report,
            "this backup's session marker record has a gap (machine suspended?) or a miss; \
             another client may have taken it for ended: re-reading config and re-checking \
             before the commit"
        );
        let now = self.repo.reread_writer_mode()?;
        if Some(now) != self.mode {
            if self.mode_changes > 0 {
                return Err(VykarError::Other(
                    "the repository's commit mode changed twice during this commit; nothing \
                     was committed, run the backup again"
                        .into(),
                ));
            }
            self.mode_changes += 1;
            self.repo.commit_mode()?;
            self.mode = Some(now);
            self.unmark()?;
            return Ok(Protection::Restart);
        }
        sessions::head_landing_check(
            &self.session.id,
            &report,
            marker.elapsed(clock.as_ref()),
            HEAD_LANDING_ALLOWANCE,
        )?;
        marker.restart_record();
        self.restarted = true;
        Ok(Protection::Proceed)
    }

    fn marker(&self) -> Result<Arc<sessions::SessionMarker>> {
        self.session.marker().ok_or_else(|| {
            VykarError::Other("BUG: a backup commit without a session marker".into())
        })
    }

    /// Join the background journal write Phase 1 leaves running (the
    /// simulator's driver, so that nothing runs between its steps;
    /// production joins it in the commit's flush).
    #[cfg(test)]
    pub(crate) fn join_background_writes(&mut self) {
        self.write.join_journal_write();
    }

    /// Build the commit machine and its fence (the backup's, which passes:
    /// the machine checks its marker itself). No storage access; "now" is
    /// the marked key's mtime, recorded by the probe.
    pub(crate) fn begin_commit(self) -> CommitInProgress {
        let Self {
            session,
            repo,
            write,
            snapshot_entry,
            snapshot_packed,
            report,
            restarted,
            ..
        } = self;
        // The commit's handle is dropped once it ends: nothing reads its
        // index after the head.
        let machine = BackupCommit::new(write, snapshot_entry, snapshot_packed, session.marker())
            .recheck_reuse_always(restarted)
            .unload_index_after(true);
        CommitInProgress {
            session,
            repo,
            fence: Fence::backup_commit(),
            machine,
            report,
        }
    }

    /// The protection gave up (or failed): flush the packs (`flush_on_abort`
    /// writes the journal, so the next run's recovery can find them), then
    /// drop, which deregisters the session.
    pub(crate) fn abandon(self) {
        let Self {
            session,
            repo,
            write,
            ..
        } = self;
        // flush_on_abort writes the remote sessions/<id>.index so the next
        // run's recover_pending_index() can discover our packs.
        write.flush_on_abort(&repo);
        // Deregisters the session.
        drop(session);
    }
}
