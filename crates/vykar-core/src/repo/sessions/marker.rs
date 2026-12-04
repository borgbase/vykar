//! A session's marker record ([`SessionMarker`]): registration's PUT, the
//! generation-rotating refresh, the gap bookkeeping, and the commit and
//! head-landing checks that read it.

use chrono::{DateTime, Utc};
use tracing::{debug, warn};
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::register::Registration;
use super::{MARKER_GAP_LIMIT, SessionEntry, session_marker_key_at};
use crate::repo::ages::{HEAD_LANDING_ALLOWANCE, MARGIN, PACK_AGE_LIMIT};
use crate::repo::host_env::{Clock, HostEnv};

/// The flags a session marker carries (architecture.md, "Maintenance
/// sessions"): every key the session writes after a flag is set carries
/// it, the heartbeat's included.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MarkerFlags {
    pub committing: bool,
    pub writes_heads: bool,
}

/// `d` in whole seconds, rounded up.
fn ceil_secs(d: std::time::Duration) -> u64 {
    d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0))
}

/// When a marker write completed, on every clock a gap is measured with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MarkerStamp {
    mono: std::time::Instant,
    uptime: Option<std::time::Duration>,
    wall: DateTime<Utc>,
}

impl MarkerStamp {
    pub(crate) fn now(clock: &dyn Clock) -> Self {
        Self {
            mono: clock.monotonic(),
            uptime: clock.uptime(),
            wall: clock.now_utc(),
        }
    }

    /// Time from `self` to `later`, suspend included: the uptime difference
    /// (`CLOCK_BOOTTIME`) when both have one, else the larger of the
    /// monotonic difference and the wall-clock difference (clamped at
    /// zero). Never less than the monotonic difference.
    pub(crate) fn until(&self, later: &MarkerStamp) -> std::time::Duration {
        let mono = later.mono.saturating_duration_since(self.mono);
        match (self.uptime, later.uptime) {
            (Some(a), Some(b)) => b.saturating_sub(a).max(mono),
            _ => {
                let wall = (later.wall - self.wall)
                    .to_std()
                    .unwrap_or(std::time::Duration::ZERO);
                wall.max(mono)
            }
        }
    }
}

/// The JSON body of a session marker (pinned in `tests::protocol_v6`).
fn encode_marker(entry: &SessionEntry) -> Result<Vec<u8>> {
    serde_json::to_vec(entry).map_err(|e| VykarError::Other(format!("session serialize: {e}")))
}

/// PUT the registration marker `entry` at `key`. A failed PUT deletes `key`
/// again (best effort) and returns the error: the PUT may have committed
/// although it failed (a lost reply, or a retry wait cut by a cancel), and
/// must not leave the marker behind. Returns when the write completed, on
/// `env.clock`.
pub(super) fn put_marker(
    storage: &dyn StorageBackend,
    key: &str,
    entry: &SessionEntry,
    env: &HostEnv,
) -> Result<MarkerStamp> {
    let data = encode_marker(entry)?;
    if let Err(e) = storage.put(key, &data) {
        let _ = storage.delete(key);
        return Err(e);
    }
    Ok(MarkerStamp::now(env.clock.as_ref()))
}

/// How long one EXISTS of an exclusive session's marker vouches for it
/// (`commands::session_run::exclusive_write_check`): a repair or an upgrade writes
/// thousands of objects, and an EXISTS per write would double their
/// requests.
pub(crate) const EXCLUSIVE_CHECK_REUSE: std::time::Duration = std::time::Duration::from_secs(5);

/// What a session knows about its marker; shared by the heartbeat and the
/// commit, whose writes (the heartbeat's refreshes and rechecks, a
/// commit's [`Self::mark`]) are serialised by `write`.
///
/// The `n`-th refresh attempt PUTs a new key, generation `n`, checks with an
/// EXISTS that the key it replaces is still there, and deletes the key
/// before that one. No key is ever written twice, so a key a reaper deleted
/// cannot come back through this client's requests (a late copy of an
/// earlier PUT, delayed or duplicated by the transport, still can), and a
/// refresh that finds its previous key gone knows the marker was missing. A
/// live session keeps two keys for a whole refresh interval: a LIST that is
/// not atomic can pass the new key's position before its PUT, but then
/// reaches the old key, which still exists. The one assumption left is that a LIST does not miss a key that
/// existed for its whole duration.
///
/// Every key carries its own `elapsed_secs`: the time since the session's
/// start ([`Self::elapsed`] when its body was built), so compact can read a
/// live session's horizon (mtime − elapsed − M) from its newest key alone.
/// Generation 0's body is registration's, with `"elapsed_secs":0`.
pub(crate) struct SessionMarker {
    session_id: String,
    /// Identity and `registered_at` of every key this session writes.
    entry: SessionEntry,
    /// The session's start (t0): when its registration key was written.
    started: MarkerStamp,
    state: std::sync::Mutex<MarkerState>,
    /// Held for the whole of a refresh, a recheck or a mark: one marker
    /// write at a time, so no two writers take one generation's turn.
    write: std::sync::Mutex<()>,
}

struct MarkerState {
    /// The flags every key written from now on carries.
    flags: MarkerFlags,
    /// Generation of the key that is the marker now: the newest one whose
    /// PUT succeeded.
    current: u64,
    /// When the current key's PUT completed.
    current_written: MarkerStamp,
    /// Highest generation attempted; a key is never attempted twice.
    attempted: u64,
    /// Generations whose key may exist: the current one, earlier ones not
    /// yet deleted, keys whose PUT failed (it may have landed) and keys
    /// whose DELETE failed. Deregistration deletes all of them.
    owned: std::collections::BTreeSet<u64>,
    /// Superseded keys whose presence check failed: checked again at
    /// every heartbeat poll, at the next refresh and by the commit's probe, never deleted before an
    /// EXISTS found them.
    unchecked: std::collections::BTreeSet<u64>,
    /// Superseded keys found present, deleted by the next refresh.
    retired: std::collections::BTreeSet<u64>,
    /// When the last successful marker write completed: registration, or a
    /// write whose predecessors were all found present.
    last_ok: MarkerStamp,
    longest_gap: std::time::Duration,
    missing: bool,
    refreshes: u32,
    failed_refreshes: u32,
    /// Marker PUTs that took longer than `MARGIN` to return: a key that
    /// lands that late may carry a horizon later than the session's start,
    /// so the record no longer counts as continuous.
    slow_puts: u32,
    /// How far the session's start is pulled back: the store age of the
    /// oldest journal pack it recovered or stored pack it accepted
    /// (`existing_pack`; `Duration::MAX` for one of unknown age).
    pullback: std::time::Duration,
    /// The record was restarted at the commit mark after a gap
    /// ([`SessionMarker::restart_record`]).
    restarted: bool,
}

impl MarkerState {
    /// Apply one presence check of the superseded key `generation`: `true`
    /// if it settled the key (found or found gone). A result for a key that
    /// is no longer waiting for a check (the other checker settled it) is
    /// ignored, so a session's own delete of a settled key never reads as a
    /// reap.
    fn settle(&mut self, generation: u64, present: bool) {
        if !self.unchecked.remove(&generation) {
            return;
        }
        if present {
            self.retired.insert(generation);
        } else {
            self.owned.remove(&generation);
            self.missing = true;
        }
    }

    /// The writes up to the current key are all proven: close the stretch.
    fn close_gap(&mut self) -> std::time::Duration {
        let gap = self.last_ok.until(&self.current_written);
        self.longest_gap = self.longest_gap.max(gap);
        self.last_ok = self.current_written;
        gap
    }
}

/// A snapshot of the record, with the open stretch since the last
/// successful write included in `longest_gap`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MarkerReport {
    pub missing: bool,
    pub longest_gap: std::time::Duration,
    /// Superseded keys whose presence check has not succeeded yet.
    pub unchecked: usize,
    pub refreshes: u32,
    pub failed_refreshes: u32,
    /// Marker PUTs that took longer than `MARGIN` to return.
    pub slow_puts: u32,
    /// The record was restarted at the commit mark after a gap (the suspend
    /// rule): it judges only the time since the mark, and the pack-age term
    /// stays binding at the fences around the head PUT.
    pub restarted: bool,
}

impl MarkerReport {
    /// Never missing, every superseded key checked, never unrefreshed
    /// longer than [`MARKER_GAP_LIMIT`], and no marker PUT slower than
    /// `MARGIN`.
    pub(crate) fn continuous(&self) -> bool {
        !self.missing
            && self.unchecked == 0
            && self.longest_gap <= MARKER_GAP_LIMIT
            && self.slow_puts == 0
    }
}

/// What one refresh attempt found.
#[derive(Debug)]
pub(crate) enum RefreshOutcome {
    /// New key written, every superseded key confirmed present. `gap`: time
    /// since the last successful write.
    Refreshed { gap: std::time::Duration },
    /// New key written; a superseded key was gone: a reaper deleted it.
    Missing,
    /// The new key was written; a presence check failed, so a superseded key
    /// stays unchecked. The gap stays open; the heartbeat checks it again at
    /// its next poll.
    Unchecked(VykarError),
    /// The new key's PUT failed (it may exist). Nothing about the past is
    /// learned; the gap stays open.
    Failed(VykarError),
    /// New key written and every superseded key confirmed present, but the
    /// PUT took `took`, longer than `MARGIN`: the record is no longer
    /// continuous, and the heartbeat refreshes again at its next poll so
    /// the newest key's horizon is right again.
    Slow { took: std::time::Duration },
}

impl SessionMarker {
    pub(crate) fn new(registration: &Registration) -> Self {
        Self {
            session_id: registration.session_id.clone(),
            entry: registration.entry.clone(),
            started: registration.written,
            state: std::sync::Mutex::new(MarkerState {
                flags: MarkerFlags {
                    committing: registration.entry.committing,
                    writes_heads: registration.entry.writes_heads,
                },
                current: 0,
                current_written: registration.written,
                attempted: 0,
                owned: std::collections::BTreeSet::from([0]),
                unchecked: std::collections::BTreeSet::new(),
                retired: std::collections::BTreeSet::new(),
                last_ok: registration.written,
                longest_gap: std::time::Duration::ZERO,
                missing: false,
                refreshes: 0,
                failed_refreshes: 0,
                slow_puts: 0,
                pullback: std::time::Duration::ZERO,
                restarted: false,
            }),
            write: std::sync::Mutex::new(()),
        }
    }

    /// Pull the session's start back by `age` (the store age of a
    /// recovered journal pack, or of a pack an append-only server already
    /// held, `existing_pack`); keeps the largest. The next refresh writes
    /// it.
    pub(crate) fn pull_back(&self, age: std::time::Duration) {
        let mut st = self.lock();
        st.pullback = st.pullback.max(age);
    }

    /// Time since the session's start: from registration's write to now,
    /// suspend included ([`MarkerStamp::until`]), plus the pull-back;
    /// saturating (a pull-back by an unknown age is `Duration::MAX`).
    pub(crate) fn elapsed(&self, clock: &dyn Clock) -> std::time::Duration {
        let now = MarkerStamp::now(clock);
        self.started
            .until(&now)
            .saturating_add(self.lock().pullback)
    }

    /// The commit's probe found the current key gone: record the marker as
    /// missing, so every later check of the record (the fence before and
    /// after the head PUT) sees it.
    pub(crate) fn note_missing(&self) {
        self.lock().missing = true;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MarkerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn key(&self, generation: u64) -> String {
        session_marker_key_at(&self.session_id, generation)
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    /// The key that is the marker now, with its generation.
    pub(crate) fn current(&self) -> (u64, String) {
        let generation = self.lock().current;
        (generation, self.key(generation))
    }

    /// One refresh attempt (the heartbeat), serialised with every other
    /// marker write by `write`.
    ///
    /// PUTs the next generation's key; then checks the key it replaces and
    /// every superseded key whose earlier check failed; then deletes the
    /// keys an earlier refresh found present. Nothing is written over an
    /// existing key and nothing is written when a write fails, so a reaped
    /// key stays deleted and a failed read cannot overwrite a live marker.
    pub(crate) fn refresh(
        &self,
        storage: &dyn StorageBackend,
        clock: &dyn Clock,
    ) -> RefreshOutcome {
        let _write = self.write_turn();
        self.refresh_locked(storage, clock)
    }

    /// Set `flags` and write a new key carrying them (the writer's half of
    /// the marker handshake): one refresh attempt, serialised with the
    /// heartbeat. `Ok(key)`: the key whose PUT succeeded (it carries the
    /// flags); what the attempt found about superseded keys (gone,
    /// unchecked) and a slow PUT is recorded as a heartbeat refresh records
    /// it. `Err`: the PUT failed; the flags stay set for later refreshes.
    pub(crate) fn mark(
        &self,
        storage: &dyn StorageBackend,
        clock: &dyn Clock,
        flags: MarkerFlags,
    ) -> Result<String> {
        let _write = self.write_turn();
        self.lock().flags = flags;
        match self.refresh_locked(storage, clock) {
            RefreshOutcome::Failed(e) => Err(e),
            outcome => {
                debug!(
                    session_id = self.session_id,
                    ?flags,
                    ?outcome,
                    "session marker flagged"
                );
                Ok(self.current().1)
            }
        }
    }

    /// The flags every key written from now on carries.
    #[cfg(test)]
    pub(crate) fn flags(&self) -> MarkerFlags {
        self.lock().flags
    }

    fn write_turn(&self) -> std::sync::MutexGuard<'_, ()> {
        self.write.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// [`Self::refresh`] with `write` held.
    fn refresh_locked(&self, storage: &dyn StorageBackend, clock: &dyn Clock) -> RefreshOutcome {
        let (generation, to_check, flags) = {
            let mut st = self.lock();
            st.attempted += 1;
            let generation = st.attempted;
            st.owned.insert(generation);
            let mut to_check: Vec<u64> = st.unchecked.iter().copied().collect();
            to_check.push(st.current);
            (generation, to_check, st.flags)
        };
        let entry = SessionEntry {
            last_refresh: clock.now_utc().to_rfc3339(),
            elapsed_secs: Some(ceil_secs(self.elapsed(clock))),
            committing: flags.committing,
            writes_heads: flags.writes_heads,
            ..self.entry.clone()
        };
        // On the suspend-aware clock, as `elapsed_secs`: a suspend during
        // the PUT delays the key's mtime past the instant its body was built.
        let put_start = MarkerStamp::now(clock);
        let put = encode_marker(&entry).and_then(|data| storage.put(&self.key(generation), &data));
        if let Err(e) = put {
            self.lock().failed_refreshes += 1;
            return RefreshOutcome::Failed(e);
        }
        let written = MarkerStamp::now(clock);
        let took = put_start.until(&written);
        let slow = took > MARGIN;
        let checks: Vec<(u64, Result<bool>)> = to_check
            .into_iter()
            .map(|g| (g, storage.exists(&self.key(g))))
            .collect();

        let (outcome, to_delete) = {
            let mut st = self.lock();
            // Before any delete: the probe follows the marker to the new key.
            let previous = st.current;
            st.current = generation;
            st.current_written = written;
            st.unchecked.insert(previous);
            // Found present by an earlier refresh: two generations back now.
            let to_delete: Vec<u64> = std::mem::take(&mut st.retired).into_iter().collect();
            let missing_before = st.missing;
            let mut error: Option<VykarError> = None;
            for (g, result) in checks {
                match result {
                    Ok(present) => st.settle(g, present),
                    Err(e) => {
                        error.get_or_insert(e);
                    }
                }
            }
            let outcome = if st.missing && !missing_before {
                st.last_ok = written;
                RefreshOutcome::Missing
            } else if let Some(e) = error {
                st.failed_refreshes += 1;
                RefreshOutcome::Unchecked(e)
            } else {
                // Every check answered, so every superseded key is settled.
                st.refreshes += 1;
                let gap = st.close_gap();
                if slow {
                    RefreshOutcome::Slow { took }
                } else {
                    RefreshOutcome::Refreshed { gap }
                }
            };
            if slow {
                st.slow_puts = st.slow_puts.saturating_add(1);
            }
            (outcome, to_delete)
        };

        for g in to_delete {
            match storage.delete(&self.key(g)) {
                Ok(()) => {
                    self.lock().owned.remove(&g);
                }
                Err(e) => {
                    debug!(session_id = self.session_id, generation = g, error = %e, "failed to delete a superseded session marker; deregistration retries");
                }
            }
        }
        outcome
    }

    /// Check every superseded key whose earlier check failed again (one
    /// found gone records the marker as missing). `Ok(Some(gap))` when that
    /// settled them all with none gone, which closes the open stretch at the
    /// current key; `Ok(None)` when there was nothing to settle or a key was
    /// gone; the first error when a check failed and a key is still
    /// unchecked.
    fn check_unchecked(&self, storage: &dyn StorageBackend) -> Result<Option<std::time::Duration>> {
        let unchecked: Vec<u64> = self.lock().unchecked.iter().copied().collect();
        if unchecked.is_empty() {
            return Ok(None);
        }
        let mut error: Option<VykarError> = None;
        for g in unchecked {
            match storage.exists(&self.key(g)) {
                Ok(present) => self.lock().settle(g, present),
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        }
        let mut st = self.lock();
        if st.unchecked.is_empty() {
            return Ok((!st.missing).then(|| st.close_gap()));
        }
        match error {
            Some(e) => Err(e),
            None => Ok(None),
        }
    }

    /// The heartbeat's poll between refreshes while a superseded key is
    /// unchecked: check those keys again and write nothing. `Refreshed`
    /// when all are settled present (`gap`: the stretch this closed),
    /// `Missing` when one was gone, `Unchecked` when a check failed again.
    pub(crate) fn recheck(&self, storage: &dyn StorageBackend) -> RefreshOutcome {
        let _write = self.write_turn();
        let missing_before = self.lock().missing;
        let result = self.check_unchecked(storage);
        if self.lock().missing && !missing_before {
            return RefreshOutcome::Missing;
        }
        match result {
            Ok(gap) => RefreshOutcome::Refreshed {
                gap: gap.unwrap_or_default(),
            },
            Err(e) => RefreshOutcome::Unchecked(e),
        }
    }

    /// Whether the marker exists now: first every superseded key whose
    /// check failed is checked again (one found gone records the marker as
    /// missing; one whose check fails again fails the probe with that
    /// error, since a reap of it cannot be ruled out), then EXISTS of the
    /// current key; when that finds nothing and a refresh moved the marker
    /// meanwhile, again with the new key (at most 3 rounds, then `Err`).
    pub(crate) fn probe(&self, storage: &dyn StorageBackend) -> Result<bool> {
        self.check_unchecked(storage)?;
        for _ in 0..3 {
            let (generation, key) = self.current();
            if storage.exists(&key)? {
                return Ok(true);
            }
            if self.lock().current == generation {
                return Ok(false);
            }
        }
        Err(VykarError::Other(format!(
            "session {} marker moved during each of three probes",
            self.session_id
        )))
    }

    pub(crate) fn report(&self, clock: &dyn Clock) -> MarkerReport {
        let now = MarkerStamp::now(clock);
        let st = self.lock();
        MarkerReport {
            missing: st.missing,
            longest_gap: st.longest_gap.max(st.last_ok.until(&now)),
            unchecked: st.unchecked.len(),
            refreshes: st.refreshes,
            failed_refreshes: st.failed_refreshes,
            slow_puts: st.slow_puts,
            restarted: st.restarted,
        }
    }

    /// The suspend rule (architecture.md, "Commit modes"): forget what the
    /// record learned before the commit mark (gaps, a miss, slow PUTs,
    /// superseded keys whose check failed), so that from here on it judges
    /// only the time since the mark. Called once, right after a successful
    /// mark and probe of a backup whose record was not continuous, and only
    /// after the pack-age term passed at the mark. The record stays marked
    /// `restarted`, which keeps the pack-age term binding at the fences
    /// around the head PUT ([`head_landing_check`],
    /// [`commit_marker_check`]). `elapsed` (time since the session's
    /// start) is not reset.
    pub(crate) fn restart_record(&self) {
        let _write = self.write_turn();
        let mut st = self.lock();
        st.missing = false;
        st.longest_gap = std::time::Duration::ZERO;
        st.slow_puts = 0;
        st.last_ok = st.current_written;
        // Keys whose presence was never settled are deleted by the next
        // refresh, as settled ones are; their outcome no longer counts.
        let unchecked = std::mem::take(&mut st.unchecked);
        st.retired.extend(unchecked);
        st.restarted = true;
    }

    /// Every key that may exist, for deregistration.
    pub(crate) fn owned_keys(&self) -> Vec<String> {
        let owned: Vec<u64> = self.lock().owned.iter().copied().collect();
        owned.into_iter().map(|g| self.key(g)).collect()
    }
}

/// The sound-record rule and the pack-age term (architecture.md, "Session
/// Markers"). The marker record is sound when the probe found the current
/// key and the record is [continuous](MarkerReport::continuous), or the
/// probe failed and the record is continuous. A backup whose record is not
/// sound (a marker recorded missing, a current key found gone, a superseded
/// key unchecked, a gap over [`MARKER_GAP_LIMIT`] or a slow marker write)
/// commits only while `elapsed` + [`HEAD_LANDING_ALLOWANCE`] <=
/// [`PACK_AGE_LIMIT`]: none of its packs (its uploads, and recovered packs
/// through the pull-back) can be old enough for compact yet, and compact's
/// age guard protects them where the marker cannot. Otherwise it refuses:
/// `StaleChunksDuringCommit` for a missing marker, a current key found gone
/// or a gap; `Other` for an unchecked superseded key; the probe's error for
/// a failed probe.
pub(crate) fn commit_marker_check(
    session_id: &str,
    probe: Result<bool>,
    report: &MarkerReport,
    elapsed: std::time::Duration,
) -> Result<()> {
    let (refusal, reason) = if report.missing {
        (
            VykarError::StaleChunksDuringCommit,
            "the session marker was missing at a refresh",
        )
    } else {
        match probe {
            Ok(false) => (
                VykarError::StaleChunksDuringCommit,
                "the session marker was reaped before the commit",
            ),
            Ok(true) if report.unchecked > 0 => (
                VykarError::Other(format!(
                    "session {session_id}: {} superseded marker key(s) could not be checked for a reap",
                    report.unchecked
                )),
                "a superseded session marker key could not be checked for a reap",
            ),
            Ok(true) if !report.continuous() => (
                VykarError::StaleChunksDuringCommit,
                "the session marker went unrefreshed for a while (machine suspended?) or a marker write was slow",
            ),
            Ok(true) if report.restarted => (
                VykarError::StaleChunksDuringCommit,
                "the session marker's record was restarted at the commit mark after a gap",
            ),
            Ok(true) => return Ok(()),
            Err(e) if report.continuous() => {
                warn!(
                    session_id,
                    error = %e,
                    "could not probe the session marker; refreshed without a gap, proceeding"
                );
                return Ok(());
            }
            Err(e) => (
                e,
                "could not probe the session marker and its refreshes are not continuous",
            ),
        }
    };
    pack_age_term(
        session_id,
        reason,
        refusal,
        report,
        elapsed,
        HEAD_LANDING_ALLOWANCE,
    )
}

/// The commit rule's pack-age term at the fences around the head PUT, from
/// the record alone (no probe): `Err(StaleChunksDuringCommit)` when the
/// record is not continuous and `elapsed` + `allowance` >
/// [`PACK_AGE_LIMIT`]. Before the head PUT `allowance` is
/// [`HEAD_LANDING_ALLOWANCE`] (an early refusal); after it returned, zero
/// (the binding check: the head has landed by then). A record restarted at
/// the commit mark ([`SessionMarker::restart_record`]) is judged as one
/// that is not continuous, however continuous it is since.
pub(crate) fn head_landing_check(
    session_id: &str,
    report: &MarkerReport,
    elapsed: std::time::Duration,
    allowance: std::time::Duration,
) -> Result<()> {
    if (report.continuous() && !report.restarted)
        || elapsed.saturating_add(allowance) <= PACK_AGE_LIMIT
    {
        return Ok(());
    }
    let reason = if report.restarted {
        "the session marker's record was restarted at the commit mark after a gap"
    } else {
        "the session marker record is not continuous"
    };
    pack_age_term(
        session_id,
        reason,
        VykarError::StaleChunksDuringCommit,
        report,
        elapsed,
        allowance,
    )
}

/// Commit (with a warning) while `elapsed` + `allowance` <=
/// [`PACK_AGE_LIMIT`], else `Err(refusal)`; `reason`: why the marker
/// record is not sound.
fn pack_age_term(
    session_id: &str,
    reason: &str,
    refusal: VykarError,
    report: &MarkerReport,
    elapsed: std::time::Duration,
    allowance: std::time::Duration,
) -> Result<()> {
    if elapsed.saturating_add(allowance) <= PACK_AGE_LIMIT {
        warn!(
            session_id,
            reason,
            elapsed_secs = elapsed.as_secs(),
            "the session marker cannot protect this backup's uploads, but they are young enough to be kept by age; committing"
        );
        return Ok(());
    }
    warn!(
        session_id,
        reason,
        elapsed_secs = elapsed.as_secs(),
        allowance_secs = allowance.as_secs(),
        gap_secs = report.longest_gap.as_secs(),
        unchecked = report.unchecked,
        "the session marker cannot protect this backup's uploads and they may be old enough for compact to delete; refusing to commit, retry the backup"
    );
    Err(refusal)
}
