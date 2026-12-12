//! The heartbeat: when it refreshes or rechecks a session's marker
//! ([`HeartbeatSchedule`]) and the thread that does it ([`SessionGuard`]).

use std::sync::Arc;
use std::thread::JoinHandle;

use tracing::{debug, warn};
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::marker::{RefreshOutcome, SessionMarker};
use super::register::{Registration, deregister_keys, deregister_session};
use super::{MARKER_GAP_LIMIT, REFRESH_INTERVAL};
use crate::repo::host_env::{HostEnv, StopSignal};

/// The heartbeat's poll on `env.clock`.
pub(crate) const HEARTBEAT_POLL: std::time::Duration = std::time::Duration::from_secs(30);
/// The longest wait before a failed marker PUT is tried again.
pub(crate) const PUT_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(2 * 60);

#[cfg(test)]
thread_local! {
    /// Set to make the heartbeat spawn on this thread fail (tests).
    pub(crate) static FAIL_HEARTBEAT_SPAWN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// What the heartbeat does at one poll.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeartbeatAction {
    Wait,
    /// [`SessionMarker::recheck`]: check the unchecked superseded keys,
    /// write nothing.
    Recheck,
    /// [`SessionMarker::refresh`]: write the next generation's key.
    Refresh,
}

/// When the heartbeat acts, counted in polls of [`HEARTBEAT_POLL`], not
/// elapsed time, so a single long jump of the clock (a suspend) counts as
/// one poll.
///
/// A refresh is due [`REFRESH_INTERVAL`] after the last attempt; after
/// `k` failed PUTs in a row, `30 s · 2^(k−1)` after it (the next poll,
/// then 1 min), capped at [`PUT_RETRY_MAX`]: the cap is small against the
/// slack between the refresh interval and the marker staleness (30 min),
/// so a session whose store comes back writes its marker again before a
/// reaper can take it for stale. While a
/// superseded key is unchecked (a presence check failed, the PUT
/// succeeded), every poll before the next refresh rechecks it and writes
/// nothing, so an outage of presence checks adds one key per refresh
/// interval and its checks grow linearly. The gap bookkeeping is the
/// marker's: a stretch stays open until a write is proven.
#[derive(Debug)]
pub(crate) struct HeartbeatSchedule {
    since_attempt: std::time::Duration,
    due: std::time::Duration,
    failed_puts: u32,
    recheck: bool,
}

impl HeartbeatSchedule {
    pub(crate) fn new() -> Self {
        Self {
            since_attempt: std::time::Duration::ZERO,
            due: REFRESH_INTERVAL,
            failed_puts: 0,
            recheck: false,
        }
    }

    /// One poll has passed: what to do now.
    pub(crate) fn poll(&mut self) -> HeartbeatAction {
        self.since_attempt += HEARTBEAT_POLL;
        if self.since_attempt >= self.due {
            HeartbeatAction::Refresh
        } else if self.recheck {
            HeartbeatAction::Recheck
        } else {
            HeartbeatAction::Wait
        }
    }

    /// What `action` (a [`Recheck`](HeartbeatAction::Recheck) or a
    /// [`Refresh`](HeartbeatAction::Refresh)) found.
    pub(crate) fn record(&mut self, action: HeartbeatAction, outcome: &RefreshOutcome) {
        if action == HeartbeatAction::Refresh {
            self.since_attempt = std::time::Duration::ZERO;
            if matches!(outcome, RefreshOutcome::Failed(_)) {
                self.failed_puts = self.failed_puts.saturating_add(1);
                let doublings = (self.failed_puts - 1).min(16);
                self.due = (HEARTBEAT_POLL * (1u32 << doublings)).min(PUT_RETRY_MAX);
                return;
            }
            self.failed_puts = 0;
            // A slow PUT: write a key with a right horizon at the next poll.
            self.due = if matches!(outcome, RefreshOutcome::Slow { .. }) {
                HEARTBEAT_POLL
            } else {
                REFRESH_INTERVAL
            };
        }
        self.recheck = matches!(outcome, RefreshOutcome::Unchecked(_));
    }
}

/// The name of every session's heartbeat thread.
pub(crate) const HEARTBEAT_THREAD_NAME: &str = "session-refresh";

/// RAII guard that deregisters a session on drop and periodically refreshes
/// the session marker so maintenance doesn't treat it as stale.
pub struct SessionGuard {
    storage: Arc<dyn StorageBackend>,
    marker: Arc<SessionMarker>,
    refresh_handle: Option<JoinHandle<()>>,
    stop: Arc<StopSignal>,
    env: HostEnv,
}

impl SessionGuard {
    /// Adopt an already-registered session. Starts the refresh thread but
    /// does NOT call `register_session()` — the caller must have done that
    /// before opening the repo (mirrors backup's ordering).
    ///
    /// On failure (the heartbeat thread could not be spawned) the session's
    /// registration marker is deleted ([`deregister_session`], best effort)
    /// before the error is returned, so a caller never deregisters after a
    /// failed adopt.
    pub fn adopt(
        storage: Arc<dyn StorageBackend>,
        registration: Registration,
        env: HostEnv,
    ) -> Result<Self> {
        let marker = Arc::new(SessionMarker::new(&registration));
        let stop = Arc::new(StopSignal::new());
        let handle = match Self::spawn_refresher(
            Arc::clone(&storage),
            Arc::clone(&marker),
            Arc::clone(&stop),
            env.clone(),
        ) {
            Ok(h) => h,
            Err(e) => {
                deregister_session(storage.as_ref(), marker.session_id(), &env);
                return Err(e);
            }
        };
        Ok(Self {
            storage,
            marker,
            refresh_handle: Some(handle),
            stop,
            env,
        })
    }

    pub fn session_id(&self) -> &str {
        self.marker.session_id()
    }

    /// The session's marker record, for the commit.
    pub(crate) fn marker(&self) -> Arc<SessionMarker> {
        Arc::clone(&self.marker)
    }

    /// The heartbeat polls every 30 s on `env.clock` and acts as
    /// [`HeartbeatSchedule`] says.
    fn spawn_refresher(
        storage: Arc<dyn StorageBackend>,
        marker: Arc<SessionMarker>,
        stop: Arc<StopSignal>,
        env: HostEnv,
    ) -> Result<JoinHandle<()>> {
        #[cfg(test)]
        if FAIL_HEARTBEAT_SPAWN.with(std::cell::Cell::get) {
            return Err(VykarError::Other(
                "failed to spawn session refresh thread: injected".into(),
            ));
        }
        std::thread::Builder::new()
            .name(HEARTBEAT_THREAD_NAME.into())
            .spawn(move || {
                let session_id = marker.session_id();
                let mut schedule = HeartbeatSchedule::new();
                loop {
                    if env.clock.wait_timeout(&stop, HEARTBEAT_POLL) {
                        break;
                    }
                    let action = schedule.poll();
                    let outcome = match action {
                        HeartbeatAction::Wait => continue,
                        HeartbeatAction::Recheck => marker.recheck(storage.as_ref()),
                        HeartbeatAction::Refresh => {
                            marker.refresh(storage.as_ref(), env.clock.as_ref())
                        }
                    };
                    match &outcome {
                        RefreshOutcome::Refreshed { gap } => {
                            if *gap > MARKER_GAP_LIMIT {
                                warn!(
                                    session_id,
                                    gap_secs = gap.as_secs(),
                                    "session marker went unrefreshed for a while (machine suspended?)"
                                );
                            } else {
                                debug!(session_id, ?action, "session marker refreshed");
                            }
                        }
                        RefreshOutcome::Missing => warn!(
                            session_id,
                            "session marker was removed by another client while this session ran; \
                             a backup in this session will not commit"
                        ),
                        RefreshOutcome::Unchecked(e) if action == HeartbeatAction::Recheck => {
                            debug!(session_id, error = %e, "superseded session marker key still unchecked");
                        }
                        RefreshOutcome::Unchecked(e) => warn!(
                            session_id,
                            error = %e,
                            "could not check a superseded session marker key; checking again at the next poll"
                        ),
                        RefreshOutcome::Failed(e) => {
                            warn!(session_id, error = %e, "failed to refresh session marker");
                        }
                        RefreshOutcome::Slow { took } => warn!(
                            session_id,
                            took_secs = took.as_secs(),
                            "a session marker write took longer than the margin; \
                             refreshing again, and a commit of this session must pass the pack-age rule"
                        ),
                    }
                    schedule.record(action, &outcome);
                }
            })
            .map_err(|e| VykarError::Other(format!("failed to spawn session refresh thread: {e}")))
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.stop.signal();
        // A heartbeat that panicked has ended, so the deregistration below
        // cannot race a refresh; its marker may have gone unrefreshed.
        if let Some(handle) = self.refresh_handle.take()
            && handle.join().is_err()
        {
            warn!(
                session_id = self.marker.session_id(),
                "the session's heartbeat thread panicked; its marker may have gone unrefreshed"
            );
        }
        deregister_keys(
            self.storage.as_ref(),
            self.marker.session_id(),
            &self.marker.owned_keys(),
            &self.env,
        );
    }
}
