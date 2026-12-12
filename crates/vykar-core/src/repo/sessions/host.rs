//! Same-host and age judgement of a listed session marker (and of a 0.24
//! lock, for the upgrade's legacy key).

use chrono::Duration;
use tracing::warn;
use vykar_storage::StoreNow;

use crate::repo::host_env::HostEnv;

/// An entry's age as a reaper judges it. Also judges foreign locks for
/// the v2/v3 upgrade's legacy lock key (`legacy_lock::LegacyUpgradeLock`).
#[derive(Clone, Copy, Debug)]
pub(crate) enum EntryAge {
    /// On the store's clock: (store now − the entry's mtime).
    Store(std::time::Duration),
    /// The listing reported no mtime (test doubles; a vykar-server older
    /// than `?list&sized&mtime`; an S3 `LastModified` that does not
    /// parse): the entry's own timestamp against `env`'s clock (the
    /// fallback for listings without mtimes).
    Timestamp(Option<Duration>),
    /// The listing reported an mtime but "now" could not be read: never
    /// stale by age (fail closed).
    Unknown,
}

impl EntryAge {
    /// The age of an entry listed with `mtime`, judged at `now`;
    /// `timestamp` gives the fallback when there is no mtime (warned once
    /// per run of `env`).
    pub(crate) fn of(
        mtime: Option<std::time::SystemTime>,
        now: Option<StoreNow>,
        env: &HostEnv,
        timestamp: impl FnOnce() -> Option<Duration>,
    ) -> Self {
        if mtime.is_none() {
            warn_timestamp_fallback(env);
        }
        Self::unwarned(mtime, now, timestamp)
    }

    /// [`Self::of`] without the timestamp-fallback warning, for pending
    /// index recovery, which judges markers on a clock, not a `HostEnv`,
    /// and has never warned.
    pub(crate) fn unwarned(
        mtime: Option<std::time::SystemTime>,
        now: Option<StoreNow>,
        timestamp: impl FnOnce() -> Option<Duration>,
    ) -> Self {
        match (mtime, now) {
            (Some(mtime), Some(now)) => Self::Store(now.age_of(mtime)),
            (Some(_), None) => Self::Unknown,
            (None, _) => Self::Timestamp(timestamp()),
        }
    }

    pub(crate) fn exceeds(self, max_age: Duration) -> bool {
        match self {
            Self::Store(age) => max_age.to_std().is_ok_and(|max| age > max),
            Self::Timestamp(age) => age.is_some_and(|age| age > max_age),
            Self::Unknown => false,
        }
    }

    /// The age as the same-host rule compares it with local uptime.
    pub(crate) fn as_std(self) -> Option<std::time::Duration> {
        match self {
            Self::Store(age) => Some(age),
            Self::Timestamp(age) => age.and_then(|a| a.to_std().ok()),
            Self::Unknown => None,
        }
    }
}

/// One warning per opened repository (`HostEnv::for_new_run`), and one
/// more for a backup's session registration, which runs before the open,
/// when a lock or marker is aged by the timestamp inside it because the
/// storage listed it without an mtime: those ages depend on the writer's
/// and this machine's clocks.
fn warn_timestamp_fallback(env: &HostEnv) {
    if env.first_timestamp_fallback() {
        warn!(
            "the storage listed locks or session markers without modification times; \
             judging their age by the timestamps inside them (client clocks)"
        );
    }
}

/// Who wrote a lock or session entry, as the same-host rule reads it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EntryHost<'a> {
    pub hostname: &'a str,
    pub pid: u32,
    pub boot_id: Option<&'a str>,
    pub installation_id: Option<&'a str>,
    pub pid_ns: Option<u64>,
    /// How long ago the entry was last written: on the store's clock (its
    /// mtime), or by its own timestamp when the listing reports no mtime.
    pub age: Option<std::time::Duration>,
}

/// What the same-host rule says about an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SameHost {
    /// Not provably this machine: judged by age alone.
    Unknown,
    /// This machine and boot, and the process is alive.
    Alive,
    /// This machine and boot, and the process is gone: stale.
    DeadProcess,
    /// This installation, an earlier boot: older than our uptime, stale.
    EarlierBoot,
}

/// The same-host verdict on `entry` for `env`.
///
/// "This machine" needs the same hostname **and** the same installation ID
/// (both known), so namesakes (other installations) and old clients (no
/// installation ID) are judged by age alone. This narrows the old
/// same-hostname rules with one widening, for session markers: the old
/// marker rule needed a dead PID, while `EarlierBoot` reaps a marker of
/// this installation's earlier boot even when a local process now has that
/// PID number. With another boot ID the entry is stale only once it is
/// older than our uptime: a reboot left it behind, while a cloned machine
/// that shares the installation wrote it after both booted. With the same
/// boot (or no boot ID on either side, as on macOS) and the same PID
/// namespace, a dead PID makes it stale.
///
/// Residual: a clone that booted after its sibling's last write reaps the
/// sibling's live entry (for markers about one refresh interval after the
/// clone's boot, for the v2/v3 upgrade's legacy key up to its 5-minute
/// rewrite).
pub(crate) fn same_host(entry: &EntryHost<'_>, env: &HostEnv) -> SameHost {
    let local = &env.host;
    if entry.hostname != local.hostname {
        return SameHost::Unknown;
    }
    let (Some(mine), Some(theirs)) = (local.installation_id.as_deref(), entry.installation_id)
    else {
        return SameHost::Unknown;
    };
    if mine != theirs {
        return SameHost::Unknown;
    }
    match (local.boot_id.as_deref(), entry.boot_id) {
        (Some(a), Some(b)) if a != b => {
            // Our earlier boot, or a clone of this installation that wrote
            // it after both machines booted.
            let older = entry
                .age
                .zip(env.clock.uptime())
                .is_some_and(|(age, up)| age > up);
            return if older {
                SameHost::EarlierBoot
            } else {
                SameHost::Unknown
            };
        }
        (Some(_), Some(_)) | (None, None) => {}
        // One side does not know its boot: no claim.
        _ => return SameHost::Unknown,
    }
    if local.pid_ns != entry.pid_ns {
        return SameHost::Unknown;
    }
    if env.is_pid_alive(entry.pid) {
        SameHost::Alive
    } else {
        SameHost::DeadProcess
    }
}
