//! The 0.24 lock directory `locks/`: clearing it, and judging from `config`
//! whether it is dead.

use vykar_storage::StorageBackend;
use vykar_types::error::Result;

/// 0.24's lock directory, read only by the v2/v3 upgrade's legacy key.
pub(crate) const LEGACY_LOCKS_PREFIX: &str = "locks/";

/// Delete every object under `locks/`: vykar 0.24 locks (or the legacy key of
/// an interrupted v2/v3 upgrade, `locks/*.json`, counted) and the clock and
/// put-if-absent probes development builds left there (not counted). No
/// passphrase needed. Returns the number of `.json` keys removed; the first
/// failed DELETE is returned as the error. A missing directory removes nothing.
pub fn clear_legacy_locks(storage: &dyn StorageBackend) -> Result<usize> {
    let mut removed = 0usize;
    for key in storage.list(LEGACY_LOCKS_PREFIX)? {
        if !key.starts_with(LEGACY_LOCKS_PREFIX) {
            continue;
        }
        storage.delete(&key)?;
        if key.ends_with(".json") {
            removed += 1;
        }
    }
    Ok(removed)
}

/// What `config` says about `locks/` ([`legacy_locks`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LegacyLocks {
    /// `config` decodes as the current format (v6): no vykar that can open
    /// the repository writes or reads `locks/`, so everything there is dead.
    Dead,
    /// `config` is of another version (`version`: v2/v3, where `locks/*.json`
    /// are the live locks of vykar 0.24 clients or the legacy key of a
    /// running upgrade, or a newer one): `locks/` may be live.
    NotCurrent {
        /// The version `config` names.
        version: u32,
    },
    /// `config` could not be read or decoded (the reason): `locks/` may be
    /// live.
    Unknown(String),
}

/// Whether everything under `locks/` is dead, from the stored `config`
/// alone: one GET and a decode (`RepoConfig::decode`, as `vykar upgrade`
/// reads it before rewriting it), no passphrase and no validation beyond the
/// version. `vykar clear-sessions --stale` removes `locks/` only on
/// [`LegacyLocks::Dead`]. Never fails: a failed GET, a missing or an
/// undecodable `config` is [`LegacyLocks::Unknown`].
pub fn legacy_locks(storage: &dyn StorageBackend) -> LegacyLocks {
    let bytes = match storage.get(vykar_protocol::CONFIG_KEY) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return LegacyLocks::Unknown("no config".into()),
        Err(e) => return LegacyLocks::Unknown(e.to_string()),
    };
    match crate::repo::RepoConfig::decode(&bytes) {
        Ok(crate::repo::DecodedConfig::Map(c)) if c.version == crate::repo::MAP_CONFIG_VERSION => {
            LegacyLocks::Dead
        }
        Ok(crate::repo::DecodedConfig::Map(c)) => LegacyLocks::NotCurrent { version: c.version },
        Ok(crate::repo::DecodedConfig::Positional(c)) => {
            LegacyLocks::NotCurrent { version: c.version }
        }
        Err(e) => LegacyLocks::Unknown(e.to_string()),
    }
}
