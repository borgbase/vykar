use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use chrono::{DateTime, Utc};

use crate::cleanup::{TEMP_DEBRIS_MAX_AGE, scan_usage};
use crate::config::ServerSection;
use crate::error::{ServerError, StartupError};
use crate::index_etag::IndexValidator;
use crate::quota::{self, QuotaState};
use crate::uploads::PartUploads;
use vykar_protocol::{is_safe_relative_path, is_valid_storage_key};

/// Shared application state, wrapped in Arc for axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub(crate) inner: Arc<AppStateInner>,
}

pub(crate) struct AppStateInner {
    pub(crate) config: ServerSection,
    pub(crate) data_dir: PathBuf,
    /// Committed quota usage in bytes (bytes actually on disk).
    pub(crate) quota_usage: AtomicU64,
    /// In-flight reserved bytes for uploads/repacks not yet committed. Kept
    /// separate from `quota_usage` so a background rescan of committed usage
    /// (`rescan_usage`) never clobbers concurrent reservations.
    pub(crate) quota_reserved: AtomicU64,
    /// Auto-detected or explicit quota state.
    pub(crate) quota_state: Arc<QuotaState>,

    /// Last backup timestamp (updated on new snapshot write).
    pub(crate) last_backup_at: RwLock<Option<DateTime<Utc>>>,

    /// In-progress pack part uploads (see `crate::uploads`).
    pub(crate) part_uploads: PartUploads,

    /// Conditional-GET record for `index` (see `crate::index_etag`).
    pub(crate) index_validator: Mutex<Option<IndexValidator>>,

    /// Serializes server-side repack plans (see `lock_repack`).
    pub(crate) repack_lock: Mutex<()>,

    /// Test hook run once, right after a repack op renames its new pack into
    /// place: lets a test pause a plan between its rename and its rollback.
    #[cfg(test)]
    pub(crate) repack_after_rename: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

pub(crate) fn read_unpoisoned<'a, T>(
    lock: &'a RwLock<T>,
    lock_name: &'static str,
) -> RwLockReadGuard<'a, T> {
    match lock.read() {
        Ok(guard) => guard,
        Err(poisoned) => {
            tracing::error!(
                lock = lock_name,
                "rwlock poisoned; continuing with inner state"
            );
            poisoned.into_inner()
        }
    }
}

pub(crate) fn write_unpoisoned<'a, T>(
    lock: &'a RwLock<T>,
    lock_name: &'static str,
) -> RwLockWriteGuard<'a, T> {
    match lock.write() {
        Ok(guard) => guard,
        Err(poisoned) => {
            tracing::error!(
                lock = lock_name,
                "rwlock poisoned; continuing with inner state"
            );
            poisoned.into_inner()
        }
    }
}

/// Return the names of any top-level entries in `data_dir` that are not part
/// of a valid vykar repository layout. An empty or non-existent directory is fine.
/// Server-created temp files (`.tmp.*`) are tolerated — they come from interrupted PUTs.
/// Files older versions left at the root ([`vykar_protocol::LEGACY_ROOT_FILES`]) are
/// tolerated too; the server neither serves nor lists them.
pub(crate) fn unexpected_entries(data_dir: &Path) -> Vec<String> {
    let mut bad = Vec::new();
    if let Ok(entries) = std::fs::read_dir(data_dir) {
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                let known = vykar_protocol::KNOWN_ROOT_FILES.contains(&name)
                    || vykar_protocol::KNOWN_ROOT_DIRS.contains(&name)
                    || vykar_protocol::LEGACY_ROOT_FILES.contains(&name)
                    || vykar_protocol::is_temp_file(name);
                if !known {
                    bad.push(name.to_string());
                }
            }
        }
    }
    bad.sort();
    bad
}

impl AppState {
    /// Build the state for `config.data_dir`, scanning its usage and detecting
    /// the quota (`explicit_quota` overrides detection).
    ///
    /// # Errors
    ///
    /// [`StartupError::UnexpectedEntries`] when the data directory holds
    /// anything that is not part of a repository layout.
    pub fn new(config: ServerSection, explicit_quota: Option<u64>) -> Result<Self, StartupError> {
        Self::build(config, |data_dir, usage| {
            let (source, limit) = quota::detect_quota(data_dir, explicit_quota, usage);
            quota::log_quota(source, limit);
            let is_explicit = matches!(explicit_quota, Some(v) if v > 0);
            QuotaState::new(source, limit, is_explicit, data_dir.to_path_buf())
        })
    }

    /// Build state with a pre-constructed `QuotaState`, skipping auto-detection.
    /// Used by tests to get deterministic behavior.
    #[cfg(test)]
    pub(crate) fn new_with_quota(
        config: ServerSection,
        quota_state: Arc<QuotaState>,
    ) -> Result<Self, StartupError> {
        Self::build(config, |_, _| quota_state)
    }

    /// Canonicalize the data directory, refuse unexpected entries, scan
    /// committed usage (sweeping aged temp debris) and let `make_quota` derive
    /// the quota state from the data directory and that usage.
    fn build(
        config: ServerSection,
        make_quota: impl FnOnce(&Path, u64) -> Arc<QuotaState>,
    ) -> Result<Self, StartupError> {
        let configured_data_dir = PathBuf::from(&config.data_dir);
        let data_dir = configured_data_dir
            .canonicalize()
            .unwrap_or(configured_data_dir);

        let entries = unexpected_entries(&data_dir);
        if !entries.is_empty() {
            return Err(StartupError::UnexpectedEntries {
                path: data_dir,
                entries,
            });
        }

        // Initialize quota usage by scanning data_dir, sweeping aged temp
        // debris (crash leftovers) on the way so it never enters usage.
        let (quota_usage, _) = scan_usage(&data_dir, Some(TEMP_DEBRIS_MAX_AGE));
        let quota_state = make_quota(&data_dir, quota_usage);

        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                data_dir,
                quota_usage: AtomicU64::new(quota_usage),
                quota_reserved: AtomicU64::new(0),
                quota_state,
                last_backup_at: RwLock::new(None),
                part_uploads: PartUploads::default(),
                index_validator: Mutex::new(None),
                repack_lock: Mutex::new(()),
                #[cfg(test)]
                repack_after_rename: Mutex::new(None),
            }),
        })
    }

    /// The conditional-GET record for `index`. Held across the rename in
    /// `PUT /index` and across the stat in a conditional `GET /index`, so a
    /// record always describes the last file the server itself put there.
    /// The guard is `!Send`: drop it before any `.await`.
    pub(crate) fn lock_index_validator(&self) -> MutexGuard<'_, Option<IndexValidator>> {
        self.inner
            .index_validator
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Held for the whole of one repack plan, so no repack observes another
    /// plan's new pack between its rename and that plan's end (when a failed
    /// plan's rollback may unlink it). Taken on a blocking thread; the guard
    /// is `!Send`: never hold it across an `.await`.
    pub(crate) fn lock_repack(&self) -> MutexGuard<'_, ()> {
        self.inner
            .repack_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Resolve a full file path within the repo, ensuring it stays within `data_dir`.
    pub(crate) fn file_path(&self, key: &str) -> Option<PathBuf> {
        if !is_valid_storage_key(key) {
            return None;
        }
        let trimmed = key.trim_matches('/');
        let path = if trimmed.is_empty() {
            self.inner.data_dir.clone()
        } else {
            self.inner.data_dir.join(trimmed)
        };
        if !path.starts_with(&self.inner.data_dir) {
            return None;
        }
        if !existing_ancestor_within(&path, &self.inner.data_dir) {
            return None;
        }
        Some(path)
    }

    /// [`Self::file_path`], refusing an invalid key with a 400 "invalid path".
    pub(crate) fn resolve(&self, key: &str) -> Result<PathBuf, ServerError> {
        self.file_path(key).ok_or_else(ServerError::invalid_path)
    }

    /// Lenient path resolution for cleanup/deletion. Performs path-traversal safety
    /// checks but does NOT enforce the strict repo key schema, allowing deletion of
    /// `.tmp.*` leftover files from interrupted PUTs.
    pub(crate) fn file_path_for_cleanup(&self, key: &str) -> Option<PathBuf> {
        if !is_safe_relative_path(key) {
            return None;
        }
        let trimmed = key.trim_matches('/');
        if trimmed.is_empty() {
            return None;
        }
        let path = self.inner.data_dir.join(trimmed);
        if !path.starts_with(&self.inner.data_dir) {
            return None;
        }
        if !existing_ancestor_within(&path, &self.inner.data_dir) {
            return None;
        }
        Some(path)
    }

    /// Get current effective quota limit in bytes. 0 = unlimited.
    pub(crate) fn quota_limit(&self) -> u64 {
        self.inner.quota_state.limit()
    }

    /// Get current committed quota usage.
    pub(crate) fn quota_used(&self) -> u64 {
        self.inner.quota_usage.load(Ordering::Relaxed)
    }

    /// Get current in-flight reserved bytes (uploads/repacks not yet committed).
    #[cfg(test)]
    pub(crate) fn quota_reserved(&self) -> u64 {
        self.inner.quota_reserved.load(Ordering::Relaxed)
    }

    /// Reserve `bytes` of quota headroom for an in-flight write.
    ///
    /// The predicate is `limit == 0 || used + reserved_after <= limit`, where
    /// `reserved_after` is the running total of all outstanding reservations
    /// plus `bytes`. On success returns an RAII [`QuotaReservation`] whose
    /// `Drop` releases any bytes not committed — so every failure path (write
    /// error, Content-Length mismatch, checksum mismatch, rename failure,
    /// panic) releases automatically without per-site cleanup.
    ///
    /// # Errors
    ///
    /// Returns `Err((used, limit))` when the reservation would exceed the quota,
    /// for composing a 413 response.
    ///
    /// Known residual: two concurrent same-key overwrites both reserve their
    /// full net size, so committed usage can transiently over-count until the
    /// next `rescan_usage()`. Over-counting is the safe direction (rejects
    /// rather than admits).
    pub(crate) fn try_reserve_quota(&self, bytes: u64) -> Result<QuotaReservation, (u64, u64)> {
        let limit = self.quota_limit();
        if limit == 0 {
            // Unlimited: track reserved bytes for accounting symmetry.
            self.inner
                .quota_reserved
                .fetch_add(bytes, Ordering::Relaxed);
            return Ok(QuotaReservation {
                state: self.clone(),
                remaining: bytes,
            });
        }
        let used = self.quota_used();
        let result = self.inner.quota_reserved.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |reserved| {
                let after = reserved.checked_add(bytes)?;
                (used.saturating_add(after) <= limit).then_some(after)
            },
        );
        match result {
            Ok(_) => Ok(QuotaReservation {
                state: self.clone(),
                remaining: bytes,
            }),
            Err(_) => Err((used, limit)),
        }
    }

    /// Update quota usage after a write.
    pub(crate) fn add_quota_usage(&self, bytes: u64) {
        self.inner.quota_usage.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Update quota usage after a delete.
    pub(crate) fn sub_quota_usage(&self, bytes: u64) {
        // Use fetch_update for saturating subtraction
        let _ =
            self.inner
                .quota_usage
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_sub(bytes))
                });
    }

    /// Record that a new snapshot was written (backup completed).
    pub(crate) fn record_backup(&self) {
        let mut ts = write_unpoisoned(&self.inner.last_backup_at, "last_backup_at");
        *ts = Some(Utc::now());

        // Corrects any drift accumulated from the reservation fast-path
        // (e.g. concurrent same-key overwrites).
        self.rescan_in_background();
    }

    /// Rescan committed usage, sweep aged temp debris and refresh the quota
    /// limit in the background (fire-and-forget). Called after every completed
    /// backup and from the periodic loop in `lib.rs`.
    pub(crate) fn rescan_in_background(&self) {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || rescan_usage(&inner));
    }
}

/// RAII quota reservation: holds bytes reserved in `quota_reserved` and, on
/// `Drop`, releases whatever has not been committed. Grown or committed as an
/// upload streams; see [`AppState::try_reserve_quota`].
pub(crate) struct QuotaReservation {
    state: AppState,
    /// Reserved bytes not yet committed to `quota_usage`.
    remaining: u64,
}

impl QuotaReservation {
    /// Reserved bytes not yet committed.
    pub(crate) fn remaining(&self) -> u64 {
        self.remaining
    }

    /// Reserve `bytes` more headroom (streaming uploads with no Content-Length).
    ///
    /// # Errors
    ///
    /// Returns `Err((used, limit))` when growing would exceed the quota.
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<(), (u64, u64)> {
        let limit = self.state.quota_limit();
        if limit == 0 {
            self.state
                .inner
                .quota_reserved
                .fetch_add(bytes, Ordering::Relaxed);
            self.remaining = self.remaining.saturating_add(bytes);
            return Ok(());
        }
        let used = self.state.quota_used();
        let result = self.state.inner.quota_reserved.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |reserved| {
                let after = reserved.checked_add(bytes)?;
                (used.saturating_add(after) <= limit).then_some(after)
            },
        );
        match result {
            Ok(_) => {
                self.remaining = self.remaining.saturating_add(bytes);
                Ok(())
            }
            Err(_) => Err((used, limit)),
        }
    }

    /// Commit `bytes` from the reservation into committed usage. Used for
    /// per-operation commits (repack) where the reservation outlives one unit.
    ///
    /// Ordering invariant: add to `quota_usage` *before* releasing from
    /// `quota_reserved`. The in-between state double-counts the bytes, so a
    /// concurrent reservation can only be falsely rejected (safe direction).
    /// The reverse order would leave the bytes invisible to both counters,
    /// letting a concurrent reservation overrun the limit.
    pub(crate) fn commit_partial(&mut self, bytes: u64) {
        let bytes = bytes.min(self.remaining);
        self.state.add_quota_usage(bytes);
        self.release_reserved(bytes);
        self.remaining -= bytes;
    }

    /// Commit all remaining reserved bytes into committed usage.
    /// Same ordering invariant as [`Self::commit_partial`].
    pub(crate) fn commit(mut self) {
        let bytes = self.remaining;
        self.state.add_quota_usage(bytes);
        self.release_reserved(bytes);
        self.remaining = 0;
    }

    /// Release `bytes` from `quota_reserved`, saturating at zero.
    fn release_reserved(&self, bytes: u64) {
        let _ = self.state.inner.quota_reserved.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |reserved| Some(reserved.saturating_sub(bytes)),
        );
    }
}

impl Drop for QuotaReservation {
    fn drop(&mut self) {
        if self.remaining > 0 {
            self.release_reserved(self.remaining);
            self.remaining = 0;
        }
    }
}

/// Rescan committed usage from disk (sweeping aged temp debris) and refresh
/// the quota limit. **Blocking** — call via `spawn_blocking`. In-flight
/// reservations live in `quota_reserved`, so overwriting `quota_usage` here
/// cannot clobber them.
pub(crate) fn rescan_usage(inner: &AppStateInner) {
    let (usage, _) = scan_usage(&inner.data_dir, Some(TEMP_DEBRIS_MAX_AGE));
    inner.quota_usage.store(usage, Ordering::Relaxed);
    inner.quota_state.refresh(usage);
}

fn existing_ancestor_within(path: &Path, base: &Path) -> bool {
    let mut cursor = Some(path);
    while let Some(candidate) = cursor {
        if candidate.exists() {
            return candidate
                .canonicalize()
                .is_ok_and(|canon| canon.starts_with(base));
        }
        cursor = candidate.parent();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_single_file_keys() {
        assert!(is_valid_storage_key("config"));
        assert!(is_valid_storage_key("index"));
        assert!(is_valid_storage_key("index.gen"));
        assert!(is_valid_storage_key("index.d"));
        assert!(is_valid_storage_key("index.d/"));
        assert!(is_valid_storage_key(&format!(
            "index.d/{}",
            "0f".repeat(32)
        )));
        assert!(!is_valid_storage_key(&format!(
            "index.d/{}",
            "0F".repeat(32)
        )));
        assert!(!is_valid_storage_key("index.d/abc"));
        assert!(!is_valid_storage_key(&format!(
            "index.d/{}/x",
            "0f".repeat(32)
        )));
        assert!(!is_valid_storage_key("manifest"));
        assert!(is_valid_storage_key("index.h/12"));
        assert!(!is_valid_storage_key("index.h/012"));
        assert!(is_valid_storage_key(&format!(
            "packmaps/{}",
            "0f".repeat(32)
        )));
        assert!(!is_valid_storage_key(&format!(
            "packmaps/{}",
            "0F".repeat(32)
        )));
    }

    #[test]
    fn valid_directory_keys() {
        assert!(is_valid_storage_key("sessions/abc123.json"));
        // A rotated session marker (`<id>.<n>.json`).
        assert!(is_valid_storage_key("sessions/abc123.7.json"));
        // Per-session pending index journal (co-located with session marker)
        assert!(is_valid_storage_key("sessions/abc123.index"));
        // Legacy pending_index directory (backward compat)
        assert!(is_valid_storage_key("pending_index/session123"));
        assert!(is_valid_storage_key("index.h"));
        assert!(is_valid_storage_key("index.h/"));
        assert!(is_valid_storage_key("packmaps/"));
    }

    #[test]
    fn rejects_unknown_top_level_keys() {
        assert!(!is_valid_storage_key("unknown"));
    }

    #[test]
    fn rejects_temp_named_keys() {
        // Temp names must never be valid committed keys: append-only mode
        // allows deleting them, so a PUT-able temp-named object would be
        // deletable committed data.
        assert!(!is_valid_storage_key("snapshots/.tmp.evil.1"));
        assert!(!is_valid_storage_key("keys/.tmp.repokey.0"));
        assert!(!is_valid_storage_key("snapshots/.repack_tmp.3"));
        assert!(!is_valid_storage_key(".tmp.config.0"));
        // Trailing slashes are trimmed during path resolution, so they must
        // not smuggle a temp name past this check.
        assert!(!is_valid_storage_key("snapshots/.tmp.evil.1/"));
    }

    fn test_state(quota: u64) -> (AppState, tempfile::TempDir) {
        use crate::config::ServerSection;
        use crate::quota::{QuotaSource, QuotaState};

        let tmp = tempfile::tempdir().expect("create tempdir");
        let data_dir = tmp.path().to_path_buf();
        let (source, limit) = if quota > 0 {
            (QuotaSource::Explicit, quota)
        } else {
            (QuotaSource::Unlimited, 0)
        };
        let quota_state = QuotaState::new(source, limit, true, data_dir.clone());
        let config = ServerSection {
            data_dir: data_dir.to_string_lossy().into_owned(),
            token: "t".to_string(),
            ..Default::default()
        };
        (AppState::new_with_quota(config, quota_state).unwrap(), tmp)
    }

    /// A segmented-index repository must not stop the server from starting.
    #[test]
    fn index_object_dir_is_an_expected_entry() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("index.d")).unwrap();
        std::fs::write(tmp.path().join("index"), b"h").unwrap();
        assert!(unexpected_entries(tmp.path()).is_empty());
    }

    /// Neither do the format-v6 directories.
    #[test]
    fn v6_dirs_are_expected_entries() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("index.h")).unwrap();
        std::fs::create_dir_all(tmp.path().join("packmaps")).unwrap();
        assert!(unexpected_entries(tmp.path()).is_empty());
    }

    /// Nor does a `manifest` left by vykar 0.11 and earlier; an unknown
    /// name next to it is still flagged.
    #[test]
    fn legacy_manifest_is_an_expected_entry() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("manifest"), b"m").unwrap();
        std::fs::write(tmp.path().join("config"), b"c").unwrap();
        assert!(unexpected_entries(tmp.path()).is_empty());
        std::fs::write(tmp.path().join("unknown"), b"u").unwrap();
        assert_eq!(unexpected_entries(tmp.path()), vec!["unknown"]);
    }

    #[test]
    fn rescan_usage_corrects_drift() {
        let (state, tmp) = test_state(0);
        // Put a file of known size on disk (bypassing the write path).
        std::fs::write(tmp.path().join("config"), vec![0u8; 4096]).unwrap();

        // Seed drift: usage reads far higher than what is actually on disk.
        state.add_quota_usage(9999);
        assert_eq!(state.quota_used(), 9999);

        rescan_usage(&state.inner);
        assert_eq!(state.quota_used(), 4096, "usage should match on-disk size");
    }

    /// Write-mode handle for both steps: Windows `SetFileTime` needs
    /// `FILE_WRITE_ATTRIBUTES`, which a read-only handle lacks.
    fn write_aged_temp(path: &Path, len: usize) {
        use std::io::Write;
        let mut f = std::fs::File::create(path).unwrap();
        f.write_all(&vec![0u8; len]).unwrap();
        f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(25 * 3600))
            .unwrap();
    }

    #[test]
    fn startup_scan_sweeps_aged_temp_debris() {
        use crate::config::ServerSection;
        use crate::quota::{QuotaSource, QuotaState};

        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("packs/ab")).unwrap();
        std::fs::write(tmp.path().join("config"), vec![0u8; 100]).unwrap();
        let debris = tmp.path().join("packs/ab/.tmp.deadbeef.3");
        write_aged_temp(&debris, 4096);

        let quota_state =
            QuotaState::new(QuotaSource::Unlimited, 0, true, tmp.path().to_path_buf());
        let config = ServerSection {
            data_dir: tmp.path().to_string_lossy().into_owned(),
            token: "t".to_string(),
            ..Default::default()
        };
        let state = AppState::new_with_quota(config, quota_state).unwrap();

        assert!(!debris.exists(), "startup sweep removes aged debris");
        assert_eq!(state.quota_used(), 100, "swept bytes excluded from usage");
    }

    /// An unrelated file in the data directory refuses startup with an error
    /// instead of exiting the process, before the startup sweep touches
    /// anything.
    #[test]
    fn unexpected_entry_refuses_startup() {
        use crate::quota::{QuotaSource, QuotaState};

        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("packs/ab")).unwrap();
        std::fs::write(tmp.path().join("config"), b"c").unwrap();
        std::fs::write(tmp.path().join("unknown"), b"u").unwrap();
        let debris = tmp.path().join("packs/ab/.tmp.deadbeef.3");
        write_aged_temp(&debris, 4096);

        let quota_state =
            QuotaState::new(QuotaSource::Unlimited, 0, true, tmp.path().to_path_buf());
        let config = ServerSection {
            data_dir: tmp.path().to_string_lossy().into_owned(),
            token: "t".to_string(),
            ..Default::default()
        };
        let Err(err) = AppState::new_with_quota(config, quota_state) else {
            panic!("startup must refuse an unexpected entry");
        };
        let StartupError::UnexpectedEntries { path, entries } = &err else {
            panic!("wrong error: {err}");
        };
        assert_eq!(entries, &["unknown".to_string()]);
        assert_eq!(path, &tmp.path().canonicalize().unwrap());
        assert_eq!(
            err.to_string(),
            format!(
                "data directory '{}' contains unexpected entries: unknown\n\
                 The data directory must contain only repository files. \
                 Remove unrelated files or choose a different --data-dir.",
                path.display()
            )
        );
        assert!(debris.exists(), "a refused directory is not swept");
    }

    #[test]
    fn rescan_sweeps_aged_temp_debris() {
        let (state, tmp) = test_state(0);
        std::fs::write(tmp.path().join("config"), vec![0u8; 100]).unwrap();
        let debris = tmp.path().join(".tmp.index.9");
        write_aged_temp(&debris, 4096);

        rescan_usage(&state.inner);

        assert!(!debris.exists(), "rescan removes aged debris");
        assert_eq!(state.quota_used(), 100);
    }

    #[test]
    fn reservation_release_on_drop() {
        let (state, _tmp) = test_state(1000);
        {
            let _res = state.try_reserve_quota(600).expect("reserve 600");
            assert_eq!(state.quota_reserved(), 600);
        }
        assert_eq!(state.quota_reserved(), 0, "drop releases reservation");
        assert_eq!(state.quota_used(), 0, "drop does not commit");
    }

    #[test]
    fn reservation_commit_moves_to_usage() {
        let (state, _tmp) = test_state(1000);
        let res = state.try_reserve_quota(600).expect("reserve 600");
        res.commit();
        assert_eq!(state.quota_reserved(), 0);
        assert_eq!(state.quota_used(), 600);
    }

    #[test]
    fn reservation_rejects_over_limit() {
        let (state, _tmp) = test_state(1000);
        let _res = state.try_reserve_quota(700).expect("reserve 700");
        let Err(err) = state.try_reserve_quota(700) else {
            panic!("second reservation should exceed limit");
        };
        assert_eq!(err, (0, 1000), "second reservation exceeds limit");
        assert_eq!(state.quota_reserved(), 700, "failed reserve adds nothing");
    }
}
