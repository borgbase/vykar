//! Re-reading what a [`Repo`] holds in memory: the snapshot list (re-listed or
//! persisted to the local cache) and the reset between commands on one handle.

use tracing::warn;

use super::Repo;
use super::index_store;
use super::manifest::Manifest;
use super::snapshot_cache;
use vykar_types::error::Result;

impl Repo {
    /// Persist the local snapshot list cache from the current in-memory
    /// manifest.
    ///
    /// Commit, delete and prune mutate `manifest.snapshots` in memory but do
    /// not touch the persisted `snapshot_list` cache; without this the cache
    /// only self-heals on the next `open()` (the remote-list retain drops
    /// removed entries, and added ones are re-downloaded). Calling this after
    /// a mutation keeps the local cache consistent immediately.
    ///
    /// Best-effort: failures are warned and swallowed, matching
    /// `refresh_snapshot_cache`'s save behavior — a stale cache is corrected on
    /// the next open and never affects correctness.
    pub fn persist_snapshot_cache_from_manifest(&self) {
        let mut cache = snapshot_cache::SnapshotListCache::default();
        for entry in &self.manifest.snapshots {
            cache.entries.insert(entry.id.to_hex(), entry.clone());
        }
        if let Err(e) = cache.save(
            &self.config.id,
            self.crypto.as_ref(),
            self.cache_dir_override.as_deref(),
        ) {
            warn!("failed to persist snapshot list cache after mutation: {e}");
        }
    }

    /// Re-list snapshots/ and rebuild the in-memory manifest. `check` calls
    /// it before a pass (and repair before planning), so it judges the
    /// snapshots storage holds now.
    pub fn refresh_snapshot_list(&mut self) -> Result<()> {
        // Strict I/O: fail on GET errors so a transient failure can't hide a
        // snapshot from that check or repair.
        let refresh = snapshot_cache::refresh_snapshot_cache(
            self.storage.as_ref(),
            self.crypto.as_ref(),
            &self.config.id,
            self.cache_dir_override.as_deref(),
            true, // strict_io: true — no snapshot hidden from check or repair
        )?;
        self.apply_snapshot_refresh(refresh);
        Ok(())
    }

    /// Bring a handle that ran a command back to the state an open leaves,
    /// for the next command on the same handle (the cycle's session): index
    /// edits discarded and the index unloaded, the per-run write state
    /// reset, the snapshot list re-read resiliently (as an open: an
    /// unreadable snapshot is skipped into `skipped_snapshots`), then the
    /// head read again (after the listing, as an open) for `index_head` and
    /// `index_generation`. Not for a handle opened for an upgrade.
    ///
    /// Kept as the open set them: storage, crypto, `config` and `format`
    /// (each maintenance session re-reads `config` and refuses a changed
    /// identity or format), `key_blob` (re-reading it would need the
    /// passphrase; a key rewrapped meanwhile makes a later check report the
    /// stored copies as foreign, as it would within one long check),
    /// `repo_url`, `cache_dir_override`, `tree_cache`, `commit_mode` (each
    /// maintenance session re-reads the mode and drops a changed one),
    /// `single_writer_reason` (set only by init), the file cache and its
    /// bookkeeping (not loaded by a maintenance open, and only a backup
    /// writes it), and the test and policy knobs (`fold_policy`,
    /// `index_gc_grace`, `exclusive_check_reuse`, `pack_grace`,
    /// `segment_grace`). The destructure at the top lists every field as
    /// reset or kept.
    pub(crate) fn reset_for_next_command(&mut self) -> Result<()> {
        debug_assert!(!self.format.is_upgrade_only());
        // Every field, so a new one fails to compile until it is sorted
        // into one of the two groups (and reset below when it is per-run).
        let Repo {
            // Reset below.
            manifest: _,
            skipped_snapshots: _,
            chunk_index: _,
            relocation: _,
            index_dirty: _,
            store_time: _,
            live_sessions: _,
            segment_ages: _,
            fold_requested: _,
            created_head: _,
            pending_sweep: _,
            host_env: _,
            index_generation: _,
            index_head: _,
            // Kept as the open set them (see above).
            storage: _,
            crypto: _,
            config: _,
            format: _,
            key_blob: _,
            repo_url: _,
            cache_dir_override: _,
            tree_cache: _,
            commit_mode: _,
            single_writer_reason: _,
            file_cache: _,
            file_cache_dirty: _,
            file_cache_stamp: _,
            file_cache_written: _,
            file_cache_dropped: _,
            fold_policy: _,
            index_gc_grace: _,
            exclusive_check_reuse: _,
            pack_grace: _,
            segment_grace: _,
        } = self;
        self.discard_index_edits();
        // Frees the previous command's index before the next one loads its own.
        self.clear_chunk_index();
        self.clear_session_state();
        self.fold_requested = super::index_write::FoldRequest::None;
        self.created_head = None;
        self.pending_sweep = None;
        self.host_env = self.host_env.for_new_run();
        let refresh = snapshot_cache::refresh_snapshot_cache(
            self.storage.as_ref(),
            self.crypto.as_ref(),
            &self.config.id,
            self.cache_dir_override.as_deref(),
            false, // strict_io: false — resilient, as an open
        )?;
        self.apply_snapshot_refresh(refresh);
        let head = index_store::fetch_head(self.storage.as_ref(), self.crypto.as_ref())?;
        self.index_generation = head.generation;
        self.index_head = Some(head);
        Ok(())
    }

    /// Replace the in-memory manifest with a fresh snapshot listing.
    pub(super) fn apply_snapshot_refresh(&mut self, refresh: snapshot_cache::SnapshotRefresh) {
        self.skipped_snapshots = refresh.skipped;
        self.manifest = Manifest::from_snapshot_entries(refresh.entries);
    }
}
