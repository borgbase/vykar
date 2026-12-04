//! Loading the chunk index into a [`Repo`]: syncing the in-memory index to a head
//! (the repository's own objects first, then the local cache files) and installing it.

use tracing::debug;

use super::Repo;
use super::index_store::{self, CacheLocation, SyncedIndex};
use crate::index::LiveIndex;
use crate::index::head::IndexHead;
use vykar_crypto::CryptoEngine;
use vykar_types::error::{Result, VykarError};

impl Repo {
    /// Load the index for the snapshot view already captured at open.
    pub(crate) fn load_chunk_index_for_snapshot_view(&mut self) -> Result<()> {
        // Open reads the head after listing snapshots, so it covers the
        // whole view. Sync re-reads it if a fold has removed an object.
        let synced = self.sync_index(self.index_head.clone(), true)?;
        self.install_synced_index(synced);
        Ok(())
    }

    /// Load the chunk index from storage, ignoring the local chunk tables.
    /// Use this for operations like `check` that must verify what's
    /// actually in the remote repository: every object of the chain is
    /// fetched and verified. The head is kept for later writes.
    pub fn load_chunk_index_uncached(&mut self) -> Result<()> {
        let synced = self.sync_index(None, false)?;
        self.install_synced_index(synced);
        Ok(())
    }

    /// Load the chunk index as storage holds it now. For maintenance
    /// operations: in an exclusive session nothing else changes it until the
    /// session ends; in a maintenance session other writers may move the head,
    /// and every write of the session checks for that
    /// (`RepoWriter::persist_maintenance`). Replaces any index loaded at open.
    pub(crate) fn load_latest_chunk_index(&mut self) -> Result<()> {
        debug_assert!(!self.index_dirty);
        let start = std::time::Instant::now();
        let synced = self.sync_index(None, true)?;
        let source = synced.source;
        self.install_synced_index(synced);
        debug!(
            ?source,
            generation = self.index_generation,
            entries = self.chunk_index.len(),
            elapsed_ms = start.elapsed().as_millis() as u64,
            "index loaded at the latest head"
        );
        Ok(())
    }

    /// Bring an index to `head`, or to a freshly read head: the
    /// repository's own index first, then the local files of the cache dir.
    /// `use_local: false` ignores and leaves alone the local files (the
    /// table lives in a temp file), so every object the head names is
    /// fetched and verified.
    pub(super) fn sync_index(
        &mut self,
        head: Option<IndexHead>,
        use_local: bool,
    ) -> Result<SyncedIndex> {
        self.sync_index_gated(head, use_local, &mut || {})
    }

    /// [`Self::sync_index`], calling `before_apply` as
    /// [`index_store::sync_index_gated`] does.
    pub(super) fn sync_index_gated(
        &mut self,
        head: Option<IndexHead>,
        use_local: bool,
        before_apply: &mut dyn FnMut(),
    ) -> Result<SyncedIndex> {
        let head = match head {
            Some(head) => head,
            None => index_store::fetch_head(self.storage.as_ref(), self.crypto.as_ref())?,
        };
        let dir = use_local.then(|| self.cache_dir()).flatten();
        let location = CacheLocation {
            dir: dir.as_deref(),
            live: use_local.then_some(&self.chunk_index),
            use_local,
        };
        let start = std::time::Instant::now();
        // The time spent in `before_apply` is not the sync's.
        let mut gated = std::time::Duration::ZERO;
        let mut gate = || {
            let t = std::time::Instant::now();
            before_apply();
            gated += t.elapsed();
        };
        let synced = index_store::sync_index_gated(
            self.storage.as_ref(),
            self.crypto.as_ref(),
            head,
            location,
            self.request_width(),
            &mut gate,
        )
        .map_err(|e| match e {
            VykarError::InvalidFormat(msg) => VykarError::InvalidFormat(format!(
                "{msg}; `vykar check --repair` rebuilds the index from what can still be \
                 read and may remove snapshots whose data it then cannot locate (run it \
                 with `--dry-run` first to see which)"
            )),
            e => e,
        })?;
        debug!(
            source = ?synced.source,
            entries = synced.index.len(),
            segments = synced.head.segments.len(),
            elapsed_ms = start.elapsed().saturating_sub(gated).as_millis() as u64,
            "index cache synced to head"
        );
        Ok(synced)
    }

    /// Make a synced index the in-memory index.
    pub(super) fn install_synced_index(&mut self, synced: SyncedIndex) {
        self.chunk_index = synced.index;
        self.relocation.clear();
        self.index_generation = synced.head.generation;
        self.index_head = Some(synced.head);
    }

    /// Independent read-only requests worth issuing at once against this
    /// repository's backend (journal recovery's pack lookups, commit-time
    /// pack verification, item-stream range reads). At least 1.
    pub(super) fn request_width(&self) -> usize {
        self.storage.profile().request_width.max(1)
    }

    /// Download the index at a freshly read head (its base into a temp-file
    /// table, its segments applied), using only the storage and crypto
    /// handles, for readers that cannot borrow the repository. Does not touch
    /// the repository's own index or the local files.
    pub(crate) fn fetch_full_index(
        storage: &dyn vykar_storage::StorageBackend,
        crypto: &dyn CryptoEngine,
    ) -> Result<LiveIndex> {
        let head = index_store::fetch_head(storage, crypto)?;
        let location = CacheLocation {
            dir: None,
            live: None,
            use_local: false,
        };
        let width = storage.profile().request_width.max(1);
        let synced = index_store::sync_index(storage, crypto, head, location, width)?;
        Ok(synced.index)
    }
}
