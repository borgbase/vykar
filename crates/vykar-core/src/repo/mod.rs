pub(crate) mod ages;
pub(crate) mod blob_read;
pub(crate) mod bounded;
pub(crate) mod coalesce;
pub mod control;
pub(crate) mod existing_pack;
pub mod file_cache;
pub mod format;
pub mod host_env;
pub mod identity;
pub(crate) mod journal_recovery;
pub mod manifest;
pub(crate) mod memory_budget;
pub mod pack;
pub mod pack_map;
pub mod pack_trailer;
pub(crate) mod session_chunks;
pub(crate) mod session_journal;
pub mod sessions;
pub mod snapshot_cache;
pub(crate) mod tree_cache;
mod upload_queue;
pub(crate) mod write_session;

mod commit;
pub(crate) use commit::needs_recheck;
mod commit_machine;
pub(crate) use commit_machine::{BackupCommit, Committed, HEAD_CREATE_ATTEMPTS, retry_delay};
mod config;
use config::MAP_CONFIG_VERSION;
pub use config::{
    DecodedConfig, EncryptionMode, KNOWN_CONFIG_FEATURES, LegacyRepoConfig, MULTI_WRITER_FEATURE,
    PLAINTEXT_MODE_REFUSAL, RepoConfig, RepoFormat, UNENCRYPTED_REPOSITORY_REFUSAL,
};
pub(crate) use config::{MAX_PACK_SIZE_LIMIT, default_max_pack_size, default_min_pack_size};
mod file_cache_save;
#[cfg(test)]
pub(crate) use file_cache_save::FileCacheSave;
mod index_load;
pub(crate) mod index_rebuild;
pub(crate) mod index_store;
pub(crate) mod index_write;
mod key;
mod legacy_lock;
pub(crate) use legacy_lock::LegacyUpgradeLock;
pub(crate) mod machine;
mod open;
#[cfg(test)]
pub(crate) use open::FILE_CACHE_JOINED_AT_INDEX_GATE;
pub use open::{InitOptions, OpenOptions, OpenRequest};
pub(crate) mod pack_listing;
mod pack_lookup;
mod pack_recovery;
mod pack_verify;
mod publish_machine;
pub use host_env::{Clock, HostEnv, HostIdentity, StopSignal, SystemClock};
pub use index_rebuild::{RebuildCounts, UncoveredPack};
pub use index_write::{IndexLoss, IndexRecovery, RepairIndexLoad};
pub(crate) use key::KeyMemo;
#[cfg(test)]
pub(crate) use key::key_derivations;
pub use key::{LoadedKey, select_repository_key};
#[cfg(any(test, feature = "testing"))]
pub use open::{count_repo_opens, with_cheap_kdf};
mod read;
mod repo_state;
pub(crate) use read::TreeChunkSource;
pub(crate) mod relocate;
pub use memory_budget::PackPolicy;
pub use write_session::WriteSessionOptions;
mod upgrade;
pub use upgrade::{UpgradeOutcome, WriterModeReport};
pub(crate) mod write_check;
mod writer;
pub(crate) mod writer_mode;
pub use write_session::WriteSession;
pub(crate) use write_session::{
    ChunkInput, ExistingAt, ExistingChunk, PreparedChunk, StoredChunk, WorkerChunk,
    pack_chunk_data, packed_chunk_bound,
};
pub use writer::RepoWriter;
pub(crate) use writer::{Fence, FenceFn};
pub use writer_mode::WriterMode;

use std::path::PathBuf;
use std::sync::Arc;

pub use crate::chunker::ChunkerParams;
use crate::index::LiveIndex;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};
use vykar_types::hash::HashAlgorithm;

use self::file_cache::FileCache;
use self::manifest::Manifest;
use vykar_types::snapshot_id::SnapshotId;

const INDEX_OBJECT_CONTEXT: &[u8] = b"index";

/// The first vykar-server release that serves format v6 (the segmented
/// index and the `index.h/` and `packmaps/` keys), named in the refusals
/// of `init` and `vykar upgrade` for an older server.
pub(crate) const MIN_V6_SERVER_RELEASE: &str = "0.30";

/// The repository key, stored twice.
///
/// Both objects hold the **same serialized bytes**, not two independent wraps:
/// a second `MasterKey::to_encrypted` would pick a fresh salt and nonce, and
/// being able to compare the two copies byte-for-byte is the entire point.
/// Neither is ever rewritten in place on a read path — `check --repair` heals
/// a damaged copy, visibly.
pub const KEY_PRIMARY: &str = "keys/repokey";
/// The redundant copy of [`KEY_PRIMARY`]. Absent on repositories created
/// before redundancy existed, until an open backfills it.
pub const KEY_SECONDARY: &str = "keys/repokey.2";

/// GET the stored `config` ([`vykar_protocol::CONFIG_KEY`]).
///
/// # Errors
///
/// A failed GET; `RepoNotFound("config not found")` when it is missing.
pub(crate) fn read_stored_config(storage: &dyn StorageBackend) -> Result<Vec<u8>> {
    found_config(storage.get(vykar_protocol::CONFIG_KEY))
}

/// The result of a GET of `config`, a missing one refused as
/// `RepoNotFound("config not found")`.
fn found_config(get: Result<Option<Vec<u8>>>) -> Result<Vec<u8>> {
    get?.ok_or_else(|| VykarError::RepoNotFound("config not found".into()))
}

/// What the two key copies looked like when the repository was opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyCopyState {
    /// Both copies present and byte-identical.
    Matched,
    /// Exactly one copy was usable. `missing` names the other — either absent,
    /// or present but unreadable. An absent copy is backfilled best-effort;
    /// an unreadable one may be intact and is never overwritten.
    OneMissing { missing: &'static str },
    /// The copies differ. `good` was established as this repository's key;
    /// `bad` was not. Deliberately not self-healed at open: rewriting a key
    /// file is an overwrite, which append-only servers refuse outright, and
    /// silently overwriting a key on a read path is the wrong default anyway.
    Divergent {
        good: &'static str,
        bad: &'static str,
    },
}

/// A handle to an opened repository.
pub struct Repo {
    storage: Arc<dyn StorageBackend>,
    crypto: Arc<dyn CryptoEngine>,
    manifest: Manifest,
    /// Snapshots present under `snapshots/` that could not be read into the
    /// manifest. Non-empty means `manifest` is an incomplete view of the
    /// repository — see [`Repo::skipped_snapshots`].
    skipped_snapshots: Vec<snapshot_cache::SkippedSnapshot>,
    /// The chunk index: the mapped table of the loaded state plus this
    /// process's edits. Not loaded (empty) until a load or write.
    chunk_index: LiveIndex,
    config: RepoConfig,
    /// Resolved once from `config.version` at init/open. Every downstream
    /// caller asks the repository rather than re-inspecting the integer.
    format: RepoFormat,
    file_cache: FileCache,
    /// The generation of the loaded head; 0 when there is no head.
    index_generation: u64,
    /// Whether the chunk index has been modified since last persist.
    index_dirty: bool,
    /// Whether the file cache has been modified since last persist.
    file_cache_dirty: bool,
    /// The on-disk file cache as this handle loaded or last saved it; a
    /// different file at save time means another process saved since.
    file_cache_stamp: Option<file_cache::FileCacheStamp>,
    /// Section keys this handle wrote into `file_cache` since its last save.
    file_cache_written: std::collections::BTreeSet<String>,
    /// Anchors of the sections this handle invalidated since its last save.
    file_cache_dropped: std::collections::HashSet<SnapshotId>,
    /// Override for the cache directory root (from config `cache_dir`).
    cache_dir_override: Option<PathBuf>,
    /// Local tree-chunk cache; None without a cache dir.
    tree_cache: Option<tree_cache::TreeChunkCache>,
    /// Clock and identity of this client; see [`host_env`].
    host_env: HostEnv,
    /// The key-copy bytes that actually unwrapped at open. `check` compares
    /// the stored objects against these instead of unwrapping again, which
    /// would cost another Argon2id derivation and need the passphrase threaded
    /// into the scan.
    key_blob: Vec<u8>,
    /// The head the in-memory state was loaded from (or written as). `None`
    /// on a handle opened for the upgrade, and while `check --repair`
    /// rebuilds the index.
    index_head: Option<crate::index::head::IndexHead>,
    /// When chains are folded into a new base.
    fold_policy: index_write::FoldPolicy,
    /// What fold the next index write was asked for.
    fold_requested: index_write::FoldRequest,
    /// The last head generation this handle created: the index garbage
    /// collection runs only right after its caller created the latest head
    /// (`index_store::collect_index_garbage`'s precondition).
    created_head: Option<u64>,
    /// The repository URL the open or init was given
    /// (`OpenOptions::repo_url`, `InitOptions::url`); only for messages.
    repo_url: Option<String>,
    /// Set by init when it recorded single-writer: the init-time check's
    /// verdict.
    single_writer_reason: Option<String>,
    /// The mode this handle commits in, decided once (`Self::commit_mode`);
    /// `None` until a writer asked, or after the mode changed.
    commit_mode: Option<WriterMode>,
    /// What the next index write records in the head's `sweep`; consumed by it.
    pending_sweep: Option<index_write::PendingSweep>,
    /// Graces of `collect_index_garbage`: `IndexGcGrace::DEFAULT`; tests
    /// lower them.
    index_gc_grace: index_store::IndexGcGrace,
    /// "Now" on the store's clock as the run's session read it (a
    /// maintenance or exclusive session's marker mtime in its listing, a
    /// backup's at its pre-head listing), for the ages the run judges.
    /// `None` outside a run or without mtimes.
    store_time: Option<vykar_storage::StoreNow>,
    /// How long one EXISTS of an exclusive session's marker vouches for it
    /// (`sessions::EXCLUSIVE_CHECK_REUSE`); tests lower it.
    exclusive_check_reuse: std::time::Duration,
    /// The sessions a maintenance run found live, for compact's horizon (an
    /// exclusive session's registration finds none, or refuses); `None`
    /// outside a run.
    live_sessions: Option<Vec<sessions::LiveSession>>,
    /// Orphan packs younger than this are kept: `ages::T_PACK`; tests lower it
    /// (zero turns the guard off, so a test double without mtimes deletes).
    pack_grace: std::time::Duration,
    /// Backup segments younger than this keep their entries from a sweep and
    /// stay out of a fold: `ages::T_PACK`; tests lower it (zero: every
    /// segment is old, the write's own included).
    segment_grace: std::time::Duration,
    /// The ages of `index.d/` objects, listed at most once per run;
    /// cleared with the session state.
    segment_ages: Option<ages::SegmentAges>,
    /// The latest index a relocation loaded, see [`relocate`].
    relocation: relocate::RelocationCache,
}

impl Repo {
    /// Clock and identity of this client.
    pub fn host_env(&self) -> &HostEnv {
        &self.host_env
    }

    /// Replace the environment, e.g. on a handle from `Repo::init`.
    pub fn set_host_env(&mut self, env: HostEnv) {
        self.host_env = env;
    }

    /// The key blob that unwrapped at open.
    pub fn key_blob(&self) -> &[u8] {
        &self.key_blob
    }

    /// Mark the file cache as needing persistence on the next `save_state()`.
    pub fn mark_file_cache_dirty(&mut self) {
        self.file_cache_dirty = true;
    }

    /// The repository layout format, resolved at open time.
    pub fn format(&self) -> RepoFormat {
        self.format
    }

    /// The storage backend of this repository.
    pub fn storage(&self) -> &Arc<dyn StorageBackend> {
        &self.storage
    }

    /// The crypto engine (key material) of this repository.
    pub fn crypto(&self) -> &Arc<dyn CryptoEngine> {
        &self.crypto
    }

    /// The repository's config as opened (or as the upgrade switched it).
    pub fn config(&self) -> &RepoConfig {
        &self.config
    }

    /// Tests: replace the storage (a recorder, a fault injector).
    #[cfg(test)]
    pub(crate) fn set_storage_for_test(&mut self, storage: Arc<dyn StorageBackend>) {
        self.storage = storage;
    }

    /// Replace the backend this handle uses; returns the previous one. An
    /// exclusive session wraps the backend in a write check for its run
    /// (`commands::util::with_exclusive_session`). Callers restore the
    /// previous backend after.
    pub(crate) fn swap_storage(
        &mut self,
        storage: Arc<dyn StorageBackend>,
    ) -> Arc<dyn StorageBackend> {
        std::mem::replace(&mut self.storage, storage)
    }

    /// Tests: replace the crypto engine.
    #[cfg(test)]
    pub(crate) fn set_crypto_for_test(&mut self, crypto: Arc<dyn CryptoEngine>) {
        self.crypto = crypto;
    }

    /// The content-digest algorithm this repository's chunk IDs and pack IDs
    /// use. Implied by the format version and fixed for the repository's life.
    pub fn content_hash(&self) -> HashAlgorithm {
        self.format.chunk_hash()
    }

    // ----- Accessors for private fields -----

    /// The generation of the loaded head (0: none).
    pub fn index_generation(&self) -> u64 {
        self.index_generation
    }

    /// Tests: whether the chunk index has edits not yet persisted.
    #[cfg(test)]
    pub(crate) fn index_dirty(&self) -> bool {
        self.index_dirty
    }
    /// Read-only access to the manifest.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Snapshots that exist under `snapshots/` but could not be read into the
    /// manifest — most commonly because they were written by a newer vykar.
    ///
    /// A non-empty result means [`Repo::manifest`] is an **incomplete**
    /// view of the repository. Callers that show a snapshot list to a user must
    /// surface this rather than rendering a silently truncated list.
    pub fn skipped_snapshots(&self) -> &[snapshot_cache::SkippedSnapshot] {
        &self.skipped_snapshots
    }

    /// Mutable access to the manifest (in-memory only, never persisted to storage).
    pub fn manifest_mut(&mut self) -> &mut Manifest {
        &mut self.manifest
    }

    /// Read-only access to the chunk index.
    pub fn chunk_index(&self) -> &LiveIndex {
        &self.chunk_index
    }

    /// The local tree-chunk cache, if this host has a cache dir.
    pub(crate) fn tree_cache(&self) -> Option<&tree_cache::TreeChunkCache> {
        self.tree_cache.as_ref()
    }

    /// Tests: replace or disable the tree-chunk cache.
    #[cfg(test)]
    pub(crate) fn set_tree_cache(&mut self, cache: Option<tree_cache::TreeChunkCache>) {
        self.tree_cache = cache;
    }

    /// Drop this process's unpersisted edits of the chunk index: it is its
    /// loaded table again, and not dirty.
    pub(crate) fn discard_index_edits(&mut self) {
        self.chunk_index.discard_edits();
        self.index_dirty = false;
    }

    /// Drop the chunk index (unmaps its table, frees its edits) and the
    /// index a relocation loaded (a later relocation loads one again).
    /// Does not mark dirty — intended for memory optimization (e.g. restore).
    pub fn clear_chunk_index(&mut self) {
        self.chunk_index = LiveIndex::empty();
        self.relocation.clear();
    }

    /// Read-only access to the file cache.
    pub fn file_cache(&self) -> &FileCache {
        &self.file_cache
    }

    /// Mutable access to the file cache (for invalidation, section setup).
    pub fn file_cache_mut(&mut self) -> &mut FileCache {
        &mut self.file_cache
    }

    /// Temporarily take the file cache out of the repository.
    /// Does not mark dirty — use `restore_file_cache` to put it back,
    /// or `set_file_cache` to replace it (which marks dirty).
    pub fn take_file_cache(&mut self) -> FileCache {
        std::mem::take(&mut self.file_cache)
    }

    /// Put a previously-taken file cache back without marking dirty.
    pub fn restore_file_cache(&mut self, cache: FileCache) {
        self.file_cache = cache;
    }

    /// Replace the file cache and mark it dirty.
    pub fn set_file_cache(&mut self, cache: FileCache) {
        self.file_cache = cache;
        self.file_cache_dirty = true;
    }

    /// Forget the run's session state: its reading of the store's clock,
    /// the live sessions it found and the segment ages it listed.
    pub fn clear_session_state(&mut self) {
        self.store_time = None;
        self.live_sessions = None;
        self.segment_ages = None;
    }

    /// Record the sessions the run's session listing found live.
    pub(crate) fn set_live_sessions(&mut self, s: Option<Vec<sessions::LiveSession>>) {
        self.live_sessions = s;
    }

    /// The sessions the run's session listing found live; empty outside a run.
    pub(crate) fn live_sessions(&self) -> &[sessions::LiveSession] {
        self.live_sessions.as_deref().unwrap_or_default()
    }

    /// `Err(ActiveSessions)` listing them when any session is live: for the
    /// maintenance actions that must not run beside a backup (repair,
    /// upgrade).
    pub(crate) fn refuse_live_sessions(&self) -> Result<()> {
        let live = self.live_sessions();
        if live.is_empty() {
            return Ok(());
        }
        let entries = live
            .iter()
            .map(|s| (s.session_id.clone(), s.entry.clone()))
            .collect();
        Err(VykarError::ActiveSessions(
            sessions::build_active_session_list(entries, &self.host_env.now_utc()),
        ))
    }

    /// Record the store's clock reading of the run this handle works in.
    pub(crate) fn set_store_time(&mut self, t: Option<vykar_storage::StoreNow>) {
        self.store_time = t;
    }

    /// How long one EXISTS of an exclusive session's marker vouches for it.
    pub(crate) fn exclusive_check_reuse(&self) -> std::time::Duration {
        self.exclusive_check_reuse
    }

    /// Tests: set how long one EXISTS of an exclusive session's marker
    /// vouches for it (zero: every write sends one).
    #[cfg(test)]
    pub(crate) fn set_exclusive_check_reuse(&mut self, d: std::time::Duration) {
        self.exclusive_check_reuse = d;
    }

    /// "Now" on the store's clock as the run's session read it, if any.
    pub(crate) fn store_time(&self) -> Option<vykar_storage::StoreNow> {
        self.store_time
    }

    /// Set the age below which orphan packs are kept (tests).
    #[cfg(test)]
    pub(crate) fn set_pack_grace(&mut self, grace: std::time::Duration) {
        self.pack_grace = grace;
    }

    /// The age below which orphan packs are kept.
    pub(crate) fn pack_grace(&self) -> std::time::Duration {
        self.pack_grace
    }

    /// Set the age below which backup segments are young (tests).
    #[cfg(test)]
    pub(crate) fn set_segment_grace(&mut self, grace: std::time::Duration) {
        self.segment_grace = grace;
    }

    /// The age below which backup segments are young (the young-segment rule).
    pub(crate) fn segment_grace(&self) -> std::time::Duration {
        self.segment_grace
    }

    /// List the ages of `index.d/` objects unless this run did
    /// already; "now" is [`Self::store_time`]. Without a "now" nothing
    /// is listed (every backup segment is young then anyway).
    ///
    /// # Errors
    ///
    /// The listing failed; nothing is cached then.
    pub(crate) fn load_segment_ages(&mut self) -> Result<()> {
        if self.segment_ages.is_some() || self.store_time.is_none() {
            return Ok(());
        }
        let ages = ages::SegmentAges::list(self.storage.as_ref(), self.store_time)?;
        self.segment_ages = Some(ages);
        Ok(())
    }

    /// The ages listed in this run, if any.
    pub(crate) fn segment_ages(&self) -> Option<&ages::SegmentAges> {
        self.segment_ages.as_ref()
    }

    /// Whether judging `segments` needs a listing: a backup segment among
    /// them, a non-zero grace, a "now", and no listing yet in this run.
    pub(crate) fn needs_segment_ages(&self, segments: &[crate::index::head::SegmentRef]) -> bool {
        !self.segment_grace.is_zero()
            && self.segment_ages.is_none()
            && self.store_time.is_some()
            && segments
                .iter()
                .any(|s| s.kind == crate::index::head::SegmentKind::Backup)
    }

    /// [`ages::foldable_prefix`] with this handle's ages and grace.
    pub(crate) fn foldable_prefix(&self, segments: &[crate::index::head::SegmentRef]) -> usize {
        ages::foldable_prefix(segments, self.segment_ages.as_ref(), self.segment_grace)
    }
}

// Compile-time assertion: reads take `&self`, so `Arc<Repo>` must be
// shareable across threads (mount serves concurrent reads from one handle).
const _: () = {
    fn _assert_send_sync<T: Send + Sync>() {}
    fn _check() {
        _assert_send_sync::<Repo>();
    }
};

// Compile-time assertion: `CommitInProgress` owns a write session, and the
// simulator runs commits on spawned threads.
const _: () = {
    fn _assert_send<T: Send>() {}
    fn _check() {
        _assert_send::<WriteSession>();
    }
};
