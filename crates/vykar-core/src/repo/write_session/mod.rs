use std::collections::HashMap as StdHashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tracing::warn;

use crate::index::table::{DedupPrefilter, IndexState, IndexView};
use crate::index::{IndexDelta, LiveIndex, PendingIndexJournal};
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::hash::HashAlgorithm;
use vykar_types::pack_id::PackId;

use super::Repo;
use super::host_env::Clock;
use super::journal_recovery::{self, PendingIndexRecovery, RecoveryTarget};
use super::memory_budget::MemoryBudget;
use super::pack::{PackType, PackWriter, PackedChunkEntry};
use super::session_chunks::SessionChunks;
use super::session_journal::SessionJournal;
use super::upload_queue::UploadQueue;

mod begin;
mod delta;
mod store;
mod uploads;

pub use begin::WriteSessionOptions;
pub(crate) use store::{
    ChunkInput, ExistingAt, ExistingChunk, PreparedChunk, StoredChunk, WorkerChunk,
    pack_chunk_data, packed_chunk_bound,
};

pub(super) const DEFAULT_SESSION_ID: &str = "default";

/// Diagnostic counters of one write session, for the backup's debug summary.
/// Updated on the thread that seals packs; `upload_put_nanos` and
/// `upload_seal_nanos` by upload threads.
#[derive(Debug, Default)]
pub(crate) struct WriteMetrics {
    pub(crate) counters: WriteMetricsSnapshot,
    /// Sum of `put_to` durations over all upload threads (they overlap, so this
    /// can exceed wall time). Read after the uploads are joined.
    pub(crate) upload_put_nanos: Arc<AtomicU64>,
    /// Sum of `PackTail::finish` durations over all upload threads (trailer
    /// encryption and the pack ID hash); overlapping like `upload_put_nanos`.
    pub(crate) upload_seal_nanos: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WriteMetricsSnapshot {
    pub(crate) data_packs: u64,
    pub(crate) tree_packs: u64,
    pub(crate) data_pack_bytes: u64,
    pub(crate) tree_pack_bytes: u64,
    /// Time the sealing thread spent closing packs (`PackWriter::close`);
    /// the upload threads build the trailer and the pack ID (`upload_seal`).
    pub(crate) seal: Duration,
    /// Time the sealing thread spent in `wait_for_pack_room` (upload backpressure).
    pub(crate) upload_cap_wait: Duration,
    /// Time spent joining uploads in `flush_packs*`.
    pub(crate) final_upload_wait: Duration,
    /// Filled from `upload_put_nanos` by `snapshot()`.
    pub(crate) upload_put: Duration,
    /// Filled from `upload_seal_nanos` by `snapshot()`.
    pub(crate) upload_seal: Duration,
    /// Worker-prepared chunks (compressed and encrypted) that the prefilter
    /// sent past the pre-session index but that the session then found
    /// stored (new in this session, recovered, or in an edited index), so
    /// the work was dropped; and their uncompressed bytes.
    pub(crate) dup_prepared_chunks: u64,
    pub(crate) dup_prepared_bytes: u64,
}

impl WriteMetrics {
    pub(crate) fn snapshot(&self) -> WriteMetricsSnapshot {
        WriteMetricsSnapshot {
            upload_put: Duration::from_nanos(self.upload_put_nanos.load(Ordering::Relaxed)),
            upload_seal: Duration::from_nanos(self.upload_seal_nanos.load(Ordering::Relaxed)),
            ..self.counters
        }
    }
}

/// Saturating `Duration` → u64 nanoseconds (584 years).
pub(crate) fn duration_nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Write-path state that is active during a backup session.
///
/// Composes the pack writers, the upload queue, the session's crash-recovery
/// journal, the dedup / index-delta state and the chunks recovered
/// from interrupted sessions — all transient state that only exists while
/// chunks are being written. It wires each confirmed upload into the journal.
pub struct WriteSession {
    /// Crash-recovery journal of confirmed packs and its writes. Declared
    /// first so its `Drop` (joining a background write) runs before any other
    /// field is dropped.
    pub(crate) journal: SessionJournal,
    /// Pack writer for file content chunks.
    pub(crate) data_pack_writer: PackWriter,
    /// Pack writer for item-stream metadata chunks.
    pub(crate) tree_pack_writer: PackWriter,
    /// Pack uploads, run on a fixed pool of upload threads; a pack enters
    /// `journal`, the new entries of `chunks` and `pack_trailers` only
    /// after its upload returns `Ok`. Its first failure fails the session
    /// (`refuse_if_failed`).
    pub(crate) uploads: UploadQueue,
    /// The bytes the backup buffers: its pipeline, open packs and sealed
    /// packs waiting for upload. Shared with the pipeline's walk thread and
    /// with the upload threads, which release sealed packs into it.
    pub(crate) memory: Arc<MemoryBudget>,
    /// Stream data packs into the backend's staging area as they fill
    /// instead of buffering them on the heap, when the backend supports it
    /// (`StorageBackend::begin_staged_put`; local repositories). A staged
    /// pack holds no heap, so it charges nothing to `memory`.
    pub(crate) stream_data_packs: bool,
    /// What lookups and positional reuse resolve against: the repository's
    /// index when the session began, unless it was edited or not loaded
    /// (then every lookup goes through the live index by key). Immutable for
    /// the session.
    pub(crate) view: Option<SessionView>,
    /// `trailer_len` of every pack whose upload this session confirmed, or
    /// that it recovered.
    pub(crate) pack_trailers: StdHashMap<PackId, u32>,
    /// The chunks sealed, confirmed or promoted in this session, those
    /// recovered from interrupted sessions' `pending_index`, and the order
    /// of the session's new entries: positions into `journal`'s entries.
    pub(crate) chunks: SessionChunks,
    /// Every index mutation of the session; `Some` from
    /// `begin_write_session` until the commit or save takes it. Its new
    /// entries are filled from `chunks` when it is taken.
    pub(crate) index_delta: Option<IndexDelta>,
    /// `.index` keys to delete after successful commit.
    /// `.json` markers are never deleted here — their lifecycle is managed
    /// exclusively by `deregister_session()` (normal exit) and
    /// the stale-session reap (`sessions::reap_sessions`) (newest marker
    /// written >45 min ago by its mtime).
    pub(crate) recovered_index_keys: Vec<String>,
    /// Number of distinct packs (data + tree) in the persisted index at load time.
    pub(crate) persisted_pack_count: usize,
    /// Number of data packs flushed during the current session.
    pub(crate) session_packs_flushed: usize,
    /// Session ID for per-session pending_index files.
    /// Defaults to `"default"` for non-backup callers/tests.
    pub(crate) session_id: String,
    /// Diagnostic counters for the backup's debug summary.
    pub(crate) metrics: WriteMetrics,
    /// Accepts a pack upload an append-only server refused because the pack
    /// is stored already; set by `begin_write_session`.
    pub(crate) existing_packs: Option<std::sync::Arc<super::existing_pack::ExistingPacks>>,
    /// Set by the methods that consume the session (a save, a commit, an
    /// abort flush): its `Drop` no longer warns.
    pub(crate) finished: bool,
}

impl Drop for WriteSession {
    fn drop(&mut self) {
        if !self.finished && self.holds_unflushed_work() {
            tracing::warn!("write session dropped with unflushed packs or journal entries");
        }
    }
}

/// The index state a write session dedups against, captured at its begin
/// (for the reuse re-check): the view, the objects it was built from and
/// the head's `sweep.gen` then. The commit compares them with the latest
/// head to decide whether reused chunks must be checked again.
pub(crate) struct SessionView {
    pub(crate) view: IndexView,
    pub(crate) state: IndexState,
    pub(crate) sweep_gen: u64,
}

impl WriteSession {
    /// Create a new write session state with the given pack writer targets.
    pub(crate) fn new(
        data_target: usize,
        tree_target: usize,
        max_in_flight_uploads: usize,
        hash_algo: HashAlgorithm,
    ) -> Self {
        Self {
            journal: SessionJournal::new(),
            data_pack_writer: PackWriter::new(PackType::Data, data_target, hash_algo),
            tree_pack_writer: PackWriter::new(PackType::Tree, tree_target, hash_algo),
            uploads: UploadQueue::new(max_in_flight_uploads),
            memory: MemoryBudget::new(max_in_flight_uploads, data_target, tree_target),
            stream_data_packs: false,
            view: None,
            pack_trailers: StdHashMap::new(),
            chunks: SessionChunks::new(),
            index_delta: None,
            recovered_index_keys: Vec::new(), // only .index keys, never .json
            persisted_pack_count: 0,
            session_packs_flushed: 0,
            session_id: DEFAULT_SESSION_ID.to_string(),
            metrics: WriteMetrics::default(),
            existing_packs: None,
            finished: false,
        }
    }

    /// Partial packs, queued uploads, or journal entries not yet written:
    /// work a drop of the session would lose.
    pub(crate) fn holds_unflushed_work(&self) -> bool {
        self.data_pack_writer.has_pending()
            || self.tree_pack_writer.has_pending()
            || !self.uploads.is_empty()
            || self.journal.needs_write()
    }

    /// Whether an upload or submit of this session failed: its pack is
    /// lost while its chunks stay dedup hits (`chunks`), so the
    /// session stores and saves nothing more.
    pub(crate) fn upload_failed(&self) -> bool {
        self.uploads.failure().is_some()
    }

    /// Err once an upload of this session failed (see
    /// [`Self::upload_failed`]); the error carries the first failure's text.
    pub(super) fn refuse_if_failed(&self) -> Result<()> {
        match self.uploads.failure() {
            Some(first) => Err(VykarError::Other(format!(
                "a pack upload of this write session failed, so it stores and saves nothing \
                 more: {first}"
            ))),
            None => Ok(()),
        }
    }

    // --- Closed and confirmed packs ---

    /// Make a closed pack's chunks dedup hits at once (`chunks`); its
    /// index entries wait for the upload (`record_confirmed`).
    pub(crate) fn record_closed(&mut self, entries: &[PackedChunkEntry]) {
        self.chunks.record_closed(entries);
    }

    /// Recover chunk→pack mappings from interrupted sessions' journals into
    /// this session; see `journal_recovery::recover_pending_index`.
    pub(crate) fn recover_pending_index_from(
        &mut self,
        storage: &dyn StorageBackend,
        crypto: &dyn CryptoEngine,
        chunk_index: &LiveIndex,
        width: usize,
        clock: &dyn Clock,
        cancel: &super::control::CancelToken,
    ) -> Result<PendingIndexRecovery> {
        journal_recovery::recover_pending_index(
            storage,
            crypto,
            chunk_index,
            &self.session_id,
            self.persisted_pack_count,
            width,
            &mut RecoveryTarget {
                clock,
                cancel,
                chunks: &mut self.chunks,
                recovered_index_keys: &mut self.recovered_index_keys,
                journal: &mut self.journal.entries,
                pack_trailers: &mut self.pack_trailers,
            },
        )
    }

    /// After the commit point, before the post-commit work allocates (the
    /// file-cache save): free what only an unfinished session needed. The
    /// journal's entries (its object is being deleted, no write of it is in
    /// flight and no later one starts) and the chunks recovered from
    /// interrupted sessions (nothing deduplicates against them any more).
    pub(crate) fn release_committed(&mut self) {
        self.journal.entries = PendingIndexJournal::new();
        self.chunks = SessionChunks::new();
    }

    /// Delete recovered `.index` files from storage after successful commit.
    /// Never deletes `.json` markers. Best-effort: logs on failure.
    pub(crate) fn cleanup_recovered_indices(&mut self, storage: &dyn StorageBackend) {
        journal_recovery::delete_recovered_indices(storage, &mut self.recovered_index_keys);
    }

    /// Promote a recovered chunk into the session (a session chunk and a
    /// new entry). Returns the stored size if the chunk was recovered and
    /// not yet promoted, None otherwise.
    pub(crate) fn promote_recovered_chunk(&mut self, chunk_id: &ChunkId) -> Option<u32> {
        self.chunks
            .promote_recovered(&self.journal.entries, chunk_id)
    }

    // --- Dedup query helpers ---

    /// Check only pending pack writers for a dedup hit (shared helper). A
    /// pending chunk is among the session's own additions once its pack is
    /// sealed, so no reuse is recorded.
    pub(super) fn find_pending(&mut self, chunk_id: &ChunkId) -> Option<u32> {
        self.data_pack_writer
            .get_pending_stored_size(chunk_id)
            .or_else(|| self.tree_pack_writer.get_pending_stored_size(chunk_id))
    }
}

impl WriteSession {
    /// The backup's session marker, pulled back by the age of every pack
    /// upload an append-only server refuses because the pack is stored
    /// already (`existing_pack`).
    pub(crate) fn attach_session_marker(
        &self,
        marker: std::sync::Arc<super::sessions::SessionMarker>,
    ) {
        if let Some(existing) = self.existing_packs.as_ref() {
            existing.attach_marker(marker);
        }
    }

    /// Snapshot of the session's diagnostic counters.
    pub(crate) fn write_metrics(&self) -> WriteMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// The worker-side prefilter over the session's view: `None` without a
    /// view (an edited or unloaded index).
    pub(crate) fn dedup_prefilter(&self) -> Option<DedupPrefilter> {
        self.view
            .as_ref()
            .map(|v| DedupPrefilter::new(v.view.clone()))
    }

    /// Best-effort cleanup after a failed backup or other operation; ends
    /// the session.
    ///
    /// Seals any partial pack writers, waits for in-flight uploads to land,
    /// and writes the final `pending_index` journal so a subsequent run can
    /// recover. All errors are logged but never propagated. Also after a
    /// failed upload, which makes every other entry refuse.
    ///
    /// Returns at once when there is nothing to clean up.
    pub fn flush_on_abort(mut self, repo: &Repo) {
        self.finished = true;
        let has_partial_packs =
            self.data_pack_writer.has_pending() || self.tree_pack_writer.has_pending();
        if self.uploads.is_empty() && self.journal.entries.is_empty() && !has_partial_packs {
            return;
        }

        warn!("saving progress for next run\u{2026}");

        // Seal and flush any partial data/tree pack writers.
        // Sample both has_pending() flags before flushing either writer:
        // the data and tree pack writers are independent, so flushing one
        // can't change the other's pending state.
        let flush_data = self.data_pack_writer.has_pending();
        let flush_tree = self.tree_pack_writer.has_pending();

        if flush_data && let Err(e) = self.flush_writer_async(repo, PackType::Data) {
            warn!("flush_on_abort: failed to seal data pack: {e}");
        }
        if flush_tree && let Err(e) = self.flush_writer_async(repo, PackType::Tree) {
            warn!("flush_on_abort: failed to seal tree pack: {e}");
        }

        // Wait for every queued upload so packs land on storage.
        for upload in self.uploads.take_all() {
            if let Err(e) = self.finish_upload(upload) {
                warn!("flush_on_abort: upload failed: {e}");
            }
        }

        // Write final pending_index so next run can recover.
        self.write_pending_index_best_effort(&*repo.storage, &*repo.crypto);
    }

    /// Recover chunk→pack mappings from a previous interrupted session's
    /// `pending_index` file. Verifies each pack exists before adding entries.
    ///
    /// Must be called after the session is registered, before any chunk is
    /// stored.
    /// Pack lookups use the backend's request width
    /// (`BackendProfile::request_width`) and stop when `cancel` fires.
    pub fn recover_pending_index(
        &mut self,
        repo: &Repo,
        cancel: &super::control::CancelToken,
    ) -> Result<PendingIndexRecovery> {
        self.recover_pending_index_from(
            &*repo.storage,
            &*repo.crypto,
            &repo.chunk_index,
            repo.request_width(),
            repo.host_env.clock.as_ref(),
            cancel,
        )
    }

    // --- Per-file reuse stage (FileTxn) ---
    //
    // A file committed in pieces (a segmented large file) stages the reuse
    // it records, so a skip can drop it. Its new chunks are never undone:
    // they are in the session's packs and stay in the index unreferenced
    // (the next compact sweeps them). One stage at a time: the backup
    // consumer is serial.

    /// Open the stage: reuse first recorded from here on can be dropped.
    /// Panics if a stage is open (see [`ReusedChunks::checkpoint`]).
    ///
    /// [`ReusedChunks::checkpoint`]: crate::index::reused::ReusedChunks::checkpoint
    pub(crate) fn stage_file_reuse(&mut self) {
        self.index_delta
            .as_mut()
            .expect("an active session has an index delta")
            .reused
            .checkpoint();
    }

    /// Keep the staged reuse and close the stage. No-op without one.
    pub(crate) fn keep_file_reuse(&mut self) {
        if let Some(delta) = self.index_delta.as_mut() {
            delta.reused.discard_checkpoint();
        }
    }

    /// Drop the reuse first recorded since [`Self::stage_file_reuse`] and
    /// close the stage. No-op without one.
    pub(crate) fn drop_file_reuse(&mut self) {
        if let Some(delta) = self.index_delta.as_mut() {
            delta.reused.rollback();
        }
    }
}

#[cfg(test)]
impl WriteSession {
    /// Current data pack target size in bytes (for testing).
    pub(crate) fn data_pack_target(&self) -> usize {
        self.data_pack_writer.target_size()
    }

    /// The session's index delta (for testing).
    pub(crate) fn write_session_delta_for_test(&self) -> &IndexDelta {
        self.index_delta.as_ref().unwrap()
    }

    /// Whether the session's delta records `id` as reused, by key, by
    /// table position or by position among the view's additions (for
    /// testing).
    pub(crate) fn delta_reuses(&self, id: &ChunkId) -> bool {
        self.index_delta.as_ref().is_some_and(|delta| {
            delta.reused.contains(id)
                || self
                    .view
                    .as_ref()
                    .and_then(|v| v.view.find_added_at(id))
                    .is_some_and(|(_, p)| delta.reused.contains_added(p))
        })
    }

    /// True while a file's reuse is staged (for testing).
    pub(crate) fn file_reuse_staged(&self) -> bool {
        self.index_delta
            .as_ref()
            .is_some_and(|d| d.reused.is_armed())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::compress;
    use crate::index::{
        DecodedJournal, PendingChunkEntry, PendingIndexJournal, PendingPackEntry,
        decode_pending_journal,
    };
    use crate::repo::format::{ObjectType, unpack_object_expect_with_context};
    use crate::repo::memory_budget::HeldBytes;
    use crate::repo::session_journal::{JOURNAL_WRITE_INTERVAL, PENDING_INDEX_OBJECT_CONTEXT};
    use crate::repo::sessions::session_index_key;
    use crate::repo::upload_queue::UPLOAD_QUEUE_HEADROOM;
    use crate::testing::isolate_process_env;
    use crate::testutil::{MemoryBackend, PackUploadBackend};
    use vykar_crypto::testing::DeterministicEngine;
    use vykar_types::error::VykarError;

    /// A deterministic AEAD engine for tests.
    pub(in crate::repo) fn test_crypto() -> DeterministicEngine {
        DeterministicEngine::new(crate::testutil::chunk_hasher_for([0xAA; 32]))
    }

    /// A self-consistent pack: `PackId` is the hash of its bytes and its one
    /// chunk ends exactly at the end of the object.
    pub(in crate::repo) fn fake_pack(seed: u8) -> (PackId, Vec<u8>, PendingPackEntry) {
        let data: Vec<u8> = (0..64u8).map(|i| i.wrapping_mul(seed)).collect();
        let pack_id = PackId::compute(&data, HashAlgorithm::Blake2b);
        let entry = PendingPackEntry {
            pack_id,
            chunks: vec![PendingChunkEntry {
                chunk_id: ChunkId::from_bytes([seed; 32]),
                stored_size: 64 - 13,
                pack_offset: 13,
            }],
        };
        (pack_id, data, entry)
    }

    // ── Journal dirty guard ──────────────────────────────────────────────

    /// Counts journal PUTs; optionally fails the next one.
    struct JournalCountingBackend {
        inner: MemoryBackend,
        journal_puts: std::sync::atomic::AtomicUsize,
        fail_next: std::sync::atomic::AtomicBool,
    }

    impl JournalCountingBackend {
        fn new() -> Self {
            Self {
                inner: MemoryBackend::new(),
                journal_puts: Default::default(),
                fail_next: Default::default(),
            }
        }
    }

    impl vykar_storage::InnerBackend for JournalCountingBackend {
        fn inner_backend(&self) -> &dyn StorageBackend {
            &self.inner
        }
    }

    vykar_storage::delegate_storage_backend! {
        for JournalCountingBackend;
        except [put, put_pack, begin_staged_put, conditional, profile];

        // Test wrapper: keeps every write on `put`.
        fn conditional(&self) -> Option<&dyn vykar_storage::ConditionalWrite> {
            None
        }

        // Keep packs on the intercepted `put` path.
        fn begin_staged_put(
            &self,
            _prefix: &str,
        ) -> Result<Option<Box<dyn vykar_storage::StagedPut>>> {
            Ok(None)
        }

        fn profile(&self) -> vykar_storage::BackendProfile {
            vykar_storage::BackendProfile {
                staged_put: false,
                ..self.inner.profile()
            }
        }

        fn put(&self, key: &str, data: &[u8]) -> Result<()> {
            use std::sync::atomic::Ordering;
            if key.ends_with(".index") {
                if self.fail_next.swap(false, Ordering::SeqCst) {
                    return Err(VykarError::Other("injected journal failure".into()));
                }
                self.journal_puts.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.put(key, data)
        }

        fn put_pack(&self, key: &str, data: vykar_storage::PackData) -> Result<()> {
            self.inner.put_pack(key, data)
        }
    }

    fn journal_session() -> WriteSession {
        isolate_process_env();
        let mut ws = WriteSession::new(1 << 20, 1 << 20, 2, HashAlgorithm::Blake2b);
        ws.session_id = "s1".to_string();
        ws
    }

    fn chunk(b: u8) -> Vec<PendingChunkEntry> {
        vec![PendingChunkEntry {
            chunk_id: ChunkId::from_bytes([b; 32]),
            stored_size: 10,
            pack_offset: 0,
        }]
    }

    fn journal_puts(storage: &JournalCountingBackend) -> usize {
        storage
            .journal_puts
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn stored_pack_ids(storage: &dyn StorageBackend, crypto: &dyn CryptoEngine) -> Vec<PackId> {
        let data = storage.get(&session_index_key("s1")).unwrap().unwrap();
        let compressed = unpack_object_expect_with_context(
            &data,
            ObjectType::PendingIndex,
            PENDING_INDEX_OBJECT_CONTEXT,
            crypto,
        )
        .unwrap();
        let serialized = compress::decompress_metadata(&compressed).unwrap();
        match decode_pending_journal(&serialized).unwrap() {
            DecodedJournal::V3(packs) => packs.into_iter().map(|p| p.pack_id).collect(),
            other => panic!("session journal must be v3, got {other:?}"),
        }
    }

    #[test]
    fn wait_pending_uploads_skips_unchanged_journal() {
        let storage = JournalCountingBackend::new();
        let crypto = test_crypto();
        let mut ws = journal_session();
        ws.journal
            .entries
            .record_pack(PackId::from_bytes([1; 32]), chunk(1));

        ws.wait_pending_uploads(&storage, &crypto).unwrap();
        ws.wait_pending_uploads(&storage, &crypto).unwrap();
        assert_eq!(journal_puts(&storage), 1);
    }

    #[test]
    fn wait_pending_uploads_retries_after_failed_journal_write() {
        let storage = JournalCountingBackend::new();
        let crypto = test_crypto();
        let mut ws = journal_session();
        ws.journal
            .entries
            .record_pack(PackId::from_bytes([1; 32]), chunk(1));

        storage
            .fail_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
        ws.wait_pending_uploads(&storage, &crypto).unwrap();
        assert_eq!(journal_puts(&storage), 0);

        ws.wait_pending_uploads(&storage, &crypto).unwrap();
        assert_eq!(journal_puts(&storage), 1);
    }

    #[test]
    fn wait_pending_uploads_rewrites_after_remove_and_record() {
        let storage = JournalCountingBackend::new();
        let crypto = test_crypto();
        let mut ws = journal_session();
        let a = PackId::from_bytes([1; 32]);
        let b = PackId::from_bytes([2; 32]);
        ws.journal.entries.record_pack(a, chunk(1));
        ws.wait_pending_uploads(&storage, &crypto).unwrap();

        // Same length, different content.
        ws.journal.entries.remove_pack(&a);
        ws.journal.entries.record_pack(b, chunk(2));
        ws.wait_pending_uploads(&storage, &crypto).unwrap();

        assert_eq!(journal_puts(&storage), 2);
        assert_eq!(stored_pack_ids(&storage, &crypto), vec![b]);
    }

    /// Phase 1's final flush writes the journal in the background; the
    /// commit's flush joins it and does not write it again, or rewrites it
    /// synchronously when the background write failed.
    #[test]
    fn background_final_journal_write_is_joined_by_the_next_flush() {
        let storage = Arc::new(JournalCountingBackend::new());
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        ws.journal
            .entries
            .record_pack(PackId::from_bytes([1; 32]), chunk(1));

        ws.wait_pending_uploads_journal_in_background(&dyn_storage, &crypto)
            .unwrap();
        assert!(
            ws.journal.write_in_flight(),
            "final write runs in background"
        );
        ws.wait_pending_uploads(&*storage, &*crypto).unwrap();
        assert!(!ws.journal.write_in_flight());
        assert_eq!(journal_puts(&storage), 1);

        ws.journal
            .entries
            .record_pack(PackId::from_bytes([2; 32]), chunk(2));
        storage
            .fail_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
        ws.wait_pending_uploads_journal_in_background(&dyn_storage, &crypto)
            .unwrap();
        ws.wait_pending_uploads(&*storage, &*crypto).unwrap();
        assert_eq!(journal_puts(&storage), 2, "failed write retried inline");
        assert_eq!(
            stored_pack_ids(&*storage, &*crypto).len(),
            2,
            "journal holds both packs"
        );
    }

    fn record_packs(ws: &mut WriteSession, seeds: std::ops::Range<u8>) {
        for b in seeds {
            ws.journal
                .entries
                .record_pack(PackId::from_bytes([b; 32]), chunk(b));
        }
    }

    /// The debounced journal write runs in the background; the final write
    /// joins it first and then stores the newest state.
    #[test]
    fn background_journal_write_is_joined_before_final_write() {
        let storage = Arc::new(JournalCountingBackend::new());
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        record_packs(&mut ws, 1..1 + JOURNAL_WRITE_INTERVAL as u8);
        ws.maybe_write_pending_index(&dyn_storage, &crypto);
        assert!(
            ws.journal.write_in_flight(),
            "debounced write runs in background"
        );
        // Confirmed while the write is in flight: must still reach storage.
        record_packs(&mut ws, 100..100 + JOURNAL_WRITE_INTERVAL as u8);

        ws.wait_pending_uploads(&*storage, &*crypto).unwrap();
        assert!(!ws.journal.write_in_flight());
        assert_eq!(
            ws.journal.written_rev(),
            Some(ws.journal.entries.revision())
        );
        assert_eq!(
            stored_pack_ids(&*storage, &*crypto).len(),
            2 * JOURNAL_WRITE_INTERVAL
        );
    }

    /// A failed background write leaves its revision unwritten, so the next
    /// debounced call (or the final write) retries.
    #[test]
    fn failed_background_journal_write_is_retried() {
        let storage = Arc::new(JournalCountingBackend::new());
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        storage
            .fail_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
        record_packs(&mut ws, 1..1 + JOURNAL_WRITE_INTERVAL as u8);
        ws.maybe_write_pending_index(&dyn_storage, &crypto);
        ws.join_journal_write();
        assert_eq!(journal_puts(&storage), 0);
        assert_eq!(ws.journal.written_rev(), None);

        ws.maybe_write_pending_index(&dyn_storage, &crypto);
        ws.join_journal_write();
        assert_eq!(journal_puts(&storage), 1);
        assert_eq!(
            ws.journal.written_rev(),
            Some(ws.journal.entries.revision())
        );
    }

    /// After the commit point the journal's entries and the recovered
    /// chunks are freed, and the session holds no work to flush.
    #[test]
    fn release_committed_frees_the_journal_and_the_recovered_chunks() {
        let mut ws = journal_session();
        record_packs(&mut ws, 1..4);
        let entry = PendingPackEntry {
            pack_id: PackId::from_bytes([9; 32]),
            chunks: chunk(9),
        };
        ws.chunks
            .record_recovered(&mut ws.journal.entries, entry, |_| false);
        assert!(ws.chunks.has_recovered());
        assert!(ws.holds_unflushed_work());
        ws.release_committed();
        assert!(ws.journal.entries.is_empty() && !ws.chunks.has_recovered());
        assert!(!ws.holds_unflushed_work());
    }

    #[test]
    fn journal_revision_tracks_mutations() {
        let mut j = PendingIndexJournal::new();
        let r0 = j.revision();
        j.record_pack(PackId::from_bytes([1; 32]), chunk(1));
        let r1 = j.revision();
        assert_ne!(r0, r1);
        j.remove_pack(&PackId::from_bytes([1; 32]));
        assert_ne!(r1, j.revision());

        j.record_pack(PackId::from_bytes([3; 32]), chunk(3));
        let back = PendingIndexJournal::from_wire(j.to_wire());
        assert_eq!(back.len(), 1);
        assert_eq!(back.to_wire()[0].pack_id, PackId::from_bytes([3; 32]));
    }

    // ── Upload confirmation ──────────────────────────────────────────────

    /// `fake_pack`'s chunks as the entries of a closed pack.
    fn fake_entries(entry: &PendingPackEntry) -> Vec<PackedChunkEntry> {
        entry
            .chunks
            .iter()
            .map(|c| PackedChunkEntry {
                chunk_id: c.chunk_id,
                stored_size: c.stored_size,
                pack_offset: c.pack_offset,
            })
            .collect()
    }

    fn spawn_upload(ws: &mut WriteSession, storage: &std::sync::Arc<PackUploadBackend>, seed: u8) {
        let (pack_id, data, entry) = fake_pack(seed);
        let storage = std::sync::Arc::clone(storage);
        ws.submit_upload(fake_entries(&entry), 0, HeldBytes::none(), move |_| {
            storage.put_owned(&pack_id.storage_key(), data)?;
            Ok(pack_id)
        })
        .unwrap();
    }

    /// Queue an upload that holds `bytes` and completes only when the
    /// returned sender fires.
    fn gated_upload(
        ws: &mut WriteSession,
        storage: &std::sync::Arc<PackUploadBackend>,
        seed: u8,
        bytes: usize,
    ) -> std::sync::mpsc::Sender<()> {
        let (pack_id, data, entry) = fake_pack(seed);
        let storage = std::sync::Arc::clone(storage);
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let held = ws.memory.hold_sealed(bytes);
        ws.submit_upload(fake_entries(&entry), 0, held, move |_held| {
            let _ = gate.recv();
            storage.put_owned(&pack_id.storage_key(), data)?;
            Ok(pack_id)
        })
        .unwrap();
        release
    }

    #[test]
    fn byte_cap_blocks_until_queued_pack_is_written() {
        use crate::repo::memory_budget::PackPolicy;

        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let dyn_crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        let target = ws.data_pack_writer.target_size();

        // LendHalf: a queued pack plus the incoming one may exceed the
        // target; only the slot bound applies.
        assert_eq!(ws.memory.pack_policy(), PackPolicy::LendHalf);
        let release = gated_upload(&mut ws, &storage, 1, target);
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, target)
            .unwrap();
        assert_eq!(ws.uploads.len(), 1);
        release.send(()).unwrap();
        ws.wait_pending_uploads(&*storage, &crypto).unwrap();

        // CapAtTarget: the same call waits for the queued pack to be written.
        ws.memory.configure(PackPolicy::CapAtTarget, true);
        let release = gated_upload(&mut ws, &storage, 2, target);
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            release.send(()).unwrap();
        });
        let start = std::time::Instant::now();
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, target)
            .unwrap();
        assert!(start.elapsed() >= std::time::Duration::from_millis(100));
        assert!(ws.uploads.is_empty());
        releaser.join().unwrap();

        // A pack that fits next to the queued one does not block.
        let release = gated_upload(&mut ws, &storage, 3, target / 4);
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, target / 2)
            .unwrap();
        assert_eq!(ws.uploads.len(), 1);
        release.send(()).unwrap();
        ws.wait_pending_uploads(&*storage, &crypto).unwrap();

        // An empty queue never blocks, even for an oversized pack.
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, 4 * target)
            .unwrap();
        assert_eq!(ws.memory.snapshot().sealed_packs, 0);
    }

    /// LendHalf never waits on bytes, however much is sealed.
    #[test]
    fn lend_half_never_waits_on_bytes() {
        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let dyn_crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        let target = ws.data_pack_writer.target_size();
        let release = gated_upload(&mut ws, &storage, 1, 10 * target);
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, 10 * target)
            .unwrap();
        assert_eq!(ws.uploads.len(), 1);
        release.send(()).unwrap();
        ws.wait_pending_uploads(&*storage, &crypto).unwrap();
    }

    #[test]
    fn lending_counts_unfinished_packs_beyond_the_slots() {
        use crate::repo::memory_budget::PackPolicy;

        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let mut ws = journal_session();
        ws.uploads.max_in_flight_uploads = 2;
        let target = ws.data_pack_writer.target_size();

        // Within the slots: nothing to lend.
        let r1 = gated_upload(&mut ws, &storage, 1, target);
        let r2 = gated_upload(&mut ws, &storage, 2, target);
        assert_eq!(ws.memory.lent(), 0);
        // Two packs queued behind the slots: half of them is lent.
        let r3 = gated_upload(&mut ws, &storage, 3, target);
        let r4 = gated_upload(&mut ws, &storage, 4, target);
        assert_eq!(ws.memory.lent(), target);
        // A finished (not yet joined) upload no longer counts.
        r1.send(()).unwrap();
        let start = std::time::Instant::now();
        while ws.memory.lent() != target / 2 {
            assert!(start.elapsed() < std::time::Duration::from_secs(10));
            std::thread::yield_now();
        }
        assert_eq!(ws.uploads.len(), 4);
        // The local cap bounds the queue itself: never lend.
        ws.memory.configure(PackPolicy::CapAtTarget, true);
        assert_eq!(ws.memory.lent(), 0);

        for r in [r2, r3, r4] {
            r.send(()).unwrap();
        }
        ws.wait_pending_uploads(&*storage, &crypto).unwrap();
        assert_eq!(ws.memory.snapshot().sealed_packs, 0);
    }

    #[test]
    fn failed_uploads_are_never_journaled() {
        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let mut ws = journal_session();
        let (bad, _, _) = fake_pack(2);
        storage.fail.lock().unwrap().insert(bad.storage_key());

        spawn_upload(&mut ws, &storage, 1);
        spawn_upload(&mut ws, &storage, 2);
        spawn_upload(&mut ws, &storage, 3);

        // What `flush_on_abort` does: join everything, warn on failure.
        for upload in ws.uploads.take_all() {
            let _ = ws.finish_upload(upload);
        }
        ws.write_pending_index_best_effort(&*storage, &crypto);

        let mut journaled = stored_pack_ids(&*storage, &crypto);
        journaled.sort_by_key(|p| *p.as_bytes());
        let mut expected = vec![fake_pack(1).0, fake_pack(3).0];
        expected.sort_by_key(|p| *p.as_bytes());
        assert_eq!(journaled, expected);
    }

    #[test]
    fn wait_pending_uploads_journals_only_after_success() {
        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let mut ws = journal_session();
        let (bad, _, _) = fake_pack(2);
        storage.fail.lock().unwrap().insert(bad.storage_key());
        spawn_upload(&mut ws, &storage, 1);
        spawn_upload(&mut ws, &storage, 2);

        assert!(ws.wait_pending_uploads(&*storage, &crypto).is_err());
        assert_eq!(stored_pack_ids(&*storage, &crypto), vec![fake_pack(1).0]);
    }

    /// With every upload slot taken, the consumer resumes as soon as any
    /// upload finishes — not only when the oldest (or an arbitrary) one does.
    #[test]
    fn count_cap_wakes_on_first_finished_upload() {
        let storage = std::sync::Arc::new(PackUploadBackend::new(std::sync::Arc::new(
            MemoryBackend::new(),
        )));
        let crypto = test_crypto();
        let dyn_storage: Arc<dyn StorageBackend> = storage.clone();
        let dyn_crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        let slots = ws.uploads.max_in_flight_uploads + UPLOAD_QUEUE_HEADROOM;
        let mut gates: Vec<_> = (1..=slots as u8)
            .map(|seed| gated_upload(&mut ws, &storage, seed, 0))
            .collect();
        let last = gates.pop().unwrap();
        last.send(()).unwrap();
        // Releases the rest once the cap returns, or after a timeout so a
        // regression fails the assertions below instead of hanging.
        let (returned, wait) = std::sync::mpsc::channel::<()>();
        let watchdog = std::thread::spawn(move || {
            let _ = wait.recv_timeout(std::time::Duration::from_secs(10));
            for gate in gates {
                let _ = gate.send(());
            }
        });

        let start = std::time::Instant::now();
        ws.wait_for_pack_room(&dyn_storage, &dyn_crypto, 0).unwrap();
        returned.send(()).unwrap();
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(ws.uploads.len(), slots - 1);
        let journaled: Vec<PackId> = ws
            .journal
            .entries
            .to_wire()
            .iter()
            .map(|e| e.pack_id)
            .collect();
        assert_eq!(journaled, vec![fake_pack(slots as u8).0]);

        watchdog.join().unwrap();
        ws.wait_pending_uploads(&*storage, &crypto).unwrap();
        assert_eq!(ws.journal.entries.len(), slots);
    }

    /// Dropping the session joins a background journal write before the
    /// session's other fields drop, so the write still lands.
    #[test]
    fn dropping_session_joins_background_journal_write() {
        let backend = Arc::new(crate::repo::session_journal::tests::SlowPutBackend::new());
        let storage: Arc<dyn StorageBackend> = backend.clone();
        let crypto: Arc<dyn CryptoEngine> = Arc::new(test_crypto());
        let mut ws = journal_session();
        record_packs(&mut ws, 1..1 + JOURNAL_WRITE_INTERVAL as u8);
        ws.maybe_write_pending_index(&storage, &crypto);
        assert!(ws.journal.write_in_flight());

        drop(ws);
        assert!(backend.put_done.load(std::sync::atomic::Ordering::SeqCst));
        assert!(backend.inner.exists(&session_index_key("s1")).unwrap());
    }
}
