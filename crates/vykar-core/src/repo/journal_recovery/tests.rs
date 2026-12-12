use super::*;
use crate::index::{PendingChunkEntry, encode_pending_journal, encode_pending_journal_v2};
use crate::repo::format::pack_object_with_context;
use crate::repo::host_env::SystemClock;
use crate::repo::pack::{PackType, PackWriter};
use crate::repo::pack_recovery::journal_pack;
use crate::repo::sessions::{session_marker_key, session_marker_key_at};
use crate::repo::write_session::WriteSession;
use crate::repo::write_session::tests::{fake_pack, test_crypto};
use crate::testing::isolate_process_env;
use crate::testutil::MemoryBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::hash::HashAlgorithm;
use vykar_types::pack_id::PackId;

#[derive(Clone, Copy)]
enum Wire {
    V2,
    V3,
    Legacy,
}

fn put_journal(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    key: &str,
    entries: &[PendingPackEntry],
    wire: Wire,
) {
    let serialized = match wire {
        Wire::V2 => encode_pending_journal_v2(entries).unwrap(),
        Wire::V3 => {
            let packs: Vec<JournalPack> =
                entries.iter().map(|e| journal_pack(e).unwrap()).collect();
            encode_pending_journal(&packs).unwrap()
        }
        Wire::Legacy => rmp_serde::to_vec(entries).unwrap(),
    };
    put_journal_bytes(storage, crypto, key, &serialized);
}

fn put_journal_bytes(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    key: &str,
    serialized: &[u8],
) {
    let compressed =
        compress::compress(compress::Compression::Zstd { level: 3 }, serialized).unwrap();
    let packed = pack_object_with_context(
        ObjectType::PendingIndex,
        PENDING_INDEX_OBJECT_CONTEXT,
        &compressed,
        crypto,
    )
    .unwrap();
    storage.put(key, &packed).unwrap();
}

/// Write a journal naming one intact pack (stored as well).
fn write_journal(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    key: &str,
    wire: Wire,
) -> (PackId, ChunkId) {
    let (pack_id, data, entry) = fake_pack(0x11);
    storage.put(&pack_id.storage_key(), &data).unwrap();
    let chunk_id = entry.chunks[0].chunk_id;
    put_journal(storage, crypto, key, &[entry], wire);
    (pack_id, chunk_id)
}

/// Write a valid (v2) pending index journal to storage at the given key.
/// Returns the PackId and ChunkId used.
fn write_valid_journal(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    key: &str,
) -> (PackId, ChunkId) {
    write_journal(storage, crypto, key, Wire::V2)
}

/// Recover as session "current", whose marker is written first: its
/// mtime is "now" on the store's clock, without which no pack is old
/// enough to judge and none is adopted.
fn recover_from(storage: &dyn StorageBackend) -> (WriteSession, PendingIndexRecovery) {
    own_marker(storage, "current");
    let crypto = test_crypto();
    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();
    let recovery = ws
        .recover_pending_index_from(
            storage,
            &crypto,
            &LiveIndex::empty(),
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    (ws, recovery)
}

/// Write a session marker JSON with a specific last_refresh time.
fn write_session_marker(storage: &dyn StorageBackend, session_id: &str, last_refresh: &str) {
    write_session_marker_at(storage, session_id, 0, last_refresh);
}

/// [`write_session_marker`] for marker generation `generation`.
fn write_session_marker_at(
    storage: &dyn StorageBackend,
    session_id: &str,
    generation: u64,
    last_refresh: &str,
) {
    let key = session_marker_key_at(session_id, generation);
    let entry = SessionEntry {
        hostname: "test".to_string(),
        pid: 1234,
        registered_at: last_refresh.to_string(),
        last_refresh: last_refresh.to_string(),
        boot_id: None,
        installation_id: None,
        pid_ns: None,
        elapsed_secs: None,
        committing: false,
        writes_heads: false,
    };
    let data = serde_json::to_vec(&entry).unwrap();
    storage.put(&key, &data).unwrap();
}

/// The recovering session's own marker, written now.
fn own_marker(storage: &dyn StorageBackend, session_id: &str) {
    write_session_marker(storage, session_id, &fresh_timestamp());
}

fn stale_timestamp() -> String {
    let stale = chrono::Utc::now() - chrono::Duration::hours(2);
    stale.to_rfc3339()
}

fn fresh_timestamp() -> String {
    chrono::Utc::now().to_rfc3339()
}

#[test]
fn recover_orphan_index_from_different_session() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    own_marker(&storage, "new");
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();

    // Write a valid journal for session "old" with no .json marker.
    let index_key = session_index_key("old");
    let (_pack_id, _chunk_id) = write_valid_journal(&storage, &crypto, &index_key);

    // Create a WriteSession with a different session ID.
    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "new".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert!(
        recovery.recovered_chunks > 0,
        "should recover chunks from orphan journal"
    );
    assert_eq!(recovery.recovered_sessions, vec!["old"]);
    assert_eq!(ws.recovered_index_keys.len(), 1);
    assert_eq!(ws.recovered_index_keys[0], index_key);
}

#[test]
fn recover_stale_index() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();
    own_marker(&storage, "current");

    // Write a stale .json marker and companion .index.
    write_session_marker(&storage, "stale", &stale_timestamp());
    storage.set_mtime(
        &session_marker_key("stale"),
        std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600),
    );
    let index_key = session_index_key("stale");
    write_valid_journal(&storage, &crypto, &index_key);

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert!(
        recovery.recovered_chunks > 0,
        "should recover chunks from stale session"
    );
    assert_eq!(recovery.recovered_sessions, vec!["stale"]);
    assert_eq!(ws.recovered_index_keys.len(), 1);
    assert_eq!(ws.recovered_index_keys[0], index_key);
    // .json marker must NOT be tracked for deletion — it's managed by
    // deregister_session() / the stale-session reap
    // (`sessions::reap_sessions`) only.
    assert!(
        storage.exists(&session_marker_key("stale")).unwrap(),
        "stale .json marker must not be deleted by recovery"
    );
}

#[test]
fn skip_active_session_index() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();

    // Write an active (fresh) .json marker and companion .index.
    write_session_marker(&storage, "active", &fresh_timestamp());
    let index_key = session_index_key("active");
    write_valid_journal(&storage, &crypto, &index_key);

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert_eq!(
        recovery.recovered_chunks, 0,
        "should skip active session's journal"
    );
    assert!(recovery.recovered_sessions.is_empty());
    assert!(ws.recovered_index_keys.is_empty());
}

#[test]
fn skip_unknown_marker_session_index() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();

    // Write invalid JSON as the session marker.
    storage
        .put(&session_marker_key("bad"), b"not valid json")
        .unwrap();
    let index_key = session_index_key("bad");
    write_valid_journal(&storage, &crypto, &index_key);

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert_eq!(
        recovery.recovered_chunks, 0,
        "should skip session with unknown marker state"
    );
    assert!(recovery.recovered_sessions.is_empty());
    assert!(ws.recovered_index_keys.is_empty());
}

/// Recovery of the journal of `id` with these marker generations and
/// timestamps written: whether it was recovered.
fn recovered_with_markers(markers: &[(u64, String)]) -> bool {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    for (generation, ts) in markers {
        write_session_marker_at(&storage, "rot", *generation, ts);
    }
    write_valid_journal(&storage, &crypto, &session_index_key("rot"));
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(
        recovery.recovered_sessions.is_empty(),
        ws.recovered_index_keys.is_empty()
    );
    !recovery.recovered_sessions.is_empty()
}

#[test]
fn journal_of_a_session_with_a_rotated_active_marker_is_skipped() {
    assert!(!recovered_with_markers(&[(2, fresh_timestamp())]));
}

#[test]
fn journal_with_only_a_stale_rotated_marker_is_recovered() {
    let old = (chrono::Utc::now() - chrono::Duration::minutes(50)).to_rfc3339();
    assert!(recovered_with_markers(&[(2, old)]));
}

/// Generations 9 and 10 are one session (10 parsed as a number): a
/// fresh 10 keeps the journal although 9, last in lexical order, is
/// stale.
#[test]
fn generations_past_nine_belong_to_their_session() {
    assert!(!recovered_with_markers(&[
        (9, stale_timestamp()),
        (10, fresh_timestamp())
    ]));
}

#[test]
fn any_active_key_wins() {
    assert!(!recovered_with_markers(&[
        (0, stale_timestamp()),
        (1, fresh_timestamp())
    ]));
    assert!(!recovered_with_markers(&[
        (0, fresh_timestamp()),
        (1, stale_timestamp())
    ]));
}

/// Records every `get` key, to show which markers recovery fetches.
struct GetLoggingBackend {
    inner: MemoryBackend,
    gets: std::sync::Mutex<Vec<String>>,
}

impl vykar_storage::InnerBackend for GetLoggingBackend {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for GetLoggingBackend;
    except [get];

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.gets.lock().unwrap().push(key.to_string());
        self.inner.get(key)
    }
}

/// Answers every GET of `hidden` with `Ok(None)` (gone since the LIST)
/// or, with `fail`, an error, while the LIST still shows it.
struct HiddenMarkerBackend {
    inner: MemoryBackend,
    hidden: String,
    fail: bool,
}

impl vykar_storage::InnerBackend for HiddenMarkerBackend {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for HiddenMarkerBackend;
    except [get];

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match (key == self.hidden, self.fail) {
            (false, _) => self.inner.get(key),
            (true, false) => Ok(None),
            (true, true) => Err(vykar_types::error::VykarError::Other("injected marker GET failure".into())),
        }
    }
}

/// A foreign marker listed with an old mtime whose GET finds it gone, or
/// fails, is `Unknown`, not stale: its journal is not recovered. (A
/// malformed body with the same mtime would be `Stale`.)
#[test]
fn gone_or_unreadable_marker_keeps_its_journal() {
    isolate_process_env();
    for fail in [false, true] {
        let storage = HiddenMarkerBackend {
            inner: MemoryBackend::with_mtimes(),
            hidden: session_marker_key("gone"),
            fail,
        };
        let crypto = test_crypto();
        write_session_marker(&storage, "gone", &stale_timestamp());
        storage.inner.set_mtime(
            &session_marker_key("gone"),
            std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600),
        );
        write_valid_journal(&storage, &crypto, &session_index_key("gone"));
        let (ws, recovery) = recover_from(&storage);
        assert!(recovery.recovered_sessions.is_empty(), "fail={fail}");
        assert!(ws.recovered_index_keys.is_empty(), "fail={fail}");
    }
}

/// Recovery reads only the markers of foreign sessions that have a
/// journal; a marker without one (our own included) is never fetched,
/// and the stale / active classification of the others is unchanged.
#[test]
fn recovery_fetches_only_markers_with_foreign_journals() {
    isolate_process_env();
    let storage = GetLoggingBackend {
        inner: MemoryBackend::new(),
        gets: Default::default(),
    };
    let crypto = test_crypto();
    write_session_marker(&storage, "current", &fresh_timestamp());
    write_session_marker(&storage, "other", &fresh_timestamp());
    write_session_marker(&storage, "active", &fresh_timestamp());
    write_valid_journal(&storage, &crypto, &session_index_key("active"));
    write_session_marker(&storage, "stale", &stale_timestamp());
    write_valid_journal(&storage, &crypto, &session_index_key("stale"));

    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_sessions, vec!["stale"]);
    assert_eq!(ws.recovered_index_keys, vec![session_index_key("stale")]);

    let gets = storage.gets.lock().unwrap().clone();
    let mut markers: Vec<&String> = gets.iter().filter(|k| k.ends_with(".json")).collect();
    markers.sort();
    assert_eq!(
        markers,
        [&session_marker_key("active"), &session_marker_key("stale")],
        "all GETs: {gets:?}"
    );
}

#[test]
fn mixed_valid_and_corrupt_journals() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    own_marker(&storage, "current");
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();

    // Valid orphan journal.
    let valid_key = session_index_key("valid");
    write_valid_journal(&storage, &crypto, &valid_key);

    // Corrupt orphan journal (random bytes).
    let corrupt_key = session_index_key("corrupt");
    storage.put(&corrupt_key, b"random garbage").unwrap();

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert!(
        recovery.recovered_chunks > 0,
        "should recover from the valid journal"
    );
    assert_eq!(recovery.recovered_sessions, vec!["valid"]);

    // Valid journal tracked for cleanup.
    assert_eq!(ws.recovered_index_keys.len(), 1);
    assert_eq!(ws.recovered_index_keys[0], valid_key);

    // Corrupt journal should have been deleted.
    assert!(
        !storage.exists(&corrupt_key).unwrap(),
        "corrupt .index should be deleted"
    );
}

#[test]
fn corrupt_stale_journal_deletes_index_preserves_json() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let chunk_index = LiveIndex::empty();

    // Write a stale .json marker.
    write_session_marker(&storage, "old", &stale_timestamp());
    // Write a corrupt .index companion.
    let index_key = session_index_key("old");
    storage.put(&index_key, b"corrupt data").unwrap();

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let _recovered = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();

    // Corrupt .index should be deleted.
    assert!(
        !storage.exists(&index_key).unwrap(),
        "corrupt .index should be deleted"
    );
    // .json marker must NOT be deleted — a live backup could still own it.
    assert!(
        storage.exists(&session_marker_key("old")).unwrap(),
        "stale .json must not be deleted by recovery"
    );
}

#[test]
fn zero_recovery_journals_tracked_for_cleanup() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();

    // Write a valid orphan journal.
    let index_key = session_index_key("old");
    let (_pack_id, chunk_id) = write_valid_journal(&storage, &crypto, &index_key);

    // Pre-populate the chunk index so recovery yields 0 new chunks.
    let mut chunk_index = LiveIndex::empty();
    chunk_index.add(chunk_id, 100, PackId::from_bytes([0x11; 32]), 0);

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();

    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &chunk_index,
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert_eq!(recovery.recovered_chunks, 0, "all chunks already indexed");
    assert_eq!(recovery.recovered_sessions, vec!["old"]);
    // The journal should still be tracked for cleanup.
    assert_eq!(
        ws.recovered_index_keys.len(),
        1,
        "Ok(0) journal should be tracked for cleanup"
    );
}

#[test]
fn cleanup_deletes_index_files_only() {
    isolate_process_env();
    let storage = MemoryBackend::new();

    // Simulate an orphan entry (index only, no json).
    let orphan_index = session_index_key("orphan");
    storage.put(&orphan_index, b"data").unwrap();

    // Simulate a stale entry (both index and json exist in storage).
    let stale_index = session_index_key("stale");
    let stale_json = session_marker_key("stale");
    storage.put(&stale_index, b"data").unwrap();
    storage.put(&stale_json, b"data").unwrap();

    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.recovered_index_keys = vec![orphan_index.clone(), stale_index.clone()];

    ws.cleanup_recovered_indices(&storage);

    assert!(
        !storage.exists(&orphan_index).unwrap(),
        "orphan .index should be deleted"
    );
    assert!(
        !storage.exists(&stale_index).unwrap(),
        "stale .index should be deleted"
    );
    // .json marker must NOT be touched by cleanup.
    assert!(
        storage.exists(&stale_json).unwrap(),
        "stale .json must not be deleted by cleanup"
    );
    assert!(ws.recovered_index_keys.is_empty(), "keys should be drained");
}

// ── Recovery verification ────────────────────────────────────────────

#[test]
fn v2_journal_with_exact_length_is_recovered() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let (pack_id, chunk_id) = write_journal(&storage, &crypto, &session_index_key("old"), Wire::V2);

    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 1);
    assert_eq!(
        ws.chunks
            .recovered_location(&ws.journal.entries, &chunk_id)
            .unwrap()
            .pack_id,
        pack_id
    );
    assert_eq!(ws.journal.entries.len(), 1, "recovered pack is re-seeded");
}

/// A pack sealed with a trailer is adopted by its length alone.
#[test]
fn recovered_trailer_pack_is_reseeded() {
    use crate::index::PendingChunkEntry;
    use crate::repo::pack::{PackType, PackWriter};
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let chunk_id = ChunkId::from_bytes([0x42; 32]);
    let mut writer = PackWriter::new(PackType::Data, 1024, HashAlgorithm::Blake2b);
    writer.add_blob(chunk_id, vec![7; 40]).unwrap();
    let sealed = writer.seal(&crypto).unwrap();
    let data = sealed.data.as_bytes().unwrap().to_vec();
    assert!(
        data.len() as u64 > sealed.entries[0].pack_offset + 40,
        "pack has a trailer"
    );
    storage.put(&sealed.pack_id.storage_key(), &data).unwrap();
    let entry = PendingPackEntry {
        pack_id: sealed.pack_id,
        chunks: sealed
            .entries
            .iter()
            .map(|e| PendingChunkEntry {
                chunk_id: e.chunk_id,
                stored_size: e.stored_size,
                pack_offset: e.pack_offset,
            })
            .collect(),
    };
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &[entry],
        Wire::V2,
    );

    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 1);
    assert_eq!(
        ws.chunks
            .recovered_location(&ws.journal.entries, &chunk_id)
            .unwrap()
            .pack_id,
        sealed.pack_id
    );
}

#[test]
fn v2_journal_with_short_pack_is_skipped_and_not_reseeded() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let (pack_id, data, entry) = fake_pack(0x11);
    storage
        .put(&pack_id.storage_key(), &data[..data.len() - 1])
        .unwrap();
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &[entry],
        Wire::V2,
    );

    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 0);
    assert!(!ws.chunks.has_recovered());
    assert!(
        ws.journal.entries.is_empty(),
        "skipped pack must not be re-seeded"
    );
    // The journal itself was processed and will be cleaned up.
    assert_eq!(recovery.recovered_sessions, vec!["old"]);
}

#[test]
fn v2_journal_trusts_length_without_reading_content() {
    // Same-length but different bytes: v2 skips the content check.
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let (pack_id, mut data, entry) = fake_pack(0x11);
    data[20] ^= 0xFF;
    storage.put(&pack_id.storage_key(), &data).unwrap();
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &[entry],
        Wire::V2,
    );

    let (_ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 1);
}

#[test]
fn legacy_journal_is_discarded_even_with_intact_pack() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let key = session_index_key("old");
    write_journal(&storage, &crypto, &key, Wire::Legacy);

    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 0);
    assert!(recovery.recovered_sessions.is_empty());
    assert!(!ws.chunks.has_recovered());
    assert!(ws.journal.entries.is_empty());
    assert!(!storage.exists(&key).unwrap(), "legacy journal is deleted");
}

#[test]
fn overflowing_pack_offset_is_skipped_without_panic() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let (pack_id, data, mut entry) = fake_pack(0x11);
    storage.put(&pack_id.storage_key(), &data).unwrap();
    entry.chunks[0].pack_offset = u64::MAX - 1;
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &[entry],
        Wire::V2,
    );

    let (_ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 0);
}

/// Counts `size()` calls and listings under `packs/` of the size lookup.
/// `MemoryBackend` uses the default `list_sized` (no sizes); `list_meta`
/// (the pack ages) goes to it uncounted.
struct LookupCountingBackend {
    inner: MemoryBackend,
    size_calls: std::sync::atomic::AtomicUsize,
    pack_lists: std::sync::atomic::AtomicUsize,
}

impl LookupCountingBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::with_mtimes(),
            size_calls: Default::default(),
            pack_lists: Default::default(),
        }
    }

    fn count_pack_list(&self, prefix: &str) {
        if prefix.starts_with("packs/") {
            self.pack_lists
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn counts(&self) -> (usize, usize) {
        let load = |c: &std::sync::atomic::AtomicUsize| c.load(std::sync::atomic::Ordering::SeqCst);
        (load(&self.pack_lists), load(&self.size_calls))
    }
}

impl vykar_storage::InnerBackend for LookupCountingBackend {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for LookupCountingBackend;
    except [list, size, list_sized, list_meta, server_ops];

    fn list_meta(
        &self,
        prefix: &str,
    ) -> vykar_types::error::Result<Vec<vykar_storage::ListedObject>> {
        self.inner.list_meta(prefix)
    }

    fn size(&self, key: &str) -> Result<Option<u64>> {
        self.size_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.size(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.count_pack_list(prefix);
        self.inner.list(prefix)
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<vykar_storage::ListedObject>> {
        self.count_pack_list(prefix);
        self.inner.list_sized(prefix)
    }

    // No server behind the inner backend: listings stay on `list_sized`.
    fn server_ops(&self) -> Option<&dyn vykar_storage::ServerOps> {
        None
    }
}

/// A single pack is sized with one `size()`: the cost model picks
/// per-pack lookups over a shard listing (one round either way).
#[test]
fn single_pack_is_sized_with_one_size_call() {
    isolate_process_env();
    let storage = LookupCountingBackend::new();
    let crypto = test_crypto();
    write_journal(&storage, &crypto, &session_index_key("old"), Wire::V2);

    let (_ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 1);
    assert_eq!(storage.counts(), (0, 1));
}

/// `persisted_pack_count` reaches the pack lookup: three packs in one
/// shard are listed in an empty repository, but sized one by one when
/// the repository is large (each shard listing would paginate). The
/// `3` case fails if the count is swapped with the width (1 here).
#[test]
fn persisted_pack_count_steers_journal_pack_lookups() {
    isolate_process_env();
    for (persisted, expected) in [(0, (1, 3)), (3, (1, 3)), (1_000_000, (0, 3))] {
        let storage = LookupCountingBackend::new();
        let crypto = test_crypto();
        let entries: Vec<PendingPackEntry> = (0..3u8)
            .map(|i| {
                let mut b = [0x11u8; 32];
                b[1] = i;
                let pack_id = PackId::from_bytes(b);
                storage.put(&pack_id.storage_key(), &[0u8; 64]).unwrap();
                PendingPackEntry {
                    pack_id,
                    chunks: vec![crate::index::PendingChunkEntry {
                        chunk_id: ChunkId::from_bytes([i; 32]),
                        stored_size: 64 - 13,
                        pack_offset: 13,
                    }],
                }
            })
            .collect();
        put_journal(
            &storage,
            &crypto,
            &session_index_key("old"),
            &entries,
            Wire::V2,
        );

        own_marker(&storage, "current");
        let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
        ws.session_id = "current".to_string();
        ws.persisted_pack_count = persisted;
        let recovery = ws
            .recover_pending_index_from(
                &storage,
                &crypto,
                &LiveIndex::empty(),
                1,
                &SystemClock,
                &CancelToken::new(),
            )
            .unwrap();
        assert_eq!(recovery.recovered_chunks, 3, "{persisted}");
        assert_eq!(storage.counts(), expected, "{persisted}");
    }
}

#[test]
fn unknown_journal_version_is_left_in_place() {
    isolate_process_env();
    let storage = MemoryBackend::new();
    let crypto = test_crypto();
    let (pack_id, data, entry) = fake_pack(0x11);
    storage.put(&pack_id.storage_key(), &data).unwrap();
    let key = session_index_key("future");
    // Version 4 stands for any version this binary does not know: what an
    // older binary does with version 3.
    let serialized = rmp_serde::to_vec(&(4u8, vec![entry])).unwrap();
    put_journal_bytes(&storage, &crypto, &key, &serialized);

    let (mut ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 0);
    assert!(recovery.recovered_sessions.is_empty());
    assert!(!ws.recovered_index_keys.contains(&key));
    assert!(storage.exists(&key).unwrap(), "kept after recovery");

    ws.cleanup_recovered_indices(&storage);
    assert!(storage.exists(&key).unwrap(), "kept after cleanup");
}

// ── Version-3 journals ───────────────────────────────────────────────

/// A pack sealed by `PackWriter` with `blobs` blobs (seeded by `seed`),
/// and its journal entry.
fn sealed(pack_type: PackType, seed: u8, blobs: usize) -> (PendingPackEntry, Vec<u8>) {
    sealed_with(
        PackWriter::new(pack_type, usize::MAX, HashAlgorithm::Blake2b),
        seed,
        blobs,
    )
}

fn sealed_with(mut writer: PackWriter, seed: u8, blobs: usize) -> (PendingPackEntry, Vec<u8>) {
    for i in 0..blobs {
        let mut id = [seed; 32];
        id[..4].copy_from_slice(&(i as u32).to_le_bytes());
        writer
            .add_blob(ChunkId::from_bytes(id), vec![seed; 20 + i % 7])
            .unwrap();
    }
    let sealed = writer.seal(&test_crypto()).unwrap();
    let entry = PendingPackEntry {
        pack_id: sealed.pack_id,
        chunks: sealed
            .entries
            .iter()
            .map(|e| PendingChunkEntry {
                chunk_id: e.chunk_id,
                stored_size: e.stored_size,
                pack_offset: e.pack_offset,
            })
            .collect(),
    };
    (entry, sealed.data.as_bytes().unwrap().to_vec())
}

/// Seal and store packs, returning their entries.
fn store_sealed(
    storage: &dyn StorageBackend,
    packs: &[(PackType, u8, usize)],
) -> Vec<PendingPackEntry> {
    packs
        .iter()
        .map(|&(t, seed, n)| {
            let (entry, data) = sealed(t, seed, n);
            storage.put(&entry.pack_id.storage_key(), &data).unwrap();
            entry
        })
        .collect()
}

fn put_journal_v3(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    key: &str,
    packs: &[JournalPack],
) {
    put_journal_bytes(
        storage,
        crypto,
        key,
        &encode_pending_journal(packs).unwrap(),
    );
}

/// Recover as session "current" (its marker written now) against
/// `chunk_index`, with `cancel`.
fn recover_with(
    storage: &dyn StorageBackend,
    chunk_index: &LiveIndex,
    cancel: &CancelToken,
) -> (WriteSession, PendingIndexRecovery) {
    own_marker(storage, "current");
    let crypto = test_crypto();
    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();
    let recovery = ws
        .recover_pending_index_from(storage, &crypto, chunk_index, 1, &SystemClock, cancel)
        .unwrap();
    (ws, recovery)
}

/// What a recovery left in the session, comparable across versions.
type Recovered = (
    usize,
    Vec<(PackId, Vec<(ChunkId, u32, u64)>)>,
    Vec<(PackId, u32)>,
    Vec<String>,
    Vec<String>,
    usize,
    bool,
    Vec<Option<PackId>>,
);

fn recovered_state(
    ws: &WriteSession,
    recovery: &PendingIndexRecovery,
    chunks: &[ChunkId],
) -> Recovered {
    let wire = ws
        .journal
        .entries
        .to_wire()
        .into_iter()
        .map(|e| {
            let chunks = e
                .chunks
                .iter()
                .map(|c| (c.chunk_id, c.stored_size, c.pack_offset))
                .collect();
            (e.pack_id, chunks)
        })
        .collect();
    let mut trailers: Vec<(PackId, u32)> = ws.pack_trailers.iter().map(|(k, v)| (*k, *v)).collect();
    trailers.sort_by_key(|(k, _)| *k.as_bytes());
    let locations = chunks
        .iter()
        .map(|id| {
            ws.chunks
                .recovered_location(&ws.journal.entries, id)
                .map(|l| l.pack_id)
        })
        .collect();
    (
        recovery.recovered_chunks,
        wire,
        trailers,
        recovery.recovered_sessions.clone(),
        ws.recovered_index_keys.clone(),
        recovery.packs_too_old,
        recovery.oldest_pack_age.is_some(),
        locations,
    )
}

/// The same sealed packs (a data pack, a tree pack, and one whose frame
/// exceeds a 64 KiB tail read), journaled as v2 and as v3: the session
/// ends up in the same state, with or without a chunk already indexed.
#[test]
fn v3_recovery_equals_v2_recovery() {
    isolate_process_env();
    let layout = [
        (PackType::Data, 0x31, 5),
        (PackType::Tree, 0x32, 3),
        (PackType::Data, 0x33, 1_600),
    ];
    for pre_indexed in [false, true] {
        let mut states = Vec::new();
        for wire in [Wire::V2, Wire::V3] {
            let storage = MemoryBackend::with_mtimes();
            let crypto = test_crypto();
            let entries = store_sealed(&storage, &layout);
            put_journal(&storage, &crypto, &session_index_key("old"), &entries, wire);
            let mut index = LiveIndex::empty();
            if pre_indexed {
                let c = &entries[1].chunks[0];
                index.add(c.chunk_id, c.stored_size, entries[1].pack_id, c.pack_offset);
            }
            let chunks: Vec<ChunkId> = entries
                .iter()
                .flat_map(|e| e.chunks.iter().map(|c| c.chunk_id))
                .collect();
            let (ws, recovery) = recover_with(&storage, &index, &CancelToken::new());
            assert_eq!(
                recovery.recovered_chunks,
                1_608 - usize::from(pre_indexed),
                "{pre_indexed}"
            );
            states.push(recovered_state(&ws, &recovery, &chunks));
        }
        assert_eq!(states[0], states[1], "{pre_indexed}");
    }
}

/// Counts `get_range()` calls on `packs/`.
struct RangeCountingBackend {
    inner: MemoryBackend,
    ranges: std::sync::atomic::AtomicUsize,
}

impl RangeCountingBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::with_mtimes(),
            ranges: Default::default(),
        }
    }

    fn ranges(&self) -> usize {
        self.ranges.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl vykar_storage::InnerBackend for RangeCountingBackend {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for RangeCountingBackend;
    except [get_range];

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        if key.starts_with("packs/") {
            self.ranges.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.get_range(key, offset, length)
    }
}

/// A v3 journal naming one good pack among bad ones: only the good pack
/// is adopted, the journal is processed (deleted after the commit), and
/// nothing fails.
#[test]
fn v3_rejects_bad_packs_and_keeps_going() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let id = |b: u8| PackId::from_bytes([b; 32]);
    let mut packs = Vec::new();

    // Good.
    let good = store_sealed(&storage, &[(PackType::Data, 0x41, 3)]).remove(0);
    packs.push(journal_pack(&good).unwrap());

    // Missing.
    let (missing, _) = sealed(PackType::Data, 0x42, 3);
    packs.push(journal_pack(&missing).unwrap());

    // Stored one byte short, journaled at its full length.
    let (short, data) = sealed(PackType::Data, 0x43, 3);
    storage
        .put(&short.pack_id.storage_key(), &data[..data.len() - 1])
        .unwrap();
    packs.push(journal_pack(&short).unwrap());

    // No trailer, journaled at its real length with a count whose
    // frame fits: the size check passes, the trailer read says Absent.
    let (plain, data) = sealed(PackType::Data, 0x44, 12);
    let end = crate::repo::pack_recovery::expected_pack_len(&plain).unwrap() as usize;
    storage.put(&id(0x44).storage_key(), &data[..end]).unwrap();
    packs.push(JournalPack {
        pack_id: id(0x44),
        pack_len: end as u64,
        blobs: 3,
    });

    // A damaged trailer: its footer's length no longer matches.
    let (entry, mut data) = sealed(PackType::Data, 0x45, 3);
    let n = data.len();
    data[n - 12] ^= 1;
    storage.put(&id(0x45).storage_key(), &data).unwrap();
    packs.push(JournalPack {
        pack_id: id(0x45),
        ..journal_pack(&entry).unwrap()
    });

    // A trailer written by a newer vykar.
    let (entry, mut data) = sealed(PackType::Data, 0x46, 3);
    crate::repo::pack_trailer::reseal_trailer_body(&mut data, &crypto, |b| b[0] = 9);
    storage.put(&id(0x46).storage_key(), &data).unwrap();
    packs.push(JournalPack {
        pack_id: id(0x46),
        ..journal_pack(&entry).unwrap()
    });

    // Journaled with another blob count than its trailer lists.
    let (entry, data) = sealed(PackType::Data, 0x47, 3);
    storage.put(&entry.pack_id.storage_key(), &data).unwrap();
    packs.push(JournalPack {
        blobs: 4,
        ..journal_pack(&entry).unwrap()
    });

    // A compact output.
    let (entry, data) = sealed_with(
        PackWriter::new_repack(usize::MAX, HashAlgorithm::Blake2b),
        0x48,
        3,
    );
    storage.put(&entry.pack_id.storage_key(), &data).unwrap();
    packs.push(journal_pack(&entry).unwrap());

    // Shapes that cannot hold a trailer: never looked up.
    packs.push(JournalPack {
        pack_id: id(0x49),
        pack_len: 1 << 20,
        blobs: 0,
    });
    packs.push(JournalPack {
        pack_id: id(0x4a),
        pack_len: 20,
        blobs: 1,
    });

    let key = session_index_key("old");
    put_journal_v3(&storage, &crypto, &key, &packs);
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 3);
    assert_eq!(recovery.recovered_sessions, vec!["old"]);
    assert_eq!(ws.recovered_index_keys, vec![key]);
    assert_eq!(
        ws.journal.entries.len(),
        1,
        "only the good pack is re-seeded"
    );
    assert_eq!(
        ws.journal.entries.to_wire()[0].pack_id,
        good.pack_id,
        "the good pack"
    );
    assert_eq!(
        ws.pack_trailers.get(&good.pack_id).copied(),
        Some(crate::repo::pack_trailer::trailer_frame_len(3))
    );
    assert_eq!(ws.pack_trailers.len(), 1);
    for c in &good.chunks {
        assert_eq!(
            ws.chunks
                .recovered_location(&ws.journal.entries, &c.chunk_id)
                .unwrap()
                .pack_id,
            good.pack_id
        );
    }
}

/// Fails the ranged read of one pack and returns one byte too few for
/// another; everything else passes through.
struct FailingRangeBackend {
    inner: MemoryBackend,
    fail: String,
    short: String,
}

impl vykar_storage::InnerBackend for FailingRangeBackend {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for FailingRangeBackend;
    except [get_range];

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        if key == self.fail {
            return Err(vykar_types::error::VykarError::Other("injected range failure".into()));
        }
        let mut data = self.inner.get_range(key, offset, length)?;
        if key == self.short
            && let Some(d) = data.as_mut()
        {
            d.pop();
        }
        Ok(data)
    }
}

/// A trailer read that fails, or comes back short, skips that pack
/// alone: recovery succeeds, the pack is neither re-seeded nor named
/// anywhere in the session, and the intact pack is adopted.
#[test]
fn v3_failed_or_short_trailer_read_skips_only_that_pack() {
    isolate_process_env();
    let (failed, failed_data) = sealed(PackType::Data, 0x51, 3);
    let (short, short_data) = sealed(PackType::Data, 0x52, 4);
    let (good, good_data) = sealed(PackType::Data, 0x53, 5);
    let storage = FailingRangeBackend {
        inner: MemoryBackend::with_mtimes(),
        fail: failed.pack_id.storage_key(),
        short: short.pack_id.storage_key(),
    };
    let crypto = test_crypto();
    for (e, data) in [
        (&failed, &failed_data),
        (&short, &short_data),
        (&good, &good_data),
    ] {
        storage.put(&e.pack_id.storage_key(), data).unwrap();
    }
    let key = session_index_key("old");
    put_journal(
        &storage,
        &crypto,
        &key,
        &[failed.clone(), short.clone(), good.clone()],
        Wire::V3,
    );
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 5);
    assert_eq!(recovery.recovered_sessions, vec!["old"]);
    assert_eq!(ws.recovered_index_keys, vec![key]);
    let wire = ws.journal.entries.to_wire();
    assert_eq!(wire.len(), 1);
    assert_eq!(wire[0].pack_id, good.pack_id);
    assert_eq!(
        ws.pack_trailers.keys().copied().collect::<Vec<_>>(),
        vec![good.pack_id]
    );
    for skipped in [&failed, &short] {
        for c in &skipped.chunks {
            assert!(
                ws.chunks
                    .recovered_location(&ws.journal.entries, &c.chunk_id)
                    .is_none()
            );
        }
    }
    for c in &good.chunks {
        assert_eq!(
            ws.chunks
                .recovered_location(&ws.journal.entries, &c.chunk_id)
                .unwrap()
                .pack_id,
            good.pack_id
        );
    }
}

/// Recovery follows the first entry of a pack listed twice: with its
/// true count first the pack is adopted once, with a wrong count first
/// it is not adopted at all.
#[test]
fn v3_duplicate_pack_follows_its_first_entry() {
    isolate_process_env();
    for true_count_first in [true, false] {
        let storage = MemoryBackend::with_mtimes();
        let crypto = test_crypto();
        let entry = store_sealed(&storage, &[(PackType::Data, 0x61, 3)]).remove(0);
        let right = journal_pack(&entry).unwrap();
        let wrong = JournalPack { blobs: 4, ..right };
        let packs = if true_count_first {
            [right, wrong]
        } else {
            [wrong, right]
        };
        put_journal_v3(&storage, &crypto, &session_index_key("old"), &packs);
        let (ws, recovery) = recover_from(&storage);
        let adopted = if true_count_first { 3 } else { 0 };
        assert_eq!(recovery.recovered_chunks, adopted, "{true_count_first}");
        assert_eq!(
            ws.journal.entries.len(),
            usize::from(true_count_first),
            "{true_count_first}"
        );
        assert_eq!(
            ws.pack_trailers.len(),
            usize::from(true_count_first),
            "{true_count_first}"
        );
    }
}

/// A too-old pack gets no ranged read and counts as too old; the young
/// one is adopted with exactly one.
#[test]
fn v3_old_pack_is_not_read() {
    isolate_process_env();
    let storage = RangeCountingBackend::new();
    let crypto = test_crypto();
    let entries = store_sealed(
        &storage,
        &[(PackType::Data, 0x51, 3), (PackType::Data, 0x52, 4)],
    );
    storage.inner.set_mtime(
        &entries[0].pack_id.storage_key(),
        std::time::SystemTime::now() - std::time::Duration::from_secs(6 * 3600 + 60),
    );
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &entries,
        Wire::V3,
    );
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 4);
    assert_eq!(recovery.packs_too_old, 1);
    assert!(recovery.oldest_pack_age.is_some());
    assert_eq!(storage.ranges(), 1);
    assert_eq!(ws.journal.entries.len(), 1);
    assert_eq!(ws.journal.entries.to_wire()[0].pack_id, entries[1].pack_id);
}

#[test]
fn v3_reads_one_range_per_adopted_pack() {
    isolate_process_env();
    let storage = RangeCountingBackend::new();
    let crypto = test_crypto();
    let layout: Vec<(PackType, u8, usize)> =
        (0..5u8).map(|i| (PackType::Data, 0x60 + i, 2)).collect();
    let entries = store_sealed(&storage, &layout);
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &entries,
        Wire::V3,
    );
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 10);
    assert_eq!(storage.ranges(), 5);
    let order: Vec<PackId> = ws
        .journal
        .entries
        .to_wire()
        .iter()
        .map(|e| e.pack_id)
        .collect();
    let journaled: Vec<PackId> = entries.iter().map(|e| e.pack_id).collect();
    assert_eq!(order, journaled, "re-seeded in journal order");
}

/// A cancelled session adopts nothing it did not read, and reads nothing.
#[test]
fn v3_recovery_stops_on_cancel() {
    isolate_process_env();
    let storage = RangeCountingBackend::new();
    let crypto = test_crypto();
    let entries = store_sealed(&storage, &[(PackType::Data, 0x71, 3)]);
    put_journal(
        &storage,
        &crypto,
        &session_index_key("old"),
        &entries,
        Wire::V3,
    );
    let cancel = CancelToken::new();
    cancel.cancel();
    let (ws, recovery) = recover_with(&storage, &LiveIndex::empty(), &cancel);
    assert_eq!(recovery.recovered_chunks, 0);
    assert!(ws.journal.entries.is_empty());
    assert_eq!(storage.ranges(), 0);
}

#[test]
fn malformed_v3_body_is_corrupt_and_deleted() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let key = session_index_key("old");
    put_journal_bytes(
        &storage,
        &crypto,
        &key,
        &rmp_serde::to_vec(&(3u8, "x")).unwrap(),
    );
    let (ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 0);
    assert!(recovery.recovered_sessions.is_empty());
    assert!(ws.recovered_index_keys.is_empty());
    assert!(!storage.exists(&key).unwrap(), "corrupt journal is deleted");
}

/// Old reads new: the reader of every v6 binary before version 3
/// (`git show ceaf83fe:crates/vykar-core/src/index/mod.rs`, lines
/// 281-290) takes `[fixarray, fixint v != 2, ..]` as a version it does not
/// know and leaves the journal in place (pinned for this binary by
/// `unknown_journal_version_is_left_in_place`). A real v3 journal is
/// refused by version there, never decoded.
#[test]
fn v3_journal_is_unknown_to_a_v2_reader() {
    let (entry, _) = sealed(PackType::Data, 0x81, 3);
    let bytes = encode_pending_journal(&[journal_pack(&entry).unwrap()]).unwrap();
    assert!(matches!(
        *bytes,
        [0x91..=0x9f, v @ 0x00..=0x7f, ..] if v != 2
    ));
}

/// A trailerless pack recovered from a v2 journal is re-journaled as v3
/// with the length of a pack with a trailer, so the next recovery
/// rejects it by length: lossy, never a failure.
#[test]
fn trailerless_pack_from_v2_is_rejected_after_a_v3_round() {
    isolate_process_env();
    let storage = MemoryBackend::with_mtimes();
    let crypto = test_crypto();
    let first = session_index_key("old");
    let (pack_id, chunk_id) = write_journal(&storage, &crypto, &first, Wire::V2);

    // The second session adopts it by length and is interrupted too:
    // its own journal is v3.
    let (mut ws, recovery) = recover_from(&storage);
    assert_eq!(recovery.recovered_chunks, 1);
    assert_eq!(ws.pack_trailers.get(&pack_id).copied(), Some(0));
    ws.journal.write_best_effort("current", &storage, &crypto);
    let second = session_index_key("current");
    let stored = storage.get(&second).unwrap().unwrap();
    let payload = unpack_object_expect_with_context(
        &stored,
        ObjectType::PendingIndex,
        PENDING_INDEX_OBJECT_CONTEXT,
        &crypto,
    )
    .unwrap();
    let packs =
        match decode_pending_journal(&compress::decompress_metadata(&payload).unwrap()).unwrap() {
            DecodedJournal::V3(packs) => packs,
            other => panic!("expected V3, got {other:?}"),
        };
    assert_eq!(packs.len(), 1);
    assert_eq!(packs[0].pack_id, pack_id);
    drop(ws);

    // The second session's marker is gone and the first journal reaped
    // (as an orphan); a third session recovers the second journal.
    storage.delete(&session_marker_key("current")).unwrap();
    storage.delete(&first).unwrap();
    own_marker(&storage, "third");
    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "third".to_string();
    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &LiveIndex::empty(),
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert_eq!(recovery.recovered_chunks, 0);
    assert_eq!(recovery.recovered_sessions, vec!["current"]);
    assert!(ws.journal.entries.is_empty(), "not adopted");
    assert!(
        ws.chunks
            .recovered_location(&ws.journal.entries, &chunk_id)
            .is_none()
    );
    assert!(storage.exists(&pack_id.storage_key()).unwrap());
}

#[test]
fn marker_state_ages_by_mtime_against_the_own_marker() {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1 << 30);
    let now = Some(vykar_storage::StoreNow::at(t));
    let stale = t - std::time::Duration::from_secs(46 * 60);
    let fresh = t - std::time::Duration::from_secs(60);
    let local = chrono::Utc::now();
    // A timestamp that is old by the local clock does not matter.
    let old_ts = Some(local - chrono::Duration::hours(5));
    assert_eq!(
        marker_state(Some(fresh), now, old_ts, local),
        MarkerState::Active
    );
    assert_eq!(
        marker_state(Some(stale), now, Some(local), local),
        MarkerState::Stale
    );
    // Malformed: stale once old by its mtime, else unknown.
    assert_eq!(
        marker_state(Some(stale), now, None, local),
        MarkerState::Stale
    );
    assert_eq!(
        marker_state(Some(fresh), now, None, local),
        MarkerState::Unknown
    );
    // An mtime but no reading of "now": unknown, never stale.
    assert_eq!(
        marker_state(Some(stale), None, Some(local), local),
        MarkerState::Unknown
    );
    // No mtime: the timestamp rule.
    assert_eq!(marker_state(None, None, old_ts, local), MarkerState::Stale);
    assert_eq!(
        marker_state(None, None, Some(local), local),
        MarkerState::Active
    );
    assert_eq!(marker_state(None, None, None, local), MarkerState::Unknown);
}

/// Without an mtime the timestamp rule counts whole seconds: a marker
/// 45 min + 0.5 s old by its timestamp is still active; one from the
/// future (clock skew) is active.
#[test]
fn marker_state_timestamp_rule_counts_whole_seconds() {
    let local = chrono::Utc::now();
    let ago = |ms: i64| Some(local - chrono::Duration::milliseconds(ms));
    assert_eq!(
        marker_state(None, None, ago(2_700_500), local),
        MarkerState::Active
    );
    assert_eq!(
        marker_state(None, None, ago(2_701_000), local),
        MarkerState::Stale
    );
    assert_eq!(
        marker_state(None, None, ago(-60_000), local),
        MarkerState::Active
    );
}

// ── The journal rule ─────────────────────────────────────────────────

/// A journal pack older than T_pack/2 on the store's clock is not
/// adopted (counted, its chunks uploaded again); a younger one is, and
/// its age is reported for the pull-back.
#[test]
fn packs_older_than_half_t_pack_are_not_recovered() {
    isolate_process_env();
    for (age_secs, adopted) in [(6 * 3600 + 60, false), (5 * 3600, true)] {
        let storage = MemoryBackend::with_mtimes();
        let crypto = test_crypto();
        let (pack_id, chunk_id) =
            write_journal(&storage, &crypto, &session_index_key("old"), Wire::V2);
        storage.set_mtime(
            &pack_id.storage_key(),
            std::time::SystemTime::now() - std::time::Duration::from_secs(age_secs),
        );
        let (ws, recovery) = recover_from(&storage);
        assert_eq!(recovery.recovered_sessions, vec!["old"], "{age_secs}");
        if adopted {
            assert_eq!(recovery.recovered_chunks, 1);
            assert_eq!(
                ws.chunks
                    .recovered_location(&ws.journal.entries, &chunk_id)
                    .unwrap()
                    .pack_id,
                pack_id
            );
            assert_eq!(recovery.packs_too_old, 0);
            let age = recovery.oldest_pack_age.expect("an adopted pack's age");
            assert!(
                age >= std::time::Duration::from_secs(age_secs)
                    && age < std::time::Duration::from_secs(age_secs + 60),
                "{age:?}"
            );
        } else {
            assert_eq!(recovery.recovered_chunks, 0);
            assert!(!ws.chunks.has_recovered());
            assert!(ws.journal.entries.is_empty(), "not re-seeded");
            assert_eq!(recovery.packs_too_old, 1);
            assert_eq!(recovery.oldest_pack_age, None);
            assert!(
                storage.exists(&pack_id.storage_key()).unwrap(),
                "stays an orphan"
            );
        }
    }
}

/// No reading of "now" (the own marker not listed) or no pack mtime:
/// unknown age, nothing adopted.
#[test]
fn unknown_age_is_not_recovered() {
    isolate_process_env();
    let crypto = test_crypto();
    // Mtimes, but no own marker.
    let storage = MemoryBackend::with_mtimes();
    write_journal(&storage, &crypto, &session_index_key("old"), Wire::V2);
    let mut ws = WriteSession::new(1024, 1024, 1, HashAlgorithm::Blake2b);
    ws.session_id = "current".to_string();
    let recovery = ws
        .recover_pending_index_from(
            &storage,
            &crypto,
            &LiveIndex::empty(),
            1,
            &SystemClock,
            &CancelToken::new(),
        )
        .unwrap();
    assert_eq!((recovery.recovered_chunks, recovery.packs_too_old), (0, 1));
    // An own marker, but a storage without mtimes.
    let storage = MemoryBackend::new();
    write_journal(&storage, &crypto, &session_index_key("old"), Wire::V2);
    let (_ws, recovery) = recover_from(&storage);
    assert_eq!((recovery.recovered_chunks, recovery.packs_too_old), (0, 1));
}
