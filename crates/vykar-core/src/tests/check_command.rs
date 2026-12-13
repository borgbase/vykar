use std::collections::HashMap;
use std::sync::Arc;

use crate::commands;
use crate::commands::check::{
    CheckError, IntegrityIssue, RepairAction, RepairMode, ServerVerifyOutcome,
    orphan_scan_for_test, process_verify_response, try_server_verify, verify_pack_full,
};
use crate::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use crate::index::ChunkIndexEntry;
use crate::repo::control::CancelToken;
use vykar_protocol::{VerifyPackResult, VerifyPacksPlanRequest, VerifyPacksResponse};
use vykar_storage::StorageBackend;
use vykar_storage::local_backend::LocalBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::helpers::{
    backup_single_source, init_repo, isolate_process_env, make_test_config, open_local_repo, pass,
};

/// Mock storage backend whose server returns a transient error from verify-packs.
struct TransientFailBackend;

impl StorageBackend for TransientFailBackend {
    fn get(&self, _key: &str) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn put(&self, _key: &str, _data: &[u8]) -> Result<()> {
        Ok(())
    }
    fn delete(&self, _key: &str) -> Result<()> {
        Ok(())
    }
    fn exists(&self, _key: &str) -> Result<bool> {
        Ok(false)
    }
    fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    fn get_range(&self, _key: &str, _offset: u64, _length: u64) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn create_dir(&self, _key: &str) -> Result<()> {
        Ok(())
    }
    fn server_ops(&self) -> Option<&dyn vykar_storage::ServerOps> {
        Some(self)
    }

    fn profile(&self) -> vykar_storage::BackendProfile {
        vykar_storage::BackendProfile {
            local: false,
            staged_put: false,
            request_width: 1,
            transfer_width: 1,
            restore_width: 1,
        }
    }

    vykar_storage::unsupported_server_ops!(except[server_ops]);
}

impl vykar_storage::ServerOps for TransientFailBackend {
    fn offers(&self, op: vykar_storage::ServerOp) -> bool {
        op == vykar_storage::ServerOp::VerifyPacks
    }
    fn capabilities(&self) -> Result<vykar_protocol::ServerCapabilities> {
        Ok(crate::testutil::fake_server_caps())
    }
    fn init(&self) -> Result<()> {
        Ok(())
    }
    fn verify_packs(&self, _plan: &VerifyPacksPlanRequest) -> Result<VerifyPacksResponse> {
        Err(VykarError::Other("transient failure".into()))
    }
}

#[test]
fn check_verify_data_flag_controls_data_verification_counters() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"check-verify-data").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-check-verify");

    let without_verify = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert!(without_verify.errors.is_empty());
    assert_eq!(without_verify.chunks_data_verified, 0);
    assert!(without_verify.chunks_existence_checked > 0);
    assert!(without_verify.packs_existence_checked > 0);

    let with_verify = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest {
            verify_data: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(with_verify.errors.is_empty());
    assert!(with_verify.chunks_data_verified > 0);
    assert!(with_verify.chunks_existence_checked > 0);
    assert!(with_verify.packs_existence_checked > 0);
}

#[test]
fn sampled_check_preserves_local_fallback_counters() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"sampled-check").unwrap();

    let mut config = init_repo(&repo_dir);
    config.check.full_every = None;
    backup_single_source(&config, &source_dir, "src", "sampled-check");
    let repo = open_local_repo(&repo_dir);
    let packs: std::collections::HashSet<_> = repo
        .chunk_index()
        .iter()
        .map(|(_, entry)| entry.pack_id)
        .collect();
    assert!(
        packs.len() > 1,
        "need data and tree packs to exercise sampling"
    );

    for distrust_server in [false, true] {
        for verify_data in [false, true] {
            let result = commands::check::run_with_progress(
                &config,
                pass(&config),
                &commands::check::CheckRequest {
                    verify_data,
                    distrust_server,
                    max_percent: 50,
                    ..Default::default()
                },
                None,
                &CancelToken::new(),
            )
            .unwrap();
            assert!(result.errors.is_empty());
            assert_eq!(result.snapshots_checked, 1);
            assert_eq!(result.packs_existence_checked, packs.len().div_ceil(2));
            assert!(result.chunks_existence_checked > 0);
            assert_eq!(
                result.chunks_data_verified,
                if verify_data {
                    result.chunks_existence_checked
                } else {
                    0
                }
            );
        }
    }
}

#[test]
fn check_reports_missing_pack_file_in_storage() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"check-missing-pack").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-check-pack");

    let repo = open_local_repo(&repo_dir);
    let (_chunk_id, entry) = repo.chunk_index().iter().next().unwrap();
    let pack_key = entry.pack_id.storage_key();
    let pack_path = repo_dir.join(&pack_key);
    assert!(pack_path.exists());
    std::fs::remove_file(pack_path).unwrap();

    let result = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert!(result.chunks_existence_checked > 0);
    assert!(result.packs_existence_checked > 0);
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.message.contains("missing from storage")),
        "expected missing pack error, got: {:?}",
        result
            .errors
            .iter()
            .map(|e| e.message.clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn check_reports_snapshot_metadata_load_failures() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"check-missing-meta").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-check-meta");

    let repo = open_local_repo(&repo_dir);
    let entry = repo.manifest().find_snapshot("snap-check-meta").unwrap();
    let snapshot_path = repo_dir.join("snapshots").join(entry.id.to_hex());
    assert!(snapshot_path.exists());
    // Corrupt the snapshot blob so it's still listed but fails to decrypt/deserialize.
    std::fs::write(&snapshot_path, b"corrupted-snapshot-data").unwrap();

    let result = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert_eq!(result.snapshots_checked, 0);
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.message.contains("failed to load metadata")),
        "expected metadata load error, got: {:?}",
        result
            .errors
            .iter()
            .map(|e| e.message.clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn check_with_progress_emits_phase_events() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"check-progress").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-check-progress");

    let mut events = Vec::new();
    let mut on_progress = |event| events.push(event);

    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
        Some(&crate::repo::control::FnMutSink::new(&mut on_progress)),
        &CancelToken::new(),
    )
    .unwrap();
    assert!(result.errors.is_empty());
    assert!(!events.is_empty());
    assert!(events.iter().any(|e| matches!(
        e,
        commands::check::CheckProgressEvent::SnapshotStarted { .. }
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        commands::check::CheckProgressEvent::PacksExistencePhaseStarted { .. }
    )));
}

#[test]
fn check_deduplicates_pack_existence_checks() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    // Write multiple small files — chunks will land in the same pack
    for i in 0..5 {
        std::fs::write(
            source_dir.join(format!("file{i}.txt")),
            format!("dedup-check-test-content-{i}"),
        )
        .unwrap();
    }

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-dedup", "snap-dedup");

    let result = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert!(result.errors.is_empty());
    assert!(result.chunks_existence_checked > 0);
    assert!(result.packs_existence_checked > 0);
    // Multiple chunks should share packs, so packs checked < chunks checked
    assert!(
        result.packs_existence_checked < result.chunks_existence_checked,
        "expected fewer packs ({}) than chunks ({})",
        result.packs_existence_checked,
        result.chunks_existence_checked,
    );
}

// ---------------------------------------------------------------------------
// Unit tests for process_verify_response, try_server_verify, verify_pack_full
// ---------------------------------------------------------------------------

fn make_pack_result(
    pack_key: &str,
    hash_valid: bool,
    header_valid: bool,
    blobs_valid: bool,
    error: Option<&str>,
) -> VerifyPackResult {
    VerifyPackResult {
        pack_key: pack_key.to_string(),
        hash_valid,
        header_valid,
        blobs_valid,
        error: error.map(|s| s.to_string()),
    }
}

#[test]
fn test_process_verify_response_missing_packs() {
    let resp = VerifyPacksResponse {
        truncated: false,
        results: vec![
            make_pack_result("packs/aa/pack1", true, true, true, None),
            make_pack_result("packs/bb/pack2", true, true, true, None),
        ],
    };
    let requested = vec![
        ("packs/aa/pack1", 5),
        ("packs/bb/pack2", 3),
        ("packs/cc/pack3", 7),
    ];
    let mut errors: Vec<CheckError> = Vec::new();
    let result = process_verify_response(&resp, &requested, &mut errors);

    assert_eq!(result.packs_responded, 2);
    assert_eq!(errors.len(), 1, "expected exactly 1 error for missing pack");
    assert!(
        errors[0].message.contains("pack3"),
        "error should mention the missing pack"
    );
    assert!(
        errors[0]
            .message
            .contains("not included in server response")
    );
}

#[test]
fn test_process_verify_response_unexpected_keys() {
    let resp = VerifyPacksResponse {
        truncated: false,
        results: vec![
            make_pack_result("packs/aa/pack1", true, true, true, None),
            make_pack_result("packs/xx/surprise", true, true, true, None),
        ],
    };
    let requested = vec![("packs/aa/pack1", 4)];
    let mut errors: Vec<CheckError> = Vec::new();
    let result = process_verify_response(&resp, &requested, &mut errors);

    // No CheckError for the unexpected key (only tracing::warn)
    assert!(
        errors.is_empty(),
        "unexpected key should not produce a CheckError"
    );
    // packs_responded excludes unexpected keys
    assert_eq!(result.packs_responded, 1);
}

#[test]
fn test_process_verify_response_mixed_pass_fail() {
    let resp = VerifyPacksResponse {
        truncated: false,
        results: vec![
            make_pack_result("packs/aa/pack1", true, true, true, None),
            make_pack_result("packs/bb/pack2", false, true, true, None),
            make_pack_result("packs/cc/pack3", true, true, true, Some("I/O error")),
        ],
    };
    let requested = vec![
        ("packs/aa/pack1", 10),
        ("packs/bb/pack2", 5),
        ("packs/cc/pack3", 3),
    ];
    let mut errors: Vec<CheckError> = Vec::new();
    let result = process_verify_response(&resp, &requested, &mut errors);

    assert_eq!(
        result.chunks_verified, 10,
        "only the passing pack's chunks count"
    );
    assert_eq!(result.packs_responded, 3);
    assert_eq!(errors.len(), 2, "two packs failed");
}

#[test]
fn test_process_verify_response_duplicate_keys() {
    // Server returns the same pack_key twice — should only count it once
    let resp = VerifyPacksResponse {
        truncated: false,
        results: vec![
            make_pack_result("packs/aa/pack1", true, true, true, None),
            make_pack_result("packs/aa/pack1", true, true, true, None), // duplicate
        ],
    };
    let requested = vec![("packs/aa/pack1", 5)];
    let mut errors: Vec<CheckError> = Vec::new();
    let result = process_verify_response(&resp, &requested, &mut errors);

    assert_eq!(
        result.packs_responded, 1,
        "duplicate should not inflate count"
    );
    assert_eq!(result.chunks_verified, 5, "chunks counted only once");
    assert!(errors.is_empty());
}

#[test]
fn test_server_fallback_no_stale_errors() {
    let storage: Arc<dyn StorageBackend> = Arc::new(TransientFailBackend);
    let pack_id = PackId::from_bytes([0u8; 32]);
    let chunk_id = ChunkId::from_bytes([1u8; 32]);
    let entry = ChunkIndexEntry {
        stored_size: 100,
        pack_id,
        pack_offset: 9,
    };
    let mut pack_chunks: HashMap<PackId, Vec<(ChunkId, ChunkIndexEntry)>> = HashMap::new();
    pack_chunks.insert(pack_id, vec![(chunk_id, entry)]);

    let outcome = try_server_verify(
        &storage,
        &pack_chunks,
        true,
        vykar_types::hash::HashAlgorithm::Blake2b,
        None,
        &CancelToken::new(),
    );

    match outcome {
        ServerVerifyOutcome::Fallback => {} // expected
        ServerVerifyOutcome::Ok { .. } => panic!("expected Fallback, got Ok"),
    }
    // The transient error should NOT appear in the caller's error list.
    // (It's logged via tracing::warn, not propagated as a CheckError.)
}

#[test]
fn test_verify_pack_full_overflow_offset() {
    isolate_process_env();
    let storage =
        LocalBackend::new(&tempfile::tempdir().unwrap().path().to_string_lossy()).unwrap();
    let crypto = vykar_crypto::testing::DeterministicEngine::new(
        crate::testutil::chunk_hasher_for([0u8; 32]),
    );
    let pack_id = PackId::from_bytes([0u8; 32]);

    // Create a minimal valid pack file so we get past the header check.
    let pack_data = b"VGERPACK\x01".to_vec(); // 8-byte magic + 1-byte version = 9 bytes
    let pack_key = pack_id.storage_key();
    storage.put(&pack_key, &pack_data).unwrap();

    let chunk_id = ChunkId::from_bytes([1u8; 32]);
    let entry = ChunkIndexEntry {
        stored_size: 10,
        pack_id,
        pack_offset: u64::MAX,
    };

    let mut issues: Vec<IntegrityIssue> = Vec::new();
    let count = verify_pack_full(
        &storage,
        &crypto,
        &pack_id,
        &[(chunk_id, entry)],
        &mut issues,
    );

    assert_eq!(count, 0);
    assert_eq!(issues.len(), 1);
    let msg = issues[0].to_check_error().message;
    assert!(
        msg.contains("exceeds addressable range") || msg.contains("blob range overflows"),
        "expected overflow error, got: {msg}",
    );
}

#[test]
fn test_verify_pack_full_overflow_add() {
    isolate_process_env();
    let storage =
        LocalBackend::new(&tempfile::tempdir().unwrap().path().to_string_lossy()).unwrap();
    let crypto = vykar_crypto::testing::DeterministicEngine::new(
        crate::testutil::chunk_hasher_for([0u8; 32]),
    );
    let pack_id = PackId::from_bytes([0u8; 32]);

    // Create a minimal valid pack file
    let pack_data = b"VGERPACK\x01".to_vec();
    let pack_key = pack_id.storage_key();
    storage.put(&pack_key, &pack_data).unwrap();

    let chunk_id = ChunkId::from_bytes([2u8; 32]);
    // offset + stored_size overflows usize on 64-bit: usize::MAX - 5 + 10 overflows
    let entry = ChunkIndexEntry {
        stored_size: 10,
        pack_id,
        pack_offset: (usize::MAX - 5) as u64,
    };

    let mut issues: Vec<IntegrityIssue> = Vec::new();
    let count = verify_pack_full(
        &storage,
        &crypto,
        &pack_id,
        &[(chunk_id, entry)],
        &mut issues,
    );

    assert_eq!(count, 0);
    assert_eq!(issues.len(), 1);
    let msg = issues[0].to_check_error().message;
    assert!(
        msg.contains("blob range overflows"),
        "expected overflow error, got: {msg}",
    );
}

// ---------------------------------------------------------------------------
// Item-level impact reporting (issue #122)
// ---------------------------------------------------------------------------

/// Build a config with very small pack sizes so each chunk lands in its own
/// pack. Needed by the item-impact tests below: they delete a pack containing
/// only file data, and this only works reliably when item_ptrs chunks live in
/// a *different* pack from the file data chunks.
fn init_repo_small_packs(repo_dir: &std::path::Path) -> crate::config::VykarConfig {
    let mut config = make_test_config(repo_dir);
    config.repository.min_pack_size = 1;
    config.repository.max_pack_size = 4 * 1024;
    commands::init::run(&config, pass(&config)).unwrap();
    config
}

/// Pick a pack that contains no item_ptrs chunks for any snapshot in `repo`.
/// Returns the pack id and the set of `(snapshot_name, item_path, item_index)`
/// tuples whose chunks live in that pack.
fn pick_data_only_pack(
    repo_dir: &std::path::Path,
) -> (
    PackId,
    Vec<(String, String, usize, vykar_types::snapshot_id::SnapshotId)>,
) {
    use crate::commands::list::load_snapshot_items;
    use crate::snapshot::item::ItemType;

    let repo = open_local_repo(repo_dir);

    // Collect item_ptrs chunk ids across every snapshot — these must NOT be in
    // the pack we delete (otherwise the snapshot becomes unreadable).
    let entries = repo.manifest().snapshots.clone();
    let mut item_ptrs_chunks: std::collections::HashSet<ChunkId> = std::collections::HashSet::new();
    for entry in &entries {
        let meta = crate::commands::list::load_snapshot_meta(&repo, &entry.name).unwrap();
        for chunk_id in &meta.item_ptrs {
            item_ptrs_chunks.insert(*chunk_id);
        }
    }

    // Pack candidates: any pack whose chunks are all data (none in item_ptrs).
    let mut pack_to_chunks: HashMap<PackId, Vec<ChunkId>> = HashMap::new();
    for (chunk_id, entry) in repo.chunk_index().iter() {
        pack_to_chunks
            .entry(entry.pack_id)
            .or_default()
            .push(chunk_id);
    }
    let candidate = pack_to_chunks
        .iter()
        .find(|(_, chunks)| chunks.iter().all(|c| !item_ptrs_chunks.contains(c)))
        .map(|(pid, chunks)| (*pid, chunks.clone()))
        .expect("expected at least one data-only pack — small pack size should ensure this");
    let candidate_chunks: std::collections::HashSet<ChunkId> =
        candidate.1.iter().copied().collect();

    // Walk every snapshot's items_stream to find affected items.
    let mut affected: Vec<(String, String, usize, vykar_types::snapshot_id::SnapshotId)> =
        Vec::new();
    for entry in &entries {
        let items = load_snapshot_items(&repo, &entry.name, &CancelToken::new()).unwrap();
        for (i, item) in items.iter().enumerate() {
            if item.entry_type == ItemType::RegularFile
                && item.chunks.iter().any(|c| candidate_chunks.contains(&c.id))
            {
                affected.push((entry.name.clone(), item.path.clone(), i, entry.id));
            }
        }
    }

    (candidate.0, affected)
}

#[test]
fn check_reports_items_affected_by_missing_pack() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    // Several distinct files large enough that each lands in its own pack
    // (config below sets max_pack_size to 4 KiB).
    let file_names = ["alpha.bin", "beta.bin", "gamma.bin"];
    for (i, name) in file_names.iter().enumerate() {
        // Distinct content so chunk ids don't dedup across files.
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_dir.join(name), payload).unwrap();
    }

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-impact", "snap-impact");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    let pack_path = repo_dir.join(deleted_pack.storage_key());
    assert!(pack_path.exists(), "pack file missing before deletion");
    std::fs::remove_file(&pack_path).unwrap();
    assert!(
        !expected_items.is_empty(),
        "test setup picked a pack with no referencing items"
    );

    let result = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();

    // Pack-level error from Phase 2 must still be present (existing behavior).
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.message.contains("missing from storage")),
        "expected pack-level missing error, got: {:?}",
        result
            .errors
            .iter()
            .map(|e| (e.context.clone(), e.message.clone()))
            .collect::<Vec<_>>()
    );

    // Item-level rendered errors: one per affected item.
    let item_error_count = result
        .errors
        .iter()
        .filter(|e| e.message.starts_with("references missing pack"))
        .count();
    assert_eq!(
        item_error_count,
        expected_items.len(),
        "expected {} item-level errors, got: {:?}",
        expected_items.len(),
        result
            .errors
            .iter()
            .map(|e| (e.context.clone(), e.message.clone()))
            .collect::<Vec<_>>()
    );

    // Structured impacts: one per affected file, all pointing to the same snapshot.
    assert_eq!(result.item_impacts.len(), expected_items.len());
    let snapshot_id = expected_items[0].3;
    for impact in &result.item_impacts {
        assert_eq!(impact.snapshot_id, snapshot_id);
        assert_eq!(impact.snapshot_name, "snap-impact");
        assert!(!impact.affected_chunks.is_empty());
        // Every chunk in this impact must point at the deleted pack.
        for (_chunk_id, pack_id) in &impact.affected_chunks {
            assert_eq!(*pack_id, deleted_pack);
        }
    }

    // Pre-walked expected (item_path, item_index) tuples must match exactly,
    // catching any ordinal regression — not just shuffles within the set.
    let mut expected_pairs: Vec<(&str, usize)> = expected_items
        .iter()
        .map(|(_name, path, idx, _id)| (path.as_str(), *idx))
        .collect();
    expected_pairs.sort();
    let mut actual_pairs: Vec<(&str, usize)> = result
        .item_impacts
        .iter()
        .map(|i| (i.item_path.as_str(), i.item_index))
        .collect();
    actual_pairs.sort();
    assert_eq!(actual_pairs, expected_pairs);

    // Impacts are emitted in ascending stream order.
    let indexes: Vec<usize> = result.item_impacts.iter().map(|i| i.item_index).collect();
    let mut sorted = indexes.clone();
    sorted.sort();
    assert_eq!(
        indexes, sorted,
        "impacts should be emitted in ascending stream order"
    );
}

#[test]
fn check_repair_dry_run_includes_item_impact() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    for (i, name) in ["one.bin", "two.bin"].iter().enumerate() {
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_dir.join(name), payload).unwrap();
    }

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-dry", "snap-dry");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();
    assert!(!expected_items.is_empty());

    let result = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::PlanOnly,
        None,
        &CancelToken::new(),
    )
    .unwrap();

    assert!(
        !result.check_result.item_impacts.is_empty(),
        "PlanOnly should expose item_impacts on CheckResult"
    );
    assert!(
        result
            .check_result
            .errors
            .iter()
            .any(|e| e.message.starts_with("references missing pack")),
        "PlanOnly's CheckResult.errors should include item-level lines, got: {:?}",
        result
            .check_result
            .errors
            .iter()
            .map(|e| (e.context.clone(), e.message.clone()))
            .collect::<Vec<_>>()
    );
    // No repair was applied (PlanOnly mode).
    assert!(result.applied.is_empty());
}

// ---------------------------------------------------------------------------
// Item-granular repair (issue #123)
// ---------------------------------------------------------------------------

/// Backup three distinct files into separate packs, delete the pack covering
/// only one of them, and verify repair drops just that item — preserving the
/// snapshot under a new id with the surviving items intact.
#[test]
fn repair_drops_items_via_missing_pack_keeps_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    let file_names = ["alpha.bin", "beta.bin", "gamma.bin"];
    for (i, name) in file_names.iter().enumerate() {
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_dir.join(name), payload).unwrap();
    }

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-drop", "snap-drop");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    assert!(!expected_items.is_empty());
    // Only run the test when *some* but not *all* items would be dropped —
    // otherwise the planner would correctly fall back to whole-snapshot.
    assert!(
        expected_items.len() < file_names.len(),
        "test expects partial coverage; got all items affected"
    );
    let original_id = expected_items[0].3;
    let dropped_paths: std::collections::HashSet<String> = expected_items
        .iter()
        .map(|(_, p, _, _)| p.clone())
        .collect();
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();

    let result = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let drop_actions: Vec<_> = result
        .applied
        .iter()
        .filter(|a| matches!(a, RepairAction::DropItemsFromSnapshot { .. }))
        .collect();
    assert_eq!(
        drop_actions.len(),
        1,
        "expected one DropItemsFromSnapshot, got: {:?}",
        result.applied
    );
    if let RepairAction::DropItemsFromSnapshot {
        snapshot_name,
        item_indices,
        ..
    } = drop_actions[0]
    {
        assert_eq!(snapshot_name, "snap-drop");
        assert_eq!(item_indices.len(), expected_items.len());
    }

    // The snapshot must still appear under the same name but a different id.
    let repo = open_local_repo(&repo_dir);
    let entry = repo
        .manifest()
        .find_snapshot("snap-drop")
        .expect("snapshot should still be listed by name");
    assert_ne!(
        entry.id, original_id,
        "snapshot should have been rewritten under a new id"
    );

    // Restore: dropped paths must be absent; surviving paths byte-identical.
    let dest = tmp.path().join("restored");
    std::fs::create_dir_all(&dest).unwrap();
    commands::restore::run(
        &config,
        pass(&config),
        &RestoreRequest {
            snapshot: "snap-drop",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    for name in &file_names {
        let restored = walk_find_file(&dest, name);
        let in_drop = dropped_paths.iter().any(|p| p.ends_with(name));
        if in_drop {
            assert!(
                restored.is_none(),
                "expected {name} to be absent (was dropped)"
            );
        } else {
            let restored = restored.unwrap_or_else(|| panic!("{name} missing after restore"));
            let expected = std::fs::read(source_dir.join(name)).unwrap();
            let got = std::fs::read(&restored).unwrap();
            assert_eq!(got, expected, "{name} content mismatch after restore");
        }
    }
}

/// When deleting the only data pack means *every* item is affected, the
/// planner must fall back to RemoveDanglingSnapshot (not emit
/// DropItemsFromSnapshot for an empty surviving set).
#[test]
fn repair_falls_back_to_whole_snapshot_when_all_items_affected() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    // Single file → its data pack is the only pack with item chunks.
    std::fs::write(source_dir.join("only.bin"), vec![7u8; 2048]).unwrap();

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-all", "snap-all");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    assert_eq!(expected_items.len(), 1);
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();

    let result = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let has_drop = result
        .applied
        .iter()
        .any(|a| matches!(a, RepairAction::DropItemsFromSnapshot { .. }));
    assert!(
        !has_drop,
        "all-items-affected should NOT emit DropItemsFromSnapshot, got: {:?}",
        result.applied
    );
    let has_dangling = result
        .applied
        .iter()
        .any(|a| matches!(a, RepairAction::RemoveDanglingSnapshot { .. }));
    assert!(
        has_dangling,
        "expected RemoveDanglingSnapshot fallback, got: {:?}",
        result.applied
    );
}

/// Dry-run output exposes the new variant via `repair_plan.actions`.
#[test]
fn repair_dry_run_emits_drop_items_from_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    for (i, name) in ["a.bin", "b.bin", "c.bin"].iter().enumerate() {
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_dir.join(name), payload).unwrap();
    }

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-pln", "snap-pln");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    assert!(!expected_items.is_empty() && expected_items.len() < 3);
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();

    let result = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::PlanOnly,
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let drops: Vec<&RepairAction> = result
        .plan
        .actions
        .iter()
        .filter(|a| matches!(a, RepairAction::DropItemsFromSnapshot { .. }))
        .collect();
    assert_eq!(
        drops.len(),
        1,
        "PlanOnly should surface DropItemsFromSnapshot in plan.actions"
    );
    if let RepairAction::DropItemsFromSnapshot {
        item_indices,
        dropped_paths,
        reasons,
        ..
    } = drops[0]
    {
        assert_eq!(item_indices.len(), expected_items.len());
        assert_eq!(dropped_paths.len(), item_indices.len());
        assert_eq!(reasons.len(), item_indices.len());
        for r in reasons {
            assert!(
                r.starts_with("chunks in missing pack"),
                "expected reason to mention missing pack, got: {r}"
            );
        }
    }
    // PlanOnly should not have applied anything.
    assert!(result.applied.is_empty());
}

/// Two snapshots reference distinct file data; dropping items from one must
/// leave the other's chunks untouched, and the swept index must hold only
/// what the surviving snapshots reference.
#[test]
fn repair_drops_items_and_sweeps_the_index() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_a = tmp.path().join("source_a");
    let source_b = tmp.path().join("source_b");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_a).unwrap();
    std::fs::create_dir_all(&source_b).unwrap();
    for (i, name) in ["x.bin", "y.bin"].iter().enumerate() {
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_a.join(name), payload).unwrap();
    }
    // Snapshot B contains a *different* file so its data lives in distinct
    // packs from snapshot A's; this lets us delete one of A's packs without
    // affecting B at all.
    std::fs::write(source_b.join("z.bin"), vec![42u8; 2048]).unwrap();

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_a, "src-a", "snap-a");
    backup_single_source(&config, &source_b, "src-b", "snap-b");

    let (deleted_pack, expected_items) = pick_data_only_pack(&repo_dir);
    assert!(!expected_items.is_empty());
    // Filter to the snapshot we actually want to mutate. The picker may pick
    // any data-only pack; require the affected items to all be in snap-a so
    // the test asserts hold.
    if !expected_items
        .iter()
        .all(|(name, _, _, _)| name == "snap-a")
    {
        // Skip the test silently if the picker chose snap-b's pack — the
        // planner-level invariants are exercised by the other tests.
        return;
    }
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();

    let result = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert!(
        result
            .applied
            .iter()
            .any(|a| matches!(a, RepairAction::DropItemsFromSnapshot { .. }))
    );
    assert!(
        result
            .applied
            .iter()
            .any(|a| matches!(a, RepairAction::RemoveUnreferencedEntries))
    );

    // After repair, every index entry is referenced by a surviving
    // snapshot; no ghost entries remain. snap-b's chunks are unchanged.
    let mut repo = open_local_repo(&repo_dir);
    let report =
        crate::commands::compact::report_unreferenced_on_repo(&mut repo, &CancelToken::new())
            .unwrap();
    assert!(
        report.unreferenced.is_empty(),
        "the repair's sweep should leave no unreferenced entries: {:?}",
        report.unreferenced
    );
    // snap-b must still restore byte-identical.
    let dest = tmp.path().join("restored_b");
    std::fs::create_dir_all(&dest).unwrap();
    commands::restore::run(
        &config,
        pass(&config),
        &RestoreRequest {
            snapshot: "snap-b",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    let restored = walk_find_file(&dest, "z.bin").expect("z.bin missing after restore");
    let got = std::fs::read(&restored).unwrap();
    let expected = std::fs::read(source_b.join("z.bin")).unwrap();
    assert_eq!(got, expected);
}

/// Rewrite a snapshot's on-disk blob with a bumped `format_version`, leaving
/// the (frozen) envelope otherwise intact. Used to simulate a snapshot written
/// by a future vykar.
fn bump_snapshot_version_on_disk(repo_dir: &std::path::Path, snapshot_name: &str, version: u32) {
    use crate::repo::format::{ObjectType, pack_object_with_context};
    let repo = open_local_repo(repo_dir);
    let entry = repo
        .manifest()
        .find_snapshot(snapshot_name)
        .unwrap()
        .clone();
    let mut meta = crate::commands::list::load_snapshot_meta(&repo, snapshot_name).unwrap();
    meta.format_version = version;
    let bytes = rmp_serde::to_vec(&meta).unwrap();
    let packed = pack_object_with_context(
        ObjectType::SnapshotMeta,
        entry.id.as_bytes(),
        &bytes,
        repo.crypto().as_ref(),
    )
    .unwrap();
    repo.storage()
        .put(&entry.id.storage_key(), &packed)
        .unwrap();
}

/// Back up one snapshot "snap-a" and open the repository: its manifest
/// holds snap-a only, so any other snapshot object is an orphan to the scan.
fn repo_for_orphan_scan(tmp: &std::path::Path) -> (crate::config::VykarConfig, crate::repo::Repo) {
    let repo_dir = tmp.join("repo");
    let source_dir = tmp.join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"orphan-scan").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-a");
    let repo = open_local_repo(&repo_dir);
    (config, repo)
}

/// Pack `meta_bytes` as snapshot metadata under a fresh ID and store it
/// outside the manifest.
fn put_orphan_meta(
    repo: &crate::repo::Repo,
    meta_bytes: &[u8],
) -> vykar_types::snapshot_id::SnapshotId {
    use crate::repo::format::{ObjectType, pack_object_with_context};

    let orphan = vykar_types::snapshot_id::SnapshotId::generate();
    let packed = pack_object_with_context(
        ObjectType::SnapshotMeta,
        orphan.as_bytes(),
        meta_bytes,
        repo.crypto().as_ref(),
    )
    .unwrap();
    repo.storage().put(&orphan.storage_key(), &packed).unwrap();
    orphan
}

/// The issues naming `orphan`, by ID or in a `SnapshotReadFailed` label.
fn orphan_issues(
    issues: Vec<IntegrityIssue>,
    orphan: vykar_types::snapshot_id::SnapshotId,
) -> Vec<IntegrityIssue> {
    issues
        .into_iter()
        .filter(|i| match i {
            IntegrityIssue::CorruptSnapshot { snapshot_id, .. }
            | IntegrityIssue::UnsupportedSnapshotVersion { snapshot_id, .. }
            | IntegrityIssue::IncompatibleSnapshotEnvelope { snapshot_id, .. } => {
                *snapshot_id == orphan
            }
            IntegrityIssue::SnapshotReadFailed { snapshot_name, .. } => {
                snapshot_name.contains(&orphan.to_string())
            }
            _ => false,
        })
        .collect()
}

/// A too-new orphan (not in the manifest) is classified unsupported by the
/// Phase 0 orphan scan, never corrupt: repair must not delete it.
#[test]
fn check_orphan_scan_classifies_too_new_orphan_as_unsupported() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, mut repo) = repo_for_orphan_scan(tmp.path());
    let mut meta = crate::commands::list::load_snapshot_meta(&repo, "snap-a").unwrap();
    meta.format_version = 999;
    let orphan = put_orphan_meta(&repo, &rmp_serde::to_vec(&meta).unwrap());

    let issues = orphan_issues(orphan_scan_for_test(&mut repo, &config).unwrap(), orphan);
    assert_eq!(issues.len(), 1, "got: {issues:?}");
    assert!(
        matches!(
            &issues[0],
            IntegrityIssue::UnsupportedSnapshotVersion {
                snapshot_id,
                snapshot_name: None,
                version: 999,
            } if *snapshot_id == orphan
        ),
        "got: {issues:?}"
    );
}

/// An orphan whose envelope is one field longer than this build's is
/// classified as an incompatible envelope by the Phase 0 orphan scan.
#[test]
fn check_orphan_scan_classifies_longer_envelope_as_incompatible() {
    use crate::snapshot::SNAPSHOT_META_FIELD_COUNT;

    let tmp = tempfile::tempdir().unwrap();
    let (config, mut repo) = repo_for_orphan_scan(tmp.path());
    let meta = crate::commands::list::load_snapshot_meta(&repo, "snap-a").unwrap();
    let mut bytes = rmp_serde::to_vec(&meta).unwrap();
    assert_eq!(
        bytes.first().copied(),
        Some(0x90 | u8::try_from(SNAPSHOT_META_FIELD_COUNT).unwrap()),
        "fixture assumes a {SNAPSHOT_META_FIELD_COUNT}-element fixarray"
    );
    bytes[0] = 0x90 | u8::try_from(SNAPSHOT_META_FIELD_COUNT + 1).unwrap();
    bytes.push(0xC0); // nil — the hypothetical new field
    let orphan = put_orphan_meta(&repo, &bytes);

    let issues = orphan_issues(orphan_scan_for_test(&mut repo, &config).unwrap(), orphan);
    assert_eq!(issues.len(), 1, "got: {issues:?}");
    assert!(
        matches!(
            &issues[0],
            IntegrityIssue::IncompatibleSnapshotEnvelope {
                snapshot_id,
                snapshot_name: None,
                detail,
            } if *snapshot_id == orphan && !detail.is_empty()
        ),
        "got: {issues:?}"
    );
}

/// A healthy orphan raises no issue in the Phase 0 orphan scan.
#[test]
fn check_orphan_scan_ignores_healthy_orphan() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, mut repo) = repo_for_orphan_scan(tmp.path());
    let meta = crate::commands::list::load_snapshot_meta(&repo, "snap-a").unwrap();
    put_orphan_meta(&repo, &rmp_serde::to_vec(&meta).unwrap());

    let issues = orphan_scan_for_test(&mut repo, &config).unwrap();
    assert!(issues.is_empty(), "got: {issues:?}");
}

/// A snapshot written by a newer format version is classified as *unsupported*
/// (not corrupt) by plain `check`, and both repair modes refuse outright.
#[test]
fn check_flags_unsupported_version_and_repair_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"future-snapshot").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-future");

    bump_snapshot_version_on_disk(&repo_dir, "snap-future", 999);

    // Plain check: reports it as unsupported, never as corrupt.
    let res = commands::check::run(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert!(
        res.errors
            .iter()
            .any(|e| e.message.contains("newer vykar") && e.message.contains("999")),
        "expected unsupported-version error, got: {:?}",
        res.errors
    );
    assert!(
        !res.errors
            .iter()
            .any(|e| e.message.contains("corrupt or undecryptable")),
        "too-new snapshot must not be classified as corrupt: {:?}",
        res.errors
    );

    // Both repair modes refuse before producing a plan / mutating anything.
    let plan_err = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::PlanOnly,
        None,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(plan_err.contains("aborting repair"), "got: {plan_err}");

    let apply_err = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(apply_err.contains("aborting repair"), "got: {apply_err}");
}

/// Rewrite a snapshot's on-disk blob so its positional envelope carries one
/// *extra* field — what a future vykar that appended to `SnapshotMeta` writes.
///
/// Longer, not shorter: a shorter array still decodes via `#[serde(default)]`,
/// which is what makes the format backward-readable.
fn extend_snapshot_envelope_on_disk(repo_dir: &std::path::Path, snapshot_name: &str) {
    use crate::repo::format::{ObjectType, pack_object_with_context};
    use crate::snapshot::SNAPSHOT_META_FIELD_COUNT;

    let repo = open_local_repo(repo_dir);
    let entry = repo
        .manifest()
        .find_snapshot(snapshot_name)
        .unwrap()
        .clone();
    let meta = crate::commands::list::load_snapshot_meta(&repo, snapshot_name).unwrap();
    let mut bytes = rmp_serde::to_vec(&meta).unwrap();
    assert_eq!(
        bytes.first().copied(),
        Some(0x90 | u8::try_from(SNAPSHOT_META_FIELD_COUNT).unwrap()),
        "fixture assumes a {SNAPSHOT_META_FIELD_COUNT}-element fixarray"
    );
    bytes[0] = 0x90 | u8::try_from(SNAPSHOT_META_FIELD_COUNT + 1).unwrap();
    bytes.push(0xC0); // nil — the hypothetical new field

    let packed = pack_object_with_context(
        ObjectType::SnapshotMeta,
        entry.id.as_bytes(),
        &bytes,
        repo.crypto().as_ref(),
    )
    .unwrap();
    repo.storage()
        .put(&entry.id.storage_key(), &packed)
        .unwrap();
}

/// Set up a repo holding exactly one snapshot, whose envelope is one field
/// longer than this build's — the shape a newer vykar writes.
///
/// Uses an isolated local cache so the state matches the real multi-host case:
/// this host has never successfully read the blob, so the snapshot is absent
/// from the manifest and the scan reaches its Phase 0 orphan path — the one
/// that used to classify it `CorruptSnapshot` and delete it.
fn repo_with_future_envelope_snapshot(
    tmp: &std::path::Path,
) -> (crate::config::VykarConfig, std::path::PathBuf) {
    let repo_dir = tmp.join("repo");
    let source_dir = tmp.join("source");
    let cache_dir = tmp.join("cache");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"future-envelope").unwrap();

    let mut config = init_repo(&repo_dir);
    config.cache_dir = Some(cache_dir.to_string_lossy().to_string());
    backup_single_source(&config, &source_dir, "src-a", "snap-future");
    extend_snapshot_envelope_on_disk(&repo_dir, "snap-future");
    let _ = std::fs::remove_dir_all(&cache_dir);
    (config, repo_dir)
}

/// A snapshot whose envelope is *longer* than this build's must be classified
/// as version skew, never corruption, so repair refuses instead of "repairing"
/// it by deleting another host's snapshot.
///
/// This is the case `UnsupportedSnapshotVersion` structurally cannot cover:
/// reading `format_version` requires a successful decode, which is exactly what
/// a length mismatch prevents. Without the dedicated classification the blob
/// lands in `CorruptSnapshot` and `RemoveCorruptSnapshot` deletes it.
#[test]
fn check_repair_refuses_on_incompatible_envelope() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, _repo_dir) = repo_with_future_envelope_snapshot(tmp.path());

    for mode in [RepairMode::PlanOnly, RepairMode::Apply] {
        let err = commands::check::run_with_repair(
            &config,
            pass(&config),
            false,
            mode,
            None,
            &CancelToken::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("aborting repair") && err.contains("newer vykar"),
            "{mode:?}: repair must refuse and name the cause, got: {err}"
        );
    }
}

/// `check --repair --apply` against an incompatible envelope must leave every
/// repo object byte-for-byte untouched. This is the data-loss guard: without
/// the classification the snapshot blob is deleted from storage.
#[test]
fn check_repair_apply_writes_nothing_for_incompatible_envelope() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, repo_dir) = repo_with_future_envelope_snapshot(tmp.path());

    let before = collect_repo_files(&repo_dir);
    assert!(
        before.iter().any(|p| p.starts_with("snapshots/")),
        "fixture must leave a snapshot blob on disk"
    );

    let apply_err = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(apply_err.contains("aborting repair"), "got: {apply_err}");

    let after = collect_repo_files(&repo_dir);
    assert_eq!(
        before, after,
        "repair must not delete a snapshot written by a newer vykar"
    );
}

/// The listing path reports the snapshot as hidden rather than returning a
/// silently truncated list — the user-visible half of issue #175.
#[test]
fn listing_reports_incompatible_envelope_as_hidden() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, _repo_dir) = repo_with_future_envelope_snapshot(tmp.path());

    let listing = commands::list::list_snapshots_with_stats(&config, pass(&config)).unwrap();
    assert!(
        listing.snapshots.is_empty(),
        "the unreadable snapshot must not be listed"
    );
    assert_eq!(
        listing.hidden.len(),
        1,
        "…but it must be reported as hidden, not silently dropped"
    );
    let summary = crate::repo::snapshot_cache::describe_skipped(&listing.hidden).unwrap();
    assert!(summary.contains("upgrade vykar"), "got: {summary}");
}

/// Collect every file under `root` as repo-relative paths, excluding the
/// `locks/` directory (written by no command: a repair attempt registers an
/// exclusive session, whose `sessions/x-*` marker it removes again). Sorted
/// for stable comparison.
fn collect_repo_files(root: &std::path::Path) -> Vec<String> {
    fn walk(dir: &std::path::Path, base: &std::path::Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            // Normalise to `/` so assertions on repo keys hold on Windows too.
            let rel = p
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if rel == "locks" {
                continue;
            }
            if p.is_dir() {
                walk(&p, base, out);
            } else {
                out.push(rel);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

/// `check --repair --apply` against a too-new snapshot must abort *before* the
/// delete probe or any mutation — leaving every repo object byte-for-byte
/// untouched (no probe write, no snapshot/pack delete, no index rewrite).
#[test]
fn check_repair_apply_writes_nothing_for_unsupported_version() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"no-write-on-refuse").unwrap();

    let config = init_repo(&repo_dir);
    backup_single_source(&config, &source_dir, "src-a", "snap-future");
    bump_snapshot_version_on_disk(&repo_dir, "snap-future", 999);

    let before = collect_repo_files(&repo_dir);

    let apply_err = commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(apply_err.contains("aborting repair"), "got: {apply_err}");

    let after = collect_repo_files(&repo_dir);
    assert_eq!(
        before, after,
        "repair refusal must not write a probe object, delete snapshots/packs, \
         or rewrite the index"
    );
}

/// A small non-UTF8-named file backed up through the pipeline's small-file
/// read at N = 1 (`threads = 1`) round-trips byte-identically on restore.
/// Self-skips on filesystems that reject non-UTF8 names (macOS APFS/HFS+);
/// runs on Linux/CI.
#[cfg(unix)]
#[test]
fn small_file_non_utf8_name_round_trips_at_one_thread() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let raw_name = b"small-\x80.txt";
    if std::fs::write(source_dir.join(OsStr::from_bytes(raw_name)), b"x").is_err() {
        return; // filesystem rejects non-UTF8 names — skip.
    }

    let mut config = init_repo(&repo_dir);
    // The pipeline's small-file read at N = 1.
    config.limits.threads = 1;
    backup_single_source(&config, &source_dir, "src-a", "snap-small");

    let dest = tmp.path().join("restored");
    std::fs::create_dir_all(&dest).unwrap();
    commands::restore::run(
        &config,
        pass(&config),
        &RestoreRequest {
            snapshot: "snap-small",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    fn contains_name(dir: &std::path::Path, raw: &[u8]) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                if contains_name(&p, raw) {
                    return true;
                }
            } else if p.file_name().map(|n| n.as_bytes() == raw).unwrap_or(false) {
                return true;
            }
        }
        false
    }
    assert!(
        contains_name(&dest, raw_name),
        "small non-UTF8 file must restore with a byte-identical name"
    );
}

/// Non-empty non-UTF8-named files backed up through the **parallel pipeline**
/// (both a whole-file `File` entry and a segmented `FileSegment` entry) are
/// read from their real OS path, not the lossy display string (issue #210).
/// Self-skips on filesystems that reject non-UTF8 names.
#[cfg(unix)]
#[test]
#[ignore = "slow: runs in CI"]
fn non_utf8_names_round_trip_via_pipeline() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let small_name = b"small-\x80.txt";
    let small_data = b"non-utf8 pipeline contents".repeat(100);
    if std::fs::write(source_dir.join(OsStr::from_bytes(small_name)), &small_data).is_err() {
        return; // filesystem rejects non-UTF8 names — skip.
    }
    // One byte over the fixed 64 MiB segment size → two segments. Sparse, so
    // cheap to create; the tail marker checks the second segment's bytes.
    let big_name = b"big-\xff.bin";
    let big_len = 64 * 1024 * 1024 + 1;
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::File::create(source_dir.join(OsStr::from_bytes(big_name))).unwrap();
        f.set_len(big_len).unwrap();
        f.seek(SeekFrom::End(-1)).unwrap();
        f.write_all(b"Z").unwrap();
    }

    let mut config = init_repo(&repo_dir);
    config.limits.threads = 2;
    let stats = backup_single_source(&config, &source_dir, "src-a", "snap-pipe");
    assert_eq!(stats.errors, 0, "no file may be skipped");

    let dest = tmp.path().join("restored");
    std::fs::create_dir_all(&dest).unwrap();
    commands::restore::run(
        &config,
        pass(&config),
        &RestoreRequest {
            snapshot: "snap-pipe",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    fn find_raw(dir: &std::path::Path, raw: &[u8]) -> Option<std::path::PathBuf> {
        for e in std::fs::read_dir(dir).ok()?.flatten() {
            let p = e.path();
            if p.is_dir() {
                if let Some(found) = find_raw(&p, raw) {
                    return Some(found);
                }
            } else if p.file_name().is_some_and(|n| n.as_bytes() == raw) {
                return Some(p);
            }
        }
        None
    }

    let small = find_raw(&dest, small_name).expect("small non-UTF8 file restored");
    assert_eq!(std::fs::read(small).unwrap(), small_data);

    let big = find_raw(&dest, big_name).expect("segmented non-UTF8 file restored");
    let restored = std::fs::read(big).unwrap();
    assert_eq!(restored.len() as u64, big_len);
    assert_eq!(restored.last(), Some(&b'Z'));
    assert!(restored[..restored.len() - 1].iter().all(|&b| b == 0));
}

/// Recursively walk `root` looking for a file whose name matches `name`.
fn walk_find_file(root: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    for entry in std::fs::read_dir(root).ok()? {
        let entry = entry.ok()?;
        let p = entry.path();
        if p.is_dir() {
            if let Some(found) = walk_find_file(&p, name) {
                return Some(found);
            }
        } else if p.file_name().and_then(|s| s.to_str()) == Some(name) {
            return Some(p);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Cancellation
//
// The progress callback is the lever here: it is `FnMut`, so a test closure can
// cancel the token on a chosen event and drive a precise cancellation
// point through the real code path with no mock backend.
//
// Scope note, so a later reader does not over-read these tests: cancellation is
// designed to surface as `Err(VykarError::Interrupted)` from *every* exit, so
// the individual re-raise guards inside `scan.rs` (which stop a cancellation
// being reclassified as an `UnreadableSnapshot` issue) are defence in depth and
// are not independently observable through the public API — a run that reaches
// them still returns `Interrupted` via the next loop-head or the scan's final
// guard. What these tests do pin is the outer contract: a cancelled check is an
// error, never a short `Ok`, and never a corruption report.
// ---------------------------------------------------------------------------

/// Repo with one source and `snapshots` snapshots, plus a scratch cache dir.
fn repo_for_cancel_tests(
    tmp: &std::path::Path,
    snapshots: usize,
) -> (crate::config::VykarConfig, std::path::PathBuf) {
    let repo_dir = tmp.join("repo");
    let source_dir = tmp.join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let config = init_repo(&repo_dir);
    for i in 0..snapshots {
        std::fs::write(source_dir.join(format!("file{i}.txt")), format!("data-{i}")).unwrap();
        backup_single_source(&config, &source_dir, "src-a", &format!("snap-{i}"));
    }
    (config, repo_dir)
}

/// Files the check-state writer would have created under an explicit cache dir.
fn check_state_files(cache_dir: &std::path::Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(cache_dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| n.starts_with("check3."))
        .collect()
}

fn assert_interrupted<T: std::fmt::Debug>(result: Result<T>) {
    match result {
        Err(VykarError::Interrupted) => {}
        Err(e) => panic!("expected Interrupted, got error: {e}"),
        Ok(v) => panic!("expected Interrupted, got Ok({v:?})"),
    }
}

/// Cancelling on the first `SnapshotStarted` aborts the scan mid-Phase-1.
#[test]
fn check_cancelled_mid_scan_returns_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, _repo_dir) = repo_for_cancel_tests(tmp.path(), 2);

    let flag = CancelToken::new();
    let mut cb = |evt: commands::check::CheckProgressEvent| {
        if matches!(
            evt,
            commands::check::CheckProgressEvent::SnapshotStarted { .. }
        ) {
            flag.cancel();
        }
    };

    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
        Some(&crate::repo::control::FnMutSink::new(&mut cb)),
        &flag,
    );
    assert_interrupted(result);
}

/// The awkward case: the flag is raised by a callback fired *after* the last
/// loop-level poll. With `verify_data = false` nothing downstream of
/// `PacksExistenceProgress` polls again, so only the guard at the end of
/// `integrity_scan` can catch this.
#[test]
fn check_cancelled_on_late_callback_returns_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, _repo_dir) = repo_for_cancel_tests(tmp.path(), 1);

    let flag = CancelToken::new();
    let mut cb = |evt: commands::check::CheckProgressEvent| {
        if matches!(
            evt,
            commands::check::CheckProgressEvent::PacksExistenceProgress { .. }
        ) {
            flag.cancel();
        }
    };

    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
        Some(&crate::repo::control::FnMutSink::new(&mut cb)),
        &flag, // verify_data = false: no later phase polls the flag
    );
    assert_interrupted(result);
}

/// An interrupted 100% check must not stamp "full check succeeded" — doing so
/// would suppress the next real full check for the whole `full_every` interval.
/// Paired with a control run so the assertion cannot pass vacuously.
#[test]
fn interrupted_check_does_not_record_full_check() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut config, _repo_dir) = repo_for_cancel_tests(tmp.path(), 1);

    // Control: an uninterrupted 100% run with record_state does write the file.
    let control_cache = tmp.path().join("cache-control");
    std::fs::create_dir_all(&control_cache).unwrap();
    config.cache_dir = Some(control_cache.to_string_lossy().into_owned());
    let control = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest {
            record_state: true,
            ..Default::default()
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert!(control.errors.is_empty(), "control run must be clean");
    assert_eq!(
        check_state_files(&control_cache).len(),
        1,
        "control run should have recorded a full check"
    );

    // Interrupted: same settings, fresh cache dir, cancelled mid-scan.
    let cancel_cache = tmp.path().join("cache-cancel");
    std::fs::create_dir_all(&cancel_cache).unwrap();
    config.cache_dir = Some(cancel_cache.to_string_lossy().into_owned());

    let flag = CancelToken::new();
    let mut cb = |evt: commands::check::CheckProgressEvent| {
        if matches!(
            evt,
            commands::check::CheckProgressEvent::SnapshotStarted { .. }
        ) {
            flag.cancel();
        }
    };
    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest {
            record_state: true,
            ..Default::default()
        },
        Some(&crate::repo::control::FnMutSink::new(&mut cb)),
        &flag,
    );
    assert_interrupted(result);

    assert!(
        check_state_files(&cancel_cache).is_empty(),
        "interrupted check must not record a full-check timestamp"
    );
    // Fingerprint is irrelevant with no state file: the lookup fails open.
    assert!(
        crate::commands::check::state::full_check_is_due(
            &config.repository.url,
            "any-fingerprint",
            Some(&cancel_cache),
            std::time::Duration::from_secs(60 * 60 * 24 * 60),
        ),
        "a full check must still be due after an interrupted run"
    );
}

/// On an empty repository every loop runs zero iterations, so a pre-set flag
/// must not produce a clean `Ok` that records success for work that never ran.
///
/// The second half is the part that isolates the *entry* guard: with
/// `max_percent = 0` and no `full_every`, `run_with_progress` returns before it
/// even opens the repository, so no scan-level guard can be reached.
#[test]
fn pre_cancelled_check_on_empty_repository_returns_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let mut config = init_repo(&repo_dir);
    let cache = tmp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    config.cache_dir = Some(cache.to_string_lossy().into_owned());

    let flag = CancelToken::new();
    flag.cancel();
    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest {
            record_state: true,
            ..Default::default()
        },
        None,
        &flag,
    );
    assert_interrupted(result);
    assert!(
        check_state_files(&cache).is_empty(),
        "a check that never ran must not record success"
    );

    // Pre-open early exit: without the entry guard this returns Ok(skipped).
    config.check.full_every = None;
    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest {
            max_percent: 0,
            record_state: true,
            ..Default::default()
        },
        None,
        &flag,
    );
    assert_interrupted(result);
}

/// Phase 2b re-walks every snapshot's item stream when packs are missing. A
/// cancel there must abort rather than hand back a silently truncated
/// `item_impacts` list.
#[test]
fn missing_pack_rescan_is_cancellable() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, repo_dir) = repo_for_cancel_tests(tmp.path(), 1);

    // Delete one pack so `missing_packs` is non-empty and Phase 2b runs.
    let pack_path = {
        let repo = open_local_repo(&repo_dir);
        let pack_id = repo
            .chunk_index()
            .iter()
            .next()
            .expect("repo has at least one indexed chunk")
            .1
            .pack_id;
        repo_dir.join(pack_id.storage_key())
    };
    std::fs::remove_file(&pack_path).unwrap();

    // Raised once pack existence has resolved, i.e. just before Phase 2b.
    let flag = CancelToken::new();
    let mut cb = |evt: commands::check::CheckProgressEvent| {
        if matches!(
            evt,
            commands::check::CheckProgressEvent::PacksExistenceProgress { .. }
        ) {
            flag.cancel();
        }
    };
    let result = commands::check::run_with_progress(
        &config,
        pass(&config),
        &commands::check::CheckRequest::default(),
        Some(&crate::repo::control::FnMutSink::new(&mut cb)),
        &flag,
    );
    assert_interrupted(result);
}

/// Repair is cancellable up to the mutation boundary and inert past it.
///
/// What this covers: the entry guard, in both `PlanOnly` and apply mode. What it
/// does **not** cover: the post-`plan_repair` guard, which is defence in depth
/// and not independently isolable without another injection hook.
#[test]
fn repair_aborts_before_mutating() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, repo_dir) = repo_for_cancel_tests(tmp.path(), 1);

    let flag = CancelToken::new();
    flag.cancel();
    assert_interrupted(commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::PlanOnly,
        None,
        &flag,
    ));

    // Apply mode: nothing about the repository may change.
    let snapshots_before = sorted_dir_listing(&repo_dir.join("snapshots"));
    let head_path = super::helpers::latest_head_path(&repo_dir);
    let index_before = std::fs::read(&head_path).unwrap();

    assert_interrupted(commands::check::run_with_repair(
        &config,
        pass(&config),
        false,
        RepairMode::Apply,
        None,
        &flag,
    ));

    assert_eq!(
        snapshots_before,
        sorted_dir_listing(&repo_dir.join("snapshots")),
        "snapshot list must be unchanged"
    );
    assert_eq!(
        index_before,
        std::fs::read(super::helpers::latest_head_path(&repo_dir)).unwrap(),
        "index must be byte-identical"
    );
}

fn sorted_dir_listing(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|it| {
            it.flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

/// Entries that share bytes of one downloaded pack each decode from their own
/// copy, so an in-place AEAD decrypt of one does not corrupt the next.
#[test]
fn verify_pack_full_decodes_a_repeated_entry_under_aead() {
    isolate_process_env();
    let mut repo = crate::repo::Repo::init(
        Box::new(crate::testutil::MemoryBackend::new()),
        crate::repo::EncryptionMode::Aes256Gcm,
        crate::repo::ChunkerParams::default(),
        "test-pass",
        None,
        None,
    )
    .unwrap();
    let mut ws = repo.begin_write_session(&crate::repo::WriteSessionOptions::default());
    let (id, _, _) = ws
        .store_chunk(
            &repo,
            b"repeated entry payload",
            crate::compress::Compression::Lz4,
            crate::repo::pack::PackType::Data,
        )
        .unwrap();
    crate::testutil::save_and_resume(&mut repo, &mut ws);
    let entry = repo.chunk_index().get(&id).unwrap();

    let mut issues: Vec<IntegrityIssue> = Vec::new();
    let count = verify_pack_full(
        repo.storage().as_ref(),
        repo.crypto().as_ref(),
        &entry.pack_id,
        &[(id, entry), (id, entry), (id, entry)],
        &mut issues,
    );
    assert_eq!(count, 3);
    assert!(issues.is_empty(), "{issues:?}");
}

// ---------------------------------------------------------------------------
// An item-level repair interrupted between its rewrite's PUT and the old
// blob's DELETE: two blobs under one snapshot name
// ---------------------------------------------------------------------------

/// Fails the DELETE of `key` with `err()` (a lost exclusion: the repair
/// stops there with nothing more written and both blobs stored, as after a
/// crash between the rewrite's PUT and the DELETE).
struct LoseExclusionAtDelete {
    inner: Arc<dyn StorageBackend>,
    key: String,
    err: fn() -> VykarError,
}

impl LoseExclusionAtDelete {
    fn on(repo_dir: &std::path::Path, key: String, err: fn() -> VykarError) -> Self {
        Self {
            inner: Arc::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap()),
            key,
            err,
        }
    }
}

impl vykar_storage::InnerBackend for LoseExclusionAtDelete {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &*self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for LoseExclusionAtDelete;
    except [delete, batch_delete];

    fn delete(&self, key: &str) -> Result<()> {
        if key == self.key {
            return Err((self.err)());
        }
        self.inner.delete(key)
    }

    fn batch_delete(&self) -> Option<&dyn vykar_storage::BatchDelete> {
        None
    }
}

/// A repository left by an item-level repair of `snap-drop` that was
/// interrupted at the old blob's DELETE, beside an undamaged `snap-keep`.
struct InterruptedRewrite {
    tmp: tempfile::TempDir,
    config: crate::config::VykarConfig,
    repo_dir: std::path::PathBuf,
    source_dir: std::path::PathBuf,
    keep_dir: std::path::PathBuf,
    /// The snapshot as backed up (the original, with the lost file).
    original: vykar_types::snapshot_id::SnapshotId,
    /// The rewrite the interrupted repair published.
    rewrite: vykar_types::snapshot_id::SnapshotId,
    /// Paths of the files whose data pack was lost.
    dropped: std::collections::HashSet<String>,
}

const DROP_FILES: [&str; 3] = ["alpha.bin", "beta.bin", "gamma.bin"];

fn snapshot_keys(repo_dir: &std::path::Path) -> Vec<String> {
    let mut keys = LocalBackend::new(repo_dir.to_str().unwrap())
        .unwrap()
        .list("snapshots/")
        .unwrap();
    keys.sort();
    keys
}

/// `check --repair` (applied) of `config`'s repository through `storage`.
fn repair_on(
    storage: impl StorageBackend + 'static,
    config: &crate::config::VykarConfig,
) -> Result<commands::check::RepairResult> {
    let mut repo = crate::repo::Repo::open(
        Box::new(storage),
        crate::testing::TEST_PASSPHRASE,
        config.cache_dir.as_ref().map(std::path::PathBuf::from),
        commands::check::repair_open_options(RepairMode::Apply),
    )?;
    commands::check::run_with_repair_on_repo(
        &mut repo,
        config,
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
}

/// [`repair_on`], with `armed` set once the repository is open and its
/// snapshot list refreshed (both read snapshot objects themselves).
fn repair_on_armed(
    storage: impl StorageBackend + 'static,
    config: &crate::config::VykarConfig,
    armed: &std::sync::atomic::AtomicBool,
) -> Result<commands::check::RepairResult> {
    repair_on_armed_in(storage, config, armed, RepairMode::Apply)
}

/// [`repair_on_armed`] in `mode`.
fn repair_on_armed_in(
    storage: impl StorageBackend + 'static,
    config: &crate::config::VykarConfig,
    armed: &std::sync::atomic::AtomicBool,
    mode: RepairMode,
) -> Result<commands::check::RepairResult> {
    let mut repo = crate::repo::Repo::open(
        Box::new(storage),
        crate::testing::TEST_PASSPHRASE,
        config.cache_dir.as_ref().map(std::path::PathBuf::from),
        commands::check::repair_open_options(mode),
    )?;
    repo.refresh_snapshot_list()?;
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    commands::check::run_with_repair_on_repo(
        &mut repo,
        config,
        false,
        mode,
        None,
        &CancelToken::new(),
    )
}

/// Fails, once `armed` is set, every range read of `keys` with the
/// `Other` error REST, S3 and SFTP return after their retries.
struct FailRanges {
    inner: LocalBackend,
    keys: std::collections::HashSet<String>,
    armed: Arc<std::sync::atomic::AtomicBool>,
}

impl FailRanges {
    fn check(&self, key: &str) -> Result<()> {
        if self.armed.load(std::sync::atomic::Ordering::SeqCst) && self.keys.contains(key) {
            return Err(VykarError::Other(format!("injected range failure: {key}")));
        }
        Ok(())
    }
}

impl vykar_storage::InnerBackend for FailRanges {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for FailRanges;
    except [get_range, get_range_into, open_range];

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        self.check(key)?;
        self.inner.get_range(key, offset, length)
    }

    fn get_range_into(&self, key: &str, offset: u64, length: u64, buf: &mut Vec<u8>) -> Result<bool> {
        self.check(key)?;
        self.inner.get_range_into(key, offset, length, buf)
    }

    fn open_range<'a>(
        &self,
        key: &str,
        offset: u64,
        length: u64,
        buf: &'a mut Vec<u8>,
    ) -> Result<Option<Box<dyn vykar_storage::RangeReader + 'a>>> {
        vykar_storage::buffered_range(self, key, offset, length, buf)
    }
}

fn interrupted_item_repair() -> InterruptedRewrite {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let keep_dir = tmp.path().join("keep");
    for d in [&repo_dir, &source_dir, &keep_dir] {
        std::fs::create_dir_all(d).unwrap();
    }
    for (i, name) in DROP_FILES.iter().enumerate() {
        let payload: Vec<u8> = (0..2048u32)
            .map(|x| (x as u8).wrapping_add(i as u8))
            .collect();
        std::fs::write(source_dir.join(name), payload).unwrap();
    }
    std::fs::write(keep_dir.join("keep.txt"), b"kept, never damaged").unwrap();

    let config = init_repo_small_packs(&repo_dir);
    backup_single_source(&config, &source_dir, "src-drop", "snap-drop");
    let (deleted_pack, affected) = pick_data_only_pack(&repo_dir);
    assert!(!affected.is_empty() && affected.len() < DROP_FILES.len());
    let original = affected[0].3;
    let dropped = affected.iter().map(|(_, p, _, _)| p.clone()).collect();
    std::fs::remove_file(repo_dir.join(deleted_pack.storage_key())).unwrap();
    // After the damage, so the lost pack is none of its.
    backup_single_source(&config, &keep_dir, "src-keep", "snap-keep");
    let before = snapshot_keys(&repo_dir);

    // The repair, its exclusion lost at the old blob's DELETE.
    let storage = LoseExclusionAtDelete::on(&repo_dir, original.storage_key(), || {
        VykarError::MarkerLostDuringCommit
    });
    let err = repair_on(storage, &config).unwrap_err();
    assert!(matches!(err, VykarError::MarkerLostDuringCommit), "{err}");

    let after = snapshot_keys(&repo_dir);
    let added: Vec<&String> = after.iter().filter(|k| !before.contains(k)).collect();
    assert_eq!(added.len(), 1, "the rewrite was published: {after:?}");
    assert!(
        after.contains(&original.storage_key()),
        "the original stays"
    );
    let rewrite = vykar_types::snapshot_id::SnapshotId::from_hex(
        added[0].strip_prefix("snapshots/").unwrap(),
    )
    .unwrap();
    let repo = open_local_repo(&repo_dir);
    let named: Vec<_> = repo
        .manifest()
        .snapshots
        .iter()
        .filter(|e| e.name == "snap-drop")
        .map(|e| e.id)
        .collect();
    assert_eq!(named.len(), 2, "two blobs carry the name: {named:?}");

    InterruptedRewrite {
        tmp,
        config,
        repo_dir,
        source_dir,
        keep_dir,
        original,
        rewrite,
        dropped,
    }
}

impl InterruptedRewrite {
    /// Store the rewrite's blob again under `to` (an ID chosen to sort before
    /// or after the original's), deleting it under its own ID: the same
    /// snapshot, listed on the other side of the original.
    fn rekey_rewrite(&mut self, to: vykar_types::snapshot_id::SnapshotId) {
        self.rekey_rewrite_with(to, |_| {});
    }

    /// [`Self::rekey_rewrite`], with `change` applied to its metadata.
    fn rekey_rewrite_with(
        &mut self,
        to: vykar_types::snapshot_id::SnapshotId,
        change: impl FnOnce(&mut crate::snapshot::SnapshotMeta),
    ) {
        self.store_meta(self.rewrite, to, change);
        open_local_repo(&self.repo_dir)
            .storage()
            .delete(&self.rewrite.storage_key())
            .unwrap();
        self.rewrite = to;
    }

    /// The metadata of the object `from`.
    fn meta_of(&self, from: vykar_types::snapshot_id::SnapshotId) -> crate::snapshot::SnapshotMeta {
        let repo = open_local_repo(&self.repo_dir);
        let blob = repo.storage().get(&from.storage_key()).unwrap().unwrap();
        crate::commands::list::decode_snapshot_meta(&from, &blob, repo.crypto().as_ref()).unwrap()
    }

    /// Store the metadata of the object `from`, with `change` applied, as
    /// the object `to` (`from` itself to change it in place).
    fn store_meta(
        &self,
        from: vykar_types::snapshot_id::SnapshotId,
        to: vykar_types::snapshot_id::SnapshotId,
        change: impl FnOnce(&mut crate::snapshot::SnapshotMeta),
    ) {
        use crate::repo::format::{ObjectType, pack_object_with_context};
        let mut meta = self.meta_of(from);
        change(&mut meta);
        let repo = open_local_repo(&self.repo_dir);
        let packed = pack_object_with_context(
            ObjectType::SnapshotMeta,
            to.as_bytes(),
            &rmp_serde::to_vec(&meta).unwrap(),
            repo.crypto().as_ref(),
        )
        .unwrap();
        repo.storage().put(&to.storage_key(), &packed).unwrap();
    }

    /// `check --repair` in `mode`.
    fn repair(&self, mode: RepairMode) -> Result<commands::check::RepairResult> {
        commands::check::run_with_repair(
            &self.config,
            pass(&self.config),
            false,
            mode,
            None,
            &CancelToken::new(),
        )
    }

    /// Every file of the repository but the session markers.
    fn files(&self) -> Vec<String> {
        collect_repo_files(&self.repo_dir)
            .into_iter()
            .filter(|f| !f.starts_with("sessions/"))
            .collect()
    }

    /// One blob per snapshot, the original of `snap-drop` gone; a check finds
    /// nothing, and both snapshots restore as backed up, `snap-drop` without
    /// the dropped files.
    fn assert_converged(&self) {
        let keys = snapshot_keys(&self.repo_dir);
        assert_eq!(keys.len(), 2, "one blob per snapshot: {keys:?}");
        assert!(
            !keys.contains(&self.original.storage_key()),
            "the original is gone: {keys:?}"
        );
        let repo = open_local_repo(&self.repo_dir);
        let names: Vec<&str> = repo
            .manifest()
            .snapshots
            .iter()
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}");
        assert!(
            names.contains(&"snap-drop") && names.contains(&"snap-keep"),
            "{names:?}"
        );
        drop(repo);

        let check = commands::check::run(
            &self.config,
            pass(&self.config),
            &commands::check::CheckRequest {
                verify_data: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(check.errors.is_empty(), "{:?}", check.errors);

        for (name, dir, files) in [
            ("snap-drop", &self.source_dir, DROP_FILES.as_slice()),
            ("snap-keep", &self.keep_dir, ["keep.txt"].as_slice()),
        ] {
            let dest = self.tmp.path().join(format!("restored-{name}"));
            std::fs::create_dir_all(&dest).unwrap();
            commands::restore::run(
                &self.config,
                pass(&self.config),
                &RestoreRequest {
                    snapshot: name,
                    dest: dest.to_str().unwrap(),
                    selection: RestoreSelection::All,
                    options: RestoreOptions::default(),
                },
                None,
                &CancelToken::new(),
            )
            .unwrap_or_else(|e| panic!("restore {name}: {e}"));
            for file in files {
                let restored = walk_find_file(&dest, file);
                if self.dropped.iter().any(|p| p.ends_with(file)) {
                    assert!(restored.is_none(), "{name}: {file} was dropped");
                } else {
                    let restored =
                        restored.unwrap_or_else(|| panic!("{name}: {file} missing after restore"));
                    assert_eq!(
                        std::fs::read(&restored).unwrap(),
                        std::fs::read(dir.join(file)).unwrap(),
                        "{name}: {file}"
                    );
                }
            }
        }
    }
}

/// A rerun of the repair on the two blobs converges, whichever of them the
/// listing puts first: the rewrite listed before the original, and after.
#[test]
fn a_repair_interrupted_at_the_old_blobs_delete_converges_on_rerun() {
    for rewrite_first in [true, false] {
        let mut fx = interrupted_item_repair();
        let mut id = [0u8; 32];
        if rewrite_first {
            id[31] = 1;
        } else {
            id = [0xff; 32];
            id[31] = 0xfe;
        }
        fx.rekey_rewrite(vykar_types::snapshot_id::SnapshotId::from_bytes(id));
        let order: Vec<_> = open_local_repo(&fx.repo_dir)
            .manifest()
            .snapshots
            .iter()
            .map(|e| e.id)
            .filter(|id| *id == fx.rewrite || *id == fx.original)
            .collect();
        let want = if rewrite_first {
            [fx.rewrite, fx.original]
        } else {
            [fx.original, fx.rewrite]
        };
        assert_eq!(
            order, want,
            "rewrite_first={rewrite_first}: the listing order"
        );

        // The dry run plans the rewrite's removal and changes nothing.
        let keys = snapshot_keys(&fx.repo_dir);
        let shown = commands::check::run_with_repair(
            &fx.config,
            pass(&fx.config),
            false,
            RepairMode::PlanOnly,
            None,
            &CancelToken::new(),
        )
        .unwrap_or_else(|e| panic!("rewrite_first={rewrite_first}: dry run: {e}"));
        let removes_rewrite = |actions: &[RepairAction]| {
            actions.iter().any(|a| {
                matches!(
                    a,
                    RepairAction::RemoveInterruptedRewrite { snapshot_name, snapshot_id, kept_id }
                        if snapshot_name == "snap-drop"
                            && *snapshot_id == fx.rewrite
                            && *kept_id == fx.original
                )
            })
        };
        assert!(
            removes_rewrite(&shown.plan.actions),
            "rewrite_first={rewrite_first}: {:?}",
            shown.plan.actions
        );
        assert!(
            shown.plan.actions.iter().any(|a| matches!(
                a,
                RepairAction::DropItemsFromSnapshot { snapshot_id, .. } if *snapshot_id == fx.original
            )),
            "rewrite_first={rewrite_first}: the original is rewritten again: {:?}",
            shown.plan.actions
        );
        assert_eq!(
            snapshot_keys(&fx.repo_dir),
            keys,
            "the dry run changed nothing"
        );

        let rerun = commands::check::run_with_repair(
            &fx.config,
            pass(&fx.config),
            false,
            RepairMode::Apply,
            None,
            &CancelToken::new(),
        )
        .unwrap_or_else(|e| panic!("rewrite_first={rewrite_first}: rerun: {e}"));
        assert!(
            rerun.repair_errors.is_empty(),
            "rewrite_first={rewrite_first}: {:?}",
            rerun.repair_errors
        );
        assert!(
            removes_rewrite(&rerun.applied),
            "rewrite_first={rewrite_first}: {:?}",
            rerun.applied
        );
        fx.assert_converged();

        // And it stays converged: a further repair finds nothing to do.
        let again = commands::check::run_with_repair(
            &fx.config,
            pass(&fx.config),
            false,
            RepairMode::PlanOnly,
            None,
            &CancelToken::new(),
        )
        .unwrap();
        assert!(
            again
                .plan
                .actions
                .iter()
                .all(|a| matches!(a, RepairAction::RemoveUnreferencedEntries)),
            "rewrite_first={rewrite_first}: {:?}",
            again.plan.actions
        );
    }
}

/// Two objects of one name that are not a snapshot and its rewrite (here
/// the second differs in a field a rewrite copies) refuse the repair, dry
/// run included, before anything is written: repair cannot tell which to
/// keep.
#[test]
fn a_repair_refuses_two_objects_of_one_name_it_did_not_leave() {
    let mut fx = interrupted_item_repair();
    let mut id = [0xff; 32];
    id[31] = 0xfe;
    fx.rekey_rewrite_with(
        vykar_types::snapshot_id::SnapshotId::from_bytes(id),
        |meta| {
            meta.comment = "another snapshot".into();
        },
    );
    let keys = snapshot_keys(&fx.repo_dir);
    for mode in [RepairMode::PlanOnly, RepairMode::Apply] {
        let err = commands::check::run_with_repair(
            &fx.config,
            pass(&fx.config),
            false,
            mode,
            None,
            &CancelToken::new(),
        )
        .unwrap_err()
        .to_string();
        assert_refused(&fx, &err, "{mode:?}");
        assert_eq!(snapshot_keys(&fx.repo_dir), keys, "{mode:?}");
    }
}

/// A failed GET of one object of a duplicated name (a backend's error, not
/// an I/O one) refuses the repair, dry run included: the object is not
/// removed, nor planned for removal, as unreadable.
#[test]
fn a_failed_get_of_a_duplicate_refuses() {
    let fx = interrupted_item_repair();
    let keys = snapshot_keys(&fx.repo_dir);
    for mode in [RepairMode::PlanOnly, RepairMode::Apply] {
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let key = fx.original.storage_key();
        let flag = Arc::clone(&armed);
        let storage = super::helpers::FailGet::new(
            Arc::new(LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap()),
            move |k| flag.load(std::sync::atomic::Ordering::SeqCst) && k == key,
            usize::MAX,
        );
        match repair_on_armed_in(storage, &fx.config, &armed, mode) {
            Ok(shown) => panic!("{mode:?}: planned {:?}", shown.plan.actions),
            Err(e) => {
                let err = e.to_string();
                assert!(
                    err.contains("aborting repair: reading snapshot object")
                        && err.contains("injected GET failure"),
                    "{mode:?}: {err}"
                );
            }
        }
        assert_eq!(snapshot_keys(&fx.repo_dir), keys, "{mode:?}");
    }
}

/// A failed range read of a tree chunk only the original's listing uses
/// refuses the repair: the original is not removed as unreadable.
#[test]
fn a_failed_listing_read_of_a_duplicate_refuses() {
    let fx = interrupted_item_repair();
    let keys = snapshot_keys(&fx.repo_dir);
    let repo = open_local_repo(&fx.repo_dir);
    let packs = |id: vykar_types::snapshot_id::SnapshotId| -> std::collections::HashSet<String> {
        fx.meta_of(id)
            .item_ptrs
            .iter()
            .map(|c| repo.chunk_index().get(c).unwrap().pack_id.storage_key())
            .collect()
    };
    let rewrite = packs(fx.rewrite);
    let only_original: std::collections::HashSet<String> = packs(fx.original)
        .into_iter()
        .filter(|p| !rewrite.contains(p))
        .collect();
    assert!(
        !only_original.is_empty(),
        "the original has a tree pack of its own"
    );
    drop(repo);

    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let storage = FailRanges {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
        keys: only_original,
        armed: Arc::clone(&armed),
    };
    let err = repair_on_armed(storage, &fx.config, &armed)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("aborting repair") && err.contains("injected range failure"),
        "{err}"
    );
    assert_eq!(snapshot_keys(&fx.repo_dir), keys);
}

/// The refusal names both objects, the one a delete by name removes (the
/// original: listed first, by time, then ID) and says nothing was changed.
fn assert_refused(fx: &InterruptedRewrite, err: &str, at: &str) {
    assert!(
        err.contains("2 snapshot objects carry the name 'snap-drop'")
            && err.contains(&fx.original.to_hex())
            && err.contains(&fx.rewrite.to_hex())
            && err.contains("nothing was changed")
            && err.contains(&format!(
                "`vykar snapshot delete snap-drop` removes the first one listed (by time, then \
                 ID), {}",
                fx.original.to_hex()
            )),
        "{at}: {err}"
    );
}

/// An ID listed after any random one of the same time.
fn id_after() -> vykar_types::snapshot_id::SnapshotId {
    let mut id = [0xff; 32];
    id[31] = 0xfe;
    vykar_types::snapshot_id::SnapshotId::from_bytes(id)
}

/// An ID listed before any random one of the same time.
fn id_before() -> vykar_types::snapshot_id::SnapshotId {
    let mut id = [0; 32];
    id[31] = 1;
    vykar_types::snapshot_id::SnapshotId::from_bytes(id)
}

/// Same metadata and stats as the original, but items that are not the
/// original's with some left out (here those of another snapshot): repair
/// refuses, dry run included, and writes nothing.
#[test]
fn a_repair_refuses_two_objects_of_one_name_whose_items_are_not_a_rewrite() {
    let mut fx = interrupted_item_repair();
    let keep_id = open_local_repo(&fx.repo_dir)
        .manifest()
        .find_snapshot("snap-keep")
        .unwrap()
        .id;
    let keep = fx.meta_of(keep_id);
    fx.rekey_rewrite_with(id_after(), |meta| {
        meta.item_ptrs = keep.item_ptrs.clone();
        meta.ext = keep.ext.clone();
        meta.format_version = keep.format_version;
        meta.stats.nfiles = keep.stats.nfiles;
        meta.stats.original_size = keep.stats.original_size;
    });
    let files = fx.files();
    for mode in [RepairMode::PlanOnly, RepairMode::Apply] {
        let err = fx.repair(mode).unwrap_err().to_string();
        assert!(
            err.contains("they are not a snapshot and its rewrites by an interrupted repair"),
            "{mode:?}: {err}"
        );
        assert_refused(&fx, &err, &format!("{mode:?}"));
        assert_eq!(fx.files(), files, "{mode:?}");
    }
}

/// The plan a dry run shows, checked by `expect`, then applied: the applied
/// run plans the same and the repository converges.
fn dry_run_then_apply(fx: &InterruptedRewrite, expect: impl Fn(&commands::check::RepairPlan)) {
    let files = fx.files();
    let shown = fx.repair(RepairMode::PlanOnly).unwrap();
    expect(&shown.plan);
    assert_eq!(fx.files(), files, "the dry run changed nothing");
    let applied = fx.repair(RepairMode::Apply).unwrap();
    assert_eq!(
        format!("{:?}", applied.plan.actions),
        format!("{:?}", shown.plan.actions),
        "the dry run shows the plan the repair applies"
    );
    assert_eq!(applied.plan.has_data_loss, shown.plan.has_data_loss);
    assert!(
        applied.repair_errors.is_empty(),
        "{:?}",
        applied.repair_errors
    );
    fx.assert_converged();
}

fn removes_rewrite(
    plan: &commands::check::RepairPlan,
    id: vykar_types::snapshot_id::SnapshotId,
    kept: vykar_types::snapshot_id::SnapshotId,
) -> bool {
    plan.actions.iter().any(|a| {
        matches!(
            a,
            RepairAction::RemoveInterruptedRewrite { snapshot_name, snapshot_id, kept_id }
                if snapshot_name == "snap-drop" && *snapshot_id == id && *kept_id == kept
        )
    })
}

fn removes_unreadable(
    plan: &commands::check::RepairPlan,
    id: vykar_types::snapshot_id::SnapshotId,
    kept: vykar_types::snapshot_id::SnapshotId,
) -> bool {
    plan.actions.iter().any(|a| {
        matches!(
            a,
            RepairAction::RemoveUnreadableDuplicate { snapshot_name, snapshot_id, kept_id, .. }
                if snapshot_name == "snap-drop" && *snapshot_id == id && *kept_id == kept
        )
    })
}

fn rewrites(plan: &commands::check::RepairPlan, id: vykar_types::snapshot_id::SnapshotId) -> bool {
    plan.actions.iter().any(|a| {
        matches!(
            a,
            RepairAction::DropItemsFromSnapshot { snapshot_id, .. } if *snapshot_id == id
        )
    })
}

/// Three objects of one name (a rerun before this fix, interrupted again,
/// leaves the original and two rewrites): both rewrites are removed and the
/// original is rewritten again.
#[test]
fn a_repair_removes_both_rewrites_of_three_objects_of_one_name() {
    let fx = interrupted_item_repair();
    let second = id_before();
    fx.store_meta(fx.rewrite, second, |_| {});
    assert_eq!(snapshot_keys(&fx.repo_dir).len(), 4);
    dry_run_then_apply(&fx, |plan| {
        assert!(
            removes_rewrite(plan, fx.rewrite, fx.original),
            "{:?}",
            plan.actions
        );
        assert!(
            removes_rewrite(plan, second, fx.original),
            "{:?}",
            plan.actions
        );
        assert!(rewrites(plan, fx.original), "{:?}", plan.actions);
    });
}

/// A listing chunk no index entry or pack describes.
fn lost_listing(meta: &mut crate::snapshot::SnapshotMeta) {
    meta.item_ptrs = vec![ChunkId::from_bytes([0xab; 32])];
}

/// One of two objects of one name whose listing cannot be read (a chunk
/// missing from the index and from every pack) is removed by ID as data
/// loss, as a lone snapshot would be, and the other is kept: the rewrite,
/// and the original (left so by a rerun before this fix, which swept the
/// original's listing out of the index).
#[test]
fn a_repair_removes_the_unreadable_one_of_two_objects_of_one_name() {
    // The rewrite unreadable: the original is kept and rewritten again.
    let mut fx = interrupted_item_repair();
    fx.rekey_rewrite_with(id_before(), lost_listing);
    dry_run_then_apply(&fx, |plan| {
        assert!(plan.has_data_loss);
        assert!(
            removes_unreadable(plan, fx.rewrite, fx.original),
            "{:?}",
            plan.actions
        );
        assert!(rewrites(plan, fx.original), "{:?}", plan.actions);
    });

    // The original unreadable: the rewrite is kept.
    let fx = interrupted_item_repair();
    fx.store_meta(fx.original, fx.original, lost_listing);
    dry_run_then_apply(&fx, |plan| {
        assert!(plan.has_data_loss);
        assert!(
            removes_unreadable(plan, fx.original, fx.rewrite),
            "{:?}",
            plan.actions
        );
        assert!(!rewrites(plan, fx.rewrite), "{:?}", plan.actions);
    });
}

/// The original's listing chunks dropped out of the index but are still in
/// their packs: the pair is judged after the re-index recovers them, so the
/// rewrite is removed and the original rewritten, not the original removed
/// as unreadable.
#[test]
fn a_repair_judges_two_objects_of_one_name_after_the_reindex() {
    let fx = interrupted_item_repair();
    let original_ptrs = fx.meta_of(fx.original).item_ptrs;
    let rewrite_ptrs = fx.meta_of(fx.rewrite).item_ptrs;
    let mut repo = open_local_repo(&fx.repo_dir);
    commands::util::with_exclusive_session(&mut repo, |repo| {
        repo.load_latest_chunk_index()?;
        let packs: std::collections::HashSet<PackId> = original_ptrs
            .iter()
            .map(|c| repo.chunk_index().get(c).unwrap().pack_id)
            .collect();
        for c in &rewrite_ptrs {
            let pack = repo.chunk_index().get(c).unwrap().pack_id;
            assert!(
                !packs.contains(&pack),
                "the rewrite's listing stays indexed"
            );
        }
        for p in &packs {
            assert!(repo.chunk_index_mut().remove_by_pack(p) > 0);
        }
        repo.save_state()
    })
    .unwrap();
    drop(repo);
    dry_run_then_apply(&fx, |plan| {
        assert!(
            plan.actions
                .iter()
                .any(|a| matches!(a, RepairAction::ReindexChunks { .. })),
            "{:?}",
            plan.actions
        );
        assert!(
            removes_rewrite(plan, fx.rewrite, fx.original),
            "{:?}",
            plan.actions
        );
        assert!(
            !removes_unreadable(plan, fx.original, fx.rewrite),
            "{:?}",
            plan.actions
        );
        assert!(rewrites(plan, fx.original), "{:?}", plan.actions);
    });
}

/// Plain `check` reports a name two objects carry, pointing to repair, and
/// checks each object by its own ID: the rewrite, listed after the original
/// (a lookup by name finds the original), is the one whose listing is lost.
/// The repair's check result reports the name too.
#[test]
fn check_reports_two_objects_of_one_name_and_checks_each() {
    let mut fx = interrupted_item_repair();
    fx.rekey_rewrite_with(id_after(), lost_listing);
    let check = commands::check::run(
        &fx.config,
        pass(&fx.config),
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    let duplicate = |errors: &[CheckError]| {
        errors.iter().any(|e| {
            e.context == "snapshot 'snap-drop'"
                && e.message.starts_with(&format!(
                    "2 snapshot objects carry this name ({}, {})",
                    fx.original.to_hex(),
                    fx.rewrite.to_hex()
                ))
                && e.message.contains("run `vykar check --repair`")
        })
    };
    assert!(duplicate(&check.errors), "{:?}", check.errors);
    let lost = ChunkId::from_bytes([0xab; 32]).to_string();
    assert!(
        check.errors.iter().any(|e| e.message.contains(&lost)),
        "the rewrite was checked: {:?}",
        check.errors
    );

    let shown = fx.repair(RepairMode::PlanOnly).unwrap();
    assert!(
        duplicate(&shown.check_result.errors),
        "{:?}",
        shown.check_result.errors
    );
    assert_eq!(
        shown
            .check_result
            .errors
            .iter()
            .filter(|e| e.message.contains("snapshot objects carry this name"))
            .count(),
        1,
        "reported once: {:?}",
        shown.check_result.errors
    );
}

/// Refuses every DELETE under `snapshots/` (the delete probe's too) as an
/// append-only server does.
struct RefuseSnapshotDeletes {
    inner: LocalBackend,
}

impl vykar_storage::InnerBackend for RefuseSnapshotDeletes {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for RefuseSnapshotDeletes;
    except [delete, batch_delete];

    fn delete(&self, key: &str) -> Result<()> {
        if key.starts_with("snapshots/") {
            return Err(VykarError::Other("403 Forbidden: append-only".into()));
        }
        self.inner.delete(key)
    }

    fn batch_delete(&self) -> Option<&dyn vykar_storage::BatchDelete> {
        None
    }
}

/// A plan whose one delete is the removal of an interrupted rewrite (here
/// two equal rewrites, the original already deleted) has no data loss, but
/// it still runs the delete probe: on storage that refuses deletes the
/// repair refuses before anything is written.
#[test]
fn a_repair_that_only_removes_a_rewrite_refuses_on_append_only_storage() {
    let fx = interrupted_item_repair();
    fx.store_meta(fx.rewrite, id_after(), |_| {});
    LocalBackend::new(fx.repo_dir.to_str().unwrap())
        .unwrap()
        .delete(&fx.original.storage_key())
        .unwrap();
    let shown = fx.repair(RepairMode::PlanOnly).unwrap();
    assert!(!shown.plan.has_data_loss, "{:?}", shown.plan.actions);
    assert!(
        removes_rewrite(&shown.plan, id_after(), fx.rewrite),
        "the equal one with the higher ID: {:?}",
        shown.plan.actions
    );
    assert!(shown.plan.deletes_objects());

    let files = fx.files();
    let storage = RefuseSnapshotDeletes {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
    };
    let err = repair_on(storage, &fx.config).unwrap_err().to_string();
    assert!(
        err.contains("repair requires deleting immutable snapshot objects"),
        "{err}"
    );
    assert_eq!(fx.files(), files, "nothing was written");
}

/// The new action itself interrupted: the DELETE of the rewrite fails, with
/// a plain error and with the exclusion lost. Nothing is written (no
/// snapshot, no pack, no index head), and a rerun converges.
#[test]
fn a_repair_whose_delete_of_the_rewrite_fails_writes_nothing_and_a_rerun_converges() {
    type Injected = fn() -> VykarError;
    let cases: [(&str, Injected); 2] = [
        ("plain error", || {
            VykarError::Other("injected delete failure".into())
        }),
        ("marker lost", || VykarError::MarkerLostDuringCommit),
    ];
    for (what, err) in cases {
        let fx = interrupted_item_repair();
        let files = fx.files();
        let storage = LoseExclusionAtDelete::on(&fx.repo_dir, fx.rewrite.storage_key(), err);
        let e = repair_on(storage, &fx.config).unwrap_err();
        if what == "marker lost" {
            assert!(
                matches!(e, VykarError::MarkerLostDuringCommit),
                "{what}: {e}"
            );
        } else {
            let e = e.to_string();
            assert!(
                e.contains(&format!(
                    "aborting repair: failed to remove snapshot object {}",
                    fx.rewrite
                )) && e.contains("injected delete failure"),
                "{what}: {e}"
            );
        }
        assert_eq!(fx.files(), files, "{what}: nothing was written");

        let rerun = fx.repair(RepairMode::Apply).unwrap();
        assert!(
            rerun.repair_errors.is_empty(),
            "{what}: {:?}",
            rerun.repair_errors
        );
        assert!(
            removes_rewrite(&rerun.plan, fx.rewrite, fx.original),
            "{what}"
        );
        fx.assert_converged();
    }
}

/// `run_on_repo` has the entry guard of `run_with_progress`: a cancel set
/// after the open is `Interrupted`, not a clean result.
#[test]
fn run_on_repo_with_a_cancelled_token_is_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, _repo_dir) = repo_for_cancel_tests(tmp.path(), 1);
    let mut repo = crate::commands::util::open_repo(
        &config,
        pass(&config),
        crate::repo::OpenOptions::new(),
        &CancelToken::new(),
    )
    .unwrap();
    let cancel = CancelToken::new();
    cancel.cancel();
    assert_interrupted(commands::check::run_on_repo(
        &mut repo,
        &config,
        &commands::check::CheckRequest::default(),
        None,
        &cancel,
    ));
}
