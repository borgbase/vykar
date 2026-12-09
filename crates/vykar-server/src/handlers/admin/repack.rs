use axum::response::{IntoResponse, Response};
use vykar_types::hash::Hasher256;

use vykar_protocol::{
    BLOB_LEN_PREFIX_SIZE, MAX_KEEP_BLOBS_PER_OP, MAX_REPACK_OPS, MAX_REPACK_TRAILER_BYTES,
    PACK_HEADER_SIZE, PACK_MAGIC, PACK_VERSION_CURRENT, RepackOperationResult, RepackPlanRequest,
    RepackResultResponse, check_protocol_version, is_valid_pack_key, repack_op_output_size,
    validate_blob_ref,
};

use crate::error::ServerError;
use crate::state::{AppState, QuotaReservation};

/// Maximum total output bytes a single repack plan may produce. Shared with the
/// client (which chunks larger plans) via `vykar_protocol`.
const MAX_REPACK_BYTES: u64 = vykar_protocol::MAX_REPACK_OUTPUT_BYTES;

pub(super) async fn repack(
    state: AppState,
    body: axum::body::Bytes,
) -> Result<Response, ServerError> {
    let plan: RepackPlanRequest = serde_json::from_slice(&body)
        .map_err(|e| ServerError::BadRequest(format!("invalid repack plan: {e}")))?;
    let total_output = validate_repack_plan(&plan)?;

    if state.inner.config.append_only && plan.operations.iter().any(|op| op.delete_after) {
        return Err(ServerError::Forbidden(
            "append-only: repack with delete not allowed".into(),
        ));
    }

    // Reserve the whole plan's output up-front. This is intentional even for
    // net-freeing plans: the new packs exist on disk before their sources are
    // deleted, so peak usage — not the final delta — is what the quota must
    // admit. `commit_partial` moves each op's bytes from reserved to committed
    // as it lands; any remainder (early error / panic) is released on Drop.
    let mut reservation = state
        .try_reserve_quota(total_output)
        .map_err(|(used, limit)| {
            ServerError::PayloadTooLarge(format!(
                "quota exceeded: used {used}, limit {limit}, repack output {total_output}"
            ))
        })?;

    let state_clone = state.clone();

    // One plan at a time per data directory: `execute_repack`'s rollback
    // unlinks the packs its plan renamed into place, which is safe only if no
    // other plan can find such a pack in the meantime and return it to its
    // client (byte-identical ops name the same content-addressed pack). The
    // cost is that a second repack waits for the first. That is bounded by
    // the client's repack response timeout (60 min,
    // `HTTP_REPACK_RECV_RESPONSE_TIMEOUT`); a repack that times out while
    // queued still runs here later and, since current clients delete sources
    // themselves, leaves only orphan new packs, as any timed-out repack does.
    // A queued repack also holds one of the admin router's two concurrency
    // slots while it waits.
    let results = tokio::task::spawn_blocking(move || {
        let _repack_guard = state_clone.lock_repack();
        execute_repack(&state_clone, &plan, &mut reservation)
    })
    .await
    .map_err(|e| ServerError::Internal(e.to_string()))?
    .map_err(ServerError::Internal)?;

    Ok(axum::Json(results).into_response())
}

/// Execute a repack plan all-or-nothing with respect to destruction: phase A
/// writes and renames every new pack (rolling back renamed packs on any
/// error, so a failed plan deletes nothing), and only then does phase B
/// delete the source packs. Without this ordering, an op failing mid-plan
/// would return a bare 500 after earlier ops already deleted their sources,
/// leaving the client unable to point its index at the new packs.
///
/// Residual window: a crash (or lost success response) between phase B and
/// the client receiving the results still strands deleted sources. Current
/// clients avoid it by sending `delete_after: false` and deleting sources
/// themselves after persisting the index; the server-side delete remains for
/// older clients.
///
/// An operation's trailer is appended as the output pack's last framed blob.
fn execute_repack(
    state: &AppState,
    plan: &RepackPlanRequest,
    reservation: &mut QuotaReservation,
) -> Result<RepackResultResponse, String> {
    use std::io::{BufWriter, Read, Seek, SeekFrom, Write};

    let mut completed = Vec::new();
    // New packs renamed into place so far: (path, committed bytes).
    let mut renamed: Vec<(std::path::PathBuf, u64)> = Vec::new();
    // Every path returned as some op's new pack (renamed or already present):
    // phase B must never delete these, they carry live data.
    let mut result_packs: std::collections::HashSet<std::path::PathBuf> =
        std::collections::HashSet::new();
    // Source packs to delete in phase B (includes delete-only ops).
    let mut pending_delete: Vec<std::path::PathBuf> = Vec::new();

    // Output packs are named with the algorithm the client declared, so the
    // `pack_id == hash(contents)` invariant holds for the repository the plan
    // came from.
    let hash = plan.hash();

    // Resolve every source path up front: fails before any I/O, and gives the
    // rollback below the complete set of paths it must never delete.
    let mut source_paths = Vec::with_capacity(plan.operations.len());
    for op in &plan.operations {
        source_paths.push(
            state
                .file_path(&op.source_pack)
                .ok_or_else(|| "invalid pack path".to_string())?,
        );
    }

    // Phase A: write, fsync, and rename every new pack. No source is touched.
    let phase_a: Result<(), String> = (|| {
        for (op, source_path) in plan.operations.iter().zip(&source_paths) {
            if op.keep_blobs.is_empty() {
                // Delete-only op: the deletion is the destructive action, so it
                // is deferred to phase B like every other source deletion.
                if op.delete_after {
                    pending_delete.push(source_path.clone());
                }
                completed.push(RepackOperationResult {
                    source_pack: op.source_pack.clone(),
                    new_pack: None,
                    new_offsets: vec![],
                    deleted: op.delete_after,
                });
                continue;
            }

            // Open source pack.
            let mut source = std::fs::File::open(source_path)
                .map_err(|e| format!("open {}: {e}", op.source_pack))?;
            let source_len = source
                .metadata()
                .map_err(|e| format!("stat {}: {e}", op.source_pack))?
                .len();

            // Create temp file for streaming write, next to the source pack.
            // `temp_path` is the RAII owner: it unlinks on drop, which is the
            // only cleanup path (every `?` below, and a panic unwinding
            // through this closure, go through it). The unified `.tmp.` prefix
            // keeps `vykar_protocol::is_temp_file` recognising repack debris.
            let source_dir = source_path
                .parent()
                .ok_or_else(|| format!("no parent dir for {}", op.source_pack))?;
            let (temp_file, temp_path) = crate::cleanup::create_temp_in(source_dir)
                .map_err(|e| format!("create temp: {e}"))?;

            // Write new pack to temp file. Collect write errors so we can
            // drop the file handle before cleanup (required on Windows).
            let mut writer = BufWriter::new(temp_file);
            let mut hasher = Hasher256::new(hash);

            let mut pack_offset: u64 =
                u64::try_from(PACK_HEADER_SIZE).expect("pack header size fits u64");
            let mut new_offsets = Vec::with_capacity(op.keep_blobs.len());
            let mut scratch = Vec::new();

            let write_result: Result<(), String> = (|| {
                // Write pack header: magic + version.
                write_and_hash(&mut writer, &mut hasher, PACK_MAGIC)
                    .map_err(|e| format!("write header: {e}"))?;
                write_and_hash(&mut writer, &mut hasher, &[PACK_VERSION_CURRENT])
                    .map_err(|e| format!("write version: {e}"))?;

                for blob_ref in &op.keep_blobs {
                    if blob_ref.length == 0 {
                        return Err("repack blob length must be > 0".to_string());
                    }
                    let end = blob_ref
                        .offset
                        .checked_add(blob_ref.length)
                        .ok_or_else(|| "repack blob range overflow".to_string())?;
                    if end > source_len {
                        return Err(format!(
                            "repack blob range out of bounds: offset={} length={} file_size={source_len}",
                            blob_ref.offset, blob_ref.length
                        ));
                    }

                    // Cross-check the on-disk 4-byte length prefix against the
                    // requested blob length. The prefix lives at offset - 4; if
                    // it doesn't match, the client's index metadata is stale.
                    let prefix_offset = blob_ref
                        .offset
                        .checked_sub(BLOB_LEN_PREFIX_SIZE)
                        .ok_or_else(|| {
                            format!(
                                "repack blob at offset {} has no room for length prefix",
                                blob_ref.offset
                            )
                        })?;
                    let mut prefix_buf = [0u8; 4];
                    source
                        .seek(SeekFrom::Start(prefix_offset))
                        .map_err(|e| format!("seek prefix: {e}"))?;
                    source
                        .read_exact(&mut prefix_buf)
                        .map_err(|e| format!("read prefix: {e}"))?;
                    let on_disk_len = u32::from_le_bytes(prefix_buf);
                    if u64::from(on_disk_len) != blob_ref.length {
                        return Err(format!(
                            "repack blob at offset {}: on-disk length prefix ({}) \
                         does not match requested length ({})",
                            blob_ref.offset, on_disk_len, blob_ref.length
                        ));
                    }

                    // Read blob from source into reusable scratch buffer
                    // (cursor is already at blob_ref.offset after reading the prefix).
                    let blob_len_usize = usize::try_from(blob_ref.length)
                        .map_err(|_| "repack blob length does not fit usize".to_string())?;
                    scratch.resize(blob_len_usize, 0);
                    source
                        .read_exact(&mut scratch)
                        .map_err(|e| format!("read: {e}"))?;

                    // Write length prefix.
                    let blob_len = u32::try_from(blob_ref.length)
                        .map_err(|_| "repack blob length exceeds pack format max".to_string())?;
                    write_and_hash(&mut writer, &mut hasher, &blob_len.to_le_bytes())
                        .map_err(|e| format!("write len: {e}"))?;

                    // Record offset past the length prefix.
                    new_offsets.push(pack_offset + BLOB_LEN_PREFIX_SIZE);

                    // Write blob data.
                    write_and_hash(&mut writer, &mut hasher, &scratch)
                        .map_err(|e| format!("write blob: {e}"))?;

                    pack_offset += BLOB_LEN_PREFIX_SIZE + blob_ref.length;
                }

                // The client-prepared trailer is the pack's last framed blob:
                // the same `[u32 len][bytes]` framing as every blob, so
                // verify-packs' boundary scan and a later repack see an
                // ordinary blob. Validation capped it at MAX_REPACK_TRAILER_BYTES.
                if let Some(trailer) = &op.trailer {
                    let len = u32::try_from(trailer.len())
                        .map_err(|_| "repack trailer exceeds pack format max".to_string())?;
                    write_and_hash(&mut writer, &mut hasher, &len.to_le_bytes())
                        .map_err(|e| format!("write trailer len: {e}"))?;
                    write_and_hash(&mut writer, &mut hasher, trailer)
                        .map_err(|e| format!("write trailer: {e}"))?;
                    pack_offset += BLOB_LEN_PREFIX_SIZE + u64::from(len);
                }

                writer.flush().map_err(|e| format!("flush: {e}"))?;
                Ok(())
            })();

            if let Err(e) = write_result {
                drop(writer);
                return Err(e);
            }

            // Flush the BufWriter and fsync the temp file before rename so its
            // contents survive power loss. into_inner() closes the file handle
            // (required on Windows before rename); fdatasync_file() persists the bytes.
            let temp_file = writer
                .into_inner()
                .map_err(|e| format!("flush temp: {e}"))?;
            vykar_common::fs::fdatasync_file(&temp_file).map_err(|e| format!("sync temp: {e}"))?;
            drop(temp_file);

            // Finalize hash -> pack ID.
            let pack_id_hex = hasher.finalize_hex();
            let shard = &pack_id_hex[..2];
            let new_pack_key = format!("packs/{shard}/{pack_id_hex}");

            let new_pack_path = state
                .file_path(&new_pack_key)
                .ok_or_else(|| "invalid new pack path".to_string())?;

            // Content-addressed identity: if the target already exists, its
            // bytes already are exactly this op's output — whether it is the
            // op's own source (keep-everything op) or a pre-existing pack
            // (e.g. from an earlier attempt whose response was lost). Keep
            // it, discard the temp, and commit no quota. It must never be
            // renamed over and tracked for rollback: a pre-existing pack may
            // already be referenced by the client index, so rollback removal
            // would destroy live data.
            if new_pack_path == *source_path || new_pack_path.exists() {
                drop(temp_path);
                let deletes_source = op.delete_after && new_pack_path != *source_path;
                if deletes_source {
                    pending_delete.push(source_path.clone());
                }
                result_packs.insert(new_pack_path);
                completed.push(RepackOperationResult {
                    source_pack: op.source_pack.clone(),
                    new_pack: Some(new_pack_key),
                    new_offsets,
                    deleted: deletes_source,
                });
                continue;
            }

            if let Some(parent) = new_pack_path.parent() {
                let parent_existed = parent.exists();
                std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
                // Fsync the newly-created ancestor chain up to data_dir (rare path).
                if !parent_existed {
                    let data_dir = state.inner.data_dir.as_path();
                    let mut cursor = Some(parent);
                    while let Some(dir) = cursor {
                        vykar_common::fs::fsync_dir(dir).map_err(|e| format!("fsync dir: {e}"))?;
                        if dir == data_dir {
                            break;
                        }
                        cursor = dir.parent();
                    }
                }
            }

            // `persist` consumes the owner; on failure the temp is dropped
            // (unlinked) along with the error.
            temp_path
                .persist(&new_pack_path)
                .map_err(|e| format!("rename new pack: {}", e.error))?;

            // Commit accounting immediately after the rename: the bytes are on
            // disk even if the fsync below fails, and undercounting is the unsafe
            // direction (rollback subtracts again for packs it removes).
            reservation.commit_partial(pack_offset);
            renamed.push((new_pack_path.clone(), pack_offset));
            result_packs.insert(new_pack_path.clone());

            #[cfg(test)]
            {
                let hook = state
                    .inner
                    .repack_after_rename
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(hook) = hook {
                    hook();
                }
            }

            // Fsync the parent so the rename survives power loss before we ack.
            if let Some(parent) = new_pack_path.parent() {
                vykar_common::fs::fsync_dir(parent)
                    .map_err(|e| format!("fsync new pack dir: {e}"))?;
            }

            if op.delete_after {
                pending_delete.push(source_path.clone());
            }

            completed.push(RepackOperationResult {
                source_pack: op.source_pack.clone(),
                new_pack: Some(new_pack_key),
                new_offsets,
                deleted: op.delete_after,
            });
        }
        Ok(())
    })();

    if let Err(e) = phase_a {
        // Roll back: a failed plan must destroy nothing. Every renamed path
        // was freshly created by this plan (existing targets take the
        // already-present branch above and are never renamed over), and no
        // other repack can have observed it since: the caller holds
        // `lock_repack` for the whole plan, so no concurrent plan can take
        // the already-present branch for it and return it to its client.
        // Removing them therefore cannot destroy referenced data. Quota is
        // subtracted only for packs actually removed.
        for (path, bytes) in &renamed {
            if std::fs::remove_file(path).is_ok() {
                state.sub_quota_usage(*bytes);
            }
        }
        return Err(e);
    }

    // Phase B: every new pack is durable; delete the sources. Errors are
    // ignored — an undeleted source is unreferenced garbage once the client
    // applies the results. Non-goal: fsync after removal — a resurrected
    // deleted source pack is likewise unreferenced garbage, not a correctness
    // issue.
    for source_path in pending_delete {
        // Never delete a path that is also some op's result pack
        // (byte-identical cross-op output) — it carries live data.
        if result_packs.contains(&source_path) {
            continue;
        }
        let old_size = source_path.metadata().map_or(0, |m| m.len());
        if std::fs::remove_file(&source_path).is_ok() {
            state.sub_quota_usage(old_size);
        }
    }

    Ok(RepackResultResponse { completed })
}

/// Write data to writer and feed to hasher in one step.
fn write_and_hash(
    writer: &mut impl std::io::Write,
    hasher: &mut Hasher256,
    data: &[u8],
) -> std::io::Result<()> {
    writer.write_all(data)?;
    hasher.update(data);
    Ok(())
}

/// Validate the plan and return its total output size in bytes.
///
/// A single validation-layer cap suffices (unlike verify-packs' two layers):
/// output size is exactly `repack_op_output_size` per op (the header, each
/// blob with its length prefix, and the trailer frame if there is one), and
/// blob lengths are cross-checked against the on-disk length prefixes during
/// execution, so a declared oversize plan is rejected before any file access.
fn validate_repack_plan(plan: &RepackPlanRequest) -> Result<u64, ServerError> {
    check_protocol_version(plan.protocol_version()).map_err(ServerError::BadRequest)?;
    plan.validate_hash_pairing()
        .map_err(ServerError::BadRequest)?;
    plan.validate_trailer_version()
        .map_err(ServerError::BadRequest)?;
    if plan.operations.len() > MAX_REPACK_OPS {
        return Err(ServerError::BadRequest(format!(
            "too many repack operations: {} (max {MAX_REPACK_OPS})",
            plan.operations.len()
        )));
    }
    let mut total_output: u64 = 0;
    for (idx, op) in plan.operations.iter().enumerate() {
        if !is_valid_pack_key(&op.source_pack) {
            return Err(ServerError::BadRequest(format!(
                "invalid source_pack at operation {idx}: {}",
                op.source_pack
            )));
        }
        if op.keep_blobs.len() > MAX_KEEP_BLOBS_PER_OP {
            return Err(ServerError::BadRequest(format!(
                "too many keep_blobs at operation {idx}: {} (max {MAX_KEEP_BLOBS_PER_OP})",
                op.keep_blobs.len()
            )));
        }
        for (blob_idx, blob) in op.keep_blobs.iter().enumerate() {
            validate_blob_ref(
                blob.offset,
                blob.length,
                &format!("operation {idx} blob {blob_idx}"),
            )
            .map_err(ServerError::BadRequest)?;
        }
        if let Some(trailer) = &op.trailer {
            if op.keep_blobs.is_empty() {
                return Err(ServerError::BadRequest(format!(
                    "trailer on operation {idx}, which keeps no blobs and writes no pack"
                )));
            }
            let len = u64::try_from(trailer.len()).unwrap_or(u64::MAX);
            if len == 0 {
                return Err(ServerError::BadRequest(format!(
                    "trailer length must be > 0 at operation {idx}"
                )));
            }
            if len > MAX_REPACK_TRAILER_BYTES {
                return Err(ServerError::BadRequest(format!(
                    "trailer too large at operation {idx}: {len} bytes (max {MAX_REPACK_TRAILER_BYTES})"
                )));
            }
        }
        total_output = total_output.saturating_add(repack_op_output_size(op));
    }
    if total_output > MAX_REPACK_BYTES {
        return Err(ServerError::BadRequest(format!(
            "repack output too large: {total_output} bytes (max {MAX_REPACK_BYTES})"
        )));
    }
    Ok(total_output)
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::super::test_support::*;
    use crate::handlers::test_helpers::*;
    use vykar_protocol::PACK_MAGIC;

    #[tokio::test]
    async fn repack_single_blob() {
        let (router, _state, tmp) = setup_app(0);

        let blob = b"hello world repack";
        let (pack_bytes, refs) = build_pack(&[blob]);
        let source_key = write_pack(tmp.path(), &pack_bytes);

        let body = repack_body(&[repack_op(&source_key, &refs, false)]);
        let resp = authed_post(router.clone(), "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let completed = result["completed"].as_array().unwrap();
        assert_eq!(completed.len(), 1);

        let op = &completed[0];
        let new_pack_key = op["new_pack"].as_str().unwrap();
        assert!(new_pack_key.starts_with("packs/"));

        // Read the new pack file and verify magic + version.
        let new_pack_path = tmp.path().join(new_pack_key);
        let new_pack_data = std::fs::read(&new_pack_path).expect("read new pack");
        assert_eq!(&new_pack_data[..8], PACK_MAGIC);
        assert_eq!(new_pack_data[8], 0x01);

        // Verify the returned offset points to the correct blob data.
        let new_offset = op["new_offsets"][0].as_u64().unwrap();
        let blob_data = &new_pack_data[new_offset as usize..new_offset as usize + blob.len()];
        assert_eq!(blob_data, blob);
    }

    #[tokio::test]
    async fn repack_multiple_blobs_offsets() {
        let (router, _state, tmp) = setup_app(0);

        let blobs: Vec<&[u8]> = vec![b"first", b"second-blob", b"third!!"];
        let (pack_bytes, refs) = build_pack(&blobs);
        let source_key = write_pack(tmp.path(), &pack_bytes);

        let body = repack_body(&[repack_op(&source_key, &refs, false)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        let new_pack_key = op["new_pack"].as_str().unwrap();
        let new_offsets: Vec<u64> = op["new_offsets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .collect();
        assert_eq!(new_offsets.len(), 3);

        let new_pack_path = tmp.path().join(new_pack_key);
        let new_pack_data = std::fs::read(&new_pack_path).expect("read new pack");

        // Each returned offset should read back the original blob.
        for (i, blob) in blobs.iter().enumerate() {
            let off = new_offsets[i] as usize;
            let actual = &new_pack_data[off..off + blob.len()];
            assert_eq!(actual, *blob, "blob {i} mismatch");
        }
    }

    #[tokio::test]
    async fn repack_hash_matches_content() {
        let (router, _state, tmp) = setup_app(0);

        let (pack_bytes, refs) = build_pack(&[b"hash-check-data"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);

        let body = repack_body(&[repack_op(&source_key, &refs, false)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let new_pack_key = result["completed"][0]["new_pack"].as_str().unwrap();

        // The pack key is packs/<shard>/<hex>. A plan with no `hash` field is
        // a pre-BLAKE3 client, so the hex must be blake2b-256 of contents.
        let pack_hex = new_pack_key.split('/').next_back().unwrap();
        let new_pack_path = tmp.path().join(new_pack_key);
        let new_pack_data = std::fs::read(&new_pack_path).expect("read new pack");
        let actual_hash = blake2b_256_hex(&new_pack_data);
        assert_eq!(actual_hash, pack_hex);
    }

    /// The output pack must be named under the algorithm the plan declares, or
    /// the `pack_id == hash(contents)` invariant breaks for that repository.
    #[tokio::test]
    async fn repack_names_output_under_the_declared_hash() {
        use vykar_types::hash::HashAlgorithm;

        for algo in [HashAlgorithm::Blake2b, HashAlgorithm::Blake3] {
            let (router, _state, tmp) = setup_app(0);
            let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
            let source_key = write_pack(tmp.path(), &pack_bytes);
            // Keep a strict subset so the output differs from the source.
            let keep: Vec<_> = refs.iter().take(2).cloned().collect();

            let body = serde_json::to_vec(&serde_json::json!({
                "operations": [repack_op(&source_key, &keep, false)],
                "hash": algo.as_str(),
                // What clients send for BLAKE3 without a trailer.
                "protocol_version": 2,
            }))
            .unwrap();
            let resp = authed_post(router, "/?repack", body).await;
            assert_status(&resp, StatusCode::OK);

            let result: serde_json::Value =
                serde_json::from_slice(&body_bytes(resp).await).unwrap();
            let new_pack_key = result["completed"][0]["new_pack"].as_str().unwrap();
            let pack_hex = new_pack_key.split('/').next_back().unwrap();
            let new_pack_data =
                std::fs::read(tmp.path().join(new_pack_key)).expect("read new pack");
            assert_eq!(
                super::super::test_support::pack_id_hex(&new_pack_data, algo),
                pack_hex,
                "{algo}: output pack is not named after its own contents"
            );
        }
    }

    /// A hand-crafted body can declare BLAKE3 at protocol 1. The constructors
    /// cannot produce that pair, so the server rejects it rather than writing
    /// packs an old client would then fail to verify.
    #[tokio::test]
    async fn repack_rejects_blake3_at_protocol_1() {
        let (router, _state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);

        let body = serde_json::to_vec(&serde_json::json!({
            "operations": [repack_op(&source_key, &refs, false)],
            "hash": "blake3",
            "protocol_version": 1,
        }))
        .unwrap();
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
        let text = String::from_utf8_lossy(&body_bytes(resp).await).into_owned();
        assert!(
            text.contains("requires protocol version >= 2"),
            "got: {text}"
        );
    }

    /// An algorithm this binary has never heard of fails deserialization,
    /// which the framework turns into a 400 without any explicit check.
    #[tokio::test]
    async fn repack_rejects_an_unknown_hash() {
        let (router, _state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);

        let body = serde_json::to_vec(&serde_json::json!({
            "operations": [repack_op(&source_key, &refs, false)],
            "hash": "blake9",
            "protocol_version": 2,
        }))
        .unwrap();
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn repack_delete_source() {
        let (router, state, tmp) = setup_app(0);

        // Keep a strict subset so the new pack differs from the source
        // (a keep-everything op is the identity case tested separately).
        let (pack_bytes, refs) = build_pack(&[b"keep-me", b"delete-me"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let source_path = tmp.path().join(&source_key);
        assert!(source_path.exists());

        // Seed quota with the source pack size.
        state.add_quota_usage(pack_bytes.len() as u64);

        let body = repack_body(&[repack_op(&source_key, &refs[..1], true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        assert!(op["deleted"].as_bool().unwrap());
        let new_pack_key = op["new_pack"].as_str().unwrap();
        assert!(
            tmp.path().join(new_pack_key).exists(),
            "new pack must exist"
        );

        // Source should be gone.
        assert!(!source_path.exists(), "source pack not deleted");
    }

    #[tokio::test]
    async fn repack_keep_everything_is_identity() {
        // A keep-everything op produces byte-identical output, so the "new"
        // pack IS the source. The op must not destroy it (the old code renamed
        // onto the source and then deleted it as the "source"), and must
        // report deleted: false.
        let (router, state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"identical-content"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let source_path = tmp.path().join(&source_key);
        state.add_quota_usage(pack_bytes.len() as u64);
        let quota_before = state.quota_used();

        let body = repack_body(&[repack_op(&source_key, &refs, true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        assert_eq!(op["new_pack"].as_str().unwrap(), source_key);
        assert!(!op["deleted"].as_bool().unwrap(), "nothing was deleted");
        assert!(source_path.exists(), "pack must survive identity repack");
        assert_eq!(state.quota_used(), quota_before, "no accounting change");
        assert_eq!(state.quota_reserved(), 0);
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_oversized_plan_rejected() {
        // Declared output over 2 GiB is rejected in validation, before any file
        // access — no need to write a 2 GiB pack.
        let (router, _state, _tmp) = setup_app(0);
        let source_key = format!("packs/ab/{}", "ab".repeat(32));
        // One blob of exactly 2 GiB pushes header + 4 + length over the cap.
        let body = repack_body(&[repack_op(
            &source_key,
            &[(13, 2 * 1024 * 1024 * 1024)],
            false,
        )]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
        let text = String::from_utf8(body_bytes(resp).await).unwrap();
        assert!(text.contains("output too large"), "got: {text}");
    }

    #[tokio::test]
    async fn repack_over_quota_rejected() {
        // Output size exceeds the quota: 413, source untouched, nothing committed.
        let (router, state, tmp) = setup_app(10);
        let (pack_bytes, refs) = build_pack(&[b"delete-me"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let source_path = tmp.path().join(&source_key);

        let body = repack_body(&[repack_op(&source_key, &refs, true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);

        assert!(source_path.exists(), "source untouched on quota rejection");
        assert_eq!(state.quota_reserved(), 0, "reservation released");
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_existing_new_pack_survives_rollback() {
        // The pack an op's output hashes to already exists (e.g. from an
        // earlier attempt whose response was lost) and may be referenced by
        // the client index. A later op's failure must roll back without
        // touching it: it was never renamed over, so it is not rollback's to
        // delete.
        let (router, state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"pre-existing", b"dead-blob"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        // Pre-create the exact pack op 1 would produce (header + kept blob).
        let (expected_output, _) = build_pack(&[b"pre-existing"]);
        let existing_key = write_pack(tmp.path(), &expected_output);
        state.add_quota_usage((pack_bytes.len() + expected_output.len()) as u64);
        let quota_before = state.quota_used();

        let missing_key = format!("packs/cd/{}", "cd".repeat(32));
        let body = repack_body(&[
            repack_op(&source_key, &refs[..1], true),
            repack_op(&missing_key, &[(13, 5)], true),
        ]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::INTERNAL_SERVER_ERROR);

        assert!(
            tmp.path().join(&existing_key).exists(),
            "pre-existing pack must survive rollback"
        );
        assert!(
            tmp.path().join(&source_key).exists(),
            "source must survive rollback"
        );
        assert_eq!(state.quota_used(), quota_before, "no accounting change");
        assert_eq!(state.quota_reserved(), 0, "reservation released");
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_existing_new_pack_reused() {
        // Success path of the same case: the op's output already exists, so it
        // is returned as-is (no rename, no quota commit) and the source is
        // still deleted per delete_after.
        let (router, state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"pre-existing", b"dead-blob"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let (expected_output, _) = build_pack(&[b"pre-existing"]);
        let existing_key = write_pack(tmp.path(), &expected_output);
        state.add_quota_usage((pack_bytes.len() + expected_output.len()) as u64);
        let quota_before = state.quota_used();

        let body = repack_body(&[repack_op(&source_key, &refs[..1], true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        assert_eq!(op["new_pack"].as_str().unwrap(), existing_key);
        assert!(op["deleted"].as_bool().unwrap());
        assert!(tmp.path().join(&existing_key).exists(), "new pack kept");
        assert!(!tmp.path().join(&source_key).exists(), "source deleted");
        // No commit for the already-present pack; only the source freed.
        assert_eq!(state.quota_used(), quota_before - pack_bytes.len() as u64);
        assert_eq!(state.quota_reserved(), 0);
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_failed_plan_deletes_nothing() {
        // All-or-nothing: op 1 is valid, op 2 references a missing source pack
        // and fails in phase A. The plan must destroy nothing: op 1's source
        // survives, its already-renamed new pack is rolled back, and quota
        // accounting returns to the starting state.
        let (router, state, tmp) = setup_app(0);
        // Keep a strict subset so op 1 really renames a new pack into place
        // (the rollback path under test).
        let (pack_bytes, refs) = build_pack(&[b"survives-a-failed-plan", b"dead-blob"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let source_path = tmp.path().join(&source_key);
        state.add_quota_usage(pack_bytes.len() as u64);
        let quota_before = state.quota_used();

        let missing_key = format!("packs/cd/{}", "cd".repeat(32));
        let body = repack_body(&[
            repack_op(&source_key, &refs[..1], true),
            repack_op(&missing_key, &[(13, 5)], true),
        ]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::INTERNAL_SERVER_ERROR);

        assert!(source_path.exists(), "op 1 source must survive");
        let pack_files: Vec<_> = walk_file_paths(&tmp.path().join("packs"));
        assert_eq!(
            pack_files,
            vec![source_path],
            "rolled-back new pack must not remain"
        );
        assert_eq!(state.quota_used(), quota_before, "accounting rolled back");
        assert_eq!(state.quota_reserved(), 0, "reservation released");
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_quota_reflects_net_change() {
        let (router, state, tmp) = setup_app(0); // unlimited
        // Keep a strict subset so the repack actually shrinks the pack.
        let (pack_bytes, refs) = build_pack(&[b"keep-this-blob", b"dead-blob"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        state.add_quota_usage(pack_bytes.len() as u64);
        let before = state.quota_used();

        let body = repack_body(&[repack_op(&source_key, &refs[..1], true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        // Committed usage = old - deleted-source + new-pack output.
        let op_out = 9 + 4 + "keep-this-blob".len() as u64;
        assert_eq!(
            state.quota_used(),
            before - pack_bytes.len() as u64 + op_out
        );
        assert_eq!(state.quota_reserved(), 0, "reservation fully committed");
    }

    #[tokio::test]
    async fn repack_empty_keeps_deletes_only() {
        let (router, state, tmp) = setup_app(0);

        let (pack_bytes, _refs) = build_pack(&[b"going-away"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let source_path = tmp.path().join(&source_key);

        state.add_quota_usage(pack_bytes.len() as u64);
        let used_before = state.quota_used();

        // Repack with empty keep_blobs + delete_after.
        let body = repack_body(&[repack_op(&source_key, &[], true)]);
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);

        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        assert!(op["new_pack"].is_null());
        assert!(op["deleted"].as_bool().unwrap());
        assert!(op["new_offsets"].as_array().unwrap().is_empty());

        assert!(!source_path.exists(), "source pack not deleted");
        assert!(
            state.quota_used() < used_before,
            "quota should have decreased"
        );
    }

    // ── repack trailer ─────────────────────────────────────────────────

    /// POST a repack body and return (new pack key, new_offsets) of op 0.
    async fn repack_ok(router: axum::Router, body: Vec<u8>) -> (String, Vec<u64>) {
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::OK);
        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let op = &result["completed"][0];
        let offsets = op["new_offsets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .collect();
        (op["new_pack"].as_str().unwrap().to_string(), offsets)
    }

    async fn repack_bad_request(router: axum::Router, body: Vec<u8>, needle: &str) {
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
        let text = String::from_utf8_lossy(&body_bytes(resp).await).into_owned();
        assert!(text.contains(needle), "expected {needle:?}, got: {text}");
    }

    const TRAILER: &[u8] = b"TRAILER-BYTES";

    #[tokio::test]
    async fn repack_appends_the_trailer_as_the_last_frame() {
        use vykar_types::hash::HashAlgorithm;

        for (algo, name) in [
            (HashAlgorithm::Blake2b, "blake2b"),
            (HashAlgorithm::Blake3, "blake3"),
        ] {
            let (router, _state, tmp) = setup_app(0);
            let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
            let source_key = write_pack(tmp.path(), &pack_bytes);
            let keep = [refs[0], refs[2]];
            let body = serde_json::to_vec(&serde_json::json!({
                "operations": [repack_op_with_trailer(&source_key, &keep, false, TRAILER)],
                "hash": name,
                "protocol_version": 3,
            }))
            .unwrap();
            let (key, offsets) = repack_ok(router, body).await;

            let data = std::fs::read(tmp.path().join(&key)).unwrap();
            let (expected, expected_refs) = build_pack(&[b"alpha", b"gamma", TRAILER]);
            assert_eq!(data, expected, "{name}: trailer is the last frame");
            assert_eq!(
                offsets,
                vec![expected_refs[0].0, expected_refs[1].0],
                "{name}: one offset per kept blob, none for the trailer"
            );
            assert_eq!(
                key.split('/').next_back().unwrap(),
                pack_id_hex(&data, algo),
                "{name}: the pack ID covers the trailer"
            );
            assert_no_temp_files(tmp.path());
        }
    }

    #[tokio::test]
    async fn repack_trailer_quota_and_reservation() {
        let (router, state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        state.add_quota_usage(pack_bytes.len() as u64);
        let before = state.quota_used();
        let keep = [refs[0], refs[2]];
        let body = repack_body_at(
            &[repack_op_with_trailer(&source_key, &keep, false, TRAILER)],
            3,
        );
        repack_ok(router, body).await;
        let out = 9 + (4 + 5) + (4 + 5) + (4 + TRAILER.len() as u64);
        assert_eq!(state.quota_used(), before + out);
        assert_eq!(state.quota_reserved(), 0);

        // A quota that fits the output without the trailer, but not with it.
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
        let used = pack_bytes.len() as u64;
        let without_trailer = 9 + (4 + 5) + (4 + 5);
        let (router, state, tmp) = setup_app(used + without_trailer);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        state.add_quota_usage(used);
        let keep = [refs[0], refs[2]];
        let body = repack_body_at(
            &[repack_op_with_trailer(&source_key, &keep, false, TRAILER)],
            3,
        );
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            walk_file_paths(&tmp.path().join("packs")),
            vec![tmp.path().join(&source_key)],
            "nothing written"
        );
        assert_eq!(state.quota_reserved(), 0);
        assert_no_temp_files(tmp.path());
    }

    #[tokio::test]
    async fn repack_without_trailer_at_protocol_3_matches_protocol_1() {
        let mut outputs = Vec::new();
        for body_of in [
            (|op| repack_body_at(&[op], 3)) as fn(serde_json::Value) -> Vec<u8>,
            |op| repack_body_at(&[op], 1),
            |op| repack_body(&[op]),
        ] {
            let (router, _state, tmp) = setup_app(0);
            let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
            let source_key = write_pack(tmp.path(), &pack_bytes);
            let (key, offsets) =
                repack_ok(router, body_of(repack_op(&source_key, &refs[..2], false))).await;
            let data = std::fs::read(tmp.path().join(&key)).unwrap();
            outputs.push((key, offsets, data));
        }
        assert_eq!(outputs[0], outputs[1]);
        assert_eq!(outputs[0], outputs[2]);
    }

    #[tokio::test]
    async fn trailer_requires_protocol_3() {
        for version in [None, Some(2)] {
            let (router, state, tmp) = setup_app(0);
            let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta"]);
            let source_key = write_pack(tmp.path(), &pack_bytes);
            let op = repack_op_with_trailer(&source_key, &refs[..1], false, TRAILER);
            let body = match version {
                Some(v) => repack_body_at(&[op], v),
                None => repack_body(&[op]),
            };
            repack_bad_request(router, body, "requires protocol version >= 3").await;
            assert_eq!(
                walk_file_paths(&tmp.path().join("packs")),
                vec![tmp.path().join(&source_key)]
            );
            assert_eq!(state.quota_reserved(), 0);
            assert_no_temp_files(tmp.path());
        }
    }

    #[tokio::test]
    async fn trailer_rejects_empty_delete_only_and_bad_hex() {
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta"]);
        for needle in ["> 0", "keeps no blobs", "invalid repack plan"] {
            let (router, state, tmp) = setup_app(0);
            let source_key = write_pack(tmp.path(), &pack_bytes);
            let op = match needle {
                "> 0" => {
                    let mut op = repack_op(&source_key, &refs[..1], false);
                    op["trailer"] = serde_json::Value::String(String::new());
                    op
                }
                "keeps no blobs" => repack_op_with_trailer(&source_key, &[], true, TRAILER),
                _ => {
                    let mut op = repack_op(&source_key, &refs[..1], false);
                    op["trailer"] = serde_json::Value::String("xyz".into());
                    op
                }
            };
            repack_bad_request(router, repack_body_at(&[op], 3), needle).await;
            assert!(tmp.path().join(&source_key).exists());
            assert_eq!(
                walk_file_paths(&tmp.path().join("packs")),
                vec![tmp.path().join(&source_key)]
            );
            assert_eq!(state.quota_reserved(), 0);
            assert_no_temp_files(tmp.path());
        }
    }

    #[test]
    fn trailer_size_caps() {
        use vykar_protocol::{
            MAX_REPACK_OUTPUT_BYTES, MAX_REPACK_TRAILER_BYTES, RepackBlobRef,
            RepackOperationRequest, RepackPlanRequest,
        };
        use vykar_types::hash::HashAlgorithm;

        let op = |length: u64, trailer_len: u64| RepackOperationRequest {
            source_pack: format!("packs/ab/{}", "ab".repeat(32)),
            keep_blobs: vec![RepackBlobRef { offset: 13, length }],
            delete_after: false,
            trailer: Some(vec![0u8; usize::try_from(trailer_len).unwrap()]),
        };
        let plan = |op| RepackPlanRequest::new(vec![op], HashAlgorithm::Blake3);

        let err = super::validate_repack_plan(&plan(op(5, MAX_REPACK_TRAILER_BYTES + 1)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("trailer too large"), "got: {err}");
        assert!(super::validate_repack_plan(&plan(op(5, MAX_REPACK_TRAILER_BYTES))).is_ok());

        // A blob that exactly fills the output cap alone, plus a 1-byte trailer.
        let fits_alone = MAX_REPACK_OUTPUT_BYTES - 13;
        let err = super::validate_repack_plan(&plan(op(fits_alone, 1)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("repack output too large"), "got: {err}");
    }

    #[tokio::test]
    async fn trailer_repack_on_append_only() {
        let (router, _state, tmp) = setup_app_append_only(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let body = repack_body_at(
            &[repack_op_with_trailer(
                &source_key,
                &refs[..1],
                false,
                TRAILER,
            )],
            3,
        );
        let (key, _) = repack_ok(router, body).await;
        let data = std::fs::read(tmp.path().join(&key)).unwrap();
        assert_eq!(data, build_pack(&[b"alpha", TRAILER]).0);

        let (router, _state, tmp) = setup_app_append_only(0);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let body = repack_body_at(
            &[repack_op_with_trailer(
                &source_key,
                &refs[..1],
                true,
                TRAILER,
            )],
            3,
        );
        let resp = authed_post(router, "/?repack", body).await;
        assert_status(&resp, StatusCode::FORBIDDEN);
        assert_eq!(
            walk_file_paths(&tmp.path().join("packs")),
            vec![tmp.path().join(&source_key)]
        );
        assert_no_temp_files(tmp.path());
    }

    /// A trailer pack is an ordinary pack to a later repack: the old trailer
    /// is a blob nobody references, so it is dropped, and a new one appended.
    #[tokio::test]
    async fn repack_of_a_trailer_pack() {
        let (router, _state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let keep = [refs[0], refs[2]];
        let (trailer_key, offsets) = repack_ok(
            router.clone(),
            repack_body_at(
                &[repack_op_with_trailer(&source_key, &keep, false, TRAILER)],
                3,
            ),
        )
        .await;
        let alpha = (offsets[0], 5);

        let (key, _) = repack_ok(
            router.clone(),
            repack_body_at(
                &[repack_op_with_trailer(&trailer_key, &[alpha], false, b"T2")],
                3,
            ),
        )
        .await;
        let data = std::fs::read(tmp.path().join(&key)).unwrap();
        assert_eq!(data, build_pack(&[b"alpha", b"T2"]).0);

        let (key, _) = repack_ok(
            router,
            repack_body(&[repack_op(&trailer_key, &[alpha], false)]),
        )
        .await;
        let data = std::fs::read(tmp.path().join(&key)).unwrap();
        assert_eq!(data, build_pack(&[b"alpha"]).0);
    }
    /// Two byte-identical ops race for one content-addressed pack X: plan A
    /// renames X into place and then fails (its second source is missing), so
    /// its rollback unlinks X. Plan B, started while A is paused after its
    /// rename, must not return X while A can still unlink it: the repack lock
    /// makes B wait for A and create X itself.
    #[tokio::test]
    async fn concurrent_identical_repack_survives_rollback() {
        let (router, state, tmp) = setup_app(0);
        let (pack_bytes, refs) = build_pack(&[b"alpha", b"beta", b"gamma"]);
        let source_key = write_pack(tmp.path(), &pack_bytes);
        let missing_key = format!("packs/ab/{}", "ab".repeat(32));
        let op = repack_op(&source_key, &refs[..2], false);

        let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *state.inner.repack_after_rename.lock().unwrap() = Some(Box::new(move || {
            let _ = paused_tx.send(());
            // Bounded, so a broken test cannot hang the suite.
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(30));
        }));

        let body_a = repack_body(&[op.clone(), repack_op(&missing_key, &refs[..1], false)]);
        let plan_a = tokio::spawn(authed_post(router.clone(), "/?repack", body_a));
        tokio::time::timeout(std::time::Duration::from_secs(30), paused_rx)
            .await
            .expect("plan A reaches its rename")
            .unwrap();

        let mut plan_b = tokio::spawn(authed_post(router, "/?repack", repack_body(&[op])));
        // Without the lock B finishes here; with it B waits for A. Either
        // way, release A after a bounded wait rather than waiting for B.
        let early_b =
            tokio::time::timeout(std::time::Duration::from_millis(500), &mut plan_b).await;
        release_tx.send(()).unwrap();

        let resp_a = plan_a.await.unwrap();
        assert_status(&resp_a, StatusCode::INTERNAL_SERVER_ERROR);
        let resp_b = match early_b {
            Ok(resp) => resp.unwrap(),
            Err(_) => plan_b.await.unwrap(),
        };
        assert_status(&resp_b, StatusCode::OK);
        let result: serde_json::Value = serde_json::from_slice(&body_bytes(resp_b).await).unwrap();
        let new_pack = result["completed"][0]["new_pack"].as_str().unwrap();
        assert!(
            tmp.path().join(new_pack).exists(),
            "the pack plan B returned was deleted by plan A's rollback"
        );
        assert_eq!(state.quota_reserved(), 0);
    }
}
