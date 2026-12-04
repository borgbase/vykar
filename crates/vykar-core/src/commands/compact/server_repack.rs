//! Server-side repack: compact's repack plan sent to a vykar-server, and its
//! results applied to the index.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tracing::warn;

use crate::repo::RepoWriter;
use crate::repo::pack_trailer::{
    PackTrailer, TrailerPackType, framed_offsets, trailer_blob_len, trailer_frame_len,
};
use vykar_crypto::CryptoEngine;
use vykar_protocol::{
    BLOB_LEN_PREFIX_SIZE, MAX_KEEP_BLOBS_PER_OP, MAX_REPACK_OPS, MAX_REPACK_OUTPUT_BYTES,
    MAX_REPACK_PLAN_JSON_BYTES, MAX_REPACK_TRAILER_BYTES, RepackBlobRef, RepackOperationRequest,
    RepackPlanRequest, repack_op_json_bound, repack_op_output_size, repack_trailer_json_len,
};
use vykar_storage::{ServerOp, StorageBackend};
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::CompactStats;
use super::analyze::PackAnalysis;
use super::repack::{BatchPersisted, credited_sources, delete_sources, persist_batch, still_in};

pub(super) fn try_server_side_repack(
    repo: &mut RepoWriter<'_>,
    session: &str,
    analyses: &[&PackAnalysis],
    stats: &mut CompactStats,
    deleted: &mut HashSet<PackId>,
    written: &mut HashSet<PackId>,
) -> Result<bool> {
    if analyses.is_empty() {
        return Ok(true);
    }

    // A server that does not advertise `repack` (one older than the field, or
    // a failed `/health` probe) and a backend with no server behind it get a
    // client-side repack. So does a server without `repack_trailer`: every
    // operation here carries the output pack's trailer, which such a server
    // would refuse (0.8 to 0.24) or that the REST backend refuses to send.
    // The clone lets `server` outlive the `&mut repo` borrows below.
    let storage = Arc::clone(repo.storage());
    let Some(server) = storage.server_ops() else {
        return Ok(false);
    };
    if !server.offers(ServerOp::Repack) {
        warn!(
            "compact: the server did not advertise server-side repack (an older \
             vykar-server, or its /health probe failed); repacking on the client"
        );
        return Ok(false);
    }
    if !server.offers(ServerOp::RepackTrailer) {
        warn!(
            "compact: the server does not advertise repack_trailer (a vykar-server \
             that would drop pack trailers); repacking on the client"
        );
        return Ok(false);
    }

    // The server never deletes: sources are removed below, after the index
    // pointing at their replacements is persisted. A lost or timed-out
    // response therefore leaves only unreferenced new packs behind.
    let operations: Vec<PlannedOp<'_>> = analyses
        .iter()
        .map(|analysis| PlannedOp::new(analysis))
        .collect();

    // A single operation over one of the server's caps cannot be split
    // further (one source pack = one op) and would be rejected with 400, so
    // fall back to client-side repack instead of sending a doomed plan. Pack
    // size limits keep this from happening in practice.
    if operations.iter().any(PlannedOp::exceeds_server_caps) {
        return Ok(false);
    }

    // Send one server repack call per batch (batches stay within the server's
    // output, body and operation caps; client and server share the
    // constants). Each batch is applied, persisted, and only then are its
    // sources deleted, so a crash at any point leaves the index consistent.
    // Packs returned as some op's new pack carry live data and must never be
    // deleted as a source (the server may return the source itself).
    let mut result_packs: HashSet<String> = HashSet::new();

    for batch in chunk_repack_operations(operations) {
        // Trailers are built per batch, so a large selection never holds all
        // of them at once.
        let mut batch_analyses: Vec<&PackAnalysis> = Vec::with_capacity(batch.len());
        let mut requests = Vec::with_capacity(batch.len());
        for op in batch {
            batch_analyses.push(op.analysis);
            requests.push(op.into_request(repo.crypto().as_ref())?);
        }
        // The constructor derives `protocol_version` from the algorithm and
        // the trailers, so an old server rejects a BLAKE3 or trailer plan
        // outright instead of verifying the packs under the wrong algorithm.
        let plan = RepackPlanRequest::new(requests, repo.content_hash());
        let response = server.repack(&plan)?;

        for key in response
            .completed
            .iter()
            .filter_map(|op| op.new_pack.as_ref())
        {
            if let Ok(id) = PackId::from_storage_key(key) {
                written.insert(id);
            }
            result_packs.insert(key.clone());
        }
        let mut completed_by_source: HashMap<String, vykar_protocol::RepackOperationResult> =
            response
                .completed
                .into_iter()
                .map(|op| (op.source_pack.clone(), op))
                .collect();

        let mut applied: Vec<&PackAnalysis> = Vec::with_capacity(plan.operations.len());
        let mut batch_err: Option<VykarError> = None;
        for (op, analysis) in plan.operations.iter().zip(batch_analyses) {
            let Some(result) = completed_by_source.remove(&op.source_pack) else {
                batch_err = Some(VykarError::Other(format!(
                    "server repack response missing operation for {}",
                    op.source_pack
                )));
                break;
            };
            if let Err(err) = apply_repack_result(repo, analysis, &result) {
                batch_err = Some(err);
                break;
            }
            applied.push(analysis);
        }

        if applied.is_empty() {
            if let Some(err) = batch_err {
                return Err(err);
            }
            continue;
        }
        let sources: HashSet<PackId> = applied.iter().map(|a| a.pack_id).collect();
        let BatchPersisted { named, kept_from } = persist_batch(repo, session, &sources)?;

        // A failed delete leaves an unreferenced source behind (wasted space,
        // not an inconsistency). Finish this batch's deletes, then stop: on an
        // append-only server every later batch would only grow the repo.
        let sources: Vec<&PackAnalysis> = applied
            .into_iter()
            .filter(|a| !result_packs.contains(&a.storage_key))
            .filter(|a| !named.contains(&a.pack_id))
            .collect();
        let credit = credited_sources(repo.storage().as_ref(), &sources, kept_from.as_ref());
        if !sources.is_empty() {
            repo.check_fence()?;
        }
        let delete_err = delete_sources(
            repo.storage().as_ref(),
            &sources,
            stats,
            deleted,
            credit.as_ref(),
        );
        if let Some(err) = batch_err.or(delete_err) {
            return Err(err);
        }
    }

    Ok(true)
}

/// Apply one completed server-side repack operation to the local chunk index
/// (the source is counted in the stats at its delete, `record_deleted`).
/// Errors (missing/invalid new pack, offsets mismatch) leave the
/// index untouched for this operation. Source deletion is the caller's job.
fn apply_repack_result(
    repo: &mut RepoWriter<'_>,
    analysis: &PackAnalysis,
    result: &vykar_protocol::RepackOperationResult,
) -> Result<()> {
    if analysis.live_entries.is_empty() {
        return Ok(());
    }

    let new_pack_key = result.new_pack.as_ref().ok_or_else(|| {
        VykarError::Other(format!(
            "server repack did not return new pack for {}",
            analysis.storage_key
        ))
    })?;
    let new_pack_id = PackId::from_storage_key(new_pack_key).map_err(|e| {
        VykarError::Other(format!(
            "server repack returned invalid pack key '{new_pack_key}': {e}"
        ))
    })?;

    if result.new_offsets.len() != analysis.live_entries.len() {
        return Err(VykarError::Other(format!(
            "server repack offsets mismatch for {}: expected {}, got {}",
            analysis.storage_key,
            analysis.live_entries.len(),
            result.new_offsets.len()
        )));
    }

    // The trailer sent with the operation describes this layout; a pack
    // whose blobs sit elsewhere would contradict its own trailer.
    let expected: Vec<u64> =
        framed_offsets(analysis.live_entries.iter().map(|e| e.length)).collect();
    if result.new_offsets != expected {
        return Err(VykarError::Other(format!(
            "server repack offsets for {} differ from the layout its trailer describes: \
             expected {expected:?}, got {:?}",
            analysis.storage_key, result.new_offsets
        )));
    }

    // The operation carried the trailer of its live blobs.
    let trailer_len = trailer_frame_len(analysis.live_entries.len());
    repo.chunk_index_mut()
        .set_pack_trailer(new_pack_id, trailer_len);
    for (entry, new_offset) in analysis.live_entries.iter().zip(result.new_offsets.iter()) {
        if !still_in(repo, &entry.chunk_id, &analysis.pack_id) {
            continue;
        }
        repo.chunk_index_mut().update_location(
            &entry.chunk_id,
            new_pack_id,
            *new_offset,
            entry.length,
        );
    }
    Ok(())
}

/// One server repack operation before its trailer is attached.
struct PlannedOp<'a> {
    analysis: &'a PackAnalysis,
    /// `trailer: None` until the batch is sent.
    request: RepackOperationRequest,
    /// Exact trailer length; 0 for a delete-only operation (no trailer).
    trailer_len: u64,
}

impl<'a> PlannedOp<'a> {
    fn new(analysis: &'a PackAnalysis) -> Self {
        let live = &analysis.live_entries;
        let trailer_len = if live.is_empty() {
            0
        } else {
            trailer_blob_len(live.len()) as u64
        };
        Self {
            analysis,
            request: RepackOperationRequest {
                source_pack: analysis.storage_key.clone(),
                keep_blobs: live
                    .iter()
                    .map(|entry| RepackBlobRef {
                        offset: entry.offset,
                        length: u64::from(entry.length),
                    })
                    .collect(),
                delete_after: false,
                trailer: None,
            },
            trailer_len,
        }
    }

    /// `repack_op_output_size` of the request once its trailer is attached.
    fn output_size(&self) -> u64 {
        let size = repack_op_output_size(&self.request);
        if self.trailer_len > 0 {
            size.saturating_add(BLOB_LEN_PREFIX_SIZE)
                .saturating_add(self.trailer_len)
        } else {
            size
        }
    }

    /// `repack_op_json_bound` of the request once its trailer is attached.
    fn json_bound(&self) -> u64 {
        let bound = repack_op_json_bound(&self.request);
        if self.trailer_len > 0 {
            bound.saturating_add(repack_trailer_json_len(self.trailer_len))
        } else {
            bound
        }
    }

    /// Whether the server would refuse this operation even alone in a plan.
    fn exceeds_server_caps(&self) -> bool {
        self.output_size() > MAX_REPACK_OUTPUT_BYTES
            || self.trailer_len > MAX_REPACK_TRAILER_BYTES
            || self.json_bound() > MAX_REPACK_PLAN_JSON_BYTES
            || self.request.keep_blobs.len() > MAX_KEEP_BLOBS_PER_OP
    }

    /// The request with its trailer: the live blobs at the offsets the server
    /// writes them to ([`framed_offsets`]), encrypted with `crypto`.
    fn into_request(self, crypto: &dyn CryptoEngine) -> Result<RepackOperationRequest> {
        let mut request = self.request;
        if self.trailer_len == 0 {
            return Ok(request);
        }
        let trailer = PackTrailer::for_blobs(
            TrailerPackType::Repacked,
            self.analysis
                .live_entries
                .iter()
                .map(|e| (e.chunk_id, e.length)),
        )?;
        let blob = trailer.seal_blob(crypto)?;
        if blob.len() as u64 != self.trailer_len {
            return Err(VykarError::Other(format!(
                "pack trailer for {} is {} bytes, its estimate {}",
                request.source_pack,
                blob.len(),
                self.trailer_len
            )));
        }
        request.trailer = Some(blob);
        Ok(request)
    }
}

/// Split planned operations into batches whose summed output stays within
/// [`MAX_REPACK_OUTPUT_BYTES`], whose summed JSON bound stays within
/// [`MAX_REPACK_PLAN_JSON_BYTES`], and that hold at most [`MAX_REPACK_OPS`]
/// operations. A single operation over a cap is caught before batching
/// (client-side repack fallback in `try_server_side_repack`), so every batch
/// produced here is within the server's limits.
fn chunk_repack_operations(operations: Vec<PlannedOp<'_>>) -> Vec<Vec<PlannedOp<'_>>> {
    let mut batches = Vec::new();
    let mut current = Vec::new();
    let mut current_size = 0u64;
    let mut current_json = 0u64;
    for op in operations {
        let size = op.output_size();
        let json = op.json_bound();
        if !current.is_empty()
            && (current_size.saturating_add(size) > MAX_REPACK_OUTPUT_BYTES
                || current_json.saturating_add(json) > MAX_REPACK_PLAN_JSON_BYTES
                || current.len() >= MAX_REPACK_OPS)
        {
            batches.push(std::mem::take(&mut current));
            current_size = 0;
            current_json = 0;
        }
        current_size = current_size.saturating_add(size);
        current_json = current_json.saturating_add(json);
        current.push(op);
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

#[cfg(test)]
mod repack_chunk_tests {
    use super::super::analyze::{LiveEntry, PackAnalysis};
    use super::{PlannedOp, chunk_repack_operations};
    use crate::repo::pack_trailer::trailer_blob_len;
    use vykar_protocol::{
        MAX_REPACK_OPS, MAX_REPACK_OUTPUT_BYTES, MAX_REPACK_PLAN_JSON_BYTES,
        repack_trailer_json_len,
    };
    use vykar_types::chunk_id::ChunkId;
    use vykar_types::pack_id::PackId;

    /// A pack analysis keeping `blobs` live blobs of `length` bytes each.
    fn analysis(blobs: usize, length: u32) -> PackAnalysis {
        PackAnalysis {
            pack_id: PackId::from_bytes([0xab; 32]),
            storage_key: format!("packs/ab/{}", "ab".repeat(32)),
            live_entries: (0..blobs)
                .map(|i| LiveEntry {
                    chunk_id: ChunkId::from_bytes([i as u8; 32]),
                    offset: 13 + i as u64 * (4 + u64::from(length)),
                    length,
                })
                .collect(),
            total_bytes: 0,
            dead_bytes: 0,
        }
    }

    fn planned(analyses: &[PackAnalysis]) -> Vec<PlannedOp<'_>> {
        analyses.iter().map(PlannedOp::new).collect()
    }

    #[test]
    fn empty_input_yields_no_batches() {
        assert!(chunk_repack_operations(vec![]).is_empty());
    }

    #[test]
    fn small_ops_stay_in_one_batch() {
        let analyses = [analysis(1, 100), analysis(1, 200), analysis(1, 300)];
        let batches = chunk_repack_operations(planned(&analyses));
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 3);
    }

    #[test]
    fn ops_straddling_cap_split_into_batches() {
        // Two ops each just over half the cap must not share a batch.
        let half_plus = (MAX_REPACK_OUTPUT_BYTES / 2 + 1) as u32;
        let analyses = [analysis(1, half_plus), analysis(1, half_plus)];
        let batches = chunk_repack_operations(planned(&analyses));
        assert_eq!(
            batches.len(),
            2,
            "each op exceeds half the cap -> own batch"
        );
        for batch in &batches {
            let total: u64 = batch.iter().map(PlannedOp::output_size).sum();
            assert!(total <= MAX_REPACK_OUTPUT_BYTES, "batch within cap");
        }
    }

    #[test]
    fn single_oversize_op_is_its_own_batch() {
        let analyses = [
            analysis(1, 10),
            analysis(2, (MAX_REPACK_OUTPUT_BYTES / 2) as u32),
            analysis(1, 10),
        ];
        let ops = planned(&analyses);
        assert!(ops[1].exceeds_server_caps());
        let batches = chunk_repack_operations(ops);
        assert_eq!(batches.len(), 3, "oversize op isolates the ops around it");
    }

    /// Two ops just under half the output cap without their trailers, but
    /// over it with them, are split.
    #[test]
    fn output_budget_counts_trailers() {
        let blobs = 1000usize;
        let trailer_frame = 4 + trailer_blob_len(blobs) as u64;
        let pack_overhead = 9 + 4 * blobs as u64;
        // Payload per op so that 2 * (overhead + payload) == cap - 2.
        let payload = MAX_REPACK_OUTPUT_BYTES / 2 - 1 - pack_overhead;
        let length = (payload / blobs as u64) as u32;
        let analyses = [analysis(blobs, length), analysis(blobs, length)];
        let ops = planned(&analyses);
        let without: u64 = ops
            .iter()
            .map(|op| vykar_protocol::repack_op_output_size(&op.request))
            .sum();
        assert!(without <= MAX_REPACK_OUTPUT_BYTES, "{without}");
        assert!(without + 2 * trailer_frame > MAX_REPACK_OUTPUT_BYTES);
        assert_eq!(
            ops[0].output_size(),
            vykar_protocol::repack_op_output_size(&ops[0].request) + trailer_frame
        );
        assert_eq!(chunk_repack_operations(ops).len(), 2);
    }

    /// Ops whose JSON bounds sum past the plan budget are split, and every
    /// batch is within both caps.
    #[test]
    fn json_budget_splits_batches() {
        // ~64 + 82 JSON bytes per blob (with the trailer's hex): 100 000
        // blobs bound ~14 MiB per op, so five ops cannot share a plan.
        let analyses: Vec<PackAnalysis> = (0..5).map(|_| analysis(100_000, 1)).collect();
        let ops = planned(&analyses);
        let per_op = ops[0].json_bound();
        assert!(per_op > 100_000 * 64 + repack_trailer_json_len(0));
        assert!(5 * per_op > MAX_REPACK_PLAN_JSON_BYTES);
        let batches = chunk_repack_operations(ops);
        assert!(batches.len() >= 2, "{}", batches.len());
        for batch in &batches {
            let json: u64 = batch.iter().map(PlannedOp::json_bound).sum();
            let out: u64 = batch.iter().map(PlannedOp::output_size).sum();
            assert!(json <= MAX_REPACK_PLAN_JSON_BYTES, "{json}");
            assert!(out <= MAX_REPACK_OUTPUT_BYTES, "{out}");
        }
    }

    /// No batch holds more operations than the server accepts in one plan.
    #[test]
    fn op_count_cap_splits_batches() {
        let analyses: Vec<PackAnalysis> = (0..MAX_REPACK_OPS + 1).map(|_| analysis(0, 0)).collect();
        let batches = chunk_repack_operations(planned(&analyses));
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), MAX_REPACK_OPS);
        assert_eq!(batches[1].len(), 1);
    }

    /// A delete-only operation carries no trailer and costs no output.
    #[test]
    fn delete_only_op_has_no_trailer() {
        let empty = analysis(0, 0);
        let op = PlannedOp::new(&empty);
        assert_eq!(op.trailer_len, 0);
        assert_eq!(op.output_size(), 0);
        let engine =
            vykar_crypto::testing::DeterministicEngine::new(crate::testutil::test_chunk_hasher());
        assert!(op.into_request(&engine).unwrap().trailer.is_none());
    }

    /// The trailer attached to an operation has the predicted length.
    #[test]
    fn attached_trailer_matches_its_estimate() {
        let a = analysis(3, 50);
        let engine =
            vykar_crypto::testing::DeterministicEngine::new(crate::testutil::test_chunk_hasher());
        let request = PlannedOp::new(&a).into_request(&engine).unwrap();
        assert_eq!(request.trailer.unwrap().len(), trailer_blob_len(3));
    }
}
