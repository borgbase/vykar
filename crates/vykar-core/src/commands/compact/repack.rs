//! The rest of compact's pack phase: dry run, orphan fence and client-side
//! repack, with the persist and delete steps server-side repack shares.

use std::collections::HashSet;

use tracing::{debug, info, warn};

use crate::repo::control::CancelToken;
use crate::repo::index_write::MaintenanceWrite;
use crate::repo::pack::{ClosedPack, PackWriter, SealedData};
use crate::repo::{HEAD_CREATE_ATTEMPTS, Repo, RepoWriter, WriterMode, retry_delay};
use vykar_protocol::{BLOB_LEN_PREFIX_SIZE, PACK_HEADER_SIZE, validate_pack_header};
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::analyze::{PackAnalysis, analyze_packs};
use super::server_repack::try_server_side_repack;
use super::{CompactOpts, CompactStats, PackListing};

/// Client-side repack persists the index once per batch of source packs (by
/// count or by their bytes) and only then deletes that batch's sources.
const SAVE_BATCH_PACKS: usize = 64;
const SAVE_BATCH_BYTES: u64 = 4 << 30;

/// What [`compact_packs`] did, with the pack IDs the pack-map pass needs.
pub(super) struct PackRun {
    pub(super) stats: CompactStats,
    /// Packs the listing returned.
    pub(super) listed: HashSet<PackId>,
    /// Packs this run deleted.
    pub(super) deleted: HashSet<PackId>,
    /// Packs this run wrote (repack outputs); never deleted, and alive for
    /// the pack-map pass even when the listing did not return them.
    pub(super) written: HashSet<PackId>,
}

/// The pack phase of [`compact_after_mark`]: analysis, the orphan fence
/// (unless `orphans_fenced`), repack and deletes.
///
/// [`compact_after_mark`]: super::compact_after_mark
pub(super) fn compact_packs(
    repo: &mut RepoWriter<'_>,
    session: &str,
    listing: PackListing,
    opts: CompactOpts,
    orphans_fenced: bool,
    cancel: &CancelToken,
) -> Result<PackRun> {
    let CompactOpts {
        threshold,
        max_repack_size,
        dry_run,
        concurrency,
    } = opts;
    let PackListing {
        discovered,
        temp_files_removed,
    } = listing;
    let mut stats = CompactStats {
        temp_files_removed,
        ..CompactStats::default()
    };
    let mut deleted: HashSet<PackId> = HashSet::new();
    // Packs this run wrote. With random nonces a repack's output never has
    // the ID of a pack the listing showed as an orphan; kept as a guard: such
    // a pack would be live now and is never deleted.
    let mut written: HashSet<PackId> = HashSet::new();

    // The packs as listed before the session listing and the head read
    // (`take_pack_listing`).
    let listed: HashSet<PackId> = discovered.iter().map(|p| p.pack_id).collect();

    let analyses = analyze_packs(
        repo,
        &discovered,
        threshold,
        concurrency,
        &mut stats,
        cancel,
    )?;
    let selected = select_analyses_by_cap(&analyses, max_repack_size);

    if dry_run {
        for a in &selected {
            #[allow(
                clippy::cast_precision_loss,
                reason = "ratio for display, precision loss acceptable"
            )]
            let pct = (a.dead_bytes as f64 / a.total_bytes as f64) * 100.0;
            if a.live_entries.is_empty() {
                info!(
                    "Would delete empty pack {} ({:.1}% unused, {} dead bytes)",
                    a.pack_id, pct, a.dead_bytes,
                );
                stats.packs_deleted_empty += 1;
            } else {
                info!(
                    "Would repack {} ({:.1}% unused, {} live blobs, {} dead bytes)",
                    a.pack_id,
                    pct,
                    a.live_entries.len(),
                    a.dead_bytes,
                );
                stats.packs_repacked += 1;
            }
            stats.space_freed += a.dead_bytes;
        }
        return Ok(PackRun {
            stats,
            listed,
            deleted,
            written,
        });
    }

    // The orphan fence (architecture.md, "Compact", Listing order): a backup
    // whose head create failed with an unknown outcome deregistered, so its
    // packs can be old orphans here, while that create may still land, at the
    // loaded generation + 1 at most. Before the first orphan delete a run on
    // a multi-writer repository creates a head there itself, unless its sweep
    // head already did. Taken, or the head moved since the run's head read:
    // that create may have landed, and this run keeps every orphan. A run
    // whose sweep was skipped beside a committing backup loses the fence
    // whenever another writer (usually that backup) created a head since the
    // run read the head. A single-writer repository creates heads with plain
    // PUTs, which a late PUT replaces: no fence there.
    let mut selected = selected;
    if !orphans_fenced
        && repo.writer_mode() == WriterMode::Multi
        && selected.iter().any(|a| a.live_entries.is_empty())
    {
        match repo.persist_unchanged_head()? {
            MaintenanceWrite::Written => {
                debug!("compact: orphan fence head created");
            }
            MaintenanceWrite::Moved => {
                let before = selected.len();
                selected.retain(|a| !a.live_entries.is_empty());
                stats.packs_orphan_unfenced = (before - selected.len()) as u64;
                info!(
                    kept = stats.packs_orphan_unfenced,
                    "compact: another writer created an index head since this run read the \
                     head; its old orphan packs are kept this run and a later compact \
                     deletes them"
                );
            }
        }
    }

    if try_server_side_repack(
        repo,
        session,
        &selected,
        &mut stats,
        &mut deleted,
        &mut written,
    )? {
        return Ok(PackRun {
            stats,
            listed,
            deleted,
            written,
        });
    }

    // Proactive fence check at Phase 1→Phase 2 boundary.
    repo.check_fence()?;

    // Phase 2: Repack. Source packs, including empty ones, are deleted per
    // batch, after the index naming their replacements is persisted, so no
    // pack is deleted while the index on storage still references it.
    let mut total_repacked_bytes: u64 = 0;
    let pack_target = repo.config().min_pack_size as usize;
    let mut batch: Vec<&PackAnalysis> = Vec::new();
    let mut batch_bytes: u64 = 0;
    for analysis in &selected {
        cancel.check()?;
        if let Some(cap) = max_repack_size
            && total_repacked_bytes >= cap
        {
            info!("Reached max-repack-size limit, stopping");
            break;
        }
        if batch.len() >= SAVE_BATCH_PACKS || batch_bytes >= SAVE_BATCH_BYTES {
            persist_and_delete(
                repo,
                session,
                &mut batch,
                &written,
                &mut stats,
                &mut deleted,
            )?;
            batch_bytes = 0;
        }

        if analysis.live_entries.is_empty() {
            info!("Deleting empty pack {}", analysis.pack_id);
            batch.push(analysis);
            continue;
        }

        info!(
            "Repacking {} ({} live blobs)",
            analysis.pack_id,
            analysis.live_entries.len(),
        );

        // Validate pack header before trusting any blob offsets. Phase 1 only
        // checked the file size, so a corrupt/truncated pack could slip through.
        let header =
            match repo
                .storage()
                .get_range(&analysis.storage_key, 0, PACK_HEADER_SIZE as u64)?
            {
                Some(header) => header,
                None => {
                    vanished_during_repack(analysis);
                    continue;
                }
            };
        if validate_pack_header(&header).is_err() {
            warn!(
                "Skipping pack {} with invalid header during repack",
                analysis.pack_id
            );
            stats.packs_corrupt += 1;
            continue;
        }

        let mut writer = PackWriter::new_repack(pack_target, repo.content_hash());

        let mut vanished = false;
        for entry in &analysis.live_entries {
            // Read the 4-byte length prefix together with the blob data in a
            // single range read. This cross-checks the on-disk length prefix
            // against the index's stored_size, guarding against stale/corrupt
            // index entries that could silently produce bad blobs.
            let prefix_offset =
                entry
                    .offset
                    .checked_sub(BLOB_LEN_PREFIX_SIZE)
                    .ok_or_else(|| {
                        VykarError::Other(format!(
                            "pack {}: blob at offset {} has no room for length prefix",
                            analysis.pack_id, entry.offset,
                        ))
                    })?;
            let read_len = BLOB_LEN_PREFIX_SIZE + entry.length as u64;
            let combined =
                match repo
                    .storage()
                    .get_range(&analysis.storage_key, prefix_offset, read_len)?
                {
                    Some(c) => c,
                    None => {
                        vanished = true;
                        break;
                    }
                };
            if combined.len() != read_len as usize {
                return Err(VykarError::PackShortRead {
                    pack_id: analysis.pack_id,
                    offset: prefix_offset,
                    expected: read_len,
                    actual: combined.len() as u64,
                });
            }
            let (len_bytes, blob_bytes) = combined.split_at(4);
            let on_disk_len = u32::from_le_bytes(
                len_bytes
                    .try_into()
                    .expect("combined.len() == 4 + entry.length (checked above)"),
            );
            if on_disk_len != entry.length {
                return Err(VykarError::Other(format!(
                    "pack {}: blob at offset {} has on-disk length {} but index says {}; \
                     run `vykar check --verify-data`",
                    analysis.pack_id, entry.offset, on_disk_len, entry.length,
                )));
            }
            let blob_data = blob_bytes.to_vec();

            writer.add_blob(entry.chunk_id, blob_data)?;
        }
        if vanished {
            // Nothing of this pack is written; its blobs read so far go.
            vanished_during_repack(analysis);
            continue;
        }

        // The backup's two steps (`close`, then `PackTail::finish`), on this
        // thread: the repack writer is always heap-buffered.
        let ClosedPack {
            entries: new_entries,
            trailer_len,
            tail,
            ..
        } = writer.close()?;
        let (new_pack_id, data) = tail.finish(repo.crypto().as_ref())?;
        let key = new_pack_id.storage_key();
        match data {
            SealedData::Memory(v) => repo.storage().put(&key, &v)?,
            staged @ SealedData::Staged(_) => {
                staged.put_to(repo.storage().as_ref(), &key, || {})?
            }
        }
        written.insert(new_pack_id);
        repo.chunk_index_mut()
            .set_pack_trailer(new_pack_id, trailer_len);

        for e in &new_entries {
            if !still_in(repo, &e.chunk_id, &analysis.pack_id) {
                continue;
            }
            repo.chunk_index_mut().update_location(
                &e.chunk_id,
                new_pack_id,
                e.pack_offset,
                e.stored_size,
            );
        }

        // A source counts once its batch's head is created and it is
        // deleted (`record_deleted`).
        total_repacked_bytes += analysis.total_bytes;
        batch_bytes += analysis.total_bytes;
        batch.push(analysis);
    }
    persist_and_delete(
        repo,
        session,
        &mut batch,
        &written,
        &mut stats,
        &mut deleted,
    )?;

    Ok(PackRun {
        stats,
        listed,
        deleted,
        written,
    })
}

/// A source pack that is gone when it is read for the repack: another
/// compact repacked and deleted it. Nothing of it is relocated; the run
/// goes on.
fn vanished_during_repack(analysis: &PackAnalysis) {
    warn!(
        "compact: pack {} is gone (another compact repacked it); not repacked by this run",
        analysis.pack_id
    );
}

/// Whether the index still holds `chunk` in `pack` (a repack
/// relocates a chunk only from where the index has it: another compact may
/// have moved it, or swept it, since the analysis).
pub(super) fn still_in(repo: &Repo, chunk: &ChunkId, pack: &PackId) -> bool {
    repo.chunk_index()
        .get(chunk)
        .is_some_and(|e| e.pack_id == *pack)
}

/// Persist the index if it changed (crash safety), then delete `batch`'s
/// source packs, except those this run wrote (`written`) and
/// those the persisted index still names, and empty the batch.
fn persist_and_delete(
    repo: &mut RepoWriter<'_>,
    session: &str,
    batch: &mut Vec<&PackAnalysis>,
    written: &HashSet<PackId>,
    stats: &mut CompactStats,
    deleted: &mut HashSet<PackId>,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let sources: HashSet<PackId> = batch.iter().map(|a| a.pack_id).collect();
    let BatchPersisted { named, kept_from } = persist_batch(repo, session, &sources)?;
    batch.retain(|a| {
        let keep = written.contains(&a.pack_id);
        if keep {
            info!(
                "Keeping pack {}: this run wrote it as a repack output",
                a.pack_id
            );
        }
        if named.contains(&a.pack_id) {
            warn!(
                "compact: keeping pack {}: the index still names it after a rebase",
                a.pack_id
            );
            return false;
        }
        !keep
    });
    let credit = credited_sources(repo.storage().as_ref(), batch, kept_from.as_ref());
    if !batch.is_empty() {
        // The run's marker still guards its decisions (the persist checked
        // it before the head create, this right before the deletes, after
        // the stats' presence checks).
        repo.check_fence()?;
    }
    let err = delete_sources(
        repo.storage().as_ref(),
        batch,
        stats,
        deleted,
        credit.as_ref(),
    );
    batch.clear();
    err.map_or(Ok(()), Err)
}

/// The persist of one repack batch: the batch's relocations as a
/// maintenance segment and a head created with put-if-absent
/// ([`RepoWriter::persist_maintenance`]). When the head moved (a backup or
/// another compact wrote one), wait ([`retry_delay`]), rebase the
/// relocations onto the latest head ([`RepoWriter::rebase_relocations`]:
/// only chunks the latest index still holds in one of `sources`) and create
/// again, at most [`HEAD_CREATE_ATTEMPTS`] times, then the "index changed"
/// error. Returns the sources the written index still names after a rebase
/// (one scan of the index; none without a rebase): they are not deleted.
/// Sources are deleted only after the head naming their replacements is
/// created. Each create is preceded by the run's marker check (the
/// publish's fence): a run whose marker was reaped stops, since another
/// compact may have deleted this batch's outputs as old orphans meanwhile.
pub(super) fn persist_batch(
    repo: &mut RepoWriter<'_>,
    session: &str,
    sources: &HashSet<PackId>,
) -> Result<BatchPersisted> {
    let mut kept_from: Option<HashSet<PackId>> = None;
    for attempt in 1..=HEAD_CREATE_ATTEMPTS {
        match repo.persist_maintenance()? {
            MaintenanceWrite::Written if kept_from.is_none() => {
                return Ok(BatchPersisted::default());
            }
            MaintenanceWrite::Written => {
                let named = repo
                    .chunk_index()
                    .iter()
                    .filter(|(_, e)| sources.contains(&e.pack_id))
                    .map(|(_, e)| e.pack_id)
                    .collect();
                return Ok(BatchPersisted { named, kept_from });
            }
            MaintenanceWrite::Moved if attempt < HEAD_CREATE_ATTEMPTS => {
                repo.host_env()
                    .clock
                    .sleep(retry_delay(session, attempt + 1));
                let (dropped, kept) = repo.rebase_relocations(sources)?;
                kept_from = Some(kept);
                debug!(
                    attempt,
                    dropped,
                    "the index head moved; the repack batch is rebased onto the latest head"
                );
            }
            MaintenanceWrite::Moved => {}
        }
    }
    Err(VykarError::IndexHeadContention {
        detail: format!(
            "another writer created the index head on each of {HEAD_CREATE_ATTEMPTS} attempts \
             at a repack batch; retry the compact"
        ),
    })
}

/// What persisting one repack batch left for its deletes.
#[derive(Default)]
pub(super) struct BatchPersisted {
    /// Sources the written index still names after a rebase: not deleted.
    pub(super) named: HashSet<PackId>,
    /// After a rebase, the sources at least one relocation was re-applied
    /// from (`None` without a rebase).
    pub(super) kept_from: Option<HashSet<PackId>>,
}

/// The sources of a batch whose delete this run takes credit for in its
/// stats: all without a rebase (`None`). After a rebase another compact may
/// have repacked and deleted some first; a source counts only when it still
/// exists before the delete and, unless it is empty, kept a relocation of
/// this run (its chunks were not all moved by the other compact). One
/// EXISTS per source of a rebased batch.
pub(super) fn credited_sources(
    storage: &dyn StorageBackend,
    sources: &[&PackAnalysis],
    kept_from: Option<&HashSet<PackId>>,
) -> Option<HashSet<PackId>> {
    let kept_from = kept_from?;
    Some(
        sources
            .iter()
            .filter(|a| a.live_entries.is_empty() || kept_from.contains(&a.pack_id))
            .filter(|a| storage.exists(&a.storage_key).unwrap_or(true))
            .map(|a| a.pack_id)
            .collect(),
    )
}

fn select_analyses_by_cap(
    analyses: &[PackAnalysis],
    max_repack_size: Option<u64>,
) -> Vec<&PackAnalysis> {
    let mut selected = Vec::new();
    let mut total = 0u64;

    for analysis in analyses {
        if let Some(cap) = max_repack_size
            && total >= cap
        {
            break;
        }
        selected.push(analysis);
        total = total.saturating_add(analysis.total_bytes);
    }

    selected
}

/// Delete repacked source packs: one batch request where the backend has
/// one, else (or if the batch fails) one `delete` per pack, so every outcome
/// is attributed to its pack exactly as without the batch. Returns the first
/// per-pack error.
pub(super) fn delete_sources(
    storage: &dyn StorageBackend,
    sources: &[&PackAnalysis],
    stats: &mut CompactStats,
    deleted: &mut HashSet<PackId>,
    credit: Option<&HashSet<PackId>>,
) -> Option<VykarError> {
    let mut record = |analysis: &PackAnalysis, stats: &mut CompactStats| {
        let credited = credit.is_none_or(|c| c.contains(&analysis.pack_id));
        record_deleted(analysis, stats, deleted, credited);
    };
    if sources.is_empty() {
        return None;
    }
    let keys: Vec<String> = sources.iter().map(|a| a.storage_key.clone()).collect();
    if let Some(batch) = storage.batch_delete() {
        match batch.delete_keys(&keys, vykar_storage::BatchDeleteScope::KeysOnly) {
            Ok(()) => {
                for analysis in sources {
                    record(analysis, stats);
                }
                return None;
            }
            Err(e) => warn!(
                "compact: batch delete of {} source pack(s) failed ({e}); deleting one by one",
                keys.len()
            ),
        }
    }
    let mut first_err = None;
    for analysis in sources {
        match storage.delete(&analysis.storage_key) {
            Ok(()) => record(analysis, stats),
            Err(err) => {
                warn!(
                    "Failed to delete repacked source pack {}: {err}",
                    analysis.pack_id
                );
                first_err.get_or_insert(err);
            }
        }
    }
    first_err
}

/// Stats for one deleted source pack.
/// `credited`: the delete is this run's work (see [`credited_sources`]).
/// A repacked source is counted here, at its delete, not when its blobs
/// were copied.
fn record_deleted(
    analysis: &PackAnalysis,
    stats: &mut CompactStats,
    deleted: &mut HashSet<PackId>,
    credited: bool,
) {
    deleted.insert(analysis.pack_id);
    if !credited {
        return;
    }
    if !analysis.live_entries.is_empty() {
        stats.packs_repacked += 1;
    }
    if analysis.live_entries.is_empty() {
        stats.packs_deleted_empty += 1;
        stats.space_freed += analysis.total_bytes;
    } else {
        stats.space_freed += analysis.dead_bytes;
    }
}
