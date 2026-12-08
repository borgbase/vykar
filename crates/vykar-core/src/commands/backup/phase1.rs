//! Phase 1 of a backup run (`upload_prepared` calls it): the write session,
//! command dumps, the walk and every pack upload, ending with the packed
//! snapshot that Phase 2 commits.

use std::collections::HashSet;
use std::sync::Arc;

use tracing::{debug, info, warn};

use super::instrument::{BackupInstrumentation, PipelineTimings};
use super::{
    BackupProgressEvent, BackupRequest, DatalessTally, ListingWriter, Prepared, command_dump,
    emit_progress, pipeline, source,
};
use crate::commands::list::{
    LISTING_BATCH_CHUNKS, LISTING_BATCH_STORED_BYTES, for_each_item_by_chunk, load_snapshot_meta,
};
use crate::config::VykarConfig;
use crate::repo::control::{CancelToken, EventSink};
use crate::repo::file_cache::{FileCache, ParentReuseBuilder, ParentReuseIndex, ParentReuseRoot};
use crate::repo::format::{ObjectType, pack_object_with_context};
use crate::repo::manifest::SnapshotEntry;
use crate::repo::sessions;
use crate::repo::{Repo, TreeChunkSource, WriteSession};
use crate::snapshot::{SnapshotMeta, SnapshotStats};
use vykar_types::error::{Result, VykarError};
use vykar_types::snapshot_id::SnapshotId;

/// What Phase 1 hands to Phase 2 and to the final report.
pub(super) struct Phase1Output {
    pub(super) snapshot_entry: SnapshotEntry,
    pub(super) snapshot_packed: Vec<u8>,
    pub(super) new_file_cache: FileCache,
    pub(super) stats: SnapshotStats,
    pub(super) instrumentation: BackupInstrumentation,
}

/// Phase 1: prepare the write session `ws` (begun with the backup's options:
/// per-session `pending_index`, upload limits, staging, so command dumps
/// already run under the backup's upload limits), run command dumps and the
/// walk, and upload every pack. Returns the packed snapshot for
/// Phase 2.
#[allow(clippy::too_many_arguments)]
pub(super) fn phase1_upload(
    repo: &mut Repo,
    ws: &mut WriteSession,
    config: &VykarConfig,
    req: &BackupRequest<'_>,
    prepared: &Prepared<'_>,
    num_workers: usize,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    dataless: &mut DatalessTally,
    marker: Option<Arc<sessions::SessionMarker>>,
) -> Result<Phase1Output> {
    let env = repo.host_env().clone();
    let clock = Arc::clone(&env.clock);
    let phase1_start = clock.monotonic();
    let _span = tracing::debug_span!("backup_phase1").entered();
    let snapshot_name = req.snapshot_name;
    let source_paths = req.source_paths;
    let source_label = req.source_label;
    let exclude_if_present = req.exclude_if_present;
    let one_file_system = req.one_file_system;
    let git_ignore = req.git_ignore;
    let compression = req.compression;
    let command_dumps = req.command_dumps;
    // Verbose per-file events only make sense when there is a sink to receive them.
    let verbose = req.verbose && progress.is_some();
    let xattrs_enabled = prepared.xattrs_enabled;
    let exclude_patterns: &[String] = &prepared.exclude_patterns;
    let resolved_sources: &[source::ResolvedSource] = &prepared.resolved_sources;

    // Existing repositories bypass YAML validation and may store odd
    // parameters from before FastCDC 5, or anything at all if `config` was
    // tampered with (it is unauthenticated). Check before any upload or dump
    // execution, while retaining the normal session cleanup on failure.
    // Do not reject these in `Repo::open`: restore must remain usable.
    repo.config()
        .chunker_params
        .validate_stored()
        .map_err(|e| {
            VykarError::Config(format!(
                "cannot back up with stored repository chunker parameters: {e}; \
             changing YAML does not change stored parameters. Existing snapshots \
             can still be restored; initialize a new repository with even \
             chunker sizes for future backups"
            ))
        })?;

    // Check snapshot name is unique (best-effort, re-checked at commit).
    if repo.manifest().find_snapshot(snapshot_name).is_some() {
        return Err(VykarError::SnapshotAlreadyExists(snapshot_name.into()));
    }

    if let Some(m) = &marker {
        ws.attach_session_marker(Arc::clone(m));
    }

    // Recover chunk→pack mappings from a previous interrupted session.
    match ws.recover_pending_index(repo, cancel) {
        Ok(recovery) => {
            if recovery.recovered_chunks > 0 {
                info!(
                    recovered_chunks = recovery.recovered_chunks,
                    sessions = recovery.recovered_sessions.len(),
                    "recovered pending index from interrupted session"
                );
            }
            // The recovered packs are as old as the session's start must be
            // for compact's horizon and the commit rule (the pack-age
            // term).
            if let (Some(age), Some(m)) = (recovery.oldest_pack_age, &marker) {
                m.pull_back(age);
                info!(
                    age_secs = age.as_secs(),
                    "recovered journal packs pull the session start back"
                );
            }
        }
        Err(e) => {
            warn!("failed to recover pending index: {e}");
        }
    }

    // Invalidate file cache sections whose anchor snapshot no longer exists.
    {
        let snapshot_ids: HashSet<SnapshotId> =
            repo.manifest().snapshots.iter().map(|s| s.id).collect();
        let invalidated = repo
            .file_cache_mut()
            .invalidate_missing_snapshots(&|id| snapshot_ids.contains(id));
        if !invalidated.is_empty() {
            info!(
                invalidated = invalidated.len(),
                "invalidated file cache sections for deleted snapshots"
            );
            repo.note_file_cache_dropped(invalidated);
            repo.mark_file_cache_dirty();
        }
    }

    // Set up read cache + write cache sections for filesystem sources.
    let canonical_roots: Vec<String> = resolved_sources
        .iter()
        .map(|s| s.abs_source_str.clone())
        .collect();
    let mut parent_reuse_index: Option<ParentReuseIndex> = None;
    if !source_paths.is_empty() {
        let section_valid = repo
            .file_cache_mut()
            .activate_for_walk_roots(&canonical_roots);

        if section_valid {
            info!(
                source_label,
                "file cache: section valid, using cached metadata"
            );
        } else if let Some(reason) = repo.file_cache().diagnose_sections(&canonical_roots) {
            info!(source_label, reason = %reason, "file cache: section invalid, cold start");
        }

        if !section_valid {
            // Cold start: build parent reuse index from latest matching
            // snapshot. Its listing is read a bounded batch of tree chunks
            // at a time and each item handed to the incremental builder, so
            // neither the listing's bytes nor a Vec<Item> is held whole.
            let latest = repo
                .manifest()
                .snapshots
                .iter()
                .filter(|s| source_paths_match(&s.source_paths, source_paths))
                .max_by_key(|s| s.time);
            if let Some(parent_entry) = latest {
                let parent_name = parent_entry.name.clone();
                let parent_roots: Vec<ParentReuseRoot> = resolved_sources
                    .iter()
                    .map(|s| s.parent_reuse_root())
                    .collect();
                let mut builder = ParentReuseBuilder::new(parent_roots);
                let stream_result = load_snapshot_meta(repo, &parent_name).and_then(|meta| {
                    for_each_item_by_chunk(
                        repo,
                        &meta.item_ptrs,
                        TreeChunkSource::CacheFirst,
                        LISTING_BATCH_CHUNKS,
                        LISTING_BATCH_STORED_BYTES,
                        cancel,
                        |item| {
                            builder.push(item);
                            Ok(())
                        },
                    )
                });
                match stream_result {
                    Ok(_) => {
                        parent_reuse_index = builder.finish();
                        if parent_reuse_index.is_some() {
                            info!(
                                parent = parent_name,
                                "built parent reuse index for cold-start fallback"
                            );
                        } else {
                            debug!(
                                parent = parent_name,
                                "parent snapshot lacks ctime on filesystem files, skipping parent fallback"
                            );
                        }
                    }
                    Err(e) => {
                        debug!(
                            parent = parent_name,
                            error = %e,
                            "failed to load parent snapshot for reuse index"
                        );
                    }
                }
            } else {
                info!(
                    source_label,
                    "no parent snapshot found for cold-start fallback"
                );
            }
        }
    }

    // Workers confirm dedup hits against the session's table themselves.
    let prefilter = ws.dedup_prefilter();

    let time_start = clock.now_utc();
    let mut stats = SnapshotStats::default();
    let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), compression);
    let mut new_file_cache = FileCache::new();

    // Prepare write cache: the loaded sections' sizes pre-size the
    // retained-hit lists (see `begin_sections`).
    if !source_paths.is_empty() {
        let capacity_hints: Vec<usize> = canonical_roots
            .iter()
            .map(|root| repo.file_cache().section_len(root))
            .collect();
        new_file_cache.begin_sections(&canonical_roots, &capacity_hints);
    }

    // Execute command dumps before walking filesystem.
    let walk_start = clock.monotonic();
    command_dump::process_command_dumps(
        repo,
        ws,
        command_dumps,
        compression,
        &mut listing,
        &mut stats,
        progress,
        cancel,
        time_start,
    )?;

    let pipeline_depth = config.limits.effective_pipeline_depth();
    let pipeline_buffer_bytes = config.limits.pipeline_buffer_for_workers(num_workers);

    let mut pipeline_timings: Option<PipelineTimings> = None;
    if !source_paths.is_empty() {
        // Locked: the walk thread looks files up in the loaded cache while
        // the consumer writes re-read files over their loaded entries (see
        // `FileCache::insert_reread`). A failed walk leaves it partly
        // written over; a failed backup never saves the file cache.
        let file_cache_snapshot = std::sync::RwLock::new(repo.take_file_cache());
        let crypto = std::sync::Arc::clone(repo.crypto());
        // Fixed whatever the pipeline budget: segment seams are chunk
        // boundaries, and streamed reads need no segment to fit the budget.
        let segment_size = config.limits.segment_size_bytes() as u64;

        let pipeline_ctx = pipeline::PipelineCtx {
            sources: resolved_sources,
            exclude_patterns,
            exclude_if_present,
            one_file_system,
            git_ignore,
            xattrs_enabled,
            file_cache: &file_cache_snapshot,
            crypto: &crypto,
            compression,
            num_workers,
            readahead_depth: pipeline_depth,
            segment_size,
            pipeline_buffer_bytes,
            prefilter: prefilter.as_ref(),
            cancel,
            verbose,
            parent_reuse_index: parent_reuse_index.as_ref(),
        };
        let mut pipeline_bufs = pipeline::PipelineBuffers {
            listing: &mut listing,
            stats: &mut stats,
            new_file_cache: &mut new_file_cache,
            dataless,
        };
        let pipeline_result =
            pipeline::run_parallel_pipeline(repo, ws, &pipeline_ctx, &mut pipeline_bufs, progress);
        // Always restore before propagating — keeps repo.file_cache valid
        // for commit-time merge.
        repo.restore_file_cache(
            file_cache_snapshot
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        pipeline_timings = Some(pipeline_result?);
    }
    let walk = clock.elapsed(walk_start);
    // The walk was the last reader of the loaded cache's sections for
    // these roots. Move them into the write cache now: during the walk
    // the write cache recorded only the path hashes of exact hits and of
    // re-read files written over their loaded entries, so keeping those
    // loaded entries (and dropping the rest) completes it without a second
    // full table. Doing it here instead of at commit also means the old
    // and new caches are never both resident while the commit allocates
    // its buffers. What is saved does not change
    // (see `absorb_read_sections`): `begin_sections` created a
    // write-cache section for every root, so `commit_finalize`
    // overwrites each moved key via `merge_section`, and a failed backup
    // never saves the file cache (see the Phase 1 abort path in `upload_prepared`).
    if !source_paths.is_empty() {
        let carried = new_file_cache.absorb_read_sections(repo.file_cache_mut());
        debug!(
            carried,
            "moved unchanged and re-read entries of the loaded file cache into the new one"
        );
    }

    // Bail before committing if shutdown was requested during the walk.
    cancel.check()?;

    let listing = listing.finish(repo, ws)?;

    // Seal partial packs and wait for every upload here, before the commit
    // is protected, so Phase 2 is only the index/snapshot writes. The final
    // journal write overlaps the protection; the commit's own flush
    // joins it (and retries it inline if it failed) before anything
    // else, and long before the journal is deleted.
    emit_progress(
        progress,
        BackupProgressEvent::CommitStage {
            stage: "upload packs",
        },
    );
    let flush_start = clock.monotonic();
    ws.flush_packs_journal_in_background(repo)?;
    let final_flush = clock.elapsed(flush_start);
    let instrumentation = BackupInstrumentation {
        threads: num_workers,
        phase1: clock.elapsed(phase1_start),
        walk,
        final_flush,
        pipeline: pipeline_timings,
        write: ws.write_metrics(),
        memory: ws.memory.snapshot(),
    };
    instrumentation.emit(&stats);
    cancel.check()?;

    let time_end = clock.now_utc();

    // Build snapshot metadata.
    let hostname = config
        .hostname_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| env.host.short_hostname());
    let username = std::env::var("USER").unwrap_or_else(|_| "unknown".into());

    let snapshot_meta = SnapshotMeta {
        name: snapshot_name.to_string(),
        hostname: hostname.clone(),
        username,
        time: time_start,
        time_end,
        chunker_params: repo.config().chunker_params.clone(),
        comment: String::new(),
        item_ptrs: listing.item_ptrs,
        stats: stats.clone(),
        source_label: source_label.to_string(),
        source_paths: source_paths.to_vec(),
        label: String::new(),
        ext: listing.ext,
        format_version: listing.format_version,
    };

    // Generate snapshot ID and pack the blob (but DO NOT write to storage yet).
    // Writing snapshots/<id> is deferred to Phase 2 (commit barrier).
    let snapshot_id = SnapshotId::generate();

    // Finalize the write cache section with the snapshot ID.
    if !source_paths.is_empty() {
        new_file_cache.finalize_sections(snapshot_id);
    }
    let meta_bytes = rmp_serde::to_vec(&snapshot_meta)?;
    let snapshot_packed = pack_object_with_context(
        ObjectType::SnapshotMeta,
        snapshot_id.as_bytes(),
        &meta_bytes,
        repo.crypto().as_ref(),
    )?;

    let snapshot_entry = SnapshotEntry {
        name: snapshot_name.to_string(),
        id: snapshot_id,
        time: time_start,
        source_label: source_label.to_string(),
        label: String::new(),
        source_paths: source_paths.to_vec(),
        hostname,
    };

    Ok(Phase1Output {
        snapshot_entry,
        snapshot_packed,
        new_file_cache,
        stats,
        instrumentation,
    })
}

/// Order-independent comparison of source path lists.
fn source_paths_match(a: &[String], b: &[String]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut sorted_a: Vec<&str> = a.iter().map(|s| s.as_str()).collect();
    let mut sorted_b: Vec<&str> = b.iter().map(|s| s.as_str()).collect();
    sorted_a.sort();
    sorted_b.sort();
    sorted_a == sorted_b
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_paths_match_order_independent() {
        let a = vec!["/b".to_string(), "/a".to_string()];
        let b = vec!["/a".to_string(), "/b".to_string()];
        assert!(source_paths_match(&a, &b));
    }

    #[test]
    fn source_paths_match_different_lengths() {
        let a = vec!["/a".to_string()];
        let b = vec!["/a".to_string(), "/b".to_string()];
        assert!(!source_paths_match(&a, &b));
    }

    #[test]
    fn source_paths_match_empty_vs_nonempty() {
        let a: Vec<String> = vec![];
        let b = vec!["/a".to_string()];
        assert!(!source_paths_match(&a, &b));
    }

    #[test]
    fn source_paths_match_both_empty() {
        let a: Vec<String> = vec![];
        let b: Vec<String> = vec![];
        assert!(source_paths_match(&a, &b));
    }

    #[test]
    fn source_paths_match_identical_order() {
        let a = vec!["/a".to_string(), "/b".to_string()];
        let b = vec!["/a".to_string(), "/b".to_string()];
        assert!(source_paths_match(&a, &b));
    }
}
