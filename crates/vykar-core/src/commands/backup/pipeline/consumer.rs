//! Per-entry handling of the consumer stage.
//!
//! The orchestrator's receive loop ([`super::drive`]) hands each `ProcessedEntry`
//! to [`EntryDrain::handle`] once the reorder buffer has restored it to walk
//! order. `EntryDrain` owns everything that happens per entry: skip
//! warnings and error counts, the drain of a skipped streamed file's
//! remaining segments, the per-source dataless counts, and the commit path.
//! For a committed entry it commits pack-bound chunks via
//! `process_worker_chunks`, advances the segmented-file state machine
//! (delegating to [`super::segmentation`]), and hands each finished file to
//! the per-file epilogue (`commit::finish_file`), which updates stats /
//! file-cache, appends the entry to the listing and surfaces progress events.
//! Releases budget bytes once chunks are committed so the walker can
//! proceed. Receiving, cancellation, reordering and poisoning the budget on
//! an error stay in the orchestrator.

use std::sync::RwLock;

use crate::index::table::DedupPrefilter;
use crate::repo::control::EventSink;
use crate::repo::file_cache::FileCache;
use crate::repo::memory_budget::MemoryBudget;
use crate::repo::{Repo, WriteSession};
use crate::snapshot::SnapshotStats;
use vykar_types::error::{Result, VykarError};

use super::super::commit::{
    FileCaches, FileKind, FileOutcome, commit_cache_hit, finish_file, process_worker_chunks,
    start_file,
};
use super::super::walk::DatalessKind;
use super::super::{
    BackupProgressEvent, DatalessTally, emit_dataless_summary, emit_progress, emit_stats_progress,
    emit_warning,
};
use super::segmentation::{
    LargeFileAccum, skip_large_file, validate_segment_accum, validate_segment_part,
};
use super::{PipelineBuffers, PipelineCtx, ProcessedEntry};
use crate::snapshot::listing_writer::ListingWriter;

/// The consumer's per-entry handling, in walk order: the borrowed context
/// of the run plus the state carried from one entry to the next.
pub(super) struct EntryDrain<'a> {
    repo: &'a Repo,
    ws: &'a mut WriteSession,
    stats: &'a mut SnapshotStats,
    new_file_cache: &'a mut FileCache,
    old_file_cache: &'a RwLock<FileCache>,
    listing: &'a mut ListingWriter,
    progress: Option<&'a dyn EventSink<BackupProgressEvent>>,
    memory: &'a MemoryBudget,
    prefilter: Option<&'a DedupPrefilter>,
    verbose: bool,
    /// Run-level tally of unreachable cloud-only content.
    dataless: &'a mut DatalessTally,
    /// The segmented file being committed, from its first part to its last.
    large_file_accum: Option<LargeFileAccum>,
    /// After a streamed file is skipped, its remaining segments are drained silently.
    segments_to_skip: usize,
    /// Per-source running totals of unreachable cloud-only content: files
    /// with no parent-reuse hit, and directories that could not be listed.
    /// Reset on SourceStarted; flushed as summary warnings on SourceFinished.
    dataless_files: u64,
    dataless_dirs: u64,
}

impl<'a> EntryDrain<'a> {
    pub(super) fn new(
        repo: &'a Repo,
        ws: &'a mut WriteSession,
        ctx: &PipelineCtx<'a>,
        bufs: &'a mut PipelineBuffers<'_>,
        progress: Option<&'a dyn EventSink<BackupProgressEvent>>,
        memory: &'a MemoryBudget,
    ) -> Self {
        Self {
            repo,
            ws,
            stats: bufs.stats,
            new_file_cache: bufs.new_file_cache,
            old_file_cache: ctx.file_cache,
            listing: bufs.listing,
            progress,
            memory,
            prefilter: ctx.prefilter,
            verbose: ctx.verbose,
            dataless: bufs.dataless,
            large_file_accum: None,
            segments_to_skip: 0,
            dataless_files: 0,
            dataless_dirs: 0,
        }
    }

    /// The write session, for readings taken while the drain holds it.
    pub(super) fn session(&self) -> &WriteSession {
        self.ws
    }

    /// Handle the entry with sequence index `seq`, the next in walk order.
    /// An error is fatal to the run; the caller poisons the budget.
    pub(super) fn handle(&mut self, seq: usize, result: Result<ProcessedEntry>) -> Result<()> {
        // Draining remaining segments of a skipped file: release
        // their parts, count their closing messages.
        if self.segments_to_skip > 0 {
            // An error here is fatal like any other (see `run_worker`):
            // workers send soft read errors as `SegmentSkipped`.
            let result = result?;
            if let ProcessedEntry::FileSegment {
                acquired_bytes,
                last_part,
                ..
            } = result
            {
                self.memory.release_stream(seq, acquired_bytes);
                if !last_part {
                    return Ok(());
                }
            }
            // SegmentSkipped holds nothing.
            self.segments_to_skip -= 1;
            return Ok(());
        }

        let entry = match result {
            Ok(entry) => entry,
            Err(e) => {
                // Workers turn soft read errors into `Skipped` /
                // `SegmentSkipped`, so every error that reaches this
                // arm is fatal.
                debug_assert!(
                    !e.is_soft_file_error(),
                    "soft worker error sent as WorkerErr: {e}"
                );
                return Err(e);
            }
        };

        match entry {
            ProcessedEntry::Skipped { path, reason } => {
                self.stats.errors += 1;
                emit_warning(self.progress, format!("skipping file '{path}': {reason}"));
            }
            ProcessedEntry::WalkSkip { path, reason } => {
                self.stats.errors += 1;
                emit_warning(self.progress, format!("skipping entry '{path}': {reason}"));
            }
            ProcessedEntry::DatalessSkipped { kind } => {
                // Walker already emitted a tracing::debug! with the
                // path; the consumer just bumps the per-source count
                // so the SourceFinished arm can flush the summary, plus
                // the run-level tally for the final report.
                match kind {
                    DatalessKind::File => {
                        self.dataless_files += 1;
                        self.dataless.files += 1;
                    }
                    DatalessKind::Directory => {
                        self.dataless_dirs += 1;
                        self.dataless.dirs += 1;
                    }
                }
            }
            ProcessedEntry::UnsupportedSkipped { path, file_type } => {
                // Warn-only: name the path + type so the omission is
                // visible, but do NOT touch stats.errors / is_partial.
                // These entries carry no recoverable data in vykar's
                // model (no ItemType for them), so an omission is a
                // warning, not a failure (cf. tar's "socket ignored",
                // rsync's "skipping non-regular file"). Note: borg and
                // restic DO model device nodes/FIFOs natively — vykar
                // does not, so this is the narrower skip precedent.
                emit_warning(
                    self.progress,
                    format!("skipping unsupported {file_type}: '{path}'"),
                );
            }
            ProcessedEntry::SegmentSkipped {
                segment_index,
                num_segments,
                path,
                reason,
            } => {
                let committed = self
                    .large_file_accum
                    .as_ref()
                    .is_some_and(|accum| accum.abs_path == path);
                if !committed {
                    // Nothing committed yet — simple count + drain.
                    self.stats.errors += 1;
                    emit_warning(self.progress, format!("skipping file '{path}': {reason}"));
                    self.segments_to_skip = num_segments.saturating_sub(segment_index + 1);
                } else {
                    // Parts of the file are committed: drop the file.
                    self.segments_to_skip = skip_large_file(
                        self.ws,
                        self.stats,
                        &mut self.large_file_accum,
                        self.progress,
                        segment_index,
                        &reason,
                    );
                }
            }

            ProcessedEntry::ProcessedFile {
                mut item,
                abs_path,
                pre_meta,
                chunks,
                acquired_bytes,
            } => {
                let dedup_before = start_file(self.progress, self.stats, &item.path, false);

                process_worker_chunks(
                    self.repo,
                    self.ws,
                    &mut item,
                    chunks,
                    self.stats,
                    self.prefilter,
                )?;

                // Release budget bytes now that chunks are committed.
                self.memory.release_pipeline(acquired_bytes);

                finish_file(
                    self.repo,
                    self.ws,
                    self.stats,
                    self.listing,
                    self.progress,
                    self.verbose,
                    FileOutcome {
                        item,
                        dedup_before,
                        kind: FileKind::Read {
                            abs_path: &abs_path,
                            pre_meta,
                            caches: FileCaches {
                                old: self.old_file_cache,
                                new: self.new_file_cache,
                            },
                        },
                    },
                )?;
            }

            ProcessedEntry::FileSegment {
                item,
                abs_path,
                pre_meta,
                chunks,
                acquired_bytes,
                segment_index,
                num_segments,
                first_part,
                last_part,
            } => {
                if first_part {
                    // Segment 0 announces the file before validation consumes `item`.
                    let dedup_before = match (segment_index, item.as_ref()) {
                        (0, Some(it)) => start_file(self.progress, self.stats, &it.path, false),
                        _ => 0,
                    };

                    validate_segment_accum(
                        &mut self.large_file_accum,
                        item,
                        abs_path,
                        pre_meta,
                        segment_index,
                        num_segments,
                        dedup_before,
                        self.ws,
                        self.stats,
                    )?;
                } else {
                    validate_segment_part(&self.large_file_accum, &abs_path, segment_index)?;
                }

                // Process chunks via shared helper.
                let accum = self.large_file_accum.as_mut().ok_or_else(|| {
                    VykarError::Other(
                        "BUG: large_file_accum missing after segment validation".into(),
                    )
                })?;
                process_worker_chunks(
                    self.repo,
                    self.ws,
                    &mut accum.item,
                    chunks,
                    self.stats,
                    self.prefilter,
                )?;
                self.memory.release_stream(seq, acquired_bytes);

                if !last_part {
                    return Ok(());
                }
                if segment_index < num_segments - 1 {
                    emit_stats_progress(self.progress, self.stats, None);
                }

                if segment_index == num_segments - 1 {
                    // Last segment: finalize.
                    let LargeFileAccum {
                        item,
                        abs_path,
                        metadata,
                        txn,
                        ..
                    } = self.large_file_accum.take().ok_or_else(|| {
                        VykarError::Other(
                            "BUG: large_file_accum missing at segment finalization".into(),
                        )
                    })?;

                    // All segments landed: keep the file's staged reuse.
                    let dedup_before = txn.commit(self.ws);

                    // Segment 0's pre_meta is canonical: it matches the chunks
                    // committed across all segments.
                    finish_file(
                        self.repo,
                        self.ws,
                        self.stats,
                        self.listing,
                        self.progress,
                        self.verbose,
                        FileOutcome {
                            item,
                            dedup_before,
                            kind: FileKind::Read {
                                abs_path: &abs_path,
                                pre_meta: metadata,
                                caches: FileCaches {
                                    old: self.old_file_cache,
                                    new: self.new_file_cache,
                                },
                            },
                        },
                    )?;
                }
            }

            ProcessedEntry::CacheHit {
                mut item,
                abs_path,
                metadata,
                cached_refs,
                retained,
            } => {
                let dedup_before = start_file(self.progress, self.stats, &item.path, true);

                commit_cache_hit(self.repo, self.ws, &mut item, &cached_refs, self.stats)?;

                finish_file(
                    self.repo,
                    self.ws,
                    self.stats,
                    self.listing,
                    self.progress,
                    self.verbose,
                    FileOutcome {
                        item,
                        dedup_before,
                        kind: FileKind::CacheHit {
                            abs_path: &abs_path,
                            metadata,
                            cached_refs,
                            retained,
                            caches: FileCaches {
                                old: self.old_file_cache,
                                new: self.new_file_cache,
                            },
                        },
                    },
                )?;
            }

            ProcessedEntry::NonFile { item } => {
                self.listing.push(self.repo, self.ws, &item)?;
            }

            ProcessedEntry::SourceStarted { path, root } => {
                // Reset the per-source dataless counts at the source boundary.
                self.dataless_files = 0;
                self.dataless_dirs = 0;
                self.listing.begin_segment(self.repo, self.ws, root)?;
                emit_progress(
                    self.progress,
                    BackupProgressEvent::SourceStarted { source_path: path },
                );
            }

            ProcessedEntry::SourceFinished { path } => {
                // Flush the per-source dataless counts as one summary.
                if self.dataless_files > 0 || self.dataless_dirs > 0 {
                    emit_dataless_summary(self.progress, self.dataless_files, self.dataless_dirs);
                    self.dataless_files = 0;
                    self.dataless_dirs = 0;
                }
                emit_progress(
                    self.progress,
                    BackupProgressEvent::SourceFinished { source_path: path },
                );
            }
        }

        Ok(())
    }

    /// End of a run that consumed every entry: fail if a segmented file
    /// is still incomplete.
    pub(super) fn finish(self) -> Result<()> {
        if let Some(accum) = &self.large_file_accum {
            return Err(VykarError::Other(format!(
                "incomplete segmented file '{}': received {}/{} segments",
                accum.abs_path, accum.next_expected_index, accum.num_segments,
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::Compression;

    /// A fatal worker error for a later segment of a file whose earlier
    /// segment was skipped must end the run, not count as a drained segment.
    #[test]
    fn worker_error_while_draining_skipped_segments_is_fatal() {
        let (repo, mut ws) = crate::testutil::test_repo_with_session();
        let mut stats = SnapshotStats::default();
        let mut new_file_cache = FileCache::new();
        let old_file_cache = RwLock::new(FileCache::new());
        let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
        let mut dataless = DatalessTally::default();
        let memory = MemoryBudget::for_pipeline(1024);
        let mut drain = EntryDrain {
            repo: &repo,
            ws: &mut ws,
            stats: &mut stats,
            new_file_cache: &mut new_file_cache,
            old_file_cache: &old_file_cache,
            listing: &mut listing,
            progress: None,
            memory: &memory,
            prefilter: None,
            verbose: false,
            dataless: &mut dataless,
            large_file_accum: None,
            segments_to_skip: 0,
            dataless_files: 0,
            dataless_dirs: 0,
        };

        // Segment 0 of 3 skipped: segments 1 and 2 are drained.
        drain
            .handle(
                0,
                Ok(ProcessedEntry::SegmentSkipped {
                    segment_index: 0,
                    num_segments: 3,
                    path: "/src/large".into(),
                    reason: "read failed".into(),
                }),
            )
            .unwrap();
        assert_eq!(drain.segments_to_skip, 2);

        let err = drain
            .handle(1, Err(VykarError::Other("worker panicked".into())))
            .unwrap_err();
        assert!(
            matches!(&err, VykarError::Other(m) if m == "worker panicked"),
            "{err}"
        );
        assert_eq!(
            drain.segments_to_skip, 2,
            "the error must not count as a drained segment"
        );
    }
}
