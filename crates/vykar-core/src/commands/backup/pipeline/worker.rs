//! Per-entry worker stage: chunking, hashing, classification, encryption.
//!
//! `process_file_worker` is invoked from worker threads for each `WalkEntry`
//! the walker emits. It opens the file, runs FastCDC chunking (or a single
//! whole-file read for sub-min-chunk files), hashes each chunk, classifies
//! it via the dedup filter, and packages the result as a `ProcessedEntry`
//! for the consumer. Soft I/O / drift errors are converted into
//! `Skipped` / `SegmentSkipped` variants here so the consumer can count
//! them without aborting the whole backup.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use tracing::warn;

use crate::compress::Compression;
use crate::index::table::DedupPrefilter;
use crate::platform::fs;
use crate::repo::ChunkerParams;
use vykar_crypto::CryptoEngine;
use vykar_types::chunk_id::{ChunkHasher, ChunkId};
use vykar_types::error::{Result, VykarError};

use crate::repo::memory_budget::{MemoryBudget, PipelineGuard};

use super::super::chunk_process::{WorkerChunk, classify_chunk};
use super::super::drift::{ReadPlan, open_checked, read_range_drift_checked};
use super::super::instrument::StageClock;
use super::super::walk::{WalkEntry, into_lossy_string};
use super::ProcessedEntry;

/// Estimate the number of chunks a file will produce, for pre-sizing Vecs.
fn estimate_chunk_count(data_len: u64, avg_chunk_size: u32) -> usize {
    if avg_chunk_size == 0 {
        return 1;
    }
    let est = (data_len / avg_chunk_size as u64).saturating_add(1);
    est.min(4096) as usize
}

/// What a file read needs from the backup: borrowed, so building it per
/// entry copies a few pointers and nothing per chunk.
struct ChunkJob<'a> {
    chunk_hasher: &'a ChunkHasher,
    crypto: &'a dyn CryptoEngine,
    compression: Compression,
    chunker_config: &'a ChunkerParams,
    budget: &'a MemoryBudget,
    prefilter: Option<&'a DedupPrefilter>,
    transform_clock: &'a StageClock,
}

/// The metadata at open, the classified chunks, and the pipeline bytes the
/// result now owns.
type ReadChunks = (fs::MetadataSummary, Vec<WorkerChunk>, usize);

impl ChunkJob<'_> {
    /// Open `abs_path` (drift-checked against the walk's `metadata`), read
    /// the range `plan` picks from the opened file's metadata (with a chunk
    /// capacity hint), and hash and classify each chunk. The pre-acquired
    /// budget is released if this fails.
    fn read_file(
        &self,
        abs_path: &Path,
        metadata: &fs::MetadataSummary,
        pre_acquired_bytes: usize,
        plan: impl FnOnce(&fs::MetadataSummary) -> (ReadPlan, usize),
    ) -> Result<ReadChunks> {
        // Budget was pre-acquired by the walk thread. Wrap in a guard for
        // error safety — if we `?`-bail, the guard drops and releases bytes.
        let guard = PipelineGuard::from_pre_acquired(self.budget, pre_acquired_bytes);
        let (mut source, pre_meta) = open_checked(abs_path, metadata)?;
        let (plan, capacity) = plan(&pre_meta);
        let mut worker_chunks = Vec::with_capacity(capacity);
        read_range_drift_checked(
            &mut source,
            &abs_path.to_string_lossy(),
            &pre_meta,
            plan,
            self.chunker_config,
            |data| {
                let start = Instant::now();
                let chunk_id = ChunkId::compute(self.chunk_hasher, &data);
                let classified = classify_chunk(
                    chunk_id,
                    data,
                    self.prefilter,
                    self.compression,
                    self.crypto,
                );
                self.transform_clock.add(start.elapsed());
                worker_chunks.push(classified?);
                Ok(())
            },
        )?;
        let acquired_bytes = guard.defuse();
        Ok((pre_meta, worker_chunks, acquired_bytes))
    }
}

/// Process a single walk entry in a parallel worker thread.
///
/// Soft I/O / drift errors are converted into `Skipped` / `SegmentSkipped`
/// variants in-line. Each `WalkEntry` arm destructures `abs_path` once,
/// runs the read through `ChunkJob::read_file`, which borrows it, and then
/// either constructs the success variant or the skip variant — eliminating
/// the upfront clone the previous wrapper needed.
///
/// For segment N>0 the orchestrator drops the file (its staged reuse and stats)
/// before draining the rest, so soft errors are converted at any segment
/// index.
///
/// Budget bytes are pre-acquired by the walk thread; `pre_acquired_bytes`
/// is wrapped in a [`PipelineGuard`] for error safety (auto-release on `?` bail).
/// Time spent hashing, compressing and encrypting chunks is added to
/// `transform_clock`.
#[allow(clippy::too_many_arguments)]
pub(super) fn process_file_worker(
    entry: WalkEntry,
    chunk_hasher: &ChunkHasher,
    crypto: &dyn CryptoEngine,
    compression: Compression,
    chunker_config: &ChunkerParams,
    budget: &MemoryBudget,
    pre_acquired_bytes: usize,
    prefilter: Option<&DedupPrefilter>,
    transform_clock: &StageClock,
) -> Result<ProcessedEntry> {
    let job = ChunkJob {
        chunk_hasher,
        crypto,
        compression,
        chunker_config,
        budget,
        prefilter,
        transform_clock,
    };
    match entry {
        WalkEntry::File {
            item,
            abs_path,
            metadata,
            file_size: _,
        } => {
            // Open via the real OS path (may be non-UTF-8 on Unix); the lossy
            // string is only the cache key / display form, built after the read.
            let work = job.read_file(&abs_path, &metadata, pre_acquired_bytes, |pre_meta| {
                // Small file (< min_chunk_size): read whole, single chunk.
                if pre_meta.size < chunker_config.min_size as u64 {
                    (ReadPlan::Whole, 1)
                } else {
                    (
                        ReadPlan::Chunked,
                        estimate_chunk_count(pre_meta.size, chunker_config.avg_size),
                    )
                }
            });
            let abs_path = into_lossy_string(abs_path);

            match work {
                Ok((pre_meta, chunks, acquired_bytes)) => Ok(ProcessedEntry::ProcessedFile {
                    item,
                    abs_path,
                    pre_meta,
                    chunks,
                    acquired_bytes,
                }),
                Err(e) if e.is_soft_file_error() => {
                    let reason = super::super::skip_reason(&e);
                    warn!(path = %abs_path, error = %e, "skipping file in pipeline (soft error)");
                    Ok(ProcessedEntry::Skipped {
                        path: abs_path,
                        reason,
                    })
                }
                Err(e) => Err(e),
            }
        }

        WalkEntry::FileSegment {
            item,
            abs_path,
            metadata,
            segment_index,
            num_segments,
            offset,
            len,
        } => {
            // Segmented reads are a plan driven by walk-time size
            // (`num_segments`/`offset`/`len`). Any drift — before or
            // during the read — invalidates the plan, so the segment is
            // skipped and the consumer rolls back its siblings.
            let work = job.read_file(&abs_path, &metadata, pre_acquired_bytes, |_| {
                (
                    ReadPlan::Segment { offset, len },
                    estimate_chunk_count(len, chunker_config.avg_size),
                )
            });
            let abs_path: Arc<str> = Arc::from(abs_path.to_string_lossy());

            match work {
                Ok((pre_meta, chunks, acquired_bytes)) => Ok(ProcessedEntry::FileSegment {
                    item,
                    abs_path,
                    // Only segment 0's pre_meta is consumed downstream.
                    pre_meta: (segment_index == 0).then_some(pre_meta),
                    chunks,
                    acquired_bytes,
                    segment_index,
                    num_segments,
                }),
                Err(e) if e.is_soft_file_error() => {
                    let reason = super::super::skip_reason(&e);
                    warn!(
                        path = %abs_path,
                        segment_index,
                        error = %e,
                        "skipping segmented file in pipeline (soft error)"
                    );
                    Ok(ProcessedEntry::SegmentSkipped {
                        segment_index,
                        num_segments,
                        path: abs_path,
                        reason,
                    })
                }
                Err(e) => Err(e),
            }
        }

        // The walk thread converts these itself; kept for completeness.
        other => match into_processed_without_read(other) {
            Ok(processed) => Ok(processed),
            Err(_) => Err(VykarError::Other(
                "internal: file entry not handled by worker".into(),
            )),
        },
    }
}

/// Convert a walk entry that needs no file read (cache hit, non-file item,
/// walk-time skip, source marker) straight into its `ProcessedEntry`.
///
/// Returns the entry unchanged as `Err` for `File` / `FileSegment`, which
/// need a worker. Used by both the worker and the walk thread, which sends
/// these entries to the consumer in batches without a worker hop.
#[allow(clippy::result_large_err)] // `Err` hands the entry back unchanged; same size as `Ok`.
pub(super) fn into_processed_without_read(
    entry: WalkEntry,
) -> std::result::Result<ProcessedEntry, WalkEntry> {
    Ok(match entry {
        e @ (WalkEntry::File { .. } | WalkEntry::FileSegment { .. }) => return Err(e),

        WalkEntry::CacheHit {
            item,
            abs_path,
            metadata,
            cached_refs,
            retained,
        } => ProcessedEntry::CacheHit {
            item,
            abs_path,
            metadata,
            cached_refs,
            retained,
        },

        WalkEntry::NonFile { item } => ProcessedEntry::NonFile { item },

        WalkEntry::Skipped { path, reason } => ProcessedEntry::WalkSkip { path, reason },

        WalkEntry::SkippedDataless { path, kind } => ProcessedEntry::DatalessSkipped { path, kind },

        WalkEntry::SkippedUnsupported { path, file_type } => {
            ProcessedEntry::UnsupportedSkipped { path, file_type }
        }

        WalkEntry::SourceStarted { path, root } => ProcessedEntry::SourceStarted { path, root },

        WalkEntry::SourceFinished { path } => ProcessedEntry::SourceFinished { path },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_chunk_count_basic() {
        // 10 MiB file, 128 KiB avg → ~80 chunks + 1
        assert_eq!(estimate_chunk_count(10 * 1024 * 1024, 128 * 1024), 81);
    }

    #[test]
    fn estimate_chunk_count_zero_avg() {
        assert_eq!(estimate_chunk_count(1024, 0), 1);
    }

    #[test]
    fn estimate_chunk_count_zero_data() {
        assert_eq!(estimate_chunk_count(0, 128 * 1024), 1);
    }

    #[test]
    fn estimate_chunk_count_clamps_large() {
        // u64::MAX should clamp to 4096
        assert_eq!(estimate_chunk_count(u64::MAX, 1), 4096);
    }
}
