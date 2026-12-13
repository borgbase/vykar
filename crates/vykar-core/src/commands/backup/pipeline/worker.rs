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

use super::super::chunk_process::classify_chunk;
use super::super::drift::{ReadPlan, open_checked, read_range_drift_checked};
use super::super::instrument::StageClock;
use super::super::walk::{WalkEntry, into_lossy_string, streams_whole_file};
use super::ProcessedEntry;
use crate::repo::WorkerChunk;

/// Hands one part of a streamed read to the consumer; Err once the
/// consumer is gone.
pub(super) type PartSink<'a> = &'a mut dyn FnMut(ProcessedEntry) -> Result<()>;

/// Least pipeline charge of one streamed part: roughly what a buffered part
/// costs besides a packed buffer (the part's `ProcessedEntry` and its
/// one-element chunk Vec with allocator overhead; pinned by a test). A
/// chunk already stored keeps nothing else resident, but its part still
/// waits in the consumer's reorder buffer, so read-ahead through a
/// deduplicated large file stays bounded by the budget too. Never above
/// the largest packed chunk (the smallest allowed `max_size` is 1024), so
/// the head rules of `MemoryBudget::acquire_stream` are unchanged.
pub(super) const STREAM_PART_MIN_CHARGE: usize = 1024;

/// Bytes a classified chunk keeps resident until the consumer commits it:
/// the packed buffer of a new chunk; nothing beyond its part for a hit.
fn resident_bytes(chunk: &WorkerChunk) -> usize {
    match chunk {
        WorkerChunk::Prepared(prepared) => prepared.packed.capacity(),
        WorkerChunk::Existing(_) => 0,
    }
}

/// Where a streamed read sits in its file: one segment of a segmented file,
/// or a whole file streamed as its only segment.
struct StreamPos {
    /// Present for segment 0 only; travels with the read's first message.
    item: Option<crate::snapshot::item::Item>,
    abs_path: Arc<str>,
    segment_index: usize,
    num_segments: usize,
}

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
    stream_wait_clock: &'a StageClock,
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

    /// Streamed read of entry `seq`: open `abs_path` (drift-checked
    /// against the walk's `metadata`), read `plan`, and hand every chunk to
    /// `send_part` as soon as it is classified, charged to the budget by
    /// what it keeps resident, at least [`STREAM_PART_MIN_CHARGE`]
    /// ([`MemoryBudget::acquire_stream`], which may wait; the wait and the
    /// send are added to `stream_wait_clock`). The first part carries the
    /// item and, for segment 0, the pre-read metadata. Returns the closing
    /// message (no chunks), built only once the post-read drift check
    /// passed.
    ///
    /// A drift found after parts were sent leaves those chunks committed;
    /// the consumer then drops the file like a segmented file whose later
    /// segment drifted (`segmentation::skip_large_file`): its staged reuse
    /// and stats are taken back and the stored chunks stay unreferenced
    /// until a compact sweeps them.
    fn read_streamed(
        &self,
        seq: usize,
        abs_path: &Path,
        metadata: &fs::MetadataSummary,
        plan: ReadPlan,
        pos: StreamPos,
        send_part: PartSink<'_>,
    ) -> Result<ProcessedEntry> {
        let StreamPos {
            item,
            abs_path: path_str,
            segment_index,
            num_segments,
        } = pos;
        let (mut source, pre_meta) = open_checked(abs_path, metadata)?;
        // Taken by the first message, whichever it is.
        let mut head = Some((item, (segment_index == 0).then_some(pre_meta)));
        let message = |head: &mut Option<_>, chunks, acquired_bytes, last_part| {
            let first_part = head.is_some();
            let (item, pre_meta) = head.take().unwrap_or((None, None));
            ProcessedEntry::FileSegment {
                item,
                abs_path: Arc::clone(&path_str),
                pre_meta,
                chunks,
                acquired_bytes,
                segment_index,
                num_segments,
                first_part,
                last_part,
            }
        };
        read_range_drift_checked(
            &mut source,
            &path_str,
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
                )?;
                self.transform_clock.add(start.elapsed());
                let charge = resident_bytes(&classified).max(STREAM_PART_MIN_CHARGE);
                debug_assert!(
                    charge
                        <= super::max_packed_chunk(self.compression, self.chunker_config.max_size),
                    "part charge {charge} above the largest packed chunk",
                );
                let wait = Instant::now();
                self.budget.acquire_stream(seq, charge)?;
                let sent = send_part(message(&mut head, vec![classified], charge, false));
                self.stream_wait_clock.add(wait.elapsed());
                sent
            },
        )?;
        Ok(message(&mut head, Vec::new(), 0, true))
    }
}

/// Process a single walk entry (sequence index `seq`) in a parallel worker
/// thread.
///
/// Soft I/O / drift errors are converted into `Skipped` / `SegmentSkipped`
/// variants in-line. Each `WalkEntry` arm destructures `abs_path` once,
/// runs the read through `ChunkJob`, which borrows it, and then either
/// constructs the success variant or the skip variant.
///
/// A file of up to
/// [`STREAM_MIN_FILE_BYTES`](super::super::walk::STREAM_MIN_FILE_BYTES) is
/// read whole into one `ProcessedFile`; its budget bytes were pre-acquired
/// by the walk thread (`pre_acquired_bytes`, wrapped in a [`PipelineGuard`]
/// for error safety).
/// A segment, or a larger file, is streamed: its chunks go to `send_part`
/// as they are produced, each charged to the budget here, and the returned
/// `FileSegment` only closes the read (a larger file travels as segment 0
/// of 1). A soft error in a streamed read becomes `SegmentSkipped` at any
/// segment index; the consumer drops the file if parts of it were
/// already committed, then drains the rest.
///
/// Time spent hashing, compressing and encrypting chunks is added to
/// `transform_clock`; time a streamed read waits for budget or sends parts,
/// to `stream_wait_clock`.
#[allow(clippy::too_many_arguments)]
pub(super) fn process_file_worker(
    seq: usize,
    entry: WalkEntry,
    chunk_hasher: &ChunkHasher,
    crypto: &dyn CryptoEngine,
    compression: Compression,
    chunker_config: &ChunkerParams,
    budget: &MemoryBudget,
    pre_acquired_bytes: usize,
    prefilter: Option<&DedupPrefilter>,
    transform_clock: &StageClock,
    stream_wait_clock: &StageClock,
    send_part: PartSink<'_>,
) -> Result<ProcessedEntry> {
    let job = ChunkJob {
        chunk_hasher,
        crypto,
        compression,
        chunker_config,
        budget,
        prefilter,
        transform_clock,
        stream_wait_clock,
    };
    match entry {
        WalkEntry::File {
            item,
            abs_path,
            metadata,
            file_size,
        } if streams_whole_file(file_size) => {
            // Nothing was pre-acquired for a streamed file.
            debug_assert_eq!(pre_acquired_bytes, 0, "the walk charged a streamed read");
            drop(PipelineGuard::from_pre_acquired(budget, pre_acquired_bytes));
            let path: Arc<str> = Arc::from(abs_path.to_string_lossy());
            let pos = StreamPos {
                item: Some(item),
                abs_path: Arc::clone(&path),
                segment_index: 0,
                num_segments: 1,
            };
            let work =
                job.read_streamed(seq, &abs_path, &metadata, ReadPlan::Chunked, pos, send_part);
            streamed_outcome(work, path, 0, 1)
        }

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
            // skipped and the consumer drops the file (its committed chunks
            // stay unreferenced).
            debug_assert_eq!(pre_acquired_bytes, 0, "the walk charged a streamed read");
            drop(PipelineGuard::from_pre_acquired(budget, pre_acquired_bytes));
            let path: Arc<str> = Arc::from(abs_path.to_string_lossy());
            let pos = StreamPos {
                item,
                abs_path: Arc::clone(&path),
                segment_index,
                num_segments,
            };
            let work = job.read_streamed(
                seq,
                &abs_path,
                &metadata,
                ReadPlan::Segment { offset, len },
                pos,
                send_part,
            );
            streamed_outcome(work, path, segment_index, num_segments)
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

/// The closing message of a streamed read, or its soft error as
/// `SegmentSkipped`.
fn streamed_outcome(
    work: Result<ProcessedEntry>,
    path: Arc<str>,
    segment_index: usize,
    num_segments: usize,
) -> Result<ProcessedEntry> {
    match work {
        Err(e) if e.is_soft_file_error() => {
            let reason = super::super::skip_reason(&e);
            warn!(
                path = %path,
                segment_index,
                error = %e,
                "skipping streamed file in pipeline (soft error)"
            );
            Ok(ProcessedEntry::SegmentSkipped {
                segment_index,
                num_segments,
                path,
                reason,
            })
        }
        other => other,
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

        WalkEntry::SkippedDataless { kind } => ProcessedEntry::DatalessSkipped { kind },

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

    #[test]
    fn min_part_charge_covers_a_part() {
        assert!(
            std::mem::size_of::<ProcessedEntry>() + std::mem::size_of::<WorkerChunk>()
                <= STREAM_PART_MIN_CHARGE
        );
    }
}
