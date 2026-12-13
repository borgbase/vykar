//! Parallel file processing pipeline (crossbeam-channel).
//!
//! Walk → bounded work channel → N worker threads → bounded result channel
//! → reorder buffer → sequential consumer. Entries that need no file read
//! (cache hits, non-file items, skips) skip the workers. The walk thread
//! sends them to the consumer in batches on a walk channel of their own.
//! The consumer stops taking from it while `MAX_BUFFERED_WALK_ENTRIES`
//! batched entries wait in its reorder buffer.
//!
//! This file is the orchestrator: it owns the `thread::scope`, the channels,
//! the write session's `MemoryBudget` for this run, and the consumer's
//! receive loop (`drive`) with its reorder buffer, which hands each entry in
//! walk order to the consumer. The three stage-specific submodules are:
//! - [`worker`] — chunking / hashing / encryption per file or segment.
//! - [`consumer`] — per-entry handling: skips and the skip-drain, pack write, item stream, file cache, stats.
//! - [`segmentation`] — large-file segmentation state machine (accumulator + skip of a partly committed file) used by the consumer.
//!
//! Each stage's busy and blocked time is summed into `PipelineTimings`,
//! which also reports them as shares of the run (`PipelineUtilization`).

use std::collections::{BTreeMap, VecDeque};
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::compress::Compression;
use crate::index::table::DedupPrefilter;
use crate::platform::fs;
use crate::repo::control::{CancelToken, EventSink};
use crate::repo::file_cache::{CachedChunks, FileCache, ParentReuseIndex, RetainedHit};
use crate::repo::memory_budget::MemoryBudget;
use crate::repo::{Repo, WriteSession};
use crate::snapshot::SnapshotStats;
use vykar_crypto::CryptoEngine;
use vykar_types::error::{Result, VykarError};

use super::BackupProgressEvent;
use super::instrument::{PipelineClocks, PipelineTimings};
use super::source::ResolvedSource;
use super::walk::{DatalessKind, WalkEntry, WalkOptions, build_walk_iter, reserve_budget};
use crate::repo::WorkerChunk;
use crate::snapshot::listing_writer::ListingWriter;

mod consumer;
mod segmentation;
#[cfg(test)]
pub(super) mod test_support;
mod worker;

// ---------------------------------------------------------------------------
// Channel message types
// ---------------------------------------------------------------------------

/// Result from a parallel worker.
pub(super) enum ProcessedEntry {
    /// Small/medium file: chunks classified by xor filter (hash-only or fully transformed).
    ProcessedFile {
        item: crate::snapshot::item::Item,
        abs_path: String,
        /// Pre-read fstat taken in the worker. Replaces walk-time `metadata`
        /// for item/cache fields so drift-checked values flow to disk.
        pre_meta: fs::MetadataSummary,
        chunks: Vec<WorkerChunk>,
        /// Pipeline bytes acquired from the MemoryBudget; consumer must release after committing.
        acquired_bytes: usize,
    },
    /// A part of a streamed read: one segment of a large file, or a whole
    /// file above `STREAM_MIN_FILE_BYTES` (as segment 0 of 1). The worker
    /// sends each chunk as a part (`PipelineResult::Part`) as soon as it is
    /// classified, then a closing part without chunks (`last_part`) once
    /// the read passed its drift check.
    FileSegment {
        /// Only present on the first part of segment 0.
        item: Option<crate::snapshot::item::Item>,
        abs_path: Arc<str>,
        /// Pre-read fstat from segment 0's worker — the canonical meta that
        /// populates the final item fields. Only on the first part of
        /// segment 0; `None` on continuations (each
        /// segment's worker already verified its own `pre_meta` against the
        /// walker's metadata, so by transitivity every segment agrees).
        pre_meta: Option<fs::MetadataSummary>,
        chunks: Vec<WorkerChunk>,
        /// Streamed bytes this part holds (`MemoryBudget::acquire_stream`).
        acquired_bytes: usize,
        segment_index: usize,
        num_segments: usize,
        /// The segment's first message: opens the segment.
        first_part: bool,
        /// The segment's closing message: its read passed the drift check.
        last_part: bool,
    },
    /// File cache hit — consumer just records the reuse.
    CacheHit {
        item: crate::snapshot::item::Item,
        abs_path: String,
        metadata: fs::MetadataSummary,
        cached_refs: CachedChunks,
        /// Set for exact local-cache hits (see `RetainedHit`).
        retained: Option<RetainedHit>,
    },
    /// Non-file item (directory, symlink, zero-size file).
    NonFile {
        item: crate::snapshot::item::Item,
    },
    /// A file skipped due to a soft error (e.g. permission denied, not found,
    /// EIO, Windows cloud-file or locked-file failure, or drift detected
    /// between walk and open / during read). No data was committed for this
    /// file.
    Skipped {
        path: String,
        /// Pre-formatted reason (avoids carrying `VykarError` across threads).
        reason: String,
    },
    /// Cloud-only (macOS `FileProvider`) content skipped at walk time: either a
    /// dataless placeholder file with no cache / parent-reuse match (no I/O was
    /// performed — no hydration, no read), or a dataless directory whose
    /// listing could not be materialized, in which case its whole subtree is
    /// absent. Counted into per-source running totals and surfaced as a single
    /// end-of-source summary warning; never counted as an error.
    DatalessSkipped {
        kind: DatalessKind,
    },
    /// An entry whose file type vykar can't represent (socket, FIFO,
    /// block/character device), skipped at walk time. The consumer emits a
    /// per-entry warn-only message naming the path and type; unlike
    /// `Skipped`/`WalkSkip` this does **not** increment `stats.errors` or mark
    /// the backup partial.
    UnsupportedSkipped {
        path: String,
        file_type: &'static str,
    },
    /// The walker reported a soft error before it could materialize an
    /// `Item` (e.g. directory-iteration `EACCES`, Windows unsupported
    /// reparse tag, cloud-file unavailable, locked file held by another
    /// process). Carries the failing path and
    /// pre-formatted reason so the consumer can emit a path-bearing
    /// warning.
    WalkSkip {
        path: String,
        reason: String,
    },
    /// A streamed read (a segment, or a streamed whole file) was skipped.
    ///
    /// Parts of this segment or earlier segments may already be committed —
    /// the consumer then drops the partly committed file
    /// (`segmentation::skip_large_file`).
    /// `segment_index` + `num_segments` together
    /// drive the drain count for the skipped remainder.
    SegmentSkipped {
        segment_index: usize,
        num_segments: usize,
        path: Arc<str>,
        reason: String,
    },
    SourceStarted {
        path: String,
        /// Listing segment root (see `WalkEntry::SourceStarted`).
        root: Vec<u8>,
    },
    SourceFinished {
        path: String,
    },
}

/// A worker's message to the consumer, on the result channel.
///
/// Every message carries a sequence index for reordering. The consumer
/// always takes these, whatever it holds (see [`MAX_BUFFERED_WALK_ENTRIES`]).
enum PipelineResult {
    /// Successful processing — `(seq_idx, entry)`.
    Ok(usize, Box<ProcessedEntry>),
    /// A part of a streamed read that does not close it — `(seq_idx,
    /// part)`. The consumer takes it as soon as `seq_idx` is the next
    /// entry, before the entry's closing `Ok`/`WorkerErr`.
    Part(usize, Box<ProcessedEntry>),
    /// Worker error — `(seq_idx, error)`. Delivered in order via the
    /// reorder buffer so earlier successes are committed first.
    WorkerErr(usize, VykarError),
}

/// The walk thread's message to the consumer, on the walk channel.
enum WalkResult {
    /// Consecutive entries converted by the walk thread itself (cache hits,
    /// non-file items, walk-time skips, source markers) — `(first_seq_idx,
    /// entries)`, covering `first_seq_idx..first_seq_idx + entries.len()`.
    /// Skipping the worker hop for these avoids two channel crossings per
    /// entry, which dominate an incremental backup where nearly every file
    /// is a cache hit.
    Batch(usize, Vec<ProcessedEntry>),
    /// Walk-thread error — no index, triggers immediate fail-fast.
    WalkErr(VykarError),
}

/// What [`Inbox::recv`] returns.
enum Received {
    Worker(PipelineResult),
    Walk(WalkResult),
}

/// Maximum entries per [`WalkResult::Batch`]. Bounds the consumer's wait
/// for the first entry of a batch and, with the two constants below, the
/// walk-ahead of entries that need no read.
const WALK_BATCH_CAP: usize = 128;

/// Capacity of the walk channel, in batches.
const WALK_BATCH_CHANNEL_CAP: usize = 16;

/// Walk-ahead bound. The consumer takes no walk batch while its reorder
/// buffer holds this many entries of walk batches it has not begun to
/// drain (they wait behind an earlier entry: a file still with a worker).
/// The walk then blocks once the walk channel is full. At most
/// `MAX_BUFFERED_WALK_ENTRIES + WALK_BATCH_CAP - 1` entries sit in the
/// reorder buffer (the last batch taken may overshoot),
/// `WALK_BATCH_CHANNEL_CAP * WALK_BATCH_CAP` in the channel and
/// `WALK_BATCH_CAP` in the walk's blocked send: at most 10,495 entries
/// converted by the walk are held ahead of the consumer, whatever the size
/// of the tree (the stat thread's lookahead of up to 1024 walk events,
/// `STAT_CHANNEL_DEPTH`, comes on top). Counted in entries, not batches,
/// so the one-entry batches of a full backup (a directory between two
/// files) cannot fill it with little data and stall the walk.
/// architecture.md (backup pipeline, item 1) quotes these values.
///
/// Worker results and streamed parts are not counted and are always
/// taken; why holding batches back cannot deadlock, also when a worker
/// panics, is on `ReorderBuffer::takes_walk_batches`.
///
/// Measured with 8192 on a changed incremental backup (4 workers, 114k
/// files): peak RssAnon −17 MiB against the same build without the bound,
/// wall unchanged; unchanged and full backups flat. A prototype without
/// the streamed pipeline measured −18 MiB there, −32 MiB at 454k files and
/// −27 MiB on REST at 40 ms RTT, for +1.4..1.9 % wall.
const MAX_BUFFERED_WALK_ENTRIES: usize = 8192;

/// A reorder-buffer slot: one worker result or one walk-thread batch.
enum PendingSlot {
    One(std::result::Result<Box<ProcessedEntry>, VykarError>),
    Batch(Vec<ProcessedEntry>),
}

/// Reorders out-of-order pipeline results back into walk (sequence) order.
///
/// Every sequence index is covered by exactly one slot: a single worker
/// result, or a position inside a batch keyed by its first index.
struct ReorderBuffer {
    next_expected: usize,
    pending: BTreeMap<usize, PendingSlot>,
    /// Parts of streamed reads, per sequence index, in arrival order (one
    /// worker sends them in read order on one channel). They come out
    /// before the closing slot of their index.
    parts: BTreeMap<usize, VecDeque<ProcessedEntry>>,
    /// Remaining entries of the batch being drained; the next one has
    /// sequence index `next_expected`.
    current: std::vec::IntoIter<ProcessedEntry>,
    /// Entries of the walk batches in `pending`: received, not begun.
    /// Bounded by [`MAX_BUFFERED_WALK_ENTRIES`] (see `takes_walk_batches`).
    walk_entries: usize,
    /// End of the last walk batch inserted: walk batches arrive in
    /// sequence order (one walk thread, one FIFO channel), which the hold
    /// relies on (see `takes_walk_batches`).
    walk_end: usize,
}

impl ReorderBuffer {
    fn new() -> Self {
        Self {
            next_expected: 0,
            pending: BTreeMap::new(),
            parts: BTreeMap::new(),
            current: Vec::new().into_iter(),
            walk_entries: 0,
            walk_end: 0,
        }
    }

    fn insert_one(
        &mut self,
        idx: usize,
        result: std::result::Result<Box<ProcessedEntry>, VykarError>,
    ) {
        let prev = self.pending.insert(idx, PendingSlot::One(result));
        debug_assert!(prev.is_none(), "duplicate sequence index {idx}");
    }

    fn insert_batch(&mut self, first_idx: usize, entries: Vec<ProcessedEntry>) {
        if !entries.is_empty() {
            debug_assert!(
                first_idx >= self.walk_end,
                "walk batch {first_idx} out of order (previous ended at {})",
                self.walk_end,
            );
            self.walk_end = first_idx + entries.len();
            self.walk_entries += entries.len();
            let prev = self.pending.insert(first_idx, PendingSlot::Batch(entries));
            debug_assert!(prev.is_none(), "duplicate sequence index {first_idx}");
        }
    }

    fn insert_part(&mut self, idx: usize, part: ProcessedEntry) {
        self.parts.entry(idx).or_default().push_back(part);
    }

    /// Take one message from the inbox: results, parts and batches go into
    /// the buffer; a walk error is returned (fatal; it bypasses the buffer).
    fn accept(&mut self, msg: Received) -> Result<()> {
        match msg {
            Received::Worker(PipelineResult::Ok(idx, entry)) => self.insert_one(idx, Ok(entry)),
            Received::Worker(PipelineResult::Part(idx, part)) => self.insert_part(idx, *part),
            Received::Worker(PipelineResult::WorkerErr(idx, e)) => self.insert_one(idx, Err(e)),
            Received::Walk(WalkResult::Batch(first_idx, entries)) => {
                self.insert_batch(first_idx, entries);
            }
            Received::Walk(WalkResult::WalkErr(e)) => {
                // Soft I/O errors reach the consumer as skip entries
                // (`WalkEntry::Skipped`). The walk has stopped by the time it
                // sends a `WalkErr`, so continuing would commit a snapshot
                // missing everything after this point.
                debug_assert!(
                    !e.is_soft_file_error(),
                    "soft walk error sent as WalkErr: {e}"
                );
                return Err(e);
            }
        }
        Ok(())
    }

    /// Err if a received entry was never handed out: a run that ended with
    /// entries here (waiting behind one that never arrived) would otherwise
    /// save a snapshot without them.
    fn ensure_drained(&self) -> Result<()> {
        if self.pending.is_empty() && self.parts.is_empty() && self.current.len() == 0 {
            Ok(())
        } else {
            Err(VykarError::Other(format!(
                "backup pipeline ended before entry {} arrived",
                self.next_expected,
            )))
        }
    }

    /// Next result in sequence order with its sequence index, or `None` if
    /// it has not arrived yet. A part does not advance the sequence.
    fn pop_ready(&mut self) -> Option<(usize, std::result::Result<ProcessedEntry, VykarError>)> {
        loop {
            let idx = self.next_expected;
            if let Some(entry) = self.current.next() {
                self.next_expected += 1;
                return Some((idx, Ok(entry)));
            }
            if let Some(queue) = self.parts.get_mut(&idx)
                && let Some(part) = queue.pop_front()
            {
                if queue.is_empty() {
                    self.parts.remove(&idx);
                }
                return Some((idx, Ok(part)));
            }
            match self.pending.remove(&idx)? {
                PendingSlot::One(result) => {
                    self.next_expected += 1;
                    return Some((idx, result.map(|entry| *entry)));
                }
                PendingSlot::Batch(entries) => {
                    self.walk_entries -= entries.len();
                    self.current = entries.into_iter();
                }
            }
        }
    }

    /// Whether the consumer may take another walk batch. Holding batches
    /// back cannot deadlock. While held, some received batch k waits in
    /// `pending` with first(k) > h (h = `next_expected`; `current` is empty
    /// and `pop_ready` found nothing for h). Walk batches leave the one walk
    /// thread in sequence order on one FIFO channel (checked in
    /// `insert_batch`), so no batch still in the channel, and not the walk's
    /// open batch, covers h, and a received batch covering h would have
    /// been drained. So h is a work item, sent to the workers before batch k
    /// began. Its worker always progresses (the head rules of
    /// `MemoryBudget::acquire_stream`), and its messages, also the
    /// `WorkerErr` of a panic (`run_worker`), come on the result channel,
    /// which `Inbox::recv` always takes.
    fn takes_walk_batches(&self) -> bool {
        self.walk_entries < MAX_BUFFERED_WALK_ENTRIES
    }
}

/// The consumer's two receivers, and the budget whose pipeline head it
/// sets. Dropping it unblocks a worker in a result send and the walk in a
/// batch send.
struct Inbox<'a> {
    results: crossbeam_channel::Receiver<PipelineResult>,
    walk: crossbeam_channel::Receiver<WalkResult>,
    results_open: bool,
    walk_open: bool,
    memory: &'a MemoryBudget,
    /// The head last set; saves the budget's lock while it is unchanged.
    head: Option<usize>,
}

impl<'a> Inbox<'a> {
    fn new(
        results: crossbeam_channel::Receiver<PipelineResult>,
        walk: crossbeam_channel::Receiver<WalkResult>,
        memory: &'a MemoryBudget,
    ) -> Self {
        Self {
            results,
            walk,
            results_open: true,
            walk_open: true,
            memory,
            head: None,
        }
    }

    /// The next message, or `None` once both channels are closed and empty.
    /// Marks `reorder.next_expected` as the pipeline head first: the
    /// consumer waits only here, so the entry it waits for is never held
    /// back by read-ahead behind it (`MemoryBudget::acquire_stream`). While
    /// `reorder` holds walk batches back
    /// ([`ReorderBuffer::takes_walk_batches`], which says why that cannot
    /// deadlock) only worker messages are taken, as long as any worker is
    /// left. A closed channel is not polled again.
    fn recv(&mut self, reorder: &ReorderBuffer) -> Option<Received> {
        let next = reorder.next_expected;
        if self.head != Some(next) {
            self.memory.set_pipeline_head(next);
            self.head = Some(next);
        }
        let take_walk = reorder.takes_walk_batches();
        loop {
            // With no worker left nothing can release held batches, and the
            // walk has ended (workers exit only after the work channel
            // closes), so the walk channel holds a finite rest: take it.
            let walk = self.walk_open && (take_walk || !self.results_open);
            match (self.results_open, walk) {
                (false, false) => return None,
                (true, false) => match self.results.recv() {
                    Ok(m) => return Some(Received::Worker(m)),
                    Err(_) => self.results_open = false,
                },
                (false, true) => match self.walk.recv() {
                    Ok(m) => return Some(Received::Walk(m)),
                    Err(_) => self.walk_open = false,
                },
                (true, true) => crossbeam_channel::select! {
                    recv(self.results) -> m => match m {
                        Ok(m) => return Some(Received::Worker(m)),
                        Err(_) => self.results_open = false,
                    },
                    recv(self.walk) -> m => match m {
                        Ok(m) => return Some(Received::Walk(m)),
                        Err(_) => self.walk_open = false,
                    },
                },
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Public-to-`backup`-mod entry points
// ---------------------------------------------------------------------------

/// Immutable inputs to the parallel pipeline. Bundled so `run_parallel_pipeline`
/// and its walk/worker/consumer stages can thread them through without passing
/// 20+ individual arguments.
#[derive(Clone, Copy)]
pub(crate) struct PipelineCtx<'a> {
    pub sources: &'a [ResolvedSource],
    pub walk: WalkOptions<'a>,
    /// The loaded cache: looked up by the walk thread, written over by the
    /// consumer for re-read files (`FileCache::insert_reread`).
    pub file_cache: &'a RwLock<FileCache>,
    pub crypto: &'a Arc<dyn CryptoEngine>,
    pub compression: Compression,
    pub num_workers: usize,
    pub readahead_depth: usize,
    pub segment_size: u64,
    pub pipeline_buffer_bytes: usize,
    pub prefilter: Option<&'a DedupPrefilter>,
    pub cancel: &'a CancelToken,
    pub verbose: bool,
    pub parent_reuse_index: Option<&'a ParentReuseIndex>,
}

/// Mutable output buffers written by the pipeline's consumer stage.
pub(crate) struct PipelineBuffers<'a> {
    /// The snapshot's listing, written in walk order.
    pub listing: &'a mut ListingWriter,
    pub stats: &'a mut SnapshotStats,
    pub new_file_cache: &'a mut FileCache,
    /// Run-level tally of unreachable cloud-only content, accumulated across
    /// sources. Reported at the end of the run; never affects `is_partial`.
    pub dataless: &'a mut super::DatalessTally,
}

/// Run the parallel file processing pipeline using crossbeam-channel.
///
/// Walk → bounded work channel → N worker threads → bounded result channel
/// → reorder buffer → sequential consumer. Entries that need no file read
/// skip the workers: the walk thread sends them to the consumer in batches
/// on a walk channel of their own.
///
/// The walk flushes its open batch before it waits for budget or sends a
/// work item, so the budget cannot block the delivery of the entry the
/// consumer waits for, and batch indices stay contiguous.
///
/// Returns the run's timings, also logged at debug.
pub(crate) fn run_parallel_pipeline(
    repo: &Repo,
    ws: &mut WriteSession,
    ctx: &PipelineCtx<'_>,
    bufs: &mut PipelineBuffers<'_>,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
) -> Result<PipelineTimings> {
    let PipelineCtx {
        sources,
        walk,
        file_cache,
        crypto,
        compression,
        num_workers,
        readahead_depth,
        segment_size,
        pipeline_buffer_bytes,
        prefilter,
        cancel,
        verbose: _,
        parent_reuse_index,
    } = *ctx;
    debug_assert!(segment_size > 0, "segment_size must be non-zero");
    debug_assert!(num_workers > 0, "num_workers must be non-zero");
    let chunk_hasher = crypto.chunk_hasher();
    let chunker_config = repo.config().chunker_params.clone();
    let memory = Arc::clone(&ws.memory);
    let max_blob = max_packed_chunk(compression, chunker_config.max_size);
    memory.begin_pipeline(pipeline_buffer_bytes, max_blob);
    // Upload-bound backups (LendHalf, i.e. remote): hold a quarter of the
    // pipeline back (24 MiB at 4 workers, the value measured on REST/S3 at
    // 40 ms RTT). The head entry always moves (see
    // `MemoryBudget::acquire_stream`), so this throttles read-ahead only.
    // See `MemoryBudget::set_busy_lend`.
    memory.set_busy_lend(pipeline_buffer_bytes / 4);

    // Channel capacities.
    // work_cap: scheduling slack between walk and workers.
    // result_cap: reorder buffer headroom between workers and consumer.
    // The MemoryBudget enforces the byte-level memory cap on top of these.
    let work_cap = num_workers * 2;
    let result_cap = num_workers + readahead_depth;

    let clocks = PipelineClocks::default();
    let mut consumer_wall = Duration::ZERO;
    let mut consumer_recv_wait = Duration::ZERO;
    let mut consumer_cap_wait = Duration::ZERO;

    let result = std::thread::scope(|s| {
        // First, so it drops last: a consumer panic poisons the budget.
        let _poison_on_unwind = PoisonOnUnwind(&memory);

        // Stage A → B: walk thread sends pre-budgeted entries to workers.
        let (work_tx, work_rx) = crossbeam_channel::bounded::<(usize, WalkEntry, usize)>(work_cap);

        // Stage B → C: workers' results and streamed parts.
        let (result_tx, result_rx) = crossbeam_channel::bounded::<PipelineResult>(result_cap);

        // Stage A → C: the walk's batches of entries that need no read, and
        // its error. Separate from the result channel so the consumer can
        // hold batches back while it keeps taking worker results (see
        // MAX_BUFFERED_WALK_ENTRIES).
        let (walk_tx, walk_rx) = crossbeam_channel::bounded::<WalkResult>(WALK_BATCH_CHANNEL_CAP);

        // Reference so `move` closures capture `&MemoryBudget`, not the Arc.
        let budget_ref: &MemoryBudget = &memory;
        let clocks_ref = &clocks;

        // --- Stage A: Walk thread — iterate + acquire budget in walk order ---
        s.spawn(move || {
            let _span = tracing::debug_span!("backup_walk").entered();
            let walk_iter =
                build_walk_iter(sources, walk, file_cache, segment_size, parent_reuse_index);

            // Entries needing no file read are converted here and sent to
            // the consumer in batches. The open batch MUST be flushed before
            // any `reserve_budget` call (which can block) and before sending
            // a work item; also at walk end / on error. It may hold the entry
            // the consumer needs before it can release budget, and
            // `batch_start` plus position must be each entry's sequence
            // index, so a batch never spans a work item.
            let mut batch: Vec<ProcessedEntry> = Vec::new();
            let mut batch_start: usize = 0;
            // Capacity for the next batch: the previous batch's length. The
            // one-entry batches of a full backup (a directory between two
            // files) then hold one slot, not WALK_BATCH_CAP, while runs of
            // cache hits still get a full batch without reallocating.
            let mut last_batch_len: usize = 1;
            // Returns false if the consumer is gone.
            let flush = |batch: &mut Vec<ProcessedEntry>,
                         batch_start: usize,
                         last_batch_len: &mut usize|
             -> bool {
                if batch.is_empty() {
                    return true;
                }
                let entries = std::mem::take(batch);
                *last_batch_len = entries.len();
                let t = Instant::now();
                let sent = walk_tx.send(WalkResult::Batch(batch_start, entries));
                clocks_ref.walk_batch_wait.add(t.elapsed());
                sent.is_ok()
            };

            let mut seq_idx: usize = 0;
            for entry_result in walk_iter {
                if cancel.is_cancelled() {
                    break;
                }
                match entry_result {
                    Ok(entry) => {
                        let entry = match worker::into_processed_without_read(entry) {
                            Ok(processed) => {
                                if batch.is_empty() {
                                    batch_start = seq_idx;
                                    batch.reserve_exact(last_batch_len.clamp(1, WALK_BATCH_CAP));
                                }
                                // A batch never spans a work item.
                                debug_assert_eq!(
                                    seq_idx,
                                    batch_start + batch.len(),
                                    "walk batch not contiguous"
                                );
                                batch.push(processed);
                                seq_idx += 1;
                                if batch.len() >= WALK_BATCH_CAP
                                    && !flush(&mut batch, batch_start, &mut last_batch_len)
                                {
                                    return;
                                }
                                continue;
                            }
                            Err(entry) => entry,
                        };
                        if !flush(&mut batch, batch_start, &mut last_batch_len) {
                            return;
                        }
                        let t = Instant::now();
                        let reserved = reserve_budget(&entry, budget_ref);
                        clocks_ref.walk_budget_wait.add(t.elapsed());
                        let acquired = match reserved {
                            Ok(n) => n,
                            Err(_) => {
                                // Budget poisoned — stop walking. Consumer
                                // already knows about the error.
                                return;
                            }
                        };
                        let t = Instant::now();
                        let sent = work_tx.send((seq_idx, entry, acquired));
                        clocks_ref.walk_send_wait.add(t.elapsed());
                        if sent.is_err() {
                            // Workers/consumer gone — release budget and stop.
                            budget_ref.release_pipeline(acquired);
                            return;
                        }
                        seq_idx += 1;
                    }
                    Err(e) => {
                        // Walk error: fail-fast, no index needed. Deliver
                        // the entries walked before it first.
                        if flush(&mut batch, batch_start, &mut last_batch_len) {
                            let _ = walk_tx.send(WalkResult::WalkErr(e));
                        }
                        return;
                    }
                }
            }
            let _ = flush(&mut batch, batch_start, &mut last_batch_len);
            // work_tx and walk_tx drop here → workers drain remaining items
            // and exit; the walk channel closes once drained.
        });

        // --- Stage B: N worker threads ---
        // Drop originals after spawning so channels close when workers exit.
        for worker_idx in 0..num_workers {
            let rx = work_rx.clone();
            let tx = result_tx.clone();
            let chunker_cfg = chunker_config.clone();
            s.spawn(move || {
                let _span = tracing::debug_span!("backup_worker", worker = worker_idx).entered();
                run_worker(rx, tx, clocks_ref, |idx, entry, pre_acquired, send_part| {
                    worker::process_file_worker(
                        idx,
                        entry,
                        chunk_hasher,
                        &**crypto,
                        compression,
                        &chunker_cfg,
                        budget_ref,
                        pre_acquired,
                        prefilter,
                        &clocks_ref.worker_transform,
                        &clocks_ref.worker_stream_wait,
                        send_part,
                    )
                });
            });
        }
        // Drop originals — channels now close only when all clones drop.
        drop(work_rx);
        drop(result_tx);
        let mut inbox = Inbox::new(result_rx, walk_rx, budget_ref);

        // --- Stage C: Consumer with reorder buffer ---
        let mut reorder = ReorderBuffer::new();
        let consumer_span = tracing::debug_span!("backup_consumer").entered();
        let cap_wait_start = session_cap_wait(ws);
        let mut drain = consumer::EntryDrain::new(repo, ws, ctx, bufs, progress, budget_ref);
        let loop_start = Instant::now();
        let mut consume_err = drive(
            &mut inbox,
            &mut reorder,
            cancel,
            budget_ref,
            &mut consumer_recv_wait,
            |_| ControlFlow::Continue(()),
            |seq, result| drain.handle(seq, result),
        )
        .err();
        consumer_wall = loop_start.elapsed();
        consumer_cap_wait = session_cap_wait(drain.session()).saturating_sub(cap_wait_start);
        drop(consumer_span);

        // Drop the receivers: unblocks workers in a result send and the walk
        // in a batch send.
        drop(inbox);

        // Entries received but never handed out (waiting behind one that
        // never arrived) must not end in a snapshot. A cancelled run reports
        // `Interrupted` below instead.
        if consume_err.is_none()
            && !cancel.is_cancelled()
            && let Err(e) = reorder.ensure_drained()
        {
            consume_err = Some(e);
        }

        // Verify no in-progress segmented file was left incomplete.
        if consume_err.is_none()
            && let Err(e) = drain.finish()
        {
            consume_err = Some(e);
        }

        if let Some(e) = consume_err {
            return Err(e);
        }

        // The walk thread may have exited cleanly on shutdown without
        // the consumer ever seeing a message.  Catch that here.
        if cancel.is_cancelled() {
            return Err(VykarError::Interrupted);
        }

        Ok(())
    });
    // Every pipeline thread has ended; a completed run gave back every
    // charge.
    memory.end_pipeline(result.is_ok());

    let timings = PipelineTimings {
        workers: num_workers,
        wall: consumer_wall,
        consumer_busy: consumer_wall.saturating_sub(consumer_recv_wait),
        consumer_recv_wait,
        consumer_cap_wait,
        worker_busy: clocks.worker_busy.total(),
        worker_transform: clocks.worker_transform.total(),
        worker_stream_wait: clocks.worker_stream_wait.total(),
        worker_recv_wait: clocks.worker_recv_wait.total(),
        worker_send_wait: clocks.worker_send_wait.total(),
        walk_budget_wait: clocks.walk_budget_wait.total(),
        walk_send_wait: clocks.walk_send_wait.total(),
        walk_batch_wait: clocks.walk_batch_wait.total(),
    };
    timings.emit();
    result.map(|()| timings)
}

/// The consumer's loop: receive, put in walk order, and hand each entry
/// to `handle` in walk order, until both channels are closed and empty
/// or something fails. Adds the time spent in `Inbox::recv` to
/// `recv_wait`.
///
/// Every `Err` it returns has poisoned `memory` first, in one place
/// below: the walk can wait in `reserve_budget` and a worker in
/// `acquire_stream`, and only poison wakes them; without it
/// `thread::scope` would never return. A cancellation is seen after a message arrives
/// and returns `Interrupted`; a walk error or an out-of-order walk batch
/// (`ReorderBuffer::accept`) and an error from `handle` end the loop at
/// once. It neither drops `inbox` nor checks that `reorder` was drained:
/// the caller tears down.
///
/// `before_recv` is a test seam: it runs before each receive, when
/// nothing is being handed out, so a test can act at the hold and stop
/// there (`Break` returns `Ok` without poisoning). The pipeline passes
/// one that always continues.
fn drive(
    inbox: &mut Inbox<'_>,
    reorder: &mut ReorderBuffer,
    cancel: &CancelToken,
    memory: &MemoryBudget,
    recv_wait: &mut Duration,
    mut before_recv: impl FnMut(&ReorderBuffer) -> ControlFlow<()>,
    mut handle: impl FnMut(usize, Result<ProcessedEntry>) -> Result<()>,
) -> Result<()> {
    let mut run = || -> Result<()> {
        loop {
            if before_recv(reorder).is_break() {
                return Ok(());
            }
            // `Inbox::recv` marks the head and holds walk batches back; it
            // documents why neither can stall the run.
            let wait = Instant::now();
            let Some(msg) = inbox.recv(reorder) else {
                return Ok(());
            };
            *recv_wait += wait.elapsed();
            if cancel.is_cancelled() {
                return Err(VykarError::Interrupted);
            }
            // Walk errors bypass the reorder buffer — some earlier
            // entries already dispatched to workers may not be
            // consumed. This is fine: the backup will fail, no
            // snapshot is saved, and in-memory pack buffers are
            // dropped on return.
            reorder.accept(msg)?;

            // Drain consecutive entries in sequence order.
            while let Some((seq, result)) = reorder.pop_ready() {
                handle(seq, result)?;
            }
        }
    };
    let result = run();
    if result.is_err() {
        memory.poison();
    }
    result
}

/// One worker thread: process work items until the work channel closes
/// or the consumer is gone. A streamed read's parts go out as `Part`s
/// while `process` runs, then the item's closing `Ok` or `WorkerErr`.
/// A panic in `process` becomes that item's `WorkerErr`, as an upload's
/// does (`upload_queue`): the consumer always takes result messages, so
/// it fails the run when the item is next instead of waiting for it.
/// Generic over the item so tests drive this loop with items of their own.
fn run_worker<T>(
    rx: crossbeam_channel::Receiver<(usize, T, usize)>,
    tx: crossbeam_channel::Sender<PipelineResult>,
    clocks: &PipelineClocks,
    mut process: impl FnMut(usize, T, usize, worker::PartSink<'_>) -> Result<ProcessedEntry>,
) {
    loop {
        let wait = Instant::now();
        let received = rx.recv();
        clocks.worker_recv_wait.add(wait.elapsed());
        let Ok((idx, item, pre_acquired)) = received else {
            return;
        };
        let busy = Instant::now();
        let mut send_part = |part: ProcessedEntry| {
            tx.send(PipelineResult::Part(idx, Box::new(part)))
                .map_err(|_| VykarError::Other("backup consumer stopped".into()))
        };
        // Sound to go on with the next item after a caught panic, although
        // state the panic interrupted may be reused (the thread-local zstd
        // context, `compress` `ZSTD_CX`): nothing computed after it is
        // ever committed. The work channel is fed in increasing sequence
        // order, so this worker only takes items above the panicked one;
        // the consumer's `pop_ready` never passes the panicked index (its
        // parts included), and its handling of a `WorkerErr` is fatal. The
        // walk's bytes go back through `PipelineGuard` on unwind, and the
        // budget tolerates a panic under its lock. If a `WorkerErr` ever
        // became skippable, a worker would have to exit after a panic.
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            process(idx, item, pre_acquired, &mut send_part)
        }))
        .unwrap_or_else(|_| Err(VykarError::Other("backup worker panicked".into())));
        clocks.worker_busy.add(busy.elapsed());
        let msg = match result {
            Ok(processed) => PipelineResult::Ok(idx, Box::new(processed)),
            Err(e) => PipelineResult::WorkerErr(idx, e),
        };
        let send = Instant::now();
        let sent = tx.send(msg);
        clocks.worker_send_wait.add(send.elapsed());
        if sent.is_err() {
            return; // Consumer gone.
        }
    }
}

/// Poisons the budget if the consumer unwinds, so the walk and the
/// workers waiting for budget wake and `thread::scope` can re-raise the
/// panic instead of waiting for them forever.
struct PoisonOnUnwind<'a>(&'a MemoryBudget);

impl Drop for PoisonOnUnwind<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.poison();
        }
    }
}

/// The largest packed chunk (`packed_chunk_bound` of a maximal chunk).
/// `B` of the pipeline budget.
fn max_packed_chunk(compression: Compression, chunk_max_size: u32) -> usize {
    crate::repo::packed_chunk_bound(compression, chunk_max_size as usize)
}

/// The write session's `upload_cap_wait` so far.
fn session_cap_wait(ws: &WriteSession) -> Duration {
    ws.write_metrics().upload_cap_wait
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_support::test_item;

    /// Regression test: pipeline must not deadlock when large items exhaust
    /// the budget and workers complete out of order.
    ///
    /// Simulates the scenario that caused the original pariter deadlock:
    /// small budget + large items + workers finishing in reverse order.
    #[test]
    fn pipeline_no_deadlock_with_small_budget_and_large_items() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let completed = Arc::new(AtomicBool::new(false));
        let completed2 = Arc::clone(&completed);

        // Run the pipeline logic in a scoped thread so we can timeout.
        let handle = std::thread::spawn(move || {
            let budget = MemoryBudget::for_pipeline(200); // Small budget
            let num_workers = 4;
            let work_cap = num_workers * 2;
            let result_cap = num_workers + 4;

            let (work_tx, work_rx) = crossbeam_channel::bounded::<(usize, usize, usize)>(work_cap);
            let (result_tx, result_rx) = crossbeam_channel::bounded::<(usize, usize)>(result_cap);

            std::thread::scope(|s| {
                let budget_ref = &*budget;

                // Walk thread: send 10 items, each requiring 100 bytes of budget.
                s.spawn(move || {
                    for i in 0..10 {
                        let acquired = budget_ref.acquire_pipeline(100).unwrap();
                        work_tx.send((i, acquired, i)).unwrap();
                    }
                });

                // Workers: process items with forced out-of-order completion.
                for _ in 0..num_workers {
                    let rx = work_rx.clone();
                    let tx = result_tx.clone();
                    s.spawn(move || {
                        for (idx, acquired, delay_key) in &rx {
                            // Reverse-order sleep: item 0 sleeps longest.
                            if delay_key < 3 {
                                std::thread::sleep(Duration::from_millis(
                                    (3 - delay_key) as u64 * 5,
                                ));
                            }
                            let _ = tx.send((idx, acquired));
                        }
                    });
                }
                drop(work_rx);
                drop(result_tx);

                // Consumer: reorder and release budget.
                let mut next_expected = 0usize;
                let mut pending: BTreeMap<usize, usize> = BTreeMap::new();

                for (idx, acquired) in &result_rx {
                    pending.insert(idx, acquired);
                    while let Some(acq) = pending.remove(&next_expected) {
                        budget_ref.release_pipeline(acq);
                        next_expected += 1;
                    }
                }

                assert_eq!(next_expected, 10, "all items should be consumed");
            });

            completed2.store(true, Ordering::SeqCst);
        });

        // If this times out, we have a deadlock.
        let timeout = Duration::from_secs(10);
        let start = std::time::Instant::now();
        while start.elapsed() < timeout {
            if completed.load(Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        assert!(
            completed.load(Ordering::SeqCst),
            "pipeline deadlocked — did not complete within {timeout:?}"
        );
        handle.join().unwrap();
    }

    /// Sealed packs lending pipeline capacity (none, part, more than all of
    /// it), swapped by an uploader on its own schedule, never synchronised
    /// with the walk, must only throttle the walk, never deadlock it: with
    /// nothing held, the floor admits the next item. Same topology as the
    /// test above.
    #[test]
    fn pipeline_no_deadlock_with_sealed_lending() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let completed = Arc::new(AtomicBool::new(false));
        let completed2 = Arc::clone(&completed);

        let handle = std::thread::spawn(move || {
            // One slot, target 0: lent = sealed / 2.
            let budget = MemoryBudget::new(1, 0, 0);
            budget.begin_pipeline(200, 0);
            let num_workers = 4;
            let (work_tx, work_rx) =
                crossbeam_channel::bounded::<(usize, usize, usize)>(num_workers * 2);
            let (result_tx, result_rx) =
                crossbeam_channel::bounded::<(usize, usize)>(num_workers + 4);
            let stop = AtomicBool::new(false);

            std::thread::scope(|s| {
                let budget_ref = &budget;
                let stop = &stop;
                // Lends more than the capacity before anything is acquired.
                let first = budget_ref.hold_sealed(1000);

                // Uploader: swaps the sealed charge on its own clock.
                s.spawn(move || {
                    let mut held = Some(first);
                    let mut i = 0usize;
                    while !stop.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(2));
                        drop(held.take());
                        held = Some(budget_ref.hold_sealed([0, 150, 1000][i % 3]));
                        i += 1;
                    }
                    drop(held);
                });

                s.spawn(move || {
                    for i in 0..20 {
                        let acquired = budget_ref.acquire_pipeline(70).unwrap();
                        work_tx.send((i, acquired, i)).unwrap();
                    }
                });

                for _ in 0..num_workers {
                    let rx = work_rx.clone();
                    let tx = result_tx.clone();
                    s.spawn(move || {
                        for (idx, acquired, delay_key) in &rx {
                            if delay_key % 4 == 0 {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            let _ = tx.send((idx, acquired));
                        }
                    });
                }
                drop(work_rx);
                drop(result_tx);

                let mut next_expected = 0usize;
                let mut pending: BTreeMap<usize, usize> = BTreeMap::new();
                for (idx, acquired) in &result_rx {
                    pending.insert(idx, acquired);
                    while let Some(acq) = pending.remove(&next_expected) {
                        budget_ref.release_pipeline(acq);
                        next_expected += 1;
                    }
                }
                assert_eq!(next_expected, 20, "all items should be consumed");
                stop.store(true, Ordering::SeqCst);
            });
            let s = budget.snapshot();
            assert_eq!((s.pipeline, s.sealed_packs), (0, 0));

            completed2.store(true, Ordering::SeqCst);
        });

        let timeout = Duration::from_secs(10);
        let start = std::time::Instant::now();
        while start.elapsed() < timeout && !completed.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            completed.load(Ordering::SeqCst),
            "pipeline deadlocked under sealed-pack lending within {timeout:?}"
        );
        handle.join().unwrap();
    }

    /// threads = 1: one worker, P = 64, items larger than P, and a consumer
    /// that, after every item, closes a pack and blocks in a pack wait only
    /// an uploader thread can end (it sleeps, then drops the pack's
    /// charge). The charges lend more than P. Must complete.
    #[test]
    fn pipeline_threads_one_no_deadlock() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let completed = Arc::new(AtomicBool::new(false));
        let completed2 = Arc::clone(&completed);

        let handle = std::thread::spawn(move || {
            let budget = MemoryBudget::new(1, 10, 0);
            budget.begin_pipeline(64, 0);
            let (work_tx, work_rx) = crossbeam_channel::bounded::<(usize, usize)>(2);
            let (result_tx, result_rx) = crossbeam_channel::bounded::<(usize, usize)>(2);
            let (upload_tx, upload_rx) =
                crossbeam_channel::unbounded::<crate::repo::memory_budget::HeldBytes>();
            let (done_tx, done_rx) = crossbeam_channel::unbounded::<()>();

            std::thread::scope(|s| {
                let budget_ref = &*budget;
                // Uploader.
                s.spawn(move || {
                    for held in upload_rx {
                        std::thread::sleep(Duration::from_millis(2));
                        drop(held);
                        let _ = done_tx.send(());
                    }
                });
                // Walk: items of 100 > P = 64.
                s.spawn(move || {
                    for i in 0..20 {
                        let acquired = budget_ref.acquire_pipeline(100).unwrap();
                        assert_eq!(acquired, 64, "clamped to P");
                        work_tx.send((i, acquired)).unwrap();
                    }
                });
                // One worker.
                s.spawn(move || {
                    for item in &work_rx {
                        let _ = result_tx.send(item);
                    }
                });

                let mut next_expected = 0usize;
                for (idx, acquired) in &result_rx {
                    assert_eq!(idx, next_expected, "one worker keeps order");
                    // Close a pack: charge it, hand it to the uploader, wait.
                    upload_tx.send(budget.hold_sealed(1000)).unwrap();
                    done_rx.recv().unwrap();
                    budget_ref.release_pipeline(acquired);
                    next_expected += 1;
                }
                assert_eq!(next_expected, 20);
                drop(upload_tx);
            });
            let s = budget.snapshot();
            assert_eq!((s.pipeline, s.sealed_packs), (0, 0));
            assert!(s.peak_pipeline <= 64);
            completed2.store(true, Ordering::SeqCst);
        });

        let timeout = Duration::from_secs(10);
        let start = std::time::Instant::now();
        while start.elapsed() < timeout && !completed.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            completed.load(Ordering::SeqCst),
            "threads = 1 pipeline deadlocked within {timeout:?}"
        );
        handle.join().unwrap();
    }

    /// Walk errors must propagate cleanly even when workers are active.
    #[test]
    fn pipeline_walk_error_propagates_cleanly() {
        let budget = MemoryBudget::for_pipeline(1000);
        let clocks = PipelineClocks::default();
        let clocks = &clocks;
        let num_workers = 2;
        let work_cap = num_workers * 2;
        let result_cap = num_workers + 4;

        std::thread::scope(|s| {
            let (work_tx, work_rx) = crossbeam_channel::bounded::<(usize, (), usize)>(work_cap);
            let (result_tx, result_rx) = crossbeam_channel::bounded::<PipelineResult>(result_cap);
            let (walk_tx, walk_rx) =
                crossbeam_channel::bounded::<WalkResult>(WALK_BATCH_CHANNEL_CAP);
            let budget_ref = &*budget;

            // Walk thread: send 3 work items, then a walk error.
            s.spawn(move || {
                for i in 0..3 {
                    let _ = work_tx.send((i, (), 0));
                }
                let _ = walk_tx.send(WalkResult::WalkErr(VykarError::Other("walk failed".into())));
                // Drop work_tx to let workers drain.
            });

            // Workers: passthrough.
            for _ in 0..num_workers {
                let rx = work_rx.clone();
                let tx = result_tx.clone();
                s.spawn(move || {
                    run_worker(rx, tx, clocks, |idx, (), _, _| {
                        Ok(ProcessedEntry::NonFile {
                            item: test_item(&format!("item_{idx}")),
                        })
                    });
                });
            }
            drop(work_rx);
            drop(result_tx);

            // Consumer: hand out results until the walk error.
            let mut inbox = Inbox::new(result_rx, walk_rx, budget_ref);
            let mut reorder = ReorderBuffer::new();
            let mut recv_wait = Duration::ZERO;
            let result = drive(
                &mut inbox,
                &mut reorder,
                &CancelToken::new(),
                budget_ref,
                &mut recv_wait,
                |_| ControlFlow::Continue(()),
                |_, entry| entry.map(drop),
            );
            // As in production, the caller drops the inbox.
            drop(inbox);

            // Items before the walk error may or may not have been
            // consumed, depending on channel timing.
            let walk_err = result.err();
            assert!(walk_err.is_some(), "walk error should have been received");
            assert!(
                walk_err.unwrap().to_string().contains("walk failed"),
                "should contain the walk error message"
            );
            assert!(budget_ref.is_poisoned(), "drive poisons on the walk error");
        });
    }

    /// An error from the consumer's `handle` ends `drive` with that error
    /// and poisons the budget, which wakes a worker waiting in
    /// `acquire_stream`; once the caller drops the inbox, every thread
    /// exits and the scope returns. The failed run's charges stay held, as
    /// in production (`end_pipeline(false)`). Runs under a 30 s hang guard.
    #[test]
    fn drive_consumer_error_poisons_and_every_thread_exits() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        /// Parts each item streams: more than the budget holds.
        const PARTS: usize = 20;
        const ITEMS: usize = 4;
        const FAIL_SEQ: usize = 1;
        let (done_tx, done_rx) = crossbeam_channel::bounded::<()>(1);
        let guard = std::thread::spawn(move || {
            let budget = MemoryBudget::new(1, 0, 0);
            budget.configure(crate::repo::memory_budget::PackPolicy::CapAtTarget, true);
            budget.begin_pipeline(STREAMED_CAP, STREAMED_MAX_BLOB);
            let budget_ref: &MemoryBudget = &budget;
            let clocks = PipelineClocks::default();
            let clocks = &clocks;
            let poisoned_wakes = AtomicUsize::new(0);
            let poisoned_wakes_ref = &poisoned_wakes;
            let result = std::thread::scope(|s| {
                let (work_tx, work_rx) = crossbeam_channel::bounded::<(usize, (), usize)>(4);
                let (result_tx, result_rx) = crossbeam_channel::bounded::<PipelineResult>(64);
                let (walk_tx, walk_rx) =
                    crossbeam_channel::bounded::<WalkResult>(WALK_BATCH_CHANNEL_CAP);

                // Walk: work items only; a send fails once the workers are gone.
                s.spawn(move || {
                    let _walk_tx = walk_tx;
                    for i in 0..ITEMS {
                        if work_tx.send((i, (), 0)).is_err() {
                            return;
                        }
                    }
                });

                // Workers: stream every item as charged parts, as
                // `read_streamed`. Nothing outruns the budget but the head.
                for _ in 0..2 {
                    let rx = work_rx.clone();
                    let tx = result_tx.clone();
                    s.spawn(move || {
                        run_worker(rx, tx, clocks, |idx, (), _, send_part| {
                            for p in 0..PARTS {
                                if let Err(e) = budget_ref.acquire_stream(idx, PART_CHARGE) {
                                    poisoned_wakes_ref.fetch_add(1, Ordering::Relaxed);
                                    return Err(e);
                                }
                                send_part(labelled(format!("p{idx}.{p}")))?;
                            }
                            Ok(labelled(format!("w{idx}")))
                        });
                    });
                }
                drop(work_rx);
                drop(result_tx);

                let mut inbox = Inbox::new(result_rx, walk_rx, budget_ref);
                let mut reorder = ReorderBuffer::new();
                let mut recv_wait = Duration::ZERO;
                let result = drive(
                    &mut inbox,
                    &mut reorder,
                    &CancelToken::new(),
                    budget_ref,
                    &mut recv_wait,
                    |_| ControlFlow::Continue(()),
                    |seq, entry| {
                        let label = marker_index(entry);
                        if seq == FAIL_SEQ {
                            // Fail once a worker waits for budget: nothing is
                            // released after this, so only poison wakes it.
                            let start = Instant::now();
                            while budget_ref.waiters() == 0 {
                                assert!(
                                    start.elapsed() < Duration::from_secs(10),
                                    "no worker ever waited for budget"
                                );
                                std::thread::yield_now();
                            }
                            return Err(VykarError::Other("consumer failed".into()));
                        }
                        // As the consumer: return a streamed part's charge.
                        if label.starts_with('p') {
                            budget_ref.release_stream(seq, PART_CHARGE);
                        }
                        Ok(())
                    },
                );
                // As in production, the caller drops the inbox.
                drop(inbox);
                result
            });
            let _ = done_tx.send(());
            (
                result.err().map(|e| e.to_string()),
                budget.is_poisoned(),
                poisoned_wakes.load(Ordering::Relaxed),
            )
        });
        let (err, poisoned, poisoned_wakes) = match done_rx.recv_timeout(Duration::from_secs(30)) {
            Ok(()) => guard.join().unwrap(),
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => panic!("deadlocked"),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(guard.join().unwrap_err())
            }
        };
        assert_eq!(err.as_deref(), Some("consumer failed"));
        assert!(poisoned, "drive poisons on the consumer error");
        assert!(poisoned_wakes >= 1, "a waiting worker woke to the poison");
    }

    /// PipelineGuard must release bytes when a worker panics.
    #[test]
    fn pipeline_budget_guard_releases_on_worker_panic() {
        use crate::repo::memory_budget::PipelineGuard;

        let budget = MemoryBudget::for_pipeline(200);
        // What the walk thread does before dispatch.
        let pre_acquired = budget.acquire_pipeline(100).unwrap();

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            std::thread::scope(|s| {
                let budget_ref = &*budget;
                s.spawn(move || {
                    let _guard = PipelineGuard::from_pre_acquired(budget_ref, pre_acquired);
                    panic!("simulated worker panic");
                });
            });
        }));

        assert!(result.is_err(), "scope should propagate panic");

        // Guard should have released 100 bytes on drop during unwind.
        let acquired = budget.acquire_pipeline(200).unwrap();
        assert_eq!(
            acquired, 200,
            "full budget should be available after panic cleanup"
        );
        budget.release_pipeline(200);
    }

    /// An entry that carries `label` (as a source marker's path).
    fn labelled(label: String) -> ProcessedEntry {
        ProcessedEntry::SourceStarted {
            path: label,
            root: Vec::new(),
        }
    }

    fn source_marker(i: usize) -> ProcessedEntry {
        labelled(format!("e{i}"))
    }

    fn marker_index(r: std::result::Result<ProcessedEntry, VykarError>) -> String {
        match r {
            Ok(ProcessedEntry::SourceStarted { path, .. }) => path,
            Ok(_) => panic!("unexpected entry"),
            Err(e) => format!("err:{e}"),
        }
    }

    /// Batches and single results arriving out of order must come back in
    /// exact sequence order, with batches advancing by their length.
    #[test]
    fn reorder_buffer_interleaves_batches_and_singles() {
        let mut r = ReorderBuffer::new();
        // Layout: [0..3) batch, 3 single, 4 error, [5..7) batch, 7 single.
        // Batches arrive in walk order, singles out of order around them.
        r.insert_one(7, Ok(Box::new(source_marker(7))));
        assert_eq!(r.walk_entries, 0);
        r.insert_one(3, Ok(Box::new(source_marker(3))));
        assert!(r.pop_ready().is_none());
        r.insert_batch(0, (0..3).map(source_marker).collect());
        assert_eq!(r.walk_entries, 3);
        r.insert_batch(5, vec![source_marker(5), source_marker(6)]);
        assert_eq!(r.walk_entries, 5);
        let got: Vec<String> = std::iter::from_fn(|| r.pop_ready())
            .map(|(_, r)| marker_index(r))
            .collect();
        assert_eq!(got, ["e0", "e1", "e2", "e3"]);
        assert_eq!(r.walk_entries, 2);
        r.insert_one(4, Err(VykarError::Other("boom".into())));
        let got: Vec<String> = std::iter::from_fn(|| r.pop_ready())
            .map(|(_, r)| marker_index(r))
            .collect();
        assert_eq!(got, ["err:boom", "e5", "e6", "e7"]);
        assert_eq!(r.next_expected, 8);
        assert_eq!(r.walk_entries, 0);
        // An empty batch covers no index and must not stall the buffer.
        r.insert_batch(8, Vec::new());
        assert_eq!(r.walk_entries, 0);
        r.insert_one(8, Ok(Box::new(source_marker(8))));
        assert_eq!(
            r.pop_ready().map(|(_, r)| marker_index(r)).as_deref(),
            Some("e8")
        );
        assert!(r.pop_ready().is_none());
    }

    /// Walk batches arrive in sequence order; the hold relies on it.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "out of order")]
    fn reorder_buffer_rejects_walk_batches_out_of_order() {
        let mut r = ReorderBuffer::new();
        r.insert_batch(5, vec![source_marker(5)]);
        r.insert_batch(0, vec![source_marker(0)]);
    }

    /// Entries received but not handed out (behind one that never arrived),
    /// or a part not yet popped, leave the buffer undrained.
    #[test]
    fn reorder_buffer_reports_undelivered_entries() {
        let mut r = ReorderBuffer::new();
        assert!(r.ensure_drained().is_ok());
        r.accept(Received::Walk(WalkResult::Batch(1, vec![source_marker(1)])))
            .unwrap();
        assert!(r.pop_ready().is_none());
        let err = r.ensure_drained().unwrap_err();
        assert!(err.to_string().contains("before entry 0"), "{err}");
        r.insert_one(0, Ok(Box::new(source_marker(0))));
        while r.pop_ready().is_some() {}
        assert!(r.ensure_drained().is_ok());

        let mut r = ReorderBuffer::new();
        r.insert_part(0, source_marker(0));
        assert!(r.ensure_drained().is_err());
        assert!(r.pop_ready().is_some());
        assert!(r.ensure_drained().is_ok());
    }

    /// Parts of a streamed read come out as soon as their entry is next,
    /// without advancing past it; the entry's closing slot comes after its
    /// parts, and a later entry's parts wait for their turn.
    #[test]
    fn reorder_buffer_delivers_parts_before_their_entry_closes() {
        let drain = |r: &mut ReorderBuffer| -> Vec<(usize, String)> {
            std::iter::from_fn(|| r.pop_ready())
                .map(|(i, e)| (i, marker_index(e)))
                .collect()
        };
        let mut r = ReorderBuffer::new();
        r.insert_part(1, source_marker(10));
        r.insert_one(0, Ok(Box::new(source_marker(0))));
        r.insert_part(1, source_marker(11));
        assert_eq!(r.walk_entries, 0, "parts are not counted");
        assert_eq!(
            drain(&mut r),
            [(0, "e0".into()), (1, "e10".into()), (1, "e11".into())]
        );
        assert_eq!(r.next_expected, 1);
        r.insert_part(2, source_marker(20));
        assert!(r.pop_ready().is_none(), "entry 2's part waits for entry 1");
        r.insert_part(1, source_marker(12));
        r.insert_one(1, Ok(Box::new(source_marker(1))));
        assert_eq!(
            drain(&mut r),
            [(1, "e12".into()), (1, "e1".into()), (2, "e20".into())]
        );
        assert_eq!(r.next_expected, 2);
        assert!(r.parts.is_empty());
    }

    /// Walk batches received and not begun count towards the hold; parts,
    /// worker results and the batch being drained do not.
    #[test]
    fn reorder_buffer_holds_walk_batches_at_the_cap() {
        const MAX: usize = MAX_BUFFERED_WALK_ENTRIES;
        let mut r = ReorderBuffer::new();
        r.insert_batch(1, (1..MAX).map(source_marker).collect());
        assert!(r.takes_walk_batches());
        r.insert_batch(MAX, vec![source_marker(MAX)]);
        assert!(!r.takes_walk_batches());
        r.insert_part(0, labelled("part".into()));
        assert!(!r.takes_walk_batches(), "parts are not counted");
        r.insert_one(0, Ok(Box::new(source_marker(0))));
        let mut pop = || r.pop_ready().map(|(i, e)| (i, marker_index(e)));
        assert_eq!(pop(), Some((0, "part".into())));
        assert_eq!(pop(), Some((0, "e0".into())));
        assert_eq!(pop(), Some((1, "e1".into())));
        assert_eq!(r.walk_entries, 1, "the batch being drained is not counted");
        assert!(r.takes_walk_batches());
        while r.pop_ready().is_some() {}
        assert_eq!(r.walk_entries, 0);
        assert_eq!(r.next_expected, MAX + 1);
    }

    /// While walk batches are held, `Inbox::recv` takes worker messages
    /// only, until no worker is left; otherwise it takes both channels,
    /// each in its send order.
    #[test]
    fn inbox_takes_only_worker_messages_while_walk_batches_are_held() {
        use crossbeam_channel::bounded;
        const N: usize = 32;
        const MAX: usize = MAX_BUFFERED_WALK_ENTRIES;
        let budget = MemoryBudget::for_pipeline(1000);
        let mut held = ReorderBuffer::new();
        held.insert_batch(1, (1..=MAX).map(source_marker).collect());
        assert!(!held.takes_walk_batches());
        let open = ReorderBuffer::new();

        let (result_tx, result_rx) = bounded::<PipelineResult>(N);
        let (walk_tx, walk_rx) = bounded::<WalkResult>(WALK_BATCH_CHANNEL_CAP);
        for i in 0..N {
            result_tx
                .send(PipelineResult::Part(0, Box::new(source_marker(i))))
                .unwrap();
        }
        walk_tx
            .send(WalkResult::Batch(MAX + 1, vec![source_marker(MAX + 1)]))
            .unwrap();
        let mut inbox = Inbox::new(result_rx, walk_rx, &budget);
        for i in 0..N {
            match inbox.recv(&held) {
                Some(Received::Worker(PipelineResult::Part(0, p))) => {
                    assert_eq!(marker_index(Ok(*p)), format!("e{i}"));
                }
                _ => panic!("receive {i} while held: not the next worker message"),
            }
        }
        drop(result_tx);
        assert!(
            matches!(
                inbox.recv(&held),
                Some(Received::Walk(WalkResult::Batch(i, _))) if i == MAX + 1
            ),
            "with no worker left the walk's rest is taken"
        );
        drop(walk_tx);
        assert!(inbox.recv(&held).is_none());
        assert!(inbox.recv(&open).is_none());

        let (result_tx, result_rx) = bounded::<PipelineResult>(N);
        let (walk_tx, walk_rx) = bounded::<WalkResult>(N);
        for i in 0..N {
            result_tx
                .send(PipelineResult::Ok(i, Box::new(source_marker(i))))
                .unwrap();
            walk_tx
                .send(WalkResult::Batch(i, vec![source_marker(i)]))
                .unwrap();
        }
        drop((result_tx, walk_tx));
        let mut inbox = Inbox::new(result_rx, walk_rx, &budget);
        let (mut workers, mut batches) = (0, 0);
        while let Some(msg) = inbox.recv(&open) {
            match msg {
                Received::Worker(PipelineResult::Ok(i, _)) => {
                    assert_eq!(i, workers, "worker messages in send order");
                    workers += 1;
                }
                Received::Walk(WalkResult::Batch(i, _)) => {
                    assert_eq!(i, batches, "batches in send order");
                    batches += 1;
                }
                _ => panic!("not sent"),
            }
        }
        assert_eq!((workers, batches), (N, N));
    }

    /// `Inbox::recv` makes the entry the consumer waits for the head
    /// before it waits: then its worker is admitted while read-ahead fills
    /// the room.
    #[test]
    fn inbox_marks_the_head_before_it_waits() {
        use crate::repo::memory_budget::PackPolicy;
        let budget = MemoryBudget::new(1, 0, 0);
        budget.configure(PackPolicy::CapAtTarget, true);
        budget.begin_pipeline(100, 10); // head reserve 20
        // Read-ahead of entry 5 fills P - reserve.
        budget.acquire_stream(5, 80).unwrap();
        let mut reorder = ReorderBuffer::new();
        for i in 0..3 {
            reorder.insert_one(i, Ok(Box::new(source_marker(i))));
        }
        while reorder.pop_ready().is_some() {}
        assert_eq!(reorder.next_expected, 3);

        let (result_tx, result_rx) = crossbeam_channel::bounded::<PipelineResult>(1);
        let (_walk_tx, walk_rx) = crossbeam_channel::bounded::<WalkResult>(1);
        result_tx
            .send(PipelineResult::Ok(3, Box::new(source_marker(3))))
            .unwrap();
        let mut inbox = Inbox::new(result_rx, walk_rx, &budget);
        assert!(!budget.stream_would_grant(3, 25), "not the head yet");
        assert!(matches!(
            inbox.recv(&reorder),
            Some(Received::Worker(PipelineResult::Ok(3, _)))
        ));
        assert!(budget.stream_would_grant(3, 25), "the head holding nothing");
        budget.release_stream(5, 80);
    }

    #[derive(Clone, Copy, PartialEq, Debug)]
    enum HeldWalkCase {
        /// The run completes.
        Complete,
        /// The walk ends with a `WalkErr` after its batches.
        WalkErr,
        /// The consumer drops its inbox at the hold, as on a consume error.
        DropInbox,
        /// Item 0's worker panics once its gate opens, while the walk is held.
        WorkerPanic,
        /// Streamed parts are charged to a budget with a head reserve
        /// ([`STREAMED_CAP`]): item 1's read-ahead blocks in
        /// `acquire_stream` at the hold, and only then item 0 streams as the
        /// head. The run completes.
        ReadAheadBlocked,
    }

    /// `P` of the [`HeldWalkCase::ReadAheadBlocked`] budget.
    const STREAMED_CAP: usize = 100;
    /// `B` of that budget: head reserve 20.
    const STREAMED_MAX_BLOB: usize = 10;
    /// What each streamed part is charged in that case.
    const PART_CHARGE: usize = 10;
    /// Parts of item 1 granted as read-ahead (`P - head reserve`) before
    /// its next `acquire_stream` blocks.
    fn read_ahead_parts() -> usize {
        let reserve = crate::repo::memory_budget::head_reserve(STREAMED_CAP, STREAMED_MAX_BLOB);
        (STREAMED_CAP - reserve) / PART_CHARGE
    }

    /// What [`run_held_walk`] saw.
    #[derive(Debug)]
    struct HeldWalkRun {
        /// `(seq, label)` in the order `pop_ready` yielded them.
        drained: Vec<(usize, String)>,
        walk_err: bool,
        /// The walk sent everything (no send failed).
        walk_sent_all: bool,
    }

    /// Full walk batches sent behind the two gated work items: more than
    /// the hold, the walk channel and a margin take.
    const HELD_WALK_BATCHES: usize =
        MAX_BUFFERED_WALK_ENTRIES / WALK_BATCH_CAP + WALK_BATCH_CHANNEL_CAP + 8;

    /// Walk, two workers and a consumer shaped like `run_parallel_pipeline`'s
    /// (same walk channel capacity; the consumer is the production `drive`
    /// with its `Inbox` and `ReorderBuffer`, the workers the production
    /// `run_worker`; only the walk, the work and the per-entry handling are
    /// fake, and the consumer's gate opening runs in `drive`'s
    /// `before_recv` seam). Items 0 and 1 are work items held at a gate,
    /// then `HELD_WALK_BATCHES` full
    /// batches, one ungated work item and two more batches. At the hold the
    /// consumer opens item 1's gate, which streams 64 parts against a result
    /// channel of 2, and only once item 1 has closed, item 0's gate
    /// (`ReadAheadBlocked`: once item 1 waits for budget). Runs under a
    /// 30 s hang guard.
    fn run_held_walk(case: HeldWalkCase) -> HeldWalkRun {
        let (done_tx, done_rx) = crossbeam_channel::bounded::<()>(1);
        let handle = std::thread::spawn(move || {
            let run = held_walk_body(case);
            let _ = done_tx.send(());
            run
        });
        match done_rx.recv_timeout(Duration::from_secs(30)) {
            Ok(()) => handle.join().unwrap(),
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => panic!("deadlocked"),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(handle.join().unwrap_err())
            }
        }
    }

    fn held_walk_body(case: HeldWalkCase) -> HeldWalkRun {
        use crossbeam_channel::{Receiver, Sender, bounded};
        type WorkItem = (usize, (usize, Option<Receiver<()>>), usize);

        fn send_batches(tx: &Sender<WalkResult>, seq: &mut usize, n: usize) -> bool {
            for _ in 0..n {
                let batch = (*seq..*seq + WALK_BATCH_CAP).map(source_marker).collect();
                if tx.send(WalkResult::Batch(*seq, batch)).is_err() {
                    return false;
                }
                *seq += WALK_BATCH_CAP;
            }
            true
        }

        let streamed = case == HeldWalkCase::ReadAheadBlocked;
        let budget = if streamed {
            let b = MemoryBudget::new(1, 0, 0);
            b.configure(crate::repo::memory_budget::PackPolicy::CapAtTarget, true);
            b.begin_pipeline(STREAMED_CAP, STREAMED_MAX_BLOB);
            b
        } else {
            MemoryBudget::for_pipeline(1000)
        };
        let budget_ref: &MemoryBudget = &budget;
        let clocks = PipelineClocks::default();
        let clocks = &clocks;
        let run = std::thread::scope(|s| {
            let (work_tx, work_rx) = bounded::<WorkItem>(4);
            let (result_tx, result_rx) = bounded::<PipelineResult>(2);
            let (walk_tx, walk_rx) = bounded::<WalkResult>(WALK_BATCH_CHANNEL_CAP);
            let (gate0_tx, gate0_rx) = bounded::<()>(0);
            let (gate1_tx, gate1_rx) = bounded::<()>(0);

            let walk = s.spawn(move || {
                work_tx.send((0, (3, Some(gate0_rx)), 0)).unwrap();
                work_tx.send((1, (64, Some(gate1_rx)), 0)).unwrap();
                let mut seq = 2;
                if !send_batches(&walk_tx, &mut seq, HELD_WALK_BATCHES) {
                    return false;
                }
                if work_tx.send((seq, (0, None), 0)).is_err() {
                    return false;
                }
                seq += 1;
                if !send_batches(&walk_tx, &mut seq, 2) {
                    return false;
                }
                if case == HeldWalkCase::WalkErr {
                    let _ =
                        walk_tx.send(WalkResult::WalkErr(VykarError::Other("walk failed".into())));
                }
                true
            });
            for _ in 0..2 {
                let rx = work_rx.clone();
                let tx = result_tx.clone();
                s.spawn(move || {
                    run_worker(rx, tx, clocks, |idx, (parts, gate), _, send_part| {
                        if let Some(gate) = gate {
                            let _ = gate.recv();
                        }
                        let panics = case == HeldWalkCase::WorkerPanic && idx == 0;
                        assert!(!panics, "simulated worker panic");
                        for p in 0..parts {
                            // As `read_streamed`: charge the part, then send it.
                            if streamed {
                                budget_ref.acquire_stream(idx, PART_CHARGE)?;
                            }
                            send_part(labelled(format!("p{idx}.{p}")))?;
                        }
                        Ok(labelled(format!("w{idx}")))
                    });
                });
            }
            drop(work_rx);
            drop(result_tx);

            let mut inbox = Inbox::new(result_rx, walk_rx, &budget);
            let mut reorder = ReorderBuffer::new();
            let mut gate0 = Some(gate0_tx);
            let mut gate1 = Some(gate1_tx);
            let mut drained = Vec::new();
            let mut entry_failed = false;
            let at_hold = |reorder: &ReorderBuffer| {
                assert!(
                    reorder.walk_entries < MAX_BUFFERED_WALK_ENTRIES + WALK_BATCH_CAP,
                    "{} walk entries buffered",
                    reorder.walk_entries
                );
                if !reorder.takes_walk_batches()
                    && let Some(gate) = gate1.take()
                {
                    assert_eq!(reorder.next_expected, 0, "held behind item 0");
                    if case == HeldWalkCase::DropInbox {
                        drop((gate, gate0.take()));
                        return ControlFlow::Break(());
                    }
                    gate.send(()).unwrap();
                }
                if streamed
                    && gate1.is_none()
                    && reorder.parts.get(&1).map(VecDeque::len) == Some(read_ahead_parts())
                    && let Some(gate) = gate0.take()
                {
                    // Item 1 filled the read-ahead room and its next part
                    // must wait for budget. Nothing more comes on the inbox
                    // until item 0 moves, so wait for that here (bounded).
                    let start = Instant::now();
                    while budget_ref.waiters() == 0 {
                        assert!(
                            start.elapsed() < Duration::from_secs(10),
                            "item 1 never waited for budget"
                        );
                        std::thread::yield_now();
                    }
                    assert_eq!(budget_ref.waiters(), 1);
                    assert!(!reorder.takes_walk_batches(), "batches held");
                    assert!(!reorder.pending.contains_key(&1), "item 1 not closed");
                    gate.send(()).unwrap();
                }
                if !streamed
                    && gate1.is_none()
                    && reorder.pending.contains_key(&1)
                    && let Some(gate) = gate0.take()
                {
                    // Item 1's 64 parts and its close came in while held.
                    assert!(!reorder.takes_walk_batches());
                    assert_eq!(reorder.parts.get(&1).map(VecDeque::len), Some(64));
                    gate.send(()).unwrap();
                }
                ControlFlow::Continue(())
            };
            // An entry's error ends the run, as in production.
            let handle = |seq: usize, entry: std::result::Result<ProcessedEntry, VykarError>| {
                entry_failed = entry.is_err();
                let label = marker_index(entry);
                // As the consumer: return a streamed part's charge once handled.
                if streamed && label.starts_with('p') {
                    budget_ref.release_stream(seq, PART_CHARGE);
                }
                drained.push((seq, label));
                if entry_failed {
                    return Err(VykarError::Other("entry failed".into()));
                }
                Ok(())
            };
            let mut recv_wait = Duration::ZERO;
            let result = drive(
                &mut inbox,
                &mut reorder,
                &CancelToken::new(),
                &budget,
                &mut recv_wait,
                at_hold,
                handle,
            );
            // As in production, the caller drops the inbox.
            drop(inbox);
            let walk_err = result.is_err() && !entry_failed;
            if matches!(
                case,
                HeldWalkCase::Complete | HeldWalkCase::ReadAheadBlocked
            ) {
                assert!(reorder.ensure_drained().is_ok());
            }
            HeldWalkRun {
                drained,
                walk_err,
                walk_sent_all: walk.join().unwrap(),
            }
        });
        if streamed {
            // Every pipeline thread has ended: every charge came back.
            let snap = budget.snapshot();
            assert_eq!(snap.pipeline, 0, "streamed charges still held");
            assert!(snap.peak_pipeline <= STREAMED_CAP);
            assert!(!budget.is_poisoned());
            // Also checks that no streamed entry is left (debug builds).
            budget.end_pipeline(true);
        }
        run
    }

    /// Everything `run_held_walk` sends, in sequence order.
    fn held_walk_expected() -> Vec<(usize, String)> {
        let mut out: Vec<(usize, String)> = (0..3).map(|p| (0, format!("p0.{p}"))).collect();
        out.push((0, "w0".into()));
        out.extend((0..64).map(|p| (1, format!("p1.{p}"))));
        out.push((1, "w1".into()));
        let last = 2 + HELD_WALK_BATCHES * WALK_BATCH_CAP;
        out.extend((2..last).map(|i| (i, format!("e{i}"))));
        out.push((last, format!("w{last}")));
        out.extend((last + 1..last + 1 + 2 * WALK_BATCH_CAP).map(|i| (i, format!("e{i}"))));
        out
    }

    /// The consumer holds walk batches behind a work item at the bound,
    /// keeps taking worker messages (64 parts against a result channel of
    /// 2) and releases the batches when the item arrives; walk order holds.
    #[test]
    fn held_walk_batches_bound_the_walk_and_release_when_the_head_arrives() {
        let run = run_held_walk(HeldWalkCase::Complete);
        assert!(run.walk_sent_all && !run.walk_err);
        assert!(run.drained == held_walk_expected(), "drained out of order");
    }

    /// A walk error queued behind held batches reaches the consumer once
    /// the head arrives.
    #[test]
    fn walk_error_behind_held_batches_reaches_the_consumer() {
        let run = run_held_walk(HeldWalkCase::WalkErr);
        assert!(run.walk_sent_all && run.walk_err);
        assert!(held_walk_expected().starts_with(&run.drained));
    }

    /// The consumer stopping at the hold (its inbox dropped) unblocks the
    /// walk's batch send and the workers.
    #[test]
    fn dropping_the_inbox_unblocks_a_held_walk() {
        let run = run_held_walk(HeldWalkCase::DropInbox);
        assert!(!run.walk_sent_all, "the walk's batch send failed");
        assert!(run.drained.is_empty() && !run.walk_err);
    }

    /// Read-ahead blocked on budget behind a held head does not stall the
    /// hold: item 1 streams into the read-ahead room (`P - head reserve`)
    /// and waits in `acquire_stream` while the consumer holds walk batches
    /// (the walk fills its channel and waits to send); item 0, the head, is
    /// then admitted, closes, and the run drains in walk order with every
    /// charge returned. The consumer would wait in `Inbox::recv` with no
    /// message coming once item 1 blocks, so `before_recv` opens item 0's gate as
    /// soon as item 1's `read_ahead_parts()` parts are in: item 1's next
    /// acquire must then block, and the hook waits (bounded) for the
    /// budget's waiter before it asserts the state and opens the gate.
    #[test]
    fn head_streams_past_read_ahead_blocked_on_budget_at_the_hold() {
        let run = run_held_walk(HeldWalkCase::ReadAheadBlocked);
        assert!(run.walk_sent_all && !run.walk_err);
        assert!(run.drained == held_walk_expected(), "drained out of order");
    }

    /// A worker panic at the hold reaches the consumer as that entry's
    /// error: the run ends (no hang, no re-raised panic), nothing after it
    /// is consumed, and dropping the inbox unblocks the walk.
    #[test]
    fn worker_panic_at_the_hold_becomes_its_entrys_error() {
        let run = run_held_walk(HeldWalkCase::WorkerPanic);
        assert_eq!(run.drained, [(0, "err:backup worker panicked".to_string())]);
        assert!(!run.walk_sent_all && !run.walk_err);
    }

    /// A cancellation seen after a message arrives ends `drive` with
    /// `Interrupted` before the message is handed out, and poisons the
    /// budget.
    #[test]
    fn drive_stops_on_cancel_and_poisons_the_budget() {
        let budget = MemoryBudget::for_pipeline(1000);
        let (result_tx, result_rx) = crossbeam_channel::bounded::<PipelineResult>(1);
        let (_walk_tx, walk_rx) = crossbeam_channel::bounded::<WalkResult>(1);
        result_tx
            .send(PipelineResult::Ok(0, Box::new(source_marker(0))))
            .unwrap();
        let cancel = CancelToken::new();
        cancel.cancel();
        let mut inbox = Inbox::new(result_rx, walk_rx, &budget);
        let mut reorder = ReorderBuffer::new();
        let mut recv_wait = Duration::ZERO;
        let result = drive(
            &mut inbox,
            &mut reorder,
            &cancel,
            &budget,
            &mut recv_wait,
            |_| ControlFlow::Continue(()),
            |_, _| panic!("handed out after cancel"),
        );
        assert!(matches!(result, Err(VykarError::Interrupted)));
        assert!(budget.is_poisoned());
    }

    /// A consumer panic poisons the budget (so the walk and the workers
    /// wake); a normal drop does not.
    #[test]
    fn consumer_unwind_poisons_the_budget() {
        let budget = MemoryBudget::for_pipeline(100);
        let b2 = Arc::clone(&budget);
        let joined = std::thread::spawn(move || {
            let _guard = PoisonOnUnwind(&b2);
            panic!("simulated consumer panic");
        })
        .join();
        assert!(joined.is_err());
        assert!(budget.is_poisoned());
        let fresh = MemoryBudget::for_pipeline(100);
        drop(PoisonOnUnwind(&fresh));
        assert!(!fresh.is_poisoned());
    }

    /// The walk-ahead bound quoted in the `MAX_BUFFERED_WALK_ENTRIES` doc.
    #[test]
    fn walk_ahead_bound_matches_its_doc() {
        assert_eq!(
            MAX_BUFFERED_WALK_ENTRIES + WALK_BATCH_CAP - 1
                + (WALK_BATCH_CHANNEL_CAP + 1) * WALK_BATCH_CAP,
            10_495,
            "update the MAX_BUFFERED_WALK_ENTRIES doc and architecture.md"
        );
    }

    /// The walk thread converts every non-read entry itself; File and
    /// FileSegment must be handed back for the workers.
    #[test]
    fn into_processed_without_read_splits_read_entries() {
        use test_support::test_metadata;
        let file = WalkEntry::File {
            item: test_item("a"),
            abs_path: "/a".into(),
            metadata: test_metadata(),
            file_size: 1024,
        };
        assert!(matches!(
            worker::into_processed_without_read(file),
            Err(WalkEntry::File { .. })
        ));
        let seg = WalkEntry::FileSegment {
            item: None,
            abs_path: Arc::from(std::path::Path::new("/b")),
            metadata: test_metadata(),
            segment_index: 1,
            num_segments: 2,
            offset: 0,
            len: 10,
        };
        assert!(matches!(
            worker::into_processed_without_read(seg),
            Err(WalkEntry::FileSegment { .. })
        ));
        let nonfile = WalkEntry::NonFile {
            item: test_item("d"),
        };
        assert!(matches!(
            worker::into_processed_without_read(nonfile),
            Ok(ProcessedEntry::NonFile { .. })
        ));
        let skipped = WalkEntry::Skipped {
            path: "p".into(),
            reason: "r".into(),
        };
        assert!(matches!(
            worker::into_processed_without_read(skipped),
            Ok(ProcessedEntry::WalkSkip { .. })
        ));
    }

    /// The pipeline floor keeps the streamed worst case within `P` for
    /// every codec at the chunk hard cap: the head reserve (`head_reserve`,
    /// min(2B, P/2)) is at least `B`, and room for a whole-read file of up
    /// to `STREAM_MIN_FILE_BYTES` is left beside it. Then the walk's floor
    /// grant, read-ahead up to `P - reserve` and a head admitted while
    /// holding nothing stay within `P` (`MemoryBudget::end_pipeline` and
    /// `backup_metrics::assert_settled` rely on it). If this
    /// fails, raise the floor (`limits.rs` `PIPELINE_BYTES_MIN`).
    #[test]
    fn pipeline_floor_keeps_streamed_peak_within_cap() {
        use super::super::walk::STREAM_MIN_FILE_BYTES;
        use crate::config::ResourceLimitsConfig;
        use crate::repo::memory_budget::PackPolicy;

        const STEP: usize = 64 * 1024;
        let p = ResourceLimitsConfig::default().pipeline_buffer_for_workers(1);
        let walk_floor = STREAM_MIN_FILE_BYTES as usize;
        for c in [
            Compression::None,
            Compression::Lz4,
            Compression::Zstd { level: 3 },
            Compression::Auto { level: 3 },
        ] {
            // The per-part minimum charge never exceeds a packed chunk,
            // even at the smallest max_size a repository may store.
            assert!(
                max_packed_chunk(c, fastcdc::v2020::MAXIMUM_MIN as u32)
                    >= worker::STREAM_PART_MIN_CHARGE
            );
            let b = max_packed_chunk(c, crate::chunker::CHUNK_MAX_SIZE_HARD_CAP);
            let reserve = crate::repo::memory_budget::head_reserve(p, b);
            assert!(2 * b <= p, "{c:?}: reserve below one packed chunk");
            assert!(
                p - reserve >= walk_floor,
                "{c:?}: no room for a whole-read file beside the reserve"
            );

            let budget = MemoryBudget::new(1, 0, 0);
            budget.configure(PackPolicy::CapAtTarget, true);
            budget.begin_pipeline(p, b);
            budget.set_pipeline_head(0);
            // The walk's floor grant: a whole-read file into an empty pipeline.
            assert_eq!(budget.acquire_pipeline(walk_floor).unwrap(), walk_floor);
            // Read-ahead behind the head fills its room in small steps.
            while budget.stream_would_grant(1, STEP) {
                budget.acquire_stream(1, STEP).unwrap();
            }
            // The head, holding nothing, is admitted with a maximal chunk.
            budget.acquire_stream(0, b).unwrap();
            while budget.stream_would_grant(0, b) {
                budget.acquire_stream(0, b).unwrap();
            }
            let peak = budget.snapshot().peak_pipeline;
            assert!(peak <= p, "{c:?}: peak {peak} > cap {p}");
            assert!(
                peak >= p - reserve,
                "{c:?}: peak {peak} never reached P - reserve"
            );
        }
    }
}
