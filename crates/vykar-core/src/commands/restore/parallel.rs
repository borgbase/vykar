//! Phase 4: parallel execution — partition read groups across worker threads,
//! download ranges, decrypt, decompress, and write to target files with
//! syscall-coalesced batching and an LRU file-handle cache.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::platform::fs;
use crate::repo::blob_read::{BlobReader, GroupEnd, ReadBuffers, coalesce_groups};
use crate::repo::control::{CancelToken, EventSink};
use crate::repo::relocate::{Located, MAX_RELOCATE_ROUNDS, Relocator, pack_not_found};
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::plan::{PlannedFile, WriteTarget};
use super::read_groups::{PlannedBlob, ReadGroup};
use super::{MAX_OPEN_FILES_PER_GROUP, MAX_WRITE_BATCH, RestoreEvent};

/// A restore-worker failure, classified by where it came from.
///
/// `Source` is repository data that could not be read or decoded; continue
/// mode downgrades it to a damaged file. `Fatal` is everything else
/// (destination I/O, interrupts, internal errors). The wrapped error is the
/// untouched original in both cases.
#[derive(Debug)]
pub(super) enum ReadError {
    Source(VykarError),
    Fatal(VykarError),
}

impl ReadError {
    /// Classify a source-side failure. An interrupt is never downgraded.
    fn source(e: VykarError) -> Self {
        if matches!(e, VykarError::Interrupted) {
            Self::Fatal(e)
        } else {
            Self::Source(e)
        }
    }

    #[cfg(test)]
    pub(super) fn into_inner(self) -> VykarError {
        match self {
            Self::Source(e) | Self::Fatal(e) => e,
        }
    }
}

/// Unclassified errors (every `?` on a write path) are fatal by default.
impl From<VykarError> for ReadError {
    fn from(e: VykarError) -> Self {
        Self::Fatal(e)
    }
}

/// Sink for source-side failures that do not stop the pass (continue
/// mode): file index → first reason the file is damaged. Touched only on the
/// failure path.
#[derive(Default)]
pub(super) struct BatchFailures {
    damaged: Mutex<HashMap<usize, String>>,
}

impl BatchFailures {
    pub(super) fn record(&self, targets: &[WriteTarget], reason: &VykarError) {
        let reason = reason.to_string();
        let mut map = self
            .damaged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for t in targets {
            map.entry(t.file_idx).or_insert_with(|| reason.clone());
        }
    }

    /// Record that `blob` failed with `error`.
    fn record_blob(&self, blob: &PlannedBlob, error: VykarError) {
        self.record(&blob.targets, &error);
    }

    pub(super) fn into_map(self) -> HashMap<usize, String> {
        self.damaged
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Pick the error to report from every failed worker: the first `Fatal` in
/// join order if any, otherwise the first `Source`. When a destination failure
/// and a corruption coincide, the destination error is the one a rerun would
/// hit again, so it must not be reported as an unreadable source.
fn select_error(errors: Vec<ReadError>) -> Option<ReadError> {
    let mut first_source = None;
    for e in errors {
        match e {
            ReadError::Fatal(_) => return Some(e),
            ReadError::Source(_) if first_source.is_none() => first_source = Some(e),
            ReadError::Source(_) => {}
        }
    }
    first_source
}

/// Join every scoped worker, returning the error chosen by [`select_error`]
/// (a panic counts as `Fatal`, reported as `panic_msg`) and `Ok(())` only if
/// all of them succeeded. Any error also raises `cancelled`, so workers still
/// joining stop claiming work instead of finishing a pass whose result is
/// already discarded.
fn join_workers(
    handles: Vec<std::thread::ScopedJoinHandle<'_, std::result::Result<(), ReadError>>>,
    cancelled: &AtomicBool,
    panic_msg: &str,
) -> std::result::Result<(), ReadError> {
    let mut errors = Vec::new();
    for handle in handles {
        let err = match handle.join() {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => e,
            Err(_panic) => ReadError::Fatal(VykarError::Other(panic_msg.to_string())),
        };
        cancelled.store(true, Ordering::Release);
        errors.push(err);
    }
    match select_error(errors) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Progress
// ---------------------------------------------------------------------------

/// How often the coordinating thread reports a running pass.
const PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

/// Where [`execute_parallel_restore`] reports a batch while its workers run.
pub(super) struct BatchProgress<'a> {
    pub(super) sink: &'a dyn EventSink<RestoreEvent>,
    /// Files and bytes of earlier batches (the `Written` totals so far).
    pub(super) base_files: u64,
    pub(super) base_bytes: u64,
}

/// Counters of one batch's write pass. Workers update them with relaxed
/// atomics; the coordinating thread reads them for progress.
pub(super) struct WriteCounters {
    bytes: AtomicU64,
    /// Bytes still to write, per `file_idx`; `None` when nobody reads file
    /// progress (no sink), so the pass allocates nothing extra.
    left: Option<Box<[AtomicU64]>>,
    /// Files whose `left` reached 0, plus the batch's empty files.
    files_done: AtomicU64,
}

impl WriteCounters {
    /// Bytes only.
    pub(super) fn bytes_only() -> Self {
        Self {
            bytes: AtomicU64::new(0),
            left: None,
            files_done: AtomicU64::new(0),
        }
    }

    /// Bytes and per-file completion for `files`: a file counts once its
    /// last byte is written, an empty file from the start.
    pub(super) fn tracking(files: &[PlannedFile]) -> Self {
        let empty = files.iter().filter(|f| f.total_size == 0).count();
        Self {
            bytes: AtomicU64::new(0),
            left: Some(files.iter().map(|f| AtomicU64::new(f.total_size)).collect()),
            files_done: AtomicU64::new(empty as u64),
        }
    }

    /// `n` bytes of `file_idx` were written.
    fn wrote(&self, file_idx: usize, n: u64) {
        self.bytes.fetch_add(n, Ordering::Relaxed);
        if n == 0 {
            return;
        }
        if let Some(left) = self.left.as_deref().and_then(|l| l.get(file_idx))
            && left.fetch_sub(n, Ordering::Relaxed) == n
        {
            self.files_done.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub(super) fn files_done(&self) -> u64 {
        self.files_done.load(Ordering::Relaxed)
    }
}

/// Raises `cancelled` when its worker unwinds, so sibling workers stop
/// claiming groups while the coordinating thread is still waiting for them.
struct CancelOnPanic<'a>(&'a AtomicBool);

impl Drop for CancelOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Release);
        }
    }
}

// ---------------------------------------------------------------------------
// Write accumulator
// ---------------------------------------------------------------------------

/// Groups the write accumulator state (buffer, target file, start offset)
/// into a single struct.  One instance per worker thread; its allocation is
/// reused across every sequence of every group the thread processes.
struct PendingWrite {
    file_idx: usize, // usize::MAX = no active sequence
    start: u64,
    buf: Vec<u8>,
}

impl PendingWrite {
    fn new() -> Self {
        Self {
            file_idx: usize::MAX,
            start: 0,
            buf: Vec::with_capacity(MAX_WRITE_BATCH),
        }
    }

    fn is_active(&self) -> bool {
        self.file_idx != usize::MAX
    }

    fn reset(&mut self) {
        self.buf.clear();
        self.file_idx = usize::MAX;
    }

    /// Start a new accumulation sequence, reusing the existing allocation.
    fn rebind(&mut self, file_idx: usize, start: u64) {
        self.buf.clear();
        self.file_idx = file_idx;
        self.start = start;
    }
}

// ---------------------------------------------------------------------------
// LRU file handle cache
// ---------------------------------------------------------------------------

/// A small LRU cache for open file handles.  Capacity is capped at
/// `MAX_OPEN_FILES_PER_GROUP` (16).  Linear scan is negligible compared
/// to the syscall cost of opening/closing files, and the small size keeps
/// the bookkeeping trivial.
struct LruHandles {
    /// Entries ordered from least-recently-used (front) to most-recently-used (back).
    entries: Vec<(usize, std::fs::File)>,
}

impl LruHandles {
    fn new() -> Self {
        Self {
            entries: Vec::with_capacity(MAX_OPEN_FILES_PER_GROUP),
        }
    }

    /// Return a mutable reference to the file handle for `file_idx`,
    /// promoting it to most-recently-used.  Returns `None` if not cached.
    fn get(&mut self, file_idx: usize) -> Option<&mut std::fs::File> {
        if let Some(pos) = self.entries.iter().position(|(idx, _)| *idx == file_idx) {
            // Move to back (MRU position).
            let entry = self.entries.remove(pos);
            self.entries.push(entry);
            Some(&mut self.entries.last_mut().expect("entry was just pushed").1)
        } else {
            None
        }
    }

    /// Insert a handle for `file_idx`.  If the cache is full, evicts the
    /// least-recently-used entry (front of the vec).
    fn insert(&mut self, file_idx: usize, file: std::fs::File) {
        if self.entries.len() >= MAX_OPEN_FILES_PER_GROUP {
            self.entries.remove(0); // evict LRU
        }
        self.entries.push((file_idx, file));
    }
}

// ---------------------------------------------------------------------------
// Parallel restore execution
// ---------------------------------------------------------------------------

/// Partition `groups` (already sorted by pack_id, offset) into `num_threads`
/// buckets with pack-affinity: groups sharing a pack_id are assigned to the
/// same bucket when possible, falling back to the lightest bucket when the
/// affinity bucket would become a straggler.
//
// `bucket_bytes`/`buckets` are sized to `num_threads` and never resized; every
// index used here (`aff`, `dest`) comes from `lightest_bucket(&bucket_bytes)`
// or a prior `pack_affinity.insert(_, dest)`, both bounded by `num_threads`.
#[allow(clippy::indexing_slicing)]
fn partition_groups(groups: Vec<ReadGroup>, num_threads: usize) -> Vec<Vec<ReadGroup>> {
    let total_bytes: u64 = groups.iter().map(|g| g.read_end - g.read_start).sum();
    let cap = total_bytes / num_threads as u64 * 13 / 10; // 1.3x fair share

    let mut buckets: Vec<Vec<ReadGroup>> = (0..num_threads).map(|_| Vec::new()).collect();
    let mut bucket_bytes: Vec<u64> = vec![0; num_threads];

    // Track which bucket last saw each pack_id.
    let mut pack_affinity: HashMap<PackId, usize> = HashMap::new();

    for group in groups {
        let group_bytes = group.read_end - group.read_start;

        // Try affinity bucket first.
        let dest = if let Some(&aff) = pack_affinity.get(&group.pack_id) {
            if bucket_bytes[aff] + group_bytes <= cap {
                aff
            } else {
                // Affinity bucket would exceed cap — assign to lightest.
                lightest_bucket(&bucket_bytes)
            }
        } else {
            lightest_bucket(&bucket_bytes)
        };

        pack_affinity.insert(group.pack_id, dest);
        bucket_bytes[dest] += group_bytes;
        buckets[dest].push(group);
    }

    // Drop empty buckets.
    buckets.retain(|b| !b.is_empty());
    buckets
}

/// Return the index of the bucket with the fewest total bytes.
fn lightest_bucket(bucket_bytes: &[u64]) -> usize {
    bucket_bytes
        .iter()
        .enumerate()
        .min_by_key(|&(_, &b)| b)
        .map_or(0, |(i, _)| i)
}

/// Run every read group across a scoped pool of `readers` workers (at most
/// one per group).
///
/// With `failures` set, source-side failures are recorded in it (against the
/// files they affect) and the pass carries on; without it the first one stops the pass as
/// `ReadError::Source`.
///
/// With `relocator` set, a group whose pack answers 404 is read again where
/// the latest head stores its chunks (`repo::relocate`).
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_parallel_restore(
    files: &[PlannedFile],
    groups: Vec<ReadGroup>,
    storage: &Arc<dyn StorageBackend>,
    crypto: &dyn CryptoEngine,
    root: &Path,
    readers: usize,
    verify_chunks: bool,
    cancel: &CancelToken,
    relocator: Option<&Relocator<'_>>,
    failures: Option<&BatchFailures>,
    progress: Option<&BatchProgress<'_>>,
) -> std::result::Result<u64, ReadError> {
    cancel.check()?;
    if groups.is_empty() {
        return Ok(0);
    }

    let num_threads = readers.min(groups.len());
    let buckets = partition_groups(groups, num_threads);

    let counters = if progress.is_some() {
        WriteCounters::tracking(files)
    } else {
        WriteCounters::bytes_only()
    };
    let cancelled = AtomicBool::new(false);

    std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(buckets.len());
        // Disconnected once every worker has returned or unwound; nobody
        // sends on it.
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        // Each worker owns its bucket and drops every group (and its blob
        // list) as soon as it is processed, instead of the whole batch's plan
        // staying alive until the slowest worker finishes.
        for bucket in buckets {
            let counters = &counters;
            let cancelled = &cancelled;
            let done = done_tx.clone();

            handles.push(s.spawn(move || -> std::result::Result<(), ReadError> {
                // Bound first so it drops last: the panic guard below has
                // raised `cancelled` by the time the waiting thread wakes.
                let _done = done;
                let _cancel_on_panic = CancelOnPanic(cancelled);
                let mut bufs = ReadBuffers::default();
                // One write accumulator for the thread, not one 1 MiB
                // allocation per group.
                let mut pw = PendingWrite::new();

                for group in bucket {
                    if cancelled.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if let Err(e) = process_read_group(
                        &group,
                        files,
                        storage,
                        crypto,
                        counters,
                        cancelled,
                        &mut bufs,
                        &mut pw,
                        root,
                        verify_chunks,
                        cancel,
                        relocator,
                        failures,
                    ) {
                        cancelled.store(true, Ordering::Release);
                        return Err(e);
                    }

                    // Cap retained buffer capacity to avoid permanent high-water
                    // marks from outlier-large groups/blobs (~50 MiB RSS savings).
                    bufs.trim();
                }
                Ok(())
            }));
        }

        drop(done_tx);

        // Report from this thread while the workers run; they only bump
        // the counters, so the sink needs no `Sync`.
        if let Some(p) = progress {
            while let Err(RecvTimeoutError::Timeout) = done_rx.recv_timeout(PROGRESS_INTERVAL) {
                p.sink.emit(RestoreEvent::Written {
                    files: p.base_files + counters.files_done(),
                    bytes: p.base_bytes + counters.bytes(),
                });
            }
        }

        join_workers(handles, &cancelled, "restore worker panicked")?;
        // Workers return `Ok(())` when they stop early, so a cancellation would
        // otherwise surface as a short but successful byte count — and the
        // caller would go on to publish a partial tree.
        cancel.check()?;
        Ok(counters.bytes())
    })
}

/// Per-pass state shared by every blob a worker decodes and writes.
struct BlobCtx<'a> {
    files: &'a [PlannedFile],
    reader: BlobReader<'a>,
    counters: &'a WriteCounters,
    cancelled: &'a AtomicBool,
    root: &'a Path,
    cancel: &'a CancelToken,
    relocator: Option<&'a Relocator<'a>>,
    failures: Option<&'a BatchFailures>,
}

impl BlobCtx<'_> {
    fn stopping(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || self.cancel.is_cancelled()
    }

    /// Record a source-side failure of `blob` in the failure sink, or turn it
    /// into the error that stops the pass when there is none (strict mode).
    fn source_failure(
        &self,
        blob: &PlannedBlob,
        e: VykarError,
    ) -> std::result::Result<(), ReadError> {
        match (self.failures, ReadError::source(e)) {
            (Some(f), ReadError::Source(e)) => {
                f.record_blob(blob, e);
                Ok(())
            }
            (_, err) => Err(err),
        }
    }
}

/// Process a single coalesced read group: open the range, then read, decrypt
/// and decompress it blob by blob and write the plaintext to target files.
///
/// The range is one [`StorageBackend::open_range`] request, read through
/// [`BlobReader::read_range`]. Backends that fetch it whole (the default)
/// buffer it in `bufs`; `LocalBackend` streams it, so `bufs` only ever holds
/// one stored blob.
///
/// `bufs` and `pw` are caller-owned scratch state reused across groups within
/// the same thread, reducing per-group allocation churn. Blobs are decrypted in
/// place inside `bufs`. The caller caps retained buffer capacity
/// ([`ReadBuffers::trim`]) between groups.
///
/// With a failure sink (continue mode) a failed group read is retried blob by blob: a short read
/// is an `Err` by the storage contract, so otherwise one truncated pack would
/// take down every blob of a 16 MiB coalesced group. A read that fails part
/// way through a streamed group keeps the blobs already written, records the
/// blob whose read failed, and retries the rest one by one.
#[allow(clippy::too_many_arguments)]
fn process_read_group(
    group: &ReadGroup,
    files: &[PlannedFile],
    storage: &Arc<dyn StorageBackend>,
    crypto: &dyn CryptoEngine,
    counters: &WriteCounters,
    cancelled: &AtomicBool,
    bufs: &mut ReadBuffers,
    pw: &mut PendingWrite,
    root: &Path,
    verify_chunks: bool,
    cancel: &CancelToken,
    relocator: Option<&Relocator<'_>>,
    failures: Option<&BatchFailures>,
) -> std::result::Result<(), ReadError> {
    let ctx = BlobCtx {
        files,
        reader: BlobReader::new(storage.as_ref(), crypto, verify_chunks),
        counters,
        cancelled,
        root,
        cancel,
        relocator,
        failures,
    };
    process_group_with(&ctx, group, bufs, pw, 0)
}

/// [`process_read_group`] with its context built; `depth` relocations led
/// to `group`.
fn process_group_with(
    ctx: &BlobCtx<'_>,
    group: &ReadGroup,
    bufs: &mut ReadBuffers,
    pw: &mut PendingWrite,
    depth: u32,
) -> std::result::Result<(), ReadError> {
    let failures = ctx.failures;
    // `failed_at`: index of the blob whose own read failed (a streamed piece,
    // or the only blob of the group); `None` when the group request failed as
    // a whole.
    let (err, failed_at) = match process_blobs(
        ctx,
        &group.pack_id,
        group.read_start,
        group.range_len(),
        &group.blobs,
        bufs,
        pw,
    )? {
        GroupEnd::Done | GroupEnd::Stopped => return Ok(()),
        GroupEnd::ReadFailed { index, error } => (error, Some(index)),
        GroupEnd::PackNotFound => return process_relocated(ctx, group, bufs, pw, depth),
        GroupEnd::OpenFailed(e) => (e, (group.blobs.len() == 1).then_some(0)),
    };

    if failures.is_none() || matches!(err, VykarError::Interrupted) {
        return Err(ReadError::source(err));
    }
    // Blobs are sorted by offset, so a truncated pack fails on every blob
    // from the cut onwards; stopping after a short run of failures keeps that
    // salvage while bounding a backend outage to
    // 1 + MAX_CONSECUTIVE_BLOB_READ_ERRORS requests per group.
    let (rest, consecutive) = match failed_at {
        // That blob's read already failed once: record it rather than
        // repeating the same request, and count it towards the bound.
        Some(i) => {
            let blob = group
                .blobs
                .get(i)
                .ok_or_else(|| VykarError::Other("failed blob index out of range".into()))?;
            ctx.source_failure(blob, err)?;
            (group.blobs.get(i + 1..).unwrap_or_default(), 1)
        }
        None => (&group.blobs[..], 0),
    };
    retry_blobs_one_by_one(ctx, &group.pack_id, rest, consecutive, bufs, pw)
}

/// `group`'s pack answered 404: read its blobs where the latest head stores
/// them (each new group on this thread). Blobs the latest head no longer
/// has fail with [`VykarError::ChunkRemovedDuringRead`]; a failed
/// relocation (the pack is lost, or no relocator) is today's
/// pack-not-found failure of every blob.
fn process_relocated(
    ctx: &BlobCtx<'_>,
    group: &ReadGroup,
    bufs: &mut ReadBuffers,
    pw: &mut PendingWrite,
    depth: u32,
) -> std::result::Result<(), ReadError> {
    let located = match ctx.relocator {
        Some(relocator) if depth < MAX_RELOCATE_ROUNDS => {
            let ids: Vec<_> = group.blobs.iter().map(|b| b.chunk_id).collect();
            relocator.relocate(&group.pack_id, &ids)
        }
        _ => Err(pack_not_found(&group.pack_id)),
    };
    let located = match located {
        Ok(located) => located,
        Err(e) => {
            if ctx.failures.is_none() || matches!(e, VykarError::Interrupted) {
                return Err(ReadError::source(e));
            }
            let msg = e.to_string();
            let mut first = Some(e);
            for blob in &group.blobs {
                let e = first
                    .take()
                    .unwrap_or_else(|| VykarError::Other(msg.clone()));
                ctx.source_failure(blob, e)?;
            }
            return Ok(());
        }
    };
    let mut by_pack: HashMap<PackId, Vec<PlannedBlob>> = HashMap::new();
    for (blob, at) in group.blobs.iter().zip(located) {
        match at {
            Located::Gone => ctx.source_failure(
                blob,
                VykarError::ChunkRemovedDuringRead {
                    chunk_id: blob.chunk_id,
                },
            )?,
            Located::At {
                pack_id,
                pack_offset,
                stored_size,
            } => by_pack.entry(pack_id).or_default().push(PlannedBlob {
                chunk_id: blob.chunk_id,
                pack_offset,
                stored_size,
                expected_size: blob.expected_size,
                targets: blob.targets.clone(),
            }),
        }
    }
    for moved in coalesce_groups(by_pack)? {
        if ctx.stopping() {
            return Ok(());
        }
        process_group_with(ctx, &moved, bufs, pw, depth + 1)?;
    }
    Ok(())
}

/// Continue-mode salvage: read `blobs` with one request each, recording the
/// ones that fail. `consecutive` is the run of read failures just before
/// `blobs[0]`.
fn retry_blobs_one_by_one(
    ctx: &BlobCtx<'_>,
    pack_id: &PackId,
    blobs: &[PlannedBlob],
    mut consecutive: usize,
    bufs: &mut ReadBuffers,
    pw: &mut PendingWrite,
) -> std::result::Result<(), ReadError> {
    for (i, blob) in blobs.iter().enumerate() {
        if ctx.stopping() {
            return Ok(());
        }
        let err = match process_blobs(
            ctx,
            pack_id,
            blob.pack_offset,
            u64::from(blob.stored_size),
            std::slice::from_ref(blob),
            bufs,
            pw,
        )? {
            GroupEnd::Done => {
                consecutive = 0;
                continue;
            }
            GroupEnd::Stopped => return Ok(()),
            GroupEnd::PackNotFound => pack_not_found(pack_id),
            GroupEnd::OpenFailed(e) | GroupEnd::ReadFailed { error: e, .. } => e,
        };
        consecutive += 1;
        if consecutive < MAX_CONSECUTIVE_BLOB_READ_ERRORS {
            ctx.source_failure(blob, err)?;
            continue;
        }
        let msg = format!(
            "{err} (rest of the read group not retried after \
             {consecutive} consecutive failures)"
        );
        ctx.source_failure(blob, err)?;
        for rest in blobs.get(i + 1..).unwrap_or_default() {
            ctx.source_failure(rest, VykarError::Other(msg.clone()))?;
        }
        return Ok(());
    }
    Ok(())
}

/// Per-blob retries of a failed group read stop after this many consecutive
/// storage failures; the remaining blobs of the group are marked damaged.
const MAX_CONSECUTIVE_BLOB_READ_ERRORS: usize = 3;

/// Open `[offset, offset + length)` of `pack_id`, then read, decode and
/// write `blobs` (all inside that range) through `ctx.reader`.
///
/// Decode failures are handled here, per blob. Returns how the read ended:
/// - `Done`: every blob handled (written, or recorded as damaged) and flushed.
/// - `ReadFailed { index, .. }`: every blob before `index` has been handled
///   and flushed, none from `index` on has been touched. The caller decides
///   between stopping and salvaging.
/// - `PackNotFound`, `OpenFailed`: nothing was touched.
/// - `Stopped`: the pass is stopping. The write accumulator is abandoned
///   unwritten; the caller cleans up the temp restore root on
///   error/cancellation, so no partial file reaches the final destination.
fn process_blobs(
    ctx: &BlobCtx<'_>,
    pack_id: &PackId,
    offset: u64,
    length: u64,
    blobs: &[PlannedBlob],
    bufs: &mut ReadBuffers,
    pw: &mut PendingWrite,
) -> std::result::Result<GroupEnd, ReadError> {
    let (files, counters, root) = (ctx.files, ctx.counters, ctx.root);
    let mut file_handles = LruHandles::new();

    // Write accumulator — batches consecutive same-file writes into one
    // syscall. Owned by the worker thread; anything an earlier call left
    // behind on a stop is dropped here, never written.
    pw.reset();

    let end = ctx.reader.read_range(
        pack_id,
        offset,
        length,
        blobs,
        bufs,
        || ctx.stopping(),
        |blob, decoded| {
            let decompress_buf = match decoded {
                Ok(buf) => buf,
                Err(e) => return ctx.source_failure(blob, e.into_located()),
            };
            write_targets(
                blob,
                decompress_buf,
                pw,
                &mut file_handles,
                files,
                counters,
                root,
            )?;
            Ok(())
        },
    )?;

    if matches!(end, GroupEnd::Done | GroupEnd::ReadFailed { .. }) {
        // Flush any remaining pending write.
        flush_pending(pw, &mut file_handles, files, counters, root)?;
    }
    Ok(end)
}

/// Write one decoded blob to each of its targets through the accumulator.
fn write_targets(
    blob: &PlannedBlob,
    decompress_buf: &[u8],
    pw: &mut PendingWrite,
    file_handles: &mut LruHandles,
    files: &[PlannedFile],
    counters: &WriteCounters,
    root: &Path,
) -> Result<()> {
    for target in &blob.targets {
        let contiguous = pw.is_active()
            && pw.file_idx == target.file_idx
            && target.file_offset == pw.start + pw.buf.len() as u64;
        let can_append = contiguous && pw.buf.len() + decompress_buf.len() <= MAX_WRITE_BATCH;

        if can_append {
            pw.buf.extend_from_slice(decompress_buf);
            // Eager flush when batch is full.
            if pw.buf.len() >= MAX_WRITE_BATCH {
                write_buf(
                    &pw.buf,
                    pw.file_idx,
                    pw.start,
                    file_handles,
                    files,
                    counters,
                    root,
                )?;
                pw.reset();
            }
        } else {
            // Flush any active pending write first.
            flush_pending(pw, file_handles, files, counters, root)?;

            if contiguous || decompress_buf.len() >= MAX_WRITE_BATCH {
                // Contiguous overflow or standalone large chunk — write
                // directly from decompress_buf so no data lingers in the
                // accumulator.
                write_buf(
                    decompress_buf,
                    target.file_idx,
                    target.file_offset,
                    file_handles,
                    files,
                    counters,
                    root,
                )?;
            } else {
                // Start new accumulation sequence (reuses existing allocation).
                pw.rebind(target.file_idx, target.file_offset);
                pw.buf.extend_from_slice(decompress_buf);
            }
        }
    }
    Ok(())
}

/// Write `buf` to the target file at `offset`.  Opens the (already staged)
/// file on first access.  Counts the bytes in `counters`.
fn write_buf(
    buf: &[u8],
    file_idx: usize,
    offset: u64,
    file_handles: &mut LruHandles,
    files: &[PlannedFile],
    counters: &WriteCounters,
    root: &Path,
) -> Result<()> {
    if file_handles.get(file_idx).is_none() {
        let pf = files
            .get(file_idx)
            .ok_or_else(|| VykarError::Other(format!("file_idx {file_idx} out of range")))?;
        let full_path = root.join(&pf.rel_path);
        // Staging already created and sized the file; never create or
        // truncate here, and never follow a symlink at the leaf.
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true);
        fs::set_nofollow(&mut opts);
        let handle = opts.open(&full_path).map_err(|e| {
            VykarError::Other(format!(
                "failed to open {} for writing: {e}",
                full_path.display()
            ))
        })?;
        file_handles.insert(file_idx, handle);
    }
    let fh = file_handles
        .get(file_idx)
        .ok_or_else(|| VykarError::Other("missing file handle in restore worker".into()))?;
    fs::write_all_at(fh, buf, offset)?;
    counters.wrote(file_idx, buf.len() as u64);
    Ok(())
}

/// Flush the write accumulator to disk if it contains data, then reset it.
fn flush_pending(
    pw: &mut PendingWrite,
    file_handles: &mut LruHandles,
    files: &[PlannedFile],
    counters: &WriteCounters,
    root: &Path,
) -> Result<()> {
    if pw.is_active() && !pw.buf.is_empty() {
        write_buf(
            &pw.buf,
            pw.file_idx,
            pw.start,
            file_handles,
            files,
            counters,
            root,
        )?;
    }
    pw.reset();
    Ok(())
}

#[cfg(test)]
mod tests;
