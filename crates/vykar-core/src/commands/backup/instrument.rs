//! Diagnostic timings of one backup run, logged at debug on target `vykar::stats`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::repo::memory_budget::MemorySnapshot;
use crate::repo::write_session::{WriteMetricsSnapshot, duration_nanos};
use crate::snapshot::SnapshotStats;

/// Tracing target of the summary events (`VYKAR_LOG=warn,vykar::stats=debug`).
pub(crate) const STATS_TARGET: &str = "vykar::stats";

/// A duration summed by several threads (Relaxed; read after they are joined).
#[derive(Debug, Default)]
pub(super) struct StageClock(AtomicU64);

impl StageClock {
    pub(super) fn add(&self, d: Duration) {
        self.0.fetch_add(duration_nanos(d), Ordering::Relaxed);
    }
    pub(super) fn total(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::Relaxed))
    }
}

/// Shared by the walk and worker threads of one pipeline run.
#[derive(Debug, Default)]
pub(super) struct PipelineClocks {
    pub(super) worker_busy: StageClock,
    /// Part of `worker_busy` spent hashing, compressing and encrypting chunks;
    /// the rest is read and cut.
    pub(super) worker_transform: StageClock,
    /// Part of `worker_busy` spent in streamed reads waiting for pipeline
    /// budget (`MemoryBudget::acquire_stream`) and sending parts to the
    /// consumer.
    pub(super) worker_stream_wait: StageClock,
    pub(super) worker_recv_wait: StageClock,
    pub(super) worker_send_wait: StageClock,
    pub(super) walk_budget_wait: StageClock,
    /// Walk blocked sending work items to the workers (the work channel is
    /// full).
    pub(super) walk_send_wait: StageClock,
    /// Walk blocked sending batches of entries that need no read to the
    /// consumer: the walk channel is full, because the consumer lags or
    /// holds batches back at `MAX_BUFFERED_WALK_ENTRIES`.
    pub(super) walk_batch_wait: StageClock,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PipelineTimings {
    pub(crate) workers: usize,
    /// Wall time of the consumer loop.
    pub(crate) wall: Duration,
    /// `wall - consumer_recv_wait`.
    pub(crate) consumer_busy: Duration,
    pub(crate) consumer_recv_wait: Duration,
    /// Upload-cap wait inside the consumer loop (part of `consumer_busy`);
    /// the session-wide total also covers command dumps and the final flush.
    pub(crate) consumer_cap_wait: Duration,
    /// Sums over all workers.
    pub(crate) worker_busy: Duration,
    pub(crate) worker_transform: Duration,
    /// Part of `worker_busy` spent in streamed reads waiting for pipeline
    /// budget (`MemoryBudget::acquire_stream`) and sending parts to the
    /// consumer.
    pub(crate) worker_stream_wait: Duration,
    pub(crate) worker_recv_wait: Duration,
    pub(crate) worker_send_wait: Duration,
    pub(crate) walk_budget_wait: Duration,
    /// Walk blocked sending work items to the workers (the work channel is
    /// full).
    pub(crate) walk_send_wait: Duration,
    /// Walk blocked sending batches of entries that need no read to the
    /// consumer: the walk channel is full, because the consumer lags or
    /// holds batches back at `MAX_BUFFERED_WALK_ENTRIES`.
    pub(crate) walk_batch_wait: Duration,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BackupInstrumentation {
    pub(crate) threads: usize,
    pub(crate) phase1: Duration,
    /// Command dumps plus the walk.
    pub(crate) walk: Duration,
    /// `flush_packs_journal_in_background` at the end of phase 1.
    pub(crate) final_flush: Duration,
    pub(crate) pipeline: Option<PipelineTimings>,
    pub(crate) write: WriteMetricsSnapshot,
    /// The write session's memory budget after the final flush.
    pub(crate) memory: MemorySnapshot,
}

/// Shares of one pipeline run's time, in percent rounded to one decimal,
/// derived from [`PipelineTimings`] by [`PipelineTimings::utilization`].
///
/// Worker shares are of `workers × wall`, the others of `wall`. `wall` is
/// the consumer loop's clock, and the worker and walk threads start (and
/// begin to count) slightly before it, so a share or a stage's sum can
/// exceed 100 a little; it is not clamped. A zero `wall` or zero workers
/// gives 0. Ratios only: which stage set the pace is left to the reader.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct PipelineUtilization {
    /// `worker_busy - worker_stream_wait`: reading, cutting and
    /// transforming (`worker_transform` is part of it).
    pub(crate) worker_working: f64,
    /// `worker_stream_wait + worker_send_wait`: waiting for pipeline budget
    /// or for room in the result channel. The stream clock does not tell
    /// the budget wait of a streamed read from its part sends.
    pub(crate) worker_blocked: f64,
    /// `worker_recv_wait`: the work channel was empty. Includes the wait
    /// for the first item and the tail after the walk ended, when there is
    /// nothing left to read.
    pub(crate) worker_input_wait: f64,
    /// `consumer_busy - consumer_cap_wait`: handling entries, the pack
    /// writes included, but not the upload-cap wait.
    pub(crate) consumer_working: f64,
    /// `consumer_cap_wait`: waiting for an upload slot.
    pub(crate) consumer_cap_wait: f64,
    /// `consumer_recv_wait`: neither channel had the next message. With
    /// `consumer_working` and `consumer_cap_wait` it sums to 100.
    pub(crate) consumer_input_wait: f64,
    /// `walk_budget_wait`: the walk waiting to reserve a file's bytes.
    pub(crate) walk_budget_wait: f64,
    /// `walk_send_wait + walk_batch_wait`: the walk blocked on a full work
    /// or walk channel. The walk has no busy clock, so the rest of `wall`
    /// is walking, or the time after the walk ended, which these shares
    /// cannot tell apart.
    pub(crate) walk_blocked: f64,
}

pub(super) fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// `part` as a percentage of `whole`, rounded to one decimal; 0 for a
/// zero `whole`.
fn pct(part: Duration, whole: Duration) -> f64 {
    if whole.is_zero() {
        return 0.0;
    }
    let p = part.as_secs_f64() * 100.0 / whole.as_secs_f64();
    (p * 10.0).round() / 10.0
}

impl PipelineTimings {
    /// The run's time as shares (see [`PipelineUtilization`]). Computed
    /// from the totals once per run.
    pub(crate) fn utilization(&self) -> PipelineUtilization {
        let wall = self.wall;
        let worker_wall = wall.saturating_mul(u32::try_from(self.workers).unwrap_or(u32::MAX));
        PipelineUtilization {
            worker_working: pct(
                self.worker_busy.saturating_sub(self.worker_stream_wait),
                worker_wall,
            ),
            worker_blocked: pct(
                self.worker_stream_wait
                    .saturating_add(self.worker_send_wait),
                worker_wall,
            ),
            worker_input_wait: pct(self.worker_recv_wait, worker_wall),
            consumer_working: pct(
                self.consumer_busy.saturating_sub(self.consumer_cap_wait),
                wall,
            ),
            consumer_cap_wait: pct(self.consumer_cap_wait, wall),
            consumer_input_wait: pct(self.consumer_recv_wait, wall),
            walk_budget_wait: pct(self.walk_budget_wait, wall),
            walk_blocked: pct(
                self.walk_send_wait.saturating_add(self.walk_batch_wait),
                wall,
            ),
        }
    }

    pub(super) fn emit(&self) {
        let u = self.utilization();
        tracing::debug!(
            target: STATS_TARGET,
            workers = self.workers,
            pipeline_wall_ms = ms(self.wall),
            consumer_busy_ms = ms(self.consumer_busy),
            consumer_recv_wait_ms = ms(self.consumer_recv_wait),
            consumer_cap_wait_ms = ms(self.consumer_cap_wait),
            worker_busy_ms = ms(self.worker_busy),
            worker_transform_ms = ms(self.worker_transform),
            worker_stream_wait_ms = ms(self.worker_stream_wait),
            worker_recv_wait_ms = ms(self.worker_recv_wait),
            worker_send_wait_ms = ms(self.worker_send_wait),
            walk_budget_wait_ms = ms(self.walk_budget_wait),
            walk_send_wait_ms = ms(self.walk_send_wait),
            walk_batch_wait_ms = ms(self.walk_batch_wait),
            worker_working_pct = u.worker_working,
            worker_blocked_pct = u.worker_blocked,
            worker_input_wait_pct = u.worker_input_wait,
            consumer_working_pct = u.consumer_working,
            consumer_cap_wait_pct = u.consumer_cap_wait,
            consumer_input_wait_pct = u.consumer_input_wait,
            walk_budget_wait_pct = u.walk_budget_wait,
            walk_blocked_pct = u.walk_blocked,
            "backup pipeline stats"
        );
    }
}

impl BackupInstrumentation {
    pub(super) fn emit(&self, stats: &SnapshotStats) {
        let w = &self.write;
        tracing::debug!(
            target: STATS_TARGET,
            threads = self.threads,
            pipeline = self.pipeline.is_some(),
            phase1_ms = ms(self.phase1),
            walk_ms = ms(self.walk),
            final_flush_ms = ms(self.final_flush),
            nfiles = stats.nfiles,
            original_size = stats.original_size,
            compressed_size = stats.compressed_size,
            deduplicated_size = stats.deduplicated_size,
            data_packs = w.data_packs,
            tree_packs = w.tree_packs,
            data_pack_bytes = w.data_pack_bytes,
            tree_pack_bytes = w.tree_pack_bytes,
            seal_ms = ms(w.seal),
            upload_cap_wait_ms = ms(w.upload_cap_wait),
            final_upload_wait_ms = ms(w.final_upload_wait),
            upload_put_ms = ms(w.upload_put),
            upload_seal_ms = ms(w.upload_seal),
            dup_prepared_chunks = w.dup_prepared_chunks,
            dup_prepared_bytes = w.dup_prepared_bytes,
            memory_ceiling = self.memory.ceiling,
            memory_pipeline_cap = self.memory.pipeline_cap,
            memory_pack_target = self.memory.pack_target,
            memory_peak_pipeline = self.memory.peak_pipeline,
            memory_peak_open_packs = self.memory.peak_open_packs,
            memory_peak_sealed_packs = self.memory.peak_sealed_packs,
            memory_peak_total = self.memory.peak_total,
            "backup write stats"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms_(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn utilization_hand_computed() {
        let t = PipelineTimings {
            workers: 4,
            wall: ms_(1000),
            consumer_busy: ms_(600),
            consumer_recv_wait: ms_(400),
            consumer_cap_wait: ms_(150),
            worker_busy: ms_(3000),
            worker_transform: ms_(2000),
            worker_stream_wait: ms_(500),
            worker_recv_wait: ms_(700),
            worker_send_wait: ms_(250),
            walk_budget_wait: ms_(125),
            walk_send_wait: ms_(300),
            walk_batch_wait: ms_(33),
        };
        assert_eq!(
            t.utilization(),
            PipelineUtilization {
                // (3000 - 500) / 4000
                worker_working: 62.5,
                // (500 + 250) / 4000 = 18.75, rounded
                worker_blocked: 18.8,
                // 700 / 4000
                worker_input_wait: 17.5,
                // (600 - 150) / 1000
                consumer_working: 45.0,
                consumer_cap_wait: 15.0,
                consumer_input_wait: 40.0,
                walk_budget_wait: 12.5,
                // (300 + 33) / 1000
                walk_blocked: 33.3,
            }
        );
    }

    #[test]
    fn utilization_of_zero_wall_or_workers_is_zero() {
        let busy = PipelineTimings {
            workers: 2,
            wall: Duration::ZERO,
            consumer_busy: ms_(5),
            consumer_recv_wait: ms_(5),
            consumer_cap_wait: ms_(5),
            worker_busy: ms_(5),
            worker_transform: ms_(5),
            worker_stream_wait: ms_(5),
            worker_recv_wait: ms_(5),
            worker_send_wait: ms_(5),
            walk_budget_wait: ms_(5),
            walk_send_wait: ms_(5),
            walk_batch_wait: ms_(5),
        };
        let zero = PipelineUtilization::default();
        assert_eq!(busy.utilization(), zero);
        assert_eq!(PipelineTimings::default().utilization(), zero);

        let no_workers = PipelineTimings {
            workers: 0,
            wall: ms_(10),
            ..busy
        };
        let u = no_workers.utilization();
        assert_eq!(u.worker_working, 0.0);
        assert_eq!(u.worker_blocked, 0.0);
        assert_eq!(u.worker_input_wait, 0.0);
        assert_eq!(u.consumer_input_wait, 50.0);
    }

    /// Nested clocks are subtracted from their parent, not added twice,
    /// and an inner clock above its parent saturates instead of wrapping.
    /// A share above 100 is reported as is.
    #[test]
    fn utilization_respects_nesting() {
        let t = PipelineTimings {
            workers: 1,
            wall: ms_(100),
            consumer_busy: ms_(100),
            consumer_cap_wait: ms_(100),
            worker_busy: ms_(80),
            worker_stream_wait: ms_(80),
            worker_send_wait: ms_(20),
            worker_recv_wait: ms_(10),
            ..PipelineTimings::default()
        };
        let u = t.utilization();
        assert_eq!(u.consumer_working, 0.0);
        assert_eq!(u.consumer_cap_wait, 100.0);
        assert_eq!(u.worker_working, 0.0);
        assert_eq!(u.worker_blocked, 100.0);
        assert_eq!(u.worker_input_wait, 10.0);

        let over = PipelineTimings {
            consumer_busy: ms_(50),
            consumer_cap_wait: ms_(60),
            ..t
        };
        assert_eq!(over.utilization().consumer_working, 0.0);
    }
}
