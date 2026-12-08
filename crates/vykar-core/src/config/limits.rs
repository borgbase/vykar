use serde::Deserialize;

use vykar_types::error::{Result, VykarError};

/// Default number of parallel backend connections.
const DEFAULT_CONNECTIONS: usize = 2;
/// Auto mode cap for backup worker threads with a remote repository
/// (`threads: 0`). Each worker adds to the pipeline buffer; four
/// already produce well above what a remote upload sustains, so more only
/// queue data in memory while the uploads catch up.
const AUTO_THREADS_MAX_REMOTE: usize = 4;

/// Pipeline buffer per backup worker thread. The buffer only covers the
/// read-ahead of the workers behind the entry the consumer waits for
/// (streamed reads hand their chunks over as they are classified), so this
/// is roughly each such worker's read-ahead: with `W` workers they share
/// `W × 24 MiB − head reserve` (about 16 MiB at the default chunker).
/// Measured at 4 workers (96 MiB): local full backup −144 MiB peak RSS
/// against 64 MiB per worker unstreamed, +4.4 % wall; 64 MiB total cost
/// +12 % wall, 128 MiB saved 36 MiB less.
const PIPELINE_BYTES_PER_WORKER: usize = 24 * 1024 * 1024;
/// Pipeline buffer floor (one worker; two reach it on their own). It must
/// hold two of the largest packed chunks (at the 16 MiB chunk hard cap), so
/// the head reserve `min(2 × B, P/2)` (`memory_budget::head_reserve`) is
/// at least one packed chunk and the
/// pipeline never exceeds its cap (see `MemoryBudget::begin_pipeline`),
/// with room beside the reserve for a whole-read file of
/// `STREAM_MIN_FILE_BYTES`.
const PIPELINE_BYTES_MIN: usize = 48 * 1024 * 1024;
/// Pipeline buffer cap (reached at 43 workers).
const PIPELINE_BYTES_MAX: usize = 1024 * 1024 * 1024;

/// Minimum value for `limits.threads` (0 = auto).
pub const THREADS_MIN: usize = 0;
/// Maximum value for `limits.threads`.
pub const THREADS_MAX: usize = 128;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceLimitsConfig {
    /// Parallel backend operations (SFTP pool, pack uploads, restore readers).
    /// Pack uploads follow the backend's `BackendProfile::transfer_width`,
    /// restore readers its `BackendProfile::restore_width` (REST/S3: three
    /// per connection up to 8, never fewer than `connections`). Range: 1–16.
    /// Default: 2.
    #[serde(default = "default_connections")]
    pub connections: usize,
    /// CPU worker threads for backup transforms.
    /// 0 = auto: local repos use ceil(cores/2) clamped to [2, 4], or 1 on a single-core host; remote repos use min(cores, 4). 1 = one worker; the walk and the commit stage still run on threads of their own.
    #[serde(default)]
    pub threads: usize,
    /// Unix process niceness target (-20..19). 0 = unchanged. Applied to every
    /// thread for the rest of the process lifetime; never lowered again.
    #[serde(default)]
    pub nice: i32,
    /// Upload bandwidth cap in MiB/s, as an average: each object is admitted
    /// whole and then sent at link speed (over several part streams for large
    /// packs on REST/S3), so the link sees object-sized bursts. 0 = unlimited.
    #[serde(default)]
    pub upload_mib_per_sec: u64,
    /// Download bandwidth cap in MiB/s, as an average (charged per completed
    /// read). 0 = unlimited.
    #[serde(default)]
    pub download_mib_per_sec: u64,
}

fn default_connections() -> usize {
    DEFAULT_CONNECTIONS
}

impl Default for ResourceLimitsConfig {
    fn default() -> Self {
        Self {
            connections: DEFAULT_CONNECTIONS,
            threads: 0,
            nice: 0,
            upload_mib_per_sec: 0,
            download_mib_per_sec: 0,
        }
    }
}

impl ResourceLimitsConfig {
    pub fn validate(&self) -> Result<()> {
        if !(1..=16).contains(&self.connections) {
            return Err(VykarError::Config(format!(
                "limits.connections must be in [1, 16], got {}",
                self.connections
            )));
        }
        if self.threads > THREADS_MAX {
            return Err(VykarError::Config(format!(
                "limits.threads must be in [{THREADS_MIN}, {THREADS_MAX}], got {}",
                self.threads
            )));
        }
        if !(-20..=19).contains(&self.nice) {
            return Err(VykarError::Config(format!(
                "limits.nice must be in [-20, 19], got {}",
                self.nice
            )));
        }
        Ok(())
    }

    /// Auto-resolved backup worker count, accounting for backend locality.
    /// Local repos are I/O-bound and benefit from fewer workers to reduce
    /// channel contention. Remote repos are upload-bound: more workers than
    /// the uploads can drain only fill the pipeline buffer.
    pub fn effective_backup_threads(&self, is_local: bool) -> usize {
        if self.threads > 0 {
            return self.threads;
        }
        auto_backup_threads(
            std::thread::available_parallelism().map_or(2, |n| n.get()),
            is_local,
        )
    }

    /// Pipeline depth derived from connections.
    pub fn effective_pipeline_depth(&self) -> usize {
        self.connections.max(2)
    }

    /// Pipeline buffer size in bytes, derived from worker count.
    ///
    /// Workers stream large files and segments to the consumer chunk by
    /// chunk, so the buffer only has to cover the read-ahead of the workers
    /// behind the one the consumer waits for, not a whole 64 MiB segment
    /// per worker.
    pub fn pipeline_buffer_for_workers(&self, workers: usize) -> usize {
        workers
            .saturating_mul(PIPELINE_BYTES_PER_WORKER)
            .clamp(PIPELINE_BYTES_MIN, PIPELINE_BYTES_MAX)
    }

    /// Segment size in bytes for large-file pipeline splitting (fixed 64 MiB).
    pub fn segment_size_bytes(&self) -> usize {
        64 * 1024 * 1024
    }

    /// Verify-data concurrency: capped at 4 (each thread holds ~128 MiB).
    pub fn verify_data_concurrency(&self) -> usize {
        self.connections.min(4)
    }
}

/// Pure helper for testability (no `available_parallelism()` call).
fn auto_backup_threads(cores: usize, is_local: bool) -> usize {
    if is_local {
        if cores == 1 {
            1
        } else {
            cores.div_ceil(2).clamp(2, 4)
        }
    } else {
        cores.min(AUTO_THREADS_MAX_REMOTE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_backup_threads_local() {
        assert_eq!(auto_backup_threads(1, true), 1);
        assert_eq!(auto_backup_threads(2, true), 2);
        assert_eq!(auto_backup_threads(4, true), 2);
        assert_eq!(auto_backup_threads(8, true), 4);
        assert_eq!(auto_backup_threads(16, true), 4);
    }

    #[test]
    fn auto_backup_threads_remote() {
        assert_eq!(auto_backup_threads(1, false), 1);
        assert_eq!(auto_backup_threads(2, false), 2);
        assert_eq!(auto_backup_threads(4, false), 4);
        assert_eq!(auto_backup_threads(8, false), 4);
        assert_eq!(auto_backup_threads(24, false), 4);
    }

    #[test]
    fn explicit_threads_bypass_auto() {
        let cfg = ResourceLimitsConfig {
            threads: 6,
            ..Default::default()
        };
        assert_eq!(cfg.effective_backup_threads(true), 6);
        assert_eq!(cfg.effective_backup_threads(false), 6);
    }

    #[test]
    fn validate_threads_accepts_bounds() {
        let auto = ResourceLimitsConfig {
            threads: 0,
            ..Default::default()
        };
        assert!(auto.validate().is_ok());

        let max = ResourceLimitsConfig {
            threads: THREADS_MAX,
            ..Default::default()
        };
        assert!(max.validate().is_ok());
    }

    #[test]
    fn validate_threads_rejects_over_max() {
        let cfg = ResourceLimitsConfig {
            threads: THREADS_MAX + 1,
            ..Default::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("limits.threads"),
            "error should mention threads: {err}"
        );
    }

    #[test]
    fn pipeline_buffer_sizing() {
        let cfg = ResourceLimitsConfig::default();
        const MIB: usize = 1024 * 1024;
        assert_eq!(cfg.pipeline_buffer_for_workers(1), 48 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(2), 48 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(3), 72 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(4), 96 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(8), 192 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(42), 1008 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(43), 1024 * MIB);
        assert_eq!(cfg.pipeline_buffer_for_workers(THREADS_MAX), 1024 * MIB);
    }
}
