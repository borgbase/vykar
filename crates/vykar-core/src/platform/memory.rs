//! Returning free allocator memory to the OS at the backup's memory peak.
//!
//! The core never calls allocator-specific functions. The binary may
//! register one (glibc builds register `malloc_trim(0)`), and the backup
//! calls it, rate-limited, when the consumer blocks for an upload slot: the
//! moment the pipeline, open and sealed packs are all full, which is where
//! peak RSS is set.
//!
//! glibc keeps freed sub-threshold blocks (chunk buffers below the 1 MiB
//! mmap threshold) resident inside its arenas. On an S3 backup at 40 ms RTT
//! that was 40-70 MiB at the peak; trimming at the blocking point cut peak
//! RssAnon by a median 40-45 MiB, for wall within noise and CPU about
//! +0.5-1% (also within noise). Trimming every 250 ms instead cost +3% wall
//! and ~3 s of sys time, from refaulting the returned pages, hence the
//! interval.

use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Minimum time between two releases.
const RELEASE_MIN_INTERVAL: Duration = Duration::from_secs(3);

static RELEASE: OnceLock<fn()> = OnceLock::new();
static LAST_RELEASE: Mutex<Option<Instant>> = Mutex::new(None);

/// Register the process's release function; the first registration wins.
/// Call from `main` before any backup starts.
pub fn set_release_free_memory(release: fn()) {
    let _ = RELEASE.set(release);
}

/// Run the registered release function unless one ran within
/// [`RELEASE_MIN_INTERVAL`]. A no-op when none is registered.
pub(crate) fn release_free_memory() {
    let Some(release) = RELEASE.get() else {
        return;
    };
    {
        let mut last = LAST_RELEASE.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if !is_due(*last, now) {
            return;
        }
        *last = Some(now);
    }
    release();
}

fn is_due(last: Option<Instant>, now: Instant) -> bool {
    last.is_none_or(|last| now.saturating_duration_since(last) >= RELEASE_MIN_INTERVAL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_is_rate_limited() {
        let t0 = Instant::now();
        assert!(is_due(None, t0));
        assert!(!is_due(Some(t0), t0));
        assert!(!is_due(
            Some(t0),
            t0 + RELEASE_MIN_INTERVAL - Duration::from_millis(1)
        ));
        assert!(is_due(Some(t0), t0 + RELEASE_MIN_INTERVAL));
    }
}
