//! Process-wide mimalloc tuning for the musl builds, called first thing in main.
//!
//! mimalloc reads its options from the environment before main runs; these
//! only replace the defaults of options the environment did not set, so
//! `MIMALLOC_PURGE_DELAY` and `MIMALLOC_ALLOW_THP` still win.

use std::ffi::{OsString, c_long};

use libmimalloc_sys::{mi_option_set_default, mi_option_t};

/// `mi_option_purge_delay` in the bundled mimalloc v3 (`include/mimalloc.h`);
/// libmimalloc-sys names no constant for it. Pinned by a test.
const MI_OPTION_PURGE_DELAY: mi_option_t = 15;
/// `mi_option_allow_thp` in the bundled mimalloc v3. Pinned by a test.
const MI_OPTION_ALLOW_THP: mi_option_t = 43;

/// Milliseconds mimalloc keeps freed memory before returning it to the
/// kernel (mimalloc's default: 1000). A backup frees a steady stream of
/// multi-MiB buffers, and with the default delay a second's worth of them is
/// still resident at any time. Measured together with `DISABLE_THP` (glibc
/// build linked with mimalloc, 1.5M files over REST, 2026-11-29): peak RSS of
/// a first backup 893 -> 677 MiB and of an incremental 665 -> 491 MiB, for
/// 7-10% more CPU time. 100 ms keeps about three quarters of the first
/// backup's saving and half of an incremental's for 6% more CPU time, so it
/// is not the better trade.
const PURGE_DELAY_MS: c_long = 0;

/// Switch transparent huge pages off for the vykar process (children get
/// them back, see `vykar_core::platform::shell::disable_thp_for_this_process`).
/// mimalloc's arenas are huge-page aligned, so on a kernel with THP enabled
/// a partly used arena region is resident in 2 MiB units. Measured (same
/// setup): with THP left on, purge delay 0 holds 7-8% more peak RSS for 2-3%
/// less CPU time; THP off with mimalloc's default purge delay saves nothing.
const DISABLE_THP: bool = true;

pub(super) fn configure() {
    set_purge_delay_default(PURGE_DELAY_MS);
    if DISABLE_THP
        && !env_sets(
            std::env::vars_os().map(|(name, _)| name),
            "MIMALLOC_ALLOW_THP",
        )
    {
        disable_thp();
    }
}

#[allow(unsafe_code)]
fn set_purge_delay_default(ms: c_long) {
    // SAFETY: mi_option_set_default takes no pointers and only writes
    // mimalloc's static option table, bounds-checked by the index. main calls
    // this before any other thread starts, as the binding's "not thread safe"
    // note requires.
    unsafe { mi_option_set_default(MI_OPTION_PURGE_DELAY, ms) };
}

#[allow(unsafe_code)]
fn disable_thp() {
    // SAFETY: as in `set_purge_delay_default`. This stops mimalloc's own
    // madvise(MADV_HUGEPAGE), which it issues only when large OS pages are
    // enabled and which reads the option on every allocation.
    unsafe { mi_option_set_default(MI_OPTION_ALLOW_THP, 0) };
    // The kernel-side opt-out covers THP the kernel applies on its own
    // ([always]); mimalloc makes the same prctl when MIMALLOC_ALLOW_THP=0.
    #[cfg(target_os = "linux")]
    let _ = vykar_core::platform::shell::disable_thp_for_this_process();
}

/// Whether the environment names `var`. Matched case-insensitively, as
/// mimalloc matches it. Presence is enough: mimalloc interprets the value.
fn env_sets(names: impl IntoIterator<Item = OsString>, var: &str) -> bool {
    names
        .into_iter()
        .any(|name| name.as_encoded_bytes().eq_ignore_ascii_case(var.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    use libmimalloc_sys::{mi_option_get, mi_option_set};

    /// One test, because mimalloc's option table is process-global. In this
    /// test binary mimalloc is linked but not the global allocator; its
    /// option functions work there all the same.
    #[test]
    #[allow(unsafe_code)]
    fn mimalloc_option_indices_and_default_semantics() {
        let mimalloc_env = std::env::vars_os().any(|(name, _)| {
            name.as_encoded_bytes()
                .get(..9)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"MIMALLOC_"))
        });
        if mimalloc_env {
            // A MIMALLOC_* variable may have changed the defaults this test
            // pins against.
            return;
        }

        // SAFETY: the option functions take no pointers and only read or write
        // mimalloc's static option table; the indices are bounds-checked by
        // mimalloc. The test touches the table from this thread only.
        unsafe {
            // No other option of the bundled v3 has the defaults 1000 and 1
            // at these two positions, so a shifted enum fails here.
            assert_eq!(mi_option_get(MI_OPTION_PURGE_DELAY), 1000);
            assert_eq!(mi_option_get(MI_OPTION_ALLOW_THP), 1);
        }

        set_purge_delay_default(0);
        // SAFETY: as above.
        assert_eq!(unsafe { mi_option_get(MI_OPTION_PURGE_DELAY) }, 0);

        // mi_option_set marks the option initialized, exactly as a value from
        // the environment does: the startup default must then leave it alone.
        // SAFETY: as above.
        unsafe { mi_option_set(MI_OPTION_PURGE_DELAY, 500) };
        set_purge_delay_default(0);
        // SAFETY: as above.
        assert_eq!(unsafe { mi_option_get(MI_OPTION_PURGE_DELAY) }, 500);
    }

    #[test]
    fn env_sets_matches_case_insensitively() {
        let names = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        const VAR: &str = "MIMALLOC_ALLOW_THP";
        for set in [
            &["MIMALLOC_ALLOW_THP"][..],
            &["mimalloc_allow_thp"],
            &["Mimalloc_Allow_Thp", "PATH"],
        ] {
            assert!(env_sets(names(set), VAR), "{set:?}");
        }
        for unset in [
            &[][..],
            &["MIMALLOC_ALLOW_THP_X"],
            &["X_MIMALLOC_ALLOW_THP"],
            &["MIMALLOC_PURGE_DELAY"],
        ] {
            assert!(!env_sets(names(unset), VAR), "{unset:?}");
        }
    }
}
