use crate::error::CliResult;

pub(crate) fn parse_size(s: &str) -> CliResult<u64> {
    Ok(vykar_common::display::parse_size(s)?)
}

pub(crate) use vykar_common::display::format_bytes;

fn print_backup_stats(stats: &vykar_core::snapshot::SnapshotStats) {
    if stats.errors > 0 {
        println!(
            "  Files: {}, Errors: {}, Original: {}, Compressed: {}, Deduplicated: {}",
            stats.nfiles,
            stats.errors,
            format_bytes(stats.original_size),
            format_bytes(stats.compressed_size),
            format_bytes(stats.deduplicated_size),
        );
    } else {
        println!(
            "  Files: {}, Original: {}, Compressed: {}, Deduplicated: {}",
            stats.nfiles,
            format_bytes(stats.original_size),
            format_bytes(stats.compressed_size),
            format_bytes(stats.deduplicated_size),
        );
    }
}

/// Report a run stopped by a repository error or interrupt after some snapshots.
fn print_aborted_run(aborted: &vykar_core::app::operations::AbortedRun) {
    let what = if aborted.interrupted {
        "Interrupted"
    } else {
        "Backup stopped"
    };
    eprintln!("{what} at source '{}': {}", aborted.label, aborted.error);
    if !aborted.not_attempted.is_empty() {
        eprintln!("  Not attempted: {}", aborted.not_attempted.join(", "));
    }
}

/// Report cloud-only (macOS `FileProvider`) content that could not be captured.
///
/// Printed after the stats line and deliberately kept out of the exit code:
/// on a machine with iCloud Drive this would otherwise make every run report
/// partial success forever. The directory line is blunt because each unlistable
/// directory omits an entire subtree, not a single file.
fn print_dataless_summary(files: u64, dirs: u64) {
    if files > 0 {
        println!("  Cloud-only files skipped (no prior backup): {files}");
    }
    if dirs > 0 {
        println!(
            "  Cloud-only directories that could not be listed: {dirs} \
             (their contents are absent from this snapshot)"
        );
    }
}

/// Report a backup run's per-source results: for each snapshot created, a
/// stderr warning when files could not be read, then (unless `json`) the
/// `Snapshot created:` block on stdout with its stats and cloud-only summary;
/// then skipped sources and an aborted run on stderr (also under `json`).
///
/// Failed sources are not printed: `vykar backup` reports each one live from
/// `BackupRunEvent::SourceFailed`, the cycle by the backup step's error line
/// and summary row.
pub(crate) fn print_backup_report(
    report: &vykar_core::app::operations::BackupRunReport,
    json: bool,
) {
    for created in &report.created {
        let stats = &created.stats;
        if stats.errors > 0 {
            eprintln!(
                "Warning: {} file(s) could not be read and were excluded from the snapshot",
                stats.errors
            );
        }
        if json {
            continue;
        }
        println!("Snapshot created: {}", created.snapshot_name);
        println!(
            "  Source: {} (label: {})",
            created.source_paths.join(", "),
            created.source_label
        );
        print_backup_stats(stats);
        // Reported, but deliberately not folded into the partial exit code —
        // see `print_dataless_summary`.
        print_dataless_summary(
            created.dataless_files_skipped,
            created.dataless_dirs_skipped,
        );
    }
    for skipped in &report.skipped {
        eprintln!("Skipped source '{}': {}", skipped.label, skipped.reason);
    }
    if let Some(aborted) = &report.aborted {
        print_aborted_run(aborted);
    }
}

pub(crate) fn format_size_with_savings(bytes: u64, reference: u64, label: &str) -> String {
    if reference == 0 {
        return format_bytes(bytes);
    }
    #[allow(
        clippy::cast_precision_loss,
        reason = "human-readable savings percentage; exact byte precision is not required"
    )]
    let pct = (1.0 - bytes as f64 / reference as f64) * 100.0;
    format!("{}  ({:.1}% {label})", format_bytes(bytes), pct)
}
