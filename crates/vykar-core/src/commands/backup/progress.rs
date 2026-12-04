//! Backup progress: the events a run reports to its sink, and the helpers
//! that emit them.

use tracing::warn;

use crate::repo::control::{CommitEvent, EventSink};
use crate::snapshot::SnapshotStats;
use vykar_common::display::format_count;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileStatus {
    New,
    Modified,
    Unchanged,
}

#[derive(Debug, Clone)]
pub enum BackupProgressEvent {
    SourceStarted {
        source_path: String,
    },
    SourceFinished {
        source_path: String,
    },
    /// A file (or command dump) starts. `reused` is true for a file-cache
    /// hit, whose content is not read: its chunks are reused as they are.
    FileStarted {
        path: String,
        reused: bool,
    },
    /// The running totals. `current_file` names the file just finished
    /// when its content was read (a new or modified file, or a command dump);
    /// it is `None` after a file-cache hit and between the pieces of a
    /// large file.
    StatsUpdated {
        nfiles: u64,
        original_size: u64,
        compressed_size: u64,
        deduplicated_size: u64,
        errors: u64,
        current_file: Option<String>,
    },
    FileProcessed {
        path: String,
        status: FileStatus,
        /// Bytes of new (deduplicated) data added for this file.
        added_bytes: u64,
    },
    /// Emitted at each phase-2 commit stage boundary for progress reporting.
    CommitStage {
        stage: &'static str,
    },
    /// A non-fatal post-commit issue. The snapshot is durably committed.
    /// `tracing::warn!` has already fired; this surfaces the warning to the
    /// event sink (CLI/GUI) since the GUI does not subscribe to tracing.
    Warning {
        message: String,
    },
}

impl From<CommitEvent> for BackupProgressEvent {
    fn from(event: CommitEvent) -> Self {
        match event {
            CommitEvent::Stage { stage } => Self::CommitStage { stage },
            CommitEvent::Warning { message } => Self::Warning { message },
        }
    }
}

pub(crate) fn emit_progress(
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    event: BackupProgressEvent,
) {
    if let Some(sink) = progress {
        sink.emit(event);
    }
}

/// Emit the once-per-source summary warning(s) for macOS cloud-only content
/// that could not be captured. Per-entry `tracing::debug!` lines fire from the
/// walker; these single high-signal lines surface the totals to the CLI/GUI so
/// users notice tens-of-GB of cloud-only content was skipped without flooding
/// the activity log.
///
/// Up to two clauses are emitted. The directory clause is blunt on purpose:
/// an unlistable directory omits an unbounded subtree, not one file.
pub(crate) fn emit_dataless_summary(
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    files: u64,
    dirs: u64,
) {
    if files > 0 {
        let count = format_count(files);
        let msg = format!(
            "dataless: skipped {count} cloud-only files with no prior backup \
             (run while files are downloaded to back them up)"
        );
        emit_warning(progress, msg);
    }
    if dirs > 0 {
        let count = format_count(dirs);
        let msg = format!(
            "dataless: {count} cloud-only directories could not be listed — \
             their contents are absent from this snapshot"
        );
        emit_warning(progress, msg);
    }
}

/// Emit a warning: `tracing::warn!` and `BackupProgressEvent::Warning`
/// always together. The tracing half reaches stderr (via the tracing
/// subscriber in the CLI); the progress event half reaches the GUI log panel.
/// Keeping both sides in one helper prevents drift.
pub(crate) fn emit_warning(progress: Option<&dyn EventSink<BackupProgressEvent>>, msg: String) {
    warn!("{msg}");
    emit_progress(progress, BackupProgressEvent::Warning { message: msg });
}

pub(crate) fn emit_stats_progress(
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    stats: &SnapshotStats,
    current_file: Option<String>,
) {
    emit_progress(
        progress,
        BackupProgressEvent::StatsUpdated {
            nfiles: stats.nfiles,
            original_size: stats.original_size,
            compressed_size: stats.compressed_size,
            deduplicated_size: stats.deduplicated_size,
            errors: stats.errors,
            current_file,
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_event_maps_to_backup_progress() {
        assert!(matches!(
            BackupProgressEvent::from(CommitEvent::Stage { stage: "x" }),
            BackupProgressEvent::CommitStage { stage: "x" }
        ));
        match BackupProgressEvent::from(CommitEvent::Warning {
            message: "w".into(),
        }) {
            BackupProgressEvent::Warning { message } => assert_eq!(message, "w"),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    /// Collect the `Warning` messages `emit_dataless_summary` produces for a
    /// given `(files, dirs)` pair.
    fn dataless_warnings(files: u64, dirs: u64) -> Vec<String> {
        let mut msgs: Vec<String> = Vec::new();
        let sink = crate::repo::control::FnMutSink::new(|evt: BackupProgressEvent| {
            if let BackupProgressEvent::Warning { message } = evt {
                msgs.push(message);
            }
        });
        emit_dataless_summary(Some(&sink), files, dirs);
        msgs
    }

    #[test]
    fn dataless_summary_files_only() {
        let msgs = dataless_warnings(7, 0);
        assert_eq!(msgs.len(), 1, "{msgs:?}");
        assert!(msgs[0].contains("skipped 7 cloud-only files"), "{msgs:?}");
        assert!(!msgs[0].contains("directories"), "{msgs:?}");
    }

    /// The directory clause must say the *contents* are gone — each unlistable
    /// directory omits an unbounded subtree, not one file.
    #[test]
    fn dataless_summary_dirs_only() {
        let msgs = dataless_warnings(0, 3);
        assert_eq!(msgs.len(), 1, "{msgs:?}");
        assert!(
            msgs[0].contains("3 cloud-only directories could not be listed"),
            "{msgs:?}"
        );
        assert!(
            msgs[0].contains("absent from this snapshot"),
            "should spell out that the subtree is missing: {msgs:?}"
        );
    }

    #[test]
    fn dataless_summary_both_clauses() {
        let msgs = dataless_warnings(4, 2);
        assert_eq!(msgs.len(), 2, "{msgs:?}");
        assert!(msgs[0].contains("4 cloud-only files"), "{msgs:?}");
        assert!(msgs[1].contains("2 cloud-only directories"), "{msgs:?}");
    }

    #[test]
    fn dataless_summary_silent_when_nothing_skipped() {
        assert!(dataless_warnings(0, 0).is_empty());
    }
}
