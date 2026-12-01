//! The bare `vykar` command and the daemon's cycle output: rendering of the
//! app service's cycle events on stdout/stderr.

use std::io::IsTerminal;
use std::process::ExitCode;
use std::sync::atomic::Ordering;

use vykar_common::display::format_duration_seconds;
use vykar_core::app::AppService;
use vykar_core::app::operations::{CycleEvent, CycleStep, FullCycleResult, StepOutcome};
use vykar_core::app::passphrase::PassphrasePrompt;
use vykar_core::app::service::{AppEvent, CycleReport, CycleRequest};
use vykar_core::config::ResolvedRepo;
use vykar_core::repo::control::FnMutSink;

use crate::cmd;
use crate::cmd::check::{format_check_progress, print_check_summary};
use crate::dispatch::warn_if_untrusted_rest;
use crate::format::print_backup_report;
use crate::progress::BackupProgressRenderer;
use crate::{EXIT_ERROR, EXIT_INTERRUPTED, EXIT_PARTIAL, signal};

/// Renders one repository's cycle at a time: step headers, backup progress,
/// step details and the summary table.
pub(crate) struct CycleRenderer {
    verbose: u8,
    is_tty: bool,
    show_progress: bool,
    backup: Option<BackupProgressRenderer>,
    started: Option<std::time::Instant>,
    /// The backup step's warnings (one per failed source), held until the
    /// step finishes; see [`unreported_backup_warnings`].
    backup_warnings: Vec<String>,
}

impl CycleRenderer {
    pub(crate) fn new(verbose: u8) -> Self {
        let is_tty = std::io::stderr().is_terminal();
        Self {
            verbose,
            is_tty,
            show_progress: is_tty || verbose > 0,
            backup: None,
            started: None,
            backup_warnings: Vec::new(),
        }
    }

    pub(crate) fn repo_started(&mut self) {
        self.started = Some(std::time::Instant::now());
    }

    pub(crate) fn on_cycle_event(&mut self, event: &CycleEvent) {
        match event {
            CycleEvent::StepStarted(step) => {
                eprintln!("==> Starting {}", step.command_name());
                if matches!(step, CycleStep::Backup) {
                    // One renderer serves every repository and daemon cycle.
                    self.backup_warnings.clear();
                    if self.show_progress {
                        self.backup = Some(BackupProgressRenderer::new(self.verbose, self.is_tty));
                    }
                }
            }
            CycleEvent::StepFinished(step, outcome) => {
                if matches!(step, CycleStep::Backup) {
                    if let Some(ref mut r) = self.backup {
                        r.finish();
                    }
                    self.backup = None;
                }
                if let StepOutcome::Failed(e) = outcome {
                    eprintln!("Error: {e}");
                }
                if matches!(step, CycleStep::Backup) {
                    for message in unreported_backup_warnings(&self.backup_warnings, outcome) {
                        eprintln!("warning: [{}] {message}", step.command_name());
                    }
                    self.backup_warnings.clear();
                }
            }
            CycleEvent::Backup(evt) => {
                if let Some(ref mut r) = self.backup {
                    r.on_event(evt.clone());
                }
            }
            CycleEvent::Check(evt) => {
                format_check_progress(evt);
            }
            // HookWarning: tracing::warn! already fired inside log_hook_errors.
            // Events are for GUI consumers only.
            CycleEvent::HookWarning { .. } => {}
            // The core emits a backup-step warning for each failed source. It
            // is held until the step finishes, where the step's `Error:` line
            // usually names the source already. The passphrase retry loop can
            // emit the same failure once per attempt: keep one.
            CycleEvent::StepWarning {
                step: CycleStep::Backup,
                message,
            } => {
                if !self.backup_warnings.contains(message) {
                    self.backup_warnings.push(message.clone());
                }
            }
            CycleEvent::StepWarning { step, message } => {
                // tracing::warn! already fired inside the step;
                // duplicate to stderr so CLI users see the warning
                // even without the tracing subscriber.
                eprintln!("warning: [{}] {message}", step.command_name());
            }
        }
    }

    pub(crate) fn repo_finished(&mut self, result: &FullCycleResult) {
        // Ensure renderer is cleaned up if cycle ended abruptly (e.g. shutdown).
        if let Some(ref mut r) = self.backup {
            r.finish();
        }
        self.backup = None;
        print_step_details(result);
        print_summary(&result.steps, self.started.take());
    }
}

/// The bare `vykar` command: one cycle over the selection, rendered on
/// stdout/stderr. Returns the core report; [`exit_code`] maps it.
pub(crate) fn run_bare_cycle(
    service: &mut AppService,
    repos: &[ResolvedRepo],
    request: &CycleRequest,
    verbose: u8,
    multi: bool,
    prompt: &mut dyn PassphrasePrompt,
) -> CycleReport {
    let mut renderer = CycleRenderer::new(verbose);
    service.run_cycle(
        repos,
        request,
        prompt,
        signal::shutdown_token(),
        &FnMutSink::new(|event: AppEvent<'_>| match event {
            AppEvent::RepoStarted { repo, .. } => {
                if multi {
                    eprintln!("--- Repository: {} ---", repo.label_or_url());
                }
                warn_if_untrusted_rest(&repo.config, repo.label.as_deref());
                renderer.repo_started();
            }
            AppEvent::Cycle { event, .. } => renderer.on_cycle_event(&event),
            AppEvent::RepoFinished { repo, report } => {
                renderer.repo_finished(&report.result);
                if report.result.repo_unavailable()
                    && let Some(reason) = report.skipped()
                {
                    eprintln!("Warning: skipping '{}' — {reason}", repo.label_or_url());
                }
                // An interrupt is reported once, by `exit_code`.
                if report.result.has_failures() && !signal::SHUTDOWN.load(Ordering::SeqCst) {
                    eprintln!("Error: one or more steps failed");
                }
            }
        }),
    )
}

/// Interrupt, then any failure, then a partial backup, then success.
pub(crate) fn exit_code(report: &CycleReport) -> ExitCode {
    if signal::SHUTDOWN.load(Ordering::SeqCst) {
        eprintln!("Interrupted");
        return ExitCode::from(EXIT_INTERRUPTED);
    }
    if report.has_failures() {
        return ExitCode::from(EXIT_ERROR);
    }
    if report.had_partial() {
        return ExitCode::from(EXIT_PARTIAL);
    }
    ExitCode::SUCCESS
}

/// Print the detailed per-step output (matching what individual CLI wrappers print).
fn print_step_details(result: &FullCycleResult) {
    // Failed sources are reported by the backup step's `Error:` line and the
    // summary row, not here.
    if let Some(ref report) = result.backup_report {
        print_backup_report(report, false);
    }

    // Prune stats
    if let Some(ref stats) = result.prune_stats {
        cmd::prune::print_prune_summary(stats);
    }

    // Compact stats
    if let Some(ref stats) = result.compact_stats {
        cmd::compact::print_compact_summary(stats);
    }

    // Check results (skip summary if check was skipped — the step outcome table already shows it)
    if let Some(ref result) = result.check_result
        && !result.skipped
    {
        print_check_summary(result);
    }
}

/// The buffered backup-step `warnings` that the step's `outcome` does not
/// already report. A failure message from a backup report, or from several
/// failed sources, contains each source's `source '<label>': <error>` text,
/// which is the warning's text: those are dropped. A failure that does not
/// name the source (a single failed source, or a repository error after a
/// source failed, with nothing created) and any other outcome keep them.
fn unreported_backup_warnings<'a>(warnings: &'a [String], outcome: &StepOutcome) -> Vec<&'a str> {
    let failure = match outcome {
        StepOutcome::Failed(e) => Some(e.to_string()),
        StepOutcome::Ok | StepOutcome::Partial | StepOutcome::Skipped(_) => None,
    };
    warnings
        .iter()
        .filter(|w| failure.as_ref().is_none_or(|f| !f.contains(w.as_str())))
        .map(String::as_str)
        .collect()
}

/// Prints the summary table.
fn print_summary(steps: &[(CycleStep, StepOutcome)], start: Option<std::time::Instant>) {
    let elapsed = start.map(|s| s.elapsed()).unwrap_or_default();
    eprintln!();
    eprintln!("=== Summary ===");
    for (step, result) in steps {
        let name = step.command_name();
        match result {
            StepOutcome::Ok => eprintln!("  {name:<12} ok"),
            StepOutcome::Partial => eprintln!("  {name:<12} ok (partial)"),
            StepOutcome::Failed(e) => {
                eprintln!("  {name:<12} FAILED: {e}");
            }
            StepOutcome::Skipped(reason) => eprintln!("  {name:<12} skipped ({reason})"),
        }
    }

    eprintln!(
        "  Duration:    {}",
        format_duration_seconds(elapsed.as_secs() as i64)
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::passphrase::TtyPrompt;
    use vykar_core::app::{SkipKind, SkipReason, StepError, StepErrorKind};
    use vykar_core::testing::conformance;

    fn failed(message: &str) -> StepOutcome {
        StepOutcome::Failed(StepError::new(StepErrorKind::Other, message))
    }

    fn backup_warning(message: &str) -> CycleEvent {
        CycleEvent::StepWarning {
            step: CycleStep::Backup,
            message: message.to_string(),
        }
    }

    /// A warning the failure message already contains is not printed again;
    /// one it does not contain, or any non-failure outcome, keeps it.
    #[test]
    fn unreported_backup_warnings_drops_those_in_the_error() {
        let warnings = vec![
            "source 'a': missing path".to_string(),
            "source 'b': denied".to_string(),
        ];

        let both = failed("source 'a': missing path; source 'b': denied");
        assert!(unreported_backup_warnings(&warnings, &both).is_empty());

        // A repository error after source 'a' failed, before any snapshot.
        let repo_error = failed("source 'b': denied; disk full");
        assert_eq!(
            unreported_backup_warnings(&warnings, &repo_error),
            vec!["source 'a': missing path"]
        );

        // A single failed source: the error lacks the label.
        let raw = failed("missing path");
        assert_eq!(unreported_backup_warnings(&warnings, &raw).len(), 2);

        for outcome in [
            StepOutcome::Ok,
            StepOutcome::Partial,
            StepOutcome::Skipped(SkipReason::new(SkipKind::Hook, "not home")),
        ] {
            assert_eq!(unreported_backup_warnings(&warnings, &outcome).len(), 2);
        }
    }

    /// Backup-step warnings are buffered once each and cleared when the step
    /// finishes and when the next backup step starts.
    #[test]
    fn backup_warnings_are_buffered_deduplicated_and_cleared() {
        let mut r = CycleRenderer::new(0);
        r.on_cycle_event(&CycleEvent::StepStarted(CycleStep::Backup));
        r.on_cycle_event(&backup_warning("source 'a': gone"));
        r.on_cycle_event(&backup_warning("source 'a': gone"));
        r.on_cycle_event(&backup_warning("source 'b': gone"));
        assert_eq!(r.backup_warnings, ["source 'a': gone", "source 'b': gone"]);

        r.on_cycle_event(&CycleEvent::StepFinished(
            CycleStep::Backup,
            failed("source 'a': gone; source 'b': gone"),
        ));
        assert!(r.backup_warnings.is_empty());

        // A cycle that ended without the step finishing leaves nothing for
        // the next repository.
        r.on_cycle_event(&backup_warning("source 'c': gone"));
        r.on_cycle_event(&CycleEvent::StepStarted(CycleStep::Backup));
        assert!(r.backup_warnings.is_empty());

        // Other steps' warnings are printed at once, not buffered.
        r.on_cycle_event(&CycleEvent::StepWarning {
            step: CycleStep::Prune,
            message: "w".to_string(),
        });
        assert!(r.backup_warnings.is_empty());
    }

    /// The bare command's cycle over the conformance fixture reports what the
    /// core cycle does. No prompt is reached: the passphrase is configured.
    #[test]
    fn conformance_bare_cycle() {
        crate::init_test_environment();
        let tmp = tempfile::tempdir().unwrap();
        let repos = conformance::fixture(tmp.path());

        let report = run_bare_cycle(
            &mut AppService::new(),
            &repos,
            &CycleRequest::default(),
            0,
            true,
            &mut TtyPrompt,
        );

        assert_eq!(
            conformance::summary(&report, &repos),
            conformance::EXPECTED_SUMMARY
        );
        assert_eq!(
            conformance::hook_logs(tmp.path()),
            conformance::EXPECTED_HOOKS
        );
        assert_eq!(exit_code(&report), ExitCode::SUCCESS);
    }
}
