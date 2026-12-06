use std::cell::Cell;

use crate::app::operations::{
    BackupRunEvent, CycleEvent, CycleStep, FullCycleResult, StepOutcome, run_backup_selection,
    run_command_with_hook_warnings, run_command_with_hooks, run_full_cycle,
    run_full_cycle_for_repo, run_hooked_step,
};
use crate::app::passphrase::{
    INCORRECT_PASSPHRASE, PASSPHRASE_PROMPT_CANCELED, PassphraseCache, RepoPassphrase,
};
use crate::app::preflight::UnavailableRepo;
use crate::app::{HookError, OpsError, OpsResult, SkipKind, SkipReason, StepError, StepErrorKind};
use crate::config::{HooksConfig, ResolvedRepo, SourceHooksConfig};
use crate::repo::control::{CancelToken, FnMutSink};
use crate::testutil::{cmd_append, cmd_rename, env_word};
use vykar_types::error::VykarError;

use super::helpers::{
    Reply, ScriptedPrompt, init_repo, make_test_config, make_test_repo, prompt_only, resolved_repo,
    source_entry,
};

#[test]
fn run_backup_selection_rejects_empty_sources() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let config = init_repo(&repo_dir);
    let repo = resolved_repo(config, Vec::new());

    let err = run_backup_selection(
        &repo,
        &[],
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        None,
    )
    .err()
    .unwrap();
    assert!(
        matches!(err, OpsError::Engine(VykarError::Config(msg)) if msg.contains("no sources configured"))
    );
}

#[test]
fn run_backup_selection_returns_created_source_report() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("a.txt"), b"backup-report").unwrap();

    let config = init_repo(&repo_dir);
    let sources = vec![source_entry(&source_dir, "src-a")];
    let repo = resolved_repo(config, sources.clone());

    let report = run_backup_selection(
        &repo,
        &sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        None,
    )
    .unwrap();
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "src-a");
    assert_eq!(report.created[0].source_paths.len(), 1);
    assert!(report.created[0].stats.nfiles > 0);
    assert!(!report.created[0].snapshot_name.is_empty());
}

fn hooked_repo(log: &std::path::Path) -> crate::config::ResolvedRepo {
    let mut repo = make_test_repo("/tmp/repo", None);
    repo.repo_hooks = HooksConfig {
        hooks: [
            ("after", cmd_append(log, "after")),
            (
                "failed",
                cmd_append(log, &env_word("failed:", "VYKAR_ERROR", "")),
            ),
            ("after_check", cmd_append(log, "after_check")),
            (
                "failed_check",
                cmd_append(log, &env_word("failed_check:", "VYKAR_ERROR", "")),
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), vec![v]))
        .collect(),
    };
    repo
}

fn log_lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| l.trim().to_string())
        .collect()
}

#[test]
fn hooked_step_classified_failure_fires_failed_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let repo = hooked_repo(&log);
    let mut steps = Vec::new();
    let mut events = Vec::new();

    let value = run_hooked_step(
        CycleStep::Check,
        &repo,
        &FnMutSink::new(|e: CycleEvent| events.push(e)),
        &mut steps,
        |_| Ok(3usize),
        |n| {
            StepOutcome::Failed(StepError::new(
                StepErrorKind::Other,
                format!("check found {n} error(s)"),
            ))
        },
    );

    assert_eq!(value, Some(3));
    assert!(matches!(
        &steps[..],
        [(CycleStep::Check, StepOutcome::Failed(_))]
    ));
    assert_eq!(
        log_lines(&log),
        vec![
            "failed_check:check found 3 error(s)",
            "failed:check found 3 error(s)"
        ]
    );
    assert!(matches!(
        events.first(),
        Some(CycleEvent::StepStarted(CycleStep::Check))
    ));
    assert!(matches!(
        events.last(),
        Some(CycleEvent::StepFinished(CycleStep::Check, _))
    ));
}

#[test]
fn hooked_step_skipped_fires_after_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let repo = hooked_repo(&log);
    let mut steps = Vec::new();

    run_hooked_step(
        CycleStep::Check,
        &repo,
        &|_| {},
        &mut steps,
        |_| Ok(()),
        |_| StepOutcome::Skipped(SkipReason::new(SkipKind::CheckNotDue, "check not due")),
    );

    assert!(matches!(
        &steps[..],
        [(CycleStep::Check, StepOutcome::Skipped(_))]
    ));
    assert_eq!(log_lines(&log), vec!["after_check", "after"]);
}

#[cfg(unix)]
#[test]
fn hooked_step_before_failure_skips_action_and_warns_before_finish() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = hooked_repo(&log);
    // A failing `failed` hook surfaces as a warning ahead of StepFinished.
    repo.global_hooks = HooksConfig {
        hooks: [
            ("before_prune".to_string(), vec!["false".to_string()]),
            ("failed".to_string(), vec!["false".to_string()]),
        ]
        .into(),
    };
    let mut steps = Vec::new();
    let mut events = Vec::new();
    let mut action_ran = false;

    let value: Option<()> = run_hooked_step(
        CycleStep::Prune,
        &repo,
        &FnMutSink::new(|e: CycleEvent| events.push(e)),
        &mut steps,
        |_| {
            action_ran = true;
            Ok(())
        },
        |_| StepOutcome::Ok,
    );

    assert!(value.is_none());
    assert!(!action_ran);
    assert!(matches!(
        &steps[..],
        [(CycleStep::Prune, StepOutcome::Failed(_))]
    ));
    assert_eq!(log_lines(&log).len(), 1, "repo `failed` hook ran");
    assert!(matches!(
        &events[..],
        [
            CycleEvent::StepStarted(CycleStep::Prune),
            CycleEvent::HookWarning { .. },
            CycleEvent::StepFinished(CycleStep::Prune, StepOutcome::Failed(_)),
        ]
    ));
}

// ── Quiet hook skip (exit 75) ───────────────────────────────────────────────

const CMD_SKIP: &str = "exit 75";

fn hooks(pairs: &[(&str, &str)]) -> HooksConfig {
    HooksConfig {
        hooks: pairs
            .iter()
            .map(|(k, v)| (k.to_string(), vec![v.to_string()]))
            .collect(),
    }
}

/// A real local repo with one small source directory per label.
fn local_repo(tmp: &tempfile::TempDir, labels: &[&str]) -> ResolvedRepo {
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let config = init_repo(&repo_dir);
    let sources = labels
        .iter()
        .map(|label| {
            let dir = tmp.path().join(label);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("a.txt"), label.as_bytes()).unwrap();
            source_entry(&dir, label)
        })
        .collect();
    resolved_repo(config, sources)
}

fn run_cycle(repo: &ResolvedRepo) -> FullCycleResult {
    run_full_cycle_for_repo(
        repo,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        &[],
        UnavailableRepo::Skip,
        &|_| {},
    )
}

fn outcome(result: &FullCycleResult, step: CycleStep) -> &StepOutcome {
    &result
        .steps
        .iter()
        .find(|(s, _)| *s == step)
        .unwrap_or_else(|| panic!("no outcome for {}", step.command_name()))
        .1
}

#[test]
fn cycle_before_backup_skip_skips_every_step() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["src"]);
    let before_check = cmd_append(&log, "before_check");
    repo.repo_hooks = hooks(&[
        ("before_backup", CMD_SKIP),
        ("before_check", before_check.as_str()),
    ]);

    let result = run_cycle(&repo);

    assert_eq!(result.steps.len(), 4);
    assert!(
        result
            .steps
            .iter()
            .all(|(_, o)| matches!(o, StepOutcome::Skipped(_)))
    );
    assert!(!result.has_failures());
    assert_eq!(
        result.backup_skipped().map(|r| r.kind),
        Some(SkipKind::Hook)
    );
    for step in [CycleStep::Prune, CycleStep::Compact, CycleStep::Check] {
        assert!(
            matches!(outcome(&result, step), StepOutcome::Skipped(r)
                if r.kind == SkipKind::BackupSkipped && r.message == "backup skipped"),
            "{:?}",
            result.steps
        );
    }
    assert!(result.backup_report.is_none());
    assert!(
        log_lines(&log).is_empty(),
        "skipped steps run no hooks either"
    );
}

#[test]
fn cycle_before_prune_skip_only_skips_prune() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["src"]);
    repo.config.retention.keep_last = Some(5);
    let before_compact = cmd_append(&log, "before_compact");
    let before_check = cmd_append(&log, "before_check");
    repo.repo_hooks = hooks(&[
        ("before_prune", CMD_SKIP),
        ("before_compact", before_compact.as_str()),
        ("before_check", before_check.as_str()),
    ]);

    let result = run_cycle(&repo);

    assert!(matches!(
        outcome(&result, CycleStep::Backup),
        StepOutcome::Ok
    ));
    assert!(matches!(
        outcome(&result, CycleStep::Prune),
        StepOutcome::Skipped(reason)
            if reason.kind == SkipKind::Hook && reason.message.contains("requested skip")
    ));
    assert!(matches!(
        outcome(&result, CycleStep::Compact),
        StepOutcome::Ok
    ));
    assert!(!result.has_failures(), "{:?}", result.steps);
    assert!(result.backup_skipped().is_none());
    assert_eq!(log_lines(&log), vec!["before_compact", "before_check"]);
}

#[test]
fn one_skipped_source_still_backs_up_the_other() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["kept", "gated"]);
    repo.sources[1].hooks = SourceHooksConfig {
        before: vec![CMD_SKIP.to_string()],
        ..Default::default()
    };
    let after = cmd_append(&log, "after");
    let failed = cmd_append(&log, "failed");
    repo.repo_hooks = hooks(&[("after", after.as_str()), ("failed", failed.as_str())]);

    let report = run_backup_selection(
        &repo,
        &repo.sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        None,
    )
    .unwrap();

    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "kept");
    assert_eq!(report.skipped.len(), 1);
    assert_eq!(report.skipped[0].label, "gated");
    assert_eq!(log_lines(&log), vec!["after"]);
}

#[test]
fn all_sources_skipped_is_a_repo_level_skip() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["one", "two"]);
    for source in &mut repo.sources {
        source.hooks = SourceHooksConfig {
            before: vec![CMD_SKIP.to_string()],
            ..Default::default()
        };
    }
    let after = cmd_append(&log, "after");
    let failed = cmd_append(&log, "failed");
    let finally = cmd_append(&log, "finally");
    repo.repo_hooks = hooks(&[
        ("after", after.as_str()),
        ("failed", failed.as_str()),
        ("finally", finally.as_str()),
    ]);

    let err = run_backup_selection(
        &repo,
        &repo.sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        None,
    )
    .err()
    .unwrap();

    match err {
        OpsError::Skipped(reason) => {
            assert_eq!(reason.kind, SkipKind::Hook);
            assert!(
                reason.message.contains("'one'") && reason.message.contains("'two'"),
                "{reason}"
            );
        }
        other => panic!("expected a skip, got {other}"),
    }
    assert_eq!(log_lines(&log), vec!["finally"]);
}

/// The full cycle over a prompt-only scope (`repo` must have no configured
/// passphrase, see [`prompt_only`]).
fn run_prompted(
    repo: &ResolvedRepo,
    prompt: &mut ScriptedPrompt,
    cache: &mut PassphraseCache,
) -> FullCycleResult {
    let mut pass = RepoPassphrase::new(cache, prompt, &repo.config, None);
    run_full_cycle(
        repo,
        &mut pass,
        &CancelToken::new(),
        false,
        &[],
        UnavailableRepo::Skip,
        &|_| {},
    )
}

#[test]
fn resolver_not_called_when_backup_is_skipped() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    repo.repo_hooks = hooks(&[("before_backup", CMD_SKIP)]);
    let mut prompt = ScriptedPrompt::new(&[]);

    let result = run_prompted(&repo, &mut prompt, &mut PassphraseCache::default());

    assert_eq!(prompt.asks(), 0);
    assert!(result.backup_skipped().is_some());
}

#[test]
fn resolver_runs_once_after_before_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("before_ran");
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    let before_cmd = crate::testutil::cmd_touch(&marker);
    repo.repo_hooks = hooks(&[("before_backup", before_cmd.as_str())]);
    let mut prompt = ScriptedPrompt::new(&[Reply::Value(crate::testing::TEST_PASSPHRASE)]);
    let seen = marker.clone();
    prompt.on_ask = Some(Box::new(move || {
        assert!(seen.exists(), "before hooks run first");
    }));

    let result = run_prompted(&repo, &mut prompt, &mut PassphraseCache::default());

    assert!(!result.has_failures(), "{:?}", result.steps);
    assert_eq!(
        prompt.asks(),
        1,
        "memoized across backup, compact and check"
    );
}

#[test]
fn resolver_failure_is_reported_once_and_fires_failed_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    let failed = cmd_append(&log, "failed");
    let finally = cmd_append(&log, "finally");
    repo.repo_hooks = hooks(&[("failed", failed.as_str()), ("finally", finally.as_str())]);
    let mut prompt = ScriptedPrompt::new(&[Reply::Fail("no route to host")]);

    let result = run_prompted(&repo, &mut prompt, &mut PassphraseCache::default());

    assert_eq!(prompt.asks(), 1);
    assert!(matches!(
        outcome(&result, CycleStep::Backup),
        StepOutcome::Failed(e)
            if e.message.contains("no route to host") && e.kind == StepErrorKind::Other
    ));
    assert!(matches!(
        outcome(&result, CycleStep::Check),
        StepOutcome::Skipped(_)
    ));
    assert!(result.has_failures());
    assert_eq!(log_lines(&log), vec!["failed", "finally"]);
}

#[test]
fn canceled_resolver_skips_the_cycle_without_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    let after = cmd_append(&log, "after");
    let failed = cmd_append(&log, "failed");
    let finally = cmd_append(&log, "finally");
    repo.repo_hooks = hooks(&[
        ("after", after.as_str()),
        ("failed", failed.as_str()),
        ("finally", finally.as_str()),
    ]);
    let mut prompt = ScriptedPrompt::new(&[Reply::Cancel]);

    let result = run_prompted(&repo, &mut prompt, &mut PassphraseCache::default());

    assert!(!result.has_failures());
    assert_eq!(
        result.backup_skipped(),
        Some(&SkipReason::new(
            SkipKind::PassphrasePromptCanceled,
            PASSPHRASE_PROMPT_CANCELED
        ))
    );
    assert_eq!(log_lines(&log), vec!["finally"]);
}

// ── Unavailable local repository ────────────────────────────────────────────

/// A repository at `<tmp>/volume/repo` (not created) with one source, whose
/// backup hooks append their own names to `log`.
fn unavailable_fixture(tmp: &tempfile::TempDir, log: &std::path::Path) -> ResolvedRepo {
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a.txt"), b"data").unwrap();
    let config = make_test_config(&tmp.path().join("volume").join("repo"));
    let mut repo = resolved_repo(config, vec![source_entry(&src, "src")]);
    let cmds: Vec<(&str, String)> = [
        "before_backup",
        "after_backup",
        "failed_backup",
        "finally_backup",
    ]
    .into_iter()
    .map(|name| (name, cmd_append(log, name)))
    .collect();
    let pairs: Vec<(&str, &str)> = cmds.iter().map(|(k, v)| (*k, v.as_str())).collect();
    repo.repo_hooks = hooks(&pairs);
    repo
}

/// The cycle with the configured passphrase removed and a prompt that
/// answers the test passphrase; `calls` counts the prompts.
fn run_counting(
    repo: &ResolvedRepo,
    unavailable: UnavailableRepo,
    calls: &Cell<u32>,
) -> FullCycleResult {
    let mut repo = repo.clone();
    let _env = prompt_only(&mut repo.config);
    let mut prompt = ScriptedPrompt::new(&[Reply::Value(crate::testing::TEST_PASSPHRASE)]);
    let mut cache = PassphraseCache::default();
    let mut pass = RepoPassphrase::new(&mut cache, &mut prompt, &repo.config, None);
    let result = run_full_cycle(
        &repo,
        &mut pass,
        &CancelToken::new(),
        false,
        &[],
        unavailable,
        &|_| {},
    );
    drop(pass);
    calls.set(prompt.asks() as u32);
    result
}

#[test]
fn cycle_skips_unavailable_repo_after_before_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("hooks.log");
    let repo = unavailable_fixture(&tmp, &log);
    let calls = Cell::new(0);

    let result = run_counting(&repo, UnavailableRepo::Skip, &calls);

    assert_eq!(calls.get(), 0, "no passphrase for a missing repository");
    assert!(result.repo_unavailable());
    let reason = result.backup_skipped().expect("backup skipped");
    assert_eq!(reason.kind, SkipKind::RepoUnavailable);
    assert!(
        reason.message.contains("repository not found at") && reason.message.contains("vykar init"),
        "{reason}"
    );
    assert_eq!(result.steps.len(), 4);
    assert!(
        result
            .steps
            .iter()
            .all(|(_, o)| matches!(o, StepOutcome::Skipped(_))),
        "{:?}",
        result.steps
    );
    assert!(!result.has_failures());
    assert!(result.backup_report.is_none());
    assert_eq!(log_lines(&log), vec!["before_backup", "finally_backup"]);
}

#[test]
fn cycle_with_attempt_fails_on_unavailable_repo() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("hooks.log");
    let repo = unavailable_fixture(&tmp, &log);
    let calls = Cell::new(0);

    let result = run_counting(&repo, UnavailableRepo::Attempt, &calls);

    assert!(matches!(
        outcome(&result, CycleStep::Backup),
        StepOutcome::Failed(_)
    ));
    assert!(!result.repo_unavailable());
    let lines = log_lines(&log);
    assert!(lines.iter().any(|l| l == "failed_backup"), "{lines:?}");
    assert!(lines.iter().any(|l| l == "finally_backup"), "{lines:?}");
    assert!(!lines.iter().any(|l| l == "after_backup"), "{lines:?}");
}

#[test]
fn before_hook_that_mounts_the_repository_lets_the_backup_run() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("hooks.log");
    let volume = tmp.path().join("volume");
    let store = tmp.path().join("store");
    let repo_dir = volume.join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    init_repo(&repo_dir);
    std::fs::rename(&volume, &store).unwrap();

    let mut repo = unavailable_fixture(&tmp, &log);
    let mount = cmd_rename(&store, &volume);
    let after = cmd_append(&log, "after_backup");
    let failed = cmd_append(&log, "failed_backup");
    repo.repo_hooks = hooks(&[
        ("before_backup", mount.as_str()),
        ("after_backup", after.as_str()),
        ("failed_backup", failed.as_str()),
    ]);
    let calls = Cell::new(0);

    let result = run_counting(&repo, UnavailableRepo::Skip, &calls);

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Ok),
        "{:?}",
        result.steps
    );
    let report = result.backup_report.as_ref().expect("backup report");
    assert_eq!(report.created.len(), 1);
    assert!(!result.repo_unavailable());
    assert_eq!(log_lines(&log), vec!["after_backup"]);
}

#[test]
fn before_hook_skip_wins_over_unavailability() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("hooks.log");
    let mut repo = unavailable_fixture(&tmp, &log);
    repo.repo_hooks = hooks(&[("before_backup", CMD_SKIP)]);
    let calls = Cell::new(0);

    let result = run_counting(&repo, UnavailableRepo::Skip, &calls);

    assert!(!result.repo_unavailable());
    let reason = result.backup_skipped().expect("backup skipped");
    assert_eq!(reason.kind, SkipKind::Hook);
    assert!(reason.message.contains("requested skip"), "{reason}");
}

// ── Continuing past a failing source ────────────────────────────────────────

/// Point source `idx` at a path that does not exist.
fn break_source(repo: &mut ResolvedRepo, idx: usize) {
    let missing = std::path::Path::new(&repo.sources[idx].paths[0]).join("missing");
    repo.sources[idx].paths = vec![missing.to_string_lossy().to_string()];
}

fn run_collecting(
    repo: &ResolvedRepo,
) -> (
    OpsResult<crate::app::operations::BackupRunReport>,
    Vec<BackupRunEvent>,
) {
    let mut events = Vec::new();
    let result = run_backup_selection(
        repo,
        &repo.sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        Some(&FnMutSink::new(|e: BackupRunEvent| events.push(e))),
    );
    (result, events)
}

fn source_failed_labels(events: &[BackupRunEvent]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|e| match e {
            BackupRunEvent::SourceFailed { label, .. } => Some(label.as_str()),
            _ => None,
        })
        .collect()
}

#[test]
fn missing_source_does_not_stop_the_next_one() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["gone", "ok"]);
    break_source(&mut repo, 0);

    let (result, events) = run_collecting(&repo);
    let report = result.unwrap();

    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "ok");
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].label, "gone");
    assert!(report.aborted.is_none());
    assert!(
        report
            .failure_summary()
            .is_some_and(|s| s.starts_with("source 'gone': "))
    );
    assert_eq!(source_failed_labels(&events), vec!["gone"]);
}

#[test]
fn failed_source_keeps_its_error_kind() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["gone", "ok"]);
    break_source(&mut repo, 0);

    let (result, _) = run_collecting(&repo);
    let report = result.unwrap();

    let error = &report.failed[0].error;
    // A missing source path is a configuration error.
    assert_eq!(error.kind, StepErrorKind::Config);
    // The path is the test's own; the OS error text is std's for it.
    let path = &repo.sources[0].paths[0];
    let os_error = std::fs::metadata(path).unwrap_err();
    assert_eq!(
        report.failure_summary(),
        Some(format!(
            "source 'gone': configuration error: source does not exist: {path}: {os_error}"
        ))
    );
}

#[test]
fn sole_failing_source_returns_its_original_error() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["gone"]);
    break_source(&mut repo, 0);

    let (result, _) = run_collecting(&repo);
    let err = result.err().unwrap();
    assert!(
        matches!(&err, OpsError::Engine(VykarError::Config(msg)) if msg.contains("does not exist")),
        "{err}"
    );
}

#[test]
fn all_failing_sources_name_each_one() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["one", "two"]);
    break_source(&mut repo, 0);
    break_source(&mut repo, 1);

    let (result, events) = run_collecting(&repo);
    let err = result.err().unwrap();
    assert!(
        matches!(&err, OpsError::Engine(VykarError::Other(msg)) if msg.contains("'one'") && msg.contains("'two'")),
        "{err}"
    );
    assert_eq!(source_failed_labels(&events), vec!["one", "two"]);
}

/// With nothing created the repository may never have opened, so the result
/// must be `Err` — an `Ok` would let the GUI cache an unchecked passphrase.
#[test]
fn failed_plus_skipped_with_nothing_created_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["gone", "gated"]);
    break_source(&mut repo, 0);
    repo.sources[1].hooks = SourceHooksConfig {
        before: vec![CMD_SKIP.to_string()],
        ..Default::default()
    };

    let (result, _) = run_collecting(&repo);
    match result {
        Err(OpsError::Engine(VykarError::Other(msg))) => {
            assert!(msg.contains("'gone'") && msg.contains("'gated'"), "{msg}");
        }
        Err(other) => panic!("expected Other, got {other:?}"),
        Ok(report) => panic!("expected Err, got {report:?}"),
    }
}

#[test]
fn source_before_hook_failure_is_source_local() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["hooked", "ok"]);
    repo.sources[0].hooks = SourceHooksConfig {
        before: vec!["exit 1".to_string()],
        ..Default::default()
    };

    let (result, events) = run_collecting(&repo);
    let report = result.unwrap();
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "ok");
    assert_eq!(report.failed[0].label, "hooked");
    assert_eq!(source_failed_labels(&events), vec!["hooked"]);
}

#[cfg(unix)]
#[test]
fn repository_failure_aborts_but_keeps_created_snapshots() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["first", "second", "third"]);
    let config_path = tmp.path().join("repo").join("config");
    // Corrupt the repo config just before the second source opens it.
    repo.sources[1].hooks = SourceHooksConfig {
        before: vec![format!("printf garbage > '{}'", config_path.display())],
        ..Default::default()
    };

    let (result, events) = run_collecting(&repo);
    let report = result.unwrap();

    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "first");
    assert!(report.failed.is_empty());
    let aborted = report.aborted.as_ref().expect("aborted");
    assert_eq!(aborted.label, "second");
    assert!(!aborted.interrupted);
    assert_eq!(aborted.not_attempted, vec!["third"]);
    assert!(report.failure_summary().is_some());
    assert!(source_failed_labels(&events).is_empty());
}

#[test]
fn wrong_passphrase_on_first_source_stays_typed() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("src");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("a.txt"), b"x").unwrap();
    let mut config = super::helpers::make_test_config(&repo_dir);
    config.encryption.mode = crate::config::EncryptionModeConfig::Aes256Gcm;
    crate::commands::init::run(&config, Some("right")).unwrap();
    let sources = vec![
        source_entry(&source_dir, "a"),
        source_entry(&source_dir, "b"),
    ];
    let repo = resolved_repo(config, sources);

    let err = run_backup_selection(
        &repo,
        &repo.sources,
        Some("wrong"),
        &CancelToken::new(),
        false,
        None,
    )
    .err()
    .unwrap();
    assert!(err.is_passphrase_failure(), "{err:?}");
}

#[test]
fn shutdown_before_first_source_is_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = local_repo(&tmp, &["one", "two"]);
    let cancel = CancelToken::new();
    cancel.cancel();

    let err = run_backup_selection(
        &repo,
        &repo.sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &cancel,
        false,
        None,
    )
    .err()
    .unwrap();
    assert!(
        matches!(err, OpsError::Engine(VykarError::Interrupted)),
        "{err:?}"
    );
}

#[test]
fn partial_failure_fires_repo_failed_hook_naming_the_source() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = local_repo(&tmp, &["gone", "ok"]);
    break_source(&mut repo, 0);
    let after = cmd_append(&log, "after");
    let failed = cmd_append(&log, &env_word("failed:", "VYKAR_ERROR", ""));
    repo.repo_hooks = hooks(&[("after", after.as_str()), ("failed", failed.as_str())]);

    let report = run_backup_selection(
        &repo,
        &repo.sources,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        None,
    )
    .unwrap();

    assert_eq!(report.created.len(), 1);
    let lines = log_lines(&log);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("failed:source 'gone':"), "{lines:?}");
}

#[cfg(unix)]
#[test]
fn repo_before_failure_still_delivers_finally_warning() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    repo.repo_hooks = hooks(&[("before", "false"), ("finally", "false")]);

    let (result, events) = run_collecting(&repo);

    assert!(result.is_err());
    assert!(
        events
            .iter()
            .any(|e| matches!(e, BackupRunEvent::HookWarning { .. })),
        "{events:?}"
    );
}

#[test]
fn cycle_with_failed_source_reports_failure_and_skips_maintenance() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["gone", "ok"]);
    repo.config.retention.keep_last = Some(5);
    break_source(&mut repo, 0);
    let mut warnings = Vec::new();

    let result = run_full_cycle_for_repo(
        &repo,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        &[],
        UnavailableRepo::Skip,
        &FnMutSink::new(|e: CycleEvent| {
            if let CycleEvent::StepWarning { step, message } = e {
                warnings.push((step, message));
            }
        }),
    );

    assert!(matches!(
        outcome(&result, CycleStep::Backup),
        StepOutcome::Failed(e) if e.message.contains("'gone'")
    ));
    let report = result.backup_report.as_ref().expect("report kept");
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].source_label, "ok");
    for step in [CycleStep::Prune, CycleStep::Compact] {
        assert!(
            matches!(outcome(&result, step), StepOutcome::Skipped(r) if r.kind == SkipKind::BackupFailed && r.message == "backup failed"),
            "{:?}",
            result.steps
        );
    }
    assert!(!matches!(
        outcome(&result, CycleStep::Check),
        StepOutcome::Skipped(r) if r.kind == SkipKind::BackupFailed && r.message == "backup failed"
    ));
    assert!(result.has_failures());
    assert!(
        warnings
            .iter()
            .any(|(s, m)| *s == CycleStep::Backup && m.contains("'gone'")),
        "{warnings:?}"
    );
}

// ── Standalone command hooks ────────────────────────────────────────────────

#[test]
fn command_hooks_report_warnings() {
    let mut repo = make_test_repo("/tmp/repo", None);
    repo.repo_hooks = hooks(&[("after_prune", "exit 1")]);
    let mut seen = Vec::new();

    let result = run_command_with_hook_warnings(&repo, "prune", &mut |w| seen.push(w), || {
        Ok::<_, OpsError>(7)
    });

    assert_eq!(result.unwrap(), 7);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].contains("exited with 1"), "{seen:?}");
}

#[test]
fn command_hooks_wrapper_matches_reporting_variant() {
    let mut repo = make_test_repo("/tmp/repo", None);
    repo.repo_hooks = hooks(&[("before_prune", CMD_SKIP)]);

    let result = run_command_with_hooks(&repo, "prune", || Ok::<_, OpsError>(()));

    assert!(matches!(result, Err(OpsError::Skipped(_))), "{result:?}");
}

#[derive(Debug)]
enum TestErr {
    Ops(OpsError),
    Mine(String),
}

impl std::fmt::Display for TestErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ops(e) => e.fmt(f),
            Self::Mine(m) => f.write_str(m),
        }
    }
}

impl From<OpsError> for TestErr {
    fn from(e: OpsError) -> Self {
        Self::Ops(e)
    }
}

impl HookError for TestErr {
    fn is_skip(&self) -> bool {
        matches!(self, Self::Ops(OpsError::Skipped(_)))
    }
}

#[test]
fn hooked_command_keeps_a_caller_error_type() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = make_test_repo("/tmp/repo", None);
    let failed = cmd_append(&log, &env_word("failed:", "VYKAR_ERROR", ""));
    repo.repo_hooks = hooks(&[("failed_prune", failed.as_str())]);

    let result = run_command_with_hooks(&repo, "prune", || {
        Err::<(), _>(TestErr::Mine("boom".into()))
    });

    assert!(
        matches!(&result, Err(TestErr::Mine(m)) if m == "boom"),
        "{result:?}"
    );
    assert_eq!(log_lines(&log), vec!["failed:boom"]);

    repo.repo_hooks = hooks(&[("before_prune", CMD_SKIP)]);
    let result = run_command_with_hooks(&repo, "prune", || Ok::<(), TestErr>(()));
    assert!(
        matches!(result, Err(TestErr::Ops(OpsError::Skipped(_)))),
        "{result:?}"
    );
}

// ── Passphrase retry inside a step ──────────────────────────────────────────

/// `local_repo` whose backup hooks append their own names to `log`.
fn backup_hooked_repo(tmp: &tempfile::TempDir, log: &std::path::Path) -> ResolvedRepo {
    let mut repo = local_repo(tmp, &["src"]);
    let cmds: Vec<(&str, String)> = [
        "before_backup",
        "after_backup",
        "failed_backup",
        "finally_backup",
    ]
    .into_iter()
    .map(|name| (name, cmd_append(log, name)))
    .collect();
    let pairs: Vec<(&str, &str)> = cmds.iter().map(|(k, v)| (*k, v.as_str())).collect();
    repo.repo_hooks = hooks(&pairs);
    repo
}

/// Also the GUI's former `cycle_retries_a_wrong_dialog_entry_once_without_rerunning_hooks`.
#[test]
fn refused_passphrase_is_retried_inside_the_step() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = backup_hooked_repo(&tmp, &log);
    let _env = prompt_only(&mut repo.config);
    let mut prompt = ScriptedPrompt::new(&[
        Reply::Value("wrong"),
        Reply::Value(crate::testing::TEST_PASSPHRASE),
    ]);
    let mut cache = PassphraseCache::default();

    let result = run_prompted(&repo, &mut prompt, &mut cache);

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Ok),
        "{:?}",
        result.steps
    );
    assert!(!result.has_failures(), "{:?}", result.steps);
    assert_eq!(
        prompt.reasons,
        vec![None, Some(INCORRECT_PASSPHRASE.to_string())]
    );
    assert_eq!(
        cache.get(&repo.config).as_deref().map(String::as_str),
        Some(crate::testing::TEST_PASSPHRASE)
    );
    assert_eq!(
        log_lines(&log),
        vec!["before_backup", "after_backup", "finally_backup"]
    );
}

#[test]
fn refused_passphrase_without_retry_fails_as_passphrase_and_check_still_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    repo.config.check.max_percent = 100;
    repo.config.encryption.passphrase = Some("wrong".into());
    let mut prompt = ScriptedPrompt::new(&[]);
    let mut cache = PassphraseCache::default();

    let result = run_prompted(&repo, &mut prompt, &mut cache);

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Failed(e) if e.kind == StepErrorKind::Passphrase),
        "{:?}",
        result.steps
    );
    assert!(
        matches!(outcome(&result, CycleStep::Check), StepOutcome::Failed(e) if e.kind == StepErrorKind::Passphrase),
        "{:?}",
        result.steps
    );
    assert_eq!(prompt.asks(), 0);
    assert!(!cache.contains(&repo.config));
}

#[test]
fn source_that_gives_up_skips_check() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    repo.config.check.max_percent = 100;
    let mut prompt = ScriptedPrompt::new(&[
        Reply::Value("wrong"),
        Reply::Value("wrong"),
        Reply::Value("wrong"),
    ]);
    let mut cache = PassphraseCache::default();

    let result = run_prompted(&repo, &mut prompt, &mut cache);

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Failed(e) if e.kind == StepErrorKind::Passphrase),
        "{:?}",
        result.steps
    );
    assert!(
        matches!(outcome(&result, CycleStep::Check), StepOutcome::Skipped(r) if r.kind == SkipKind::BackupFailed && r.message == "backup failed"),
        "{:?}",
        result.steps
    );
    assert_eq!(prompt.asks(), 3);
    assert!(!cache.contains(&repo.config));
}

#[test]
fn retry_cancel_skips_the_step() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let mut repo = backup_hooked_repo(&tmp, &log);
    let _env = prompt_only(&mut repo.config);
    let mut prompt = ScriptedPrompt::new(&[Reply::Value("wrong"), Reply::Cancel]);

    let result = run_prompted(&repo, &mut prompt, &mut PassphraseCache::default());

    assert!(!result.has_failures(), "{:?}", result.steps);
    assert_eq!(
        result.backup_skipped(),
        Some(&SkipReason::new(
            SkipKind::PassphrasePromptCanceled,
            PASSPHRASE_PROMPT_CANCELED
        ))
    );
    assert_eq!(log_lines(&log), vec!["before_backup", "finally_backup"]);
}

#[test]
fn passphrase_is_not_accepted_without_an_open() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    let _env = prompt_only(&mut repo.config);
    repo.repo_hooks = hooks(&[("before_backup", "exit 3")]);
    let mut prompt = ScriptedPrompt::new(&[Reply::Value(crate::testing::TEST_PASSPHRASE)]);
    let mut cache = PassphraseCache::default();

    let result = run_prompted(&repo, &mut prompt, &mut cache);

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Failed(e) if e.kind == StepErrorKind::Hook),
        "{:?}",
        result.steps
    );
    assert!(
        matches!(outcome(&result, CycleStep::Check), StepOutcome::Skipped(r) if r.kind == SkipKind::CheckNotConfigured && r.message == "check not configured"),
        "{:?}",
        result.steps
    );
    assert!(!cache.contains(&repo.config));
}

#[test]
fn unknown_source_filter_is_a_config_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = local_repo(&tmp, &["src"]);

    let result = run_full_cycle_for_repo(
        &repo,
        Some(crate::testing::TEST_PASSPHRASE),
        &CancelToken::new(),
        false,
        &["nope".to_string()],
        UnavailableRepo::Skip,
        &|_| {},
    );

    assert!(
        matches!(outcome(&result, CycleStep::Backup), StepOutcome::Failed(e) if e.kind == StepErrorKind::Config),
        "{:?}",
        result.steps
    );
}

// ── One repository handle from prune onward ─────────────────────────────────

/// `local_repo` with `keep_last: 1` and a full check, backed up once.
fn maintained_repo(tmp: &tempfile::TempDir, labels: &[&str]) -> ResolvedRepo {
    let mut repo = local_repo(tmp, labels);
    repo.config.retention.keep_last = Some(1);
    repo.config.check.max_percent = 100;
    let first = run_cycle(&repo);
    assert!(!first.has_failures(), "{:?}", first.steps);
    repo
}

#[test]
fn cycle_opens_once_from_prune_on() {
    for labels in [&["src"][..], &["a", "b"][..]] {
        let tmp = tempfile::tempdir().unwrap();
        let repo = maintained_repo(&tmp, labels);

        let (result, opens) = crate::repo::count_repo_opens(|| run_cycle(&repo));

        // One open per backup source, one for prune, compact and check.
        assert_eq!(opens, labels.len() + 1, "{labels:?}");
        for step in [
            CycleStep::Backup,
            CycleStep::Prune,
            CycleStep::Compact,
            CycleStep::Check,
        ] {
            assert!(
                matches!(outcome(&result, step), StepOutcome::Ok),
                "{:?}",
                result.steps
            );
        }
        assert_eq!(result.prune_stats.as_ref().unwrap().pruned, labels.len());
        let check = result.check_result.as_ref().unwrap();
        assert!(!check.skipped);
        assert!(check.errors.is_empty(), "{:?}", check.errors);
        assert_eq!(check.snapshots_checked, labels.len());
    }
}

#[test]
fn cycle_session_opens_at_compact_when_prune_skips() {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = local_repo(&tmp, &["src"]);
    repo.config.check.max_percent = 100;

    let (result, opens) = crate::repo::count_repo_opens(|| run_cycle(&repo));

    assert!(
        matches!(outcome(&result, CycleStep::Prune), StepOutcome::Skipped(r) if r.kind == SkipKind::NoRetentionRules && r.message == "no retention rules"),
        "{:?}",
        result.steps
    );
    assert!(!result.has_failures(), "{:?}", result.steps);
    assert!(!result.check_result.as_ref().unwrap().skipped);
    // The backup's open, then one session opened by compact and reused by check.
    assert_eq!(opens, 2);
}

/// One run with three sources unwraps the repository key once; a second run
/// starts with a new memo and derives again.
#[test]
fn multi_source_backup_derives_key_once() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = local_repo(&tmp, &["a", "b", "c"]);
    let run = || {
        run_backup_selection(
            &repo,
            &repo.sources,
            Some(crate::testing::TEST_PASSPHRASE),
            &CancelToken::new(),
            false,
            None,
        )
        .unwrap()
    };

    let before = crate::repo::key_derivations();
    let report = run();
    assert_eq!(report.created.len(), 3);
    assert_eq!(crate::repo::key_derivations() - before, 1);

    let before = crate::repo::key_derivations();
    let report = run();
    assert_eq!(report.created.len(), 3);
    assert_eq!(crate::repo::key_derivations() - before, 1);
}
