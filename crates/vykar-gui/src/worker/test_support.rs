//! Worker test harness shared by the handler tests.

use std::collections::HashMap;
use std::path::Path;

use vykar_core::config;

use crate::messages::{AppCommand, SnapshotRefresh, UiEvent};

use super::WorkerContext;

pub(super) struct Harness {
    pub(super) ctx: WorkerContext,
    pub(super) ui_rx: crossbeam_channel::Receiver<UiEvent>,
    pub(super) tmp: tempfile::TempDir,
    /// Commands the worker queued for itself. Held so sends keep succeeding.
    pub(super) app_rx: crossbeam_channel::Receiver<AppCommand>,
    /// Scheduler wake-ups. Held so sends on the context's channels keep succeeding.
    pub(super) sched_rx: crossbeam_channel::Receiver<()>,
}

/// A worker over the config `build_yaml` returns, written to
/// `<tmp>/config.yaml`. `build_yaml` gets the temp dir, so the config can point
/// the repo, sources and `cache_dir` inside it.
pub(super) fn harness(build_yaml: impl FnOnce(&Path) -> String) -> Harness {
    crate::init_test_environment();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("config.yaml");
    let yaml = build_yaml(tmp.path());
    std::fs::write(&path, &yaml).unwrap();

    let (ui_tx, ui_rx) = crossbeam_channel::unbounded();
    let (app_tx, app_rx) = crossbeam_channel::unbounded();
    let (sched_notify_tx, sched_rx) = crossbeam_channel::bounded(1);
    let ctx = WorkerContext {
        service: vykar_core::app::AppService::new(),
        repo_info: HashMap::new(),
        upgrade_offer_closed: Default::default(),
        config_display_path: path.clone(),
        config_text_sent: Some(yaml),
        config_revision: 0,
        runtime: vykar_core::app::RuntimeConfig {
            repos: config::load_and_resolve(&path).unwrap(),
            source: config::ConfigSource::CliArg(path),
        },
        app_tx,
        ui_tx,
        sched_notify_tx,
        scheduler: Default::default(),
        operation_running: Default::default(),
        cancel_requested: Default::default(),
        scheduler_lock_held: true,
        schedule_paused: false,
        mount: None,
    };
    Harness {
        ctx,
        ui_rx,
        tmp,
        app_rx,
        sched_rx,
    }
}

pub(super) fn yaml_str(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// A worker over an initialized repo `nas` (AES-256-GCM, the test passphrase
/// in its config) holding one snapshot of a source with `a.txt` ("hello").
/// The events of the setup are drained.
pub(super) fn snapshot_harness() -> Harness {
    let mut h = harness(|tmp| {
        let source = tmp.join("source");
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(source.join("a.txt"), b"hello").unwrap();
        format!(
            "repositories:\n  - url: {}\n    label: nas\n\
             encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
             cache_dir: {}\n\
             sources:\n  - path: {}\n    label: src\n",
            yaml_str(&tmp.join("repo").display().to_string()),
            yaml_str(vykar_core::testing::TEST_PASSPHRASE),
            yaml_str(&tmp.join("cache").display().to_string()),
            yaml_str(&source.display().to_string()),
        )
    });
    vykar_core::testing::with_cheap_kdf(|| {
        vykar_core::commands::init::run(
            &h.ctx.runtime.repos.first().unwrap().config,
            Some(vykar_core::testing::TEST_PASSPHRASE),
        )
    })
    .unwrap();
    super::backup::handle_backup_repo(&mut h.ctx, "nas".into());
    let (logs, errors) = drain(&h.ui_rx);
    assert!(errors.is_empty(), "{errors:?} {logs:?}");
    h
}

/// Log lines and red-status messages emitted so far.
pub(super) fn drain(rx: &crossbeam_channel::Receiver<UiEvent>) -> (Vec<String>, Vec<String>) {
    let (mut logs, mut errors) = (Vec::new(), Vec::new());
    for event in rx.try_iter() {
        match event {
            UiEvent::LogEntry { message, .. } => logs.push(message),
            UiEvent::ErrorStatus(message) => errors.push(message),
            _ => {}
        }
    }
    (logs, errors)
}

/// Log lines, red-status messages and `RepoModelData` (labels, snapshot
/// intent) emitted so far.
#[allow(clippy::type_complexity)]
pub(super) fn drain_models(
    h: &Harness,
) -> (
    Vec<String>,
    Vec<String>,
    Vec<(Vec<String>, SnapshotRefresh)>,
) {
    let (mut logs, mut errors, mut models) = (Vec::new(), Vec::new(), Vec::new());
    for event in h.ui_rx.try_iter() {
        match event {
            UiEvent::LogEntry { message, .. } => logs.push(message),
            UiEvent::ErrorStatus(message) => errors.push(message),
            UiEvent::RepoModelData {
                labels, snapshots, ..
            } => models.push((labels.iter().map(|l| l.to_string()).collect(), snapshots)),
            _ => {}
        }
    }
    (logs, errors, models)
}

/// Hook command appending `line` (a literal word) to `path`, mirroring
/// `vykar_core::testutil::cmd_append`, which is not visible outside core.
pub(super) fn cmd_append(path: &Path, line: &str) -> String {
    #[cfg(windows)]
    {
        let escaped = path.display().to_string().replace('\'', "''");
        format!("Add-Content -Path '{escaped}' -Value {line}")
    }

    #[cfg(not(windows))]
    {
        format!("echo {line} >> '{}'", path.display())
    }
}
