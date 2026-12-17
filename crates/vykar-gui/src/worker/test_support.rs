//! Worker test harness shared by the handler tests.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use vykar_core::config;
pub(super) use vykar_core::testing::cmd_append;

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
    vykar_core::testing::isolate_process_env();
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

/// The config of repo `nas` at `repo` (AES-256-GCM, the test passphrase in
/// its config, the cache in `<tmp>/cache`) with source `src` at
/// `<tmp>/source`, which is created holding `a.txt` ("hello"). `extra` is
/// inserted before `sources:` (whole top-level blocks).
pub(super) fn nas_yaml(tmp: &Path, repo: &Path, extra: &str) -> String {
    let source = tmp.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("a.txt"), b"hello").unwrap();
    format!(
        "repositories:\n  - url: {}\n    label: nas\n\
         encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
         cache_dir: {}\n\
         {extra}\
         sources:\n  - path: {}\n    label: src\n",
        yaml_str(&repo.display().to_string()),
        yaml_str(vykar_core::testing::TEST_PASSPHRASE),
        yaml_str(&tmp.join("cache").display().to_string()),
        yaml_str(&source.display().to_string()),
    )
}

/// A `hooks:` block in which each of `names` appends its name to `log`.
pub(super) fn logging_hooks(log: &Path, names: &[&str]) -> String {
    let hooks = names
        .iter()
        .map(|name| format!("  {name}: {}\n", yaml_str(&cmd_append(log, name))))
        .collect::<Vec<_>>()
        .concat();
    format!("hooks:\n{hooks}")
}

/// Initialize the first configured repository with the test passphrase.
pub(super) fn init_first_repo(h: &Harness) {
    vykar_core::testing::with_cheap_kdf(|| {
        vykar_core::commands::init::run(
            &h.ctx.runtime.repos.first().unwrap().config,
            vykar_core::testing::TEST_PASSPHRASE,
        )
    })
    .unwrap();
}

/// A worker over [`nas_yaml`] at `<tmp>/repo`, initialized. `extra` gets the
/// temp dir.
pub(super) fn initialized_harness(extra: impl FnOnce(&Path) -> String) -> Harness {
    let h = harness(|tmp| nas_yaml(tmp, &tmp.join("repo"), &extra(tmp)));
    init_first_repo(&h);
    h
}

/// [`initialized_harness`] holding one snapshot of `src`. The events of the
/// setup are drained.
pub(super) fn snapshot_harness() -> Harness {
    let mut h = initialized_harness(|_| String::new());
    super::backup::handle_backup_repo(&mut h.ctx, "nas".into());
    let (logs, errors) = drain(&h.ui_rx);
    assert!(errors.is_empty(), "{errors:?} {logs:?}");
    h
}

pub(super) fn config_path(h: &Harness) -> PathBuf {
    h.tmp.path().join("config.yaml")
}

/// No tmp file of a config write is left behind.
pub(super) fn no_tmp_file(h: &Harness) -> bool {
    !h.tmp.path().join("config.yaml.tmp").exists()
}

/// The worker queued a fetch of every repository's info.
pub(super) fn fetch_queued(h: &Harness) -> bool {
    h.app_rx
        .try_iter()
        .any(|c| matches!(c, AppCommand::FetchAllRepoInfo { .. }))
}

/// The one event among `events` that `pick` accepts; fails unless there is exactly one.
pub(super) fn single<E, T: std::fmt::Debug>(
    events: impl IntoIterator<Item = E>,
    pick: impl FnMut(E) -> Option<T>,
) -> T {
    let mut found: Vec<T> = events.into_iter().filter_map(pick).collect();
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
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

/// Log lines, red-status messages and `RepoModelData` (names, snapshot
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
            UiEvent::RepoModelData { items, snapshots } => models.push((
                items.iter().map(|i| i.name.to_string()).collect(),
                snapshots,
            )),
            _ => {}
        }
    }
    (logs, errors, models)
}
