use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use crossbeam_channel::{Receiver, Sender};
use vykar_core::app;

use crate::cancel::CancelSlot;
use crate::config_forms;
use crate::messages::{AppCommand, RepoInfoData, UiEvent};
use crate::repo_helpers::send_log;
use crate::scheduler;
use crate::view_models::send_structured_data;

mod actions;
mod backup;
mod config_cmds;
mod mount;
mod repo_info;
mod repo_setup;
pub(crate) mod setup;
mod shared;
mod snapshots;
#[cfg(test)]
mod test_support;

/// How the worker shows a local date and time.
const DATE_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

pub(super) struct WorkerContext {
    /// Passphrase policy and the backup cycle; caches accepted passphrases.
    pub(super) service: app::AppService,
    /// Last-known per-repo card data, keyed by repository URL. Lets a
    /// single-repo `FetchRepoInfo` or `RefreshRepoAfterAction` re-emit a
    /// full, in-order `RepoModelData`; the latter skips a repo without a card
    /// (a fetch of every repo is pending).
    pub(super) repo_info: HashMap<String, RepoInfoData>,
    /// Old-format repositories whose upgrade offer was answered (declined,
    /// or the upgrade failed): URL to the format version they are in. The
    /// info refresh after an action (the single repo after a delete, prune,
    /// backup or session clear; every repo after a backup cycle or source
    /// backup) must not ask again each time: only the repo's Retry button or
    /// a config reload re-offers.
    pub(super) upgrade_offer_closed: HashMap<String, u32>,
    pub(super) config_display_path: PathBuf,
    /// The text last sent as ConfigText; None when the file could not be read.
    /// A form edit is refused unless the file on disk still equals it.
    pub(super) config_text_sent: Option<String>,
    /// Revision of the last ConfigForms sent.
    pub(super) config_revision: u64,
    pub(super) runtime: app::RuntimeConfig,

    pub(super) app_tx: Sender<AppCommand>,
    pub(super) ui_tx: Sender<UiEvent>,
    pub(super) sched_notify_tx: Sender<()>,

    pub(super) scheduler: Arc<Mutex<scheduler::SchedulerState>>,
    /// Set while any operation (backup *or* UI read) is running. Drives the
    /// tray "Cancel" item, mirroring the window Cancel button.
    pub(super) operation_running: Arc<AtomicBool>,
    pub(super) cancel_requested: CancelSlot,

    pub(super) scheduler_lock_held: bool,
    pub(super) schedule_paused: bool,

    pub(super) mount: Option<mount::MountHandle>,
}

fn startup(ctx: &mut WorkerContext) {
    // Queued before the scheduler state is loaded: the scheduler thread may
    // enqueue the on-startup order as soon as it is, and the info fetch runs first.
    let _ = ctx.app_tx.send(AppCommand::FetchAllRepoInfo {
        after_backup: false,
    });

    rebuild_scheduler_state(ctx, true);

    send_structured_data(&ctx.ui_tx, &ctx.runtime.repos);

    let path = ctx.config_display_path.clone();
    if let Err(e) = config_cmds::send_config_text(ctx, &path) {
        send_log(
            &ctx.ui_tx,
            format!(
                "Could not read config file for editor ({}): {e}",
                path.display()
            ),
        );
    }

    // `on_startup` is per repository and lives in the scheduler: the repos
    // that ask for it are due now, and the scheduler thread hands them out.
    if ctx.scheduler_lock_held {
        let on_startup = ctx
            .scheduler
            .lock()
            .map(|s| s.due_names(SystemTime::now()))
            .unwrap_or_default();
        if !on_startup.is_empty() {
            send_log(
                &ctx.ui_tx,
                format!(
                    "Scheduled on-startup backup requested by configuration for: {}",
                    on_startup.join(", ")
                ),
            );
        }
    }
}

/// Refresh the scheduler and publish the same resolved configuration to the UI.
/// A reload must not re-trigger a repository's on-startup run.
fn rebuild_scheduler_state(ctx: &mut WorkerContext, honor_on_startup: bool) {
    let schedules: Vec<&vykar_core::config::ScheduleConfig> = ctx
        .runtime
        .repos
        .iter()
        .map(|r| &r.config.schedule)
        .collect();
    let paused = ctx.schedule_paused || !ctx.scheduler_lock_held;

    let mut cadence_errors = Vec::new();
    if let Ok(mut state) = ctx.scheduler.lock() {
        state.set_paused(paused);
        cadence_errors = state.set_repos(
            ctx.runtime
                .repos
                .iter()
                .map(|r| (r.label_or_url().to_string(), r.config.schedule.clone()))
                .collect(),
            SystemTime::now(),
            honor_on_startup,
        );
    }
    // Per-repo, never a global pause: an unschedulable cadence drops that one
    // repo from the timer and leaves the others running, as in the daemon.
    scheduler::send_cadence_errors(&ctx.ui_tx, cadence_errors);
    let _ = ctx.sched_notify_tx.try_send(());

    // The configuration still applies when another process holds the scheduler lock.
    let repo_schedules = ctx
        .runtime
        .repos
        .iter()
        .map(|repo| {
            let brief = config_forms::resolved_cadence(&repo.config.schedule);
            (repo.label_or_url().to_string(), brief.into())
        })
        .collect();
    // Core decides whether the repositories share one cadence.
    let schedule_brief = match app::scheduler::repos_schedule_brief(&schedules, false) {
        per_repo if per_repo == "per-repo" => per_repo,
        _ => schedules
            .first()
            .map_or_else(|| "Off".into(), |s| config_forms::resolved_cadence(s)),
    };
    let _ = ctx.ui_tx.send(UiEvent::ConfigInfo {
        path: ctx.config_display_path.display().to_string(),
        schedule_brief,
        repo_schedules,
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_worker(
    app_tx: Sender<AppCommand>,
    cmd_rx: Receiver<AppCommand>,
    ui_tx: Sender<UiEvent>,
    scheduler: Arc<Mutex<scheduler::SchedulerState>>,
    operation_running: Arc<AtomicBool>,
    cancel_requested: CancelSlot,
    runtime: app::RuntimeConfig,
    scheduler_lock_held: bool,
    sched_notify_tx: Sender<()>,
) {
    let config_display_path = crate::config_helpers::canonical_path(runtime.source.path());

    let mut ctx = WorkerContext {
        service: app::AppService::new(),
        repo_info: HashMap::new(),
        upgrade_offer_closed: HashMap::new(),
        config_display_path,
        config_text_sent: None,
        config_revision: 0,
        runtime,
        app_tx,
        ui_tx,
        sched_notify_tx,
        scheduler,
        operation_running,
        cancel_requested,
        scheduler_lock_held,
        schedule_paused: !scheduler_lock_held,
        mount: None,
    };

    startup(&mut ctx);

    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            AppCommand::RunBackupAll => backup::handle_backup_all(&mut ctx),
            AppCommand::RunBackupRepos { repo_names, order } => {
                backup::handle_backup_repos(&mut ctx, repo_names, order)
            }
            AppCommand::RunBackupRepo { repo_name } => {
                backup::handle_backup_repo(&mut ctx, repo_name)
            }
            AppCommand::RunBackupSource { source_label } => {
                backup::handle_backup_source(&mut ctx, source_label)
            }
            AppCommand::FetchAllRepoInfo { after_backup } => {
                repo_info::handle_fetch_all_repo_info(&mut ctx, after_backup)
            }
            AppCommand::FetchRepoInfo { repo_name } => {
                repo_info::handle_fetch_repo_info(&mut ctx, repo_name)
            }
            AppCommand::RefreshRepoAfterAction { repo_name } => {
                repo_info::handle_refresh_repo_after_action(&mut ctx, repo_name)
            }
            AppCommand::RefreshSnapshots { repo_name } => {
                snapshots::handle_refresh_snapshots(&mut ctx, repo_name)
            }
            AppCommand::FetchSnapshotContents {
                repo_name,
                snapshot_name,
            } => snapshots::handle_fetch_snapshot_contents(&mut ctx, repo_name, snapshot_name),
            AppCommand::RestoreSelected {
                repo_name,
                snapshot,
                dest,
                paths,
            } => actions::handle_restore_selected(&mut ctx, repo_name, snapshot, dest, paths),
            AppCommand::DiffSnapshots {
                repo_name,
                snapshot_a,
                snapshot_b,
            } => actions::handle_diff_snapshots(&mut ctx, repo_name, snapshot_a, snapshot_b),
            AppCommand::DeleteSnapshots {
                repo_name,
                snapshot_names,
            } => actions::handle_delete_snapshots(&mut ctx, repo_name, snapshot_names),
            AppCommand::PruneRepo { repo_name } => actions::handle_prune_repo(&mut ctx, repo_name),
            AppCommand::VerifyData { repo_name } => {
                actions::handle_verify_data(&mut ctx, repo_name)
            }
            AppCommand::FindFiles {
                generation,
                repo_name,
                name_pattern,
            } => actions::handle_find_files(&mut ctx, repo_name, name_pattern, generation),
            AppCommand::OpenConfigFile => config_cmds::handle_open_config_file(&ctx),
            AppCommand::ReloadConfig => config_cmds::handle_reload_config(&mut ctx),
            AppCommand::SwitchConfig => config_cmds::handle_switch_config(&mut ctx),
            AppCommand::SaveAndApplyConfig { yaml_text } => {
                config_cmds::handle_save_and_apply_config(&mut ctx, yaml_text)
            }
            AppCommand::EditConfig {
                edit,
                form,
                revision,
            } => config_cmds::handle_edit_config(&mut ctx, edit, form, revision),
            AppCommand::ClearRepoSessions { repo_name } => {
                config_cmds::handle_clear_repo_sessions(&mut ctx, repo_name)
            }
            AppCommand::SetupProbe(request) => setup::handle_setup_probe(&mut ctx, request),
            AppCommand::SetupCommit {
                request,
                access,
                expect_existing,
            } => setup::handle_setup_commit(&mut ctx, request, access, expect_existing),
            AppCommand::StartMount {
                repo_name,
                snapshot_name,
            } => mount::handle_start_mount(&mut ctx, repo_name, snapshot_name),
            AppCommand::StopMount => mount::handle_stop_mount(&mut ctx),
        }
    }

    // On worker shutdown, stop any active mount so we don't leak a listener.
    mount::handle_stop_mount(&mut ctx);
}

#[cfg(test)]
mod tests {
    use super::test_support::{drain, harness};
    use super::*;

    const ON_STARTUP_LOG: &str = "Scheduled on-startup backup requested by configuration for: nas";

    fn on_startup_harness() -> test_support::Harness {
        harness(|tmp| {
            format!(
                "repositories:\n  - url: '{}'\n    label: nas\n\
                 encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
                 schedule:\n  enabled: true\n  every: 1h\n  on_startup: true\n\
                 sources:\n  - path: '{}'\n",
                tmp.join("repo").display(),
                tmp.display(),
            )
        })
    }

    /// The on-startup run is the scheduler's: startup queues no backup itself,
    /// the info fetch is queued first, and the repo is due in the scheduler.
    #[test]
    fn startup_leaves_the_on_startup_run_to_the_scheduler() {
        let mut h = on_startup_harness();
        startup(&mut h.ctx);

        let cmds: Vec<AppCommand> = h.app_rx.try_iter().collect();
        assert!(
            matches!(
                cmds.as_slice(),
                [AppCommand::FetchAllRepoInfo {
                    after_backup: false
                }]
            ),
            "unexpected commands: {cmds:?}"
        );
        let (logs, _) = drain(&h.ui_rx);
        assert_eq!(
            logs.iter().filter(|m| m.as_str() == ON_STARTUP_LOG).count(),
            1,
            "logs: {logs:?}"
        );
        let due = h.ctx.scheduler.lock().unwrap().due_names(SystemTime::now());
        assert_eq!(due, ["nas"]);
    }

    /// Applying a config (reload, switch, save) never honours `on_startup`.
    #[test]
    fn apply_config_does_not_make_the_on_startup_repo_due() {
        let mut h = on_startup_harness();
        let path = h.tmp.path().join("config.yaml");
        assert!(config_cmds::apply_config(
            &mut h.ctx,
            path,
            false,
            config_cmds::ApplyScope::Full
        ));

        let due = h.ctx.scheduler.lock().unwrap().due_names(SystemTime::now());
        assert!(due.is_empty(), "due after apply: {due:?}");
        let (logs, _) = drain(&h.ui_rx);
        assert!(!logs.iter().any(|m| m == ON_STARTUP_LOG), "logs: {logs:?}");
    }
}
