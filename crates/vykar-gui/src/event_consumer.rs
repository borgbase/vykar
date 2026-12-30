use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crossbeam_channel::Receiver;
use slint::{ComponentHandle, Model, ModelRc, SharedString, StandardListViewItem, VecModel};

use crate::MainWindow;
use crate::controllers;
use crate::controllers::navigation;
use crate::messages::{AppCommand, SnapshotRefresh, UiEvent};
use crate::ui_state;
use crate::view_models::{table_row, to_find_groups_model};

thread_local! {
    static LOG_MODEL: RefCell<Option<Rc<VecModel<ModelRc<StandardListViewItem>>>>> = const { RefCell::new(None) };
}

fn ensure_log_model(ui: &MainWindow) -> Rc<VecModel<ModelRc<StandardListViewItem>>> {
    LOG_MODEL.with(|cell| {
        let mut borrow = cell.borrow_mut();
        if borrow.is_none() {
            let model = Rc::new(VecModel::<ModelRc<StandardListViewItem>>::default());
            ui.set_log_rows(ModelRc::from(model.clone()));
            *borrow = Some(model);
        }
        borrow.as_ref().expect("log model initialized").clone()
    })
}

const MAX_LOG_ROWS: usize = 2_000;
const TRIM_TARGET: usize = 1_800;

/// Insert a 3-column log row (Date, Time, Event) at position 0 (newest first).
/// Trims the model to `TRIM_TARGET` rows when it exceeds `MAX_LOG_ROWS`.
fn prepend_log_entry(
    model: &Rc<VecModel<ModelRc<StandardListViewItem>>>,
    date: &str,
    timestamp: &str,
    message: &str,
) {
    model.insert(0, table_row([date, timestamp, message]));
    if model.row_count() > MAX_LOG_ROWS {
        // Keep the first TRIM_TARGET rows (newest) and drop the rest.
        let keep: Vec<_> = (0..TRIM_TARGET)
            .map(|i| model.row_data(i).expect("row index below trim target"))
            .collect();
        model.set_vec(keep);
    }
}

fn append_log_row(ui: &MainWindow, date: &str, timestamp: &str, message: &str) {
    let model = ensure_log_model(ui);
    prepend_log_entry(&model, date, timestamp, message);
}

/// Append a log row stamped with the current local time. Centralizes the
/// date/time formatting for UI-thread log rows (shares `messages::log_timestamp_now`
/// with the worker's `log_entry_now`).
fn append_log_now(ui: &MainWindow, message: &str) {
    let (date, timestamp) = crate::messages::log_timestamp_now();
    append_log_row(ui, &date, &timestamp, message);
}

/// Clamp `idx` against `len`. Returns `0` for negative or out-of-range indices,
/// `idx` otherwise. `len == 0` always yields `0`.
fn clamp_repo_index(idx: i32, len: usize) -> i32 {
    if len == 0 || idx < 0 || (idx as usize) >= len {
        0
    } else {
        idx
    }
}

/// Resolve the selected repo index against the repo labels that actually
/// loaded. If `pending_name` is set, look it up in `labels` (0 on miss);
/// otherwise clamp `prev_idx` into range.
fn resolve_repo_index(
    labels: &[impl AsRef<str>],
    prev_idx: i32,
    pending_name: Option<&str>,
) -> i32 {
    if labels.is_empty() {
        return 0;
    }
    if let Some(name) = pending_name {
        return labels
            .iter()
            .position(|label| label.as_ref() == name)
            .map(|p| p as i32)
            .unwrap_or(0);
    }
    clamp_repo_index(prev_idx, labels.len())
}

/// Borrowed context handed to the per-domain event handlers. Groups the
/// long-lived channels/handles so handlers stay 2-3 args instead of 6.
struct EventCtx<'a> {
    ui: &'a MainWindow,
    app_tx: &'a crossbeam_channel::Sender<AppCommand>,
    prefs: &'a AtomicBool,
}

fn apply_config_info(ctx: &EventCtx, path: String, schedule_brief: String) {
    ui_state::set_config_path(path.clone());
    ctx.ui.set_config_path(path.into());
    ctx.ui.set_schedule_brief(schedule_brief.into());
    // Eagerly persist so Cmd-Q keeps the config path.
    ui_state::persist_gui_state(ctx.ui, ctx.prefs);
}

/// The repository whose snapshot table to reload after a `RepoModelData`,
/// if any: `current` is the selected repo once the model is applied,
/// `current_has_error` whether its card is in an error state.
fn snapshot_refresh_target(
    refresh: &SnapshotRefresh,
    current: Option<String>,
    current_has_error: bool,
) -> Option<String> {
    let current = current?;
    match refresh {
        SnapshotRefresh::IfHealthy => (!current_has_error).then_some(current),
        SnapshotRefresh::Always => Some(current),
        SnapshotRefresh::AfterActionOn(repo) => (*repo == current).then_some(current),
    }
}

fn apply_repo_model(
    ctx: &EventCtx,
    items: Vec<crate::messages::RepoInfoData>,
    snapshots: SnapshotRefresh,
) {
    ctx.ui.set_repo_loading(false);
    // Resolve the selected repo by name. On first load this consumes the
    // persisted last_repo_name; afterward we just clamp the current index
    // against the filtered labels.
    let pending = ui_state::take_pending_repo_name();
    let prev_idx = ctx.ui.get_current_repo_index();
    let names: Vec<&str> = items.iter().map(|i| i.name.as_str()).collect();
    let new_idx = resolve_repo_index(&names, prev_idx, pending.as_deref());
    // Capture the resolved repo's error state before `replace_repo_model` moves
    // `items`: `snapshot_refresh_target` decides with it below.
    let resolved_has_error = items
        .get(new_idx as usize)
        .map(|i| i.has_error)
        .unwrap_or(false);
    ui_state::replace_repo_model(items);
    // Rebuild the per-repo source model now that the current repo's name is
    // resolvable.
    let current_repo = ui_state::select_repo(ctx.ui, new_idx, !resolved_has_error);

    // Reload the resolved repo's snapshot table once, as the model asks:
    // - after startup, a config apply or Retry, unless its card is in an error
    //   state. A failed card is not auto-re-probed (that would fire a second
    //   passphrase dialog); Retry (→ FetchRepoInfo → a fresh RepoModelData with
    //   has_error: false) then re-triggers the reload on success.
    // - after a backup cycle or source backup, and after a single-repo action
    //   on this repo, even for a failed card: the action changed its snapshots.
    //   An action on another repo reloads nothing: the user switched repo while
    //   it was queued or running, and that switch reloaded the table already.
    if let Some(name) = snapshot_refresh_target(&snapshots, current_repo, resolved_has_error) {
        let _ = ctx
            .app_tx
            .send(AppCommand::RefreshSnapshots { repo_name: name });
    }
}

fn apply_source_model(ctx: &EventCtx, source_items: Vec<crate::messages::SourceInfoData>) {
    crate::tray::set_source_labels(source_items.iter().map(|s| s.label.clone()).collect());

    let current_repo = ui_state::current_repo_name(ctx.ui);
    ui_state::replace_source_model(source_items, current_repo.as_deref());
    ui_state::publish_source_nav(ctx.ui);
}

fn apply_find_results(ctx: &EventCtx, groups: Vec<crate::messages::FindSnapshotGroup>) {
    let total: usize = groups.iter().map(|g| g.rows.len()).sum();
    let snap_count = groups.len();
    ctx.ui.set_find_groups(to_find_groups_model(groups));
    ctx.ui.set_find_has_searched(true);
    ctx.ui
        .set_find_status_text(format!("{total} results across {snap_count} snapshots.").into());
}

fn handle_quit(ctx: &EventCtx) {
    if let Some(s) = ui_state::capture_gui_state(ctx.ui, ctx.prefs) {
        ui_state::set_last_gui_state(s);
    }
    // Best-effort: stop any active mount so the listener is released cleanly.
    let _ = ctx.app_tx.send(AppCommand::StopMount);
    let _ = slint::quit_event_loop();
}

/// Show the main window if hidden and bring it to the front.
pub(crate) fn raise_main_window(ui: &MainWindow) {
    let _ = ui.show();
    #[cfg(target_os = "macos")]
    {
        use objc2::MainThreadMarker;
        use objc2_app_kit::NSApplication;
        if let Some(mtm) = MainThreadMarker::new() {
            let app = NSApplication::sharedApplication(mtm);
            app.unhide(None);
            for window in app.windows().iter() {
                if window.isMiniaturized() {
                    window.deminiaturize(None);
                }
                window.makeKeyAndOrderFront(None);
            }
            app.activate();
        }
    }
}

fn handle_mount_started(ctx: &EventCtx, url: String) {
    ctx.ui.set_is_mount_active(true);
    ctx.ui.set_mount_url(url.clone().into());
    if opener::open_browser(&url).is_err() {
        append_log_now(
            ctx.ui,
            &format!("Mount running at {url} — open it manually"),
        );
    }
}

fn handle_mount_failed(ctx: &EventCtx, message: String) {
    ctx.ui.set_is_mount_active(false);
    ctx.ui.set_mount_url("".into());
    append_log_now(ctx.ui, &format!("Mount failed: {message}"));
}

fn handle_update_available(ctx: &EventCtx, version: String, url: String) {
    ctx.ui.set_update_available(true);
    ctx.ui.set_update_url(url.into());
    append_log_now(ctx.ui, &format!("Update available: v{version}"));
}

pub(crate) fn spawn(
    ui_rx: Receiver<UiEvent>,
    ui_weak: slint::Weak<MainWindow>,
    app_tx: crossbeam_channel::Sender<AppCommand>,
    start_in_background_pref: Arc<AtomicBool>,
) {
    std::thread::spawn(move || {
        while let Ok(event) = ui_rx.recv() {
            let ui_weak = ui_weak.clone();
            let app_tx = app_tx.clone();
            let start_in_background_pref = start_in_background_pref.clone();

            let _ = slint::invoke_from_event_loop(move || {
                let Some(ui) = ui_weak.upgrade() else {
                    return;
                };
                let ctx = EventCtx {
                    ui: &ui,
                    app_tx: &app_tx,
                    prefs: &start_in_background_pref,
                };

                match event {
                    UiEvent::Status(status) => {
                        // A fresh status clears any lingering error state.
                        ui.set_status_error(false);
                        ui.set_status_text(status.into());
                    }
                    UiEvent::ErrorStatus(message) => {
                        ui.set_status_error(true);
                        let summary = if message.to_lowercase().contains("connection refused") {
                            "Connection refused. Check the backup server or view the log.".into()
                        } else {
                            message
                        };
                        ui.set_status_text(summary.into());
                    }
                    UiEvent::LogEntry {
                        date,
                        timestamp,
                        message,
                    } => append_log_row(&ui, &date, &timestamp, &message),
                    UiEvent::ConfigInfo {
                        path,
                        schedule_brief,
                        repo_schedules,
                    } => {
                        ui_state::set_repo_schedules(repo_schedules);
                        apply_config_info(&ctx, path, schedule_brief);
                    }
                    UiEvent::RepoModelLoading { config_switched } => {
                        ui.set_repo_loading(true);
                        if config_switched {
                            // Even identical labels can refer to different repositories.
                            ui_state::set_pending_repo_name(None);
                            ui_state::replace_repo_model(Vec::new());
                            ui_state::select_repo(&ui, 0, false);
                            ui.invoke_clear_find();
                        }
                    }
                    UiEvent::RepoModelData { items, snapshots } => {
                        apply_repo_model(&ctx, items, snapshots)
                    }
                    UiEvent::SourceModelData { items } => apply_source_model(&ctx, items),
                    UiEvent::SnapshotTableData { repo_name, data } => {
                        // A refresh may finish after the user switches repositories.
                        if ui_state::current_repo_name(&ui).as_deref() != Some(repo_name.as_str()) {
                            return;
                        }
                        // Reverse once to newest-first; both the Snapshots table
                        // (default order) and the Summary "latest 3" consume this
                        // same canonical order. Column-header clicks on the
                        // Snapshots table reorder this list in place afterwards.
                        ui_state::replace_snapshot_data(&ui, data);
                    }
                    UiEvent::SnapshotContentsData {
                        repo_name,
                        snapshot_name,
                        items,
                        source_paths,
                        error,
                    } => {
                        controllers::restore::with_window(|rw| match error {
                            Some(error) => controllers::restore::handle_snapshot_contents_failed(
                                rw,
                                &repo_name,
                                &snapshot_name,
                                &error,
                            ),
                            None => controllers::restore::handle_snapshot_contents(
                                rw,
                                &repo_name,
                                &snapshot_name,
                                items,
                                &source_paths,
                            ),
                        });
                    }
                    UiEvent::RestoreFinished { success, message } => {
                        controllers::restore::with_window(|rw| {
                            controllers::restore::handle_restore_finished(rw, success, message);
                        });
                    }
                    UiEvent::DiffResultsData(results) => {
                        controllers::diff::with_window(|dw| {
                            controllers::diff::handle_diff_results(dw, results);
                        });
                    }
                    UiEvent::FindResultsData {
                        generation,
                        repo_name,
                        groups,
                    } => {
                        // Clear or a newer search invalidates results already in flight.
                        if generation == ctx.ui.get_find_generation() {
                            ctx.ui.set_find_results_repo(repo_name.into());
                            apply_find_results(&ctx, groups);
                        }
                    }
                    UiEvent::ConfigText(text) => {
                        ui.set_editor_baseline(text.clone().into());
                        if ui.get_editor_dirty()
                            && !ui.global::<crate::FormState>().get_editor_saving()
                        {
                            return;
                        }
                        ui.set_editor_text(text.into());
                        ui.set_editor_dirty(false);
                        ui.set_editor_status(SharedString::default());
                    }
                    UiEvent::ConfigSaveResult(result) => {
                        ui.global::<crate::FormState>().set_editor_saving(false);
                        let ok = result.is_ok();
                        if let Err(message) = result {
                            ui.set_editor_status(message.into());
                            ui.set_status_error(true);
                            ui.set_status_text(
                                "Configuration not saved. See Configuration editor.".into(),
                            );
                        }
                        navigation::finish(&ui, ok);
                    }
                    UiEvent::ConfigForms(data) => navigation::refresh(&ui, *data),
                    UiEvent::ConfigEditResult { form, error } => {
                        let ok = error.is_none();
                        // The user may have left the form while the save was queued.
                        let status = error.as_ref().map(|e| format!("Changes not saved: {e}"));
                        crate::config_forms::apply_edit_result(&ui, form, error);
                        ui.set_status_error(!ok);
                        ui.set_status_text(status.unwrap_or_else(|| "Idle".into()).into());
                        if ok {
                            ui.global::<crate::FormState>().set_saved(true);
                        }
                        navigation::finish(&ui, ok);
                    }
                    UiEvent::SetupProbeResult(target) => {
                        crate::add_repository::apply_probe_result(&ui, target)
                    }
                    UiEvent::SetupCommitResult { error } => {
                        let ok = error.is_none();
                        crate::add_repository::apply_commit_result(&ui, error);
                        navigation::finish(&ui, ok);
                    }
                    UiEvent::OperationStarted => {
                        // Starting a new operation clears the previous error state.
                        ui.set_status_error(false);
                        ui.set_operation_busy(true);
                        crate::tray::set_operation_busy(true);
                    }
                    UiEvent::OperationFinished => {
                        ui.set_operation_busy(false);
                        crate::tray::set_operation_busy(false);
                    }
                    UiEvent::Quit => {
                        if !navigation::guard(&ui, navigation::Destination::Quit) {
                            handle_quit(&ctx)
                        }
                    }
                    UiEvent::ShowWindow => raise_main_window(&ui),
                    UiEvent::MountStarted { url } => handle_mount_started(&ctx, url),
                    UiEvent::MountStopped => {
                        ui.set_is_mount_active(false);
                        ui.set_mount_url("".into());
                    }
                    UiEvent::MountFailed { message } => handle_mount_failed(&ctx, message),
                    UiEvent::UpdateAvailable { version, url } => {
                        handle_update_available(&ctx, version, url)
                    }
                }
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col_text(
        model: &Rc<VecModel<ModelRc<StandardListViewItem>>>,
        row: usize,
        col: usize,
    ) -> String {
        let row_model = model.row_data(row).unwrap();
        row_model.row_data(col).unwrap().text.to_string()
    }

    #[test]
    fn row_has_three_columns() {
        let model = Rc::new(VecModel::<ModelRc<StandardListViewItem>>::default());
        prepend_log_entry(&model, "Mar 15", "10:30:00", "test event");

        assert_eq!(model.row_count(), 1);
        assert_eq!(col_text(&model, 0, 0), "Mar 15");
        assert_eq!(col_text(&model, 0, 1), "10:30:00");
        assert_eq!(col_text(&model, 0, 2), "test event");
    }

    #[test]
    fn newest_entry_is_at_top() {
        let model = Rc::new(VecModel::<ModelRc<StandardListViewItem>>::default());
        prepend_log_entry(&model, "Mar 14", "09:00:00", "older");
        prepend_log_entry(&model, "Mar 15", "10:00:00", "newer");

        assert_eq!(model.row_count(), 2);
        assert_eq!(col_text(&model, 0, 2), "newer");
        assert_eq!(col_text(&model, 1, 2), "older");
    }

    #[test]
    fn trim_keeps_newest_rows() {
        let model = Rc::new(VecModel::<ModelRc<StandardListViewItem>>::default());
        for i in 0..=MAX_LOG_ROWS {
            prepend_log_entry(&model, "D", "T", &format!("msg-{i}"));
        }

        assert_eq!(model.row_count(), TRIM_TARGET);
        // Row 0 should be the most recently inserted entry.
        assert_eq!(col_text(&model, 0, 2), format!("msg-{MAX_LOG_ROWS}"));
        // Last kept row is the (MAX_LOG_ROWS+1 - TRIM_TARGET)'th newest.
        assert_eq!(
            col_text(&model, TRIM_TARGET - 1, 2),
            format!("msg-{}", MAX_LOG_ROWS + 1 - TRIM_TARGET)
        );
    }

    fn labels(names: &[&str]) -> Vec<SharedString> {
        names.iter().map(|s| (*s).into()).collect()
    }

    #[test]
    fn clamp_empty_returns_zero() {
        assert_eq!(clamp_repo_index(0, 0), 0);
        assert_eq!(clamp_repo_index(5, 0), 0);
        assert_eq!(clamp_repo_index(-1, 0), 0);
    }

    #[test]
    fn clamp_negative_and_out_of_range_fall_back_to_zero() {
        assert_eq!(clamp_repo_index(-1, 3), 0);
        assert_eq!(clamp_repo_index(3, 3), 0);
        assert_eq!(clamp_repo_index(100, 3), 0);
    }

    #[test]
    fn clamp_in_range_is_unchanged() {
        assert_eq!(clamp_repo_index(0, 3), 0);
        assert_eq!(clamp_repo_index(2, 3), 2);
    }

    #[test]
    fn resolve_uses_pending_name_when_present() {
        let ls = labels(&["alpha", "beta", "gamma"]);
        // Even if prev_idx would be valid, the pending name wins.
        assert_eq!(resolve_repo_index(&ls, 0, Some("gamma")), 2);
        assert_eq!(resolve_repo_index(&ls, 2, Some("alpha")), 0);
    }

    #[test]
    fn resolve_pending_name_missing_falls_back_to_zero() {
        // Failed-to-load repos now stay in the model (with an error card), so a
        // pending name only misses when the repo was truly removed from config.
        // In that case we fall back to the first repo.
        let ls = labels(&["alpha", "beta"]);
        assert_eq!(resolve_repo_index(&ls, 1, Some("removed-repo")), 0);
    }

    #[test]
    fn resolve_without_pending_clamps_prev_idx() {
        let ls = labels(&["alpha", "beta"]);
        // Out of range → 0, in range preserved.
        assert_eq!(resolve_repo_index(&ls, 5, None), 0);
        assert_eq!(resolve_repo_index(&ls, -1, None), 0);
        assert_eq!(resolve_repo_index(&ls, 1, None), 1);
    }

    #[test]
    fn snapshot_refresh_target_follows_the_intent() {
        let nas = || Some("nas".to_string());
        let after_nas = SnapshotRefresh::AfterActionOn("nas".into());
        let cases = [
            (SnapshotRefresh::IfHealthy, nas(), false, nas()),
            (SnapshotRefresh::IfHealthy, nas(), true, None),
            (SnapshotRefresh::IfHealthy, None, false, None),
            (SnapshotRefresh::Always, nas(), true, nas()),
            (SnapshotRefresh::Always, None, false, None),
            (SnapshotRefresh::Always, None, true, None),
            // Catch 2: an action on the selected repo reloads a failed card too.
            (after_nas.clone(), nas(), true, nas()),
            (after_nas.clone(), nas(), false, nas()),
            (after_nas.clone(), Some("other".into()), false, None),
            (after_nas, None, false, None),
        ];
        for (refresh, current, has_error, want) in cases {
            assert_eq!(
                snapshot_refresh_target(&refresh, current.clone(), has_error),
                want,
                "{refresh:?} {current:?} has_error={has_error}"
            );
        }
    }

    #[test]
    fn resolve_empty_labels_yields_zero() {
        let empty: Vec<SharedString> = Vec::new();
        assert_eq!(resolve_repo_index(&empty, 3, Some("anything")), 0);
        assert_eq!(resolve_repo_index(&empty, 0, None), 0);
    }
}
