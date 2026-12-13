use crossbeam_channel::Sender;
use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};

use super::navigation::{self, Destination};
use crate::add_repository;
use crate::add_sources;
use crate::cancel::CancelSlot;
use crate::config_forms;
use crate::controllers;
use crate::messages::{AppCommand, FormId, UiEvent};
use crate::repo_helpers::send_log;
use crate::repo_settings;
use crate::source_form;
use crate::ui_state;
use crate::view_models::to_find_groups_model;
use crate::{FormState, MainWindow, Page, TreeRowData};
use vykar_core::config::edit::ConfigEdit;

fn wire_recovery_button(
    ui: &MainWindow,
    app_tx: &Sender<AppCommand>,
    register: impl FnOnce(&MainWindow, Box<dyn Fn() + 'static>),
    dialog_title: &'static str,
    prompt_template: &'static str,
    make_command: impl Fn(String) -> AppCommand + 'static,
) {
    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    let cb = Box::new(move || {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        let Some(repo_name) = ui_state::current_repo_name(&ui) else {
            return;
        };
        let prompt = prompt_template.replace("{repo}", &repo_name);
        let confirmed = tinyfiledialogs::message_box_yes_no(
            dialog_title,
            &prompt,
            tinyfiledialogs::MessageBoxIcon::Warning,
            tinyfiledialogs::YesNo::No,
        );
        if confirmed == tinyfiledialogs::YesNo::Yes {
            let _ = tx.send(make_command(repo_name));
        }
    });
    register(ui, cb);
}

/// Wire every MainWindow callback. Thin dispatcher over the per-domain
/// `wire_*` functions below; add new callbacks to the domain they belong to
/// rather than growing this function.
pub(crate) fn wire_callbacks(
    ui: &MainWindow,
    app_tx: Sender<AppCommand>,
    ui_tx: Sender<UiEvent>,
    cancel_requested: CancelSlot,
) {
    navigation::wire(ui);
    let quit_tx = ui_tx.clone();
    ui.on_confirm_quit(move || {
        let _ = quit_tx.send(UiEvent::Quit);
    });
    wire_config_editor(ui, &app_tx);
    wire_config_forms(ui, &app_tx);
    wire_repo_settings(ui, &app_tx);
    wire_source_form(ui, &app_tx);
    wire_add_sources(ui, &app_tx);
    wire_add_repository(ui, &app_tx);
    wire_backup_actions(ui, &app_tx);
    wire_navigation(ui, &app_tx);
    wire_snapshots(ui, &app_tx, &ui_tx);
    wire_find(ui, &app_tx);
    wire_footer_links(ui, &app_tx);
    wire_cancel(ui, &ui_tx, cancel_requested);
}

/// Advanced (config editor) page: open/switch/save/discard/reload.
fn wire_config_editor(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let tx = app_tx.clone();
    ui.on_open_config_clicked(move || {
        let _ = tx.send(AppCommand::OpenConfigFile);
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_switch_config_clicked(move || {
        if let Some(u) = ui_weak.upgrade()
            && navigation::guard(&u, Destination::Switch)
        {
            return;
        }
        let _ = tx.send(AppCommand::SwitchConfig);
    });

    // Save and Apply — send editor text to worker for validation + save
    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_save_and_apply_clicked(move || {
        if let Some(u) = ui_weak.upgrade() {
            let g = u.global::<FormState>();
            if g.get_any_saving() {
                return;
            }
            g.set_editor_saving(true);
            let yaml = u.get_editor_text().to_string();
            // Immediate feedback: the worker's result event overwrites this with
            // success/error, but if the command queues behind a long-running
            // operation the user still sees that the save was accepted.
            u.set_editor_status("Applying configuration…".into());
            let _ = tx.send(AppCommand::SaveAndApplyConfig { yaml_text: yaml });
        }
    });

    // Discard — UI-local, no worker round-trip
    let ui_weak = ui.as_weak();
    ui.on_discard_clicked(move || {
        if let Some(u) = ui_weak.upgrade() {
            let baseline = u.get_editor_baseline();
            u.set_editor_text(baseline);
            u.set_editor_dirty(false);
            u.set_editor_status(SharedString::default());
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_reload_config_clicked(move || {
        if let Some(u) = ui_weak.upgrade() {
            if navigation::guard(&u, Destination::Reload) {
                return;
            }
            u.set_repo_loading(true);
        }
        let _ = tx.send(AppCommand::ReloadConfig);
    });
}

/// Backup defaults, Retention and Schedule pages: build the typed edit and send it to the worker.
fn wire_config_forms(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_save_defaults(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_defaults_error(msg)) {
            return;
        }
        match crate::defaults::edit(&g) {
            Ok(edit) => {
                g.set_defaults_error(SharedString::default());
                g.set_defaults_saving(true);
                let _ = tx.send(AppCommand::EditConfig {
                    edit,
                    form: FormId::Defaults,
                    revision: ui_state::config_forms_revision(),
                });
            }
            Err(msg) => g.set_defaults_error(msg.into()),
        }
    });
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_discard_defaults(move || {
        if let Some(ui) = ui_weak.upgrade() {
            crate::defaults::discard(&ui.global::<FormState>());
        }
    });
    let ui_weak = ui.as_weak();
    ui.global::<FormState>()
        .on_add_default_pattern(move |marker, text| {
            if let Some(ui) = ui_weak.upgrade() {
                crate::defaults::change_list(&ui.global::<FormState>(), marker, |list| {
                    source_form::add_pattern(list, text.as_str());
                });
            }
        });
    let ui_weak = ui.as_weak();
    ui.global::<FormState>()
        .on_remove_default_pattern(move |marker, index| {
            if let Some(ui) = ui_weak.upgrade() {
                crate::defaults::change_list(&ui.global::<FormState>(), marker, |list| {
                    if let Ok(i) = usize::try_from(index)
                        && i < list.len()
                    {
                        list.remove(i);
                    }
                });
            }
        });
    let ui_weak = ui.as_weak();
    ui.on_open_repo_settings(move |name| {
        let Some(ui) = ui_weak.upgrade() else { return };
        if let Some(i) = ui.get_repo_model().iter().position(|r| r.name == name) {
            ui.invoke_select_repo_and_page(i as i32, Page::RepoSettings);
        } else {
            ui.invoke_select_page(Page::Advanced);
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_save_retention(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_retention_error(msg)) {
            return;
        }
        match config_forms::retention_form(&g.get_retention()) {
            Ok(form) => {
                g.set_retention_error(SharedString::default());
                g.set_retention_saving(true);
                let _ = tx.send(AppCommand::EditConfig {
                    edit: ConfigEdit::SetRetention(Some(form)),
                    form: FormId::Retention,
                    revision: ui_state::config_forms_revision(),
                });
            }
            Err(msg) => g.set_retention_error(msg.into()),
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_save_schedule(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_schedule_error(msg)) {
            return;
        }
        match config_forms::schedule_form(&g.get_schedule(), ui_state::schedule_every_absent()) {
            Ok(form) => {
                g.set_schedule_error(SharedString::default());
                g.set_schedule_saving(true);
                let _ = tx.send(AppCommand::EditConfig {
                    edit: ConfigEdit::SetSchedule(form),
                    form: FormId::Schedule,
                    revision: ui_state::config_forms_revision(),
                });
            }
            Err(msg) => g.set_schedule_error(msg.into()),
        }
    });
}

/// Repository Settings page: Save, Remove from configuration and Clear Sessions.
fn wire_repo_settings(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    wire_recovery_button(
        ui,
        app_tx,
        |ui, cb| ui.on_clear_sessions_clicked(cb),
        "Clear sessions",
        "Clear all session markers for {repo}?\n\nThis can interrupt backups and maintenance running on this or another machine, and also removes lock files left by vykar 0.24. Only continue if you are sure nothing is running.",
        |repo_name| AppCommand::ClearRepoSessions { repo_name },
    );

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_save_repo_settings(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        let set_error = |g: &FormState<'_>, msg: SharedString| g.set_repo_settings_error(msg);
        if !may_save_form(&ui, &g, set_error) {
            return;
        }
        let Some(name) = selection_unchanged(&ui, &g) else {
            return;
        };
        let (index, seed) = match repo_settings::current_seed(Some(&name)) {
            Ok(found) => found,
            Err(msg) => return g.set_repo_settings_error(msg.into()),
        };
        let secrets = repo_settings::RepoSecrets {
            secret_access_key: g.get_rs_secret_access_key().to_string(),
            access_token: g.get_rs_access_token().to_string(),
            passphrase: g.get_rs_passphrase().to_string(),
            passcommand: g.get_rs_passcommand().to_string(),
        };
        match repo_settings::repository_form(&seed, &g.get_repo_settings(), &secrets)
            .and_then(|form| config_forms::repo_policy(&g, form))
        {
            Ok(None) => g.invoke_discard_repo_settings(),
            Err(msg) => g.set_repo_settings_error(msg.into()),
            Ok(Some(form)) => {
                g.set_repo_settings_error(SharedString::default());
                g.set_repo_settings_saving(true);
                ui_state::set_saving_repo(Some(name));
                let _ = tx.send(AppCommand::EditConfig {
                    edit: ConfigEdit::UpdateRepository { index, form },
                    form: FormId::Repository,
                    revision: ui_state::config_forms_revision(),
                });
            }
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_remove_repository(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        let set_error = |g: &FormState<'_>, msg: SharedString| g.set_repo_settings_error(msg);
        if !may_save_form(&ui, &g, set_error) {
            return;
        }
        let Some(name) = selection_unchanged(&ui, &g) else {
            return;
        };
        let index = match repo_settings::current_seed(Some(&name)) {
            Ok((index, _)) => index,
            Err(msg) => return g.set_repo_settings_error(msg.into()),
        };
        let confirmed = tinyfiledialogs::message_box_yes_no(
            "Remove repository",
            &format!(
                "Remove {name} from the configuration?\n\nNo data is deleted: the repository and its snapshots stay where they are, and you can add it again later with the same URL and passphrase."
            ),
            tinyfiledialogs::MessageBoxIcon::Question,
            tinyfiledialogs::YesNo::No,
        );
        if confirmed == tinyfiledialogs::YesNo::No {
            return;
        }
        g.set_repo_settings_error(SharedString::default());
        g.set_repo_settings_saving(true);
        ui_state::set_removing_repo(Some(name));
        let _ = tx.send(AppCommand::EditConfig {
            edit: ConfigEdit::RemoveRepository { index },
            form: FormId::RepositoryRemoval,
            revision: ui_state::config_forms_revision(),
        });
    });
}

/// Add source: open and cancel the setup shell, pick and remove folders, save.
fn wire_add_sources(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let ui_weak = ui.as_weak();
    ui.on_add_source_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        if !ui.get_setup_active() {
            if navigation::guard(&ui, Destination::AddSource) {
                return;
            }
            add_sources::open(&ui);
        }
    });

    let ui_weak = ui.as_weak();
    ui.on_setup_cancel(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if g.get_src_saving() || g.get_ar_busy() {
            return;
        }
        if g.get_ar_flow() {
            // A repository flow always lands on Overview.
            add_repository::close(&ui);
            ui.set_current_page(Page::Home);
        } else {
            add_sources::close(&ui);
        }
    });

    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_src_add_folder(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if g.get_src_picking() {
            return;
        }
        g.set_src_picking(true);
        pick_folder(&ui, "Add folder to back up", |ui, picked| {
            ui.global::<FormState>().set_src_picking(false);
            if let Some(path) = picked
                && ui.get_setup_active()
            {
                add_sources::add_folder(ui, path);
            }
        });
    });

    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_src_remove_folder(move |index| {
        if let Some(ui) = ui_weak.upgrade() {
            add_sources::remove_folder(&ui, index);
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_save_sources(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_src_error(msg)) {
            return;
        }
        let paths = ui_state::with_new_sources(|v| v.clone());
        let source = match add_sources::new_source(
            &g.get_src_label(),
            paths,
            &ui_state::existing_source_labels(),
        ) {
            Ok(source) => source,
            Err(msg) => return g.set_src_error(msg.into()),
        };
        g.set_src_error(SharedString::default());
        g.set_src_saving(true);
        ui_state::set_adding_source(Some(source.label.clone()));
        let _ = tx.send(AppCommand::EditConfig {
            edit: ConfigEdit::AddSource(source),
            form: FormId::Sources,
            revision: ui_state::config_forms_revision(),
        });
    });
}

/// Open the blocking folder dialog off the UI thread (as restore does), starting
/// at the home folder, and run `done` on the event loop with the pick.
fn pick_folder(
    ui: &MainWindow,
    title: &'static str,
    done: impl FnOnce(&MainWindow, Option<String>) + Send + 'static,
) {
    let weak = ui.as_weak();
    std::thread::spawn(move || {
        let start = vykar_common::paths::home_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        let picked = tinyfiledialogs::select_folder_dialog(title, &start);
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                done(&ui, picked);
            }
        });
    });
}

/// Source page form: Save, Discard, list and repository edits, Remove source.
fn wire_source_form(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let g = ui.global::<FormState>();

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    g.on_save_source_form(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_sf_error(msg)) {
            return;
        }
        let Some(live) = source_form::current(&ui) else {
            return;
        };
        let Some(seed) = live.seed.as_ref() else {
            return;
        };
        let values = g.get_sf_values();
        let toggles = source_form::Toggles {
            one_file_system: values.one_file_system,
            git_ignore: values.git_ignore,
            xattrs: values.xattrs,
            eip_inherit: values.eip_inherit,
        };
        let flags = source_form::repo_flags(&g);
        match config_forms::retention_edit(g.get_sf_retention_dirty(), &g.get_sf_retention())
            .and_then(|retention| {
                source_form::build_edit(
                    seed,
                    &live.lists,
                    toggles,
                    g.get_sf_repos_all(),
                    &flags,
                    retention,
                )
            }) {
            Ok(None) => g.invoke_discard_source_form(),
            Err(msg) => g.set_sf_error(msg.into()),
            Ok(Some(edit)) => {
                g.set_sf_error(SharedString::default());
                g.set_sf_saving(true);
                ui_state::set_saving_source(live.key.1.clone());
                let _ = tx.send(AppCommand::EditConfig {
                    edit,
                    form: FormId::Source,
                    revision: live.key.0,
                });
            }
        }
    });

    let ui_weak = ui.as_weak();
    g.on_discard_source_form(move || {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::seed(&ui, true);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_add_folder(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if g.get_sf_picking() {
            return;
        }
        let Some(picked_for) = ui_state::source_form_key() else {
            return;
        };
        g.set_sf_picking(true);
        pick_folder(&ui, "Add folder to this source", move |ui, picked| {
            ui.global::<FormState>().set_sf_picking(false);
            if let Some(path) = picked
                && source_form::pick_applies(&picked_for)
                && ui.get_current_page() == Page::Source
                && !ui.get_setup_active()
            {
                source_form::add_folder(ui, path);
            }
        });
    });

    let ui_weak = ui.as_weak();
    g.on_sf_remove_folder(move |index| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::remove_folder(&ui, index);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_add_exclude(move |text| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::add_exclude(&ui, &text);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_remove_exclude(move |index| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::remove_exclude(&ui, index);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_add_eip(move |text| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::add_eip(&ui, &text);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_remove_eip(move |index| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::remove_eip(&ui, index);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_repo_toggled(move |index| {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::repo_toggled(&ui, index);
        }
    });

    let ui_weak = ui.as_weak();
    g.on_sf_repos_all_toggled(move || {
        if let Some(ui) = ui_weak.upgrade() {
            source_form::repos_all_toggled(&ui);
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    g.on_remove_source(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if !may_save_form(&ui, &g, |g, msg| g.set_sf_error(msg)) {
            return;
        }
        let Some(live) = source_form::current(&ui) else {
            return;
        };
        let removal = match live.remove {
            Ok(removal) => removal,
            Err(msg) => return g.set_sf_error(msg.into()),
        };
        let Some(label) = ui_state::selected_source() else {
            return;
        };
        let revision = live.key.0;
        let confirmed = tinyfiledialogs::message_box_yes_no(
            "Remove source",
            &source_form::remove_confirm_text(&label, removal.has_retention),
            tinyfiledialogs::MessageBoxIcon::Question,
            tinyfiledialogs::YesNo::No,
        );
        if confirmed == tinyfiledialogs::YesNo::No {
            return;
        }
        g.set_sf_error(SharedString::default());
        g.set_sf_saving(true);
        ui_state::set_removing_source(Some(label));
        let _ = tx.send(AppCommand::EditConfig {
            edit: ConfigEdit::RemoveSource {
                index: removal.index,
            },
            form: FormId::SourceRemoval,
            revision,
        });
    });
}

/// Add repository and the first-run wizard: open, steps, Browse, and
/// "Open an existing config file".
fn wire_add_repository(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let ui_weak = ui.as_weak();
    ui.on_add_repository_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        if !ui.get_setup_active() {
            if navigation::guard(&ui, Destination::AddRepository) {
                return;
            }
            add_repository::open(&ui, false);
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_ar_next(move || {
        if let Some(ui) = ui_weak.upgrade() {
            add_repository::next(&ui, &tx);
        }
    });

    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_ar_back(move || {
        if let Some(ui) = ui_weak.upgrade() {
            add_repository::back(&ui);
        }
    });

    let ui_weak = ui.as_weak();
    ui.global::<FormState>().on_ar_browse(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        let g = ui.global::<FormState>();
        if g.get_ar_picking() {
            return;
        }
        g.set_ar_picking(true);
        let weak = ui.as_weak();
        // The dialog blocks; keep it off the UI thread (as restore does).
        std::thread::spawn(move || {
            let start = vykar_common::paths::home_dir()
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            let picked =
                tinyfiledialogs::select_folder_dialog("Choose where to store backups", &start);
            let _ = slint::invoke_from_event_loop(move || {
                let Some(ui) = weak.upgrade() else { return };
                let g = ui.global::<FormState>();
                g.set_ar_picking(false);
                if let Some(path) = picked
                    && ui.get_setup_active()
                    && g.get_ar_flow()
                {
                    g.set_ar_path(path.into());
                }
            });
        });
    });

    let ui_weak = ui.as_weak();
    ui.on_setup_open_existing(move || {
        let Some(ui) = ui_weak.upgrade() else { return };
        if ui.global::<FormState>().get_ar_busy() {
            return;
        }
        add_repository::close(&ui);
        ui.set_current_page(Page::Home);
        ui.invoke_switch_config_clicked();
    });
}

/// The selected repository's name, when the Settings page was seeded for it
/// at the current forms revision. Otherwise re-seeds and says so.
fn selection_unchanged(ui: &MainWindow, g: &FormState<'_>) -> Option<String> {
    let name = ui_state::current_repo_name(ui);
    if ui_state::repo_form_key() != Some((ui_state::config_forms_revision(), name.clone())) {
        repo_settings::seed(ui, true);
        g.set_repo_settings_error(repo_settings::SELECTION_CHANGED.into());
        return None;
    }
    match name {
        Some(name) => Some(name),
        None => {
            g.set_repo_settings_error(repo_settings::NO_SELECTION.into());
            None
        }
    }
}

/// The checks the disabled Save button already makes, repeated for the
/// callback: no unsaved editor text and no other form save in flight.
fn may_save_form(
    ui: &MainWindow,
    g: &FormState<'_>,
    set_error: impl Fn(&FormState<'_>, SharedString),
) -> bool {
    if ui.get_editor_dirty() {
        set_error(g, "Save or discard the YAML editor changes first.".into());
        return false;
    }
    !g.get_any_saving()
}

/// Backup triggers and source-row expansion (Summary + source pages).
fn wire_backup_actions(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let tx = app_tx.clone();
    ui.on_backup_repo_clicked(move |idx| {
        if let Some(name) = ui_state::repo_name_at(idx) {
            let _ = tx.send(AppCommand::RunBackupRepo { repo_name: name });
        }
    });

    let tx = app_tx.clone();
    ui.on_backup_all_clicked(move || {
        let _ = tx.send(AppCommand::RunBackupAll);
    });

    let tx = app_tx.clone();
    ui.on_backup_source_clicked(move |label| {
        let label = label.to_string();
        if !label.is_empty() {
            let _ = tx.send(AppCommand::RunBackupSource {
                source_label: label,
            });
        }
    });

    // Retry a single repo after a load failure (Summary error banner).
    let tx = app_tx.clone();
    ui.on_retry_repo(move |name| {
        let name = name.to_string();
        if !name.is_empty() {
            let _ = tx.send(AppCommand::FetchRepoInfo { repo_name: name });
        }
    });

    ui.on_toggle_repo_source_expanded(move |idx| {
        ui_state::toggle_source_expanded(idx);
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_backup_repo_source_clicked(move |idx| {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        let model = ui.get_repo_source_model();
        if let Some(item) = model.row_data(idx as usize) {
            let _ = tx.send(AppCommand::RunBackupSource {
                source_label: item.label.to_string(),
            });
        }
    });
}

/// Sidebar navigation: page selection and repo+page selection.
fn wire_navigation(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let ui_weak = ui.as_weak();
    ui.on_select_page(move |page| {
        if let Some(ui) = ui_weak.upgrade() {
            if ui.get_current_page() == page || navigation::guard(&ui, Destination::Page(page)) {
                return;
            }
            ui.global::<FormState>().set_saved(false);
            ui.set_setup_added_repo(SharedString::default());
            ui.set_current_page(page);
        }
    });

    let ui_weak = ui.as_weak();
    ui.on_select_source(move |idx| {
        if let Some(ui) = ui_weak.upgrade() {
            if ui.get_current_page() == Page::Source && ui.get_current_source_index() == idx {
                return;
            }
            let Some(source) = ui.get_source_nav_model().row_data(idx as usize) else {
                return;
            };
            if navigation::guard(&ui, Destination::Source(source.label)) {
                return;
            }
            ui.global::<FormState>().set_saved(false);
            ui_state::select_source(&ui, idx);
        }
    });

    // Overview rows and Retention overrides. A label the sidebar does not
    // list (e.g. "source 2" for an entry whose label needs expansion) opens
    // Advanced, as the Retention link did before.
    let ui_weak = ui.as_weak();
    ui.on_open_source(move |label| {
        let Some(ui) = ui_weak.upgrade() else { return };
        if navigation::guard(&ui, Destination::Source(label.clone())) {
            return;
        }
        ui.global::<FormState>().set_saved(false);
        if !ui_state::open_source(&ui, label.as_str()) {
            ui.set_setup_added_repo(SharedString::default());
            ui.set_current_page(Page::Advanced);
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_select_repo_and_page(move |repo_idx, page| {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        if ui.get_current_page() == page && ui.get_current_repo_index() == repo_idx {
            return;
        }
        let Some(repo) = ui.get_repo_model().row_data(repo_idx as usize) else {
            return;
        };
        if navigation::guard(&ui, Destination::Repository(repo.name, page)) {
            return;
        }
        ui.global::<FormState>().set_saved(false);
        let prev_repo = ui.get_current_repo_index();
        ui.set_setup_added_repo(SharedString::default());
        ui.set_current_repo_index(repo_idx);
        ui.set_current_page(page);
        repo_settings::seed(&ui, false);

        if repo_idx != prev_repo
            && let Some(repo_name) = ui_state::repo_name_at(repo_idx)
        {
            ui_state::refresh_repo_source_model(Some(repo_name.as_str()));
            if !repo.has_error {
                let _ = tx.send(AppCommand::RefreshSnapshots {
                    repo_selector: repo_name,
                });
            }
        }
    });
}

/// Snapshots page: refresh/prune, sorting, row selection, and the
/// restore/mount/diff actions driven off the current selection.
fn wire_snapshots(ui: &MainWindow, app_tx: &Sender<AppCommand>, ui_tx: &Sender<UiEvent>) {
    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_refresh_snapshots_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        if let Some(name) = ui_state::current_repo_name(&ui) {
            let _ = tx.send(AppCommand::RefreshSnapshots {
                repo_selector: name,
            });
        }
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_prune_snapshots_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        if let Some(name) = ui_state::current_repo_name(&ui) {
            let confirmed = tinyfiledialogs::message_box_yes_no(
                "Prune snapshots",
                &format!(
                    "Run prune on {name}? This will delete snapshots that fall outside the retention rules for this repository."
                ),
                tinyfiledialogs::MessageBoxIcon::Question,
                tinyfiledialogs::YesNo::No,
            );
            if confirmed == tinyfiledialogs::YesNo::No {
                return;
            }
            let _ = tx.send(AppCommand::PruneRepo { repo_name: name });
        }
    });

    let ui_weak = ui.as_weak();
    ui.on_snapshot_sort_ascending(move |col_idx| {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        ui_state::sort_snapshots(&ui, col_idx, true);
    });

    let ui_weak = ui.as_weak();
    ui.on_snapshot_sort_descending(move |col_idx| {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        ui_state::sort_snapshots(&ui, col_idx, false);
    });

    // Snapshot row click — drives multi-row selection.
    let ui_weak = ui.as_weak();
    ui.on_snapshot_row_clicked(move |row, toggle, range| {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        ui_state::click_snapshot_row(&ui, row, toggle, range);
    });

    let tx = app_tx.clone();
    ui.on_restore_selected_snapshot_clicked(move || {
        let Some(snapshot) = ui_state::single_selected_snapshot() else {
            return;
        };

        // Clear stale tree data before showing the window for a new snapshot.
        controllers::restore::clear_file_tree();

        if let Some(rw) = controllers::restore::ensure_window(&tx) {
            rw.set_snapshot_name(snapshot.snapshot_id.clone().into());
            rw.set_repo_name(snapshot.repo_name.clone().into());
            rw.set_status_text("Loading contents...".into());
            rw.set_tree_rows(ModelRc::new(VecModel::<TreeRowData>::default()));
            rw.set_selection_text("".into());
            rw.set_source_root_text("".into());
            let _ = rw.show();
        }

        let _ = tx.send(AppCommand::FetchSnapshotContents {
            repo_name: snapshot.repo_name,
            snapshot_name: snapshot.snapshot_id,
        });
    });

    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_mount_selected_snapshot_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        let Some(snapshot) = ui_state::single_selected_snapshot() else {
            return;
        };
        // Optimistically mark active so the Mount buttons disable immediately.
        // MountStarted will set the real URL; MountFailed will clear this.
        ui.set_is_mount_active(true);
        let _ = tx.send(AppCommand::StartMount {
            repo_name: snapshot.repo_name,
            snapshot_name: Some(snapshot.snapshot_id),
        });
    });

    let tx = app_tx.clone();
    let ui_tx = ui_tx.clone();
    ui.on_diff_selected_snapshots_clicked(move || {
        let Some(snapshots) = ui_state::selected_snapshots(2) else {
            return;
        };
        let [first, second] = match snapshots.as_slice() {
            [a, b] => [a, b],
            _ => return,
        };
        if first.repo_name != second.repo_name {
            send_log(&ui_tx, "Cannot diff snapshots from different repositories.");
            return;
        }

        if let Some(dw) = controllers::diff::ensure_window() {
            controllers::diff::prepare_loading(
                &dw,
                &first.repo_name,
                &first.snapshot_id,
                &second.snapshot_id,
            );
            let _ = dw.show();
        }

        let _ = tx.send(AppCommand::DiffSnapshots {
            repo_name: first.repo_name.clone(),
            snapshot_a: first.snapshot_id.clone(),
            snapshot_b: second.snapshot_id.clone(),
        });
    });

    let tx = app_tx.clone();
    ui.on_delete_selected_snapshots_clicked(move || {
        // Group by repo so each repo's delete runs as a single batch in
        // one session (`commands::delete::run_on_repo`).
        for (repo_name, snapshot_names) in ui_state::selected_snapshots_by_repo() {
            let _ = tx.send(AppCommand::DeleteSnapshots {
                repo_name,
                snapshot_names,
            });
        }
    });
}

/// Find page search callback.
fn wire_find(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let tx = app_tx.clone();
    let ui_weak = ui.as_weak();
    ui.on_find_search_clicked(move || {
        let Some(ui) = ui_weak.upgrade() else {
            return;
        };
        let pattern = ui.get_find_name_pattern().to_string();
        let repo = match ui_state::current_repo_name(&ui) {
            Some(n) => n,
            None => {
                ui.set_find_status_text("Please select a repository.".into());
                return;
            }
        };
        if pattern.is_empty() {
            ui.set_find_status_text("Please enter a name pattern.".into());
            return;
        }
        ui.set_find_status_text("Searching...".into());
        ui.set_find_groups(to_find_groups_model(vec![]));
        ui.set_find_has_searched(false);
        let _ = tx.send(AppCommand::FindFiles {
            repo_name: repo,
            name_pattern: pattern,
        });
    });
}

/// Footer controls: the mount "Stop" button. The mount-URL and update links
/// open via Slint's built-in `Platform.open-url`, so they need no Rust wiring.
fn wire_footer_links(ui: &MainWindow, app_tx: &Sender<AppCommand>) {
    let tx = app_tx.clone();
    ui.on_stop_mount_clicked(move || {
        let _ = tx.send(AppCommand::StopMount);
    });
}

/// Cancel button — mirrors the tray "Cancel" menu item.
fn wire_cancel(ui: &MainWindow, ui_tx: &Sender<UiEvent>, cancel_requested: CancelSlot) {
    let cancel = cancel_requested;
    let ui_tx = ui_tx.clone();
    ui.on_cancel_operation_clicked(move || {
        cancel.cancel();
        send_log(
            &ui_tx,
            "Cancel requested; Vykar will stop when the current file, upload, or storage operation returns.",
        );
    });
}
