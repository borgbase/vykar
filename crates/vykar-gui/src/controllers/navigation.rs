//! Navigation resumes only after a discard or a successful save.
use crate::ui_state;
use crate::{FormState, MainWindow, Page, config_forms, messages::FormsData};
use slint::{ComponentHandle, SharedString};
use std::cell::RefCell;

pub(crate) enum Destination {
    Page(Page),
    Repository(SharedString, Page),
    Source(SharedString),
    AddRepository,
    AddSource,
    Switch,
    Reload,
    Quit,
}

enum Pending {
    /// The unsaved-changes dialog is open.
    Asking(Destination),
    /// The dialog's Save was sent; navigation resumes on its result.
    Saving(Destination),
}

thread_local! {
    static PENDING: RefCell<Option<Pending>> = const { RefCell::new(None) };
    static REFRESH: RefCell<Option<FormsData>> = const { RefCell::new(None) };
}

#[derive(Debug, PartialEq)]
enum Verdict {
    Proceed,
    Swallow,
    WaitForSave,
    Ask,
}

/// Leaving a page is safe once its draft is queued. Quitting would
/// terminate the worker before it has necessarily written that draft.
fn verdict(asking: bool, dirty: bool, page_saving: bool, quit_during_save: bool) -> Verdict {
    if asking {
        Verdict::Swallow
    } else if quit_during_save {
        Verdict::WaitForSave
    } else if !dirty || page_saving {
        Verdict::Proceed
    } else {
        Verdict::Ask
    }
}

/// The shown form's own save is in flight (for the subject it shows).
fn page_saving(ui: &MainWindow) -> bool {
    let g = ui.global::<FormState>();
    match ui.get_current_page() {
        Page::Source => {
            g.get_sf_saving()
                && ui_state::pending(ui_state::Pending::SavingSource) == ui_state::selected_source()
        }
        Page::RepoSettings => {
            g.get_repo_settings_saving()
                && ui_state::pending(ui_state::Pending::SavingRepo)
                    == ui_state::current_repo_name(ui)
        }
        Page::Exclusions | Page::Passphrase => g.get_defaults_saving(),
        Page::Schedule => g.get_schedule_saving(),
        Page::Retention => g.get_retention_saving(),
        Page::Advanced => g.get_editor_saving(),
        _ => false,
    }
}

/// Switch to `page`, dropping the Saved note and the new-repository hint.
pub(crate) fn show(ui: &MainWindow, page: Page) {
    ui.global::<FormState>().set_saved(false);
    ui.set_setup_added_repo(SharedString::default());
    ui.set_current_page(page);
}

pub(crate) fn guard(ui: &MainWindow, destination: Destination) -> bool {
    // A newer destination supersedes one waiting on the dialog's save.
    let asking = match PENDING.take() {
        Some(Pending::Saving(_)) | None => false,
        asking => {
            PENDING.set(asking);
            true
        }
    };
    let g = ui.global::<FormState>();
    // Repository setup uses the same busy flag for its read-only probe.
    let probing = g.get_ar_busy() && ui.get_setup_step() == crate::SetupStep::RepoLocation;
    let quit_during_save =
        matches!(destination, Destination::Quit) && g.get_any_saving() && !probing;
    match verdict(asking, ui.get_dirty(), page_saving(ui), quit_during_save) {
        Verdict::Proceed => false,
        Verdict::WaitForSave => {
            ui.set_quit_after_save(true);
            let _ = ui.show();
            true
        }
        Verdict::Swallow => {
            let _ = ui.show();
            true
        }
        Verdict::Ask => {
            PENDING.set(Some(Pending::Asking(destination)));
            let _ = ui.show();
            ui.invoke_show_unsaved();
            true
        }
    }
}

pub(crate) fn refresh(ui: &MainWindow, data: FormsData) {
    if ui.get_dirty() && !page_saving(ui) {
        // Keep the original revision so an edit cannot overwrite a newer file.
        REFRESH.set(Some(data));
    } else {
        REFRESH.take();
        config_forms::apply_forms(ui, data);
    }
}

fn flush(ui: &MainWindow) {
    if !ui.get_dirty()
        && let Some(data) = REFRESH.take()
    {
        config_forms::apply_forms(ui, data)
    }
}

/// A failed save cancels a deferred quit. Re-enter the normal quit guard
/// on success so any remaining unsaved changes still get a prompt.
pub(crate) fn finish(ui: &MainWindow, success: bool) {
    let dest = match PENDING.take() {
        Some(Pending::Saving(dest)) => Some(dest),
        other => {
            PENDING.set(other);
            None
        }
    };
    if ui.get_quit_after_save() {
        ui.set_quit_after_save(false);
        if success {
            ui.invoke_confirm_quit();
        }
    } else {
        resume(ui, success, dest);
    }
}

fn resume(ui: &MainWindow, success: bool, dest: Option<Destination>) {
    if !success || ui.get_dirty() {
        return;
    }
    flush(ui);
    let Some(dest) = dest else { return };
    ui.global::<FormState>().set_saved(false);
    match dest {
        Destination::Page(page) => ui.invoke_select_page(page),
        Destination::Repository(name, page) => {
            if let Some(i) = ui_state::repo_index(&name) {
                ui.invoke_select_repo_and_page(i, page);
            }
        }
        Destination::Source(name) => ui.invoke_open_source(name),
        Destination::AddSource => ui.invoke_add_source_clicked(),
        Destination::AddRepository => ui.invoke_add_repository_clicked(),
        Destination::Switch => ui.invoke_switch_config_clicked(),
        Destination::Reload => ui.invoke_reload_config_clicked(),
        Destination::Quit => ui.invoke_confirm_quit(),
    }
}

pub(crate) fn wire(ui: &MainWindow) {
    let weak = ui.as_weak();
    ui.on_refresh_deferred(move || {
        if let Some(ui) = weak.upgrade() {
            flush(&ui)
        }
    });
    ui.on_cancel_navigation(|| {
        PENDING.take();
    });
    let weak = ui.as_weak();
    ui.on_resolve_navigation(move |save| {
        let Some(ui) = weak.upgrade() else { return };
        let Some(Pending::Asking(dest)) = PENDING.take() else {
            return;
        };
        let g = ui.global::<FormState>();
        match (ui.get_current_page(), save) {
            (Page::Source, true) => g.invoke_save_source_form(),
            (Page::Source, false) => g.invoke_discard_source_form(),
            (Page::RepoSettings, true) => g.invoke_save_repo_settings(),
            (Page::RepoSettings, false) => g.invoke_discard_repo_settings(),
            (Page::Exclusions | Page::Passphrase, true) => g.invoke_save_defaults(),
            (Page::Exclusions | Page::Passphrase, false) => g.invoke_discard_defaults(),
            (Page::Schedule, true) => g.invoke_save_schedule(),
            (Page::Schedule, false) => g.invoke_discard_schedule(),
            (Page::Retention, true) => g.invoke_save_retention(),
            (Page::Retention, false) => g.invoke_discard_retention(),
            (Page::Advanced, true) => ui.invoke_save_and_apply_clicked(),
            (Page::Advanced, false) => ui.invoke_discard_clicked(),
            _ => {}
        }
        if page_saving(&ui) {
            if matches!(dest, Destination::Quit) {
                ui.set_quit_after_save(true);
            } else {
                PENDING.set(Some(Pending::Saving(dest)));
            }
        } else {
            // Synchronous validation failures leave the draft dirty.
            resume(&ui, !ui.get_dirty(), Some(dest))
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{Verdict, verdict};

    #[test]
    fn queued_saves_allow_navigation_but_defer_quit_even_from_a_clean_page() {
        assert_eq!(verdict(false, false, false, false), Verdict::Proceed);
        assert_eq!(verdict(false, true, true, false), Verdict::Proceed);
        assert_eq!(verdict(false, true, false, false), Verdict::Ask);
        assert_eq!(verdict(false, true, true, true), Verdict::WaitForSave);
        assert_eq!(verdict(false, false, false, true), Verdict::WaitForSave);
        assert_eq!(verdict(true, false, false, false), Verdict::Swallow);
        assert_eq!(verdict(true, true, true, true), Verdict::Swallow);
    }
}
