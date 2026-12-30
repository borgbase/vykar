use std::path::{Path, PathBuf};

use crate::config_helpers;
use crate::messages::{AppCommand, FormId, FormsData, UiEvent};
use crate::repo_helpers::send_log;
use crate::view_models::send_structured_data;
use vykar_core::config::ResolvedRepo;
use vykar_core::config::edit::{self as config_edit, ConfigEdit, EditableConfig};
use vykar_core::{repo::sessions, storage};

use super::WorkerContext;
use super::shared::select_repo_or_log;

pub(super) fn handle_open_config_file(ctx: &WorkerContext) {
    let path = ctx.runtime.source.path();
    send_log(
        &ctx.ui_tx,
        format!("Opening config file: {}", path.display()),
    );
    if let Err(e) = opener::open(path) {
        send_log(
            &ctx.ui_tx,
            format!(
                "Failed to open config file in system editor ({}): {e}",
                path.display()
            ),
        );
    }
}

pub(super) fn handle_reload_config(ctx: &mut WorkerContext) {
    let config_path = ctx.runtime.source.path().to_path_buf();
    apply_config(ctx, config_path, false, ApplyScope::Full);
}

pub(super) fn handle_switch_config(ctx: &mut WorkerContext) {
    let picked = tinyfiledialogs::open_file_dialog(
        "Open vykar config",
        "",
        Some((&["*.yaml", "*.yml"], "YAML files")),
    );
    if let Some(path_str) = picked {
        apply_config(ctx, PathBuf::from(path_str), true, ApplyScope::Full);
    }
}

/// What a config apply resets. Derived from the kind of change, never from a diff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ApplyScope {
    /// Repositories may have changed: drop cached card data and closed
    /// upgrade offers, and re-probe every repository.
    Full,
    /// Only non-credential defaults, retention, schedule or sources changed:
    /// keep card data, no re-probe.
    SettingsOnly,
}

impl ApplyScope {
    pub(super) fn of_edit(edit: &ConfigEdit) -> Self {
        match edit {
            ConfigEdit::UpdateDefaults(f) if f.passphrase_source.is_some() => Self::Full,
            ConfigEdit::UpdateDefaults(_)
            | ConfigEdit::SetRetention(_)
            | ConfigEdit::SetSchedule(_)
            | ConfigEdit::AddSource(_)
            | ConfigEdit::UpdateSource { .. }
            | ConfigEdit::ConvertPlainSources { .. }
            | ConfigEdit::RemoveSource { .. } => Self::SettingsOnly,
            ConfigEdit::UpdateRepository { .. }
            | ConfigEdit::AddRepository(_)
            | ConfigEdit::RemoveRepository { .. } => Self::Full,
        }
    }
}

pub(super) fn handle_save_and_apply_config(ctx: &mut WorkerContext, yaml_text: String) {
    let result = save_text_and_apply(ctx, &yaml_text, ApplyScope::Full);
    let _ = ctx.ui_tx.send(UiEvent::ConfigSaveResult(result));
}

/// Write `text` to the config file through a 0600 tmp file, validate it,
/// rename it into place and apply it with `scope`. Logs "Configuration saved
/// and applied." on success. The error is the message to show; the file is
/// unchanged unless it is the "saved to disk but failed to apply" error.
pub(super) fn save_text_and_apply(
    ctx: &mut WorkerContext,
    text: &str,
    scope: ApplyScope,
) -> std::result::Result<(), String> {
    let (tmp_path, _) = stage_candidate(ctx, text)?;
    commit_staged(ctx, &tmp_path, scope)
}

/// Write `text` to the tmp path (0600) and validate it. Ok: the tmp path and
/// the resolved repositories. On Err the tmp file has been removed.
pub(super) fn stage_candidate(
    ctx: &WorkerContext,
    text: &str,
) -> std::result::Result<(PathBuf, Vec<ResolvedRepo>), String> {
    let tmp_path = ctx.config_display_path.with_extension("yaml.tmp");
    if let Err(e) = config_helpers::write_tmp_secure(&tmp_path, text.as_bytes()) {
        return Err(format!("Write failed: {e}"));
    }
    match config_helpers::validate_config(&tmp_path) {
        Ok(repos) => Ok((tmp_path, repos)),
        Err(msg) => {
            cleanup_tmp(ctx, &tmp_path);
            Err(msg)
        }
    }
}

/// Rename a staged tmp file into place and apply it with `scope`. Logs
/// "Configuration saved and applied." on success.
pub(super) fn commit_staged(
    ctx: &mut WorkerContext,
    tmp_path: &Path,
    scope: ApplyScope,
) -> std::result::Result<(), String> {
    let config_path = ctx.config_display_path.clone();
    if let Err(e) = std::fs::rename(tmp_path, &config_path) {
        cleanup_tmp(ctx, tmp_path);
        return Err(format!("Rename failed: {e}"));
    }

    // apply_config re-runs validate_config internally, which is
    // redundant but harmless — it keeps the function self-contained.
    if apply_config(ctx, config_path, false, scope) {
        send_log(&ctx.ui_tx, "Configuration saved and applied.");
        Ok(())
    } else {
        Err("Config saved to disk but failed to apply. Check log for details.".into())
    }
}

pub(super) const STALE_FORM: &str = "The configuration was reloaded while this form was open. \
                          Discard these changes to load the latest settings before editing again.";
pub(super) const CHANGED_ON_DISK: &str = "The config file changed on disk since it was loaded. \
                               Reload it (Configuration editor, Reload) and try again.";

/// Apply a form edit. Sends exactly one ConfigEditResult, whatever happens.
pub(super) fn handle_edit_config(
    ctx: &mut WorkerContext,
    edit: ConfigEdit,
    form: FormId,
    revision: u64,
) {
    let error = edit_config(ctx, &edit, revision).err();
    let _ = ctx.ui_tx.send(UiEvent::ConfigEditResult { form, error });
}

fn edit_config(
    ctx: &mut WorkerContext,
    edit: &ConfigEdit,
    revision: u64,
) -> std::result::Result<(), String> {
    let on_disk = read_for_edit(ctx, revision)?;
    if let ConfigEdit::AddSource(source) = edit {
        // A parse failure skips the raw part; apply then refuses with Parse.
        let view = EditableConfig::parse(&on_disk).ok();
        crate::add_sources::check_add_source(view.as_ref(), &ctx.runtime.repos, source)?;
    }
    let text = config_edit::apply(&on_disk, edit).map_err(|e| e.to_string())?;
    save_text_and_apply(ctx, &text, ApplyScope::of_edit(edit))
}

/// Revision and on-disk checks of a form edit; Ok is the file text.
pub(super) fn read_for_edit(
    ctx: &WorkerContext,
    revision: u64,
) -> std::result::Result<String, String> {
    if revision != ctx.config_revision {
        return Err(STALE_FORM.into());
    }
    let on_disk = std::fs::read_to_string(&ctx.config_display_path)
        .map_err(|e| format!("Could not read the config file: {e}"))?;
    if ctx.config_text_sent.as_deref() != Some(on_disk.as_str()) {
        return Err(CHANGED_ON_DISK.into());
    }
    Ok(on_disk)
}

/// Read the config file and send it as ConfigText plus ConfigForms. Records
/// the text for EditConfig's on-disk check and bumps the forms revision. On a
/// read error the forms go out as unavailable, no ConfigText is sent (the
/// editor keeps its text), and the error is returned for the caller to log.
pub(super) fn send_config_text(ctx: &mut WorkerContext, path: &Path) -> std::io::Result<()> {
    ctx.config_revision += 1;
    let repo_names: Vec<String> = ctx
        .runtime
        .repos
        .iter()
        .map(|r| r.label_or_url().to_string())
        .collect();
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let config = EditableConfig::parse(&text).map_err(|e| e.to_string());
            ctx.config_text_sent = Some(text.clone());
            let _ = ctx.ui_tx.send(UiEvent::ConfigText(text));
            let _ = ctx.ui_tx.send(UiEvent::ConfigForms(Box::new(FormsData {
                revision: ctx.config_revision,
                repo_names,
                config,
            })));
            Ok(())
        }
        Err(e) => {
            ctx.config_text_sent = None;
            let _ = ctx.ui_tx.send(UiEvent::ConfigForms(Box::new(FormsData {
                revision: ctx.config_revision,
                repo_names,
                config: Err("the config file could not be read".into()),
            })));
            Err(e)
        }
    }
}

/// Best-effort removal of a save-flow tmp file. A NotFound error is silent
/// (rename succeeded or a prior cleanup ran); any other failure is logged so
/// a stuck tmp file (e.g. a still-locked file on Windows) is visible.
pub(super) fn cleanup_tmp(ctx: &WorkerContext, path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        send_log(
            &ctx.ui_tx,
            format!(
                "Failed to remove temporary config file {}: {e}",
                path.display()
            ),
        );
    }
}

/// "Clear sessions": the lock files vykar 0.24 or an interrupted upgrade
/// left under `locks/`, then every session marker (the user confirmed).
pub(super) fn handle_clear_repo_sessions(ctx: &mut WorkerContext, repo_name: String) {
    let repo = match select_repo_or_log(ctx, &ctx.runtime.repos, &repo_name) {
        Some(r) => r,
        None => return,
    };
    let backend = match storage::backend_from_config(
        &repo
            .config
            .repository
            .storage_config(repo.config.limits.connections),
    ) {
        Ok(b) => b,
        Err(e) => {
            send_log(
                &ctx.ui_tx,
                format!("[{repo_name}] cannot open storage: {e}"),
            );
            return;
        }
    };
    let storage = backend.as_ref();

    let outcome = sessions::clear_legacy_locks(storage).and_then(|locks| {
        // The lock files are gone whatever happens to the markers: say so
        // in the failure too.
        let removed = sessions::clear_all_sessions(storage).map_err(|e| {
            if locks > 0 {
                vykar_types::error::VykarError::Other(format!(
                    "{e} ({locks} leftover lock file(s) were removed)"
                ))
            } else {
                e
            }
        })?;
        let mut msg = format!("cleared {removed} session file(s)");
        if locks > 0 {
            msg.push_str(&format!(", {locks} leftover lock file(s)"));
        }
        Ok(msg)
    });

    match outcome {
        Ok(done) => {
            send_log(&ctx.ui_tx, format!("[{repo_name}] {done}."));
            let _ = ctx
                .app_tx
                .send(AppCommand::RefreshRepoAfterAction { repo_name });
        }
        Err(e) => {
            send_log(
                &ctx.ui_tx,
                format!("[{repo_name}] clear sessions failed: {e}"),
            );
        }
    }
}

/// Apply a (possibly new) config file: load, validate, update runtime state, and notify the UI.
/// When `update_source` is true the runtime source path is switched to `config_path`.
/// `scope` decides whether cached card data is dropped and repositories re-probed.
/// Returns `true` on success, `false` on failure.
pub(super) fn apply_config(
    ctx: &mut WorkerContext,
    config_path: PathBuf,
    update_source: bool,
    scope: ApplyScope,
) -> bool {
    let repos = match config_helpers::validate_config(&config_path) {
        Ok(v) => v,
        Err(msg) => {
            send_log(&ctx.ui_tx, format!("{msg} Keeping previous config."));
            return false;
        }
    };
    if update_source {
        use vykar_core::config::ConfigSource;
        ctx.runtime.source = ConfigSource::SearchOrder {
            path: config_path.clone(),
            level: "user",
        };
    }
    ctx.runtime.repos = repos;
    ctx.service.reload(&ctx.runtime.repos);
    let canonical = config_helpers::canonical_path(&config_path);
    if scope == ApplyScope::Full {
        ctx.repo_info.clear();
        ctx.upgrade_offer_closed.clear();
        let _ = ctx.ui_tx.send(UiEvent::RepoModelLoading {
            config_switched: update_source && canonical != ctx.config_display_path,
        });
    }

    ctx.config_display_path = canonical.clone();
    super::rebuild_scheduler_state(ctx, false);
    send_structured_data(&ctx.ui_tx, &ctx.runtime.repos);
    if scope == ApplyScope::Full {
        let _ = ctx.app_tx.send(AppCommand::FetchAllRepoInfo {
            after_backup: false,
        });
    }
    send_log(&ctx.ui_tx, "Configuration reloaded.");

    if let Err(e) = send_config_text(ctx, &canonical) {
        send_log(
            &ctx.ui_tx,
            format!("Could not read config file for editor: {e}"),
        );
    }

    true
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use vykar_core::config::CompressionAlgorithm;
    use vykar_core::config::edit::{
        CompressionForm, EditError, EncryptionEdit, FieldEdit, NewRepository, NewSource,
        PassphraseSource, ReadOnlyReason, RepositoryForm, RetentionForm, ScheduleForm, SourceForm,
        SourceView,
    };

    use super::super::repo_setup::needs_upgrade_card;
    use super::super::test_support::{
        Harness, config_path, fetch_queued, harness, no_tmp_file, single, snapshot_harness,
    };
    use super::*;

    const BASE: &str = "# top comment\n\
                        repositories:\n  - url: '{repo}'\n    label: nas   # repo comment\n\
                        encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
                        retention:\n  keep_daily: 7   # inside the block\n\
                        schedule:\n  enabled: true\n  every: 1h\n  on_startup: true\n\
                        sources:\n  - path: '{tmp}'\n\
                        # trailing comment\n";

    fn base_harness() -> Harness {
        custom_harness(BASE)
    }

    fn custom_harness(template: &'static str) -> Harness {
        harness(|tmp| {
            template
                .replace("{repo}", &tmp.join("repo").display().to_string())
                .replace("{tmp}", &tmp.display().to_string())
        })
    }

    fn read(h: &Harness) -> String {
        std::fs::read_to_string(config_path(h)).unwrap()
    }

    fn events(h: &Harness) -> Vec<UiEvent> {
        h.ui_rx.try_iter().collect()
    }

    /// The single ConfigEditResult among `events`.
    fn edit_result(events: &[UiEvent]) -> (FormId, Option<String>) {
        single(events.iter(), |e| match e {
            UiEvent::ConfigEditResult { form, error } => Some((*form, error.clone())),
            _ => None,
        })
    }

    fn forms_revisions(events: &[UiEvent]) -> Vec<u64> {
        events
            .iter()
            .filter_map(|e| match e {
                UiEvent::ConfigForms(data) => Some(data.revision),
                _ => None,
            })
            .collect()
    }

    fn config_texts(events: &[UiEvent]) -> usize {
        events
            .iter()
            .filter(|e| matches!(e, UiEvent::ConfigText(_)))
            .count()
    }

    fn logs(events: &[UiEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|e| match e {
                UiEvent::LogEntry { message, .. } => Some(message.clone()),
                _ => None,
            })
            .collect()
    }

    /// Run an edit that must be refused; the file must stay as it was.
    fn refused(h: &mut Harness, edit: ConfigEdit, form: FormId, revision: u64) -> String {
        let before = std::fs::read(config_path(h)).ok();
        let rev_before = h.ctx.config_revision;
        handle_edit_config(&mut h.ctx, edit, form, revision);
        let events = events(h);
        let (got_form, error) = edit_result(&events);
        assert_eq!(got_form, form);
        assert_eq!(std::fs::read(config_path(h)).ok(), before, "file changed");
        assert!(no_tmp_file(h));
        assert_eq!(config_texts(&events), 0);
        assert!(forms_revisions(&events).is_empty());
        assert_eq!(h.ctx.config_revision, rev_before);
        error.expect("the edit should be refused")
    }

    fn retention(daily: u64, weekly: u64) -> RetentionForm {
        RetentionForm {
            keep_daily: Some(daily),
            keep_weekly: Some(weekly),
            ..RetentionForm::default()
        }
    }

    #[test]
    fn changing_the_default_passphrase_refreshes_repositories() {
        let mut h = base_harness();
        let rev = h.ctx.config_revision;
        let edit = ConfigEdit::UpdateDefaults(vykar_core::config::edit::DefaultsForm {
            passphrase_source: Some(PassphraseSource::Stored("replacement".into())),
            ..Default::default()
        });
        handle_edit_config(&mut h.ctx, edit, FormId::Defaults, rev);
        assert_eq!(edit_result(&events(&h)), (FormId::Defaults, None));
        assert!(fetch_queued(&h));
        let repo = h.ctx.runtime.repos.first().unwrap();
        assert_eq!(
            repo.config.encryption.passphrase.as_deref(),
            Some("replacement")
        );
    }

    #[test]
    fn defaults_save_updates_resolved_settings_without_probing() {
        let mut h = base_harness();
        let rev = h.ctx.config_revision;
        let edit = ConfigEdit::UpdateDefaults(vykar_core::config::edit::DefaultsForm {
            exclude_patterns: FieldEdit::Set(vec!["*.tmp".into()]),
            exclude_if_present: FieldEdit::Set(vec![".skip".into()]),
            git_ignore: FieldEdit::Set(true),
            compression: FieldEdit::Set(CompressionForm {
                algorithm: CompressionAlgorithm::Zstd,
                zstd_level: Some(5),
            }),
            ..Default::default()
        });
        handle_edit_config(&mut h.ctx, edit, FormId::Defaults, rev);
        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Defaults, None));
        assert_eq!(forms_revisions(&events), [rev + 1]);
        let repo = h.ctx.runtime.repos.first().unwrap();
        let source = repo.sources.first().unwrap();
        assert_eq!(source.exclude, ["*.tmp"]);
        assert_eq!(source.exclude_if_present, [".skip"]);
        assert!(source.git_ignore);
        assert_eq!(
            repo.config.compression.algorithm,
            CompressionAlgorithm::Zstd
        );
        assert!(!fetch_queued(&h));
    }

    #[test]
    fn retention_edit_changes_only_the_block() {
        let mut h = base_harness();
        let original = read(&h);
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        h.ctx.upgrade_offer_closed.insert("dummy".into(), 1);
        let rev = h.ctx.config_revision;

        let form = retention(14, 4);
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::SetRetention(Some(form.clone())),
            FormId::Retention,
            rev,
        );

        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Retention, None));
        assert_eq!(config_texts(&events), 1);
        assert_eq!(forms_revisions(&events), [rev + 1]);
        assert_eq!(h.ctx.config_revision, rev + 1);

        let new = read(&h);
        let split = |t: &str| {
            let (head, rest) = t.split_once("retention:").unwrap();
            let (_, tail) = rest.split_once("schedule:").unwrap();
            (head.to_string(), tail.to_string())
        };
        assert_eq!(split(&new), split(&original));
        let view = EditableConfig::parse(&new).unwrap();
        assert_eq!(view.retention.view.form(), Some(form));
        assert_eq!(h.ctx.config_text_sent.as_deref(), Some(new.as_str()));

        let repo = h.ctx.runtime.repos.first().unwrap();
        assert_eq!(repo.config.retention.keep_daily, Some(14));
        assert!(h.ctx.repo_info.contains_key("dummy"));
        assert!(h.ctx.upgrade_offer_closed.contains_key("dummy"));
        assert!(!fetch_queued(&h));
        assert!(no_tmp_file(&h));
        assert!(
            logs(&events)
                .iter()
                .any(|m| m == "Configuration saved and applied.")
        );
    }

    #[test]
    fn invalid_cron_is_refused_and_file_untouched() {
        let mut h = base_harness();
        let cron = |c: &str| {
            ConfigEdit::SetSchedule(Some(ScheduleForm {
                enabled: true,
                cron: Some(c.into()),
                ..ScheduleForm::default()
            }))
        };
        let rev = h.ctx.config_revision;
        let error = refused(&mut h, cron("0 0 30 2 *"), FormId::Schedule, rev);
        assert!(error.contains("Invalid schedule"), "{error}");
        let error = refused(&mut h, cron("0 0 * * * *"), FormId::Schedule, rev);
        assert!(error.contains("expected 5 fields"), "{error}");
    }

    #[test]
    fn edit_refused_when_file_changed_on_disk() {
        let mut h = base_harness();
        let external = read(&h).replace("keep_daily: 7", "keep_daily: 9");
        std::fs::write(config_path(&h), &external).unwrap();
        let rev = h.ctx.config_revision;
        let error = refused(
            &mut h,
            ConfigEdit::SetRetention(Some(retention(1, 1))),
            FormId::Retention,
            rev,
        );
        assert_eq!(error, CHANGED_ON_DISK);
        assert_eq!(read(&h), external);
    }

    #[test]
    fn edit_refused_for_stale_revision() {
        let mut h = base_harness();
        let rev = h.ctx.config_revision + 1;
        let error = refused(
            &mut h,
            ConfigEdit::SetRetention(Some(retention(1, 1))),
            FormId::Retention,
            rev,
        );
        assert_eq!(error, STALE_FORM);
    }

    fn config_switched(h: &Harness) -> bool {
        single(events(h), |event| match event {
            UiEvent::RepoModelLoading { config_switched } => Some(config_switched),
            _ => None,
        })
    }

    #[test]
    fn only_switching_files_invalidates_displayed_repository_cards() {
        let mut h = base_harness();
        let text = read(&h);
        handle_save_and_apply_config(&mut h.ctx, text.clone());
        assert!(!config_switched(&h));

        let other = h.tmp.path().join("other.yaml");
        std::fs::write(&other, text).unwrap();
        assert!(apply_config(&mut h.ctx, other, true, ApplyScope::Full));
        assert!(config_switched(&h));
    }

    #[test]
    fn only_a_valid_reload_starts_repository_loading() {
        let mut h = base_harness();
        let path = config_path(&h);
        let original = read(&h);
        std::fs::write(&path, "repositories: [").unwrap();
        handle_reload_config(&mut h.ctx);
        assert!(
            events(&h)
                .iter()
                .all(|e| !matches!(e, UiEvent::RepoModelLoading { .. }))
        );
        assert!(!fetch_queued(&h));

        std::fs::write(&path, original).unwrap();
        handle_reload_config(&mut h.ctx);
        assert!(!config_switched(&h));
        assert!(fetch_queued(&h));
    }

    /// A form seeded before a reload is refused even though the file on disk
    /// matches the text the reload sent.
    #[test]
    fn edit_refused_after_reload() {
        let mut h = base_harness();
        let old = h.ctx.config_revision;
        handle_reload_config(&mut h.ctx);
        let events = events(&h);
        assert_eq!(forms_revisions(&events), [h.ctx.config_revision]);
        assert_ne!(h.ctx.config_revision, old);

        let error = refused(
            &mut h,
            ConfigEdit::SetRetention(Some(retention(1, 1))),
            FormId::Retention,
            old,
        );
        assert_eq!(error, STALE_FORM);
    }

    #[test]
    fn edit_refused_when_file_unreadable() {
        let mut h = base_harness();
        std::fs::remove_file(config_path(&h)).unwrap();
        let rev = h.ctx.config_revision;
        let error = refused(
            &mut h,
            ConfigEdit::SetRetention(Some(retention(1, 1))),
            FormId::Retention,
            rev,
        );
        assert!(
            error.starts_with("Could not read the config file"),
            "{error}"
        );
    }

    #[test]
    fn unreadable_file_sends_unavailable_forms() {
        let mut h = base_harness();
        let path = config_path(&h);
        send_config_text(&mut h.ctx, &path).unwrap();
        assert!(h.ctx.config_text_sent.is_some());
        let _ = events(&h);
        let rev = h.ctx.config_revision;

        std::fs::remove_file(&path).unwrap();
        assert!(send_config_text(&mut h.ctx, &path).is_err());

        let events = events(&h);
        assert_eq!(config_texts(&events), 0);
        assert_eq!(forms_revisions(&events), [rev + 1]);
        assert!(events.iter().any(|e| matches!(
            e,
            UiEvent::ConfigForms(data) if data.config.is_err()
        )));
        assert_eq!(h.ctx.config_revision, rev + 1);
        assert_eq!(h.ctx.config_text_sent, None);
    }

    #[test]
    fn read_only_section_is_refused() {
        let mut h = custom_harness(
            "repositories:\n  - url: '{repo}'\n    label: nas\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             retention: {keep_daily: 7}\n\
             sources:\n  - path: '{tmp}'\n",
        );
        let rev = h.ctx.config_revision;
        let error = refused(
            &mut h,
            ConfigEdit::SetRetention(Some(retention(1, 1))),
            FormId::Retention,
            rev,
        );
        let expected = EditError::ReadOnly {
            section: "retention",
            reason: ReadOnlyReason::FlowStyle,
        };
        assert_eq!(error, expected.to_string());
    }

    #[test]
    fn mixed_schedules_report_each_resolved_cadence_even_with_an_external_scheduler() {
        let mut h = custom_harness(
            "repositories:
  - url: '{repo}'
    label: nas
  - url: '{tmp}/usb'
    label: usb
    schedule: {enabled: false}
  - url: '{tmp}/archive'
    label: archive
    schedule: {enabled: true, every: 12h}
encryption: {mode: aes256gcm, passphrase: gui-test}
schedule: {enabled: true, every: 1h}
sources:
  - path: '{tmp}'
",
        );
        h.ctx.scheduler_lock_held = false;
        super::super::rebuild_scheduler_state(&mut h.ctx, false);
        let (brief, schedules) = events(&h)
            .into_iter()
            .find_map(|event| match event {
                UiEvent::ConfigInfo {
                    schedule_brief,
                    repo_schedules,
                    ..
                } => Some((schedule_brief, repo_schedules)),
                _ => None,
            })
            .unwrap();
        assert_eq!(brief, "per-repo");
        assert_eq!(schedules.get("nas").unwrap().as_str(), "Every hour");
        assert_eq!(schedules.get("usb").unwrap().as_str(), "Off");
        assert_eq!(schedules.get("archive").unwrap().as_str(), "Every 12 hours");
    }

    #[test]
    fn schedule_edit_wakes_scheduler_without_on_startup() {
        let mut h = base_harness();
        while h.sched_rx.try_recv().is_ok() {}
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::SetSchedule(Some(ScheduleForm {
                enabled: true,
                every: Some("2h".into()),
                on_startup: true,
                ..ScheduleForm::default()
            })),
            FormId::Schedule,
            rev,
        );
        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Schedule, None));
        assert!(h.sched_rx.try_recv().is_ok(), "scheduler not woken");
        let due = h.ctx.scheduler.lock().unwrap().due_names(SystemTime::now());
        assert!(due.is_empty(), "due: {due:?}");
        let briefs: Vec<&str> = events
            .iter()
            .filter_map(|e| match e {
                UiEvent::ConfigInfo {
                    schedule_brief,
                    repo_schedules,
                    ..
                } => {
                    assert_eq!(repo_schedules.get("nas").unwrap().as_str(), "Every 2 hours");
                    Some(schedule_brief.as_str())
                }
                _ => None,
            })
            .collect();
        assert_eq!(briefs, ["Every 2 hours"]);
        assert!(!fetch_queued(&h));
    }

    /// An all-default schedule form removes the block and nothing else.
    #[test]
    fn schedule_none_removes_only_the_block() {
        let mut h = base_harness();
        let original = read(&h);
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::SetSchedule(None),
            FormId::Schedule,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::Schedule, None));
        let expected = original.replace(
            "schedule:\n  enabled: true\n  every: 1h\n  on_startup: true\n",
            "",
        );
        assert_eq!(read(&h), expected);
    }

    #[test]
    fn editor_save_resets_and_reprobes() {
        let mut h = base_harness();
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        h.ctx.upgrade_offer_closed.insert("dummy".into(), 1);
        let rev = h.ctx.config_revision;
        let text = read(&h).replace("keep_daily: 7", "keep_daily: 3");

        handle_save_and_apply_config(&mut h.ctx, text.clone());

        let events = events(&h);
        assert!(fetch_queued(&h));
        assert!(h.ctx.repo_info.is_empty());
        assert!(h.ctx.upgrade_offer_closed.is_empty());
        assert_eq!(config_texts(&events), 1);
        assert_eq!(forms_revisions(&events), [rev + 1]);
        assert!(
            logs(&events)
                .iter()
                .any(|m| m == "Configuration saved and applied.")
        );
        assert!(matches!(
            events.last(),
            Some(UiEvent::ConfigSaveResult(Ok(())))
        ));
        assert_eq!(read(&h), text);
    }

    #[test]
    fn editor_save_invalid_yaml_keeps_file() {
        let mut h = base_harness();
        let original = read(&h);
        handle_save_and_apply_config(&mut h.ctx, "repositories: [\n".into());
        let events = events(&h);
        assert!(
            events
                .iter()
                .any(|e| matches!(e, UiEvent::ConfigSaveResult(Err(_))))
        );
        assert_eq!(read(&h), original);
        assert!(no_tmp_file(&h));
    }

    fn update_repo(index: usize, form: RepositoryForm) -> ConfigEdit {
        ConfigEdit::UpdateRepository { index, form }
    }

    fn stored(p: &str) -> EncryptionEdit {
        EncryptionEdit::Override(PassphraseSource::Stored(p.into()))
    }

    fn repo_names(events: &[UiEvent]) -> Vec<Vec<String>> {
        events
            .iter()
            .filter_map(|e| match e {
                UiEvent::ConfigForms(data) => Some(data.repo_names.clone()),
                _ => None,
            })
            .collect()
    }

    const TWO_S3: &str = "# top comment\n\
                          repositories:\n\
                          \x20 # first\n\
                          \x20 - url: s3://127.0.0.1:9/b/one\n    label: one   # one\n\
                          \x20 # second\n\
                          \x20 - url: s3://127.0.0.1:9/b/two\n    label: two   # two\n    region: old\n\
                          encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
                          sources:\n  - path: '{tmp}'\n\
                          # trailing comment\n";

    #[test]
    fn repository_credentials_edit_changes_only_that_entry() {
        let mut h = custom_harness(TWO_S3);
        let original = read(&h);
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("one", "dummy", 1));
        let rev = h.ctx.config_revision;
        let form = RepositoryForm {
            region: FieldEdit::Set("eu-1".into()),
            access_key_id: FieldEdit::Set("AK".into()),
            secret_access_key: FieldEdit::Set("SK".into()),
            ..RepositoryForm::default()
        };
        handle_edit_config(&mut h.ctx, update_repo(1, form), FormId::Repository, rev);

        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Repository, None));
        let expected = original.replace(
            "    region: old\n",
            "    region: eu-1\n    access_key_id: AK\n    secret_access_key: SK\n",
        );
        assert_ne!(expected, original);
        assert_eq!(read(&h), expected);
        assert!(fetch_queued(&h));
        assert!(h.ctx.repo_info.is_empty());
        let repo = &h.ctx.runtime.repos.get(1).unwrap().config.repository;
        assert_eq!(repo.region.as_deref(), Some("eu-1"));
        assert_eq!(repo.access_key_id.as_deref(), Some("AK"));
        assert_eq!(repo_names(&events), [vec!["one".to_string(), "two".into()]]);
    }

    /// A wrong stored passphrase shows on the card after the re-probe, and
    /// the right one makes it healthy again.
    #[test]
    fn stored_passphrase_change_turns_card_to_error_and_back() {
        let mut h = snapshot_harness();
        let edit = |h: &mut Harness, passphrase: &str| {
            let rev = h.ctx.config_revision;
            let form = RepositoryForm {
                encryption: stored(passphrase),
                ..RepositoryForm::default()
            };
            handle_edit_config(&mut h.ctx, update_repo(0, form), FormId::Repository, rev);
            assert_eq!(edit_result(&events(h)), (FormId::Repository, None));
            assert!(fetch_queued(h));
            let repo = h.ctx.runtime.repos.first().unwrap();
            assert!(!h.ctx.service.is_cached(&repo.config));
            super::super::repo_info::handle_fetch_all_repo_info(&mut h.ctx, false);
            let _ = events(h);
            let url = h
                .ctx
                .runtime
                .repos
                .first()
                .unwrap()
                .config
                .repository
                .url
                .clone();
            h.ctx.repo_info.get(&url).unwrap().clone()
        };

        let card = edit(&mut h, "wrong-passphrase");
        assert!(card.has_error);
        assert_eq!(card.error.as_str(), "Incorrect passphrase");

        let card = edit(&mut h, vykar_core::testing::TEST_PASSPHRASE);
        assert!(!card.has_error, "{}", card.error);
    }

    #[test]
    fn encryption_and_compression_override_round_trip() {
        let mut h = base_harness();
        let original = read(&h);
        let rev = h.ctx.config_revision;
        let form = RepositoryForm {
            encryption: stored("x"),
            compression: FieldEdit::Set(CompressionForm {
                algorithm: CompressionAlgorithm::Zstd,
                zstd_level: Some(5),
            }),
            ..RepositoryForm::default()
        };
        handle_edit_config(&mut h.ctx, update_repo(0, form), FormId::Repository, rev);
        assert_eq!(edit_result(&events(&h)), (FormId::Repository, None));
        let expected = original.replace(
            "    label: nas   # repo comment\n",
            "    label: nas   # repo comment\n\
             \x20   encryption:\n      mode: aes256gcm\n      passphrase: x\n\
             \x20   compression:\n      algorithm: zstd\n      zstd_level: 5\n",
        );
        assert_eq!(read(&h), expected);

        let rev = h.ctx.config_revision;
        let form = RepositoryForm {
            encryption: EncryptionEdit::Inherit,
            compression: FieldEdit::Remove,
            ..RepositoryForm::default()
        };
        handle_edit_config(&mut h.ctx, update_repo(0, form), FormId::Repository, rev);
        assert_eq!(edit_result(&events(&h)), (FormId::Repository, None));
        assert_eq!(read(&h), original);
    }

    #[test]
    fn keep_mode_case_removes_only_the_passphrase() {
        let mut h = custom_harness(
            "repositories:\n  - url: '{repo}'\n    label: nas\n    encryption:\n      \
             mode: chacha20poly1305\n      passphrase: pw\n\
             sources:\n  - path: '{tmp}'\n",
        );
        let original = read(&h);
        let rev = h.ctx.config_revision;
        let form = RepositoryForm {
            encryption: EncryptionEdit::Override(PassphraseSource::Prompt),
            ..RepositoryForm::default()
        };
        handle_edit_config(&mut h.ctx, update_repo(0, form), FormId::Repository, rev);
        assert_eq!(edit_result(&events(&h)), (FormId::Repository, None));
        assert_eq!(read(&h), original.replace("      passphrase: pw\n", ""));
        let enc = &h.ctx.runtime.repos.first().unwrap().config.encryption;
        assert!(enc.passphrase.is_none());
    }

    #[test]
    fn remove_repository_edits_the_list() {
        let mut h = custom_harness(
            "# top\nrepositories:\n  # first\n  - url: '{repo}'\n    label: nas\n\
             \x20 # second\n  - url: '{tmp}/two'\n    label: two   # keep\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}'\n",
        );
        let original = read(&h);
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::RemoveRepository { index: 0 },
            FormId::RepositoryRemoval,
            rev,
        );
        let sent = events(&h);
        assert_eq!(edit_result(&sent), (FormId::RepositoryRemoval, None));
        let (head, rest) = original.split_once("  - url:").unwrap();
        let (_, tail) = rest.split_once("  # second").unwrap();
        assert_eq!(read(&h), format!("{head}  # second{tail}"));
        assert!(fetch_queued(&h));
        assert_eq!(h.ctx.runtime.repos.len(), 1);
        assert_eq!(repo_names(&sent), [vec!["two".to_string()]]);

        // Removing the only repository leaves a repo-less config.
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::RemoveRepository { index: 0 },
            FormId::RepositoryRemoval,
            rev,
        );
        let sent = events(&h);
        assert_eq!(edit_result(&sent), (FormId::RepositoryRemoval, None));
        assert!(h.ctx.runtime.repos.is_empty());
        assert!(fetch_queued(&h));
        assert_eq!(repo_names(&sent), [Vec::<String>::new()]);
    }

    #[test]
    fn remove_referenced_repository_is_refused() {
        let mut h = custom_harness(
            "repositories:\n  - url: '{repo}'\n    label: nas\n\
             \x20 - url: '{tmp}/two'\n    label: two\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}'\n    repos: [nas]\n",
        );
        // A second entry: a repo-less config skips the reference check.
        let rev = h.ctx.config_revision;
        let error = refused(
            &mut h,
            ConfigEdit::RemoveRepository { index: 0 },
            FormId::RepositoryRemoval,
            rev,
        );
        assert!(
            error.contains("references unknown repository 'nas'"),
            "{error}"
        );
    }

    /// FormsData.repo_names is in raw entry order, which the Settings page
    /// relies on to map the selected repository to its raw index.
    #[test]
    fn forms_repo_names_follow_raw_order() {
        let mut h = custom_harness(
            "repositories:\n  - url: '{tmp}/z'\n    label: zeta\n  - url: '{repo}'\n\
             \x20 - url: '{tmp}/a'\n    label: alpha\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}'\n",
        );
        let path = config_path(&h);
        send_config_text(&mut h.ctx, &path).unwrap();
        let events = events(&h);
        let data = events
            .iter()
            .find_map(|e| match e {
                UiEvent::ConfigForms(data) => Some(data),
                _ => None,
            })
            .unwrap();
        let resolved: Vec<String> = h
            .ctx
            .runtime
            .repos
            .iter()
            .map(|r| r.label_or_url().to_string())
            .collect();
        assert_eq!(data.repo_names, resolved);
        assert_eq!(data.repo_names.first().map(String::as_str), Some("zeta"));
        assert_eq!(data.repo_names.get(2).map(String::as_str), Some("alpha"));
        let cfg = data.config.as_ref().unwrap();
        for (item, name) in cfg.repositories.items.iter().zip(&data.repo_names) {
            let raw = item.label.as_ref().or(item.url.as_ref()).unwrap();
            assert_eq!(raw.text(), name);
        }
    }

    fn source_labels(events: &[UiEvent]) -> Vec<Vec<String>> {
        events
            .iter()
            .filter_map(|e| match e {
                UiEvent::SourceModelData { items } => {
                    Some(items.iter().map(|i| i.label.to_string()).collect())
                }
                _ => None,
            })
            .collect()
    }

    fn tmp_path(h: &Harness, name: &str) -> String {
        h.tmp.path().join(name).display().to_string()
    }

    fn add_source(label: &str, paths: &[String]) -> ConfigEdit {
        ConfigEdit::AddSource(NewSource {
            label: label.into(),
            paths: paths.to_vec(),
        })
    }

    #[test]
    fn add_source_on_starter_template() {
        let mut h = custom_harness(vykar_core::config::minimal_config_template());
        let original = read(&h);
        let rev = h.ctx.config_revision;
        let path = tmp_path(&h, "a");
        handle_edit_config(
            &mut h.ctx,
            add_source("a", std::slice::from_ref(&path)),
            FormId::Sources,
            rev,
        );
        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Sources, None));
        let new = read(&h);
        assert!(new.starts_with(&original), "{new}");
        let view = EditableConfig::parse(&new).unwrap();
        assert_eq!(view.sources.items.len(), 1, "{new}");
        let item = view.sources.items.first().unwrap();
        assert!(matches!(item.source, SourceView::Rich { .. }), "{new}");
        let values = item.values().unwrap();
        assert_eq!(values.label.as_deref(), Some("a"));
        assert_eq!(values.paths, [path]);
        assert_eq!(forms_revisions(&events), [rev + 1]);
        // No repository resolves the source yet.
        assert_eq!(source_labels(&events), [Vec::<String>::new()]);
        assert!(!fetch_queued(&h));
        assert!(no_tmp_file(&h));
    }

    const ONE_PLAIN: &str = "# top\nrepositories:\n  - url: '{repo}'\n    label: nas   # repo\n\
                             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
                             sources:\n  # mine\n  - '{tmp}/a'   # first\n\
                             # trailing comment\n";

    #[test]
    fn add_source_to_commented_config_changes_only_sources() {
        let mut h = custom_harness(ONE_PLAIN);
        let original = read(&h);
        let rev = h.ctx.config_revision;
        let path = tmp_path(&h, "b");
        handle_edit_config(
            &mut h.ctx,
            add_source("b", std::slice::from_ref(&path)),
            FormId::Sources,
            rev,
        );
        let events = events(&h);
        assert_eq!(edit_result(&events), (FormId::Sources, None));
        let new = read(&h);
        let original_lines: Vec<&str> = original.lines().collect();
        let added: Vec<&str> = new
            .lines()
            .filter(|l| !original_lines.contains(l))
            .collect();
        assert_eq!(added.len(), 2, "{new}");
        let (label_line, path_line) = (added.first().unwrap(), added.get(1).unwrap());
        assert_eq!(*label_line, "  - label: b");
        assert!(path_line.starts_with("    path:"), "{path_line}");
        assert!(path_line.contains(path.as_str()), "{path_line}");
        assert_eq!(
            new.replacen(&format!("{label_line}\n{path_line}\n"), "", 1),
            original
        );
        // The plain '{tmp}/a' keeps its label: no merge into "default".
        assert_eq!(
            source_labels(&events).last().unwrap(),
            &vec!["a".to_string(), "b".to_string()]
        );
    }

    #[test]
    fn folder_of_another_source_is_accepted() {
        let mut h = custom_harness(ONE_PLAIN);
        let rev = h.ctx.config_revision;
        let dup = format!("{}/a/", h.tmp.path().display());
        handle_edit_config(
            &mut h.ctx,
            add_source("x", std::slice::from_ref(&dup)),
            FormId::Sources,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::Sources, None));
    }

    #[test]
    fn folder_of_a_rich_source_is_accepted_without_repository() {
        let mut h = custom_harness(vykar_core::config::minimal_config_template());
        let path = tmp_path(&h, "x");
        for label in ["a", "b"] {
            let rev = h.ctx.config_revision;
            handle_edit_config(
                &mut h.ctx,
                add_source(label, std::slice::from_ref(&path)),
                FormId::Sources,
                rev,
            );
            assert_eq!(edit_result(&events(&h)), (FormId::Sources, None));
        }
    }

    #[test]
    fn folder_twice_in_a_new_source_is_refused() {
        let mut h = custom_harness(vykar_core::config::minimal_config_template());
        let path = tmp_path(&h, "x");
        let rev = h.ctx.config_revision;
        let error = refused(
            &mut h,
            add_source("a", &[path.clone(), format!("{path}/")]),
            FormId::Sources,
            rev,
        );
        assert_eq!(error, format!("{path}/ is already in the list."));
    }

    #[test]
    fn duplicate_label_is_refused() {
        for template in [
            "repositories:\n  - url: '{repo}'\n    label: nas\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}/r'\n    label: r\n",
            // Without a repository core does not check source labels.
            "sources:\n  - path: '{tmp}/r'\n    label: r\n",
        ] {
            let mut h = custom_harness(template);
            let rev = h.ctx.config_revision;
            let path = tmp_path(&h, "b");
            let error = refused(&mut h, add_source("r", &[path]), FormId::Sources, rev);
            assert_eq!(error, "A source named r already exists.", "{template}");
        }
    }

    #[test]
    fn add_sources_keeps_card_data() {
        let mut h = base_harness();
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        h.ctx.upgrade_offer_closed.insert("dummy".into(), 1);
        let rev = h.ctx.config_revision;
        let path = tmp_path(&h, "other");
        handle_edit_config(
            &mut h.ctx,
            add_source("other", std::slice::from_ref(&path)),
            FormId::Sources,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::Sources, None));
        assert!(h.ctx.repo_info.contains_key("dummy"));
        assert!(h.ctx.upgrade_offer_closed.contains_key("dummy"));
        assert!(!fetch_queued(&h));
        let repo = h.ctx.runtime.repos.first().unwrap();
        assert!(
            repo.sources
                .iter()
                .any(|s| s.label == "other" && s.paths.contains(&path)),
            "{:?}",
            repo.sources
        );
    }

    #[test]
    fn update_source_keeps_card_data() {
        let mut h = base_harness();
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        h.ctx.upgrade_offer_closed.insert("dummy".into(), 1);
        let original = read(&h);
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::UpdateSource {
                index: 0,
                form: SourceForm {
                    one_file_system: FieldEdit::Set(true),
                    ..SourceForm::default()
                },
            },
            FormId::Sources,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::Sources, None));
        assert!(h.ctx.repo_info.contains_key("dummy"));
        assert!(h.ctx.upgrade_offer_closed.contains_key("dummy"));
        assert!(!fetch_queued(&h));
        let repo = h.ctx.runtime.repos.first().unwrap();
        assert!(
            repo.sources.first().unwrap().one_file_system,
            "{:?}",
            repo.sources
        );
        let item_line = original
            .lines()
            .find(|l| l.starts_with("  - path: "))
            .unwrap();
        assert_eq!(
            read(&h),
            original.replacen(
                &format!("{item_line}\n"),
                &format!("{item_line}\n    one_file_system: true\n"),
                1
            )
        );
    }

    #[test]
    fn convert_plain_sources_keeps_label() {
        const PLAIN: &str = "repositories:\n  - url: '{repo}'\n    label: nas\n\
                             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
                             sources:\n  - '{tmp}'\n";
        let mut h = custom_harness(PLAIN);
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        let label = vykar_core::config::label_from_path(&h.tmp.path().display().to_string());
        let before = h
            .ctx
            .runtime
            .repos
            .first()
            .unwrap()
            .sources
            .first()
            .unwrap();
        assert_eq!(before.label, label);
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::ConvertPlainSources {
                label: label.clone(),
                form: SourceForm {
                    one_file_system: FieldEdit::Set(true),
                    ..SourceForm::default()
                },
            },
            FormId::Source,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::Source, None));
        let sources = &h.ctx.runtime.repos.first().unwrap().sources;
        assert_eq!(sources.len(), 1);
        let source = sources.first().unwrap();
        assert_eq!(source.label, label);
        assert!(source.one_file_system);
        assert!(h.ctx.repo_info.contains_key("dummy"));
        assert!(!fetch_queued(&h));
    }

    #[test]
    fn remove_source_keeps_card_data() {
        let mut h = base_harness();
        h.ctx
            .repo_info
            .insert("dummy".into(), needs_upgrade_card("nas", "dummy", 1));
        let rev = h.ctx.config_revision;
        handle_edit_config(
            &mut h.ctx,
            ConfigEdit::RemoveSource { index: 0 },
            FormId::SourceRemoval,
            rev,
        );
        assert_eq!(edit_result(&events(&h)), (FormId::SourceRemoval, None));
        // The last source is gone and the config still loads.
        assert!(h.ctx.runtime.repos.first().unwrap().sources.is_empty());
        assert!(vykar_core::config::load_and_resolve(&config_path(&h)).is_ok());
        assert!(h.ctx.repo_info.contains_key("dummy"));
        assert!(!fetch_queued(&h));
    }

    #[test]
    fn apply_scope_of_edit() {
        let cases = [
            (ConfigEdit::SetRetention(None), ApplyScope::SettingsOnly),
            (ConfigEdit::SetSchedule(None), ApplyScope::SettingsOnly),
            (
                ConfigEdit::UpdateRepository {
                    index: 0,
                    form: RepositoryForm::default(),
                },
                ApplyScope::Full,
            ),
            (
                ConfigEdit::AddRepository(NewRepository::default()),
                ApplyScope::Full,
            ),
            (ConfigEdit::RemoveRepository { index: 0 }, ApplyScope::Full),
            (
                ConfigEdit::AddSource(NewSource::default()),
                ApplyScope::SettingsOnly,
            ),
            (
                ConfigEdit::UpdateSource {
                    index: 0,
                    form: SourceForm::default(),
                },
                ApplyScope::SettingsOnly,
            ),
            (
                ConfigEdit::ConvertPlainSources {
                    label: String::new(),
                    form: SourceForm::default(),
                },
                ApplyScope::SettingsOnly,
            ),
            (
                ConfigEdit::RemoveSource { index: 0 },
                ApplyScope::SettingsOnly,
            ),
        ];
        for (edit, scope) in cases {
            assert_eq!(ApplyScope::of_edit(&edit), scope, "{edit:?}");
        }
    }
}
