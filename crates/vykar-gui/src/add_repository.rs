//! The Add repository flow and the first-run wizard: the location and
//! passphrase checks (pure), plus the UI glue that drives the setup shell's
//! repository steps.

use std::fmt;
use std::path::Path;

use crossbeam_channel::Sender;
use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};
use vykar_core::config::edit::{Editability, EditableConfig, NewRepository, NewSource};
use vykar_core::config::{contains_placeholder, expand_tilde};
use vykar_core::storage::{ParsedUrl, compose_repo_url};
use zeroize::Zeroizing;

use crate::messages::{AppCommand, SetupAccess, SetupRequest, SetupSecret, SetupTarget};
use crate::repo_settings::{UrlKind, classify_url, display_region};
use crate::worker::setup::{NOT_EMPTY, UNAVAILABLE};
use crate::{FormState, MainWindow, Page, ReviewRow, SetupStep, ui_state};

const PLAIN_HTTP: &str = "Plain HTTP needs 'plain HTTP (insecure)'.";
const NOT_A_URL: &str = "This location cannot be written as a repository URL.";
const NOTE_NEW: &str = "No repository exists here yet. Vykar will create one.";
const NOTE_EXISTING: &str =
    "A Vykar repository already exists here. Vykar will verify its passphrase before adding it.";

/// Values of the location step as typed.
#[derive(Clone, Default)]
pub(crate) struct LocationForm {
    /// 0 local, 1 S3, 2 REST, 3 SFTP (ComboBox index).
    pub kind: i32,
    pub label: String,
    /// Local folder.
    pub path: String,
    /// S3: `host[:port]`, optionally with https:// or http://.
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub rest_url: String,
    pub access_token: String,
    pub sftp_host: String,
    pub sftp_port: String,
    pub sftp_user: String,
    pub sftp_path: String,
    pub sftp_key: String,
    pub insecure: bool,
}

impl fmt::Debug for LocationForm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let presence = |s: &str| if s.is_empty() { "<empty>" } else { "<set>" };
        f.debug_struct("LocationForm")
            .field("kind", &self.kind)
            .field("label", &self.label)
            .field("path", &self.path)
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &presence(&self.secret_access_key))
            .field("rest_url", &self.rest_url)
            .field("access_token", &presence(&self.access_token))
            .field("sftp_host", &self.sftp_host)
            .field("sftp_port", &self.sftp_port)
            .field("sftp_user", &self.sftp_user)
            .field("sftp_path", &self.sftp_path)
            .field("sftp_key", &self.sftp_key)
            .field("insecure", &self.insecure)
            .finish()
    }
}

pub(crate) fn placeholder_refusal(what: &str) -> String {
    format!(
        "The {what} contains a ${{...}} placeholder, which Vykar would replace from the \
         environment. Set it in the Configuration editor if that is intended."
    )
}

/// Names of the raw entries: text labels, and the url text of unlabelled ones.
pub(crate) fn existing_names(cfg: &EditableConfig) -> Vec<String> {
    cfg.repositories
        .items
        .iter()
        .filter_map(|r| r.label.as_ref().or(r.url.as_ref()))
        .map(|raw| raw.text().to_string())
        .collect()
}

/// "backup", then "backup-2", "backup-3", ...: the first not in `names`.
pub(crate) fn suggest_label(names: &[String]) -> String {
    let free = |candidate: &String| !names.contains(candidate);
    // names.len() + 1 candidates: one of them is free.
    std::iter::once("backup".to_string())
        .chain((2..=names.len() + 1).map(|n| format!("backup-{n}")))
        .find(free)
        .unwrap_or_default()
}

/// Trimmed, non-empty, no `${` placeholder, not one of `names`. Ok is the trimmed label.
pub(crate) fn check_label(label: &str, names: &[String]) -> Result<String, String> {
    let label = label.trim();
    if label.is_empty() {
        return Err("Enter a name for the repository.".into());
    }
    if contains_placeholder(label) {
        return Err(placeholder_refusal("name"));
    }
    if names.iter().any(|n| n == label) {
        return Err(format!("A repository named {label} already exists."));
    }
    Ok(label.to_string())
}

fn compose(parsed: &ParsedUrl) -> Result<String, String> {
    compose_repo_url(parsed).map_err(|_| NOT_A_URL.to_string())
}

fn starts_with_ignore_case(s: &str, prefix: &str) -> bool {
    s.get(..prefix.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(prefix))
}

fn non_empty(s: &str) -> Option<String> {
    let s = s.trim();
    (!s.is_empty()).then(|| s.to_string())
}

/// The entry to add (passphrase None). Err is the sentence to show; it never
/// contains a secret or the composed URL.
pub(crate) fn new_repository(
    form: &LocationForm,
    names: &[String],
) -> Result<NewRepository, String> {
    let label = check_label(&form.label, names)?;
    let fields: &[(&str, &str)] = match form.kind {
        0 => &[("folder", &form.path)],
        1 => &[
            ("endpoint", &form.endpoint),
            ("bucket", &form.bucket),
            ("path prefix", &form.prefix),
            ("region", &form.region),
            ("access key ID", &form.access_key_id),
            ("secret access key", &form.secret_access_key),
        ],
        2 => &[
            ("server URL", &form.rest_url),
            ("access token", &form.access_token),
        ],
        _ => &[
            ("host", &form.sftp_host),
            ("user", &form.sftp_user),
            ("path", &form.sftp_path),
            ("SSH key", &form.sftp_key),
        ],
    };
    if let Some((what, _)) = fields.iter().find(|(_, v)| contains_placeholder(v)) {
        return Err(placeholder_refusal(what));
    }
    let mut repo = NewRepository {
        label: Some(label),
        ..NewRepository::default()
    };
    match form.kind {
        0 => {
            let path = form.path.trim();
            if path.is_empty() {
                return Err("Choose a folder.".into());
            }
            if !Path::new(&expand_tilde(path)).is_absolute() {
                return Err("Use a full path for the folder.".into());
            }
            repo.url = compose(&ParsedUrl::Local {
                path: path.to_string(),
            })?;
        }
        1 => {
            let endpoint = form.endpoint.trim().trim_end_matches('/');
            if endpoint.is_empty() {
                return Err("Enter the endpoint.".into());
            }
            let bucket = form.bucket.trim();
            if bucket.is_empty() {
                return Err("Enter the bucket.".into());
            }
            let (Some(key_id), Some(secret)) = (
                non_empty(&form.access_key_id),
                non_empty(&form.secret_access_key),
            ) else {
                return Err("Enter the access key ID and secret.".into());
            };
            let (endpoint, http) = if starts_with_ignore_case(endpoint, "https://") {
                (format!("https://{}", &endpoint["https://".len()..]), false)
            } else if starts_with_ignore_case(endpoint, "http://") {
                if !form.insecure {
                    return Err(PLAIN_HTTP.into());
                }
                (format!("http://{}", &endpoint["http://".len()..]), true)
            } else if form.insecure {
                (format!("http://{endpoint}"), true)
            } else {
                (format!("https://{endpoint}"), false)
            };
            repo.url = compose(&ParsedUrl::S3 {
                bucket: bucket.to_string(),
                root: form.prefix.trim().trim_matches('/').to_string(),
                endpoint,
            })?;
            repo.region = non_empty(&form.region);
            repo.access_key_id = Some(key_id);
            repo.secret_access_key = Some(secret);
            repo.allow_insecure_http = http;
        }
        2 => {
            let url = form.rest_url.trim();
            let http = if starts_with_ignore_case(url, "https://") {
                false
            } else if starts_with_ignore_case(url, "http://") {
                if !form.insecure {
                    return Err(PLAIN_HTTP.into());
                }
                true
            } else {
                return Err("Enter an https:// or http:// server URL.".into());
            };
            repo.url = compose(&ParsedUrl::Rest {
                url: url.to_string(),
            })?;
            repo.access_token = non_empty(&form.access_token);
            repo.allow_insecure_http = http;
        }
        _ => {
            let host = form.sftp_host.trim();
            if host.is_empty() {
                return Err("Enter the host.".into());
            }
            let port = match form.sftp_port.trim() {
                "" => None,
                p => match p.parse::<u16>() {
                    Ok(n) if n > 0 => Some(n),
                    _ => return Err("Enter a port between 1 and 65535, or leave it empty.".into()),
                },
            };
            let path = form.sftp_path.trim();
            if path.is_empty() {
                return Err("Enter the path on the server.".into());
            }
            let path = if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/{path}")
            };
            repo.url = compose(&ParsedUrl::Sftp {
                user: non_empty(&form.sftp_user),
                host: host.to_string(),
                port,
                path,
            })?;
            repo.sftp_key = non_empty(&form.sftp_key);
        }
    }
    Ok(repo)
}

/// The flow's passphrase choice: `source` is 1 for a stored passphrase, 2
/// for a command, as on the settings pages; ignored when `inherit`.
fn setup_access(
    inherit: bool,
    source: i32,
    pass: &str,
    command: &str,
) -> Result<SetupAccess, String> {
    if inherit {
        return Ok(SetupAccess::Inherit);
    }
    if source == 2 {
        return Ok(SetupAccess::Command(
            check_passcommand(command, "")?.to_string(),
        ));
    }
    check_passphrase(pass)?;
    Ok(SetupAccess::Typed(SetupSecret(Zeroizing::new(
        pass.to_string(),
    ))))
}

fn form_access(g: &FormState<'_>) -> Result<SetupAccess, String> {
    setup_access(
        g.get_ar_inherit_passphrase(),
        g.get_ar_passphrase_source(),
        &g.get_ar_passphrase(),
        &g.get_ar_passcommand(),
    )
}

/// A typed passcommand, trimmed. A placeholder is refused unless the command
/// is the `saved` one.
pub(crate) fn check_passcommand<'a>(command: &'a str, saved: &str) -> Result<&'a str, String> {
    let command = command.trim();
    if command.is_empty() {
        return Err("Enter a command that prints the passphrase.".into());
    }
    if command != saved && contains_placeholder(command) {
        return Err(placeholder_refusal("command"));
    }
    Ok(command)
}

pub(crate) fn check_passphrase(pass: &str) -> Result<(), String> {
    if pass.is_empty() {
        return Err("Enter the passphrase.".into());
    }
    if contains_placeholder(pass) {
        return Err(placeholder_refusal("passphrase"));
    }
    Ok(())
}

/// Open the wizard by itself: no repositories items and no sources items in
/// the raw view, and both lists editable.
pub(crate) fn should_auto_open(cfg: &EditableConfig) -> bool {
    cfg.repositories.items.is_empty()
        && cfg.sources.items.is_empty()
        && cfg.repositories.editability.is_editable()
        && cfg.sources.editability.is_editable()
}

/// Only include non-secret settings on the review page.
fn summary(
    repo: &NewRepository,
    source: Option<&NewSource>,
    existing: bool,
    access: &SetupAccess,
) -> Vec<ReviewRow> {
    let mut rows = Vec::new();
    let mut add = |label: &str, value: &str| {
        rows.push(ReviewRow {
            label: label.into(),
            value: value.into(),
        });
    };
    if let Some(s) = source {
        add("Source", &s.label);
        add("Folders to back up", &s.paths.join("\n"));
    }
    add("Name", repo.label.as_deref().unwrap_or_default());
    let kind = classify_url(&repo.url);
    add(
        if kind == UrlKind::Local {
            "Path"
        } else {
            "URL"
        },
        &repo.url,
    );
    if matches!(kind, UrlKind::S3 { .. }) {
        add(
            "Region",
            display_region(repo.region.as_deref().unwrap_or_default()),
        );
    }
    add(
        "Action",
        if existing {
            "Add existing repository"
        } else {
            "Create new repository"
        },
    );
    let passphrase = match access {
        SetupAccess::Inherit => "Use global settings from Passphrase & compression".to_string(),
        SetupAccess::Typed(_) => "Store in the configuration file".to_string(),
        SetupAccess::Command(c) => format!("From the command {c}"),
    };
    add("Passphrase", &passphrase);
    rows
}

/// The read-only sentence for adding repositories ("" when editable).
fn repositories_readonly(cfg: &EditableConfig) -> String {
    match &cfg.repositories.editability {
        Editability::ReadOnly(reason) => {
            crate::config_forms::read_only_sentence(&reason.to_string())
        }
        Editability::Editable => String::new(),
    }
}

/// Seed repositories_readonly from a ConfigForms config.
pub(crate) fn seed_forms(g: &FormState<'_>, config: &Result<EditableConfig, String>) {
    let readonly = config
        .as_ref()
        .map(repositories_readonly)
        .unwrap_or_default();
    g.set_repositories_readonly(readonly.into());
}

fn cached_names() -> Vec<String> {
    ui_state::with_config_forms(|forms| {
        forms
            .and_then(|f| f.config.as_ref().ok())
            .map(existing_names)
            .unwrap_or_default()
    })
}

fn location_form(g: &FormState<'_>) -> LocationForm {
    LocationForm {
        kind: g.get_ar_kind(),
        label: g.get_ar_label().into(),
        path: g.get_ar_path().into(),
        endpoint: g.get_ar_endpoint().into(),
        bucket: g.get_ar_bucket().into(),
        prefix: g.get_ar_prefix().into(),
        region: g.get_ar_region().into(),
        access_key_id: g.get_ar_access_key_id().into(),
        secret_access_key: g.get_ar_secret_access_key().into(),
        rest_url: g.get_ar_rest_url().into(),
        access_token: g.get_ar_access_token().into(),
        sftp_host: g.get_ar_sftp_host().into(),
        sftp_port: g.get_ar_sftp_port().into(),
        sftp_user: g.get_ar_sftp_user().into(),
        sftp_path: g.get_ar_sftp_path().into(),
        sftp_key: g.get_ar_sftp_key().into(),
        insecure: g.get_ar_insecure(),
    }
}

/// Clear every ar_* property and the checked entry.
fn reset(ui: &MainWindow) {
    let g = ui.global::<FormState>();
    let empty = SharedString::default;
    g.set_ar_flow(false);
    g.set_ar_first_run(false);
    g.set_ar_kind(0);
    g.set_ar_label(empty());
    g.set_ar_path(empty());
    g.set_ar_endpoint(empty());
    g.set_ar_bucket(empty());
    g.set_ar_prefix(empty());
    g.set_ar_region(empty());
    g.set_ar_access_key_id(empty());
    g.set_ar_secret_access_key(empty());
    g.set_ar_rest_url(empty());
    g.set_ar_access_token(empty());
    g.set_ar_sftp_host(empty());
    g.set_ar_sftp_port(empty());
    g.set_ar_sftp_user(empty());
    g.set_ar_sftp_path(empty());
    g.set_ar_sftp_key(empty());
    g.set_ar_insecure(false);
    g.set_ar_inherit_passphrase(false);
    g.set_ar_passphrase_source(1);
    g.set_ar_passphrase(empty());
    g.set_ar_passcommand(empty());
    g.set_ar_target(0);
    g.set_ar_target_note(empty());
    g.set_ar_summary(ModelRc::default());
    g.set_ar_error(empty());
    g.set_ar_busy(false);
    g.set_ar_picking(false);
    ui_state::set_setup_repo(None);
}

/// Open the setup shell on a repository flow: the first-run wizard starts
/// with the sources step, Add repository with the location step.
pub(crate) fn open(ui: &MainWindow, first_run: bool) {
    reset(ui);
    crate::add_sources::reset(ui);
    let g = ui.global::<FormState>();
    g.set_ar_flow(true);
    g.set_ar_first_run(first_run);
    g.set_ar_label(suggest_label(&cached_names()).into());
    ui.set_setup_added_repo(SharedString::default());
    ui.set_setup_step(if first_run {
        SetupStep::Sources
    } else {
        SetupStep::RepoLocation
    });
    ui.set_setup_active(true);
}

/// Close the shell and clear the flow's state, secrets included.
pub(crate) fn close(ui: &MainWindow) {
    reset(ui);
    crate::add_sources::close(ui);
}

/// The source the first run commits with the repository; None otherwise.
/// Checked at the sources step's Next; the worker checks it again.
fn first_run_source(g: &FormState<'_>) -> Option<NewSource> {
    g.get_ar_first_run().then(|| NewSource {
        label: g.get_src_label().trim().to_string(),
        paths: ui_state::with_new_sources(|v| v.clone()),
    })
}

/// The checks the disabled Next button already makes: no unsaved editor text
/// and no form save in flight.
fn may_send(ui: &MainWindow, g: &FormState<'_>) -> bool {
    if ui.get_editor_dirty() {
        g.set_ar_error("Save or discard the YAML editor changes first.".into());
        return false;
    }
    !g.get_any_saving()
}

pub(crate) fn next(ui: &MainWindow, tx: &Sender<AppCommand>) {
    let g = ui.global::<FormState>();
    if g.get_ar_busy() {
        return;
    }
    match ui.get_setup_step() {
        SetupStep::Sources => {
            if let Err(msg) = crate::add_sources::new_source(
                &g.get_src_label(),
                ui_state::with_new_sources(|v| v.clone()),
                &ui_state::existing_source_labels(),
            ) {
                g.set_src_error(msg.into());
                return;
            }
            g.set_src_error(SharedString::default());
            ui.set_setup_step(SetupStep::RepoLocation);
        }
        SetupStep::RepoLocation => {
            if !may_send(ui, &g) {
                return;
            }
            match new_repository(&location_form(&g), &cached_names()) {
                Err(msg) => g.set_ar_error(msg.into()),
                Ok(repo) => {
                    ui_state::set_setup_repo(Some(repo.clone()));
                    g.set_ar_error(SharedString::default());
                    g.set_ar_busy(true);
                    let _ = tx.send(AppCommand::SetupProbe(SetupRequest {
                        repo,
                        source: first_run_source(&g),
                        revision: ui_state::config_forms_revision(),
                    }));
                }
            }
        }
        SetupStep::RepoPassphrase => {
            let access = match form_access(&g) {
                Ok(access) => access,
                Err(msg) => return g.set_ar_error(msg.into()),
            };
            let Some(repo) = ui_state::setup_repo() else {
                return back_to_location(ui);
            };
            g.set_ar_error(SharedString::default());
            let rows = summary(
                &repo,
                first_run_source(&g).as_ref(),
                g.get_ar_target() == 2,
                &access,
            );
            g.set_ar_summary(ModelRc::new(VecModel::from(rows)));
            ui.set_setup_step(SetupStep::RepoFinish);
        }
        SetupStep::RepoFinish => {
            if !may_send(ui, &g) {
                return;
            }
            let Some(repo) = ui_state::setup_repo() else {
                return back_to_location(ui);
            };
            let access = match form_access(&g) {
                Ok(access) => access,
                Err(msg) => return g.set_ar_error(msg.into()),
            };
            g.set_ar_error(SharedString::default());
            g.set_ar_busy(true);
            let _ = tx.send(AppCommand::SetupCommit {
                request: SetupRequest {
                    repo,
                    source: first_run_source(&g),
                    revision: ui_state::config_forms_revision(),
                },
                access,
                expect_existing: g.get_ar_target() == 2,
            });
        }
    }
}

/// Back to the location step: the passphrase fields and the check's result
/// are cleared.
fn back_to_location(ui: &MainWindow) {
    let g = ui.global::<FormState>();
    g.set_ar_passphrase(SharedString::default());
    g.set_ar_passcommand(SharedString::default());
    g.set_ar_target(0);
    g.set_ar_target_note(SharedString::default());
    ui.set_setup_step(SetupStep::RepoLocation);
}

pub(crate) fn back(ui: &MainWindow) {
    let g = ui.global::<FormState>();
    if g.get_ar_busy() {
        return;
    }
    g.set_ar_error(SharedString::default());
    match ui.get_setup_step() {
        SetupStep::RepoFinish => ui.set_setup_step(SetupStep::RepoPassphrase),
        SetupStep::RepoPassphrase => back_to_location(ui),
        SetupStep::RepoLocation if g.get_ar_first_run() => ui.set_setup_step(SetupStep::Sources),
        _ => {}
    }
}

/// A result is for the open flow only while it waits for one.
fn waiting(ui: &MainWindow) -> bool {
    ui.get_setup_active() && ui.global::<FormState>().get_ar_busy()
}

pub(crate) fn apply_probe_result(ui: &MainWindow, target: SetupTarget) {
    if !waiting(ui) {
        return;
    }
    let g = ui.global::<FormState>();
    g.set_ar_busy(false);
    let (code, note) = match target {
        SetupTarget::New => (1, NOTE_NEW),
        SetupTarget::Existing => (2, NOTE_EXISTING),
        SetupTarget::NotEmpty => return g.set_ar_error(NOT_EMPTY.into()),
        SetupTarget::Unavailable => return g.set_ar_error(UNAVAILABLE.into()),
        SetupTarget::Refused(msg) => return g.set_ar_error(msg.into()),
    };
    g.set_ar_inherit_passphrase(g.get_saved_passphrase_source() != 0);
    g.set_ar_target(code);
    g.set_ar_target_note(note.into());
    ui.set_setup_step(SetupStep::RepoPassphrase);
}

pub(crate) fn apply_commit_result(ui: &MainWindow, error: Option<String>) {
    if !waiting(ui) {
        return;
    }
    let g = ui.global::<FormState>();
    g.set_ar_busy(false);
    if let Some(msg) = error {
        g.set_ar_error(msg.into());
        return;
    }
    let name = ui_state::setup_repo()
        .and_then(|r| r.label)
        .unwrap_or_default();
    close(ui);
    // The queued fetch's RepoModelData selects the new repository. With no
    // repositories yet, Overview stays until it arrives.
    ui_state::set_pending_repo_name(Some(name.clone()));
    if ui.get_repo_model().row_count() > 0 {
        ui.set_repo_loading(true);
    }
    ui.set_current_page(Page::Summary);
    ui.set_setup_added_repo(name.into());
}

/// After a ConfigForms: the first one of the process opens the wizard on a
/// config with neither repositories nor sources.
pub(crate) fn after_forms(ui: &MainWindow) {
    if !ui_state::take_auto_open_pending() {
        return;
    }
    let open_it = ui_state::with_config_forms(|forms| {
        forms
            .and_then(|f| f.config.as_ref().ok())
            .is_some_and(should_auto_open)
    });
    if open_it && !ui.get_setup_active() {
        open(ui, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_core::config::edit::{self as config_edit, ConfigEdit};
    use vykar_core::config::minimal_config_template;

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn abs_path() -> String {
        std::env::temp_dir()
            .join("vykar-repo")
            .display()
            .to_string()
    }

    fn local(path: &str) -> LocationForm {
        LocationForm {
            kind: 0,
            label: "backup".into(),
            path: path.into(),
            ..LocationForm::default()
        }
    }

    fn s3(endpoint: &str, insecure: bool) -> LocationForm {
        LocationForm {
            kind: 1,
            label: "cloud".into(),
            endpoint: endpoint.into(),
            bucket: "b".into(),
            access_key_id: "AKID".into(),
            secret_access_key: "s3-secret-value".into(),
            insecure,
            ..LocationForm::default()
        }
    }

    fn rest(url: &str, insecure: bool) -> LocationForm {
        LocationForm {
            kind: 2,
            label: "server".into(),
            rest_url: url.into(),
            access_token: "rest-token-value".into(),
            insecure,
            ..LocationForm::default()
        }
    }

    fn sftp(host: &str, port: &str, path: &str) -> LocationForm {
        LocationForm {
            kind: 3,
            label: "nas".into(),
            sftp_host: host.into(),
            sftp_port: port.into(),
            sftp_user: "backup".into(),
            sftp_path: path.into(),
            ..LocationForm::default()
        }
    }

    #[test]
    fn suggest_label_skips_taken_names() {
        assert_eq!(suggest_label(&[]), "backup");
        assert_eq!(suggest_label(&strings(&["backup"])), "backup-2");
        assert_eq!(suggest_label(&strings(&["backup", "backup-2"])), "backup-3");
    }

    #[test]
    fn check_label_rules() {
        let names = strings(&["nas"]);
        assert!(check_label("", &names).is_err());
        assert!(check_label("  ", &names).is_err());
        assert_eq!(
            check_label("${X}", &names),
            Err(placeholder_refusal("name"))
        );
        assert!(check_label("nas", &names).is_err());
        assert_eq!(check_label(" nas2 ", &names), Ok("nas2".into()));
    }

    #[test]
    fn existing_names_use_label_or_url() {
        let cfg = parse(
            "repositories:\n  - url: /a\n    label: nas\n  - url: /b\n  - url: /c\n    label: c\n",
        );
        assert_eq!(existing_names(&cfg), ["nas", "/b", "c"]);
    }

    #[test]
    fn local_repository() {
        let path = abs_path();
        let repo = new_repository(&local(&path), &[]).unwrap();
        assert_eq!(repo.url, path);
        assert_eq!(repo.label.as_deref(), Some("backup"));
        assert_eq!(repo.region, None);
        assert_eq!(repo.access_key_id, None);
        assert_eq!(repo.secret_access_key, None);
        assert_eq!(repo.access_token, None);
        assert!(!repo.allow_insecure_http);
        assert_eq!(repo.passphrase, None);

        assert_eq!(
            new_repository(&local("relative/repo"), &[]).unwrap_err(),
            "Use a full path for the folder."
        );
        assert_eq!(
            new_repository(&local("  "), &[]).unwrap_err(),
            "Choose a folder."
        );
        let repo = new_repository(&local("~/b"), &[]).unwrap();
        assert_eq!(repo.url, "~/b");
        assert_eq!(
            new_repository(&local(&path), &strings(&["backup"])).unwrap_err(),
            "A repository named backup already exists."
        );
    }

    #[test]
    fn s3_repository() {
        let form = LocationForm {
            prefix: "/x/y/".into(),
            ..s3("s3.example.com", false)
        };
        let repo = new_repository(&form, &[]).unwrap();
        assert_eq!(repo.url, "s3://s3.example.com/b/x/y");
        assert_eq!(repo.region, None);
        assert_eq!(repo.access_key_id.as_deref(), Some("AKID"));
        assert_eq!(repo.secret_access_key.as_deref(), Some("s3-secret-value"));
        assert!(!repo.allow_insecure_http);

        let insecure = new_repository(&s3("minio:9000", true), &[]).unwrap();
        assert_eq!(insecure.url, "s3+http://minio:9000/b");
        assert!(insecure.allow_insecure_http);

        // An explicit https:// ignores the checkbox.
        let explicit = new_repository(&s3("https://h", true), &[]).unwrap();
        assert_eq!(explicit.url, "s3://h/b");
        assert!(!explicit.allow_insecure_http);

        assert_eq!(
            new_repository(&s3("http://h", false), &[]).unwrap_err(),
            PLAIN_HTTP
        );
        let no_bucket = LocationForm {
            bucket: " ".into(),
            ..s3("h", false)
        };
        assert_eq!(
            new_repository(&no_bucket, &[]).unwrap_err(),
            "Enter the bucket."
        );
        let no_secret = LocationForm {
            secret_access_key: String::new(),
            ..s3("h", false)
        };
        assert_eq!(
            new_repository(&no_secret, &[]).unwrap_err(),
            "Enter the access key ID and secret."
        );
        assert_eq!(
            new_repository(&s3(" ", false), &[]).unwrap_err(),
            "Enter the endpoint."
        );
    }

    #[test]
    fn s3_entry_reads_back() {
        let form = LocationForm {
            region: " eu-1 ".into(),
            ..s3("minio:9000", true)
        };
        let repo = new_repository(&form, &[]).unwrap();
        let text = config_edit::apply(minimal_config_template(), &ConfigEdit::AddRepository(repo))
            .unwrap();
        let cfg = parse(&text);
        let entry = cfg.repositories.items.first().unwrap();
        let raw = |r: &Option<vykar_core::config::edit::RawScalar>| {
            r.as_ref().map(|s| s.text().to_string())
        };
        assert_eq!(raw(&entry.url).as_deref(), Some("s3+http://minio:9000/b"));
        assert_eq!(raw(&entry.label).as_deref(), Some("cloud"));
        let conn = &entry.connection;
        assert_eq!(raw(&conn.region).as_deref(), Some("eu-1"));
        assert_eq!(raw(&conn.access_key_id).as_deref(), Some("AKID"));
        assert_eq!(
            raw(&conn.secret_access_key).as_deref(),
            Some("s3-secret-value")
        );
        assert_eq!(
            conn.allow_insecure_http.as_ref().and_then(|r| r.as_bool()),
            Some(true)
        );
    }

    #[test]
    fn rest_repository() {
        let repo = new_repository(&rest("https://backup.example.com/r", false), &[]).unwrap();
        assert_eq!(repo.url, "https://backup.example.com/r");
        assert_eq!(repo.access_token.as_deref(), Some("rest-token-value"));
        assert!(!repo.allow_insecure_http);

        assert_eq!(
            new_repository(&rest("http://h:8080", false), &[]).unwrap_err(),
            PLAIN_HTTP
        );
        let insecure = new_repository(&rest("http://h:8080", true), &[]).unwrap();
        assert!(insecure.allow_insecure_http);
        assert_eq!(
            new_repository(&rest("ftp://x", true), &[]).unwrap_err(),
            "Enter an https:// or http:// server URL."
        );
    }

    #[test]
    fn sftp_repository() {
        let repo = new_repository(&sftp(" nas.local ", "", "/srv/vykar"), &[]).unwrap();
        assert_eq!(repo.url, "sftp://backup@nas.local/srv/vykar");
        assert_eq!(repo.sftp_key, None);
        assert!(!repo.allow_insecure_http);

        let form = LocationForm {
            sftp_user: String::new(),
            sftp_key: " ~/.ssh/id_ed25519.pub ".into(),
            ..sftp("nas", "2222", "backups")
        };
        let repo = new_repository(&form, &[]).unwrap();
        assert_eq!(repo.url, "sftp://nas:2222/backups");
        assert_eq!(repo.sftp_key.as_deref(), Some("~/.ssh/id_ed25519.pub"));

        assert_eq!(
            new_repository(&sftp(" ", "", "/p"), &[]).unwrap_err(),
            "Enter the host."
        );
        assert_eq!(
            new_repository(&sftp("h", "", " "), &[]).unwrap_err(),
            "Enter the path on the server."
        );
        for port in ["0", "70000", "ssh"] {
            assert_eq!(
                new_repository(&sftp("h", port, "/p"), &[]).unwrap_err(),
                "Enter a port between 1 and 65535, or leave it empty.",
                "{port}"
            );
        }
        assert_eq!(
            new_repository(&sftp("h/x", "", "/p"), &[]).unwrap_err(),
            NOT_A_URL
        );
    }

    #[test]
    fn sftp_entry_reads_back() {
        let form = LocationForm {
            sftp_key: "~/.ssh/id_ed25519".into(),
            ..sftp("nas", "2222", "/srv/vykar")
        };
        let repo = new_repository(&form, &[]).unwrap();
        let text = config_edit::apply(minimal_config_template(), &ConfigEdit::AddRepository(repo))
            .unwrap();
        let entry = parse(&text).repositories.items.first().cloned().unwrap();
        assert_eq!(
            entry.url.map(|r| r.text().to_string()).as_deref(),
            Some("sftp://backup@nas:2222/srv/vykar")
        );
        assert!(text.contains("sftp_key: '~/.ssh/id_ed25519'"), "{text}");
    }

    #[test]
    fn placeholders_are_refused() {
        let cases = [
            (local("${HOME}/repo"), "folder"),
            (
                LocationForm {
                    secret_access_key: "${S3_SECRET}".into(),
                    ..s3("h", false)
                },
                "secret access key",
            ),
            (
                LocationForm {
                    bucket: "b-${X}".into(),
                    ..s3("h", false)
                },
                "bucket",
            ),
            (
                LocationForm {
                    access_token: "${TOKEN}".into(),
                    ..rest("https://h", false)
                },
                "access token",
            ),
            (sftp("${HOST}", "", "/p"), "host"),
        ];
        for (form, what) in cases {
            assert_eq!(
                new_repository(&form, &[]).unwrap_err(),
                placeholder_refusal(what),
                "{form:?}"
            );
        }
    }

    #[test]
    fn setup_access_choices() {
        assert!(matches!(
            setup_access(true, 2, "", ""),
            Ok(SetupAccess::Inherit)
        ));
        assert!(matches!(
            setup_access(false, 1, "pw", "ignored"),
            Ok(SetupAccess::Typed(ref s)) if s.0.as_str() == "pw"
        ));
        assert!(setup_access(false, 1, "", "pass show x").is_err());
        assert!(matches!(
            setup_access(false, 2, "ignored", " pass show x "),
            Ok(SetupAccess::Command(ref c)) if c == "pass show x"
        ));
        assert_eq!(
            setup_access(false, 2, "", "  ").unwrap_err(),
            "Enter a command that prints the passphrase."
        );
        assert_eq!(
            setup_access(false, 2, "", "pass show ${ITEM}").unwrap_err(),
            placeholder_refusal("command")
        );
        let repo = new_repository(&local(&abs_path()), &[]).unwrap();
        let rows = summary(
            &repo,
            None,
            false,
            &SetupAccess::Command("pass show x".into()),
        );
        assert_eq!(
            rows.last().unwrap().value.as_str(),
            "From the command pass show x"
        );
        let shown = format!("{:?}", SetupAccess::Command("pass show x".into()));
        assert!(!shown.contains("pass show x"), "{shown}");
    }

    #[test]
    fn passphrase_rules() {
        assert_eq!(
            check_passphrase("${PW}"),
            Err(placeholder_refusal("passphrase"))
        );
        assert!(check_passphrase("").is_err());
        assert_eq!(check_passphrase("pw"), Ok(()));
    }

    #[test]
    fn auto_open_only_on_an_empty_editable_config() {
        assert!(should_auto_open(&parse(minimal_config_template())));
        assert!(should_auto_open(&parse("")));
        assert!(!should_auto_open(&parse("sources:\n  - /a\n")));
        assert!(!should_auto_open(&parse("repositories:\n  - url: /r\n")));
        assert!(!should_auto_open(&parse("repositories: []\n")));
    }

    #[test]
    fn debug_output_has_no_secrets() {
        let form = LocationForm {
            access_token: "rest-token-value".into(),
            ..s3("h", false)
        };
        let shown = format!("{form:?}");
        assert!(!shown.contains("s3-secret-value"), "{shown}");
        assert!(!shown.contains("rest-token-value"), "{shown}");

        let repo = NewRepository {
            access_token: Some("rest-token-value".into()),
            ..new_repository(&s3("h", false), &[]).unwrap()
        };
        let command = AppCommand::SetupCommit {
            request: SetupRequest {
                repo,
                source: None,
                revision: 1,
            },
            access: SetupAccess::Typed(SetupSecret(Zeroizing::new("typed-passphrase".into()))),
            expect_existing: false,
        };
        let shown = format!("{command:?}");
        for secret in ["s3-secret-value", "rest-token-value", "typed-passphrase"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[test]
    fn summary_rows_for_first_run_and_existing_repositories() {
        let repo = new_repository(&local(&abs_path()), &[]).unwrap();
        let source = NewSource {
            label: "docs".into(),
            paths: vec!["/a".into(), "/b".into()],
        };
        let typed = SetupAccess::Typed(SetupSecret(Zeroizing::new("pw".into())));
        let rows = summary(&repo, Some(&source), false, &typed);
        assert_eq!(
            rows.iter()
                .map(|r| (r.label.as_str(), r.value.as_str()))
                .collect::<Vec<_>>(),
            [
                ("Source", "docs"),
                ("Folders to back up", "/a\n/b"),
                ("Name", "backup"),
                ("Path", repo.url.as_str()),
                ("Action", "Create new repository"),
                ("Passphrase", "Store in the configuration file"),
            ]
        );
        let rows = summary(&repo, None, true, &SetupAccess::Inherit);
        assert_eq!(rows.len(), 4);
        let action = rows.get(2).unwrap();
        let passphrase = rows.get(3).unwrap();
        assert_eq!(action.value.as_str(), "Add existing repository");
        assert!(passphrase.value.contains("Passphrase & compression"));
    }

    #[test]
    fn s3_summary_shows_region_but_no_credentials() {
        let mut repo = new_repository(&s3("h", false), &[]).unwrap();
        for (region, expected) in [(None, "us-east-1 (default)"), (Some("eu-1"), "eu-1")] {
            repo.region = region.map(str::to_owned);
            let rows = summary(&repo, None, false, &SetupAccess::Inherit);
            assert_eq!(rows.len(), 5);
            let url = rows.get(1).unwrap();
            let region = rows.get(2).unwrap();
            assert_eq!(url.label.as_str(), "URL");
            assert_eq!(url.value.as_str(), repo.url);
            assert_eq!(region.label.as_str(), "Region");
            assert_eq!(region.value.as_str(), expected);
            assert!(
                rows.iter().all(
                    |row| !row.value.contains("AKID") && !row.value.contains("s3-secret-value")
                )
            );
        }
    }
}
