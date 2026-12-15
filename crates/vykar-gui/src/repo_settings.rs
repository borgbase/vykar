//! The repository Settings page: seeding the form for one `repositories[]`
//! entry from the raw config view, and building the edit on Save.

use std::fmt;

use slint::{ComponentHandle, SharedString};
use vykar_core::compress::{DEFAULT_ZSTD_LEVEL, zstd_level_range};
use vykar_core::config::CompressionAlgorithm;
use vykar_core::config::contains_placeholder;
use vykar_core::config::edit::{
    CompressionForm, Editability, EditableConfig, EncryptionEdit, FieldEdit, PassphraseSource,
    PassphraseSourceKind, RawScalar, ReadOnlyReason, RepositoryForm,
};
use vykar_core::storage::{ParsedUrl, parse_repo_url};

use crate::config_forms::read_only_sentence;
use crate::messages::FormsData;
use crate::ui_state;
use crate::{FormState, MainWindow, Page, RepoSettingsValues};

pub(crate) const NO_SELECTION: &str = "No repository is selected.";
pub(crate) const NOT_FOUND: &str = "This repository is no longer in the configuration file.";
pub(crate) const DISAGREE: &str = "The configuration file and the loaded repositories disagree. \
                                   Reload the configuration in the Configuration editor.";
pub(crate) const UNAVAILABLE: &str = "The configuration is not available.";
pub(crate) const SELECTION_CHANGED: &str =
    "The selection changed; check the values and save again.";
const SFTP_READ_ONLY: &str = "SFTP connection settings are edited in the Configuration editor.";
const UNKNOWN_READ_ONLY: &str = "The repository URL could not be classified (it may come from an \
                                 environment variable), so its connection settings are edited in \
                                 the Configuration editor.";
const ENTRY_READ_ONLY: &str = "This repository entry cannot be edited here.";
const NOT_INHERITABLE: &str = "This repository has custom encryption settings. Review them in the \
                               Configuration editor before using the global passphrase settings.";

/// Backend of a raw (unexpanded) repository URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UrlKind {
    Local,
    S3 { http: bool },
    Rest { http: bool },
    Sftp,
    Unknown,
}

fn starts_with_ignore_case(s: &str, prefix: &str) -> bool {
    s.get(..prefix.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(prefix))
}

/// Classify without expanding placeholders. A URL with a placeholder goes by
/// its literal scheme prefix only; one starting with a placeholder is Unknown.
pub(crate) fn classify_url(raw: &str) -> UrlKind {
    let raw = raw.trim();
    if !contains_placeholder(raw) {
        return match parse_repo_url(raw) {
            Ok(ParsedUrl::Local { .. }) => UrlKind::Local,
            Ok(ParsedUrl::S3 { endpoint, .. }) => UrlKind::S3 {
                http: endpoint.starts_with("http://"),
            },
            Ok(ParsedUrl::Rest { .. }) => UrlKind::Rest {
                http: starts_with_ignore_case(raw, "http://"),
            },
            Ok(ParsedUrl::Sftp { .. }) => UrlKind::Sftp,
            Err(_) => UrlKind::Unknown,
        };
    }
    if raw.starts_with("${") {
        return UrlKind::Unknown;
    }
    let is = |prefix| starts_with_ignore_case(raw, prefix);
    if is("s3://") || is("s3+https://") {
        UrlKind::S3 { http: false }
    } else if is("s3+http://") {
        UrlKind::S3 { http: true }
    } else if is("https://") {
        UrlKind::Rest { http: false }
    } else if is("http://") {
        UrlKind::Rest { http: true }
    } else if is("sftp://") {
        UrlKind::Sftp
    } else if is("file://") || !raw.contains("://") {
        UrlKind::Local
    } else {
        UrlKind::Unknown
    }
}

pub(crate) fn display_region(region: &str) -> &str {
    if region.is_empty() {
        "us-east-1 (default)"
    } else {
        region
    }
}

fn backend_name(kind: UrlKind) -> &'static str {
    match kind {
        UrlKind::Local => "Local folder",
        UrlKind::S3 { http: false } => "S3",
        UrlKind::S3 { http: true } => "S3 (plain HTTP)",
        UrlKind::Rest { http: false } => "REST server",
        UrlKind::Rest { http: true } => "REST server (plain HTTP)",
        UrlKind::Sftp => "SFTP",
        UrlKind::Unknown => "Unknown",
    }
}

/// Secret form values, kept out of Slint structs (generated structs derive Debug).
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct RepoSecrets {
    pub secret_access_key: String,
    pub access_token: String,
    pub passphrase: String,
    pub passcommand: String,
}

impl fmt::Debug for RepoSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let presence = |s: &str| if s.is_empty() { "<empty>" } else { "<set>" };
        f.debug_struct("RepoSecrets")
            .field("secret_access_key", &presence(&self.secret_access_key))
            .field("access_token", &presence(&self.access_token))
            .field("passphrase", &presence(&self.passphrase))
            .field("passcommand", &presence(&self.passcommand))
            .finish()
    }
}

/// Display-only state of the page for one entry.
#[derive(Debug, Clone, Default)]
pub(crate) struct RepoPage {
    pub backend: String,
    /// Raw text, placeholders verbatim; "" when not text.
    pub url: String,
    pub region: String,
    /// 0 nothing to edit (local), 1 S3, 2 REST, 3 read-only.
    pub connection: i32,
    /// Show the allow_insecure_http checkbox.
    pub insecure_scheme: bool,
    /// "" or the sentence for the whole entry; the other read-only fields
    /// likewise for their section.
    pub entry_readonly: String,
    pub connection_readonly: String,
    pub encryption_readonly: String,
    pub compression_readonly: String,
    pub enc_inheritable: bool,
    /// Where the top-level section gets the passphrase from.
    pub enc_inherited: String,
    /// The top-level compression, e.g. "auto, zstd level 3".
    pub comp_inherited: String,
    /// The entry's own compression block sets zstd_level.
    pub comp_had_level: bool,
    pub remove_readonly: String,
}

pub(crate) struct RepoSeed {
    pub values: RepoSettingsValues,
    pub secrets: RepoSecrets,
    pub page: RepoPage,
}

fn sentence(reason: &ReadOnlyReason) -> String {
    read_only_sentence(&reason.to_string())
}

pub(crate) fn readonly_of(e: &Editability) -> String {
    match e {
        Editability::ReadOnly(r) => sentence(r),
        Editability::Editable => String::new(),
    }
}

/// A text field's seed: absent or null is "", text is kept verbatim.
fn seed_text(field: &'static str, raw: &Option<RawScalar>) -> Result<String, ReadOnlyReason> {
    match raw {
        None => Ok(String::new()),
        Some(r) if r.is_null() => Ok(String::new()),
        Some(r) => r
            .as_text()
            .map(str::to_string)
            .ok_or(ReadOnlyReason::Unrepresentable { field }),
    }
}

fn seed_bool(field: &'static str, raw: &Option<RawScalar>) -> Result<bool, ReadOnlyReason> {
    match raw {
        None => Ok(false),
        Some(r) if r.is_null() => Ok(false),
        Some(r) => r.as_bool().ok_or_else(|| {
            if r.has_placeholder() {
                ReadOnlyReason::Placeholder { field }
            } else {
                ReadOnlyReason::Unrepresentable { field }
            }
        }),
    }
}

pub(crate) fn source_index(kind: PassphraseSourceKind) -> i32 {
    match kind {
        PassphraseSourceKind::Prompt => 0,
        PassphraseSourceKind::Stored => 1,
        PassphraseSourceKind::Command => 2,
    }
}

pub(crate) fn source_text(kind: PassphraseSourceKind) -> &'static str {
    match kind {
        PassphraseSourceKind::Prompt => "Ask when needed",
        PassphraseSourceKind::Stored => "Stored in the configuration file",
        PassphraseSourceKind::Command => "From a command",
    }
}

const ALGORITHMS: [CompressionAlgorithm; 4] = [
    CompressionAlgorithm::Auto,
    CompressionAlgorithm::None,
    CompressionAlgorithm::Lz4,
    CompressionAlgorithm::Zstd,
];

pub(crate) fn algorithm_index(a: CompressionAlgorithm) -> i32 {
    match a {
        CompressionAlgorithm::Auto => 0,
        CompressionAlgorithm::None => 1,
        CompressionAlgorithm::Lz4 => 2,
        CompressionAlgorithm::Zstd => 3,
    }
}

fn uses_level(a: CompressionAlgorithm) -> bool {
    matches!(a, CompressionAlgorithm::Auto | CompressionAlgorithm::Zstd)
}

pub(crate) fn compression_text(form: &CompressionForm) -> String {
    if form.algorithm == CompressionAlgorithm::Zstd {
        format!(
            "zstd level {}",
            form.zstd_level.unwrap_or(DEFAULT_ZSTD_LEVEL)
        )
    } else if form.algorithm == CompressionAlgorithm::Auto {
        format!(
            "{}, zstd level {}",
            form.algorithm.as_str(),
            form.zstd_level.unwrap_or(DEFAULT_ZSTD_LEVEL)
        )
    } else {
        form.algorithm.as_str().to_string()
    }
}

/// Seed for entry `index` of `cfg`; None when there is no such entry.
pub(crate) fn repo_seed(cfg: &EditableConfig, index: usize) -> Option<RepoSeed> {
    let entry = cfg.repositories.items.get(index)?;
    let text_of = |r: &Option<RawScalar>| {
        r.as_ref()
            .and_then(RawScalar::as_text)
            .unwrap_or_default()
            .to_string()
    };
    let url = text_of(&entry.url);
    let kind = classify_url(&url);
    let mut values = RepoSettingsValues::default();
    let mut secrets = RepoSecrets::default();
    let mut page = RepoPage {
        backend: backend_name(kind).to_string(),
        url,
        entry_readonly: readonly_of(&entry.editability),
        insecure_scheme: matches!(
            kind,
            UrlKind::S3 { http: true } | UrlKind::Rest { http: true }
        ),
        ..RepoPage::default()
    };

    // Connection
    let conn = &entry.connection;
    page.connection = match kind {
        UrlKind::Local => 0,
        UrlKind::S3 { .. } => 1,
        UrlKind::Rest { .. } => 2,
        UrlKind::Sftp | UrlKind::Unknown => 3,
    };
    // Display only, like the URL: "" when set but not text.
    if page.connection == 1 {
        page.region =
            if !conn.region_present || conn.region.as_ref().is_some_and(RawScalar::is_null) {
                display_region("").to_owned()
            } else {
                text_of(&conn.region)
            };
    }
    match kind {
        UrlKind::Sftp => page.connection_readonly = SFTP_READ_ONLY.to_string(),
        UrlKind::Unknown => page.connection_readonly = UNKNOWN_READ_ONLY.to_string(),
        _ => {
            let seeded = (|| -> Result<(), ReadOnlyReason> {
                if page.connection == 1 {
                    values.access_key_id = seed_text("access_key_id", &conn.access_key_id)?.into();
                    secrets.secret_access_key =
                        seed_text("secret_access_key", &conn.secret_access_key)?;
                }
                if page.connection == 2 {
                    secrets.access_token = seed_text("access_token", &conn.access_token)?;
                }
                if page.insecure_scheme {
                    values.allow_insecure_http =
                        seed_bool("allow_insecure_http", &conn.allow_insecure_http)?;
                }
                Ok(())
            })();
            if let Err(r) = seeded {
                page.connection_readonly = sentence(&r);
            }
        }
    }

    // Encryption
    let enc = &entry.encryption;
    page.encryption_readonly = readonly_of(&enc.editability);
    values.enc_inherit = !enc.present;
    let source = if enc.present {
        enc.view.source()
    } else {
        cfg.encryption.view.source()
    };
    values.enc_source = source_index(source);
    if enc.present {
        let seeded = seed_text("passphrase", &enc.view.passphrase)
            .and_then(|p| Ok((p, seed_text("passcommand", &enc.view.passcommand)?)));
        match seeded {
            Ok((p, c)) => {
                secrets.passphrase = p;
                secrets.passcommand = c;
            }
            Err(r) => {
                if page.encryption_readonly.is_empty() {
                    page.encryption_readonly = sentence(&r);
                }
            }
        }
    }
    page.enc_inheritable = entry.encryption_inheritable;
    page.enc_inherited = source_text(cfg.encryption.view.source()).to_string();

    // Compression
    let comp = &entry.compression;
    page.compression_readonly = readonly_of(&comp.editability);
    values.comp_inherit = !comp.present;
    let top = cfg.compression.view.form();
    let (form, had_level) = if comp.present {
        (comp.view.form(), comp.view.zstd_level.is_some())
    } else {
        (top, false)
    };
    let form = form.unwrap_or(CompressionForm {
        algorithm: CompressionAlgorithm::Auto,
        zstd_level: None,
    });
    values.comp_algorithm = algorithm_index(form.algorithm);
    values.comp_level = form.zstd_level.unwrap_or(DEFAULT_ZSTD_LEVEL);
    page.comp_had_level = had_level;
    page.comp_inherited = top.map_or_else(
        || "(see the configuration file)".to_string(),
        |f| compression_text(&f),
    );

    // Removal
    page.remove_readonly = match (&cfg.repositories.editability, &entry.removability) {
        (Editability::ReadOnly(r), _) | (_, Editability::ReadOnly(r)) => sentence(r),
        _ => String::new(),
    };

    Some(RepoSeed {
        values,
        secrets,
        page,
    })
}

/// Keep when `now` (trimmed when `trim`) equals `base`, Remove when empty.
fn text_edit(base: &str, now: &str, trim: bool) -> FieldEdit<String> {
    let v = if trim { now.trim() } else { now };
    if v == base {
        FieldEdit::Keep
    } else if v.is_empty() {
        FieldEdit::Remove
    } else {
        FieldEdit::Set(v.to_string())
    }
}

fn encryption_edit(
    seed: &RepoSeed,
    n: &RepoSettingsValues,
    ns: &RepoSecrets,
) -> Result<EncryptionEdit, String> {
    let (b, bs) = (&seed.values, &seed.secrets);
    let same_secret = match n.enc_source {
        1 => ns.passphrase == bs.passphrase,
        2 => ns.passcommand == bs.passcommand,
        _ => true,
    };
    let unchanged = n.enc_inherit == b.enc_inherit
        && (n.enc_inherit || (n.enc_source == b.enc_source && same_secret));
    if unchanged {
        return Ok(EncryptionEdit::Keep);
    }
    if n.enc_inherit {
        return if seed.page.enc_inheritable {
            Ok(EncryptionEdit::Inherit)
        } else {
            Err(NOT_INHERITABLE.into())
        };
    }
    let source = match n.enc_source {
        1 => {
            let p = ns.passphrase.as_str();
            if p.is_empty() {
                return Err("Enter the passphrase, or choose Ask when needed.".into());
            }
            if p != bs.passphrase && contains_placeholder(p) {
                return Err(
                    "The passphrase contains a ${...} placeholder, which Vykar would \
                            replace from the environment. Set it in the Configuration editor if that is intended."
                        .into(),
                );
            }
            PassphraseSource::Stored(p.to_string())
        }
        2 => {
            let c = ns.passcommand.trim();
            if c.is_empty() {
                return Err("Enter the command, or choose Ask when needed.".into());
            }
            if c != bs.passcommand && contains_placeholder(c) {
                return Err(
                    "The command contains a ${...} placeholder, which Vykar would \
                            replace from the environment. Set it in the Configuration editor if that is intended."
                        .into(),
                );
            }
            PassphraseSource::Command(c.to_string())
        }
        _ => PassphraseSource::Prompt,
    };
    Ok(EncryptionEdit::Override(source))
}

fn compression_edit(
    seed: &RepoSeed,
    n: &RepoSettingsValues,
) -> Result<FieldEdit<CompressionForm>, String> {
    let b = &seed.values;
    let unchanged = n.comp_inherit == b.comp_inherit
        && (n.comp_inherit
            || (n.comp_algorithm == b.comp_algorithm && n.comp_level == b.comp_level));
    if unchanged {
        return Ok(FieldEdit::Keep);
    }
    if n.comp_inherit {
        return Ok(FieldEdit::Remove);
    }
    compression_settings(n.comp_algorithm, n.comp_level, seed.page.comp_had_level)
}

pub(crate) fn compression_settings(
    index: i32,
    level: i32,
    had: bool,
) -> Result<FieldEdit<CompressionForm>, String> {
    let algorithm = usize::try_from(index)
        .ok()
        .and_then(|i| ALGORITHMS.get(i).copied())
        .ok_or("Choose a compression algorithm.")?;
    let write_level = if uses_level(algorithm) {
        had || level != DEFAULT_ZSTD_LEVEL
    } else {
        had
    };
    let range = zstd_level_range();
    if write_level && !range.contains(&level) {
        return Err(format!(
            "The zstd level must be between {} and {}.",
            range.start(),
            range.end()
        ));
    }
    Ok(FieldEdit::Set(CompressionForm {
        algorithm,
        zstd_level: write_level.then_some(level),
    }))
}

/// The edit for the page's current values, Ok(None) when nothing changed.
/// Err is the message for the page's error line (never contains a value).
pub(crate) fn repository_form(
    seed: &RepoSeed,
    values: &RepoSettingsValues,
    secrets: &RepoSecrets,
) -> Result<Option<RepositoryForm>, String> {
    let page = &seed.page;
    if !page.entry_readonly.is_empty() {
        return Err(ENTRY_READ_ONLY.into());
    }
    let (b, bs) = (&seed.values, &seed.secrets);
    let mut form = RepositoryForm::default();
    if page.connection_readonly.is_empty() {
        match page.connection {
            1 => {
                form.access_key_id = text_edit(&b.access_key_id, &values.access_key_id, true);
                form.secret_access_key =
                    text_edit(&bs.secret_access_key, &secrets.secret_access_key, false);
            }
            2 => form.access_token = text_edit(&bs.access_token, &secrets.access_token, false),
            _ => {}
        }
        if page.insecure_scheme && values.allow_insecure_http != b.allow_insecure_http {
            form.allow_insecure_http = if values.allow_insecure_http {
                FieldEdit::Set(true)
            } else {
                FieldEdit::Remove
            };
        }
    }
    if page.encryption_readonly.is_empty() {
        form.encryption = encryption_edit(seed, values, secrets)?;
    }
    if page.compression_readonly.is_empty() {
        form.compression = compression_edit(seed, values)?;
    }
    let unchanged = form.access_key_id == FieldEdit::Keep
        && form.secret_access_key == FieldEdit::Keep
        && form.access_token == FieldEdit::Keep
        && form.allow_insecure_http == FieldEdit::Keep
        && matches!(form.encryption, EncryptionEdit::Keep)
        && form.compression == FieldEdit::Keep;
    Ok((!unchanged).then_some(form))
}

/// Raw index of `name`: its position in `forms.repo_names`, accepted only
/// when the list has one name per raw entry and the entry at that position
/// is that repository (its label, or its URL when unlabelled, where the raw
/// text is what the name was resolved from). Err is the sentence to show.
pub(crate) fn raw_index(forms: &FormsData, name: Option<&str>) -> Result<usize, String> {
    let name = name.ok_or(NO_SELECTION)?;
    let cfg = forms.config.as_ref().map_err(|_| UNAVAILABLE)?;
    if forms.repo_names.len() != cfg.repositories.items.len() {
        return Err(DISAGREE.into());
    }
    let index = forms
        .repo_names
        .iter()
        .position(|n| n == name)
        .ok_or(NOT_FOUND)?;
    let entry = cfg.repositories.items.get(index).ok_or(DISAGREE)?;
    let label = entry.label.as_ref().filter(|l| !l.is_null());
    let checkable = |raw: Option<&RawScalar>, tilde: bool| {
        raw.and_then(RawScalar::as_text)
            .filter(|t| !contains_placeholder(t) && !(tilde && t.starts_with('~')))
            .map(str::to_string)
    };
    let expected = match label {
        Some(l) => checkable(Some(l), false),
        None => checkable(entry.url.as_ref(), true),
    };
    match expected {
        Some(text) if text != name => Err(DISAGREE.into()),
        _ => Ok(index),
    }
}

enum Seeded {
    Unavailable,
    Missing(String),
    Found(Box<RepoSeed>),
}

fn set_values(g: &FormState<'_>, v: &RepoSettingsValues, s: &RepoSecrets) {
    g.set_repo_settings(v.clone());
    g.set_repo_settings_baseline(v.clone());
    let secret = |s: &str| SharedString::from(s);
    g.set_rs_secret_access_key(secret(&s.secret_access_key));
    g.set_rs_secret_access_key_baseline(secret(&s.secret_access_key));
    g.set_rs_access_token(secret(&s.access_token));
    g.set_rs_access_token_baseline(secret(&s.access_token));
    g.set_rs_passphrase(secret(&s.passphrase));
    g.set_rs_passphrase_baseline(secret(&s.passphrase));
    g.set_rs_passcommand(secret(&s.passcommand));
    g.set_rs_passcommand_baseline(secret(&s.passcommand));
}

fn set_page(g: &FormState<'_>, p: &RepoPage) {
    g.set_rs_backend(p.backend.as_str().into());
    g.set_rs_url(p.url.as_str().into());
    g.set_rs_region(p.region.as_str().into());
    g.set_rs_connection(p.connection);
    g.set_rs_insecure_scheme(p.insecure_scheme);
    g.set_rs_entry_readonly(p.entry_readonly.as_str().into());
    g.set_rs_connection_readonly(p.connection_readonly.as_str().into());
    g.set_rs_encryption_readonly(p.encryption_readonly.as_str().into());
    g.set_rs_compression_readonly(p.compression_readonly.as_str().into());
    g.set_rs_enc_inheritable(p.enc_inheritable);
    g.set_rs_enc_inherited(p.enc_inherited.as_str().into());
    g.set_rs_comp_inherited(p.comp_inherited.as_str().into());
    g.set_rs_remove_readonly(p.remove_readonly.as_str().into());
}

/// The seed of the selected repository from the cached ConfigForms, with its
/// raw index.
pub(crate) fn current_seed(name: Option<&str>) -> Result<(usize, RepoSeed), String> {
    ui_state::with_config_forms(|forms| {
        let forms = forms.ok_or(UNAVAILABLE)?;
        let cfg = forms.config.as_ref().map_err(|_| UNAVAILABLE)?;
        let index = raw_index(forms, name)?;
        let seed = repo_seed(cfg, index).ok_or(DISAGREE)?;
        Ok((index, seed))
    })
}

/// Seed the Settings page for the selected repository from the cached
/// ConfigForms. Re-seeds when `force` or when (revision, repo name) differs
/// from the last seed. Never touches repo_settings_saving.
pub(crate) fn seed(ui: &MainWindow, force: bool) {
    let g = ui.global::<FormState>();
    let range = zstd_level_range();
    g.set_zstd_min(*range.start());
    g.set_zstd_max(*range.end());

    let name = ui_state::current_repo_name(ui);
    let key = (ui_state::config_forms_revision(), name.clone());
    if !force && ui_state::repo_form_key().as_ref() == Some(&key) {
        return;
    }
    // Only compute inside the borrow; every setter runs after it.
    let seeded = ui_state::with_config_forms(|forms| {
        let Some(forms) = forms else {
            return Seeded::Unavailable;
        };
        let Ok(cfg) = &forms.config else {
            return Seeded::Unavailable;
        };
        match raw_index(forms, name.as_deref()) {
            Err(msg) => Seeded::Missing(msg),
            Ok(i) => repo_seed(cfg, i).map_or_else(
                || Seeded::Missing(DISAGREE.into()),
                |s| Seeded::Found(Box::new(s)),
            ),
        }
    });
    ui_state::set_repo_form_key(Some(key));

    match seeded {
        Seeded::Found(s) => {
            ui_state::with_config_forms(|data| {
                if let Some(data) = data
                    && let Ok(cfg) = &data.config
                    && let Ok(index) = raw_index(data, name.as_deref())
                {
                    crate::config_forms::seed_repo_policy(&g, cfg, index);
                }
            });
            set_values(&g, &s.values, &s.secrets);
            set_page(&g, &s.page);
            g.set_rs_missing(SharedString::default());
            g.set_rs_present(true);
            g.set_repo_settings_error(SharedString::default());
        }
        Seeded::Unavailable | Seeded::Missing(_) => {
            let missing = match seeded {
                Seeded::Missing(m) => m,
                _ => String::new(),
            };
            set_values(&g, &RepoSettingsValues::default(), &RepoSecrets::default());
            set_page(&g, &RepoPage::default());
            g.set_rs_present(false);
            g.set_rs_missing(missing.into());
        }
    }
}

/// A removal succeeded: drop the removed row, select the first remaining
/// repository's Summary (or the empty state). The Full apply's queued
/// FetchAllRepoInfo then sends the new repository model.
pub(crate) fn after_removal(ui: &MainWindow, removed: Option<&str>) {
    if let Some(name) = removed {
        ui_state::remove_repo(name);
    }
    ui_state::replace_snapshot_data(ui, Vec::new());
    ui.set_current_repo_index(0);
    ui.set_current_page(Page::Summary);
    let current = ui_state::current_repo_name(ui);
    ui_state::refresh_repo_source_model(current.as_deref());
    seed(ui, false);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    fn seed_of(text: &str) -> RepoSeed {
        repo_seed(&parse(text), 0).unwrap()
    }

    /// The form with the seed's own values changed by `change`.
    fn form_with(
        seed: &RepoSeed,
        change: impl FnOnce(&mut RepoSettingsValues, &mut RepoSecrets),
    ) -> Result<Option<RepositoryForm>, String> {
        let (mut values, mut secrets) = (seed.values.clone(), seed.secrets.clone());
        change(&mut values, &mut secrets);
        repository_form(seed, &values, &secrets)
    }

    #[test]
    fn classify_url_cases() {
        let cases = [
            ("/a", UrlKind::Local),
            ("rel", UrlKind::Local),
            ("file:///a", UrlKind::Local),
            ("s3://h/b", UrlKind::S3 { http: false }),
            ("S3://h/b", UrlKind::S3 { http: false }),
            ("s3+http://h:9000/b", UrlKind::S3 { http: true }),
            ("https://x", UrlKind::Rest { http: false }),
            ("HTTP://x", UrlKind::Rest { http: true }),
            ("sftp://u@h/p", UrlKind::Sftp),
            ("${REPO_URL}", UrlKind::Unknown),
            ("s3://${HOST}/b", UrlKind::S3 { http: false }),
            ("http://${HOST}/x", UrlKind::Rest { http: true }),
            ("ftp://x", UrlKind::Unknown),
        ];
        for (raw, kind) in cases {
            assert_eq!(classify_url(raw), kind, "{raw:?}");
        }
    }

    const S3: &str = "\
repositories:
  - url: s3://h/b
    region: eu-1
    access_key_id: AK
    secret_access_key: ${S3_SECRET}
";

    #[test]
    fn seed_s3_shows_placeholders_verbatim_and_keeps_them() {
        let seed = seed_of(S3);
        assert_eq!(seed.page.connection, 1);
        assert_eq!(seed.page.connection_readonly, "");
        assert!(!seed.page.insecure_scheme);
        assert_eq!(seed.secrets.secret_access_key, "${S3_SECRET}");
        assert_eq!(seed.page.region.as_str(), "eu-1");
        assert!(matches!(form_with(&seed, |_, _| {}), Ok(None)));

        let form = form_with(&seed, |v, _| v.access_key_id = " new-id ".into())
            .unwrap()
            .unwrap();
        assert_eq!(form.region, FieldEdit::Keep);
        assert_eq!(form.access_key_id, FieldEdit::Set("new-id".into()));
        assert_eq!(form.secret_access_key, FieldEdit::Keep);
        assert_eq!(form.allow_insecure_http, FieldEdit::Keep);
        assert!(matches!(form.encryption, EncryptionEdit::Keep));
        assert_eq!(form.compression, FieldEdit::Keep);

        let form = form_with(&seed, |v, _| v.access_key_id = "  ".into())
            .unwrap()
            .unwrap();
        assert_eq!(form.access_key_id, FieldEdit::Remove);
    }

    #[test]
    fn seed_rest_token_from_rest_token_key() {
        let seed = seed_of("repositories:\n  - url: https://r/x\n    rest_token: tok\n");
        assert_eq!(seed.page.connection, 2);
        assert_eq!(seed.secrets.access_token, "tok");
        let form = form_with(&seed, |_, s| s.access_token = "new".into())
            .unwrap()
            .unwrap();
        assert_eq!(form.access_token, FieldEdit::Set("new".into()));
    }

    #[test]
    fn region_is_display_only() {
        let seed = seed_of("repositories:\n  - url: s3://h/b\n");
        assert_eq!(seed.page.region, "us-east-1 (default)");

        let seed = seed_of("repositories:\n  - url: s3://h/b\n    region: null\n");
        assert_eq!(seed.page.region, "us-east-1 (default)");

        let seed = seed_of("repositories:\n  - url: s3://h/b\n    region: ${AWS_REGION}\n");
        assert_eq!(seed.page.region, "${AWS_REGION}");

        let seed = seed_of("repositories:\n  - url: s3://h/b\n    region: 5\n");
        assert_eq!(seed.page.region, "");
        assert_eq!(seed.page.connection_readonly, "");

        let seed = seed_of("repositories:\n  - url: /a\n");
        assert_eq!(seed.page.region, "");
    }

    #[test]
    fn aliased_region_is_hidden_instead_of_showing_the_default() {
        let cfg = parse(
            "repositories:\n  - url: s3://h/a\n    region: &region eu-west-1\n  - url: s3://h/b\n    region: *region\n",
        );
        assert_eq!(repo_seed(&cfg, 0).unwrap().page.region, "eu-west-1");
        assert_eq!(repo_seed(&cfg, 1).unwrap().page.region, "");
    }

    #[test]
    fn insecure_checkbox_only_for_http() {
        let seed = seed_of("repositories:\n  - url: https://r/x\n");
        assert!(!seed.page.insecure_scheme);
        let form = form_with(&seed, |v, s| {
            v.allow_insecure_http = true;
            s.access_token = "t".into();
        })
        .unwrap()
        .unwrap();
        assert_eq!(form.allow_insecure_http, FieldEdit::Keep);

        let seed =
            seed_of("repositories:\n  - url: s3+http://h:9000/b\n    allow_insecure_http: true\n");
        assert!(seed.page.insecure_scheme);
        assert!(seed.values.allow_insecure_http);
        let form = form_with(&seed, |v, _| v.allow_insecure_http = false)
            .unwrap()
            .unwrap();
        assert_eq!(form.allow_insecure_http, FieldEdit::Remove);

        let seed = seed_of("repositories:\n  - url: http://r/x\n    allow_insecure_http: yes\n");
        assert_eq!(
            seed.page.connection_readonly,
            sentence(&ReadOnlyReason::Unrepresentable {
                field: "allow_insecure_http"
            })
        );
    }

    #[test]
    fn sftp_and_unknown_urls_are_read_only() {
        for url in ["sftp://u@h/p", "'${REPO}'"] {
            let seed = seed_of(&format!(
                "repositories:\n  - url: {url}\n    region: r\n    access_token: t\n"
            ));
            assert_eq!(seed.page.connection, 3, "{url}");
            assert_ne!(seed.page.connection_readonly, "", "{url}");
            let form = form_with(&seed, |v, s| {
                s.access_token = "y".into();
                v.comp_inherit = false;
            })
            .unwrap()
            .unwrap();
            assert_eq!(form.region, FieldEdit::Keep);
            assert_eq!(form.access_token, FieldEdit::Keep);
        }
    }

    #[test]
    fn encryption_override_and_inherit_forms() {
        let top = "encryption:\n  mode: aes256gcm\n  passphrase: global\n";
        let seed = seed_of(&format!("{top}repositories:\n  - url: /a\n"));
        assert!(seed.values.enc_inherit);
        assert_eq!(seed.values.enc_source, 1);
        assert_eq!(seed.secrets.passphrase, "");
        assert_eq!(seed.page.enc_inherited, "Stored in the configuration file");
        let form = form_with(&seed, |v, s| {
            v.enc_inherit = false;
            s.passphrase = "pw".into();
        })
        .unwrap()
        .unwrap();
        assert!(matches!(
            form.encryption,
            EncryptionEdit::Override(PassphraseSource::Stored(ref p)) if p == "pw"
        ));
        let err = form_with(&seed, |v, _| v.enc_inherit = false).unwrap_err();
        assert!(err.starts_with("Enter the passphrase"), "{err}");

        let stored = format!(
            "{top}repositories:\n  - url: /a\n    encryption:\n      mode: aes256gcm\n      passphrase: pw\n"
        );
        let seed = seed_of(&stored);
        assert!(!seed.values.enc_inherit && seed.page.enc_inheritable);
        assert_eq!(seed.secrets.passphrase, "pw");
        let form = form_with(&seed, |v, _| v.enc_inherit = true)
            .unwrap()
            .unwrap();
        assert!(matches!(form.encryption, EncryptionEdit::Inherit));
        let err = form_with(&seed, |_, s| s.passphrase = "a${B}".into()).unwrap_err();
        assert!(err.contains("placeholder"), "{err}");
        let form = form_with(&seed, |v, _| v.enc_source = 0).unwrap().unwrap();
        assert!(matches!(
            form.encryption,
            EncryptionEdit::Override(PassphraseSource::Prompt)
        ));
        let form = form_with(&seed, |v, s| {
            v.enc_source = 2;
            s.passcommand = " pass show x ".into();
        })
        .unwrap()
        .unwrap();
        assert!(matches!(
            form.encryption,
            EncryptionEdit::Override(PassphraseSource::Command(ref c)) if c == "pass show x"
        ));

        let other = format!(
            "{top}repositories:\n  - url: /a\n    encryption:\n      mode: chacha20poly1305\n      passphrase: pw\n"
        );
        let seed = seed_of(&other);
        assert!(!seed.page.enc_inheritable);
        assert_eq!(
            form_with(&seed, |v, _| v.enc_inherit = true).unwrap_err(),
            NOT_INHERITABLE
        );

        let placeholder = "repositories:\n  - url: /a\n    encryption:\n      passphrase: ${PW}\n";
        let seed = seed_of(placeholder);
        assert_eq!(seed.secrets.passphrase, "${PW}");
        assert!(matches!(form_with(&seed, |_, _| {}), Ok(None)));
    }

    #[test]
    fn compression_level_writing() {
        let inherited = seed_of(
            "compression:\n  algorithm: zstd\n  zstd_level: 7\nrepositories:\n  - url: /a\n",
        );
        assert!(inherited.values.comp_inherit);
        assert_eq!(inherited.page.comp_inherited, "zstd level 7");
        assert_eq!(
            (inherited.values.comp_algorithm, inherited.values.comp_level),
            (3, 7)
        );
        let set = |seed: &RepoSeed, algorithm: i32, level: i32| {
            form_with(seed, |v, _| {
                v.comp_inherit = false;
                v.comp_algorithm = algorithm;
                v.comp_level = level;
            })
            .unwrap()
            .unwrap()
            .compression
        };
        let form = |algorithm, zstd_level| {
            FieldEdit::Set(CompressionForm {
                algorithm,
                zstd_level,
            })
        };
        // Unchecking alone keeps the inherited values, written out.
        assert_eq!(
            set(&inherited, 3, 7),
            form(CompressionAlgorithm::Zstd, Some(7))
        );

        let plain = seed_of("repositories:\n  - url: /a\n");
        assert_eq!(plain.page.comp_inherited, "auto, zstd level 3");
        assert_eq!(set(&plain, 3, 3), form(CompressionAlgorithm::Zstd, None));
        assert_eq!(set(&plain, 0, 5), form(CompressionAlgorithm::Auto, Some(5)));
        assert_eq!(set(&plain, 2, 9), form(CompressionAlgorithm::Lz4, None));
        assert_eq!(set(&plain, 1, 3), form(CompressionAlgorithm::None, None));

        let had = seed_of(
            "repositories:\n  - url: /a\n    compression:\n      algorithm: lz4\n      zstd_level: 3\n",
        );
        assert!(had.page.comp_had_level && !had.values.comp_inherit);
        assert_eq!(set(&had, 3, 3), form(CompressionAlgorithm::Zstd, Some(3)));
        assert_eq!(set(&had, 1, 3), form(CompressionAlgorithm::None, Some(3)));
        let removed = form_with(&had, |v, _| v.comp_inherit = true)
            .unwrap()
            .unwrap();
        assert_eq!(removed.compression, FieldEdit::Remove);
        assert!(form_with(&had, |v, _| v.comp_level = 99).is_err());
    }

    fn forms(names: &[&str], text: &str) -> FormsData {
        FormsData {
            revision: 1,
            repo_names: names.iter().map(|n| n.to_string()).collect(),
            config: Ok(parse(text)),
        }
    }

    #[test]
    fn raw_index_by_name() {
        let text = "repositories:\n  - url: /a\n    label: a\n  - url: /b\n";
        let f = forms(&["a", "/b"], text);
        assert_eq!(raw_index(&f, Some("a")), Ok(0));
        assert_eq!(raw_index(&f, Some("/b")), Ok(1));
        assert_eq!(raw_index(&f, Some("c")), Err(NOT_FOUND.into()));
        assert_eq!(raw_index(&f, None), Err(NO_SELECTION.into()));
        let short = forms(&["a"], text);
        assert_eq!(raw_index(&short, Some("a")), Err(DISAGREE.into()));
        let swapped = forms(&["/b", "a"], text);
        assert_eq!(raw_index(&swapped, Some("a")), Err(DISAGREE.into()));
        assert_eq!(raw_index(&swapped, Some("/b")), Err(DISAGREE.into()));
        // A placeholder or a leading ~ cannot be compared with the resolved name.
        let text = "repositories:\n  - url: ~/r\n  - url: /x\n    label: ${L}\n";
        let f = forms(&["/home/u/r", "lab"], text);
        assert_eq!(raw_index(&f, Some("/home/u/r")), Ok(0));
        assert_eq!(raw_index(&f, Some("lab")), Ok(1));
    }

    #[test]
    fn secrets_debug_is_redacted() {
        let secrets = RepoSecrets {
            secret_access_key: "sak-value".into(),
            access_token: "tok-value".into(),
            passphrase: "pw-value".into(),
            passcommand: String::new(),
        };
        let debug = format!("{secrets:?}");
        for value in ["sak-value", "tok-value", "pw-value"] {
            assert!(!debug.contains(value), "{debug}");
        }
        assert!(debug.contains("<empty>"), "{debug}");
    }
}
