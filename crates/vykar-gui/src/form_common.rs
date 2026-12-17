//! Building blocks shared by the settings forms and the setup flows: read-only
//! sentences, display names, the source toggles, the passphrase source and
//! backend choices, secret checks, compression values, field edits and list
//! editing.

use slint::{Model, ModelRc, SharedString, VecModel};
use vykar_core::compress::{DEFAULT_ZSTD_LEVEL, zstd_level_range};
use vykar_core::config::edit::{
    CompressionForm, Editability, FieldEdit, PassphraseSourceKind, RawScalar, ReadOnlyReason,
    RepositoryView, SourceView,
};
use vykar_core::config::{CompressionAlgorithm, contains_placeholder, expand_tilde};
use vykar_core::storage::{ParsedUrl, parse_repo_url};

// ── Read-only sentences ──

/// A form has no ConfigForms to seed from, or it failed to parse.
pub(crate) const UNAVAILABLE: &str = "The configuration is not available.";
/// Save found the form seeded for another selection or forms revision.
pub(crate) const SELECTION_CHANGED: &str =
    "The selection changed; check the values and save again.";

pub(crate) fn read_only_sentence(reason: &str) -> String {
    format!("This section cannot be edited here because {reason}.")
}

pub(crate) fn sentence(reason: &ReadOnlyReason) -> String {
    read_only_sentence(&reason.to_string())
}

/// The read-only sentence, "" when editable.
pub(crate) fn readonly_of(e: &Editability) -> String {
    match e {
        Editability::ReadOnly(r) => sentence(r),
        Editability::Editable => String::new(),
    }
}

// ── Display names ──

/// The name the repository at raw `index` navigates by: its resolved name
/// from `FormsData.repo_names` when that list has one name per entry, else
/// its display name.
pub(crate) fn repo_target(
    names: &[String],
    count: usize,
    r: &RepositoryView,
    index: usize,
) -> String {
    names
        .get(index)
        .filter(|_| names.len() == count)
        .cloned()
        .unwrap_or_else(|| repo_display_name(r, index))
}

/// A repository entry as named on the form pages: its label text, else its
/// URL text, else "repository N" (1-based raw index).
pub(crate) fn repo_display_name(r: &RepositoryView, index: usize) -> String {
    r.label
        .as_ref()
        .and_then(RawScalar::as_text)
        .or_else(|| r.url.as_ref().and_then(RawScalar::as_text))
        .map_or_else(|| format!("repository {}", index + 1), str::to_string)
}

/// A rich or unreadable `sources` item as named on the form pages and the
/// sidebar: its resolved label (`source_page::rich_label`), else its label
/// text, else "source N" (1-based raw index).
pub(crate) fn source_display_name(source: &SourceView, index: usize) -> String {
    crate::source_page::rich_label(source)
        .or_else(|| match source {
            SourceView::Rich { label: Some(l), .. } => l.as_text().map(str::to_string),
            _ => None,
        })
        .unwrap_or_else(|| format!("source {}", index + 1))
}

// ── Source toggles ──

pub(crate) struct Toggle {
    /// Config key, as `collect_source_summaries` names it.
    pub key: &'static str,
    pub label: &'static str,
    /// For the compact options summary.
    pub short: &'static str,
    /// Value when neither the source nor the defaults set it.
    pub builtin: bool,
}

/// one_file_system, git_ignore, xattrs (the order of the form fields).
pub(crate) const TOGGLES: [Toggle; 3] = [
    Toggle {
        key: "one_file_system",
        label: "Stay on one file system",
        short: "One file system",
        builtin: false,
    },
    Toggle {
        key: "git_ignore",
        label: "Respect .gitignore files",
        short: ".gitignore",
        builtin: false,
    },
    Toggle {
        key: "xattrs",
        label: "Back up extended attributes",
        short: "Extended attributes",
        builtin: true,
    },
];

pub(crate) fn toggle_label(key: &str) -> Option<&'static str> {
    TOGGLES.iter().find(|t| t.key == key).map(|t| t.label)
}

/// The effective value: own, else global, else `builtin`. Err is the raw
/// text of a value that is not a plain bool.
pub(crate) fn resolve<'a>(
    own: Option<&'a RawScalar>,
    global: Option<&'a RawScalar>,
    builtin: bool,
) -> Result<bool, &'a str> {
    match own.or(global) {
        None => Ok(builtin),
        Some(r) => r.as_bool().ok_or(r.text()),
    }
}

pub(crate) fn on_off(on: bool) -> &'static str {
    if on { "On" } else { "Off" }
}

/// A toggle choice on the source form: 0 inherits, 1 on, 2 off.
pub(crate) fn toggle_index(value: Option<bool>) -> i32 {
    match value {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    }
}

/// Inverse of [`toggle_index`].
pub(crate) fn toggle_value(index: i32) -> Option<bool> {
    match index {
        0 => None,
        1 => Some(true),
        _ => Some(false),
    }
}

// ── Passphrase source ──

/// The passphrase source's ComboBox index.
pub(crate) fn passphrase_index(kind: PassphraseSourceKind) -> i32 {
    match kind {
        PassphraseSourceKind::Prompt => 0,
        PassphraseSourceKind::Stored => 1,
        PassphraseSourceKind::Command => 2,
    }
}

/// Inverse of [`passphrase_index`]; None for any other index.
pub(crate) fn passphrase_kind(index: i32) -> Option<PassphraseSourceKind> {
    match index {
        0 => Some(PassphraseSourceKind::Prompt),
        1 => Some(PassphraseSourceKind::Stored),
        2 => Some(PassphraseSourceKind::Command),
        _ => None,
    }
}

pub(crate) fn passphrase_text(kind: PassphraseSourceKind) -> &'static str {
    match kind {
        PassphraseSourceKind::Prompt => "Ask when needed",
        PassphraseSourceKind::Stored => "Stored in the configuration file",
        PassphraseSourceKind::Command => "From a command",
    }
}

// ── Backend ──

/// A repository backend, in the Add repository ComboBox order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Backend {
    #[default]
    Local,
    S3,
    Rest,
    Sftp,
}

impl Backend {
    pub(crate) fn index(self) -> i32 {
        match self {
            Backend::Local => 0,
            Backend::S3 => 1,
            Backend::Rest => 2,
            Backend::Sftp => 3,
        }
    }

    pub(crate) fn from_index(index: i32) -> Option<Self> {
        match index {
            0 => Some(Backend::Local),
            1 => Some(Backend::S3),
            2 => Some(Backend::Rest),
            3 => Some(Backend::Sftp),
            _ => None,
        }
    }
}

/// Backend of a raw (unexpanded) repository URL.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum UrlKind {
    #[default]
    Local,
    S3 {
        http: bool,
    },
    Rest {
        http: bool,
    },
    Sftp,
    Unknown,
}

impl UrlKind {
    /// None when the URL could not be classified.
    pub(crate) fn backend(self) -> Option<Backend> {
        match self {
            UrlKind::Local => Some(Backend::Local),
            UrlKind::S3 { .. } => Some(Backend::S3),
            UrlKind::Rest { .. } => Some(Backend::Rest),
            UrlKind::Sftp => Some(Backend::Sftp),
            UrlKind::Unknown => None,
        }
    }
}

pub(crate) fn starts_with_ignore_case(s: &str, prefix: &str) -> bool {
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

// ── Secrets ──

pub(crate) fn placeholder_refusal(what: &str) -> String {
    format!(
        "The {what} contains a ${{...}} placeholder, which Vykar would replace from the \
         environment. Set it in the Configuration editor if that is intended."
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

/// A typed passphrase. A placeholder is refused unless the passphrase is the
/// `saved` one.
pub(crate) fn check_passphrase(pass: &str, saved: &str) -> Result<(), String> {
    if pass.is_empty() {
        return Err("Enter the passphrase.".into());
    }
    if pass != saved && contains_placeholder(pass) {
        return Err(placeholder_refusal("passphrase"));
    }
    Ok(())
}

/// A secret in a Debug impl: whether it is set, never its value.
pub(crate) fn presence(s: &str) -> &'static str {
    if s.is_empty() { "<empty>" } else { "<set>" }
}

// ── Compression ──

/// The algorithm ComboBox order.
const ALGORITHMS: [CompressionAlgorithm; 4] = [
    CompressionAlgorithm::Auto,
    CompressionAlgorithm::None,
    CompressionAlgorithm::Lz4,
    CompressionAlgorithm::Zstd,
];

fn algorithm_index(a: CompressionAlgorithm) -> i32 {
    match a {
        CompressionAlgorithm::Auto => 0,
        CompressionAlgorithm::None => 1,
        CompressionAlgorithm::Lz4 => 2,
        CompressionAlgorithm::Zstd => 3,
    }
}

/// (algorithm index, zstd level) for the form; None is auto at the default level.
pub(crate) fn compression_values(form: Option<&CompressionForm>) -> (i32, i32) {
    (
        form.map_or(0, |f| algorithm_index(f.algorithm)),
        form.and_then(|f| f.zstd_level)
            .unwrap_or(DEFAULT_ZSTD_LEVEL),
    )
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

/// The compression block for the form values; `had`: the saved block sets
/// zstd_level.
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

// ── Field edits ──

/// Keep when unchanged, Remove when `new` is None, else Set.
pub(crate) fn diff_edit<T: PartialEq>(old: Option<T>, new: Option<T>) -> FieldEdit<T> {
    match new {
        _ if old == new => FieldEdit::Keep,
        None => FieldEdit::Remove,
        Some(v) => FieldEdit::Set(v),
    }
}

// ── Lists ──

pub(crate) fn string_model(items: Vec<String>) -> ModelRc<SharedString> {
    ModelRc::new(VecModel::from(
        items
            .into_iter()
            .map(SharedString::from)
            .collect::<Vec<_>>(),
    ))
}

pub(crate) fn strings(model: &ModelRc<SharedString>) -> Vec<String> {
    model.iter().map(|s| s.to_string()).collect()
}

/// Append a trimmed pattern; false (nothing changes) when empty or present.
pub(crate) fn add_pattern(list: &mut Vec<String>, text: &str) -> bool {
    let text = text.trim();
    if text.is_empty() || list.iter().any(|p| p == text) {
        return false;
    }
    list.push(text.to_string());
    true
}

/// Remove row `index`; false when it is out of range.
pub(crate) fn remove_at(list: &mut Vec<String>, index: i32) -> bool {
    match usize::try_from(index) {
        Ok(i) if i < list.len() => {
            list.remove(i);
            true
        }
        _ => false,
    }
}

/// `path` with `~` expanded and trailing separators trimmed; a path that is
/// only separators is kept as is.
fn comparable(path: &str) -> String {
    let expanded = expand_tilde(path);
    let trimmed = expanded.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        expanded
    } else {
        trimmed.to_string()
    }
}

/// Ok when `path` can be added to `current`: not empty after trimming and
/// not already in `current` (compared as `comparable`). A folder of another
/// source is allowed: each source keeps its own snapshots and file cache.
pub(crate) fn check_new_folder(current: &[String], path: &str) -> Result<(), String> {
    if path.trim().is_empty() {
        return Err("A folder path is empty.".into());
    }
    let key = comparable(path);
    if current.iter().any(|p| comparable(p) == key) {
        return Err(format!("{path} is already in the list."));
    }
    Ok(())
}
