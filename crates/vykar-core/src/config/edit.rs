//! Editing the config file text from typed forms.
//!
//! [`EditableConfig::parse`] reads the sections the GUI forms show, raw and
//! unexpanded, and says for each whether it can be edited. [`apply`] splices
//! one [`ConfigEdit`] into the text: only the targeted keys change, and
//! comments, ordering and formatting elsewhere stay byte-identical. Before
//! returning, `apply` checks the new text against an independent model of the
//! edit and refuses with [`EditError::Internal`] when they disagree.
//!
//! `apply` does not validate the configuration as a whole. The caller still
//! checks, with `load_and_resolve` or its own rules: duplicate labels,
//! `sources[].repos` references after a removed repository, duplicate source
//! labels after added sources (`AddSource`), every/cron exclusivity, the zstd level range,
//! `keep_within` syntax, per-repository schedule rules, a typed passphrase
//! containing a placeholder (see
//! [`contains_placeholder`](crate::config::contains_placeholder)), `repos` naming a repository that does
//! not exist or has no label, and a label passed to `ConvertPlainSources` or
//! pinned by `UpdateSource` that differs from the resolved label.

mod emit;
mod error;
mod forms;
mod plain;
mod splice;
mod tree;
mod view;

#[cfg(test)]
mod tests;

pub use error::{EditError, Editability, ReadOnlyReason};
pub use forms::{
    CompressionForm, ConfigEdit, DefaultsForm, EncryptionEdit, FieldEdit, NewRepository, NewSource,
    PassphraseSource, RepositoryForm, RetentionForm, ScheduleForm, SourceForm,
};
pub use view::{
    CompressionView, ConnectionView, EditableConfig, EncryptionView, ListSection,
    PassphraseSourceKind, PathsKey, RawScalar, RepositoryView, RetentionView, ScheduleView,
    Section, SourceDefaultsView, SourceItem, SourceValues, SourceView, TokenKey,
};

use emit::Value;
use plain::{
    EncryptionState, PlainNode, encryption_inherits_cleanly, encryption_state, model_apply,
    parse_plain, top_level_mode,
};
use splice::{append_items, remove_item, remove_key, rename_key, replace_item, set_key};
use tree::Seg;

/// The splicing step of [`apply`]; tests substitute a broken one.
type Splicer = fn(&str, &ConfigEdit, &PlainNode) -> Result<String, EditError>;

const MISMATCH: EditError = EditError::Internal(
    "the edit did not produce the expected configuration; the file was not changed",
);

/// Apply `edit` to the config `text` and return the new text.
///
/// Does not read the environment, expand placeholders or touch files.
///
/// # Errors
///
/// `Parse` when the text cannot be parsed, `ReadOnly` when the target is not
/// editable (see [`EditableConfig::parse`]), `InvalidValue` for a value that
/// cannot be written, `IndexOutOfRange` for a missing entry, and `Internal`
/// when the result does not match the edit; the caller must then keep the
/// file unchanged.
pub fn apply(text: &str, edit: &ConfigEdit) -> Result<String, EditError> {
    apply_with(text, edit, splice_edit)
}

fn apply_with(text: &str, edit: &ConfigEdit, splice: Splicer) -> Result<String, EditError> {
    let view = EditableConfig::parse(text)?;
    check_target(&view, edit)?;
    validate(edit)?;
    let old = parse_plain(text)?;
    // The input passed the gate, so a parse error here comes from an
    // intermediate text the splicer produced.
    let out = splice(text, edit, &old).map_err(|e| match e {
        EditError::Parse(_) => MISMATCH,
        e => e,
    })?;
    let expected = model_apply(&old, edit)?;
    // The parser's message could quote a value; drop it.
    let new = parse_plain(&out).map_err(|_| MISMATCH)?;
    if new != expected || EditableConfig::parse(&out).is_err() {
        return Err(MISMATCH);
    }
    Ok(out)
}

fn require(section: &'static str, editability: &Editability) -> Result<(), EditError> {
    match editability {
        Editability::Editable => Ok(()),
        Editability::ReadOnly(reason) => Err(EditError::ReadOnly {
            section,
            reason: reason.clone(),
        }),
    }
}

fn item<'v, T>(
    list: &'v ListSection<T>,
    name: &'static str,
    index: usize,
) -> Result<&'v T, EditError> {
    list.items
        .get(index)
        .ok_or(EditError::IndexOutOfRange { list: name, index })
}

const SOURCE_DEFAULT_KEYS: &[&str] = &[
    "exclude_patterns",
    "exclude_if_present",
    "git_ignore",
    "one_file_system",
    "xattrs",
];

fn check_target(view: &EditableConfig, edit: &ConfigEdit) -> Result<(), EditError> {
    match edit {
        ConfigEdit::UpdateDefaults(f) => {
            if f.passphrase_source.is_some() {
                require("encryption", &view.encryption.editability)?;
            }
            if f.compression != FieldEdit::Keep {
                require("compression", &view.compression.editability)?;
            }
            if f.exclude_patterns != FieldEdit::Keep
                || f.exclude_if_present != FieldEdit::Keep
                || f.one_file_system != FieldEdit::Keep
                || f.git_ignore != FieldEdit::Keep
                || f.xattrs != FieldEdit::Keep
            {
                require("source defaults", &view.source_defaults_editability)?;
            }
            Ok(())
        }
        ConfigEdit::SetRetention(_) => require("retention", &view.retention.editability),
        ConfigEdit::SetSchedule(_) => require("schedule", &view.schedule.editability),
        ConfigEdit::UpdateRepository { index, form } => {
            let entry = item(&view.repositories, "repositories", *index)?;
            require("repository", &entry.editability)?;
            if form.retention != FieldEdit::Keep {
                require("retention", &entry.retention.editability)?;
            }
            if form.schedule != FieldEdit::Keep {
                require("schedule", &entry.schedule.editability)?;
            }
            if form.compression != FieldEdit::Keep {
                require("compression", &entry.compression.editability)?;
            }
            if !matches!(form.encryption, EncryptionEdit::Keep) {
                require("encryption", &entry.encryption.editability)?;
            }
            Ok(())
        }
        ConfigEdit::AddRepository(_) => require("repositories", &view.repositories.editability),
        ConfigEdit::RemoveRepository { index } => {
            let entry = item(&view.repositories, "repositories", *index)?;
            require("repositories", &view.repositories.editability)?;
            require("repository", &entry.removability)
        }
        ConfigEdit::RemoveSource { index } => {
            let source = item(&view.sources, "sources", *index)?;
            require("sources", &view.sources.editability)?;
            require("source", &source.removability)
        }
        ConfigEdit::AddSource(_) => require("sources", &view.sources.editability),
        ConfigEdit::UpdateSource { index, form } => {
            let entry = item(&view.sources, "sources", *index)?;
            let SourceView::Rich { label, .. } = &entry.source else {
                if matches!(entry.source, SourceView::Other) {
                    require("source", &entry.editability)?;
                }
                return Err(EditError::ReadOnly {
                    section: "source",
                    reason: ReadOnlyReason::NotAMapping,
                });
            };
            require("source", &entry.editability)?;
            if form.retention != FieldEdit::Keep {
                require("retention", &entry.retention.editability)?;
            }
            // An unlabelled entry is named after its first folder, and several
            // folders need a label (normalize_sources).
            if matches!(form.paths, FieldEdit::Set(_))
                && label.is_none()
                && !matches!(form.label, FieldEdit::Set(_))
            {
                return Err(EditError::InvalidValue {
                    field: "label",
                    problem: "is required when the folders of an unlabelled source change",
                });
            }
            Ok(())
        }
        ConfigEdit::ConvertPlainSources { .. } => {
            require("sources", &view.plain_group)?;
            if !view
                .sources
                .items
                .iter()
                .any(|i| matches!(i.source, SourceView::Plain { .. }))
            {
                return Err(EditError::InvalidValue {
                    field: "sources",
                    problem: "there are no plain entries to convert",
                });
            }
            Ok(())
        }
    }
}

fn validate(edit: &ConfigEdit) -> Result<(), EditError> {
    match edit {
        ConfigEdit::UpdateDefaults(f) => {
            match &f.passphrase_source {
                Some(PassphraseSource::Stored(p)) if p.is_empty() => {
                    return Err(invalid("passphrase", "must not be empty"));
                }
                Some(PassphraseSource::Command(c)) if c.trim().is_empty() => {
                    return Err(invalid("passcommand", "must not be empty"));
                }
                _ => {}
            }
            for (key, edit) in [
                ("exclude_patterns", &f.exclude_patterns),
                ("exclude_if_present", &f.exclude_if_present),
            ] {
                if let FieldEdit::Set(items) = edit
                    && items.iter().any(|s| s.trim().is_empty())
                {
                    return Err(invalid(key, "an entry must not be empty"));
                }
            }
            Ok(())
        }
        ConfigEdit::AddRepository(n) if n.url.trim().is_empty() => Err(EditError::InvalidValue {
            field: "url",
            problem: "must not be empty",
        }),
        ConfigEdit::AddRepository(n) if n.passphrase.is_some() && n.passcommand.is_some() => Err(
            invalid("passcommand", "must not be set together with passphrase"),
        ),
        ConfigEdit::AddSource(n) => {
            if n.label.trim().is_empty() {
                return Err(invalid("label", "must not be empty"));
            }
            if n.paths.is_empty() {
                return Err(invalid("paths", "must not be empty"));
            }
            if n.paths.iter().any(|p| p.trim().is_empty()) {
                return Err(invalid("paths", "a path must not be empty"));
            }
            Ok(())
        }
        ConfigEdit::UpdateSource { form, .. } => validate_source_form(form),
        ConfigEdit::ConvertPlainSources { label, form } => {
            if label.trim().is_empty() {
                return Err(invalid("label", "must not be empty"));
            }
            if form.label != FieldEdit::Keep {
                return Err(invalid("label", "is set by the conversion"));
            }
            validate_source_form(form)
        }
        _ => Ok(()),
    }
}

fn invalid(field: &'static str, problem: &'static str) -> EditError {
    EditError::InvalidValue { field, problem }
}

fn validate_source_form(form: &SourceForm) -> Result<(), EditError> {
    match &form.label {
        FieldEdit::Remove => return Err(invalid("label", "must not be empty")),
        FieldEdit::Set(s) if s.trim().is_empty() => {
            return Err(invalid("label", "must not be empty"));
        }
        _ => {}
    }
    match &form.paths {
        FieldEdit::Remove => return Err(invalid("paths", "must not be empty")),
        FieldEdit::Set(v) if v.is_empty() => return Err(invalid("paths", "must not be empty")),
        _ => {}
    }
    for (name, edit) in [
        ("paths", &form.paths),
        ("exclude", &form.exclude),
        ("exclude_if_present", &form.exclude_if_present),
        ("repos", &form.repos),
    ] {
        if let FieldEdit::Set(v) = edit
            && v.iter().any(|s| s.trim().is_empty())
        {
            return Err(invalid(name, "an entry must not be empty"));
        }
    }
    Ok(())
}

const ROOT: &[Seg] = &[];

fn retention_value(f: &RetentionForm) -> Value<'_> {
    let mut entries = Vec::new();
    if let Some(v) = &f.keep_within {
        entries.push(("keep_within", Value::Str(v)));
    }
    for (key, value) in [
        ("keep_last", f.keep_last),
        ("keep_hourly", f.keep_hourly),
        ("keep_daily", f.keep_daily),
        ("keep_weekly", f.keep_weekly),
        ("keep_monthly", f.keep_monthly),
        ("keep_yearly", f.keep_yearly),
    ] {
        if let Some(n) = value {
            entries.push((key, Value::UInt(n)));
        }
    }
    Value::Map(entries)
}

fn schedule_value(f: &ScheduleForm) -> Value<'_> {
    let mut entries = vec![("enabled", Value::Bool(f.enabled))];
    if let Some(v) = &f.every {
        entries.push(("every", Value::Str(v)));
    }
    if let Some(v) = &f.cron {
        entries.push(("cron", Value::Str(v)));
    }
    if f.on_startup {
        entries.push(("on_startup", Value::Bool(true)));
    }
    if f.jitter_seconds != 0 {
        entries.push(("jitter_seconds", Value::UInt(f.jitter_seconds)));
    }
    Value::Map(entries)
}

/// `encryption` for an entry that has none: the top-level mode when known
/// (a per-entry block replaces the top-level one wholesale), then the secret.
fn new_encryption<'a>(mode: Option<&'a str>, secret: Option<(&'static str, &'a str)>) -> Value<'a> {
    let mut entries = Vec::new();
    if let Some(m) = mode {
        entries.push(("mode", Value::Str(m)));
    }
    if let Some((k, v)) = secret {
        entries.push((k, Value::Str(v)));
    }
    Value::Map(entries)
}

/// The new entry's `encryption` secret, as key and value.
pub(super) fn new_secret(n: &NewRepository) -> Option<(&'static str, &str)> {
    match (&n.passphrase, &n.passcommand) {
        (Some(p), _) => Some(("passphrase", p)),
        (None, Some(c)) => Some(("passcommand", c)),
        (None, None) => None,
    }
}

fn new_repository_value<'a>(n: &'a NewRepository, mode: Option<&'a str>) -> Value<'a> {
    let mut entries = vec![("url", Value::Str(&n.url))];
    for (key, value) in [
        ("label", &n.label),
        ("region", &n.region),
        ("access_key_id", &n.access_key_id),
        ("secret_access_key", &n.secret_access_key),
        ("access_token", &n.access_token),
        ("sftp_key", &n.sftp_key),
    ] {
        if let Some(v) = value {
            entries.push((key, Value::Str(v)));
        }
    }
    if n.allow_insecure_http {
        entries.push(("allow_insecure_http", Value::Bool(true)));
    }
    if let Some(secret) = new_secret(n) {
        entries.push(("encryption", new_encryption(mode, Some(secret))));
    }
    Value::Map(entries)
}

fn field_edit<'a, T>(
    text: String,
    path: &[Seg],
    key: &'static str,
    edit: &'a FieldEdit<T>,
    to_value: impl Fn(&'a T) -> Value<'a>,
) -> Result<String, EditError> {
    match edit {
        FieldEdit::Keep => Ok(text),
        FieldEdit::Set(v) => set_key(&text, path, key, &to_value(v)),
        FieldEdit::Remove => remove_key(&text, path, key),
    }
}

fn text_field(
    text: String,
    path: &[Seg],
    key: &'static str,
    edit: &FieldEdit<String>,
) -> Result<String, EditError> {
    field_edit(text, path, key, edit, |s| Value::Str(s))
}

fn update_repository(
    text: &str,
    index: usize,
    form: &RepositoryForm,
    old: &PlainNode,
) -> Result<String, EditError> {
    let entry_path = [Seg::Key("repositories"), Seg::Index(index)];
    let enc_path = [
        Seg::Key("repositories"),
        Seg::Index(index),
        Seg::Key("encryption"),
    ];
    let old_entry = match old.get("repositories") {
        Some(PlainNode::Seq(items)) => items.get(index),
        _ => None,
    }
    .ok_or(EditError::IndexOutOfRange {
        list: "repositories",
        index,
    })?;
    let mode = top_level_mode(old);

    let mut out = text.to_string();
    out = text_field(out, &entry_path, "region", &form.region)?;
    out = text_field(out, &entry_path, "access_key_id", &form.access_key_id)?;
    out = text_field(
        out,
        &entry_path,
        "secret_access_key",
        &form.secret_access_key,
    )?;
    out = match &form.access_token {
        FieldEdit::Keep => out,
        FieldEdit::Set(token) => {
            if old_entry.get("rest_token").is_some() && old_entry.get("access_token").is_none() {
                rename_key(
                    &out,
                    &entry_path,
                    "rest_token",
                    "access_token",
                    &Value::Str(token),
                )?
            } else {
                set_key(&out, &entry_path, "access_token", &Value::Str(token))?
            }
        }
        FieldEdit::Remove => {
            let out = remove_key(&out, &entry_path, "access_token")?;
            remove_key(&out, &entry_path, "rest_token")?
        }
    };
    out = field_edit(
        out,
        &entry_path,
        "allow_insecure_http",
        &form.allow_insecure_http,
        |b| Value::Bool(*b),
    )?;

    let state = encryption_state(old_entry);
    let remove_secrets = |out: String| -> Result<String, EditError> {
        let out = remove_key(&out, &enc_path, "passphrase")?;
        remove_key(&out, &enc_path, "passcommand")
    };
    out = match &form.encryption {
        EncryptionEdit::Keep => out,
        EncryptionEdit::Override(PassphraseSource::Stored(secret)) => set_secret(
            out,
            &entry_path,
            &enc_path,
            state,
            mode.as_deref(),
            ("passphrase", secret),
            "passcommand",
        )?,
        EncryptionEdit::Override(PassphraseSource::Command(secret)) => set_secret(
            out,
            &entry_path,
            &enc_path,
            state,
            mode.as_deref(),
            ("passcommand", secret),
            "passphrase",
        )?,
        EncryptionEdit::Override(PassphraseSource::Prompt) => match state {
            EncryptionState::Absent | EncryptionState::OnlySecrets => set_key(
                &out,
                &entry_path,
                "encryption",
                &new_encryption(Some(mode.as_deref().unwrap_or("auto")), None),
            )?,
            EncryptionState::HasOther => remove_secrets(out)?,
        },
        EncryptionEdit::Inherit => {
            if encryption_inherits_cleanly(old_entry, mode.as_deref()) {
                remove_key(&out, &entry_path, "encryption")?
            } else {
                remove_secrets(out)?
            }
        }
    };

    out = field_edit(out, &entry_path, "schedule", &form.schedule, schedule_value)?;
    out = field_edit(
        out,
        &entry_path,
        "retention",
        &form.retention,
        retention_value,
    )?;
    field_edit(
        out,
        &entry_path,
        "compression",
        &form.compression,
        compression_value,
    )
}

fn compression_value(c: &CompressionForm) -> Value<'_> {
    let mut entries = vec![("algorithm", Value::Str(c.algorithm.as_str()))];
    if let Some(level) = c.zstd_level {
        entries.push(("zstd_level", Value::Int(i64::from(level))));
    }
    Value::Map(entries)
}

fn str_seq(items: &[String]) -> Value<'_> {
    Value::Seq(items.iter().map(|s| Value::Str(s)).collect())
}

/// `label`, then `path` for one folder or `paths` for several.
fn new_source_entries<'a>(label: &'a str, paths: &'a [String]) -> Vec<(&'static str, Value<'a>)> {
    let folders = match paths {
        [one] => ("path", Value::Str(one)),
        _ => ("paths", str_seq(paths)),
    };
    vec![("label", Value::Str(label)), folders]
}

/// The keys the form sets on a new entry, in field order. Keep and Remove
/// are absent, so is an empty `exclude` / `repos`. Never label or paths.
fn source_form_entries(form: &SourceForm) -> Vec<(&'static str, Value<'_>)> {
    let mut entries = Vec::new();
    if let FieldEdit::Set(v) = &form.exclude
        && !v.is_empty()
    {
        entries.push(("exclude", str_seq(v)));
    }
    if let FieldEdit::Set(v) = &form.exclude_if_present {
        entries.push(("exclude_if_present", str_seq(v)));
    }
    if let FieldEdit::Set(b) = form.one_file_system {
        entries.push(("one_file_system", Value::Bool(b)));
    }
    if let FieldEdit::Set(b) = form.git_ignore {
        entries.push(("git_ignore", Value::Bool(b)));
    }
    if let FieldEdit::Set(b) = form.xattrs {
        entries.push(("xattrs", xattrs_value(b)));
    }
    if let FieldEdit::Set(v) = &form.retention {
        entries.push(("retention", retention_value(v)));
    }
    if let FieldEdit::Set(v) = &form.repos
        && !v.is_empty()
    {
        entries.push(("repos", str_seq(v)));
    }
    entries
}

fn xattrs_value<'a>(enabled: bool) -> Value<'a> {
    Value::Map(vec![("enabled", Value::Bool(enabled))])
}

/// `exclude` and `repos`: an empty list is written as no key.
fn list_field(
    text: String,
    path: &[Seg],
    key: &'static str,
    edit: &FieldEdit<Vec<String>>,
) -> Result<String, EditError> {
    match edit {
        FieldEdit::Keep => Ok(text),
        FieldEdit::Set(v) if !v.is_empty() => set_key(&text, path, key, &str_seq(v)),
        FieldEdit::Set(_) | FieldEdit::Remove => remove_key(&text, path, key),
    }
}

fn update_source(
    text: &str,
    index: usize,
    form: &SourceForm,
    old: &PlainNode,
) -> Result<String, EditError> {
    let entry_path = [Seg::Key("sources"), Seg::Index(index)];
    let old_entry = match old.get("sources") {
        Some(PlainNode::Seq(items)) => items.get(index),
        _ => None,
    }
    .ok_or(EditError::IndexOutOfRange {
        list: "sources",
        index,
    })?;

    let mut out = text_field(text.to_string(), &entry_path, "label", &form.label)?;
    out = match &form.paths {
        FieldEdit::Keep => out,
        FieldEdit::Remove => return Err(EditError::Internal("the folders cannot be removed")),
        FieldEdit::Set(v) => {
            let has = |key| old_entry.get(key).is_some();
            match (has("paths"), has("path"), v.as_slice()) {
                (true, _, _) | (false, false, [_, _, ..]) => {
                    set_key(&out, &entry_path, "paths", &str_seq(v))?
                }
                (false, _, [one]) => set_key(&out, &entry_path, "path", &Value::Str(one))?,
                (false, true, _) => rename_key(&out, &entry_path, "path", "paths", &str_seq(v))?,
                (false, false, []) => return Err(EditError::Internal("no folders to write")),
            }
        }
    };
    out = list_field(out, &entry_path, "exclude", &form.exclude)?;
    out = field_edit(
        out,
        &entry_path,
        "exclude_if_present",
        &form.exclude_if_present,
        |v| str_seq(v),
    )?;
    out = field_edit(
        out,
        &entry_path,
        "one_file_system",
        &form.one_file_system,
        |b| Value::Bool(*b),
    )?;
    out = field_edit(out, &entry_path, "git_ignore", &form.git_ignore, |b| {
        Value::Bool(*b)
    })?;
    out = field_edit(out, &entry_path, "xattrs", &form.xattrs, |b| {
        xattrs_value(*b)
    })?;
    out = field_edit(
        out,
        &entry_path,
        "retention",
        &form.retention,
        retention_value,
    )?;
    list_field(out, &entry_path, "repos", &form.repos)
}

fn convert_plain_sources(
    text: &str,
    label: &str,
    form: &SourceForm,
    old: &PlainNode,
) -> Result<String, EditError> {
    let Some(PlainNode::Seq(items)) = old.get("sources") else {
        return Err(EditError::Internal("sources is not a list"));
    };
    // check_target refused `Other` items, so the strings are the plain items.
    let plain: Vec<(usize, String)> = items
        .iter()
        .enumerate()
        .filter_map(|(i, item)| match item {
            PlainNode::Str(s) => Some((i, s.clone())),
            _ => None,
        })
        .collect();
    let ((first, _), rest) = plain
        .split_first()
        .ok_or(EditError::Internal("there is no plain source"))?;
    let texts: Vec<String> = plain.iter().map(|(_, s)| s.clone()).collect();
    let folders = match &form.paths {
        FieldEdit::Set(v) => v.as_slice(),
        _ => texts.as_slice(),
    };
    let mut entries = new_source_entries(label, folders);
    entries.extend(source_form_entries(form));
    let value = Value::Map(entries);

    let mut out = text.to_string();
    for (i, _) in rest.iter().rev() {
        out = remove_item(&out, ROOT, "sources", *i)?;
    }
    replace_item(&out, ROOT, "sources", *first, &value)
}

/// Store a passphrase or passcommand in an entry and drop the other one.
fn set_secret(
    out: String,
    entry_path: &[Seg],
    enc_path: &[Seg],
    state: EncryptionState,
    mode: Option<&str>,
    (key, secret): (&'static str, &str),
    other: &'static str,
) -> Result<String, EditError> {
    if state == EncryptionState::Absent {
        return set_key(
            &out,
            entry_path,
            "encryption",
            &new_encryption(mode, Some((key, secret))),
        );
    }
    let out = set_key(&out, enc_path, key, &Value::Str(secret))?;
    remove_key(&out, enc_path, other)
}

fn set_default_source(
    out: String,
    old: &PlainNode,
    source: &PassphraseSource,
) -> Result<String, EditError> {
    let path = &[Seg::Key("encryption")];
    let state = encryption_state(old);
    match source {
        PassphraseSource::Stored(p) => set_secret(
            out,
            ROOT,
            path,
            state,
            None,
            ("passphrase", p),
            "passcommand",
        ),
        PassphraseSource::Command(c) => set_secret(
            out,
            ROOT,
            path,
            state,
            None,
            ("passcommand", c),
            "passphrase",
        ),
        PassphraseSource::Prompt if state == EncryptionState::HasOther => {
            let out = remove_key(&out, path, "passphrase")?;
            remove_key(&out, path, "passcommand")
        }
        PassphraseSource::Prompt => remove_key(&out, ROOT, "encryption"),
    }
}

fn splice_edit(text: &str, edit: &ConfigEdit, old: &PlainNode) -> Result<String, EditError> {
    match edit {
        ConfigEdit::SetRetention(Some(f)) if !f.is_empty() => {
            set_key(text, ROOT, "retention", &retention_value(f))
        }
        ConfigEdit::SetRetention(_) => remove_key(text, ROOT, "retention"),
        ConfigEdit::UpdateDefaults(f) => {
            let out = list_field(
                text.to_owned(),
                ROOT,
                "exclude_patterns",
                &f.exclude_patterns,
            )?;
            let out = list_field(out, ROOT, "exclude_if_present", &f.exclude_if_present)?;
            let out = field_edit(out, ROOT, "one_file_system", &f.one_file_system, |b| {
                Value::Bool(*b)
            })?;
            let out = field_edit(out, ROOT, "git_ignore", &f.git_ignore, |b| Value::Bool(*b))?;
            let out = field_edit(out, ROOT, "xattrs", &f.xattrs, |b| xattrs_value(*b))?;
            let out = field_edit(out, ROOT, "compression", &f.compression, compression_value)?;
            match &f.passphrase_source {
                Some(source) => set_default_source(out, old, source),
                None => Ok(out),
            }
        }
        ConfigEdit::SetSchedule(Some(f)) => set_key(text, ROOT, "schedule", &schedule_value(f)),
        ConfigEdit::SetSchedule(None) => remove_key(text, ROOT, "schedule"),
        ConfigEdit::UpdateRepository { index, form } => update_repository(text, *index, form, old),
        ConfigEdit::AddRepository(n) => {
            let mode = top_level_mode(old);
            append_items(
                text,
                ROOT,
                "repositories",
                &[new_repository_value(n, mode.as_deref())],
            )
        }
        ConfigEdit::RemoveRepository { index } => remove_item(text, ROOT, "repositories", *index),
        ConfigEdit::RemoveSource { index } => remove_item(text, ROOT, "sources", *index),
        ConfigEdit::AddSource(n) => append_items(
            text,
            ROOT,
            "sources",
            &[Value::Map(new_source_entries(&n.label, &n.paths))],
        ),
        ConfigEdit::UpdateSource { index, form } => update_source(text, *index, form, old),
        ConfigEdit::ConvertPlainSources { label, form } => {
            convert_plain_sources(text, label, form, old)
        }
    }
}
