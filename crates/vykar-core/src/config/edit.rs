//! Editing the config file text from typed forms.
//!
//! [`EditableConfig::parse`] reads the sections the GUI forms show, raw and
//! unexpanded, and says for each whether it can be edited. [`apply`] splices
//! one [`ConfigEdit`] into the text: only the targeted block changes, and
//! comments, ordering and formatting elsewhere stay byte-identical. Before
//! returning, `apply` checks the new text against an independent model of the
//! edit and refuses with [`EditError::Internal`] when they disagree.
//!
//! `apply` does not validate the configuration as a whole. The caller still
//! checks, with `load_and_resolve` or its own rules: duplicate labels,
//! `sources[].repos` references after a removed repository, duplicate source
//! labels after added sources, every/cron exclusivity, the zstd level range,
//! `keep_within` syntax, per-repository schedule rules, and a typed
//! passphrase containing a placeholder (see
//! [`contains_placeholder`](crate::config::contains_placeholder)).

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
    CompressionForm, ConfigEdit, EncryptionEdit, FieldEdit, NewRepository, PassphraseSource,
    RepositoryForm, RetentionForm, ScheduleForm,
};
pub use view::{
    CompressionView, ConnectionView, EditableConfig, EncryptionView, ListSection,
    PassphraseSourceKind, RawScalar, RepositoryView, RetentionView, ScheduleView, Section,
    SourceItem, SourceView, TokenKey,
};

use emit::Value;
use plain::{
    EncryptionState, PlainNode, encryption_inherits_cleanly, encryption_state, model_apply,
    parse_plain, top_level_mode,
};
use splice::{append_items, remove_item, remove_key, rename_key, set_key};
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

fn check_target(view: &EditableConfig, edit: &ConfigEdit) -> Result<(), EditError> {
    match edit {
        ConfigEdit::SetRetention(_) => require("retention", &view.retention.editability),
        ConfigEdit::SetSchedule(_) => require("schedule", &view.schedule.editability),
        ConfigEdit::UpdateRepository { index, form } => {
            let entry = item(&view.repositories, "repositories", *index)?;
            require("repository", &entry.editability)?;
            if form.compression != FieldEdit::Keep {
                require("compression", &entry.compression.editability)?;
            }
            if !matches!(form.encryption, EncryptionEdit::Keep) {
                require("encryption", &entry.encryption.editability)?;
            }
            Ok(())
        }
        ConfigEdit::AddRepository(_) => require("repositories", &view.repositories.editability),
        ConfigEdit::AddSources(_) => require("sources", &view.sources.editability),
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
    }
}

fn validate(edit: &ConfigEdit) -> Result<(), EditError> {
    match edit {
        ConfigEdit::AddRepository(n) if n.url.trim().is_empty() => Err(EditError::InvalidValue {
            field: "url",
            problem: "must not be empty",
        }),
        ConfigEdit::AddSources(paths) if paths.iter().any(String::is_empty) => {
            Err(EditError::InvalidValue {
                field: "sources",
                problem: "a path must not be empty",
            })
        }
        _ => Ok(()),
    }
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

fn new_repository_value<'a>(n: &'a NewRepository, mode: Option<&'a str>) -> Value<'a> {
    let mut entries = vec![("url", Value::Str(&n.url))];
    for (key, value) in [
        ("label", &n.label),
        ("region", &n.region),
        ("access_key_id", &n.access_key_id),
        ("secret_access_key", &n.secret_access_key),
        ("access_token", &n.access_token),
    ] {
        if let Some(v) = value {
            entries.push((key, Value::Str(v)));
        }
    }
    if n.allow_insecure_http {
        entries.push(("allow_insecure_http", Value::Bool(true)));
    }
    if let Some(p) = &n.passphrase {
        entries.push(("encryption", new_encryption(mode, Some(("passphrase", p)))));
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

    field_edit(out, &entry_path, "compression", &form.compression, |c| {
        let mut entries = vec![("algorithm", Value::Str(c.algorithm.as_str()))];
        if let Some(level) = c.zstd_level {
            entries.push(("zstd_level", Value::Int(i64::from(level))));
        }
        Value::Map(entries)
    })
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

fn splice_edit(text: &str, edit: &ConfigEdit, old: &PlainNode) -> Result<String, EditError> {
    match edit {
        ConfigEdit::SetRetention(Some(f)) if !f.is_empty() => {
            set_key(text, ROOT, "retention", &retention_value(f))
        }
        ConfigEdit::SetRetention(_) => remove_key(text, ROOT, "retention"),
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
        ConfigEdit::AddSources(paths) => {
            if paths.is_empty() {
                return Ok(text.to_string());
            }
            let items: Vec<Value<'_>> = paths.iter().map(|p| Value::Str(p)).collect();
            append_items(text, ROOT, "sources", &items)
        }
        ConfigEdit::RemoveSource { index } => remove_item(text, ROOT, "sources", *index),
    }
}
