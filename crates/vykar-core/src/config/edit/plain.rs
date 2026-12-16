//! The data model of a config text: the parse gate and the post-condition
//! oracle. It is written separately from the splicer and never calls it.

use std::fmt;

use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};

use super::error::EditError;
use super::forms::{
    ConfigEdit, EncryptionEdit, FieldEdit, NewRepository, PassphraseSource, RepositoryForm,
    RetentionForm, ScheduleForm, SourceForm,
};

/// A YAML node as the config loader reads it (`config::yaml` options), with
/// mapping keys in source order.
#[derive(Clone, PartialEq)]
#[cfg_attr(test, derive(Debug))]
pub(super) enum PlainNode {
    Null,
    Bool(bool),
    /// Every integer visit; a `u128` above `i128::MAX` is kept as `Str` of its digits.
    Int(i128),
    /// `f64::to_bits`, so NaN compares equal to itself.
    Float(u64),
    Str(String),
    Bytes(Vec<u8>),
    Seq(Vec<PlainNode>),
    Map(Vec<(PlainNode, PlainNode)>),
}

type Entries = Vec<(PlainNode, PlainNode)>;

impl PlainNode {
    pub fn str(s: &str) -> Self {
        PlainNode::Str(s.to_string())
    }

    pub fn get(&self, key: &str) -> Option<&PlainNode> {
        match self {
            PlainNode::Map(entries) => entries
                .iter()
                .find(|(k, _)| matches!(k, PlainNode::Str(s) if s == key))
                .map(|(_, v)| v),
            _ => None,
        }
    }

    fn has(&self, key: &str) -> bool {
        self.get(key).is_some()
    }
}

impl<'de> Deserialize<'de> for PlainNode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PlainVisitor;

        impl<'de> Visitor<'de> for PlainVisitor {
            type Value = PlainNode;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any YAML node")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<PlainNode, E> {
                Ok(PlainNode::str(v))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<PlainNode, E> {
                Ok(PlainNode::Str(v))
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<PlainNode, E> {
                Ok(PlainNode::Bool(v))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<PlainNode, E> {
                Ok(PlainNode::Int(i128::from(v)))
            }
            fn visit_i128<E: de::Error>(self, v: i128) -> Result<PlainNode, E> {
                Ok(PlainNode::Int(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<PlainNode, E> {
                Ok(PlainNode::Int(i128::from(v)))
            }
            fn visit_u128<E: de::Error>(self, v: u128) -> Result<PlainNode, E> {
                Ok(
                    i128::try_from(v)
                        .map_or_else(|_| PlainNode::Str(v.to_string()), PlainNode::Int),
                )
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<PlainNode, E> {
                Ok(PlainNode::Float(v.to_bits()))
            }
            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<PlainNode, E> {
                Ok(PlainNode::Bytes(v.to_vec()))
            }
            fn visit_unit<E: de::Error>(self) -> Result<PlainNode, E> {
                Ok(PlainNode::Null)
            }
            fn visit_none<E: de::Error>(self) -> Result<PlainNode, E> {
                Ok(PlainNode::Null)
            }
            fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<PlainNode, D::Error> {
                PlainNode::deserialize(d)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<PlainNode, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element::<PlainNode>()? {
                    items.push(item);
                }
                Ok(PlainNode::Seq(items))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<PlainNode, A::Error> {
                let mut entries: Entries = Vec::new();
                while let Some(key) = map.next_key::<PlainNode>()? {
                    if entries.iter().any(|(k, _)| *k == key) {
                        return Err(de::Error::custom("duplicate mapping key"));
                    }
                    let value = map.next_value::<PlainNode>()?;
                    entries.push((key, value));
                }
                Ok(PlainNode::Map(entries))
            }
        }

        deserializer.deserialize_any(PlainVisitor)
    }
}

/// Parse `text` the way the config loader does. This is the gate: multiple
/// documents, duplicate keys, tab indentation and syntax errors are `Parse`.
pub(super) fn parse_plain(text: &str) -> Result<PlainNode, EditError> {
    crate::config::yaml::from_str::<PlainNode>(text).map_err(|e| EditError::Parse(e.to_string()))
}

/// The top-level `encryption.mode` text, when it is a string.
pub(super) fn top_level_mode(root: &PlainNode) -> Option<String> {
    match root.get("encryption")?.get("mode")? {
        PlainNode::Str(s) => Some(s.clone()),
        _ => None,
    }
}

/// What a repository entry's `encryption` value holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EncryptionState {
    /// Absent or null: the entry inherits the top-level section.
    Absent,
    /// A mapping with no key other than `passphrase` and `passcommand`.
    OnlySecrets,
    /// A mapping with another key (`mode`).
    HasOther,
}

pub(super) fn encryption_state(entry: &PlainNode) -> EncryptionState {
    match entry.get("encryption") {
        None | Some(PlainNode::Null) => EncryptionState::Absent,
        Some(PlainNode::Map(entries)) => {
            if entries.iter().all(
                |(k, _)| matches!(k, PlainNode::Str(s) if s == "passphrase" || s == "passcommand"),
            ) {
                EncryptionState::OnlySecrets
            } else {
                EncryptionState::HasOther
            }
        }
        Some(_) => EncryptionState::HasOther,
    }
}

/// Whether `EncryptionEdit::Inherit` removes the entry's whole `encryption`
/// key: it is absent or null, or a mapping holding only `passphrase`,
/// `passcommand` and a `mode` equal to the top-level mode text (`auto` when
/// the top level sets none). A block holding only secrets has the mode
/// `auto`; removing it makes the entry take the top-level mode too.
pub(super) fn encryption_inherits_cleanly(entry: &PlainNode, top_mode: Option<&str>) -> bool {
    match entry.get("encryption") {
        None | Some(PlainNode::Null) => true,
        Some(PlainNode::Map(entries)) => entries.iter().all(|(k, v)| match k {
            PlainNode::Str(s) if s == "passphrase" || s == "passcommand" => true,
            PlainNode::Str(s) if s == "mode" => {
                matches!(v, PlainNode::Str(m) if m == top_mode.unwrap_or("auto"))
            }
            _ => false,
        }),
        Some(_) => false,
    }
}

// ---------------------------------------------------------------------------
// The oracle
// ---------------------------------------------------------------------------

const INTERNAL: EditError = EditError::Internal("the configuration has an unexpected shape");

/// A null value becomes an empty mapping; a mapping is returned as it is.
fn ensure_map(node: &mut PlainNode) -> Result<&mut Entries, EditError> {
    if *node == PlainNode::Null {
        *node = PlainNode::Map(Vec::new());
    }
    match node {
        PlainNode::Map(entries) => Ok(entries),
        _ => Err(INTERNAL),
    }
}

fn find_mut<'a>(entries: &'a mut Entries, key: &str) -> Option<&'a mut PlainNode> {
    entries
        .iter_mut()
        .find(|(k, _)| matches!(k, PlainNode::Str(s) if s == key))
        .map(|(_, v)| v)
}

/// Replace the value in place, or append the key at the end of the mapping.
fn set(node: &mut PlainNode, key: &str, value: PlainNode) -> Result<(), EditError> {
    let entries = ensure_map(node)?;
    match find_mut(entries, key) {
        Some(slot) => *slot = value,
        None => insert_new(entries, key, value),
    }
    Ok(())
}

/// As `splice::set_key` places it: a new key goes before the first list,
/// which only the root holds; a new list goes last.
fn insert_new(entries: &mut Entries, key: &str, value: PlainNode) {
    let is_list = |name: &str| matches!(name, "repositories" | "sources");
    let at = if is_list(key) {
        None
    } else {
        entries
            .iter()
            .position(|(k, _)| matches!(k, PlainNode::Str(name) if is_list(name)))
    };
    entries.insert(at.unwrap_or(entries.len()), (PlainNode::str(key), value));
}

/// Remove the key; a mapping left empty reads back as null.
fn remove(node: &mut PlainNode, key: &str) {
    if let PlainNode::Map(entries) = node {
        entries.retain(|(k, _)| !matches!(k, PlainNode::Str(s) if s == key));
        if entries.is_empty() {
            *node = PlainNode::Null;
        }
    }
}

fn field<T>(
    node: &mut PlainNode,
    key: &str,
    edit: &FieldEdit<T>,
    to_node: impl Fn(&T) -> PlainNode,
) -> Result<(), EditError> {
    match edit {
        FieldEdit::Keep => Ok(()),
        FieldEdit::Set(v) => set(node, key, to_node(v)),
        FieldEdit::Remove => {
            remove(node, key);
            Ok(())
        }
    }
}

fn uint(n: u64) -> PlainNode {
    PlainNode::Int(i128::from(n))
}

fn map_of(entries: Vec<(&str, PlainNode)>) -> PlainNode {
    PlainNode::Map(
        entries
            .into_iter()
            .map(|(k, v)| (PlainNode::str(k), v))
            .collect(),
    )
}

fn retention_node(f: &RetentionForm) -> PlainNode {
    let mut entries = Vec::new();
    if let Some(v) = &f.keep_within {
        entries.push(("keep_within", PlainNode::str(v)));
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
            entries.push((key, uint(n)));
        }
    }
    map_of(entries)
}

fn schedule_node(f: &ScheduleForm) -> PlainNode {
    let mut entries = vec![("enabled", PlainNode::Bool(f.enabled))];
    if let Some(v) = &f.every {
        entries.push(("every", PlainNode::str(v)));
    }
    if let Some(v) = &f.cron {
        entries.push(("cron", PlainNode::str(v)));
    }
    if f.on_startup {
        entries.push(("on_startup", PlainNode::Bool(true)));
    }
    if f.jitter_seconds != 0 {
        entries.push(("jitter_seconds", uint(f.jitter_seconds)));
    }
    map_of(entries)
}

/// `encryption` for an entry that has none: the top-level mode when known,
/// then the secret.
fn new_encryption(mode: Option<&str>, secret: Option<(&str, &str)>) -> PlainNode {
    let mut entries = Vec::new();
    if let Some(m) = mode {
        entries.push(("mode", PlainNode::str(m)));
    }
    if let Some((k, v)) = secret {
        entries.push((k, PlainNode::str(v)));
    }
    map_of(entries)
}

fn new_repository_node(n: &NewRepository, mode: Option<&str>) -> PlainNode {
    let mut entries = vec![("url", PlainNode::str(&n.url))];
    for (key, value) in [
        ("label", &n.label),
        ("region", &n.region),
        ("access_key_id", &n.access_key_id),
        ("secret_access_key", &n.secret_access_key),
        ("access_token", &n.access_token),
        ("sftp_key", &n.sftp_key),
    ] {
        if let Some(v) = value {
            entries.push((key, PlainNode::str(v)));
        }
    }
    if n.allow_insecure_http {
        entries.push(("allow_insecure_http", PlainNode::Bool(true)));
    }
    if let Some(secret) = super::new_secret(n) {
        entries.push(("encryption", new_encryption(mode, Some(secret))));
    }
    map_of(entries)
}

fn list_mut<'a>(root: &'a mut PlainNode, key: &str) -> Result<&'a mut PlainNode, EditError> {
    let entries = ensure_map(root)?;
    if find_mut(entries, key).is_none() {
        insert_new(entries, key, PlainNode::Null);
    }
    find_mut(entries, key).ok_or(INTERNAL)
}

fn append(root: &mut PlainNode, key: &str, items: Vec<PlainNode>) -> Result<(), EditError> {
    let list = list_mut(root, key)?;
    if *list == PlainNode::Null {
        *list = PlainNode::Seq(Vec::new());
    }
    match list {
        PlainNode::Seq(existing) => {
            existing.extend(items);
            Ok(())
        }
        _ => Err(INTERNAL),
    }
}

fn remove_item(root: &mut PlainNode, key: &'static str, index: usize) -> Result<(), EditError> {
    let PlainNode::Map(entries) = root else {
        return Err(INTERNAL);
    };
    let list = find_mut(entries, key).ok_or(INTERNAL)?;
    let PlainNode::Seq(items) = list else {
        return Err(INTERNAL);
    };
    if index >= items.len() {
        return Err(EditError::IndexOutOfRange { list: key, index });
    }
    items.remove(index);
    if items.is_empty() {
        *list = PlainNode::Null;
    }
    Ok(())
}

fn update_repository(
    root: &mut PlainNode,
    index: usize,
    form: &RepositoryForm,
    mode: Option<&str>,
) -> Result<(), EditError> {
    let PlainNode::Map(entries) = root else {
        return Err(INTERNAL);
    };
    let Some(PlainNode::Seq(items)) = find_mut(entries, "repositories") else {
        return Err(INTERNAL);
    };
    let entry = items.get_mut(index).ok_or(EditError::IndexOutOfRange {
        list: "repositories",
        index,
    })?;
    if !matches!(entry, PlainNode::Map(_)) {
        return Err(INTERNAL);
    }
    let text = |s: &String| PlainNode::str(s);
    field(entry, "region", &form.region, text)?;
    field(entry, "access_key_id", &form.access_key_id, text)?;
    field(entry, "secret_access_key", &form.secret_access_key, text)?;
    match &form.access_token {
        FieldEdit::Keep => {}
        FieldEdit::Set(token) => {
            if entry.has("rest_token") && !entry.has("access_token") {
                let PlainNode::Map(pairs) = entry else {
                    return Err(INTERNAL);
                };
                let pair = pairs
                    .iter_mut()
                    .find(|(k, _)| matches!(k, PlainNode::Str(s) if s == "rest_token"))
                    .ok_or(INTERNAL)?;
                *pair = (PlainNode::str("access_token"), PlainNode::str(token));
            } else {
                set(entry, "access_token", PlainNode::str(token))?;
            }
        }
        FieldEdit::Remove => {
            remove(entry, "access_token");
            remove(entry, "rest_token");
        }
    }
    field(
        entry,
        "allow_insecure_http",
        &form.allow_insecure_http,
        |b| PlainNode::Bool(*b),
    )?;

    let state = encryption_state(entry);
    match &form.encryption {
        EncryptionEdit::Keep => {}
        EncryptionEdit::Override(source) => {
            let (key, other, secret) = match source {
                PassphraseSource::Stored(p) => ("passphrase", "passcommand", Some(p)),
                PassphraseSource::Command(c) => ("passcommand", "passphrase", Some(c)),
                PassphraseSource::Prompt => ("", "", None),
            };
            match (secret, state) {
                (Some(secret), EncryptionState::Absent) => {
                    set(
                        entry,
                        "encryption",
                        new_encryption(mode, Some((key, secret))),
                    )?;
                }
                (Some(secret), _) => {
                    let e = find_mut(ensure_map(entry)?, "encryption").ok_or(INTERNAL)?;
                    set(e, key, PlainNode::str(secret))?;
                    remove(e, other);
                }
                (None, EncryptionState::Absent | EncryptionState::OnlySecrets) => {
                    let m = mode.unwrap_or("auto");
                    set(entry, "encryption", new_encryption(Some(m), None))?;
                }
                (None, EncryptionState::HasOther) => {
                    let e = find_mut(ensure_map(entry)?, "encryption").ok_or(INTERNAL)?;
                    remove(e, "passphrase");
                    remove(e, "passcommand");
                }
            }
        }
        EncryptionEdit::Inherit => {
            if encryption_inherits_cleanly(entry, mode) {
                remove(entry, "encryption");
            } else {
                let e = find_mut(ensure_map(entry)?, "encryption").ok_or(INTERNAL)?;
                remove(e, "passphrase");
                remove(e, "passcommand");
            }
        }
    }

    field(entry, "schedule", &form.schedule, schedule_node)?;
    field(entry, "retention", &form.retention, retention_node)?;
    field(entry, "compression", &form.compression, compression_node)
}

fn compression_node(c: &super::forms::CompressionForm) -> PlainNode {
    let mut pairs = vec![("algorithm", PlainNode::str(c.algorithm.as_str()))];
    if let Some(level) = c.zstd_level {
        pairs.push(("zstd_level", PlainNode::Int(i128::from(level))));
    }
    map_of(pairs)
}

fn str_seq(items: &[String]) -> PlainNode {
    PlainNode::Seq(items.iter().map(|s| PlainNode::str(s)).collect())
}

/// Replace the pair `from` with `to: value` at the same position.
fn rename(node: &mut PlainNode, from: &str, to: &str, value: PlainNode) -> Result<(), EditError> {
    let PlainNode::Map(pairs) = node else {
        return Err(INTERNAL);
    };
    let pair = pairs
        .iter_mut()
        .find(|(k, _)| matches!(k, PlainNode::Str(s) if s == from))
        .ok_or(INTERNAL)?;
    *pair = (PlainNode::str(to), value);
    Ok(())
}

fn new_source_node(label: &str, paths: &[String]) -> Vec<(&'static str, PlainNode)> {
    let folders = if let [one] = paths {
        ("path", PlainNode::str(one))
    } else {
        ("paths", str_seq(paths))
    };
    vec![("label", PlainNode::str(label)), folders]
}

fn xattrs_node(enabled: bool) -> PlainNode {
    map_of(vec![("enabled", PlainNode::Bool(enabled))])
}

/// The keys the form writes on a new entry: Set fields only, in field order,
/// without an empty `exclude` or `repos`.
fn source_form_nodes(form: &SourceForm) -> Vec<(&'static str, PlainNode)> {
    let mut pairs = Vec::new();
    for (key, edit, empty_is_absent) in [
        ("exclude", &form.exclude, true),
        ("exclude_if_present", &form.exclude_if_present, false),
    ] {
        if let FieldEdit::Set(v) = edit
            && !(empty_is_absent && v.is_empty())
        {
            pairs.push((key, str_seq(v)));
        }
    }
    for (key, edit) in [
        ("one_file_system", &form.one_file_system),
        ("git_ignore", &form.git_ignore),
    ] {
        if let FieldEdit::Set(b) = edit {
            pairs.push((key, PlainNode::Bool(*b)));
        }
    }
    if let FieldEdit::Set(b) = form.xattrs {
        pairs.push(("xattrs", xattrs_node(b)));
    }
    if let FieldEdit::Set(v) = &form.retention {
        pairs.push(("retention", retention_node(v)));
    }
    if let FieldEdit::Set(v) = &form.repos
        && !v.is_empty()
    {
        pairs.push(("repos", str_seq(v)));
    }
    pairs
}

fn sources_mut(root: &mut PlainNode) -> Result<&mut Vec<PlainNode>, EditError> {
    let PlainNode::Map(entries) = root else {
        return Err(INTERNAL);
    };
    match find_mut(entries, "sources") {
        Some(PlainNode::Seq(items)) => Ok(items),
        _ => Err(INTERNAL),
    }
}

/// `exclude` / `repos`: `Set` of an empty list removes the key.
fn list_or_absent(
    entry: &mut PlainNode,
    key: &str,
    edit: &FieldEdit<Vec<String>>,
) -> Result<(), EditError> {
    match edit {
        FieldEdit::Set(v) if v.is_empty() => {
            remove(entry, key);
            Ok(())
        }
        _ => field(entry, key, edit, |v| str_seq(v)),
    }
}

fn update_source(root: &mut PlainNode, index: usize, form: &SourceForm) -> Result<(), EditError> {
    let entry = sources_mut(root)?
        .get_mut(index)
        .ok_or(EditError::IndexOutOfRange {
            list: "sources",
            index,
        })?;
    if !matches!(entry, PlainNode::Map(_)) {
        return Err(INTERNAL);
    }
    field(entry, "label", &form.label, |s| PlainNode::str(s))?;
    match &form.paths {
        FieldEdit::Keep => {}
        FieldEdit::Remove => return Err(INTERNAL),
        FieldEdit::Set(v) => {
            if entry.has("paths") {
                set(entry, "paths", str_seq(v))?;
            } else if entry.has("path") {
                match v.as_slice() {
                    [one] => set(entry, "path", PlainNode::str(one))?,
                    _ => rename(entry, "path", "paths", str_seq(v))?,
                }
            } else {
                match v.as_slice() {
                    [one] => set(entry, "path", PlainNode::str(one))?,
                    _ => set(entry, "paths", str_seq(v))?,
                }
            }
        }
    }
    list_or_absent(entry, "exclude", &form.exclude)?;
    field(entry, "exclude_if_present", &form.exclude_if_present, |v| {
        str_seq(v)
    })?;
    field(entry, "one_file_system", &form.one_file_system, |b| {
        PlainNode::Bool(*b)
    })?;
    field(entry, "git_ignore", &form.git_ignore, |b| {
        PlainNode::Bool(*b)
    })?;
    field(entry, "xattrs", &form.xattrs, |b| xattrs_node(*b))?;
    field(entry, "retention", &form.retention, retention_node)?;
    list_or_absent(entry, "repos", &form.repos)
}

fn convert_plain_sources(
    root: &mut PlainNode,
    label: &str,
    form: &SourceForm,
) -> Result<(), EditError> {
    let items = sources_mut(root)?;
    let plain: Vec<usize> = (0..items.len())
        .filter(|i| matches!(items.get(*i), Some(PlainNode::Str(_))))
        .collect();
    let texts: Vec<String> = plain
        .iter()
        .filter_map(|i| match items.get(*i) {
            Some(PlainNode::Str(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    let first = *plain.first().ok_or(INTERNAL)?;
    let folders = match &form.paths {
        FieldEdit::Set(v) => v.clone(),
        _ => texts,
    };
    let mut pairs = new_source_node(label, &folders);
    pairs.extend(source_form_nodes(form));
    *items.get_mut(first).ok_or(INTERNAL)? = map_of(pairs);
    for i in plain.iter().skip(1).rev() {
        items.remove(*i);
    }
    Ok(())
}

fn default_source(root: &mut PlainNode, source: &PassphraseSource) -> Result<(), EditError> {
    let secret = match source {
        PassphraseSource::Stored(p) => Some(("passphrase", p.as_str())),
        PassphraseSource::Command(c) => Some(("passcommand", c.as_str())),
        PassphraseSource::Prompt => None,
    };
    if encryption_state(root) == EncryptionState::Absent {
        if let Some(pair) = secret {
            set(root, "encryption", new_encryption(None, Some(pair)))?;
        } else {
            remove(root, "encryption");
        }
        return Ok(());
    }
    let enc = find_mut(ensure_map(root)?, "encryption").ok_or(INTERNAL)?;
    if let Some((key, value)) = secret {
        set(enc, key, PlainNode::str(value))?;
    }
    for key in ["passphrase", "passcommand"] {
        if secret.is_none_or(|(selected, _)| selected != key) {
            remove(enc, key);
        }
    }
    if *enc == PlainNode::Null {
        remove(root, "encryption");
    }
    Ok(())
}

/// The data `apply` must produce: `edit` applied to `old`.
pub(super) fn model_apply(old: &PlainNode, edit: &ConfigEdit) -> Result<PlainNode, EditError> {
    let mut root = old.clone();
    let mode = top_level_mode(old);
    match edit {
        ConfigEdit::SetRetention(Some(f)) if !f.is_empty() => {
            set(&mut root, "retention", retention_node(f))?;
        }
        ConfigEdit::SetRetention(_) => remove(&mut root, "retention"),
        ConfigEdit::UpdateDefaults(f) => {
            list_or_absent(&mut root, "exclude_patterns", &f.exclude_patterns)?;
            list_or_absent(&mut root, "exclude_if_present", &f.exclude_if_present)?;
            field(&mut root, "one_file_system", &f.one_file_system, |b| {
                PlainNode::Bool(*b)
            })?;
            field(&mut root, "git_ignore", &f.git_ignore, |b| {
                PlainNode::Bool(*b)
            })?;
            field(&mut root, "xattrs", &f.xattrs, |b| xattrs_node(*b))?;
            field(&mut root, "compression", &f.compression, compression_node)?;
            if let Some(source) = &f.passphrase_source {
                default_source(&mut root, source)?;
            }
        }
        ConfigEdit::SetSchedule(Some(f)) => set(&mut root, "schedule", schedule_node(f))?,
        ConfigEdit::SetSchedule(None) => remove(&mut root, "schedule"),
        ConfigEdit::UpdateRepository { index, form } => {
            update_repository(&mut root, *index, form, mode.as_deref())?;
        }
        ConfigEdit::AddRepository(n) => append(
            &mut root,
            "repositories",
            vec![new_repository_node(n, mode.as_deref())],
        )?,
        ConfigEdit::RemoveRepository { index } => remove_item(&mut root, "repositories", *index)?,
        ConfigEdit::RemoveSource { index } => remove_item(&mut root, "sources", *index)?,
        ConfigEdit::AddSource(n) => append(
            &mut root,
            "sources",
            vec![map_of(new_source_node(&n.label, &n.paths))],
        )?,
        ConfigEdit::UpdateSource { index, form } => update_source(&mut root, *index, form)?,
        ConfigEdit::ConvertPlainSources { label, form } => {
            convert_plain_sources(&mut root, label, form)?;
        }
    }
    Ok(root)
}
