//! The raw, unexpanded view of the sections the GUI forms show.

use std::fmt;

use serde_saphyr::granit_parser::ScalarStyle;

use super::emit;
use super::error::{EditError, Editability, ReadOnlyReason};
use super::forms::{CompressionForm, RetentionForm, ScheduleForm};
use super::plain::{PlainNode, encryption_inherits_cleanly, parse_plain, top_level_mode};
use super::tree::{Kind, Node, Tree, has_document_end, has_lone_cr, parse_tree};
use crate::config::{CompressionAlgorithm, contains_placeholder};

type Check = Result<(), ReadOnlyReason>;

/// The editable sections of a config text, read without expanding
/// placeholders. Repository and source indices are raw document order, the
/// order `load_and_resolve` uses.
#[derive(Debug, Clone)]
pub struct EditableConfig {
    /// Top-level `retention`.
    pub retention: Section<RetentionView>,
    /// Top-level `schedule`.
    pub schedule: Section<ScheduleView>,
    /// Top-level `encryption`, display only.
    pub encryption: Section<EncryptionView>,
    /// Top-level `compression`, display only.
    pub compression: Section<CompressionView>,
    pub repositories: ListSection<RepositoryView>,
    pub sources: ListSection<SourceItem>,
}

#[derive(Debug, Clone)]
pub struct Section<T> {
    /// The key exists with a non-null value. A null value (`retention:` alone)
    /// means the defaults, or "inherit" for a repository override, so it is
    /// `false`, like an absent key.
    pub present: bool,
    pub editability: Editability,
    /// `T::default()` when not present.
    pub view: T,
}

#[derive(Debug, Clone)]
pub struct ListSection<T> {
    /// Whether items can be added.
    pub editability: Editability,
    pub items: Vec<T>,
}

/// A scalar as written: its text after YAML escape processing, unexpanded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawScalar {
    text: String,
    plain: bool,
    null: bool,
}

impl RawScalar {
    fn from_node(node: &Node) -> Option<Self> {
        match &node.kind {
            Kind::Scalar { value, style, .. } => Some(RawScalar {
                text: value.clone(),
                plain: *style == ScalarStyle::Plain,
                null: node.is_null(),
            }),
            _ => None,
        }
    }

    /// The text after YAML escape processing; placeholders are not expanded.
    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_plain(&self) -> bool {
        self.plain
    }

    pub fn is_null(&self) -> bool {
        self.null
    }

    pub fn has_placeholder(&self) -> bool {
        contains_placeholder(&self.text)
    }

    /// A plain `true` or `false`.
    pub fn as_bool(&self) -> Option<bool> {
        match (self.plain, self.text.as_str()) {
            (true, "true") => Some(true),
            (true, "false") => Some(false),
            _ => None,
        }
    }

    /// A plain run of ASCII digits without a leading zero (`0` itself is fine).
    pub fn as_u64(&self) -> Option<u64> {
        if !self.plain || !is_decimal(&self.text) {
            return None;
        }
        self.text.parse().ok()
    }

    /// A plain integer: an optional `-` and digits without a leading zero.
    pub fn as_i32(&self) -> Option<i32> {
        let digits = self.text.strip_prefix('-').unwrap_or(&self.text);
        if !self.plain || !is_decimal(digits) {
            return None;
        }
        self.text.parse().ok()
    }

    /// The text of a non-null string scalar that the editor can write back.
    pub fn as_text(&self) -> Option<&str> {
        if self.null || emit::scalar("value", &self.text).is_err() {
            return None;
        }
        if self.plain
            && parse_plain(&format!("k: {}\n", self.text)).ok()
                != Some(PlainNode::Map(vec![(
                    PlainNode::str("k"),
                    PlainNode::str(&self.text),
                )]))
        {
            return None;
        }
        Some(&self.text)
    }

    /// `as_text`, or the digits of a plain integer (duration fields read an
    /// integer as days).
    fn as_duration_text(&self) -> Option<String> {
        self.as_u64()
            .map(|_| self.text.clone())
            .or_else(|| self.as_text().map(str::to_string))
    }
}

fn is_decimal(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) && (s == "0" || !s.starts_with('0'))
}

/// A field through `read`; the reason names the field when it cannot be read.
fn field<T>(
    name: &'static str,
    raw: Option<&RawScalar>,
    read: impl FnOnce(&RawScalar) -> Option<T>,
) -> Result<Option<T>, ReadOnlyReason> {
    match raw {
        None => Ok(None),
        Some(r) => read(r).map(Some).ok_or_else(|| {
            if r.has_placeholder() {
                ReadOnlyReason::Placeholder { field: name }
            } else {
                ReadOnlyReason::Unrepresentable { field: name }
            }
        }),
    }
}

#[derive(Debug, Clone, Default)]
pub struct RetentionView {
    pub keep_within: Option<RawScalar>,
    pub keep_last: Option<RawScalar>,
    pub keep_hourly: Option<RawScalar>,
    pub keep_daily: Option<RawScalar>,
    pub keep_weekly: Option<RawScalar>,
    pub keep_monthly: Option<RawScalar>,
    pub keep_yearly: Option<RawScalar>,
}

const RETENTION_KEYS: &[&str] = &[
    "keep_within",
    "keep_last",
    "keep_hourly",
    "keep_daily",
    "keep_weekly",
    "keep_monthly",
    "keep_yearly",
];

impl RetentionView {
    fn read(map: &Node) -> Self {
        RetentionView {
            keep_within: raw_field(map, "keep_within"),
            keep_last: raw_field(map, "keep_last"),
            keep_hourly: raw_field(map, "keep_hourly"),
            keep_daily: raw_field(map, "keep_daily"),
            keep_weekly: raw_field(map, "keep_weekly"),
            keep_monthly: raw_field(map, "keep_monthly"),
            keep_yearly: raw_field(map, "keep_yearly"),
        }
    }

    /// The form, when every field is representable.
    pub fn form(&self) -> Option<RetentionForm> {
        self.check().ok()
    }

    fn check(&self) -> Result<RetentionForm, ReadOnlyReason> {
        let n = |name, raw: &Option<RawScalar>| field(name, raw.as_ref(), RawScalar::as_u64);
        Ok(RetentionForm {
            keep_within: field(
                "keep_within",
                self.keep_within.as_ref(),
                RawScalar::as_duration_text,
            )?,
            keep_last: n("keep_last", &self.keep_last)?,
            keep_hourly: n("keep_hourly", &self.keep_hourly)?,
            keep_daily: n("keep_daily", &self.keep_daily)?,
            keep_weekly: n("keep_weekly", &self.keep_weekly)?,
            keep_monthly: n("keep_monthly", &self.keep_monthly)?,
            keep_yearly: n("keep_yearly", &self.keep_yearly)?,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleView {
    pub enabled: Option<RawScalar>,
    pub every: Option<RawScalar>,
    pub cron: Option<RawScalar>,
    pub on_startup: Option<RawScalar>,
    pub jitter_seconds: Option<RawScalar>,
    /// The deprecated `passphrase_prompt_timeout_seconds` is set; saving the
    /// form drops it.
    pub has_deprecated_prompt_timeout: bool,
}

const SCHEDULE_KEYS: &[&str] = &[
    "enabled",
    "every",
    "cron",
    "on_startup",
    "jitter_seconds",
    "passphrase_prompt_timeout_seconds",
];

impl ScheduleView {
    fn read(map: &Node) -> Self {
        ScheduleView {
            enabled: raw_field(map, "enabled"),
            every: raw_field(map, "every"),
            cron: raw_field(map, "cron"),
            on_startup: raw_field(map, "on_startup"),
            jitter_seconds: raw_field(map, "jitter_seconds"),
            has_deprecated_prompt_timeout: map.entry("passphrase_prompt_timeout_seconds").is_some(),
        }
    }

    /// The form, when every field is representable.
    pub fn form(&self) -> Option<ScheduleForm> {
        self.check().ok()
    }

    fn check(&self) -> Result<ScheduleForm, ReadOnlyReason> {
        Ok(ScheduleForm {
            enabled: field("enabled", self.enabled.as_ref(), RawScalar::as_bool)?.unwrap_or(false),
            every: field("every", self.every.as_ref(), RawScalar::as_duration_text)?,
            cron: field("cron", self.cron.as_ref(), |r| {
                r.as_text().map(str::to_string)
            })?,
            on_startup: field("on_startup", self.on_startup.as_ref(), RawScalar::as_bool)?
                .unwrap_or(false),
            jitter_seconds: field(
                "jitter_seconds",
                self.jitter_seconds.as_ref(),
                RawScalar::as_u64,
            )?
            .unwrap_or(0),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct CompressionView {
    pub algorithm: Option<RawScalar>,
    pub zstd_level: Option<RawScalar>,
}

const COMPRESSION_KEYS: &[&str] = &["algorithm", "zstd_level"];

impl CompressionView {
    fn read(map: &Node) -> Self {
        CompressionView {
            algorithm: raw_field(map, "algorithm"),
            zstd_level: raw_field(map, "zstd_level"),
        }
    }

    /// The form, when every field is representable.
    pub fn form(&self) -> Option<CompressionForm> {
        self.check().ok()
    }

    fn check(&self) -> Result<CompressionForm, ReadOnlyReason> {
        let algorithm = field("algorithm", self.algorithm.as_ref(), |r| {
            match r.as_text()? {
                "auto" => Some(CompressionAlgorithm::Auto),
                "none" => Some(CompressionAlgorithm::None),
                "lz4" => Some(CompressionAlgorithm::Lz4),
                "zstd" => Some(CompressionAlgorithm::Zstd),
                _ => None,
            }
        })?
        .unwrap_or(CompressionAlgorithm::Auto);
        Ok(CompressionForm {
            algorithm,
            zstd_level: field("zstd_level", self.zstd_level.as_ref(), RawScalar::as_i32)?,
        })
    }
}

#[derive(Clone, Default)]
pub struct EncryptionView {
    pub mode: Option<RawScalar>,
    pub passphrase: Option<RawScalar>,
    pub passcommand: Option<RawScalar>,
}

impl EncryptionView {
    fn read(map: &Node) -> Self {
        EncryptionView {
            mode: raw_field(map, "mode"),
            passphrase: raw_field(map, "passphrase"),
            passcommand: raw_field(map, "passcommand"),
        }
    }

    /// Where the passphrase comes from; never the value. A stored passphrase
    /// wins over a command, as at load.
    pub fn source(&self) -> PassphraseSourceKind {
        let set = |r: &Option<RawScalar>| r.as_ref().is_some_and(|r| !r.is_null());
        if set(&self.passphrase) {
            PassphraseSourceKind::Stored
        } else if set(&self.passcommand) {
            PassphraseSourceKind::Command
        } else {
            PassphraseSourceKind::Prompt
        }
    }
}

/// `<set>` or `<unset>` for a secret.
struct Presence<'a>(&'a Option<RawScalar>);

impl fmt::Debug for Presence<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() { "<set>" } else { "<unset>" })
    }
}

impl fmt::Debug for EncryptionView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionView")
            .field("mode", &self.mode)
            .field("passphrase", &Presence(&self.passphrase))
            .field("passcommand", &Presence(&self.passcommand))
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassphraseSourceKind {
    Prompt,
    Stored,
    Command,
}

#[derive(Debug, Clone)]
pub struct RepositoryView {
    pub url: Option<RawScalar>,
    pub label: Option<RawScalar>,
    pub connection: ConnectionView,
    /// Structural editability only (key-level edits).
    pub encryption: Section<EncryptionView>,
    /// Structural and representable (the block is regenerated).
    pub compression: Section<CompressionView>,
    /// Display only.
    pub retention: Section<RetentionView>,
    /// Display only.
    pub schedule: Section<ScheduleView>,
    /// Whether `UpdateRepository` can change this entry.
    pub editability: Editability,
    /// Whether `RemoveRepository` can remove this entry.
    pub removability: Editability,
    /// Whether `EncryptionEdit::Inherit` makes the entry use the top-level
    /// encryption section: it has no block, or its block sets no `mode`
    /// other than the top-level one (`auto` when unset).
    pub encryption_inheritable: bool,
}

#[derive(Clone, Default)]
pub struct ConnectionView {
    pub region: Option<RawScalar>,
    pub access_key_id: Option<RawScalar>,
    pub secret_access_key: Option<RawScalar>,
    /// From `access_token` or `rest_token`.
    pub access_token: Option<RawScalar>,
    /// Which key holds the token.
    pub access_token_key: Option<TokenKey>,
    pub allow_insecure_http: Option<RawScalar>,
}

impl fmt::Debug for ConnectionView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionView")
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &Presence(&self.secret_access_key))
            .field("access_token", &Presence(&self.access_token))
            .field("access_token_key", &self.access_token_key)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKey {
    AccessToken,
    RestToken,
}

#[derive(Debug, Clone)]
pub struct SourceItem {
    pub source: SourceView,
    /// Whether `RemoveSource` can remove this item.
    pub removability: Editability,
}

#[derive(Debug, Clone)]
pub enum SourceView {
    Plain {
        path: RawScalar,
    },
    Rich {
        label: Option<RawScalar>,
        has_retention: bool,
        repos: Vec<String>,
    },
    /// Neither a scalar nor a mapping (the load fails anyway).
    Other,
}

/// Keys of a repository entry the form writes; their values must be plain block YAML.
const REPOSITORY_OWNED_KEYS: &[&str] = &[
    "region",
    "access_key_id",
    "secret_access_key",
    "access_token",
    "rest_token",
    "allow_insecure_http",
    "encryption",
    "compression",
];

fn raw_field(map: &Node, key: &str) -> Option<RawScalar> {
    map.entry(key).and_then(|(_, v)| RawScalar::from_node(v))
}

fn non_null(node: Option<&(Node, Node)>) -> bool {
    node.is_some_and(|(_, v)| !v.is_null())
}

/// The keys of `map` are all in `owned` and their values are scalars.
fn check_owned(map: &Node, owned: &[&'static str]) -> Check {
    for (k, v) in map.entries() {
        let name = k
            .scalar_text()
            .and_then(|t| owned.iter().find(|o| **o == t))
            .ok_or(ReadOnlyReason::UnknownKey)?;
        if RawScalar::from_node(v).is_none() {
            return Err(ReadOnlyReason::Unrepresentable { field: name });
        }
    }
    Ok(())
}

/// How a section is regenerated: its owned keys and the form check.
type Regenerate<'a, T> = (&'static [&'static str], &'a dyn Fn(&T) -> Check);

/// The section under `key` in `parent`. `path` is the structural check of
/// everything from the root to `parent`.
fn section<T: Default>(
    tree: &Tree<'_>,
    parent: Option<&Node>,
    path: &Check,
    key: &str,
    read: impl Fn(&Node) -> T,
    regenerate: Option<Regenerate<'_, T>>,
) -> Section<T> {
    let absent = |editability| Section {
        present: false,
        editability,
        view: T::default(),
    };
    let Some((k, v)) = parent.and_then(|p| p.entry(key)) else {
        return absent(Editability::from_result(path.clone()));
    };
    let path = path.clone().and_then(|()| tree.key_layout(k).map(|_| ()));
    if v.is_null() {
        return absent(Editability::from_result(path));
    }
    let is_map = matches!(v.kind, Kind::Map { .. });
    let view = if is_map { read(v) } else { T::default() };
    let check = path.and_then(|()| {
        v.check_subtree()?;
        if !is_map {
            return Err(ReadOnlyReason::NotAMapping);
        }
        if let Some((owned, form_check)) = regenerate {
            check_owned(v, owned)?;
            form_check(&view)?;
        }
        Ok(())
    });
    Section {
        present: true,
        editability: Editability::from_result(check),
        view,
    }
}

/// The list under `key`: the structural check of the path to its items,
/// whether items can be appended, and its items.
fn list<'n>(
    tree: &Tree<'_>,
    document: &Check,
    root: Option<&'n Node>,
    key: &str,
) -> (Check, Check, &'n [Node]) {
    let Some((k, v)) = root.and_then(|r| r.entry(key)) else {
        return (document.clone(), document.clone(), &[]);
    };
    let path = document.clone().and_then(|()| {
        tree.key_layout(k)?;
        if v.is_null() {
            return Ok(());
        }
        v.check_container()?;
        match v.kind {
            Kind::Seq { .. } => Ok(()),
            _ => Err(ReadOnlyReason::NotAMapping),
        }
    });
    let append = path.clone().and_then(|()| {
        v.items()
            .first()
            .map_or(Ok(()), |first| tree.item_layout(first).map(|_| ()))
    });
    (path, append, v.items())
}

fn removability(tree: &Tree<'_>, path: &Check, item: &Node) -> Editability {
    Editability::from_result(path.clone().and_then(|()| {
        tree.item_layout(item)?;
        if item.has_anchor() {
            return Err(ReadOnlyReason::AnchorOrAlias);
        }
        Ok(())
    }))
}

fn entry_check(tree: &Tree<'_>, path: &Check, entry: &Node) -> Check {
    path.clone()?;
    match &entry.kind {
        Kind::Map { .. } => {}
        Kind::Alias => return Err(ReadOnlyReason::AnchorOrAlias),
        _ => return Err(ReadOnlyReason::NotAMapping),
    }
    entry.check_container()?;
    let entries = entry.entries();
    if let Some((first, _)) = entries.first() {
        tree.key_layout(first)?;
    }
    for (k, v) in entries {
        if k.scalar_text()
            .is_some_and(|t| REPOSITORY_OWNED_KEYS.contains(&t))
        {
            tree.key_layout(k)?;
            v.check_subtree()?;
        }
    }
    Ok(())
}

fn repository(
    tree: &Tree<'_>,
    path: &Check,
    node: &Node,
    encryption_inheritable: bool,
) -> RepositoryView {
    let map = matches!(node.kind, Kind::Map { .. }).then_some(node);
    let field = |key| map.and_then(|m| raw_field(m, key));
    let (access_token, access_token_key) = match (field("access_token"), field("rest_token")) {
        (Some(t), _) => (Some(t), Some(TokenKey::AccessToken)),
        (None, Some(t)) => (Some(t), Some(TokenKey::RestToken)),
        (None, None) => (None, None),
    };
    let conflicting =
        map.is_some_and(|m| m.entry("access_token").is_some() && m.entry("rest_token").is_some());
    let entry = entry_check(tree, path, node).and(if conflicting {
        Err(ReadOnlyReason::ConflictingKeys)
    } else {
        Ok(())
    });
    let compression_check = |v: &CompressionView| v.check().map(|_| ());
    RepositoryView {
        url: field("url"),
        label: field("label"),
        connection: ConnectionView {
            region: field("region"),
            access_key_id: field("access_key_id"),
            secret_access_key: field("secret_access_key"),
            access_token,
            access_token_key,
            allow_insecure_http: field("allow_insecure_http"),
        },
        encryption: section(tree, map, &entry, "encryption", EncryptionView::read, None),
        compression: section(
            tree,
            map,
            &entry,
            "compression",
            CompressionView::read,
            Some((COMPRESSION_KEYS, &compression_check)),
        ),
        retention: section(tree, map, path, "retention", RetentionView::read, None),
        schedule: section(tree, map, path, "schedule", ScheduleView::read, None),
        editability: Editability::from_result(entry),
        removability: removability(tree, path, node),
        encryption_inheritable,
    }
}

fn source_item(tree: &Tree<'_>, path: &Check, node: &Node) -> SourceItem {
    let source = match &node.kind {
        Kind::Scalar { .. } => {
            RawScalar::from_node(node).map_or(SourceView::Other, |path| SourceView::Plain { path })
        }
        Kind::Map { .. } => SourceView::Rich {
            label: raw_field(node, "label"),
            has_retention: non_null(node.entry("retention")),
            repos: node
                .entry("repos")
                .map(|(_, v)| {
                    v.items()
                        .iter()
                        .filter_map(|i| i.scalar_text().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default(),
        },
        Kind::Seq { .. } | Kind::Alias => SourceView::Other,
    };
    SourceItem {
        source,
        removability: removability(tree, path, node),
    }
}

impl EditableConfig {
    /// Read `text` without expanding placeholders.
    ///
    /// # Errors
    ///
    /// `EditError::Parse` when the text is not one YAML document the config
    /// loader accepts the syntax of (multiple documents, duplicate keys, tab
    /// indentation, syntax errors). Everything else that keeps a section from
    /// being edited is reported per section as `Editability::ReadOnly`.
    pub fn parse(text: &str) -> Result<EditableConfig, EditError> {
        let plain = parse_plain(text)?;
        let tree = parse_tree(text)?;

        let mut document: Check = Ok(());
        if text.starts_with('\u{FEFF}') {
            document = Err(ReadOnlyReason::ByteOrderMark);
        } else if has_lone_cr(text) {
            document = Err(ReadOnlyReason::Layout);
        }
        let root = match &tree.root {
            None => {
                if has_document_end(text) {
                    document = document.and(Err(ReadOnlyReason::Layout));
                }
                None
            }
            Some(node) if node.is_null() => {
                // Keys appended after an explicit `~` or a `...` line would
                // not be part of the document.
                if node.start != node.end || has_document_end(text) {
                    document = document.and(Err(ReadOnlyReason::Layout));
                }
                None
            }
            Some(node) => {
                document = document.and_then(|()| node.check_container());
                if matches!(node.kind, Kind::Map { .. }) {
                    Some(node)
                } else {
                    document = document.and(Err(ReadOnlyReason::NotAMapping));
                    None
                }
            }
        };

        let retention_check = |v: &RetentionView| v.check().map(|_| ());
        let schedule_check = |v: &ScheduleView| v.check().map(|_| ());
        let (repos_path, repos_append, repos) = list(&tree, &document, root, "repositories");
        let (sources_path, sources_append, sources) = list(&tree, &document, root, "sources");
        let top_mode = top_level_mode(&plain);
        let plain_repos = match plain.get("repositories") {
            Some(PlainNode::Seq(items)) => items.as_slice(),
            _ => &[],
        };

        Ok(EditableConfig {
            retention: section(
                &tree,
                root,
                &document,
                "retention",
                RetentionView::read,
                Some((RETENTION_KEYS, &retention_check)),
            ),
            schedule: section(
                &tree,
                root,
                &document,
                "schedule",
                ScheduleView::read,
                Some((SCHEDULE_KEYS, &schedule_check)),
            ),
            encryption: section(
                &tree,
                root,
                &document,
                "encryption",
                EncryptionView::read,
                None,
            ),
            compression: section(
                &tree,
                root,
                &document,
                "compression",
                CompressionView::read,
                None,
            ),
            repositories: ListSection {
                editability: Editability::from_result(repos_append),
                items: repos
                    .iter()
                    .enumerate()
                    .map(|(i, node)| {
                        let inheritable = plain_repos
                            .get(i)
                            .is_some_and(|e| encryption_inherits_cleanly(e, top_mode.as_deref()));
                        repository(&tree, &repos_path, node, inheritable)
                    })
                    .collect(),
            },
            sources: ListSection {
                editability: Editability::from_result(sources_append),
                items: sources
                    .iter()
                    .map(|node| source_item(&tree, &sources_path, node))
                    .collect(),
            },
        })
    }
}
