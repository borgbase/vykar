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
    /// Top-level `encryption`. Only the passphrase source can be changed.
    pub encryption: Section<EncryptionView>,
    /// Top-level `compression`.
    pub compression: Section<CompressionView>,
    pub repositories: ListSection<RepositoryView>,
    pub sources: ListSection<SourceItem>,
    /// Whether `ConvertPlainSources` can rewrite the plain entries: the
    /// `sources` list path is editable, every plain item is editable and no
    /// item is `Other` (an alias could be a plain path). Says nothing about
    /// whether a plain entry exists.
    pub plain_group: Editability,
    /// Whether the source defaults can be edited together.
    pub source_defaults_editability: Editability,
    pub source_defaults: SourceDefaultsView,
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
    /// Regenerated only when every rule is editable.
    pub retention: Section<RetentionView>,
    /// Regenerated only when every schedule field is editable.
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
    /// True even when the value is an alias and cannot be read as a raw scalar.
    pub region_present: bool,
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
            .field("region_present", &self.region_present)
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
    pub retention: Section<RetentionView>,
    pub source: SourceView,
    /// Rich: whether `UpdateSource` can change this entry. Plain: whether
    /// `ConvertPlainSources` can rewrite it. Other: never.
    pub editability: Editability,
    /// Whether `RemoveSource` can remove this item.
    pub removability: Editability,
}

/// The key a rich source entry keeps its folders under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathsKey {
    Path,
    Paths,
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SourceView {
    Plain {
        path: RawScalar,
    },
    Rich {
        label: Option<RawScalar>,
        /// The value of `path`, or the scalar items of `paths`; empty when
        /// neither is set (a dump-only source).
        paths: Vec<RawScalar>,
        /// Which key holds them; `None` when neither is set.
        paths_key: Option<PathsKey>,
        exclude: Vec<RawScalar>,
        /// `None`: absent, the top-level list applies.
        exclude_if_present: Option<Vec<RawScalar>>,
        /// `None`: absent, the top-level value applies.
        one_file_system: Option<RawScalar>,
        git_ignore: Option<RawScalar>,
        /// `xattrs.enabled`; `None` when `xattrs` is absent.
        xattrs: Option<RawScalar>,
        /// Repository labels; empty means every repository.
        repos: Vec<RawScalar>,
        has_retention: bool,
        has_hooks: bool,
        has_command_dumps: bool,
    },
    /// Neither a scalar nor a mapping (an alias, a nested list).
    Other,
}

/// The typed values of a rich entry that the form shows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceValues {
    pub label: Option<String>,
    pub paths: Vec<String>,
    pub exclude: Vec<String>,
    pub exclude_if_present: Option<Vec<String>>,
    pub one_file_system: Option<bool>,
    pub git_ignore: Option<bool>,
    pub xattrs: Option<bool>,
    pub repos: Vec<String>,
}

impl SourceItem {
    /// The values of a rich, editable entry; `None` for Plain, Other or a
    /// read-only entry.
    pub fn values(&self) -> Option<SourceValues> {
        let SourceView::Rich {
            label,
            paths,
            exclude,
            exclude_if_present,
            one_file_system,
            git_ignore,
            xattrs,
            repos,
            ..
        } = &self.source
        else {
            return None;
        };
        if !self.editability.is_editable() {
            return None;
        }
        let text = |r: &RawScalar| r.as_text().map(str::to_string);
        let texts = |v: &[RawScalar]| v.iter().map(text).collect::<Option<Vec<_>>>();
        let flag = |r: &Option<RawScalar>| match r {
            None => Some(None),
            Some(r) => r.as_bool().map(Some),
        };
        Some(SourceValues {
            label: match label {
                None => None,
                Some(r) => Some(text(r)?),
            },
            paths: texts(paths)?,
            exclude: texts(exclude)?,
            exclude_if_present: match exclude_if_present {
                None => None,
                Some(v) => Some(texts(v)?),
            },
            one_file_system: flag(one_file_system)?,
            git_ignore: flag(git_ignore)?,
            xattrs: flag(xattrs)?,
            repos: texts(repos)?,
        })
    }
}

/// Unexpanded source defaults. Global patterns also apply to sources with their own exclusions.
#[derive(Debug, Clone, Default)]
pub struct SourceDefaultsView {
    pub exclude_patterns: Option<Vec<RawScalar>>,
    pub exclude_if_present: Option<Vec<RawScalar>>,
    pub one_file_system: Option<RawScalar>,
    pub git_ignore: Option<RawScalar>,
    /// `xattrs.enabled`.
    pub xattrs: Option<RawScalar>,
}

/// Keys of a source entry the form writes; their values are replaced whole,
/// so flow style is fine.
const SOURCE_OWNED_KEYS: &[&str] = &[
    "label",
    "path",
    "paths",
    "exclude",
    "exclude_if_present",
    "one_file_system",
    "git_ignore",
    "xattrs",
    "repos",
];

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

/// The scalar items of the list under `key`; `None` when it is absent or
/// not a list.
fn raw_list(map: &Node, key: &str) -> Option<Vec<RawScalar>> {
    let (_, v) = map.entry(key)?;
    matches!(v.kind, Kind::Seq { .. })
        .then(|| v.items().iter().filter_map(RawScalar::from_node).collect())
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
        if key == "retention" && is_map && v.entries().is_empty() {
            // An empty mapping can only be expressed in flow style.
            v.check_replaceable()?;
        } else {
            v.check_subtree()?;
        }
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
    let region = map.and_then(|m| m.entry("region")).map(|(_, value)| value);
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
            region_present: region.is_some(),
            region: region.and_then(RawScalar::from_node),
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
        retention: section(
            tree,
            map,
            &entry,
            "retention",
            RetentionView::read,
            Some((RETENTION_KEYS, &|v| v.check().map(|_| ()))),
        ),
        schedule: section(
            tree,
            map,
            &entry,
            "schedule",
            ScheduleView::read,
            Some((SCHEDULE_KEYS, &|v| v.check().map(|_| ()))),
        ),
        editability: Editability::from_result(entry),
        removability: removability(tree, path, node),
        encryption_inheritable,
    }
}

/// The scalar value of `key`, when present, read by `read`.
fn scalar_check(map: &Node, key: &'static str, read: impl Fn(&RawScalar) -> bool) -> Check {
    let Some((_, v)) = map.entry(key) else {
        return Ok(());
    };
    let raw = RawScalar::from_node(v).ok_or(ReadOnlyReason::Unrepresentable { field: key })?;
    field(key, Some(&raw), |r| read(r).then_some(())).map(drop)
}

/// The list under `key`, when present, is a sequence of text scalars.
fn list_check(map: &Node, key: &'static str) -> Check {
    let Some((_, v)) = map.entry(key) else {
        return Ok(());
    };
    let bad = ReadOnlyReason::Unrepresentable { field: key };
    if !matches!(v.kind, Kind::Seq { .. }) {
        return Err(bad);
    }
    for item in v.items() {
        let raw = RawScalar::from_node(item).ok_or(bad.clone())?;
        field(key, Some(&raw), |r| r.as_text().map(drop))?;
    }
    Ok(())
}

/// Whether `UpdateSource` can change the rich entry `node`.
fn rich_check(tree: &Tree<'_>, path: &Check, node: &Node) -> Check {
    path.clone()?;
    match &node.kind {
        Kind::Map { .. } => {}
        Kind::Alias => return Err(ReadOnlyReason::AnchorOrAlias),
        _ => return Err(ReadOnlyReason::NotAMapping),
    }
    node.check_container()?;
    let entries = node.entries();
    if let Some((first, _)) = entries.first() {
        tree.key_layout(first)?;
    }
    for (k, v) in entries {
        if k.scalar_text()
            .is_some_and(|t| SOURCE_OWNED_KEYS.contains(&t))
        {
            tree.key_layout(k)?;
            v.check_replaceable()?;
        }
    }

    let text = |r: &RawScalar| r.as_text().is_some();
    scalar_check(node, "label", text)?;
    if node.entry("path").is_some() && node.entry("paths").is_some() {
        return Err(ReadOnlyReason::Unrepresentable { field: "paths" });
    }
    scalar_check(node, "path", text)?;
    for key in ["paths", "exclude", "exclude_if_present", "repos"] {
        list_check(node, key)?;
    }
    check_source_options(node)
}

fn check_source_options(node: &Node) -> Check {
    scalar_check(node, "one_file_system", |r| r.as_bool().is_some())?;
    scalar_check(node, "git_ignore", |r| r.as_bool().is_some())?;
    if let Some((_, v)) = node.entry("xattrs") {
        let bad = ReadOnlyReason::Unrepresentable { field: "xattrs" };
        match (&v.kind, v.entries()) {
            (Kind::Map { .. }, [(k, _)]) if k.scalar_text() == Some("enabled") => {
                scalar_check(v, "enabled", |r| r.as_bool().is_some()).map_err(|e| match e {
                    ReadOnlyReason::Placeholder { .. } => {
                        ReadOnlyReason::Placeholder { field: "xattrs" }
                    }
                    _ => bad,
                })?;
            }
            _ => return Err(bad),
        }
    }
    Ok(())
}

fn rich_source(node: &Node) -> SourceView {
    let (paths, paths_key) = if let Some((_, v)) = node.entry("path") {
        (
            RawScalar::from_node(v).into_iter().collect(),
            Some(PathsKey::Path),
        )
    } else if node.entry("paths").is_some() {
        (
            raw_list(node, "paths").unwrap_or_default(),
            Some(PathsKey::Paths),
        )
    } else {
        (Vec::new(), None)
    };
    SourceView::Rich {
        label: raw_field(node, "label"),
        paths,
        paths_key,
        exclude: raw_list(node, "exclude").unwrap_or_default(),
        exclude_if_present: raw_list(node, "exclude_if_present"),
        one_file_system: raw_field(node, "one_file_system"),
        git_ignore: raw_field(node, "git_ignore"),
        xattrs: node
            .entry("xattrs")
            .and_then(|(_, v)| raw_field(v, "enabled")),
        repos: raw_list(node, "repos").unwrap_or_default(),
        has_retention: non_null(node.entry("retention")),
        has_hooks: non_null(node.entry("hooks")),
        has_command_dumps: non_null(node.entry("command_dumps")),
    }
}

/// Whether `ConvertPlainSources` can rewrite the plain item `node`.
fn plain_check(tree: &Tree<'_>, path: &Check, node: &Node, raw: &RawScalar) -> Check {
    path.clone()?;
    // Before the layout: an anchor sits between the dash and the scalar.
    node.check_container()?;
    tree.item_layout(node)?;
    raw.as_text()
        .map(drop)
        .ok_or(ReadOnlyReason::Unrepresentable { field: "sources" })
}

fn source_item(tree: &Tree<'_>, path: &Check, node: &Node) -> SourceItem {
    let (source, editability) = match &node.kind {
        Kind::Scalar { .. } => match RawScalar::from_node(node) {
            Some(raw) => {
                let check = plain_check(tree, path, node, &raw);
                (SourceView::Plain { path: raw }, check)
            }
            None => (SourceView::Other, Err(ReadOnlyReason::NotAMapping)),
        },
        Kind::Map { .. } => (rich_source(node), rich_check(tree, path, node)),
        Kind::Alias => (SourceView::Other, Err(ReadOnlyReason::AnchorOrAlias)),
        Kind::Seq { .. } => (SourceView::Other, Err(ReadOnlyReason::NotAMapping)),
    };
    SourceItem {
        retention: section(
            tree,
            Some(node),
            &editability,
            "retention",
            RetentionView::read,
            Some((RETENTION_KEYS, &|v| v.check().map(|_| ()))),
        ),
        source,
        editability: Editability::from_result(editability),
        removability: removability(tree, path, node),
    }
}

/// Whether `ConvertPlainSources` can rewrite the plain items: the list path,
/// then the first plain item that is read-only or any `Other` item.
fn plain_group(path: &Check, items: &[SourceItem]) -> Editability {
    Editability::from_result(path.clone().and_then(|()| {
        for item in items {
            if let (SourceView::Plain { .. } | SourceView::Other, Editability::ReadOnly(reason)) =
                (&item.source, &item.editability)
            {
                return Err(reason.clone());
            }
        }
        Ok(())
    }))
}

fn defaults_check(tree: &Tree<'_>, root: Option<&Node>, document: &Check) -> Check {
    document.clone()?;
    let Some(node) = root else { return Ok(()) };
    for key in super::SOURCE_DEFAULT_KEYS {
        if let Some((k, v)) = node.entry(key) {
            tree.key_layout(k)?;
            v.check_replaceable()?;
        }
    }
    list_check(node, "exclude_patterns")?;
    list_check(node, "exclude_if_present")?;
    check_source_options(node)
}

fn source_defaults(root: Option<&Node>) -> SourceDefaultsView {
    let Some(root) = root else {
        return SourceDefaultsView::default();
    };
    SourceDefaultsView {
        exclude_patterns: raw_list(root, "exclude_patterns"),
        exclude_if_present: raw_list(root, "exclude_if_present"),
        one_file_system: raw_field(root, "one_file_system"),
        git_ignore: raw_field(root, "git_ignore"),
        xattrs: root
            .entry("xattrs")
            .and_then(|(_, v)| raw_field(v, "enabled")),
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

        let source_items: Vec<SourceItem> = sources
            .iter()
            .map(|node| source_item(&tree, &sources_path, node))
            .collect();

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
                Some((COMPRESSION_KEYS, &|v| v.check().map(drop))),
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
            plain_group: plain_group(&sources_path, &source_items),
            source_defaults_editability: Editability::from_result(defaults_check(
                &tree, root, &document,
            )),
            source_defaults: source_defaults(root),
            sources: ListSection {
                editability: Editability::from_result(sources_append),
                items: source_items,
            },
        })
    }
}
