//! The typed edits [`apply`](super::apply) accepts.

use std::fmt;

use crate::config::CompressionAlgorithm;

/// One atomic edit of the configuration text.
#[derive(Debug, Clone)]
pub enum ConfigEdit {
    UpdateDefaults(DefaultsForm),
    /// Replace the top-level `retention` block; `None` or an empty form removes it.
    SetRetention(Option<RetentionForm>),
    /// Replace the top-level `schedule` block; `None` removes it.
    SetSchedule(Option<ScheduleForm>),
    /// Change the keys the form owns in one `repositories` entry.
    UpdateRepository {
        index: usize,
        form: RepositoryForm,
    },
    AddRepository(NewRepository),
    RemoveRepository {
        index: usize,
    },
    /// Append one rich `sources` entry: `label`, then `path` (one folder) or
    /// `paths` (several).
    AddSource(NewSource),
    /// Change the keys the form owns in the rich `sources` entry `index`.
    UpdateSource {
        index: usize,
        form: SourceForm,
    },
    /// Rewrite every plain `sources` entry as one rich entry with the
    /// explicit `label`, placed where the first plain entry was, with `form`
    /// applied. The caller passes the label load_and_resolve gives the plain
    /// group today (see [`plain_group_label`](crate::config::plain_group_label)),
    /// so snapshots keep matching.
    ConvertPlainSources {
        label: String,
        form: SourceForm,
    },
    RemoveSource {
        index: usize,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionForm {
    pub keep_within: Option<String>,
    pub keep_last: Option<u64>,
    pub keep_hourly: Option<u64>,
    pub keep_daily: Option<u64>,
    pub keep_weekly: Option<u64>,
    pub keep_monthly: Option<u64>,
    pub keep_yearly: Option<u64>,
}

impl RetentionForm {
    pub fn is_empty(&self) -> bool {
        self.keep_within.is_none()
            && self.keep_last.is_none()
            && self.keep_hourly.is_none()
            && self.keep_daily.is_none()
            && self.keep_weekly.is_none()
            && self.keep_monthly.is_none()
            && self.keep_yearly.is_none()
    }
}

/// The schedule block. `on_startup` is written only when true and
/// `jitter_seconds` only when non-zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScheduleForm {
    pub enabled: bool,
    pub every: Option<String>,
    pub cron: Option<String>,
    pub on_startup: bool,
    pub jitter_seconds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionForm {
    pub algorithm: CompressionAlgorithm,
    pub zstd_level: Option<i32>,
}

/// Per key: leave it, write it, or delete it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum FieldEdit<T> {
    #[default]
    Keep,
    Set(T),
    Remove,
}

/// Only changed backup defaults are rewritten.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DefaultsForm {
    /// None keeps the existing source. Changing it never changes the encryption mode.
    pub passphrase_source: Option<PassphraseSource>,
    pub exclude_patterns: FieldEdit<Vec<String>>,
    pub exclude_if_present: FieldEdit<Vec<String>>,
    pub one_file_system: FieldEdit<bool>,
    pub git_ignore: FieldEdit<bool>,
    pub xattrs: FieldEdit<bool>,
    pub compression: FieldEdit<CompressionForm>,
}

/// Key-level changes to one repository entry. Keys the form does not own
/// (hooks, limits, retry, `sftp_*`, pack sizes, ...) are never touched.
#[derive(Clone, Default)]
pub struct RepositoryForm {
    pub retention: FieldEdit<RetentionForm>,
    pub schedule: FieldEdit<ScheduleForm>,
    pub region: FieldEdit<String>,
    pub access_key_id: FieldEdit<String>,
    pub secret_access_key: FieldEdit<String>,
    /// Writes `access_token`, renaming a lone `rest_token` in place.
    pub access_token: FieldEdit<String>,
    pub allow_insecure_http: FieldEdit<bool>,
    pub encryption: EncryptionEdit,
    pub compression: FieldEdit<CompressionForm>,
}

#[derive(Clone, Default)]
pub enum EncryptionEdit {
    #[default]
    Keep,
    /// Use the top-level section: remove the whole encryption key when it
    /// holds nothing but passphrase/passcommand and a `mode` equal to the
    /// top-level mode (`auto` when the top level sets none). Otherwise remove
    /// only passphrase/passcommand and keep the block, which still replaces
    /// the top-level section.
    Inherit,
    /// This entry supplies its own passphrase.
    Override(PassphraseSource),
}

#[derive(Clone, PartialEq, Eq)]
pub enum PassphraseSource {
    Prompt,
    /// A passphrase stored in the file. A value containing `${` is expanded
    /// from the environment when the config is loaded, not stored literally;
    /// the caller must check it with
    /// [`contains_placeholder`](crate::config::contains_placeholder).
    Stored(String),
    Command(String),
}

/// A new `repositories` entry. `None` fields are not written.
#[derive(Clone, Default)]
pub struct NewRepository {
    pub url: String,
    pub label: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub access_token: Option<String>,
    /// SFTP: path to the private key, or to a public key held by the agent.
    pub sftp_key: Option<String>,
    /// Written only when true.
    pub allow_insecure_http: bool,
    /// Written as `encryption.passphrase` inside the entry. A value containing
    /// `${` is expanded from the environment when the config is loaded, not
    /// stored literally; the caller must check it with
    /// [`contains_placeholder`](crate::config::contains_placeholder).
    pub passphrase: Option<String>,
    /// Written as `encryption.passcommand` inside the entry; exclusive with
    /// `passphrase`. A `${` is expanded as for `passphrase`.
    pub passcommand: Option<String>,
}

/// A new labelled source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NewSource {
    pub label: String,
    /// At least one; written verbatim (quoted as needed), not expanded.
    pub paths: Vec<String>,
}

/// Key-level changes to one source entry. Keys the form does not own
/// (`hooks`, `command_dumps`, unknown keys) are never touched.
/// Keys are processed, and new keys appended, in field order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceForm {
    pub retention: FieldEdit<RetentionForm>,
    /// For pinning the resolved label on an entry without one. `Remove` is
    /// refused. Must be `Keep` for `ConvertPlainSources`.
    pub label: FieldEdit<String>,
    /// The folders. `Set` needs at least one; `Remove` is refused. Written to
    /// the key the entry already uses: `paths` stays `paths`; `path` stays
    /// `path` for one folder and is renamed in place to `paths` for several;
    /// with neither, `path` for one and `paths` for several.
    pub paths: FieldEdit<Vec<String>>,
    /// `Set` of an empty list removes the key (absent means none).
    pub exclude: FieldEdit<Vec<String>>,
    /// `Remove` inherits the top-level list; `Set` of an empty list writes
    /// `exclude_if_present: []`, which overrides it with none.
    pub exclude_if_present: FieldEdit<Vec<String>>,
    /// `Remove` inherits the top-level value.
    pub one_file_system: FieldEdit<bool>,
    pub git_ignore: FieldEdit<bool>,
    /// Written as a block `xattrs:` mapping with `enabled`; `Remove` inherits.
    pub xattrs: FieldEdit<bool>,
    /// Repository labels. `Set` of an empty list removes the key, which means
    /// every repository.
    pub repos: FieldEdit<Vec<String>>,
}

const REDACTED: &str = "<redacted>";

/// Debug view of a secret field edit: whether it changes, never the value.
struct SecretEdit<'a, T>(&'a FieldEdit<T>);

impl<T> fmt::Debug for SecretEdit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            FieldEdit::Keep => f.write_str("Keep"),
            FieldEdit::Set(_) => write!(f, "Set({REDACTED})"),
            FieldEdit::Remove => f.write_str("Remove"),
        }
    }
}

/// Debug view of an optional secret: whether it is set, never the value.
struct SecretOption<'a>(&'a Option<String>);

impl fmt::Debug for SecretOption<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(_) => write!(f, "Some({REDACTED})"),
            None => f.write_str("None"),
        }
    }
}

impl fmt::Debug for RepositoryForm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RepositoryForm")
            .field("schedule", &self.schedule)
            .field("retention", &self.retention)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &SecretEdit(&self.secret_access_key))
            .field("access_token", &SecretEdit(&self.access_token))
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("encryption", &self.encryption)
            .field("compression", &self.compression)
            .finish()
    }
}

impl fmt::Debug for EncryptionEdit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keep => f.write_str("Keep"),
            Self::Inherit => f.write_str("Inherit"),
            Self::Override(source) => f.debug_tuple("Override").field(source).finish(),
        }
    }
}

impl fmt::Debug for PassphraseSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prompt => f.write_str("Prompt"),
            Self::Stored(_) => write!(f, "Stored({REDACTED})"),
            Self::Command(_) => write!(f, "Command({REDACTED})"),
        }
    }
}

impl fmt::Debug for NewRepository {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewRepository")
            .field("url", &self.url)
            .field("label", &self.label)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &SecretOption(&self.secret_access_key))
            .field("access_token", &SecretOption(&self.access_token))
            .field("sftp_key", &self.sftp_key)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("passphrase", &SecretOption(&self.passphrase))
            .field("passcommand", &SecretOption(&self.passcommand))
            .finish()
    }
}
