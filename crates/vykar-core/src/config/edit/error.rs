//! Errors and editability of the config edit layer.

use std::fmt;

use vykar_types::error::VykarError;

/// Why an edit of the configuration text was refused.
///
/// Messages never contain a field value; only `Parse` carries the YAML
/// parser's text, which has no source snippet.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EditError {
    #[error("the configuration cannot be parsed: {0}")]
    Parse(String),
    #[error("{section} cannot be edited here: {reason}")]
    ReadOnly {
        section: &'static str,
        reason: ReadOnlyReason,
    },
    #[error("{field}: {problem}")]
    InvalidValue {
        field: &'static str,
        problem: &'static str,
    },
    #[error("there is no {list} entry number {index}")]
    IndexOutOfRange { list: &'static str, index: usize },
    /// A bug in the edit layer, never a user error. The caller must not write
    /// the file.
    #[error("internal error while editing the configuration: {0}")]
    Internal(&'static str),
}

impl From<EditError> for VykarError {
    fn from(e: EditError) -> Self {
        VykarError::Config(e.to_string())
    }
}

/// Whether a section can be changed through [`apply`](super::apply).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Editability {
    Editable,
    ReadOnly(ReadOnlyReason),
}

impl Editability {
    pub fn is_editable(&self) -> bool {
        matches!(self, Editability::Editable)
    }

    pub(super) fn from_result(result: Result<(), ReadOnlyReason>) -> Self {
        match result {
            Ok(()) => Editability::Editable,
            Err(reason) => Editability::ReadOnly(reason),
        }
    }
}

/// Why a section is shown but cannot be edited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOnlyReason {
    /// `{...}` or `[...]` on the path or in the block.
    FlowStyle,
    AnchorOrAlias,
    MergeKey,
    Tag,
    /// An environment placeholder in a field that is not text.
    Placeholder {
        field: &'static str,
    },
    /// A value the form cannot show, such as `0x10`, a quoted number or a null.
    Unrepresentable {
        field: &'static str,
    },
    /// A key the form does not know, inside a block the form regenerates.
    UnknownKey,
    /// `access_token` and `rest_token` in one entry.
    ConflictingKeys,
    /// An indentation or indicator layout the editor does not handle.
    Layout,
    ByteOrderMark,
    /// The root, an entry or a section is not of the expected kind.
    NotAMapping,
}

impl fmt::Display for ReadOnlyReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FlowStyle => f.write_str("it is written in flow style ({...} or [...])"),
            Self::AnchorOrAlias => f.write_str("it uses a YAML anchor or alias"),
            Self::MergeKey => f.write_str("it uses a YAML merge key (<<)"),
            Self::Tag => f.write_str("it uses an explicit YAML tag"),
            Self::Placeholder { field } => {
                write!(f, "{field} is set from an environment variable")
            }
            Self::Unrepresentable { field } => {
                write!(f, "{field} has a value the form cannot show")
            }
            Self::UnknownKey => f.write_str("it contains a key the form does not know"),
            Self::ConflictingKeys => f.write_str("it sets both access_token and rest_token"),
            Self::Layout => f.write_str("its indentation or layout is not supported by the editor"),
            Self::ByteOrderMark => f.write_str("the file starts with a byte order mark"),
            Self::NotAMapping => f.write_str("it does not have the expected structure"),
        }
    }
}
