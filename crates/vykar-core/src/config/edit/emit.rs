//! Scalar quoting and the block emitter. Output is always LF; the splicer
//! converts line breaks.

use super::error::EditError;
use super::plain::{PlainNode, parse_plain};

#[derive(Clone)]
pub(super) enum Value<'a> {
    Str(&'a str),
    Int(i64),
    UInt(u64),
    Bool(bool),
    Map(Vec<(&'static str, Value<'a>)>),
    Seq(Vec<Value<'a>>),
}

/// `s` as a YAML scalar that reads back as the same string under the
/// loader's options: plain when that is safe, single-quoted otherwise.
///
/// Refuses control characters and line or paragraph separators; the error
/// names `field`, never the value.
pub(super) fn scalar(field: &'static str, s: &str) -> Result<String, EditError> {
    if s.chars()
        .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{FEFF}'))
    {
        return Err(EditError::InvalidValue {
            field,
            problem: "contains a line break or another control character",
        });
    }
    if plain_is_safe(s) {
        Ok(s.to_string())
    } else {
        Ok(format!("'{}'", s.replace('\'', "''")))
    }
}

/// YAML 1.1 booleans. The loader reads them as strings, but other YAML tools
/// (and serde-saphyr's defaults) do not, so they are always quoted.
const YAML11_BOOLEANS: &[&str] = &["y", "n", "yes", "no", "on", "off", "true", "false"];

fn plain_is_safe(s: &str) -> bool {
    if YAML11_BOOLEANS.contains(&s.to_ascii_lowercase().as_str()) {
        return false;
    }
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let first_ok = first.is_ascii_alphanumeric() || matches!(first, '_' | '.' | '/');
    let rest_ok = chars.all(|c| {
        c.is_ascii_alphanumeric()
            || matches!(c, '_' | '.' | '/' | '~' | '+' | '=' | ',' | '@' | '%' | '-')
    });
    first_ok
        && rest_ok
        && parse_plain(&format!("k: {s}\n")).ok()
            == Some(PlainNode::Map(vec![(
                PlainNode::str("k"),
                PlainNode::str(s),
            )]))
}

fn scalar_text(field: &'static str, value: &Value<'_>) -> Result<String, EditError> {
    match value {
        Value::Str(s) => scalar(field, s),
        Value::Int(n) => Ok(n.to_string()),
        Value::UInt(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Map(_) | Value::Seq(_) => Err(EditError::Internal("a collection is not a scalar")),
    }
}

/// `key: value` as block YAML at `indent`, children `step` deeper. With
/// `first_line_inline` the first line has no indentation (it follows `- `).
pub(super) fn block(
    key: &'static str,
    value: &Value<'_>,
    indent: usize,
    step: usize,
    first_line_inline: bool,
) -> Result<String, EditError> {
    let pad = if first_line_inline {
        String::new()
    } else {
        " ".repeat(indent)
    };
    match value {
        Value::Map(entries) => {
            // An explicit empty retention override keeps all snapshots.
            if key == "retention" && entries.is_empty() {
                return Ok(format!("{pad}{key}: {{}}\n"));
            }
            if entries.is_empty() {
                return Err(EditError::Internal("an empty mapping cannot be written"));
            }
            let mut out = format!("{pad}{key}:\n");
            for (k, v) in entries {
                out.push_str(&block(k, v, indent + step, step, false)?);
            }
            Ok(out)
        }
        Value::Seq(items) => {
            if items.is_empty() {
                return Ok(format!("{pad}{key}: []\n"));
            }
            let mut out = format!("{pad}{key}:\n");
            for v in items {
                out.push_str(&item(key, v, indent + step, indent + step + 2, step)?);
            }
            Ok(out)
        }
        _ => Ok(format!("{pad}{key}: {}\n", scalar_text(key, value)?)),
    }
}

pub(super) fn item_prefix(dash_indent: usize, content_indent: usize) -> Result<String, EditError> {
    let gap = content_indent
        .checked_sub(dash_indent + 1)
        .filter(|g| *g > 0)
        .ok_or(EditError::Internal(
            "a list item has no room after its dash",
        ))?;
    Ok(format!("{}-{}", " ".repeat(dash_indent), " ".repeat(gap)))
}

/// One sequence item: the dash at `dash_indent`, the content at
/// `content_indent`. `field` names the list in errors.
pub(super) fn item(
    field: &'static str,
    value: &Value<'_>,
    dash_indent: usize,
    content_indent: usize,
    step: usize,
) -> Result<String, EditError> {
    let head = item_prefix(dash_indent, content_indent)?;
    match value {
        Value::Map(entries) => {
            let mut out = head;
            for (i, (k, v)) in entries.iter().enumerate() {
                out.push_str(&block(k, v, content_indent, step, i == 0)?);
            }
            if entries.is_empty() {
                return Err(EditError::Internal("an empty mapping cannot be written"));
            }
            Ok(out)
        }
        Value::Seq(_) => Err(EditError::Internal("nested lists are not written")),
        _ => Ok(format!("{head}{}\n", scalar_text(field, value)?)),
    }
}
