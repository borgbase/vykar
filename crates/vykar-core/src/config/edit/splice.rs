//! The text primitives. Each one re-parses the text, so no offset is carried
//! across edits, and changes one contiguous byte range.

use super::emit::{self, Value};
use super::error::{EditError, ReadOnlyReason};
use super::tree::{KeyLayout, Kind, Node, Seg, Tree, parse_tree};

fn read_only(reason: ReadOnlyReason) -> EditError {
    EditError::ReadOnly {
        section: "configuration",
        reason,
    }
}

/// What is at a mapping path.
enum MapAt<'n> {
    Block(&'n Node),
    /// The key exists with a null value, or the document is empty.
    Null,
    /// The key (or one before it) does not exist.
    Absent,
}

fn map_at<'n>(tree: &'n Tree<'_>, path: &[Seg]) -> Result<MapAt<'n>, EditError> {
    let Some(mut node) = tree.root.as_ref() else {
        return Ok(if path.is_empty() {
            MapAt::Null
        } else {
            MapAt::Absent
        });
    };
    if node.is_null() && node.start != node.end {
        // An explicit `~` document: appending keys after it is not YAML.
        return Err(read_only(ReadOnlyReason::Layout));
    }
    for seg in path {
        if node.is_null() {
            return Ok(MapAt::Absent);
        }
        node.check_container().map_err(read_only)?;
        node = match seg {
            Seg::Key(k) => match node.entry(k) {
                Some((key, value)) => {
                    tree.key_layout(key).map_err(read_only)?;
                    value
                }
                None => return Ok(MapAt::Absent),
            },
            Seg::Index(i) => node.items().get(*i).ok_or(EditError::Internal(
                "a list index on the path is out of range",
            ))?,
        };
    }
    if node.is_null() {
        return Ok(MapAt::Null);
    }
    node.check_container().map_err(read_only)?;
    match node.kind {
        Kind::Map { .. } => Ok(MapAt::Block(node)),
        _ => Err(read_only(ReadOnlyReason::NotAMapping)),
    }
}

/// Replace `[start, end)` with `insert` (LF line breaks), keeping the
/// file's line-ending style and whether it ends with a line break.
fn replace_range(
    tree: &Tree<'_>,
    start: usize,
    end: usize,
    insert: &str,
) -> Result<String, EditError> {
    const BAD_RANGE: EditError = EditError::Internal("an edit range is outside the text");
    let text = tree.text;
    let lb = if tree.crlf { "\r\n" } else { "\n" };
    let insert = if tree.crlf {
        insert.replace('\n', "\r\n")
    } else {
        insert.to_string()
    };
    let prefix = text.get(..start).ok_or(BAD_RANGE)?;
    let suffix = text.get(end..).ok_or(BAD_RANGE)?;
    if start > end {
        return Err(BAD_RANGE);
    }
    if end == text.len() && !text.is_empty() && !text.ends_with('\n') {
        // The range reaches EOF and the file has no final line break: keep it so.
        if insert.is_empty() {
            let kept = prefix
                .strip_suffix(lb)
                .or_else(|| prefix.strip_suffix('\n'))
                .unwrap_or(prefix);
            return Ok(kept.to_string());
        }
        let insert = insert.strip_suffix(lb).unwrap_or(&insert);
        if start == text.len() {
            return Ok(format!("{text}{lb}{insert}"));
        }
        return Ok(format!("{prefix}{insert}"));
    }
    Ok(format!("{prefix}{insert}{suffix}"))
}

/// Replace the pair `key: value` with `new_key: new_value` at the same place.
fn replace_pair(
    tree: &Tree<'_>,
    key: &Node,
    value: &Node,
    new_key: &'static str,
    new_value: &Value<'_>,
) -> Result<String, EditError> {
    let layout = tree.key_layout(key).map_err(read_only)?;
    let end = tree.pair_end(key, value);
    let step = match &value.kind {
        Kind::Map {
            flow: false,
            entries,
        } => entries
            .first()
            .map(|(k, _)| tree.column(k.start))
            .and_then(|c| c.checked_sub(tree.column(key.start)))
            .filter(|s| *s > 0)
            .unwrap_or(2),
        _ => 2,
    };
    let (start, inline) = match layout {
        KeyLayout::FirstOnLine { .. } => (tree.line_start(key.start), false),
        KeyLayout::AfterDash { .. } => (key.start, true),
    };
    let block = emit::block(new_key, new_value, layout.indent(), step, inline)?;
    replace_range(tree, start, end, &block)
}

// Follow the last sibling's quoting style, retaining the usual validation.
fn list_scalar(
    tree: &Tree<'_>,
    old: &[Node],
    key: &'static str,
    s: &str,
    flow: bool,
) -> Result<String, EditError> {
    let raw = emit::scalar(key, s)?;
    let quote = old.last().and_then(|n| tree.text.as_bytes().get(n.start));
    match quote {
        Some(b'"') => Ok(format!(
            "\"{}\"",
            s.replace('\\', "\\\\").replace('"', "\\\"")
        )),
        Some(b'\'') => Ok(format!("'{}'", s.replace('\'', "''"))),
        _ if flow && raw.contains(',') && !raw.starts_with('\'') => Ok(format!("'{raw}'")),
        _ => Ok(raw),
    }
}

// Keep the spellings of existing single-line flow scalars. A comma in a
// new string needs quotes in flow context even when safe in block context.
fn patch_flow(
    tree: &Tree<'_>,
    key: &'static str,
    seq: &Node,
    new: &[Value<'_>],
) -> Result<Option<String>, EditError> {
    let Some(span) = tree.text.get(seq.start..seq.end) else {
        return Ok(None);
    };
    if !span.starts_with('[') || !span.ends_with(']') || span.contains('\n') {
        return Ok(None);
    }
    let mut retained = false;
    let mut existing = seq.items().iter();
    let mut items = Vec::new();
    for value in new {
        let Value::Str(s) = value else {
            return Ok(None);
        };
        if let Some(item) = existing.find(|item| item.scalar_text() == Some(*s)) {
            let Some(raw) = tree.text.get(item.start..item.end) else {
                return Ok(None);
            };
            retained = true;
            items.push(raw.to_string());
        } else {
            items.push(list_scalar(tree, seq.items(), key, s, true)?);
        }
    }
    if !retained {
        return Ok(None);
    }
    let out = format!("[{}]", items.join(", "));
    replace_range(tree, seq.start, seq.end, &out).map(Some)
}

// The list editors remove individual rows and append new rows. Retain the
// original scalars, including their quotes and inline comments, in that case.
fn patch_list(
    tree: &Tree<'_>,
    key: &'static str,
    old: &[Node],
    new: &[Value<'_>],
) -> Result<Option<String>, EditError> {
    if new.is_empty() {
        return Ok(None);
    }
    let mut next = 0;
    let mut block = String::new();
    let Some(first) = old.first() else {
        return Ok(None);
    };
    let Ok(layout) = tree.item_layout(first) else {
        return Ok(None);
    };
    let start = layout.dash_line_start;
    let mut end = start;
    for item in old {
        let Ok(line) = tree.item_layout(item) else {
            return Ok(None);
        };
        let Some(value) = item.scalar_text() else {
            return Ok(None);
        };
        let stop = tree.line_end(item.end);
        if line.dash_line_start < end || stop < line.dash_line_start {
            return Ok(None);
        }
        if matches!(new.get(next), Some(Value::Str(s)) if *s == value) {
            next += 1;
            block.push_str(
                tree.text
                    .get(end..stop)
                    .ok_or(EditError::Internal("invalid list item range"))?,
            );
        } else {
            block.push_str(
                tree.text
                    .get(end..line.dash_line_start)
                    .ok_or(EditError::Internal("invalid list item range"))?,
            );
        }
        end = stop;
    }
    if next == 0 {
        return Ok(None);
    }
    block = block.replace("\r\n", "\n");
    if !block.ends_with('\n') {
        block.push('\n');
    }
    let prefix = emit::item_prefix(layout.dash_indent, layout.content_indent)?;
    for v in new.iter().skip(next) {
        let Value::Str(s) = v else { return Ok(None) };
        block.push_str(&prefix);
        block.push_str(&list_scalar(tree, old, key, s, false)?);
        block.push('\n');
    }
    replace_range(tree, start, end, &block).map(Some)
}

/// Where a new top-level key other than a list goes: above the first
/// `repositories` or `sources` key and the comment lines directly above it,
/// so the lists stay last.
fn before_lists(tree: &Tree<'_>, entries: &[(Node, Node)], indent: usize) -> Option<usize> {
    let pos = entries
        .iter()
        .position(|(k, _)| matches!(k.scalar_text(), Some("repositories" | "sources")))?;
    let (k, _) = entries.get(pos)?;
    let floor = pos
        .checked_sub(1)
        .and_then(|i| entries.get(i))
        .map_or(0, |(pk, pv)| tree.pair_end(pk, pv));
    let mut at = tree.line_start(k.start);
    while at > floor {
        let prev = tree.line_start(at - 1);
        let line = tree.text.get(prev..at)?;
        let rest = line.trim_start_matches(' ');
        if line.len() - rest.len() != indent || !rest.starts_with('#') {
            break;
        }
        at = prev;
    }
    Some(at)
}

/// Set `key` in the mapping at `map_path`, creating the mapping (and the
/// keys leading to it) when it is null or absent.
pub(super) fn set_key(
    text: &str,
    map_path: &[Seg],
    key: &'static str,
    value: &Value<'_>,
) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    match map_at(&tree, map_path)? {
        MapAt::Block(map) => {
            if let Some((k, v)) = map.entry(key) {
                if let (Kind::Seq { flow: true, .. }, Value::Seq(new)) = (&v.kind, value)
                    && let Some(updated) = patch_flow(&tree, key, v, new)?
                {
                    return Ok(updated);
                }
                if let (Kind::Seq { flow: false, items }, Value::Seq(new)) = (&v.kind, value)
                    && let Some(updated) = patch_list(&tree, key, items, new)?
                {
                    return Ok(updated);
                }
                return replace_pair(&tree, k, v, key, value);
            }
            let entries = map.entries();
            let ((first, _), (last_k, last_v)) = entries
                .first()
                .zip(entries.last())
                .ok_or(EditError::Internal("a block mapping has no entries"))?;
            let indent = tree.key_layout(first).map_err(read_only)?.indent();
            if map_path.is_empty()
                && !matches!(key, "repositories" | "sources")
                && let Some(at) = before_lists(&tree, entries, indent)
            {
                let mut block = emit::block(key, value, indent, 2, false)?;
                if tree.preceding_line_blank(at) {
                    block.push('\n');
                }
                return replace_range(&tree, at, at, &block);
            }
            let at = tree.pair_end(last_k, last_v);
            let mut block = emit::block(key, value, indent, 2, false)?;
            if map_path.is_empty() && !tree.preceding_line_blank(at) {
                block.insert(0, '\n');
            }
            replace_range(&tree, at, at, &block)
        }
        MapAt::Null | MapAt::Absent => match map_path.split_last() {
            None => {
                let at = text.len();
                let mut block = emit::block(key, value, 0, 2, false)?;
                if !tree.preceding_line_blank(at) {
                    block.insert(0, '\n');
                }
                replace_range(&tree, at, at, &block)
            }
            Some((Seg::Key(parent_key), parent_path)) => set_key(
                text,
                parent_path,
                parent_key,
                &Value::Map(vec![(key, value.clone())]),
            ),
            Some((Seg::Index(_), _)) => Err(EditError::Internal("a list item is not a mapping")),
        },
    }
}

/// Remove `key` from the mapping at `map_path`; a missing key is a no-op.
pub(super) fn remove_key(text: &str, map_path: &[Seg], key: &str) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    let MapAt::Block(map) = map_at(&tree, map_path)? else {
        return Ok(text.to_string());
    };
    let entries = map.entries();
    let Some(pos) = entries
        .iter()
        .position(|(k, _)| k.scalar_text() == Some(key))
    else {
        return Ok(text.to_string());
    };
    let Some((k, v)) = entries.get(pos) else {
        return Ok(text.to_string());
    };
    match tree.key_layout(k).map_err(read_only)? {
        KeyLayout::FirstOnLine { .. } => {
            let mut start = tree.line_start(k.start);
            let mut end = tree.pair_end(k, v);
            // At EOF the separator was inserted before the new key. Only
            // consume a single blank line directly after the previous pair.
            if map_path.is_empty()
                && pos + 1 == entries.len()
                && let Some((prev_key, prev_value)) =
                    pos.checked_sub(1).and_then(|i| entries.get(i))
            {
                let prev_end = tree.pair_end(prev_key, prev_value);
                if matches!(text.get(prev_end..start), Some("\n" | "\r\n")) {
                    start = prev_end;
                }
            } else if tree.preceding_line_blank(start) {
                let rest = tree.text.get(end..).unwrap_or_default();
                end += ["\n", "\r\n"]
                    .iter()
                    .find(|lb| rest.starts_with(**lb))
                    .map_or(0, |lb| lb.len());
            }
            replace_range(&tree, start, end, "")
        }
        KeyLayout::AfterDash { .. } => match entries.get(pos + 1) {
            Some((next, _)) => replace_range(&tree, k.start, next.start, ""),
            None => Err(EditError::Internal(
                "the only key of a list item cannot be removed",
            )),
        },
    }
}

/// Write `to: value` in place of the existing `from` pair.
pub(super) fn rename_key(
    text: &str,
    map_path: &[Seg],
    from: &str,
    to: &'static str,
    value: &Value<'_>,
) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    let MapAt::Block(map) = map_at(&tree, map_path)? else {
        return Err(EditError::Internal("the key to rename does not exist"));
    };
    let (k, v) = map
        .entry(from)
        .ok_or(EditError::Internal("the key to rename does not exist"))?;
    replace_pair(&tree, k, v, to, value)
}

/// The block sequence under `key` in the mapping at `parent_path`, if it has items.
fn block_seq<'n>(
    tree: &'n Tree<'_>,
    parent_path: &[Seg],
    key: &str,
) -> Result<Option<&'n Node>, EditError> {
    let MapAt::Block(map) = map_at(tree, parent_path)? else {
        return Ok(None);
    };
    let Some((k, v)) = map.entry(key) else {
        return Ok(None);
    };
    tree.key_layout(k).map_err(read_only)?;
    if v.is_null() {
        return Ok(None);
    }
    v.check_container().map_err(read_only)?;
    match &v.kind {
        Kind::Seq { items, .. } if !items.is_empty() => Ok(Some(v)),
        _ => Err(read_only(ReadOnlyReason::NotAMapping)),
    }
}

/// Append `items` to the list under `key`, creating it when null or absent.
pub(super) fn append_items(
    text: &str,
    parent_path: &[Seg],
    key: &'static str,
    items: &[Value<'_>],
) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    let Some(seq) = block_seq(&tree, parent_path, key)? else {
        return set_key(text, parent_path, key, &Value::Seq(items.to_vec()));
    };
    let existing = seq.items();
    let no_items = EditError::Internal("a block list has no items");
    let first = existing.first().ok_or(no_items.clone())?;
    let last = existing.last().ok_or(no_items)?;
    let layout = tree.item_layout(first).map_err(read_only)?;
    let at = tree.line_end(last.end);
    let mut block = String::new();
    for value in items {
        block.push_str(&emit::item(
            key,
            value,
            layout.dash_indent,
            layout.content_indent,
            2,
        )?);
    }
    replace_range(&tree, at, at, &block)
}

/// Remove item `index` of the list under `key`. Removing the only item
/// leaves `key:` with a null value, which reads as an empty list.
pub(super) fn remove_item(
    text: &str,
    parent_path: &[Seg],
    key: &'static str,
    index: usize,
) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    let out_of_range = EditError::IndexOutOfRange { list: key, index };
    let seq = block_seq(&tree, parent_path, key)?.ok_or(out_of_range.clone())?;
    let item = seq.items().get(index).ok_or(out_of_range)?;
    let layout = tree.item_layout(item).map_err(read_only)?;
    replace_range(&tree, layout.dash_line_start, tree.line_end(item.end), "")
}

/// Replace item `index` of the block list under `key` with `value`, at the
/// item's dash and content indentation. A comment on the item's own lines is
/// lost; the lines around it are kept.
pub(super) fn replace_item(
    text: &str,
    parent_path: &[Seg],
    key: &'static str,
    index: usize,
    value: &Value<'_>,
) -> Result<String, EditError> {
    let tree = parse_tree(text)?;
    let out_of_range = EditError::IndexOutOfRange { list: key, index };
    let seq = block_seq(&tree, parent_path, key)?.ok_or(out_of_range.clone())?;
    let item = seq.items().get(index).ok_or(out_of_range)?;
    let layout = tree.item_layout(item).map_err(read_only)?;
    let block = emit::item(key, value, layout.dash_indent, layout.content_indent, 2)?;
    replace_range(
        &tree,
        layout.dash_line_start,
        tree.line_end(item.end),
        &block,
    )
}

/// The byte range of the pair (or item) an edit at `path` targets in the
/// old text, for tests that check nothing outside it changed.
#[cfg(test)]
pub(super) fn locate(text: &str, path: &[Seg]) -> Option<(usize, usize)> {
    let tree = parse_tree(text).ok()?;
    let (last, parent) = path.split_last()?;
    let parent_node = tree.lookup(parent)?;
    match last {
        Seg::Key(k) => {
            let (key, value) = parent_node.entry(k)?;
            Some((tree.line_start(key.start), tree.pair_end(key, value)))
        }
        Seg::Index(i) => {
            let item = parent_node.items().get(*i)?;
            Some((tree.line_start(item.start), tree.line_end(item.end)))
        }
    }
}
