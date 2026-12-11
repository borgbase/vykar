//! The YAML event tree with byte spans that the view and the splicer share.

use serde_saphyr::granit_parser::{Event, Parser, ScalarStyle, StructureStyle};

use super::error::{EditError, ReadOnlyReason};

pub(super) struct Node {
    pub kind: Kind,
    /// An anchor is defined on this node.
    pub anchor: bool,
    /// An explicit tag is written on this node.
    pub tag: bool,
    /// Byte offset of the start of the node's content.
    pub start: usize,
    /// Byte offset of the end of the node's content: the closing bracket of a
    /// flow collection, the end of the last child of a block collection.
    pub end: usize,
}

pub(super) enum Kind {
    Scalar {
        value: String,
        style: ScalarStyle,
        implicit_null: bool,
    },
    Map {
        flow: bool,
        entries: Vec<(Node, Node)>,
    },
    Seq {
        flow: bool,
        items: Vec<Node>,
    },
    Alias,
}

impl Node {
    /// A plain scalar YAML resolves to null.
    pub fn is_null(&self) -> bool {
        match &self.kind {
            Kind::Scalar {
                value,
                style,
                implicit_null,
            } => {
                *style == ScalarStyle::Plain
                    && (*implicit_null || matches!(value.as_str(), "~" | "null" | "Null" | "NULL"))
            }
            _ => false,
        }
    }

    /// The text of a scalar node, whatever its style.
    pub fn scalar_text(&self) -> Option<&str> {
        match &self.kind {
            Kind::Scalar { value, .. } => Some(value),
            _ => None,
        }
    }

    pub fn entries(&self) -> &[(Node, Node)] {
        match &self.kind {
            Kind::Map { entries, .. } => entries,
            _ => &[],
        }
    }

    pub fn items(&self) -> &[Node] {
        match &self.kind {
            Kind::Seq { items, .. } => items,
            _ => &[],
        }
    }

    /// The entry of a mapping whose key is the scalar `key`.
    pub fn entry(&self, key: &str) -> Option<&(Node, Node)> {
        self.entries()
            .iter()
            .find(|(k, _)| k.scalar_text() == Some(key))
    }

    pub fn has_merge_key(&self) -> bool {
        self.entries().iter().any(|(k, _)| is_merge_key(k))
    }

    /// The node itself, as a collection on an edited path: block style, no
    /// anchor, tag or merge key. Its children are not looked at.
    pub fn check_container(&self) -> Result<(), ReadOnlyReason> {
        match &self.kind {
            Kind::Map { flow: true, .. } | Kind::Seq { flow: true, .. } => {
                return Err(ReadOnlyReason::FlowStyle);
            }
            Kind::Alias => return Err(ReadOnlyReason::AnchorOrAlias),
            _ => {}
        }
        if self.anchor {
            return Err(ReadOnlyReason::AnchorOrAlias);
        }
        if self.tag {
            return Err(ReadOnlyReason::Tag);
        }
        if self.has_merge_key() {
            return Err(ReadOnlyReason::MergeKey);
        }
        Ok(())
    }

    /// The whole subtree: no flow collection, anchor, alias, tag or merge key.
    pub fn check_subtree(&self) -> Result<(), ReadOnlyReason> {
        self.check_container()?;
        match &self.kind {
            Kind::Map { entries, .. } => entries.iter().try_for_each(|(k, v)| {
                k.check_subtree()?;
                v.check_subtree()
            }),
            Kind::Seq { items, .. } => items.iter().try_for_each(Node::check_subtree),
            Kind::Scalar { .. } | Kind::Alias => Ok(()),
        }
    }

    /// The whole subtree has no anchor, alias, tag or merge key. Flow style is
    /// allowed: the caller replaces the value as a whole.
    pub fn check_replaceable(&self) -> Result<(), ReadOnlyReason> {
        if matches!(self.kind, Kind::Alias) || self.anchor {
            return Err(ReadOnlyReason::AnchorOrAlias);
        }
        if self.tag {
            return Err(ReadOnlyReason::Tag);
        }
        if self.has_merge_key() {
            return Err(ReadOnlyReason::MergeKey);
        }
        match &self.kind {
            Kind::Map { entries, .. } => entries.iter().try_for_each(|(k, v)| {
                k.check_replaceable()?;
                v.check_replaceable()
            }),
            Kind::Seq { items, .. } => items.iter().try_for_each(Node::check_replaceable),
            Kind::Scalar { .. } | Kind::Alias => Ok(()),
        }
    }

    /// An anchor is defined anywhere in the subtree.
    pub fn has_anchor(&self) -> bool {
        self.anchor
            || match &self.kind {
                Kind::Map { entries, .. } => entries
                    .iter()
                    .any(|(k, v)| k.has_anchor() || v.has_anchor()),
                Kind::Seq { items, .. } => items.iter().any(Node::has_anchor),
                Kind::Scalar { .. } | Kind::Alias => false,
            }
    }
}

pub(super) fn is_merge_key(key: &Node) -> bool {
    matches!(
        &key.kind,
        Kind::Scalar { value, style: ScalarStyle::Plain, .. } if value == "<<"
    )
}

/// One step of a path from the root.
#[derive(Debug, Clone, Copy)]
pub(super) enum Seg {
    Key(&'static str),
    Index(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyLayout {
    /// Only spaces before the key on its line.
    FirstOnLine { indent: usize },
    /// The first key of a sequence-item mapping, after `- `.
    AfterDash { indent: usize },
}

impl KeyLayout {
    pub fn indent(self) -> usize {
        match self {
            KeyLayout::FirstOnLine { indent } | KeyLayout::AfterDash { indent } => indent,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ItemLayout {
    pub dash_line_start: usize,
    pub dash_indent: usize,
    pub content_indent: usize,
}

pub(super) struct Tree<'t> {
    pub text: &'t str,
    /// `None`: no document (empty or comment-only).
    pub root: Option<Node>,
    /// The first line break is `"\r\n"`.
    pub crlf: bool,
}

struct Frame {
    node: Node,
    pending_key: Option<Node>,
}

fn offset(marker: &serde_saphyr::granit_parser::Marker) -> Result<usize, EditError> {
    marker.byte_offset().ok_or(EditError::Internal(
        "the YAML parser reported no byte offset",
    ))
}

pub(super) fn parse_tree(text: &str) -> Result<Tree<'_>, EditError> {
    let mut parser = Parser::new_from_str(text);
    let mut stack: Vec<Frame> = Vec::new();
    let mut root: Option<Node> = None;

    while let Some(event) = parser.next_event() {
        let (event, span) = event.map_err(|e| EditError::Parse(e.to_string()))?;
        let mut start = offset(&span.start)?;
        let mut end = offset(&span.end)?;
        if let Event::Scalar(_, ScalarStyle::Literal | ScalarStyle::Folded, ..) = &event {
            (start, end) = block_scalar_span(text, start, end);
        }
        let done = match event {
            Event::Scalar(value, style, anchor, tag) => Node {
                kind: Kind::Scalar {
                    implicit_null: style == ScalarStyle::Plain && value == "~" && start == end,
                    value: value.into_owned(),
                    style,
                },
                anchor: anchor != 0,
                tag: tag.is_some(),
                start,
                end,
            },
            Event::Alias(_) => Node {
                kind: Kind::Alias,
                anchor: false,
                tag: false,
                start,
                end,
            },
            Event::MappingStart(style, anchor, tag) => {
                stack.push(Frame {
                    node: Node {
                        kind: Kind::Map {
                            flow: style == StructureStyle::Flow,
                            entries: Vec::new(),
                        },
                        anchor: anchor != 0,
                        tag: tag.is_some(),
                        start,
                        end: start,
                    },
                    pending_key: None,
                });
                continue;
            }
            Event::SequenceStart(style, anchor, tag) => {
                stack.push(Frame {
                    node: Node {
                        kind: Kind::Seq {
                            flow: style == StructureStyle::Flow,
                            items: Vec::new(),
                        },
                        anchor: anchor != 0,
                        tag: tag.is_some(),
                        start,
                        end: start,
                    },
                    pending_key: None,
                });
                continue;
            }
            Event::MappingEnd | Event::SequenceEnd => {
                let frame = stack
                    .pop()
                    .ok_or(EditError::Internal("unbalanced YAML events"))?;
                if frame.pending_key.is_some() {
                    return Err(EditError::Internal("a YAML mapping key has no value"));
                }
                let mut node = frame.node;
                node.end = match &node.kind {
                    Kind::Map { flow: true, .. } | Kind::Seq { flow: true, .. } => end,
                    Kind::Map { entries, .. } => entries.last().map_or(node.start, |(_, v)| v.end),
                    Kind::Seq { items, .. } => items.last().map_or(node.start, |i| i.end),
                    Kind::Scalar { .. } | Kind::Alias => node.end,
                };
                node
            }
            Event::StreamStart
            | Event::StreamEnd
            | Event::DocumentStart(..)
            | Event::DocumentEnd
            | Event::Comment(..) => continue,
            _ => return Err(EditError::Internal("the YAML parser sent an unknown event")),
        };
        match stack.last_mut() {
            None => {
                if root.is_some() {
                    return Err(EditError::Parse(
                        "multiple YAML documents detected".to_string(),
                    ));
                }
                root = Some(done);
            }
            Some(frame) => match &mut frame.node.kind {
                Kind::Map { entries, .. } => match frame.pending_key.take() {
                    Some(key) => entries.push((key, done)),
                    None => frame.pending_key = Some(done),
                },
                Kind::Seq { items, .. } => items.push(done),
                Kind::Scalar { .. } | Kind::Alias => {
                    return Err(EditError::Internal("a YAML scalar has children"));
                }
            },
        }
    }
    if !stack.is_empty() {
        return Err(EditError::Internal("unbalanced YAML events"));
    }

    let crlf = text
        .find('\n')
        .is_some_and(|i| i > 0 && text.as_bytes().get(i - 1) == Some(&b'\r'));
    Ok(Tree { text, root, crlf })
}

/// The parser ends a literal or folded scalar after the indentation of the
/// next line when that line is indented; end it at that line's start instead.
/// An empty one is a zero-width span there and moves as a whole.
fn block_scalar_span(text: &str, start: usize, end: usize) -> (usize, usize) {
    let line_start = text
        .get(..end)
        .and_then(|before| before.rfind('\n'))
        .map_or(0, |i| i + 1);
    let indent_only = text
        .get(line_start..end)
        .is_some_and(|s| s.bytes().all(|b| b == b' '));
    if !indent_only {
        (start, end)
    } else if line_start >= start {
        (start, line_start)
    } else if start == end {
        (line_start, line_start)
    } else {
        (start, end)
    }
}

/// A document end marker (`...`) line.
pub(super) fn has_document_end(text: &str) -> bool {
    text.lines().any(|line| {
        line.strip_prefix("...")
            .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\t', '\r']))
    })
}

/// A `'\r'` not followed by `'\n'` (old Mac line endings).
pub(super) fn has_lone_cr(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes
        .iter()
        .enumerate()
        .any(|(i, b)| *b == b'\r' && bytes.get(i + 1) != Some(&b'\n'))
}

impl Tree<'_> {
    /// The byte after the previous `'\n'`, or 0.
    pub fn line_start(&self, pos: usize) -> usize {
        self.text
            .get(..pos)
            .and_then(|before| before.rfind('\n'))
            .map_or(0, |i| i + 1)
    }

    /// The start of the line after the one `pos` is on, or the end of the
    /// text. A position already at a line start (a block scalar ends there)
    /// is returned unchanged.
    pub fn line_end(&self, pos: usize) -> usize {
        let bytes = self.text.as_bytes();
        if pos > 0 && bytes.get(pos - 1) == Some(&b'\n') {
            return pos;
        }
        self.text
            .get(pos..)
            .and_then(|after| after.find('\n'))
            .map_or(self.text.len(), |i| pos + i + 1)
    }

    /// The end of a mapping pair, including a same-line comment and the line break.
    pub fn pair_end(&self, key: &Node, value: &Node) -> usize {
        self.line_end(key.end.max(value.end))
    }

    pub fn column(&self, pos: usize) -> usize {
        pos - self.line_start(pos)
    }

    pub fn key_layout(&self, key: &Node) -> Result<KeyLayout, ReadOnlyReason> {
        let before = self
            .text
            .get(self.line_start(key.start)..key.start)
            .ok_or(ReadOnlyReason::Layout)?;
        let indent = before.len();
        if before.bytes().all(|b| b == b' ') {
            return Ok(KeyLayout::FirstOnLine { indent });
        }
        let rest = before.trim_start_matches(' ');
        let after_dash = rest.strip_prefix('-').ok_or(ReadOnlyReason::Layout)?;
        if !after_dash.is_empty() && after_dash.bytes().all(|b| b == b' ') {
            return Ok(KeyLayout::AfterDash { indent });
        }
        Err(ReadOnlyReason::Layout)
    }

    pub fn item_layout(&self, item: &Node) -> Result<ItemLayout, ReadOnlyReason> {
        let dash_line_start = self.line_start(item.start);
        let before = self
            .text
            .get(dash_line_start..item.start)
            .ok_or(ReadOnlyReason::Layout)?;
        let rest = before.trim_start_matches(' ');
        let dash_indent = before.len() - rest.len();
        let after_dash = rest.strip_prefix('-').ok_or(ReadOnlyReason::Layout)?;
        if after_dash.is_empty() || !after_dash.bytes().all(|b| b == b' ') {
            return Err(ReadOnlyReason::Layout);
        }
        Ok(ItemLayout {
            dash_line_start,
            dash_indent,
            content_indent: before.len(),
        })
    }

    /// The line that ends at `pos` is empty, or `pos` is the start of the text.
    pub fn preceding_line_blank(&self, pos: usize) -> bool {
        let Some(before) = self.text.get(..pos) else {
            return false;
        };
        before.is_empty()
            || before == "\n"
            || before == "\r\n"
            || before.ends_with("\n\n")
            || before.ends_with("\n\r\n")
    }

    #[cfg(test)]
    pub fn lookup(&self, path: &[Seg]) -> Option<&Node> {
        let mut node = self.root.as_ref()?;
        for seg in path {
            node = match seg {
                Seg::Key(k) => &node.entry(k)?.1,
                Seg::Index(i) => node.items().get(*i)?,
            };
        }
        Some(node)
    }
}
