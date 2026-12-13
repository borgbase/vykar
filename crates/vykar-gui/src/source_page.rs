//! The sources of the sidebar and the source page: where a resolved source
//! lives in the raw `sources` list, and the list shown when nothing
//! resolves (no repository configured). Pure; the UI state is in `ui_state`.

use slint::SharedString;
use vykar_core::config::edit::{EditableConfig, RawScalar, SourceDefaultsView, SourceView};
use vykar_core::config::{expand_tilde, label_from_path, plain_group_label};

use crate::messages::SourceInfoData;

/// Shown for hooks, retention and command dumps of a raw row: the view only
/// knows that they are set.
const SET_IN_FILE: &str = "Set in the configuration file (see the Configuration editor).";

/// Where a source lives in the raw `sources` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RawSource {
    /// The plain (string) entries; `load_and_resolve` makes one source of all of them.
    PlainGroup,
    /// A mapping entry: raw index into `EditableConfig::sources.items`.
    Rich(usize),
    /// An item the view cannot read (an alias, a nested list): raw index.
    Other(usize),
}

/// One raw source, in the order `load_and_resolve` produces them: the plain
/// group first (when there is a plain entry), then the other items in file order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawSourceEntry {
    pub target: RawSource,
    /// The label `load_and_resolve` gives it, when the raw text decides it.
    /// `None`: a placeholder or unreadable value decides it, an `Other`
    /// item, or the plain group while any `Other` item exists (an alias may
    /// be one more plain path).
    pub label: Option<String>,
}

/// The text of a value that decides a label: `None` when it has a
/// placeholder or `as_text` refuses it.
fn decided_text(r: &RawScalar) -> Option<String> {
    if r.has_placeholder() {
        None
    } else {
        r.as_text().map(str::to_string)
    }
}

/// The resolved label of a rich entry when the raw text decides it: the
/// `label` text, or (no label, or a null one) the folder name of the first
/// path after `expand_tilde`. `None` when that value has a placeholder or
/// `as_text` refuses it, when there is no path, and for non-rich items.
pub(crate) fn rich_label(source: &SourceView) -> Option<String> {
    let SourceView::Rich { label, paths, .. } = source else {
        return None;
    };
    match label.as_ref().filter(|l| !l.is_null()) {
        Some(l) => decided_text(l),
        None => decided_text(paths.first()?).map(|p| label_from_path(&expand_tilde(&p))),
    }
}

/// The plain group's label: `None` when an `Other` item exists, or when the
/// single plain path has a placeholder or is refused by `as_text`; otherwise
/// `plain_group_label` of the paths after `expand_tilde` (two or more is
/// always "default").
fn plain_label(plain: &[&RawScalar], any_other: bool) -> Option<String> {
    if any_other {
        return None;
    }
    let expanded = match plain {
        [] => return None,
        [only] => vec![expand_tilde(&decided_text(only)?)],
        several => several.iter().map(|p| expand_tilde(p.text())).collect(),
    };
    plain_group_label(&expanded)
}

fn plain_paths(cfg: &EditableConfig) -> Vec<&RawScalar> {
    cfg.sources
        .items
        .iter()
        .filter_map(|item| match &item.source {
            SourceView::Plain { path } => Some(path),
            _ => None,
        })
        .collect()
}

pub(crate) fn raw_sources(cfg: &EditableConfig) -> Vec<RawSourceEntry> {
    let plain = plain_paths(cfg);
    let any_other = cfg
        .sources
        .items
        .iter()
        .any(|item| matches!(item.source, SourceView::Other));
    let mut out = Vec::new();
    if !plain.is_empty() {
        out.push(RawSourceEntry {
            target: RawSource::PlainGroup,
            label: plain_label(&plain, any_other),
        });
    }
    for (i, item) in cfg.sources.items.iter().enumerate() {
        match &item.source {
            SourceView::Plain { .. } => {}
            SourceView::Rich { .. } => out.push(RawSourceEntry {
                target: RawSource::Rich(i),
                label: rich_label(&item.source),
            }),
            SourceView::Other => out.push(RawSourceEntry {
                target: RawSource::Other(i),
                label: None,
            }),
        }
    }
    out
}

/// The raw source behind a resolved label (the source form edits it). `None`
/// when no raw entry has that label, or more than one does (the file changed
/// since it was loaded, or a label is only known after expansion): the caller
/// then shows the source read-only.
pub(crate) fn raw_source_for(cfg: &EditableConfig, label: &str) -> Option<RawSource> {
    let mut hits = raw_sources(cfg)
        .into_iter()
        .filter(|e| e.label.as_deref() == Some(label));
    let first = hits.next()?;
    hits.next().is_none().then_some(first.target)
}

fn texts(values: &[RawScalar]) -> Vec<&str> {
    values.iter().map(RawScalar::text).collect()
}

/// The sources as written, for the sidebar and source page when nothing
/// resolves. One row per `raw_sources` entry. Values are raw text
/// (placeholders unexpanded); inherited toggles and `exclude_if_present`
/// come from `defaults` or the built-in defaults.
pub(crate) fn raw_source_infos(cfg: &EditableConfig) -> Vec<SourceInfoData> {
    let items = &cfg.sources.items;
    let defaults = &cfg.source_defaults;
    let default_eip = defaults
        .exclude_if_present
        .as_deref()
        .map(|v| texts(v).join("\n"))
        .unwrap_or_default();
    raw_sources(cfg)
        .into_iter()
        .map(|entry| {
            let index = match entry.target {
                RawSource::PlainGroup => items
                    .iter()
                    .position(|i| matches!(i.source, SourceView::Plain { .. }))
                    .unwrap_or(0),
                RawSource::Rich(i) | RawSource::Other(i) => i,
            };
            let source = items.get(index).map(|i| &i.source);
            let label = entry
                .label
                .or_else(|| match source {
                    Some(SourceView::Rich { label: Some(l), .. }) => {
                        l.as_text().map(str::to_string)
                    }
                    _ => None,
                })
                .unwrap_or_else(|| format!("source {}", index + 1));
            match (entry.target, source) {
                (RawSource::PlainGroup, _) => {
                    let paths: Vec<&str> =
                        plain_paths(cfg).into_iter().map(RawScalar::text).collect();
                    SourceInfoData {
                        label: label.into(),
                        paths: paths.join(", ").into(),
                        excludes: SharedString::default(),
                        target_repos: "(all)".into(),
                        target_repo_names: Vec::new(),
                        detail_paths: paths.join("\n").into(),
                        detail_excludes: SharedString::default(),
                        detail_exclude_if_present: default_eip.clone().into(),
                        detail_flags: options(None, None, None, defaults),
                        detail_hooks: SharedString::default(),
                        detail_retention: SharedString::default(),
                        detail_command_dumps: SharedString::default(),
                    }
                }
                (
                    RawSource::Rich(_),
                    Some(SourceView::Rich {
                        paths,
                        exclude,
                        exclude_if_present,
                        one_file_system,
                        git_ignore,
                        xattrs,
                        repos,
                        has_retention,
                        has_hooks,
                        has_command_dumps,
                        ..
                    }),
                ) => {
                    let paths = texts(paths);
                    let exclude = texts(exclude);
                    let repos: Vec<String> = texts(repos).into_iter().map(str::to_string).collect();
                    let set = |on: bool| SharedString::from(if on { SET_IN_FILE } else { "" });
                    SourceInfoData {
                        label: label.into(),
                        paths: paths.join(", ").into(),
                        excludes: exclude.join(", ").into(),
                        target_repos: if repos.is_empty() {
                            "(all)".into()
                        } else {
                            repos.join(", ").into()
                        },
                        target_repo_names: repos,
                        detail_paths: paths.join("\n").into(),
                        detail_excludes: exclude.join("\n").into(),
                        detail_exclude_if_present: exclude_if_present
                            .as_deref()
                            .map_or_else(|| default_eip.clone(), |v| texts(v).join("\n"))
                            .into(),
                        detail_flags: options(
                            one_file_system.as_ref(),
                            git_ignore.as_ref(),
                            xattrs.as_ref(),
                            defaults,
                        ),
                        detail_hooks: set(*has_hooks),
                        detail_retention: set(*has_retention),
                        detail_command_dumps: set(*has_command_dumps),
                    }
                }
                _ => SourceInfoData {
                    label: label.into(),
                    paths: SharedString::default(),
                    excludes: SharedString::default(),
                    target_repos: SharedString::default(),
                    target_repo_names: Vec::new(),
                    detail_paths: "This entry cannot be shown here. See the Configuration editor."
                        .into(),
                    detail_excludes: SharedString::default(),
                    detail_exclude_if_present: SharedString::default(),
                    detail_flags: SharedString::default(),
                    detail_hooks: SharedString::default(),
                    detail_retention: SharedString::default(),
                    detail_command_dumps: SharedString::default(),
                },
            }
        })
        .collect()
}

/// "one_file_system, git_ignore, xattrs" style list of the toggles that are
/// on, as `collect_source_summaries` writes it. Each toggle: own value, else
/// the top-level one, else the built-in default (xattrs on, the others off).
/// A value `as_bool` cannot read is shown as `name: <raw text>`.
fn options(
    one_file_system: Option<&RawScalar>,
    git_ignore: Option<&RawScalar>,
    xattrs: Option<&RawScalar>,
    defaults: &SourceDefaultsView,
) -> SharedString {
    use crate::defaults::{BUILTIN_GIT_IGNORE, BUILTIN_ONE_FILE_SYSTEM, BUILTIN_XATTRS};
    let toggles = [
        (
            "one_file_system",
            one_file_system.or(defaults.one_file_system.as_ref()),
            BUILTIN_ONE_FILE_SYSTEM,
        ),
        (
            "git_ignore",
            git_ignore.or(defaults.git_ignore.as_ref()),
            BUILTIN_GIT_IGNORE,
        ),
        (
            "xattrs",
            xattrs.or(defaults.xattrs.as_ref()),
            BUILTIN_XATTRS,
        ),
    ];
    let mut out = Vec::new();
    for (name, value, default) in toggles {
        match value.map(|r| (r.as_bool(), r.text())) {
            None if default => out.push(name.to_string()),
            Some((Some(true), _)) => out.push(name.to_string()),
            Some((None, text)) => out.push(format!("{name}: {text}")),
            _ => {}
        }
    }
    out.join(", ").into()
}

/// The list the sidebar shows, and whether it is the raw one: the resolved
/// sources when there are any, else the raw view's sources (nothing
/// resolves without a repository), else nothing.
pub(crate) fn nav_sources(
    resolved: &[SourceInfoData],
    raw: Option<&EditableConfig>,
) -> (Vec<SourceInfoData>, bool) {
    match raw {
        Some(cfg) if resolved.is_empty() => (raw_source_infos(cfg), true),
        _ => (resolved.to_vec(), false),
    }
}

/// Position of `selected` in `labels`, -1 when absent or none is selected.
pub(crate) fn source_index(labels: &[String], selected: Option<&str>) -> i32 {
    selected
        .and_then(|s| labels.iter().position(|l| l == s))
        .and_then(|p| i32::try_from(p).ok())
        .unwrap_or(-1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    fn entries(text: &str) -> Vec<(RawSource, Option<String>)> {
        raw_sources(&parse(text))
            .into_iter()
            .map(|e| (e.target, e.label))
            .collect()
    }

    fn info<'a>(rows: &'a [SourceInfoData], label: &str) -> &'a SourceInfoData {
        rows.iter()
            .find(|r| r.label == label)
            .expect("row with this label")
    }

    #[test]
    fn raw_sources_order_and_labels() {
        assert_eq!(
            entries(
                "sources:\n  - path: /r\n    label: r\n  - /a/docs\n  - path: /u/x\n  \
                 - path: /p\n    label: '${L}'\n"
            ),
            [
                (RawSource::PlainGroup, Some("docs".to_string())),
                (RawSource::Rich(0), Some("r".to_string())),
                (RawSource::Rich(2), Some("x".to_string())),
                (RawSource::Rich(3), None),
            ]
        );
    }

    #[test]
    fn plain_group_label_rules() {
        let plain_group = |text: &str| entries(text).into_iter().next().unwrap();
        assert_eq!(
            plain_group("sources:\n  - /a\n  - /b\n"),
            (RawSource::PlainGroup, Some("default".to_string()))
        );
        assert_eq!(
            plain_group("sources:\n  - '~'\n"),
            (
                RawSource::PlainGroup,
                Some(label_from_path(&expand_tilde("~")))
            )
        );
        assert_eq!(
            plain_group("sources:\n  - ${HOME}/d\n"),
            (RawSource::PlainGroup, None)
        );
        assert_eq!(
            plain_group("sources:\n  - ${HOME}/d\n  - /b\n"),
            (RawSource::PlainGroup, Some("default".to_string()))
        );
        assert_eq!(
            entries("sources:\n  - /a\n  - [/b]\n"),
            [(RawSource::PlainGroup, None), (RawSource::Other(1), None)]
        );
        assert_eq!(
            entries("sources:\n  - path: /q/w\n    label: ~\n"),
            [(RawSource::Rich(0), Some("w".to_string()))]
        );
    }

    #[test]
    fn raw_source_for_matches_resolved_labels() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.yaml");
        let repo = tmp.path().join("repo");
        let text = format!(
            "repositories:\n  - url: {}\n    label: nas\n\
             sources:\n  - path: /data/r\n    label: r\n  - /data/docs\n  - path: /data/u\n",
            repo.display()
        );
        std::fs::write(&path, &text).unwrap();
        let repos = vykar_core::config::load_and_resolve(&path).unwrap();
        let (items, _) = crate::view_models::build_source_model_data(&repos);
        let cfg = parse(&text);
        let mut found: Vec<(String, Option<RawSource>)> = items
            .iter()
            .map(|i| (i.label.to_string(), raw_source_for(&cfg, &i.label)))
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            found,
            [
                ("docs".to_string(), Some(RawSource::PlainGroup)),
                ("r".to_string(), Some(RawSource::Rich(0))),
                ("u".to_string(), Some(RawSource::Rich(2))),
            ]
        );
        assert_eq!(raw_source_for(&cfg, "missing"), None);
    }

    #[test]
    fn raw_source_for_refuses_ambiguous_and_undecided() {
        let cfg = parse("sources:\n  - path: /a/x\n  - path: /b/x\n");
        assert_eq!(raw_source_for(&cfg, "x"), None);
        let cfg = parse("sources:\n  - path: /a/y\n    label: '${L}'\n");
        assert_eq!(raw_source_for(&cfg, "${L}"), None);
        assert_eq!(raw_source_for(&cfg, "y"), None);
    }

    #[test]
    fn raw_source_infos_show_raw_values() {
        let cfg = parse(
            "git_ignore: true\n\
             sources:\n\
             \x20 - /plain\n\
             \x20 - path: /data/r\n    label: r\n    exclude: ['*.tmp']\n    repos: [nas]\n    \
             one_file_system: true\n    xattrs:\n      enabled: false\n    hooks:\n      \
             before: echo hi\n\
             \x20 - path: /data/v\n    label: v\n    one_file_system: ${X}\n\
             \x20 - [/nested]\n",
        );
        let rows = raw_source_infos(&cfg);
        assert_eq!(rows.len(), 4);

        let r = info(&rows, "r");
        assert_eq!(r.detail_flags, "one_file_system, git_ignore");
        assert_eq!(r.target_repos, "nas");
        assert_eq!(r.target_repo_names, ["nas"]);
        assert_eq!(r.excludes, "*.tmp");
        assert_eq!(r.paths, "/data/r");
        assert!(!r.detail_hooks.is_empty());
        assert!(r.detail_retention.is_empty());

        // An Other item exists, so the plain group's label is not decided.
        let plain = rows.first().unwrap();
        assert_eq!(plain.label, "source 1");
        assert_eq!(plain.target_repos, "(all)");
        assert_eq!(plain.detail_flags, "git_ignore, xattrs");
        assert_eq!(plain.detail_paths, "/plain");

        let v = info(&rows, "v");
        assert_eq!(v.detail_flags, "one_file_system: ${X}, git_ignore, xattrs");

        let other = rows.last().unwrap();
        assert_eq!(other.label, "source 4");
        assert!(other.target_repos.is_empty());
    }

    #[test]
    fn raw_source_infos_name_undecided_labels() {
        let rows = raw_source_infos(&parse(
            "sources:\n  - path: /p\n    label: '${L}'\n  - path: '${D}/z'\n",
        ));
        let labels: Vec<&str> = rows.iter().map(|r| r.label.as_str()).collect();
        assert_eq!(labels, ["${L}", "source 2"]);
    }

    fn row(label: &str) -> SourceInfoData {
        SourceInfoData {
            label: label.into(),
            paths: SharedString::default(),
            excludes: SharedString::default(),
            target_repos: SharedString::default(),
            target_repo_names: Vec::new(),
            detail_paths: SharedString::default(),
            detail_excludes: SharedString::default(),
            detail_exclude_if_present: SharedString::default(),
            detail_flags: SharedString::default(),
            detail_hooks: SharedString::default(),
            detail_retention: SharedString::default(),
            detail_command_dumps: SharedString::default(),
        }
    }

    #[test]
    fn nav_sources_prefers_resolved() {
        let cfg = parse("sources:\n  - /a/docs\n");
        let labels = |(rows, raw): (Vec<SourceInfoData>, bool)| {
            (
                rows.iter().map(|r| r.label.to_string()).collect::<Vec<_>>(),
                raw,
            )
        };
        assert_eq!(
            labels(nav_sources(&[row("r")], Some(&cfg))),
            (vec!["r".to_string()], false)
        );
        assert_eq!(
            labels(nav_sources(&[], Some(&cfg))),
            (vec!["docs".to_string()], true)
        );
        assert_eq!(labels(nav_sources(&[], None)), (Vec::new(), false));
    }

    #[test]
    fn source_index_follows_label() {
        let labels = |l: &[&str]| l.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        assert_eq!(source_index(&labels(&["docs", "r"]), Some("r")), 1);
        // ConvertPlainSources may reorder the list; the label still finds it.
        assert_eq!(source_index(&labels(&["r", "docs"]), Some("r")), 0);
        assert_eq!(source_index(&labels(&["docs", "r"]), Some("missing")), -1);
        assert_eq!(source_index(&labels(&["docs", "r"]), None), -1);
    }
}
