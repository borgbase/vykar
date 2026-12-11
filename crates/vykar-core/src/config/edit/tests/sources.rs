//! The source edits: the rich view, `UpdateSource`, `ConvertPlainSources`
//! and `AddSource`.

use super::*;
use crate::config::{SourceEntry, minimal_config_template};

const REPO: &str = "repositories:\n  - url: /tmp/r\n    label: main\n";

/// Parse `text`; every editable rich item must yield its values.
fn view(text: &str) -> EditableConfig {
    let v = EditableConfig::parse(text).unwrap_or_else(|e| panic!("{e}\n{text}"));
    for item in &v.sources.items {
        if matches!(item.source, SourceView::Rich { .. }) && item.editability.is_editable() {
            assert!(item.values().is_some(), "{item:?}\n{text}");
        }
    }
    v
}

fn item(text: &str, index: usize) -> SourceItem {
    view(text).sources.items[index].clone()
}

fn reason(item: &SourceItem) -> ReadOnlyReason {
    match &item.editability {
        Editability::ReadOnly(r) => r.clone(),
        Editability::Editable => panic!("editable: {item:?}"),
    }
}

fn texts(v: &[RawScalar]) -> Vec<&str> {
    v.iter().map(RawScalar::text).collect()
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn update_source(index: usize, form: SourceForm) -> ConfigEdit {
    ConfigEdit::UpdateSource { index, form }
}

fn convert(label: &str, form: SourceForm) -> ConfigEdit {
    ConfigEdit::ConvertPlainSources {
        label: label.to_string(),
        form,
    }
}

fn add_source(label: &str, paths: &[&str]) -> ConfigEdit {
    ConfigEdit::AddSource(NewSource {
        label: label.to_string(),
        paths: strings(paths),
    })
}

/// The resolved sources of the first repository.
fn resolved(text: &str) -> Vec<SourceEntry> {
    let repos = load(text).unwrap_or_else(|e| panic!("{e}\n{text}"));
    repos[0].sources.clone()
}

fn by_label<'a>(sources: &'a [SourceEntry], label: &str) -> &'a SourceEntry {
    sources
        .iter()
        .find(|s| s.label == label)
        .unwrap_or_else(|| panic!("no source {label}: {sources:?}"))
}

fn labels(sources: &[SourceEntry]) -> Vec<&str> {
    sources.iter().map(|s| s.label.as_str()).collect()
}

const RICH: &str = "\
sources:
  - label: docs
    paths:
      - /a
      - /b
    exclude:
      - '*.tmp'
    exclude_if_present:
      - .nobackup
    one_file_system: true
    git_ignore: false
    xattrs:
      enabled: false
    repos:
      - main
    retention:
      keep_daily: 7
    hooks:
      before: echo hi
    command_dumps:
      - name: db.sql
        command: echo x
";

#[test]
fn rich_source_view_reads_owned_and_flags() {
    let entry = item(RICH, 0);
    let SourceView::Rich {
        label,
        paths,
        paths_key,
        exclude,
        exclude_if_present,
        one_file_system,
        git_ignore,
        xattrs,
        repos,
        has_retention,
        has_hooks,
        has_command_dumps,
    } = &entry.source
    else {
        panic!("{entry:?}");
    };
    assert_eq!(label.as_ref().unwrap().text(), "docs");
    assert_eq!(texts(paths), ["/a", "/b"]);
    assert_eq!(*paths_key, Some(PathsKey::Paths));
    assert_eq!(texts(exclude), ["*.tmp"]);
    assert_eq!(texts(exclude_if_present.as_ref().unwrap()), [".nobackup"]);
    assert_eq!(one_file_system.as_ref().unwrap().text(), "true");
    assert_eq!(git_ignore.as_ref().unwrap().text(), "false");
    assert_eq!(xattrs.as_ref().unwrap().text(), "false");
    assert_eq!(texts(repos), ["main"]);
    assert!(*has_retention && *has_hooks && *has_command_dumps);
    assert!(entry.editability.is_editable());
    assert_eq!(
        entry.values(),
        Some(SourceValues {
            label: Some("docs".into()),
            paths: strings(&["/a", "/b"]),
            exclude: strings(&["*.tmp"]),
            exclude_if_present: Some(strings(&[".nobackup"])),
            one_file_system: Some(true),
            git_ignore: Some(false),
            xattrs: Some(false),
            repos: strings(&["main"]),
        })
    );
}

#[test]
fn flow_lists_are_editable() {
    let text = "\
sources:
  - label: \"docs\"
    path: \"/home/user/documents\"
    exclude: [\"*.tmp\", \".cache/**\"]
    # exclude_if_present: [\".nobackup\", \"CACHEDIR.TAG\"]
    # one_file_system: true
    # git_ignore: false
    repos: [\"main\"]                  # Only back up to this repo (default: all)
    retention:
      keep_daily: 7
    hooks:
      before: \"echo starting docs backup\"
  - label: empty
    path: /e
    exclude_if_present: []
";
    let v = view(text);
    let docs = &v.sources.items[0];
    assert!(docs.editability.is_editable(), "{docs:?}");
    let values = docs.values().unwrap();
    assert_eq!(values.paths, ["/home/user/documents"]);
    assert_eq!(values.exclude, ["*.tmp", ".cache/**"]);
    assert_eq!(values.repos, ["main"]);
    assert_eq!(values.exclude_if_present, None);
    let SourceView::Rich { paths_key, .. } = &docs.source else {
        panic!("{docs:?}");
    };
    assert_eq!(*paths_key, Some(PathsKey::Path));
    let empty = v.sources.items[1].values().unwrap();
    assert_eq!(empty.exclude_if_present, Some(Vec::new()));
}

#[test]
fn source_read_only_cases() {
    let cases = [
        (
            "sources:\n  - &s\n    path: /a\n",
            ReadOnlyReason::AnchorOrAlias,
        ),
        (
            "repositories:\n  - url: /r\n    label: &m main\nsources:\n  - path: /a\n    repos: [*m]\n",
            ReadOnlyReason::AnchorOrAlias,
        ),
        ("sources:\n  - !!map\n    path: /a\n", ReadOnlyReason::Tag),
        ("sources:\n  - {path: /a}\n", ReadOnlyReason::FlowStyle),
        (
            "sources:\n  - path: /a\n    one_file_system: ${X}\n",
            ReadOnlyReason::Placeholder {
                field: "one_file_system",
            },
        ),
        (
            "sources:\n  - path: /a\n    git_ignore:\n",
            ReadOnlyReason::Unrepresentable {
                field: "git_ignore",
            },
        ),
        (
            "sources:\n  - label: a\n    path: /a\n    paths: [/b]\n",
            ReadOnlyReason::Unrepresentable { field: "paths" },
        ),
        (
            "sources:\n  - path: /a\n    exclude: [[a]]\n",
            ReadOnlyReason::Unrepresentable { field: "exclude" },
        ),
        (
            "sources:\n  - path: /a\n    xattrs:\n      enabled: true\n      other: 1\n",
            ReadOnlyReason::Unrepresentable { field: "xattrs" },
        ),
        (
            "sources:\n  - label: [x]\n    path: /a\n",
            ReadOnlyReason::Unrepresentable { field: "label" },
        ),
        (
            "sources:\n  - path: /a\n    xattrs:\n      enabled: ${X}\n",
            ReadOnlyReason::Placeholder { field: "xattrs" },
        ),
    ];
    for (text, expected) in cases {
        let entry = item(text, view(text).sources.items.len() - 1);
        assert_eq!(reason(&entry), expected, "{text}");
        assert_eq!(entry.values(), None, "{text}");
    }
}

#[test]
fn plain_group_editability() {
    assert!(view("sources:\n  - /a\n  - /b\n").plain_group.is_editable());
    // No plain entry is still editable; ConvertPlainSources refuses on its own.
    assert!(view(REPO).plain_group.is_editable());
    let cases = [
        (
            "repositories:\n  - url: &a /x\nsources:\n  - /a\n  - *a\n",
            ReadOnlyReason::AnchorOrAlias,
        ),
        ("sources:\n  - &a /x\n", ReadOnlyReason::AnchorOrAlias),
        ("sources:\n  -   # c\n    /a\n", ReadOnlyReason::Layout),
        ("sources: [/a]\n", ReadOnlyReason::FlowStyle),
    ];
    for (text, expected) in cases {
        assert_eq!(
            view(text).plain_group,
            Editability::ReadOnly(expected),
            "{text}"
        );
    }
}

#[test]
fn source_defaults_view() {
    let text = "\
exclude_if_present:
  - .nobackup
one_file_system: true
git_ignore: false
xattrs:
  enabled: false
sources:
  - /a
";
    let d = view(text).source_defaults;
    assert_eq!(texts(d.exclude_if_present.as_ref().unwrap()), [".nobackup"]);
    assert_eq!(d.one_file_system.unwrap().text(), "true");
    assert_eq!(d.git_ignore.unwrap().text(), "false");
    assert_eq!(d.xattrs.unwrap().text(), "false");

    let d = view(minimal_config_template()).source_defaults;
    assert!(d.exclude_if_present.is_none());
    assert!(d.one_file_system.is_none() && d.git_ignore.is_none() && d.xattrs.is_none());
}

#[test]
fn update_source_touches_only_owned_keys() {
    let before = "\
sources:
  - label: docs   # the docs
    path: /a
    one_file_system: false
    hooks:
      before: echo hi
    retention:
      keep_daily: 7
    command_dumps:
      - name: db.sql
        command: echo x
  # after the entry
";
    let after = "\
sources:
  - label: docs   # the docs
    path: /a
    one_file_system: true
    hooks:
      before: echo hi
    retention:
      keep_daily: 7
    command_dumps:
      - name: db.sql
        command: echo x
    git_ignore: true
  # after the entry
";
    let form = SourceForm {
        one_file_system: FieldEdit::Set(true),
        git_ignore: FieldEdit::Set(true),
        ..SourceForm::default()
    };
    assert_eq!(ok(before, update_source(0, form)), after);
}

#[test]
fn update_source_paths_rules() {
    let set = |paths: &[&str]| SourceForm {
        paths: FieldEdit::Set(strings(paths)),
        ..SourceForm::default()
    };
    let labelled = "sources:\n  - label: a\n    path: /a\n";
    assert_eq!(
        ok(labelled, update_source(0, set(&["/b"]))),
        "sources:\n  - label: a\n    path: /b\n"
    );
    assert_eq!(
        ok(labelled, update_source(0, set(&["/b", "/c"]))),
        "sources:\n  - label: a\n    paths:\n      - /b\n      - /c\n"
    );
    assert_eq!(
        ok(
            "sources:\n  - label: a\n    paths:\n      - /a\n",
            update_source(0, set(&["/b"]))
        ),
        "sources:\n  - label: a\n    paths:\n      - /b\n"
    );
    let dump_only = "sources:\n  - label: db\n    command_dumps:\n      - name: d.sql\n        command: echo x\n";
    assert_eq!(
        ok(dump_only, update_source(0, set(&["/a"]))),
        format!("{dump_only}    path: /a\n")
    );
    let after_dash = format!("{REPO}sources:\n  - path: /a\n    label: a\n");
    let out = ok(&after_dash, update_source(0, set(&["/b", "/c"])));
    assert_eq!(
        out,
        format!("{REPO}sources:\n  - paths:\n      - /b\n      - /c\n    label: a\n")
    );
    let sources = resolved(&out);
    assert_eq!(by_label(&sources, "a").paths, ["/b", "/c"]);
}

#[test]
fn update_source_unlabelled_needs_label_for_folder_changes() {
    let text = format!("{REPO}sources:\n  - path: /a\n");
    for paths in [&["/a", "/b"][..], &["/b"][..]] {
        let form = SourceForm {
            paths: FieldEdit::Set(strings(paths)),
            ..SourceForm::default()
        };
        assert!(
            matches!(
                apply(&text, &update_source(0, form)),
                Err(EditError::InvalidValue { field: "label", .. })
            ),
            "{paths:?}"
        );
    }
    let form = SourceForm {
        label: FieldEdit::Set("x".into()),
        paths: FieldEdit::Set(strings(&["/a", "/b"])),
        ..SourceForm::default()
    };
    let out = ok(&text, update_source(0, form));
    assert_eq!(by_label(&resolved(&out), "x").paths, ["/a", "/b"]);
}

#[test]
fn update_source_lists() {
    let before = format!(
        "{REPO}exclude_if_present:\n  - .nobackup\n\
         sources:\n  - label: a\n    path: /a\n    exclude: [\"*.tmp\"]   # flow\n    repos:\n      - main\n"
    );
    let cleared = ok(
        &before,
        update_source(
            0,
            SourceForm {
                exclude: FieldEdit::Set(Vec::new()),
                repos: FieldEdit::Set(Vec::new()),
                ..SourceForm::default()
            },
        ),
    );
    assert_eq!(
        cleared,
        format!("{REPO}exclude_if_present:\n  - .nobackup\nsources:\n  - label: a\n    path: /a\n")
    );

    let none = ok(
        &cleared,
        update_source(
            0,
            SourceForm {
                exclude_if_present: FieldEdit::Set(Vec::new()),
                ..SourceForm::default()
            },
        ),
    );
    assert_eq!(none, format!("{cleared}    exclude_if_present: []\n"));
    assert!(
        by_label(&resolved(&none), "a")
            .exclude_if_present
            .is_empty()
    );
    let inherited = ok(
        &none,
        update_source(
            0,
            SourceForm {
                exclude_if_present: FieldEdit::Remove,
                ..SourceForm::default()
            },
        ),
    );
    assert_eq!(inherited, cleared);
    assert_eq!(
        by_label(&resolved(&inherited), "a").exclude_if_present,
        [".nobackup"]
    );

    let toggled = ok(
        &before,
        update_source(
            0,
            SourceForm {
                one_file_system: FieldEdit::Set(true),
                ..SourceForm::default()
            },
        ),
    );
    assert_eq!(
        toggled,
        format!("{before}    one_file_system: true\n"),
        "a flow list left on Keep stays as written"
    );
}

#[test]
fn update_source_flow_values() {
    let flow = "\
sources:
  - label: a
    path: /a
    exclude: [
      \"*.tmp\",   # temp
      \"*.bak\",
    ]
    repos: [main]
";
    let set = |v: &[&str]| SourceForm {
        exclude: FieldEdit::Set(strings(v)),
        ..SourceForm::default()
    };
    assert_eq!(
        ok(flow, update_source(0, set(&["x"]))),
        "sources:\n  - label: a\n    path: /a\n    exclude:\n      - x\n    repos: [main]\n"
    );
    let removed = "sources:\n  - label: a\n    path: /a\n    repos: [main]\n";
    assert_eq!(ok(flow, update_source(0, set(&[]))), removed);
    let remove = SourceForm {
        exclude: FieldEdit::Remove,
        ..SourceForm::default()
    };
    assert_eq!(ok(flow, update_source(0, remove.clone())), removed);

    // An owned flow key as the first key of the item, after the dash.
    let first = "sources:\n  - exclude: [\"*.tmp\"]\n    label: a\n    path: /a\n";
    assert_eq!(
        ok(first, update_source(0, remove)),
        "sources:\n  - label: a\n    path: /a\n"
    );
    assert_eq!(
        ok(first, update_source(0, set(&["x"]))),
        "sources:\n  - exclude:\n      - x\n    label: a\n    path: /a\n"
    );
}

#[test]
fn update_source_xattrs() {
    let base = "sources:\n  - label: a\n    path: /a\n";
    let set = SourceForm {
        xattrs: FieldEdit::Set(false),
        ..SourceForm::default()
    };
    let out = ok(base, update_source(0, set));
    assert_eq!(out, format!("{base}    xattrs:\n      enabled: false\n"));
    let remove = SourceForm {
        xattrs: FieldEdit::Remove,
        ..SourceForm::default()
    };
    assert_eq!(ok(&out, update_source(0, remove.clone())), base);
    let flow = format!("{base}    xattrs: {{enabled: true}}\n");
    assert_eq!(ok(&flow, update_source(0, remove)), base);
}

#[test]
fn update_source_refusals() {
    let text = "sources:\n  - /p\n  - label: a\n    path: /a\n  - {label: f, path: /f}\n";
    let keep = SourceForm::default;
    assert_eq!(
        apply(text, &update_source(5, keep())),
        Err(EditError::IndexOutOfRange {
            list: "sources",
            index: 5
        })
    );
    assert_eq!(
        apply(text, &update_source(0, keep())),
        Err(EditError::ReadOnly {
            section: "source",
            reason: ReadOnlyReason::NotAMapping
        })
    );
    assert_eq!(
        apply(text, &update_source(2, keep())),
        Err(EditError::ReadOnly {
            section: "source",
            reason: ReadOnlyReason::FlowStyle
        })
    );
    let invalid = [
        (
            SourceForm {
                paths: FieldEdit::Remove,
                ..keep()
            },
            "paths",
        ),
        (
            SourceForm {
                paths: FieldEdit::Set(Vec::new()),
                ..keep()
            },
            "paths",
        ),
        (
            SourceForm {
                paths: FieldEdit::Set(strings(&[""])),
                ..keep()
            },
            "paths",
        ),
        (
            SourceForm {
                exclude: FieldEdit::Set(strings(&[" "])),
                ..keep()
            },
            "exclude",
        ),
        (
            SourceForm {
                label: FieldEdit::Remove,
                ..keep()
            },
            "label",
        ),
    ];
    for (form, field) in invalid {
        let result = apply(text, &update_source(1, form.clone()));
        assert!(
            matches!(result, Err(EditError::InvalidValue { field: f, .. }) if f == field),
            "{form:?}: {result:?}"
        );
    }
}

#[test]
fn convert_single_plain() {
    let head = "repositories:\n  - url: /r\n";
    let tail = "retention:\n  keep_daily: 7\n";
    let before = format!("{head}sources:\n  # mine\n  - /a   # first\n{tail}");
    assert_eq!(
        ok(&before, convert("a", SourceForm::default())),
        format!("{head}sources:\n  # mine\n  - label: a\n    path: /a\n{tail}")
    );
}

#[test]
fn convert_scattered_plain() {
    let before = format!(
        "{REPO}\
exclude_if_present:
  - .nobackup
one_file_system: true
git_ignore: true
xattrs:
  enabled: false
sources:
  - /a
  # between
  - label: r
    path: /r
  - /b
"
    );
    let out = ok(&before, convert("default", SourceForm::default()));
    assert!(
        out.ends_with(
            "sources:\n  - label: default\n    paths:\n      - /a\n      - /b\n  # between\n  - label: r\n    path: /r\n"
        ),
        "{out}"
    );
    let (old, new) = (resolved(&before), resolved(&out));
    assert_eq!(labels(&old), ["default", "r"]);
    assert_eq!(labels(&new), ["default", "r"]);
    for label in ["default", "r"] {
        let (a, b) = (by_label(&old, label), by_label(&new, label));
        assert_eq!(a.paths, b.paths, "{label}");
        assert_eq!(a.exclude_if_present, b.exclude_if_present, "{label}");
        assert_eq!(a.one_file_system, b.one_file_system, "{label}");
        assert_eq!(a.git_ignore, b.git_ignore, "{label}");
        assert_eq!(a.xattrs_enabled, b.xattrs_enabled, "{label}");
    }
    let default = by_label(&new, "default");
    assert_eq!(default.exclude_if_present, [".nobackup"]);
    assert!(default.one_file_system && default.git_ignore && !default.xattrs_enabled);
}

/// The plain group resolves first; once converted, it keeps the first plain
/// item's raw position.
#[test]
fn convert_moves_the_group_to_its_raw_position() {
    let before = format!("{REPO}sources:\n  - label: r\n    path: /r\n  - /a\n");
    let out = ok(&before, convert("a", SourceForm::default()));
    assert_eq!(labels(&resolved(&before)), ["a", "r"]);
    assert_eq!(labels(&resolved(&out)), ["r", "a"]);
}

#[test]
fn convert_with_form() {
    let form = SourceForm {
        paths: FieldEdit::Set(strings(&["/c"])),
        one_file_system: FieldEdit::Set(true),
        repos: FieldEdit::Set(strings(&["main"])),
        ..SourceForm::default()
    };
    assert_eq!(
        ok("sources:\n  - /a\n", convert("a", form)),
        "sources:\n  - label: a\n    path: /c\n    one_file_system: true\n    repos:\n      - main\n"
    );
}

#[test]
fn convert_refusals() {
    assert!(matches!(
        apply(
            "sources:\n  - label: r\n    path: /r\n",
            &convert("a", SourceForm::default())
        ),
        Err(EditError::InvalidValue {
            field: "sources",
            ..
        })
    ));
    let plain = "sources:\n  - /a\n";
    let pinned = SourceForm {
        label: FieldEdit::Set("b".into()),
        ..SourceForm::default()
    };
    assert_eq!(
        apply(plain, &convert("a", pinned)),
        Err(EditError::InvalidValue {
            field: "label",
            problem: "is set by the conversion"
        })
    );
    assert_eq!(
        apply(plain, &convert(" ", SourceForm::default())),
        Err(EditError::InvalidValue {
            field: "label",
            problem: "must not be empty"
        })
    );
    assert_eq!(
        apply(
            "repositories:\n  - url: &a /x\nsources:\n  - /a\n  - *a\n",
            &convert("a", SourceForm::default())
        ),
        Err(EditError::ReadOnly {
            section: "sources",
            reason: ReadOnlyReason::AnchorOrAlias
        })
    );
}

#[test]
fn source_edits_keep_crlf() {
    let before = "sources:\r\n  - /a\r\n  - label: r\r\n    path: /r\r\n  - /b\r\n";
    let converted = ok(before, convert("default", SourceForm::default()));
    let updated = ok(
        before,
        update_source(
            1,
            SourceForm {
                git_ignore: FieldEdit::Set(true),
                exclude: FieldEdit::Set(strings(&["x"])),
                ..SourceForm::default()
            },
        ),
    );
    for out in [converted, updated] {
        assert!(!out.replace("\r\n", "").contains('\n'), "{out:?}");
        assert!(out.ends_with("\r\n"), "{out:?}");
    }
}

#[test]
fn add_source_shapes() {
    let template = minimal_config_template();
    let out = ok(template, add_source("docs", &["/d"]));
    assert!(out.starts_with(template), "{out}");
    assert!(
        out.ends_with("sources:\n  - label: docs\n    path: /d\n"),
        "{out}"
    );

    let plain = "sources:\n  - /a\n";
    assert_eq!(
        ok(plain, add_source("docs", &["/d"])),
        "sources:\n  - /a\n  - label: docs\n    path: /d\n"
    );
    assert_eq!(
        ok(plain, add_source("docs", &["/d", "/e"])),
        "sources:\n  - /a\n  - label: docs\n    paths:\n      - /d\n      - /e\n"
    );
    assert_eq!(
        ok(plain, add_source("yes", &["/d"])),
        "sources:\n  - /a\n  - label: 'yes'\n    path: /d\n"
    );

    let out = ok(&format!("{REPO}{plain}"), add_source("yes", &["/d", "/e"]));
    let sources = resolved(&out);
    assert_eq!(labels(&sources), ["a", "yes"]);
    assert_eq!(by_label(&sources, "yes").paths, ["/d", "/e"]);
}

#[test]
fn add_source_refusals() {
    for (edit, field) in [
        (add_source(" ", &["/d"]), "label"),
        (add_source("docs", &[]), "paths"),
        (add_source("docs", &["/d", ""]), "paths"),
    ] {
        let result = apply("sources:\n  - /a\n", &edit);
        assert!(
            matches!(result, Err(EditError::InvalidValue { field: f, .. }) if f == field),
            "{edit:?}: {result:?}"
        );
    }
    assert!(matches!(
        apply("sources: [/a]\n", &add_source("docs", &["/d"])),
        Err(EditError::ReadOnly { .. })
    ));
}
