//! The Add source step: label notes, the duplicate-folder check and the
//! pending-source lines (pure, also used by the worker), plus the UI glue
//! that drives the setup shell's sources step.

use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use vykar_core::config::edit::{Editability, EditableConfig, SourceView};
use vykar_core::config::{ResolvedRepo, expand_tilde, label_from_path};

use crate::ui_state;
use crate::{FormState, MainWindow, SetupStep};

/// What adding plain paths does to source labels (core groups all plain
/// entries into one source: one path is labelled by its folder, two or more
/// are "default").
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LabelNote {
    None,
    /// The one existing plain source, labelled `old`, becomes part of "default".
    Merges {
        old: String,
    },
    /// No plain source exists and two or more folders are added.
    FormsDefault,
}

impl LabelNote {
    /// The sentence for the step ("" for None).
    pub(crate) fn text(&self) -> String {
        match self {
            Self::None => String::new(),
            Self::Merges { old } => format!(
                "The source \"{old}\" and the new folders become one source named \"default\". \
                 Existing snapshots keep the label \"{old}\", and retention treats \"{old}\" \
                 and \"default\" as separate sources."
            ),
            Self::FormsDefault => "The new folders form one source named \"default\".".into(),
        }
    }

    /// True for Merges (shown as a warning).
    pub(crate) fn is_warning(&self) -> bool {
        matches!(self, Self::Merges { .. })
    }
}

/// Raw texts of the plain entries of `sources`, in order.
pub(crate) fn plain_paths(cfg: &EditableConfig) -> Vec<String> {
    cfg.sources
        .items
        .iter()
        .filter_map(|item| match &item.source {
            SourceView::Plain { path } => Some(path.text().to_string()),
            _ => None,
        })
        .collect()
}

/// The label rule. `existing_plain`: raw plain entries; `added`: number of new folders.
pub(crate) fn label_note(existing_plain: &[String], added: usize) -> LabelNote {
    match (existing_plain, added) {
        (_, 0) => LabelNote::None,
        ([only], _) => {
            let old = label_from_path(&expand_tilde(only));
            if old == "default" {
                LabelNote::None
            } else {
                LabelNote::Merges { old }
            }
        }
        ([], n) if n >= 2 => LabelNote::FormsDefault,
        _ => LabelNote::None,
    }
}

/// `path` with `~` expanded and trailing separators trimmed; a path that is
/// only separators is kept as is.
pub(crate) fn comparable(path: &str) -> String {
    let expanded = expand_tilde(path);
    let trimmed = expanded.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        expanded
    } else {
        trimmed.to_string()
    }
}

/// Refusal for an AddSources edit, or Ok. Checks: the list is not empty, no
/// path is empty after trimming, no path appears twice in `new`, and no path
/// equals an existing source path. Existing paths are the raw plain entries of
/// `cfg` and every path of every resolved source of `repos`. Paths are
/// compared after expand_tilde and trimming trailing '/' and '\' (a path
/// that is only separators is kept as is).
pub(crate) fn check_new_sources(
    cfg: Option<&EditableConfig>,
    repos: &[ResolvedRepo],
    new: &[String],
) -> Result<(), String> {
    if new.is_empty() {
        return Err("Choose at least one folder.".into());
    }
    if new.iter().any(|p| p.trim().is_empty()) {
        return Err("A folder path is empty.".into());
    }
    let mut seen: Vec<String> = cfg
        .map(plain_paths)
        .unwrap_or_default()
        .iter()
        .map(|p| comparable(p))
        .chain(
            repos
                .iter()
                .flat_map(|r| &r.sources)
                .flat_map(|s| &s.paths)
                .map(|p| comparable(p)),
        )
        .collect();
    for path in new {
        let key = comparable(path);
        if seen.contains(&key) {
            return Err(format!("{path} is already a source."));
        }
        seen.push(key);
    }
    Ok(())
}

/// One display line per raw `sources` item: a plain entry's path text, a rich
/// entry's label text, or "source N" (1-based) for an unlabelled rich entry or Other.
pub(crate) fn pending_source_lines(cfg: &EditableConfig) -> Vec<String> {
    cfg.sources
        .items
        .iter()
        .enumerate()
        .map(|(i, item)| match &item.source {
            SourceView::Plain { path } => path.text().to_string(),
            SourceView::Rich {
                label: Some(label), ..
            } if label.as_text().is_some() => label.text().to_string(),
            _ => format!("source {}", i + 1),
        })
        .collect()
}

/// The read-only sentence for adding sources ("" when editable).
pub(crate) fn sources_readonly(cfg: &EditableConfig) -> String {
    match &cfg.sources.editability {
        Editability::ReadOnly(reason) => {
            crate::config_forms::read_only_sentence(&reason.to_string())
        }
        Editability::Editable => String::new(),
    }
}

pub(crate) fn string_model(items: Vec<String>) -> ModelRc<SharedString> {
    ModelRc::new(VecModel::from(
        items
            .into_iter()
            .map(SharedString::from)
            .collect::<Vec<_>>(),
    ))
}

/// Seed sources_readonly and sources_pending from a ConfigForms config.
pub(crate) fn seed_forms(g: &FormState<'_>, config: &Result<EditableConfig, String>) {
    match config {
        Ok(cfg) => {
            g.set_sources_readonly(sources_readonly(cfg).into());
            g.set_sources_pending(string_model(pending_source_lines(cfg)));
        }
        Err(_) => {
            g.set_sources_readonly(SharedString::default());
            g.set_sources_pending(string_model(Vec::new()));
        }
    }
}

/// Republish the folder list as FormState.src_new.
fn publish_list(ui: &MainWindow) {
    let list = ui_state::with_new_sources(|v| v.clone());
    ui.global::<FormState>().set_src_new(string_model(list));
}

/// Clear the step state: list, note, error, saving, picking.
pub(crate) fn reset(ui: &MainWindow) {
    ui_state::with_new_sources(Vec::clear);
    publish_list(ui);
    let g = ui.global::<FormState>();
    g.set_src_note(SharedString::default());
    g.set_src_note_warning(false);
    g.set_src_error(SharedString::default());
    g.set_src_saving(false);
    g.set_src_picking(false);
}

/// Open the setup shell on the sources step with an empty list.
pub(crate) fn open(ui: &MainWindow) {
    reset(ui);
    ui.set_setup_step(SetupStep::Sources);
    ui.set_setup_active(true);
}

/// Close the shell and clear the step state (list, note, error, saving, picking).
pub(crate) fn close(ui: &MainWindow) {
    reset(ui);
    ui.set_setup_active(false);
}

/// Append a picked folder (ignored when empty or already in the list) and refresh the note.
pub(crate) fn add_folder(ui: &MainWindow, path: String) {
    if path.is_empty() {
        return;
    }
    let added = ui_state::with_new_sources(|v| {
        if v.contains(&path) {
            false
        } else {
            v.push(path);
            true
        }
    });
    if added {
        publish_list(ui);
        refresh_note(ui);
    }
}

pub(crate) fn remove_folder(ui: &MainWindow, index: i32) {
    let Ok(index) = usize::try_from(index) else {
        return;
    };
    let removed = ui_state::with_new_sources(|v| {
        if index < v.len() {
            v.remove(index);
            true
        } else {
            false
        }
    });
    if removed {
        publish_list(ui);
        refresh_note(ui);
    }
}

/// Recompute src_note / src_note_warning from the cached ConfigForms and the list.
pub(crate) fn refresh_note(ui: &MainWindow) {
    let existing = ui_state::with_config_forms(|forms| {
        forms
            .and_then(|f| f.config.as_ref().ok())
            .map(plain_paths)
            .unwrap_or_default()
    });
    let added = ui_state::with_new_sources(|v| v.len());
    let note = label_note(&existing, added);
    let g = ui.global::<FormState>();
    g.set_src_note(note.text().into());
    g.set_src_note_warning(note.is_warning());
}

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_core::config::edit::ReadOnlyReason;

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn merges(old: &str) -> LabelNote {
        LabelNote::Merges { old: old.into() }
    }

    #[test]
    fn label_note_cases() {
        let cases: [(&[&str], usize, LabelNote); 8] = [
            (&["/a/docs"], 1, merges("docs")),
            (&["/a/docs"], 3, merges("docs")),
            (&["/x/default"], 1, LabelNote::None),
            (&[], 1, LabelNote::None),
            (&[], 2, LabelNote::FormsDefault),
            (&["/a", "/b"], 1, LabelNote::None),
            (&["/a"], 0, LabelNote::None),
            (&[], 0, LabelNote::None),
        ];
        for (existing, added, expected) in cases {
            assert_eq!(
                label_note(&strings(existing), added),
                expected,
                "{existing:?} + {added}"
            );
        }
    }

    #[test]
    fn label_note_from_raw_view() {
        let cfg = parse("sources:\n  - path: /r\n    label: r\n");
        let plain = plain_paths(&cfg);
        assert!(plain.is_empty());
        assert_eq!(label_note(&plain, 1), LabelNote::None);
        assert_eq!(label_note(&plain, 2), LabelNote::FormsDefault);

        let cfg = parse("sources:\n  - /a/docs\n  - path: /r\n    label: r\n");
        let plain = plain_paths(&cfg);
        assert_eq!(plain, ["/a/docs"]);
        assert_eq!(label_note(&plain, 1), merges("docs"));
    }

    #[test]
    fn note_texts() {
        assert_eq!(
            merges("docs").text(),
            "The source \"docs\" and the new folders become one source named \"default\". \
             Existing snapshots keep the label \"docs\", and retention treats \"docs\" and \
             \"default\" as separate sources."
        );
        assert_eq!(
            LabelNote::FormsDefault.text(),
            "The new folders form one source named \"default\"."
        );
        assert_eq!(LabelNote::None.text(), "");
        assert!(merges("docs").is_warning());
        assert!(!LabelNote::FormsDefault.is_warning());
        assert!(!LabelNote::None.is_warning());
    }

    #[test]
    fn tilde_label() {
        let expected = label_from_path(&expand_tilde("~"));
        assert_ne!(expected, "~");
        assert_eq!(label_note(&strings(&["~"]), 1), merges(&expected));
    }

    #[test]
    fn check_new_sources_refusals() {
        let check = |raw: &str, new: &[&str]| {
            let cfg = (!raw.is_empty()).then(|| parse(raw));
            check_new_sources(cfg.as_ref(), &[], &strings(new))
        };
        assert_eq!(check("", &[]), Err("Choose at least one folder.".into()));
        assert_eq!(check("", &[""]), Err("A folder path is empty.".into()));
        assert_eq!(check("", &["  "]), Err("A folder path is empty.".into()));
        assert_eq!(
            check("", &["/a", "/a"]),
            Err("/a is already a source.".into())
        );
        assert_eq!(
            check("sources:\n  - /a\n", &["/a/"]),
            Err("/a/ is already a source.".into())
        );
        assert_eq!(
            check("sources:\n  - /a/\n", &["/a"]),
            Err("/a is already a source.".into())
        );
        assert_eq!(
            check("sources:\n  - ~/x/\n", &["~/x"]),
            Err("~/x is already a source.".into())
        );
        assert_eq!(check("sources:\n  - /a\n", &["/b"]), Ok(()));
        assert_eq!(
            check("sources:\n  - /\n", &["/"]),
            Err("/ is already a source.".into())
        );
    }

    #[test]
    fn check_new_sources_uses_resolved_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.yaml");
        let text = "repositories:\n  - url: /r/repo\n    label: nas\n\
                    sources:\n  - path: /data/x\n    label: x\n";
        std::fs::write(&path, text).unwrap();
        let repos = vykar_core::config::load_and_resolve(&path).unwrap();
        let cfg = parse(text);
        assert!(plain_paths(&cfg).is_empty());
        assert_eq!(
            check_new_sources(Some(&cfg), &repos, &strings(&["/data/x"])),
            Err("/data/x is already a source.".into())
        );
        assert_eq!(
            check_new_sources(Some(&cfg), &repos, &strings(&["/data/y"])),
            Ok(())
        );
    }

    #[test]
    fn pending_lines() {
        let cfg = parse("sources:\n  - /a\n  - path: /r\n    label: r\n  - path: /u\n");
        assert_eq!(pending_source_lines(&cfg), ["/a", "r", "source 3"]);
    }

    #[test]
    fn sources_readonly_sentence() {
        assert_eq!(
            sources_readonly(&parse("sources: [/a]\n")),
            crate::config_forms::read_only_sentence(&ReadOnlyReason::FlowStyle.to_string())
        );
        assert_eq!(sources_readonly(&parse("sources:\n  - /a\n")), "");
        assert_eq!(sources_readonly(&parse("")), "");
    }
}
