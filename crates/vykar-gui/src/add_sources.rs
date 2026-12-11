//! The Add source step: the new source's name (default and checks), the
//! duplicate-folder check and the pending-source lines (pure, also used by
//! the worker), plus the UI glue that drives the setup shell's sources step.

use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use vykar_core::config::edit::{Editability, EditableConfig, NewSource, SourceView};
use vykar_core::config::{ResolvedRepo, contains_placeholder, expand_tilde, label_from_path};

use crate::{FormState, MainWindow, SetupStep};
use crate::{source_page, ui_state};

pub(crate) const NO_FOLDER: &str = "Choose at least one folder.";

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

/// Refusal for the folders of a new source, or Ok. Checks: the list is not
/// empty, no path is empty after trimming, no path appears twice in `new`,
/// and no path equals an existing source path. Existing paths are the raw
/// plain entries of `cfg`, the raw paths of its rich entries (those without a
/// placeholder that `as_text` reads) and every path of every resolved source
/// of `repos`. Paths are
/// compared after expand_tilde and trimming trailing '/' and '\' (a path
/// that is only separators is kept as is).
pub(crate) fn check_new_sources(
    cfg: Option<&EditableConfig>,
    repos: &[ResolvedRepo],
    new: &[String],
) -> Result<(), String> {
    if new.is_empty() {
        return Err(NO_FOLDER.into());
    }
    if new.iter().any(|p| p.trim().is_empty()) {
        return Err("A folder path is empty.".into());
    }
    let mut seen: Vec<String> = cfg
        .map(plain_paths)
        .unwrap_or_default()
        .iter()
        .map(|p| comparable(p))
        .chain(cfg.map(rich_paths).unwrap_or_default())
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

/// The raw paths of the rich entries, as comparable; values with a
/// placeholder or that `as_text` refuses are skipped.
fn rich_paths(cfg: &EditableConfig) -> Vec<String> {
    cfg.sources
        .items
        .iter()
        .filter_map(|item| match &item.source {
            SourceView::Rich { paths, .. } => Some(paths),
            _ => None,
        })
        .flatten()
        .filter(|p| !p.has_placeholder())
        .filter_map(|p| p.as_text().map(comparable))
        .collect()
}

/// The default name of a source whose first folder is `first`: its folder
/// name after `~` expansion.
pub(crate) fn default_label(first: &str) -> String {
    label_from_path(&expand_tilde(first))
}

/// The name after the first folder changed from `old_first` to `new_first`:
/// the default of `new_first` ("" for none) while `current` is blank or still
/// the default of `old_first`; None keeps what the user typed.
pub(crate) fn follow_first_folder(
    current: &str,
    old_first: Option<&str>,
    new_first: Option<&str>,
) -> Option<String> {
    let old_default = old_first.map(default_label).unwrap_or_default();
    (current.trim().is_empty() || current == old_default)
        .then(|| new_first.map(default_label).unwrap_or_default())
}

/// Labels a new source must not take: the resolved labels plus the labels
/// the raw entries derive (source_page::raw_sources). Without a repository
/// nothing resolves, and core does not check source labels then.
pub(crate) fn existing_labels(resolved: &[String], cfg: Option<&EditableConfig>) -> Vec<String> {
    let mut out = resolved.to_vec();
    if let Some(cfg) = cfg {
        for label in source_page::raw_sources(cfg)
            .into_iter()
            .filter_map(|e| e.label)
        {
            if !out.contains(&label) {
                out.push(label);
            }
        }
    }
    out
}

/// Trimmed, non-empty, no `${` placeholder, not in `existing` (exact match,
/// as core compares labels). Ok is the trimmed label.
pub(crate) fn check_source_label(label: &str, existing: &[String]) -> Result<String, String> {
    let label = label.trim();
    if label.is_empty() {
        return Err("Enter a name for the source.".into());
    }
    if contains_placeholder(label) {
        return Err(crate::add_repository::placeholder_refusal("name"));
    }
    if existing.iter().any(|l| l == label) {
        return Err(format!("A source named {label} already exists."));
    }
    Ok(label.to_string())
}

/// The source the step saves: at least one folder and a valid name.
pub(crate) fn new_source(
    label: &str,
    paths: Vec<String>,
    existing: &[String],
) -> Result<NewSource, String> {
    if paths.is_empty() {
        return Err(NO_FOLDER.into());
    }
    let label = check_source_label(label, existing)?;
    Ok(NewSource { label, paths })
}

/// The worker's check of an Add source request: the folders as
/// check_new_sources, then the name against the resolved labels of `repos`
/// and the raw labels of `cfg`.
pub(crate) fn check_add_source(
    cfg: Option<&EditableConfig>,
    repos: &[ResolvedRepo],
    new: &NewSource,
) -> Result<(), String> {
    check_new_sources(cfg, repos, &new.paths)?;
    let resolved: Vec<String> = repos
        .iter()
        .flat_map(|r| &r.sources)
        .map(|s| s.label.clone())
        .collect();
    check_source_label(&new.label, &existing_labels(&resolved, cfg)).map(|_| ())
}

/// One display line per raw `sources` item: a plain entry's path text, a rich
/// entry's label text or derived label (source_page::rich_label, as the
/// sidebar names it), or "source N" (1-based) when neither is decided.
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
            _ => {
                source_page::rich_label(&item.source).unwrap_or_else(|| format!("source {}", i + 1))
            }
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

/// Clear the step state: list, name, error, saving, picking.
pub(crate) fn reset(ui: &MainWindow) {
    ui_state::with_new_sources(Vec::clear);
    publish_list(ui);
    let g = ui.global::<FormState>();
    g.set_src_label(SharedString::default());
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

/// Close the shell and clear the step state (list, name, error, saving, picking).
pub(crate) fn close(ui: &MainWindow) {
    reset(ui);
    ui.set_setup_active(false);
}

/// Append a picked folder (ignored when empty or already in the list) and
/// let the name follow the first folder.
pub(crate) fn add_folder(ui: &MainWindow, path: String) {
    if path.is_empty() {
        return;
    }
    let change = ui_state::with_new_sources(|v| {
        if v.contains(&path) {
            None
        } else {
            let old_first = v.first().cloned();
            v.push(path);
            Some((old_first, v.first().cloned()))
        }
    });
    if let Some((old_first, new_first)) = change {
        publish_list(ui);
        update_label(ui, old_first, new_first);
    }
}

pub(crate) fn remove_folder(ui: &MainWindow, index: i32) {
    let Ok(index) = usize::try_from(index) else {
        return;
    };
    let change = ui_state::with_new_sources(|v| {
        (index < v.len()).then(|| {
            let old_first = v.first().cloned();
            v.remove(index);
            (old_first, v.first().cloned())
        })
    });
    if let Some((old_first, new_first)) = change {
        publish_list(ui);
        update_label(ui, old_first, new_first);
    }
}

/// Let the name follow the first folder (follow_first_folder).
fn update_label(ui: &MainWindow, old_first: Option<String>, new_first: Option<String>) {
    let g = ui.global::<FormState>();
    if let Some(label) = follow_first_folder(
        &g.get_src_label(),
        old_first.as_deref(),
        new_first.as_deref(),
    ) {
        g.set_src_label(label.into());
    }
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

    #[test]
    fn default_label_is_the_folder_name() {
        assert_eq!(default_label("/a/docs"), "docs");
        assert_eq!(default_label("/a/docs/"), "docs");
        let home = label_from_path(&expand_tilde("~"));
        assert_ne!(home, "~");
        assert_eq!(default_label("~"), home);
    }

    #[test]
    fn name_follows_the_first_folder_until_typed() {
        assert_eq!(
            follow_first_folder("", None, Some("/a/docs")),
            Some("docs".into())
        );
        assert_eq!(
            follow_first_folder("docs", Some("/a/docs"), Some("/b/pics")),
            Some("pics".into())
        );
        assert_eq!(
            follow_first_folder("docs", Some("/a/docs"), None),
            Some(String::new())
        );
        assert_eq!(
            follow_first_folder("mine", Some("/a/docs"), Some("/b")),
            None
        );
        assert_eq!(
            follow_first_folder("  ", Some("/a/docs"), Some("/a/docs")),
            Some("docs".into())
        );
    }

    #[test]
    fn source_label_rules() {
        let docs = strings(&["docs"]);
        assert_eq!(
            check_source_label(" ", &docs),
            Err("Enter a name for the source.".into())
        );
        assert_eq!(
            check_source_label("${X}", &docs),
            Err(crate::add_repository::placeholder_refusal("name"))
        );
        let taken = Err("A source named docs already exists.".into());
        assert_eq!(check_source_label("docs", &docs), taken);
        assert_eq!(check_source_label(" docs ", &docs), taken);
        assert_eq!(check_source_label(" Docs ", &docs), Ok("Docs".into()));
    }

    #[test]
    fn existing_labels_union() {
        let cfg = parse("sources:\n  - /a/docs\n  - path: /r\n    label: r\n");
        assert_eq!(existing_labels(&strings(&["r"]), Some(&cfg)), ["r", "docs"]);
        let cfg = parse("sources:\n  - /a\n  - /b\n");
        assert!(existing_labels(&[], Some(&cfg)).contains(&"default".to_string()));
        let cfg = parse("sources:\n  - path: /x/y\n");
        assert_eq!(existing_labels(&[], Some(&cfg)), ["y"]);
        let cfg = parse("sources:\n  - path: /x/y\n    label: ${L}\n");
        assert!(existing_labels(&[], Some(&cfg)).is_empty());
        assert_eq!(existing_labels(&strings(&["r"]), None), ["r"]);
    }

    #[test]
    fn new_source_checks() {
        assert_eq!(new_source(" ", Vec::new(), &[]), Err(NO_FOLDER.into()));
        assert_eq!(
            new_source(" docs ", strings(&["/a"]), &[]),
            Ok(NewSource {
                label: "docs".into(),
                paths: strings(&["/a"]),
            })
        );
    }

    #[test]
    fn check_add_source_refusals() {
        let cfg = parse("sources:\n  - path: /x\n    label: docs\n");
        let new = |label: &str, path: &str| NewSource {
            label: label.into(),
            paths: strings(&[path]),
        };
        assert_eq!(
            check_add_source(Some(&cfg), &[], &new("docs", "/y")),
            Err("A source named docs already exists.".into())
        );
        assert_eq!(
            check_add_source(Some(&cfg), &[], &new("new", "/x/")),
            Err("/x/ is already a source.".into())
        );
        assert_eq!(check_add_source(Some(&cfg), &[], &new("new", "/y")), Ok(()));

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.yaml");
        std::fs::write(
            &path,
            "repositories:\n  - url: /r/repo\n    label: nas\n\
             sources:\n  - path: /data/x\n    label: x\n",
        )
        .unwrap();
        let repos = vykar_core::config::load_and_resolve(&path).unwrap();
        assert_eq!(
            check_add_source(None, &repos, &new("x", "/data/y")),
            Err("A source named x already exists.".into())
        );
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
        let cfg = parse(
            "sources:\n  - /a\n  - path: /r\n    label: r\n  - path: /u\n  - path: '${D}/z'\n  - path: /w\n    label: ~\n",
        );
        assert_eq!(
            pending_source_lines(&cfg),
            ["/a", "r", "u", "source 4", "w"]
        );
        // Rich items carry the sidebar's names (the first raw row is the plain group).
        let sidebar: Vec<String> = crate::source_page::raw_source_infos(&cfg)
            .iter()
            .skip(1)
            .map(|r| r.label.to_string())
            .collect();
        assert_eq!(sidebar, ["r", "u", "source 4", "w"]);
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
