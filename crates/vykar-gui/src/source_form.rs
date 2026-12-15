//! The source page's form: seeding from the raw config view, the
//! repository checkboxes, and building the edit on Save. Pure except the UI
//! glue at the bottom.

use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};
use vykar_core::config::contains_placeholder;
use vykar_core::config::edit::{
    ConfigEdit, Editability, EditableConfig, FieldEdit, RawScalar, ReadOnlyReason,
    SourceDefaultsView, SourceForm, SourceView,
};

use crate::add_sources::{comparable, string_model};
use crate::config_forms::read_only_sentence;
use crate::defaults::{BUILTIN_GIT_IGNORE, BUILTIN_ONE_FILE_SYSTEM, BUILTIN_XATTRS};
use crate::source_page::{RawSource, raw_source_for};
use crate::ui_state;
use crate::{FormState, MainWindow, Page, SourceFormValues, SourceRepoChoice};

pub(crate) const NO_SELECTION: &str = "No source is selected.";
pub(crate) const SELECTION_CHANGED: &str =
    "The selection changed; check the values and save again.";
const UNAVAILABLE: &str = "The configuration is not available.";
const UNMATCHED: &str = "its entry in the configuration file cannot be identified \
    (its label or first folder uses ${...}, or two entries have the same name)";
const SEVERAL_PLAIN: &str = "This source is made of several plain folder entries; \
    remove them in the Configuration editor. Saving any change here first turns them into one entry, \
    which can then be removed.";
const NO_FOLDERS: &str = "Keep at least one folder.";
const AT_LEAST_ONE_REPO: &str = "At least one repository must stay selected.";
const REPOS_PLACEHOLDER: &str = "a repository label or a repos entry uses ${...}";
const REPOS_UNREADABLE: &str = "a repository label cannot be read here";
const REPOS_DUPLICATE: &str = "two repositories have the same label";
const ALL_REPOS: &str = "Includes repositories added later.";
const SOME_REPOS: &str = "Excludes repositories added later.";
const NO_REPOS: &str = "No repositories yet. Future repositories are included.";
const UNLABELLED_NOTE: &str = "No label: backs up this source only when all \
    repositories are selected. Add a label in the Configuration editor to choose it on its own.";
const UNKNOWN_NOTE: &str = "Not in the configuration.";

/// What Save edits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    /// The plain entries; Save converts them to one entry with this label
    /// (the selected label, which `raw_source_for` matched to the group).
    PlainGroup { label: String },
    /// A rich entry at raw index `index`. `pin_label`: the selected label
    /// when the entry has no label key; sent with any folder change.
    Rich {
        index: usize,
        pin_label: Option<String>,
    },
}

/// The list fields of the form (raw texts, placeholders verbatim).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Lists {
    pub folders: Vec<String>,
    pub exclude: Vec<String>,
    /// The source's own exclude_if_present, or a copy of the global list
    /// while it inherits (the starting point for a custom list).
    pub eip: Vec<String>,
}

/// The option selections and marker-list inheritance; mirrors the Slint struct SourceFormValues.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Toggles {
    pub one_file_system: i32,
    pub git_ignore: i32,
    pub xattrs: i32,
    pub eip_inherit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RepoChoice {
    /// Shown text: the label, else the URL text, else "repository N".
    pub name: String,
    /// What `repos` holds for it; None for an unlabelled repository.
    pub label: Option<String>,
    /// Named in `repos` but not a configured repository's label.
    pub unknown: bool,
}

impl RepoChoice {
    /// Can be named in `repos` (labelled or unknown).
    fn selectable(&self) -> bool {
        self.label.is_some()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RepoBlock {
    /// Configured repositories in raw order, then unknown names in `repos` order.
    pub choices: Vec<RepoChoice>,
    /// Per choice, the checkbox state in selected mode:
    /// the seeded list, or every labelled repository when the seed was all.
    /// Always false for an unlabelled repository.
    pub seed_checked: Vec<bool>,
    /// The entry had no (or an empty) `repos`.
    pub seed_all: bool,
    /// The raw `repos` texts as seeded.
    pub seed_repos: Vec<String>,
    /// "" or the read-only sentence; read-only means `repos` is always Keep.
    pub readonly: String,
}

/// Display-only seed values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PageInfo {
    /// Plain group: what Save does; "" otherwise.
    pub convert_note: String,
    /// Raw label text, "" when the entry has no label key.
    pub label_text: String,
    /// "" or the read-only sentence for the three option checkboxes.
    pub options_readonly: String,
    /// First menu item shows the inherited value.
    pub ofs_note: String,
    pub gi_note: String,
    pub xattrs_note: String,
    /// "a, b" or "No markers".
    pub eip_global: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceSeed {
    pub target: Target,
    pub lists: Lists,
    pub toggles: Toggles,
    pub repos: RepoBlock,
    pub page: PageInfo,
}

/// What "Remove source" removes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Removal {
    /// Raw index for `RemoveSource`.
    pub index: usize,
    /// The entry has its own retention rules (the confirmation says so).
    pub has_retention: bool,
}

/// Outcome of seeding for one label. `remove`: what Remove source removes,
/// or the sentence why the source cannot be removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Seeded {
    /// No ConfigForms yet, or it failed to parse.
    Unavailable,
    /// Not editable here (unmatched label, read-only entry).
    ReadOnly {
        sentence: String,
        remove: Result<Removal, String>,
    },
    Found {
        seed: Box<SourceSeed>,
        remove: Result<Removal, String>,
    },
}

fn sentence(reason: &ReadOnlyReason) -> String {
    read_only_sentence(&reason.to_string())
}

fn unmatched() -> Seeded {
    Seeded::ReadOnly {
        sentence: read_only_sentence(UNMATCHED),
        remove: Err(read_only_sentence(UNMATCHED)),
    }
}

/// Toggles and the exclude_if_present list a source inherits.
struct Inherited {
    one_file_system: Option<bool>,
    git_ignore: Option<bool>,
    xattrs: Option<bool>,
    eip: Vec<String>,
    eip_global: String,
}

/// A top-level toggle: absent is the built-in default, `None` when the
/// value cannot be read (placeholder, not a bool).
fn inherited_flag(raw: Option<&RawScalar>, default: bool) -> Option<bool> {
    match raw {
        None => Some(default),
        Some(r) => r.as_bool(),
    }
}

fn inherited(defaults: &SourceDefaultsView) -> Inherited {
    let eip: Vec<String> = defaults
        .exclude_if_present
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|r| r.text().to_string())
        .collect();
    let eip_global = if eip.is_empty() {
        "No markers".to_string()
    } else {
        eip.join(", ")
    };
    Inherited {
        one_file_system: inherited_flag(defaults.one_file_system.as_ref(), BUILTIN_ONE_FILE_SYSTEM),
        git_ignore: inherited_flag(defaults.git_ignore.as_ref(), BUILTIN_GIT_IGNORE),
        xattrs: inherited_flag(defaults.xattrs.as_ref(), BUILTIN_XATTRS),
        eip,
        eip_global,
    }
}

/// Both summaries use compact labels. Global values supply all three
/// choices, while the custom summary omits inherited choices (index 0).
pub(crate) fn options_summary(values: &SourceFormValues) -> String {
    [
        ("One file system", values.one_file_system),
        (".gitignore", values.git_ignore),
        ("Extended attributes", values.xattrs),
    ]
    .into_iter()
    .filter_map(|(name, choice)| match choice {
        1 => Some(format!("{name} On")),
        2 => Some(format!("{name} Off")),
        _ => None,
    })
    .collect::<Vec<_>>()
    .join(", ")
}

/// Toggles and their notes from the entry's own values (`None`: inherits).
/// An inherited value that cannot be read shows as unknown and makes the options
/// read-only.
fn toggles_of(
    own: [Option<bool>; 3],
    eip_inherit: bool,
    inh: &Inherited,
    page: &mut PageInfo,
) -> Toggles {
    let globals = [
        ("one_file_system", inh.one_file_system),
        ("git_ignore", inh.git_ignore),
        ("xattrs", inh.xattrs),
    ];
    // 0 inherits, 1 explicitly enables, 2 explicitly disables.
    let values = own.map(|value| match value {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    });
    for ((name, global), local) in globals.into_iter().zip(own) {
        if global.is_none() && local.is_none() && page.options_readonly.is_empty() {
            page.options_readonly =
                read_only_sentence(&format!("the global value of {name} cannot be read here"));
        }
    }
    let notes = globals.map(|(_, global)| match global {
        Some(true) => "Global (On)",
        Some(false) => "Global (Off)",
        None => "Global (unknown)",
    });
    let [ofs_note, gi_note, xattrs_note] = notes;
    page.ofs_note = ofs_note.to_string();
    page.gi_note = gi_note.to_string();
    page.xattrs_note = xattrs_note.to_string();
    let [one_file_system, git_ignore, xattrs] = values;
    Toggles {
        one_file_system,
        git_ignore,
        xattrs,
        eip_inherit,
    }
}

fn plain_indices(cfg: &EditableConfig) -> Vec<usize> {
    cfg.sources
        .items
        .iter()
        .enumerate()
        .filter(|(_, item)| matches!(item.source, SourceView::Plain { .. }))
        .map(|(i, _)| i)
        .collect()
}

/// Seed the form for the source labelled `label` in `cfg`.
pub(crate) fn source_seed(cfg: &EditableConfig, label: &str) -> Seeded {
    // raw_source_for never returns Other (its label is never decided).
    let target = match raw_source_for(cfg, label) {
        None | Some(RawSource::Other(_)) => return unmatched(),
        Some(t) => t,
    };
    let remove = removal(cfg, target);
    let inh = inherited(&cfg.source_defaults);
    let mut page = PageInfo {
        eip_global: inh.eip_global.clone(),
        ..PageInfo::default()
    };
    match target {
        RawSource::PlainGroup => {
            if let Editability::ReadOnly(r) = &cfg.plain_group {
                return Seeded::ReadOnly {
                    sentence: sentence(r),
                    remove,
                };
            }
            let folders: Option<Vec<String>> = cfg
                .sources
                .items
                .iter()
                .filter_map(|item| match &item.source {
                    SourceView::Plain { path } => Some(path.as_text().map(str::to_string)),
                    _ => None,
                })
                .collect();
            let Some(folders) = folders else {
                return Seeded::ReadOnly {
                    sentence: sentence(&ReadOnlyReason::Unrepresentable { field: "sources" }),
                    remove,
                };
            };
            let toggles = toggles_of([None; 3], true, &inh, &mut page);
            page.convert_note = format!(
                "These folders are written as plain entries in the configuration file. \
                 Saving rewrites them as one source entry labelled \"{label}\", so existing \
                 snapshots and retention keep matching."
            );
            Seeded::Found {
                seed: Box::new(SourceSeed {
                    target: Target::PlainGroup {
                        label: label.to_string(),
                    },
                    lists: Lists {
                        folders,
                        exclude: Vec::new(),
                        eip: inh.eip,
                    },
                    toggles,
                    repos: repo_block(cfg, &[]),
                    page,
                }),
                remove,
            }
        }
        RawSource::Rich(index) => {
            let Some(item) = cfg.sources.items.get(index) else {
                return unmatched();
            };
            let Some(values) = item.values() else {
                let reason = match &item.editability {
                    Editability::ReadOnly(r) => r.clone(),
                    Editability::Editable => ReadOnlyReason::Unrepresentable { field: "sources" },
                };
                return Seeded::ReadOnly {
                    sentence: sentence(&reason),
                    remove,
                };
            };
            let eip_inherit = values.exclude_if_present.is_none();
            let toggles = toggles_of(
                [values.one_file_system, values.git_ignore, values.xattrs],
                eip_inherit,
                &inh,
                &mut page,
            );
            page.label_text = values.label.clone().unwrap_or_default();
            Seeded::Found {
                seed: Box::new(SourceSeed {
                    target: Target::Rich {
                        index,
                        pin_label: values.label.is_none().then(|| label.to_string()),
                    },
                    lists: Lists {
                        folders: values.paths,
                        exclude: values.exclude,
                        eip: values.exclude_if_present.unwrap_or(inh.eip),
                    },
                    toggles,
                    repos: repo_block(cfg, &values.repos),
                    page,
                }),
                remove,
            }
        }
        RawSource::Other(_) => unmatched(),
    }
}

/// What RemoveSource removes for `target`, or the sentence why not.
fn removal(cfg: &EditableConfig, target: RawSource) -> Result<Removal, String> {
    let index = match target {
        RawSource::Rich(i) | RawSource::Other(i) => i,
        RawSource::PlainGroup => match plain_indices(cfg).as_slice() {
            [only] => *only,
            [] => return Err(read_only_sentence(UNMATCHED)),
            _ => return Err(SEVERAL_PLAIN.into()),
        },
    };
    if let Editability::ReadOnly(r) = &cfg.sources.editability {
        return Err(sentence(r));
    }
    let item = cfg
        .sources
        .items
        .get(index)
        .ok_or_else(|| read_only_sentence(UNMATCHED))?;
    if let Editability::ReadOnly(r) = &item.removability {
        return Err(sentence(r));
    }
    Ok(Removal {
        index,
        has_retention: matches!(
            item.source,
            SourceView::Rich {
                has_retention: true,
                ..
            }
        ),
    })
}

/// The Repositories block for an entry whose raw `repos` is `repos`
/// (empty: all repositories).
fn repo_block(cfg: &EditableConfig, repos: &[String]) -> RepoBlock {
    let mut problem: Option<&str> = None;
    let mut choices: Vec<RepoChoice> = Vec::new();
    for (n, item) in cfg.repositories.items.iter().enumerate() {
        let label = item.label.as_ref().filter(|l| !l.is_null());
        if let Some(l) = label {
            if l.has_placeholder() {
                problem.get_or_insert(REPOS_PLACEHOLDER);
            } else if l.as_text().is_none() {
                problem.get_or_insert(REPOS_UNREADABLE);
            }
        }
        let label = label.map(|l| l.text().to_string());
        if label.is_some() && choices.iter().any(|c| c.label == label) {
            problem.get_or_insert(REPOS_DUPLICATE);
        }
        let name = label
            .clone()
            .or_else(|| {
                item.url
                    .as_ref()
                    .and_then(|u| u.as_text())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| format!("repository {}", n + 1));
        choices.push(RepoChoice {
            name,
            label,
            unknown: false,
        });
    }
    if repos.iter().any(|r| contains_placeholder(r)) {
        problem.get_or_insert(REPOS_PLACEHOLDER);
    }
    let seed_all = repos.is_empty();
    let mut seed_checked: Vec<bool> = choices
        .iter()
        .map(|c| {
            c.label
                .as_ref()
                .is_some_and(|l| seed_all || repos.contains(l))
        })
        .collect();
    for r in repos {
        if !choices.iter().any(|c| c.label.as_ref() == Some(r)) {
            choices.push(RepoChoice {
                name: r.clone(),
                label: Some(r.clone()),
                unknown: true,
            });
            seed_checked.push(true);
        }
    }
    RepoBlock {
        choices,
        seed_checked,
        seed_all,
        seed_repos: repos.to_vec(),
        readonly: problem.map(read_only_sentence).unwrap_or_default(),
    }
}

/// One repository checkbox as shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RowView {
    pub checked: bool,
    pub enabled: bool,
    pub note: &'static str,
}

/// Whether the user can choose specific repositories: the block is editable and a
/// labelled repository exists to choose.
pub(crate) fn can_limit(block: &RepoBlock) -> bool {
    block.readonly.is_empty() && block.choices.iter().any(|c| c.selectable() && !c.unknown)
}

/// Only selected mode displays rows. Keep this model intact in all mode
/// so switching back restores the user's unsaved selection.
pub(crate) fn repo_rows(block: &RepoBlock, checked: &[bool]) -> Vec<RowView> {
    block
        .choices
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let flag = checked.get(i).copied().unwrap_or(false);
            match &c.label {
                None => RowView {
                    checked: false,
                    enabled: false,
                    note: UNLABELLED_NOTE,
                },
                Some(_) => RowView {
                    checked: flag,
                    enabled: block.readonly.is_empty(),
                    note: if c.unknown { UNKNOWN_NOTE } else { "" },
                },
            }
        })
        .collect()
}

/// NO_REPOS when there is no choice, else ALL_REPOS / SOME_REPOS.
pub(crate) fn repos_mode(block: &RepoBlock, all: bool) -> &'static str {
    if block.choices.is_empty() {
        NO_REPOS
    } else if all && block.readonly.is_empty() && !can_limit(block) {
        "Add repository labels in the Configuration editor to choose destinations."
    } else if all {
        ALL_REPOS
    } else {
        SOME_REPOS
    }
}

/// Labels of the checked selectable choices, in choice order.
fn chosen(block: &RepoBlock, checked: &[bool]) -> Vec<String> {
    block
        .choices
        .iter()
        .zip(checked)
        .filter(|(_, on)| **on)
        .filter_map(|(c, _)| c.label.clone())
        .collect()
}

fn same_set(a: &[String], b: &[String]) -> bool {
    let mut a: Vec<&String> = a.iter().collect();
    let mut b: Vec<&String> = b.iter().collect();
    a.sort();
    a.dedup();
    b.sort();
    b.dedup();
    a == b
}

/// The `repos` edit for the destination mode and the row flags.
pub(crate) fn repos_edit(
    block: &RepoBlock,
    all: bool,
    checked: &[bool],
) -> Result<FieldEdit<Vec<String>>, String> {
    if !block.readonly.is_empty() {
        return Ok(FieldEdit::Keep);
    }
    if all {
        return Ok(if block.seed_all {
            FieldEdit::Keep
        } else {
            FieldEdit::Set(Vec::new())
        });
    }
    let chosen = chosen(block, checked);
    if chosen.is_empty() {
        return Err(AT_LEAST_ONE_REPO.into());
    }
    if !block.seed_all && same_set(&chosen, &block.seed_repos) {
        Ok(FieldEdit::Keep)
    } else {
        Ok(FieldEdit::Set(chosen))
    }
}

/// Whether the Repositories block differs from its seed.
fn repos_dirty(block: &RepoBlock, all: bool, checked: &[bool]) -> bool {
    if all != block.seed_all {
        return true;
    }
    !all && block
        .choices
        .iter()
        .enumerate()
        .filter(|(_, c)| c.selectable())
        .any(|(i, _)| checked.get(i) != block.seed_checked.get(i))
}

fn toggle_edit(seed: i32, now: i32) -> FieldEdit<bool> {
    if seed == now {
        FieldEdit::Keep
    } else if now == 0 {
        FieldEdit::Remove
    } else {
        FieldEdit::Set(now == 1)
    }
}

/// The edit for the form's current values; Ok(None) when nothing changed.
/// Err is the sentence for the error line.
pub(crate) fn build_edit(
    seed: &SourceSeed,
    lists: &Lists,
    toggles: Toggles,
    repos_all: bool,
    repo_checked: &[bool],
    retention: FieldEdit<vykar_core::config::edit::RetentionForm>,
) -> Result<Option<ConfigEdit>, String> {
    let mut form = SourceForm {
        retention,
        ..Default::default()
    };
    if lists.folders != seed.lists.folders {
        if lists.folders.is_empty() {
            return Err(NO_FOLDERS.into());
        }
        form.paths = FieldEdit::Set(lists.folders.clone());
        if let Target::Rich {
            pin_label: Some(l), ..
        } = &seed.target
        {
            form.label = FieldEdit::Set(l.clone());
        }
    }
    if lists.exclude != seed.lists.exclude {
        form.exclude = FieldEdit::Set(lists.exclude.clone());
    }
    if toggles.eip_inherit != seed.toggles.eip_inherit
        || (!toggles.eip_inherit && lists.eip != seed.lists.eip)
    {
        form.exclude_if_present = if toggles.eip_inherit {
            FieldEdit::Remove
        } else {
            FieldEdit::Set(lists.eip.clone())
        };
    }
    if seed.page.options_readonly.is_empty() {
        let was = seed.toggles;
        form.one_file_system = toggle_edit(was.one_file_system, toggles.one_file_system);
        form.git_ignore = toggle_edit(was.git_ignore, toggles.git_ignore);
        form.xattrs = toggle_edit(was.xattrs, toggles.xattrs);
    }
    form.repos = repos_edit(&seed.repos, repos_all, repo_checked)?;
    if form == SourceForm::default() {
        return Ok(None);
    }
    Ok(Some(match &seed.target {
        Target::PlainGroup { label } => ConfigEdit::ConvertPlainSources {
            label: label.clone(),
            form,
        },
        Target::Rich { index, .. } => ConfigEdit::UpdateSource {
            index: *index,
            form,
        },
    }))
}

/// Raw path texts of every other source, for the duplicate-folder check:
/// for PlainGroup the Rich items' paths; for Rich(i) the plain items and
/// every other Rich item's paths. Other items contribute nothing.
pub(crate) fn other_paths(cfg: &EditableConfig, target: &Target) -> Vec<String> {
    let own = match target {
        Target::PlainGroup { .. } => None,
        Target::Rich { index, .. } => Some(*index),
    };
    let mut out = Vec::new();
    for (i, item) in cfg.sources.items.iter().enumerate() {
        match &item.source {
            SourceView::Plain { path } if own.is_some() => out.push(path.text().to_string()),
            SourceView::Rich { paths, .. } if own != Some(i) => {
                out.extend(paths.iter().map(|p| p.text().to_string()));
            }
            _ => {}
        }
    }
    out
}

/// Ok when `path` can be added to `current`: not empty after trim, not
/// already in `current`, not a folder of another source (compared with
/// `add_sources::comparable`). Err is the sentence.
pub(crate) fn check_new_folder(
    current: &[String],
    others: &[String],
    path: &str,
) -> Result<(), String> {
    if path.trim().is_empty() {
        return Err("The folder path is empty.".into());
    }
    let key = comparable(path);
    if current.iter().any(|p| comparable(p) == key) {
        return Err("This folder is already in the list.".into());
    }
    if others.iter().any(|p| comparable(p) == key) {
        return Err(format!("{path} is already a folder of another source."));
    }
    Ok(())
}

/// Append a trimmed pattern; false (nothing changes) when empty or present.
pub(crate) fn add_pattern(list: &mut Vec<String>, text: &str) -> bool {
    let text = text.trim();
    if text.is_empty() || list.iter().any(|p| p == text) {
        return false;
    }
    list.push(text.to_string());
    true
}

/// The confirmation text for removing the source `label`.
pub(crate) fn remove_confirm_text(label: &str, has_retention: bool) -> String {
    // tinyfiledialogs replaces the whole message if it contains ASCII quotes.
    let label = label.replace(['\'', '\x60'], "’").replace('"', "”");
    let retention = if has_retention {
        "This source’s retention rules will be removed. Each repository’s retention rules will then apply."
    } else {
        "Each repository’s retention rules will continue to apply."
    };
    format!(
        "Remove the source “{label}” from the configuration?\n\nNo snapshots are deleted. {retention}"
    )
}

// ── UI glue ──

/// The form as it is being edited.
#[derive(Debug, Clone)]
pub(crate) struct Live {
    /// (forms revision, selected label) the form was seeded for.
    pub key: (u64, Option<String>),
    /// None: nothing is editable (unavailable, read-only, nothing selected).
    pub seed: Option<SourceSeed>,
    pub lists: Lists,
    pub remove: Result<Removal, String>,
    pub others: Vec<String>,
}

fn row_model(rows: Vec<RowView>, block: &RepoBlock) -> ModelRc<SourceRepoChoice> {
    let items: Vec<SourceRepoChoice> = rows
        .into_iter()
        .zip(&block.choices)
        .map(|(row, choice)| SourceRepoChoice {
            name: choice.name.as_str().into(),
            checked: row.checked,
            enabled: row.enabled,
            note: row.note.into(),
        })
        .collect();
    ModelRc::new(VecModel::from(items))
}

fn folder_hint(paths: &[String]) -> &'static str {
    if paths
        .iter()
        .any(|path| path == "~" || path.starts_with("~/"))
    {
        "“~” means your home folder."
    } else if paths.iter().any(|path| contains_placeholder(path)) {
        "Vykar fills in environment variables when it loads these paths."
    } else {
        ""
    }
}

/// Seed the source form for the selected source from the cached
/// ConfigForms. Re-seeds when `force` or when (revision, label) differs from
/// the live key. Never touches sf_saving; clears sf_error when it re-seeds.
pub(crate) fn seed(ui: &MainWindow, force: bool) {
    let label = ui_state::selected_source();
    let key = (ui_state::config_forms_revision(), label.clone());
    if !force && ui_state::source_form_key().as_ref() == Some(&key) {
        return;
    }
    // Only compute inside the borrow; every setter runs after it.
    let (seeded, others) = ui_state::with_config_forms(|forms| {
        let Some(cfg) = forms.and_then(|f| f.config.as_ref().ok()) else {
            return (Seeded::Unavailable, Vec::new());
        };
        let Some(label) = label.as_deref() else {
            return (
                Seeded::ReadOnly {
                    sentence: NO_SELECTION.into(),
                    remove: Err(NO_SELECTION.into()),
                },
                Vec::new(),
            );
        };
        let seeded = source_seed(cfg, label);
        let others = match &seeded {
            Seeded::Found { seed, .. } => other_paths(cfg, &seed.target),
            _ => Vec::new(),
        };
        (seeded, others)
    });
    let (seed, remove, readonly) = match seeded {
        Seeded::Unavailable => (None, Err(UNAVAILABLE.to_string()), String::new()),
        Seeded::ReadOnly { sentence, remove } => (None, remove, sentence),
        Seeded::Found { seed, remove } => (Some(*seed), remove, String::new()),
    };
    let remove_readonly = match (&seed, &readonly, &remove) {
        // FormHeader reports unavailability itself.
        (None, r, _) if r.is_empty() => String::new(),
        (_, _, Err(msg)) => msg.clone(),
        _ => String::new(),
    };

    let g = ui.global::<FormState>();
    if let Some(seed) = &seed {
        ui_state::with_config_forms(|data| {
            if let Some(cfg) = data.and_then(|d| d.config.as_ref().ok()) {
                let index = match seed.target {
                    Target::Rich { index, .. } => Some(index),
                    _ => None,
                };
                crate::config_forms::seed_source_policy(&g, cfg, index);
            }
        });
    }
    let t = seed.as_ref().map(|s| s.toggles).unwrap_or_default();
    let values = SourceFormValues {
        one_file_system: t.one_file_system,
        git_ignore: t.git_ignore,
        xattrs: t.xattrs,
        eip_inherit: t.eip_inherit,
    };
    g.set_sf_values(values.clone());
    g.set_sf_baseline(values);

    let page = seed.as_ref().map(|s| s.page.clone()).unwrap_or_default();
    g.set_sf_present(seed.is_some());
    g.set_sf_readonly(readonly.into());
    g.set_sf_label_text(page.label_text.into());
    g.set_sf_convert_note(page.convert_note.into());
    g.set_sf_options_readonly(page.options_readonly.into());
    g.set_sf_ofs_note(page.ofs_note.into());
    g.set_sf_gi_note(page.gi_note.into());
    g.set_sf_xattrs_note(page.xattrs_note.into());
    g.set_sf_eip_global(page.eip_global.into());
    g.set_sf_remove_readonly(remove_readonly.into());

    let lists = seed.as_ref().map(|s| s.lists.clone()).unwrap_or_default();
    g.set_sf_folder_hint(folder_hint(&lists.folders).into());
    g.set_sf_folders(string_model(lists.folders.clone()));
    g.set_sf_excludes(string_model(lists.exclude.clone()));
    g.set_sf_eip(string_model(lists.eip.clone()));

    let block = seed.as_ref().map(|s| s.repos.clone()).unwrap_or_default();
    let all = block.seed_all;
    g.set_sf_repos_all(all);
    g.set_sf_repos_can_limit(can_limit(&block));
    g.set_sf_repos(row_model(repo_rows(&block, &block.seed_checked), &block));
    g.set_sf_repos_mode(repos_mode(&block, all).into());
    g.set_sf_repos_readonly(block.readonly.as_str().into());
    g.set_sf_lists_dirty(false);
    g.set_sf_excludes_dirty(false);
    g.set_sf_eip_dirty(false);
    g.set_sf_error(SharedString::default());

    ui_state::set_source_form(Some(Live {
        key,
        seed,
        lists,
        remove,
        others,
    }));
}

/// Current flags read back from FormState.sf_repos (the checkboxes write
/// through `checked <=> choice.checked`).
pub(crate) fn repo_flags(g: &FormState<'_>) -> Vec<bool> {
    g.get_sf_repos().iter().map(|r| r.checked).collect()
}

fn live_repos() -> Option<RepoBlock> {
    ui_state::with_source_form(|live| {
        live.as_ref()
            .and_then(|l| l.seed.as_ref())
            .map(|s| s.repos.clone())
    })
}

/// A repository checkbox changed. If no selectable box is left checked,
/// re-check row `index` and say why. Then refresh the dirty state.
pub(crate) fn repo_toggled(ui: &MainWindow, index: i32) {
    let Some(block) = live_repos() else { return };
    let g = ui.global::<FormState>();
    let all = g.get_sf_repos_all();
    let model = g.get_sf_repos();
    if !all && chosen(&block, &repo_flags(&g)).is_empty() {
        if let Some(i) = usize::try_from(index).ok()
            && let Some(mut row) = model.row_data(i)
        {
            row.checked = true;
            model.set_row_data(i, row);
        }
        g.set_sf_error(AT_LEAST_ONE_REPO.into());
    } else {
        g.set_sf_error(SharedString::default());
    }
    refresh_dirty(ui);
}

/// Switching modes changes which choices apply, leaving the draft intact.
pub(crate) fn repos_all_toggled(ui: &MainWindow) {
    let Some(block) = live_repos() else { return };
    let g = ui.global::<FormState>();
    if !g.get_sf_repos_all() && !can_limit(&block) {
        g.set_sf_repos_all(true);
    }
    g.set_sf_error(SharedString::default());
    g.set_sf_repos_mode(repos_mode(&block, g.get_sf_repos_all()).into());
    refresh_dirty(ui);
}

/// Track exclusions and markers separately for their unsaved indicators.
fn refresh_dirty(ui: &MainWindow) {
    let g = ui.global::<FormState>();
    let all = g.get_sf_repos_all();
    let flags = repo_flags(&g);
    let (dirty, excludes_dirty, eip_dirty) = ui_state::with_source_form(|live| {
        let live = live.as_ref()?;
        let seed = live.seed.as_ref()?;
        Some((
            live.lists.folders != seed.lists.folders || repos_dirty(&seed.repos, all, &flags),
            live.lists.exclude != seed.lists.exclude,
            live.lists.eip != seed.lists.eip,
        ))
    })
    .unwrap_or_default();
    g.set_sf_lists_dirty(dirty);
    g.set_sf_excludes_dirty(excludes_dirty);
    g.set_sf_eip_dirty(eip_dirty);
}

#[derive(Debug, Clone, Copy)]
enum ListKind {
    Folders,
    Exclude,
    Eip,
}

/// Change one list of the live form with `f` (given the list and the other
/// sources' folders; Ok(true) when it changed), then republish it. No-op
/// when the live seed is None.
fn change_list(
    ui: &MainWindow,
    kind: ListKind,
    f: impl FnOnce(&mut Vec<String>, &[String]) -> Result<bool, String>,
) {
    let out = ui_state::with_source_form(|live| {
        let live = live.as_mut().filter(|l| l.seed.is_some())?;
        let Live { lists, others, .. } = live;
        let list = match kind {
            ListKind::Folders => &mut lists.folders,
            ListKind::Exclude => &mut lists.exclude,
            ListKind::Eip => &mut lists.eip,
        };
        Some(f(list, others).map(|changed| changed.then(|| list.clone())))
    });
    let g = ui.global::<FormState>();
    match out {
        None | Some(Ok(None)) => {}
        Some(Err(msg)) => g.set_sf_error(msg.into()),
        Some(Ok(Some(list))) => {
            if matches!(kind, ListKind::Folders) {
                g.set_sf_folder_hint(folder_hint(&list).into());
            }
            let model = string_model(list);
            match kind {
                ListKind::Folders => g.set_sf_folders(model),
                ListKind::Exclude => g.set_sf_excludes(model),
                ListKind::Eip => g.set_sf_eip(model),
            }
            g.set_sf_error(SharedString::default());
            refresh_dirty(ui);
        }
    }
}

fn remove_at(list: &mut Vec<String>, index: i32) -> bool {
    match usize::try_from(index) {
        Ok(i) if i < list.len() => {
            list.remove(i);
            true
        }
        _ => false,
    }
}

pub(crate) fn add_folder(ui: &MainWindow, path: String) {
    change_list(ui, ListKind::Folders, |list, others| {
        check_new_folder(list, others, &path)?;
        list.push(path);
        Ok(true)
    });
}

pub(crate) fn remove_folder(ui: &MainWindow, index: i32) {
    change_list(ui, ListKind::Folders, |list, _| Ok(remove_at(list, index)));
}

pub(crate) fn add_exclude(ui: &MainWindow, text: &str) {
    change_list(ui, ListKind::Exclude, |list, _| Ok(add_pattern(list, text)));
}

pub(crate) fn remove_exclude(ui: &MainWindow, index: i32) {
    change_list(ui, ListKind::Exclude, |list, _| Ok(remove_at(list, index)));
}

pub(crate) fn add_eip(ui: &MainWindow, text: &str) {
    change_list(ui, ListKind::Eip, |list, _| Ok(add_pattern(list, text)));
}

pub(crate) fn remove_eip(ui: &MainWindow, index: i32) {
    change_list(ui, ListKind::Eip, |list, _| Ok(remove_at(list, index)));
}

/// Whether the live key equals (config_forms_revision(), selected_source()).
pub(crate) fn key_matches() -> bool {
    ui_state::source_form_key() == Some(current_key())
}

fn current_key() -> FormKey {
    (
        ui_state::config_forms_revision(),
        ui_state::selected_source(),
    )
}

/// (forms revision, selected label) a source form was seeded for.
pub(crate) type FormKey = (u64, Option<String>);

/// A folder picked for the form seeded as `picked_for` still belongs in the
/// live form: neither a re-seed nor a selection change happened meanwhile.
pub(crate) fn pick_applies(picked_for: &FormKey) -> bool {
    pick_matches(
        picked_for,
        ui_state::source_form_key().as_ref(),
        &current_key(),
    )
}

fn pick_matches(picked_for: &FormKey, live: Option<&FormKey>, now: &FormKey) -> bool {
    live == Some(picked_for) && picked_for == now
}

/// The live form when it was seeded for the current (revision, selected
/// label). Otherwise re-seeds, says why on the error line and returns None.
pub(crate) fn current(ui: &MainWindow) -> Option<Live> {
    if key_matches()
        && let Some(live) = ui_state::with_source_form(|live| live.clone())
    {
        return Some(live);
    }
    seed(ui, true);
    let msg = if ui_state::selected_source().is_none() {
        NO_SELECTION
    } else {
        SELECTION_CHANGED
    };
    ui.global::<FormState>().set_sf_error(msg.into());
    None
}

/// A removal of `removed` succeeded: when it is still the selected source
/// and its page is still shown, clear the selection and go to Overview.
pub(crate) fn after_removal(ui: &MainWindow, removed: Option<&str>) {
    let Some(removed) = removed else { return };
    if ui_state::selected_source().as_deref() != Some(removed)
        || ui.get_current_page() != Page::Source
    {
        return;
    }
    ui_state::clear_selected_source();
    ui.set_setup_added_repo(SharedString::default());
    ui.set_current_page(Page::Home);
    ui_state::publish_source_nav(ui);
}

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_core::config::edit::apply;

    const REPOS_AB: &str =
        "repositories:\n  - url: /r/a\n    label: a\n  - url: /r/b\n    label: b\n";

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    fn found(cfg: &EditableConfig, label: &str) -> (SourceSeed, Result<Removal, String>) {
        match source_seed(cfg, label) {
            Seeded::Found { seed, remove } => (*seed, remove),
            other => unreachable!("not found: {other:?}"),
        }
    }

    fn seed_of(text: &str, label: &str) -> SourceSeed {
        found(&parse(text), label).0
    }

    fn read_only(cfg: &EditableConfig, label: &str) -> (String, Result<Removal, String>) {
        match source_seed(cfg, label) {
            Seeded::ReadOnly { sentence, remove } => (sentence, remove),
            other => unreachable!("not read-only: {other:?}"),
        }
    }

    fn sentence_of(reason: &ReadOnlyReason) -> String {
        read_only_sentence(&reason.to_string())
    }

    fn removal_at(index: usize) -> Result<Removal, String> {
        Ok(Removal {
            index,
            has_retention: false,
        })
    }

    /// The edit for the seed with `lists` and `toggles` and the seeded
    /// repository state.
    fn edit_with(seed: &SourceSeed, lists: &Lists, toggles: Toggles) -> Option<ConfigEdit> {
        build_edit(
            seed,
            lists,
            toggles,
            seed.repos.seed_all,
            &seed.repos.seed_checked,
            FieldEdit::Keep,
        )
        .unwrap()
    }

    /// What an edit targets (ConfigEdit has no PartialEq).
    #[derive(Debug, PartialEq)]
    enum Kind {
        Update(usize),
        Convert(String),
    }

    fn parts(edit: Option<ConfigEdit>) -> (Kind, SourceForm) {
        match edit {
            Some(ConfigEdit::UpdateSource { index, form }) => (Kind::Update(index), form),
            Some(ConfigEdit::ConvertPlainSources { label, form }) => (Kind::Convert(label), form),
            other => unreachable!("unexpected edit: {other:?}"),
        }
    }

    fn form_of(edit: Option<ConfigEdit>) -> SourceForm {
        parts(edit).1
    }

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn seed_plain_group() {
        let cfg = parse("sources:\n  - /a/docs\n");
        let (seed, remove) = found(&cfg, "docs");
        assert_eq!(
            seed.target,
            Target::PlainGroup {
                label: "docs".into()
            }
        );
        assert_eq!(seed.lists.folders, ["/a/docs"]);
        assert_eq!(
            seed.toggles,
            Toggles {
                one_file_system: 0,
                git_ignore: 0,
                xattrs: 0,
                eip_inherit: true,
            }
        );
        assert!(seed.page.convert_note.contains("\"docs\""));
        assert_eq!(seed.page.eip_global, "No markers");
        assert_eq!(remove, removal_at(0));

        let seed = seed_of(
            "git_ignore: true\nexclude_if_present: [.nobackup]\nsources:\n  - /a/docs\n",
            "docs",
        );
        assert_eq!(seed.toggles.git_ignore, 0);
        assert_eq!(seed.page.gi_note, "Global (On)");
        assert_eq!(seed.lists.eip, [".nobackup"]);
        assert_eq!(seed.page.eip_global, ".nobackup");
    }

    #[test]
    fn options_summary_for_global_values() {
        let values = SourceFormValues {
            one_file_system: 2,
            git_ignore: 2,
            xattrs: 1,
            ..Default::default()
        };
        assert_eq!(
            options_summary(&values),
            "One file system Off, .gitignore Off, Extended attributes On"
        );
    }

    #[test]
    fn options_summary_omits_inherited_choices() {
        let mut values = SourceFormValues::default();
        assert_eq!(options_summary(&values), "");
        values.one_file_system = 1;
        assert_eq!(options_summary(&values), "One file system On");
        values.xattrs = 2;
        assert_eq!(
            options_summary(&values),
            "One file system On, Extended attributes Off"
        );
        values.one_file_system = 0;
        values.git_ignore = 1;
        assert_eq!(
            options_summary(&values),
            ".gitignore On, Extended attributes Off"
        );
    }

    #[test]
    fn seed_rich_values() {
        let text = format!(
            "{REPOS_AB}sources:\n  - label: r\n    paths:\n      - /x\n      - /y\n    \
             exclude: ['*.tmp']\n    exclude_if_present: []\n    one_file_system: true\n    \
             xattrs:\n      enabled: false\n    repos: [a]\n"
        );
        let (seed, remove) = found(&parse(&text), "r");
        assert_eq!(seed.lists.folders, ["/x", "/y"]);
        assert_eq!(seed.lists.exclude, ["*.tmp"]);
        assert!(seed.lists.eip.is_empty());
        assert_eq!(
            seed.toggles,
            Toggles {
                one_file_system: 1,
                git_ignore: 0,
                xattrs: 2,
                eip_inherit: false,
            }
        );
        assert_eq!(seed.page.ofs_note, "Global (Off)");
        assert_eq!(seed.page.xattrs_note, "Global (On)");
        assert_eq!(seed.page.gi_note, "Global (Off)");
        assert_eq!(seed.page.label_text, "r");
        assert!(seed.page.convert_note.is_empty());
        assert_eq!(seed.repos.seed_checked, [true, false]);
        assert!(!seed.repos.seed_all);
        assert_eq!(
            seed.target,
            Target::Rich {
                index: 0,
                pin_label: None
            }
        );
        assert_eq!(remove, removal_at(0));
    }

    #[test]
    fn explicit_choices_can_be_reset_to_inheritance() {
        assert_eq!(toggle_edit(1, 0), FieldEdit::Remove);
        assert_eq!(toggle_edit(2, 0), FieldEdit::Remove);
        assert_eq!(toggle_edit(0, 2), FieldEdit::Set(false));
        assert_eq!(toggle_edit(0, 1), FieldEdit::Set(true));
        assert_eq!(toggle_edit(0, 0), FieldEdit::Keep);
    }

    #[test]
    fn seed_unreadable_global_toggle() {
        let seed = seed_of(
            "one_file_system: ${OFS}\nsources:\n  - path: /x\n    label: r\n",
            "r",
        );
        assert!(!seed.page.options_readonly.is_empty());
        let toggles = Toggles {
            git_ignore: 1,
            ..seed.toggles
        };
        assert!(edit_with(&seed, &seed.lists, toggles).is_none());
        let seed = seed_of(
            "one_file_system: ${OFS}\nsources:\n  - path: /x\n    label: r\n    \
             one_file_system: true\n",
            "r",
        );
        assert!(seed.page.options_readonly.is_empty());
    }

    #[test]
    fn seed_read_only_cases() {
        let cfg = parse("sources:\n  - path: /a/r\n    label: r\n");
        let (sentence, remove) = read_only(&cfg, "unknown");
        assert_eq!(sentence, read_only_sentence(UNMATCHED));
        assert!(remove.is_err());

        let cfg = parse("sources:\n  - {path: /a/x}\n");
        let (sentence, _) = read_only(&cfg, "x");
        assert_eq!(sentence, sentence_of(&ReadOnlyReason::FlowStyle));

        // An item the view cannot read is never matched: its raw-row name is
        // not a label, and the plain group's label is then undecided.
        let cfg = parse("sources:\n  - /a/p\n  - [/nested]\n");
        assert_eq!(read_only(&cfg, "source 2").0, read_only_sentence(UNMATCHED));
        assert_eq!(read_only(&cfg, "p").0, read_only_sentence(UNMATCHED));

        let cfg = parse("sources:\n  - path: /a/y\n    label: '${L}'\n");
        assert_eq!(read_only(&cfg, "${L}").0, read_only_sentence(UNMATCHED));
        assert_eq!(read_only(&cfg, "y").0, read_only_sentence(UNMATCHED));
    }

    #[test]
    fn unchanged_form_builds_nothing() {
        let plain = seed_of("sources:\n  - /a/docs\n", "docs");
        let rich = seed_of(
            &format!(
                "{REPOS_AB}sources:\n  - label: r\n    path: /x\n    exclude: ['*.tmp']\n    \
                 repos: [a]\n"
            ),
            "r",
        );
        for seed in [plain, rich] {
            assert!(edit_with(&seed, &seed.lists, seed.toggles).is_none());
        }
    }

    #[test]
    fn only_changed_fields_are_set() {
        let text = format!(
            "{REPOS_AB}sources:\n  - label: r\n    path: /x\n    exclude: ['*.tmp']\n    \
             repos: [a]\n"
        );
        let seed = seed_of(&text, "r");
        let toggles = Toggles {
            git_ignore: 1,
            ..seed.toggles
        };
        let edit = edit_with(&seed, &seed.lists, toggles);
        assert_eq!(
            parts(edit.clone()),
            (
                Kind::Update(0),
                SourceForm {
                    git_ignore: FieldEdit::Set(true),
                    ..SourceForm::default()
                }
            )
        );
        let out = apply(&text, &edit.unwrap()).unwrap();
        assert!(out.contains("    exclude: ['*.tmp']\n"), "{out}");
        assert!(out.contains("    repos: [a]\n"), "{out}");
        assert!(out.contains("git_ignore: true"), "{out}");
    }

    #[test]
    fn unlabelled_folder_change_pins_label() {
        let text = "sources:\n  - path: /x/docs\n";
        let seed = seed_of(text, "docs");
        assert_eq!(
            seed.target,
            Target::Rich {
                index: 0,
                pin_label: Some("docs".into())
            }
        );
        let mut lists = seed.lists.clone();
        lists.folders.push("/x/more".into());
        let edit = edit_with(&seed, &lists, seed.toggles);
        let form = form_of(edit.clone());
        assert_eq!(form.paths, FieldEdit::Set(strings(&["/x/docs", "/x/more"])));
        assert_eq!(form.label, FieldEdit::Set("docs".into()));

        let mut lists = seed.lists.clone();
        lists.exclude.push("*.o".into());
        let form = form_of(edit_with(&seed, &lists, seed.toggles));
        assert_eq!(form.label, FieldEdit::Keep);
        assert_eq!(form.paths, FieldEdit::Keep);

        let out = apply(text, &edit.unwrap()).unwrap();
        let (after, _) = found(&parse(&out), "docs");
        assert!(matches!(
            after.target,
            Target::Rich {
                pin_label: None,
                ..
            }
        ));
    }

    #[test]
    fn plain_group_converts() {
        let seed = seed_of("sources:\n  - /data/docs\n", "docs");
        let toggles = Toggles {
            one_file_system: 1,
            ..seed.toggles
        };
        let edit = edit_with(&seed, &seed.lists, toggles);
        assert_eq!(
            parts(edit.clone()),
            (
                Kind::Convert("docs".into()),
                SourceForm {
                    one_file_system: FieldEdit::Set(true),
                    ..SourceForm::default()
                }
            )
        );
        let lists = Lists {
            folders: strings(&["/b/c"]),
            ..seed.lists.clone()
        };
        assert_eq!(
            form_of(edit_with(&seed, &lists, seed.toggles)).paths,
            FieldEdit::Set(strings(&["/b/c"]))
        );

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.yaml");
        let text = format!(
            "repositories:\n  - url: {}\n    label: nas\nsources:\n  - /data/docs\n",
            tmp.path().join("repo").display()
        );
        let out = apply(&text, &edit.unwrap()).unwrap();
        std::fs::write(&path, &out).unwrap();
        let repos = vykar_core::config::load_and_resolve(&path).unwrap();
        let sources = &repos.first().unwrap().sources;
        assert_eq!(sources.len(), 1);
        let source = sources.first().unwrap();
        assert_eq!(source.label, "docs");
        assert!(source.one_file_system);
    }

    #[test]
    fn exclude_if_present_edits() {
        let seed = seed_of(
            "exclude_if_present: [.nobackup]\nsources:\n  - path: /x\n    label: r\n",
            "r",
        );
        let own = Toggles {
            eip_inherit: false,
            ..seed.toggles
        };
        assert_eq!(
            form_of(edit_with(&seed, &seed.lists, own)).exclude_if_present,
            FieldEdit::Set(strings(&[".nobackup"]))
        );
        let empty = Lists {
            eip: Vec::new(),
            ..seed.lists.clone()
        };
        assert_eq!(
            form_of(edit_with(&seed, &empty, own)).exclude_if_present,
            FieldEdit::Set(Vec::new())
        );
        // A list edited while inheriting is not sent.
        assert!(edit_with(&seed, &empty, seed.toggles).is_none());

        let seed = seed_of(
            "sources:\n  - path: /x\n    label: r\n    exclude_if_present:\n      - .skip\n",
            "r",
        );
        let inherit = Toggles {
            eip_inherit: true,
            ..seed.toggles
        };
        assert_eq!(
            form_of(edit_with(&seed, &seed.lists, inherit)).exclude_if_present,
            FieldEdit::Remove
        );
    }

    #[test]
    fn path_hint_only_for_expansions() {
        assert_eq!(folder_hint(&strings(&["/home/docs", "/data/~old"])), "");
        assert!(folder_hint(&strings(&["/data", "~/docs"])).contains("home folder"));
        assert!(folder_hint(&strings(&["${HOME}/docs"])).contains("environment"));
    }

    #[test]
    fn folder_rules() {
        let seed = seed_of("sources:\n  - path: /x\n    label: r\n", "r");
        let lists = Lists {
            folders: Vec::new(),
            ..seed.lists.clone()
        };
        assert_eq!(
            build_edit(&seed, &lists, seed.toggles, true, &[], FieldEdit::Keep).err(),
            Some(NO_FOLDERS.to_string())
        );

        let seed = seed_of(
            "sources:\n  - label: db\n    command_dumps:\n      - name: db.sql\n        \
             command: echo hi\n",
            "db",
        );
        assert!(seed.lists.folders.is_empty());
        assert!(edit_with(&seed, &seed.lists, seed.toggles).is_none());
    }

    fn repos_seed(repos: &str) -> SourceSeed {
        seed_of(
            &format!("{REPOS_AB}sources:\n  - path: /x\n    label: r\n{repos}"),
            "r",
        )
    }

    #[test]
    fn repos_all_and_partial() {
        let seed = repos_seed("");
        let block = &seed.repos;
        assert!(block.seed_all);
        assert_eq!(block.seed_checked, [true, true]);
        assert_eq!(repos_edit(block, true, &[true, true]), Ok(FieldEdit::Keep));
        // Choosing selected mode starts from every labelled repository.
        assert_eq!(
            repos_edit(block, false, &block.seed_checked),
            Ok(FieldEdit::Set(strings(&["a", "b"])))
        );
        assert_eq!(
            repos_edit(block, false, &[true, false]),
            Ok(FieldEdit::Set(strings(&["a"])))
        );
        assert_eq!(
            repos_edit(block, false, &[false, false]),
            Err(AT_LEAST_ONE_REPO.to_string())
        );
        assert_eq!(repos_mode(block, true), ALL_REPOS);
        assert_eq!(repos_mode(block, false), SOME_REPOS);

        let seed = repos_seed("    repos: [a]\n");
        let block = &seed.repos;
        assert!(!block.seed_all);
        assert_eq!(block.seed_checked, [true, false]);
        assert_eq!(
            repos_edit(block, false, &[true, false]),
            Ok(FieldEdit::Keep)
        );
        assert_eq!(
            repos_edit(block, false, &[true, true]),
            Ok(FieldEdit::Set(strings(&["a", "b"])))
        );
        assert_eq!(
            repos_edit(block, true, &[true, false]),
            Ok(FieldEdit::Set(Vec::new()))
        );

        // An inactive selection must neither dirty the form nor limit future backups.
        let all = repos_seed("");
        let draft = [false, true];
        assert!(!repos_dirty(&all.repos, true, &draft));
        assert_eq!(repos_edit(&all.repos, true, &draft), Ok(FieldEdit::Keep));
        assert!(repos_dirty(&all.repos, false, &draft));
        assert_eq!(
            repos_edit(&all.repos, false, &draft),
            Ok(FieldEdit::Set(strings(&["b"])))
        );

        // The same set in another order.
        let seed = repos_seed("    repos: [b, a]\n");
        assert_eq!(
            repos_edit(&seed.repos, false, &[true, true]),
            Ok(FieldEdit::Keep)
        );
    }

    #[test]
    fn repos_all_mode_with_one_repository() {
        let one = "repositories:\n  - url: /r/a\n    label: a\n";
        let listed = seed_of(
            &format!("{one}sources:\n  - path: /x\n    label: r\n    repos: [a]\n"),
            "r",
        );
        assert_eq!(
            repos_edit(&listed.repos, true, &[true]),
            Ok(FieldEdit::Set(Vec::new()))
        );
        let all = seed_of(&format!("{one}sources:\n  - path: /x\n    label: r\n"), "r");
        assert!(can_limit(&all.repos));
        assert_eq!(
            repos_edit(&all.repos, false, &all.repos.seed_checked),
            Ok(FieldEdit::Set(strings(&["a"])))
        );
        assert_eq!(
            repos_edit(&all.repos, true, &all.repos.seed_checked),
            Ok(FieldEdit::Keep)
        );
        assert!(!repos_dirty(&all.repos, true, &all.repos.seed_checked));
        assert!(repos_dirty(&all.repos, false, &all.repos.seed_checked));
    }

    #[test]
    fn repos_unlabelled_and_unknown() {
        let repos = "repositories:\n  - url: /r/a\n    label: a\n  - url: /u\n";
        let seed = seed_of(
            &format!("{repos}sources:\n  - path: /x\n    label: r\n"),
            "r",
        );
        let block = &seed.repos;
        assert_eq!(block.choices.get(1).unwrap().name, "/u");
        assert_eq!(
            repo_rows(block, &block.seed_checked),
            [
                RowView {
                    checked: true,
                    enabled: true,
                    note: ""
                },
                RowView {
                    checked: false,
                    enabled: false,
                    note: UNLABELLED_NOTE
                },
            ]
        );
        // An unlabelled flag is ignored: it cannot be named in repos.
        assert_eq!(
            repos_edit(block, false, &[true, true]),
            Ok(FieldEdit::Set(strings(&["a"])))
        );

        let seed = seed_of(
            &format!("{repos}sources:\n  - path: /x\n    label: r\n    repos: [a]\n"),
            "r",
        );
        let block = &seed.repos;
        assert_eq!(
            repo_rows(block, &block.seed_checked)
                .get(1)
                .map(|r| r.checked),
            Some(false)
        );
        assert_eq!(repos_mode(block, false), SOME_REPOS);
        assert_eq!(
            repos_edit(block, false, &block.seed_checked),
            Ok(FieldEdit::Keep)
        );

        let seed = seed_of(
            &format!("{repos}sources:\n  - path: /x\n    label: r\n    repos: [a, gone]\n"),
            "r",
        );
        let block = &seed.repos;
        let gone = block.choices.get(2).unwrap();
        assert!(gone.unknown);
        assert_eq!(gone.name, "gone");
        assert_eq!(block.seed_checked, [true, false, true]);
        assert_eq!(
            repo_rows(block, &block.seed_checked).get(2).unwrap().note,
            UNKNOWN_NOTE
        );
        assert_eq!(
            repos_edit(block, false, &[true, false, false]),
            Ok(FieldEdit::Set(strings(&["a"])))
        );
        assert_eq!(
            repos_edit(block, true, &block.seed_checked),
            Ok(FieldEdit::Set(Vec::new()))
        );

        // Only an unknown name: there is no configured destination to select.
        let seed = seed_of(
            "sources:\n  - path: /x\n    label: r\n    repos: [gone]\n",
            "r",
        );
        assert!(!can_limit(&seed.repos));

        let seed = seed_of("sources:\n  - path: /x\n    label: r\n", "r");
        assert!(seed.repos.choices.is_empty());
        assert_eq!(repos_mode(&seed.repos, true), NO_REPOS);
        assert!(!can_limit(&seed.repos));
        assert_eq!(repos_edit(&seed.repos, true, &[]), Ok(FieldEdit::Keep));
    }

    #[test]
    fn repos_read_only() {
        let cases = [
            (
                "repositories:\n  - url: /r/a\n    label: '${L}'\n",
                "",
                REPOS_PLACEHOLDER,
            ),
            (REPOS_AB, "    repos: ['${X}']\n", REPOS_PLACEHOLDER),
            (
                "repositories:\n  - url: /r/a\n    label: a\n  - url: /r/b\n    label: a\n",
                "",
                REPOS_DUPLICATE,
            ),
        ];
        for (repos, entry, clause) in cases {
            let seed = seed_of(
                &format!("{repos}sources:\n  - path: /x\n    label: r\n{entry}"),
                "r",
            );
            let block = &seed.repos;
            assert_eq!(block.readonly, read_only_sentence(clause), "{repos}{entry}");
            assert!(!can_limit(block));
            let flags = vec![false; block.choices.len()];
            assert!(repo_rows(block, &flags).iter().all(|r| !r.enabled));
            assert_eq!(repos_edit(block, false, &flags), Ok(FieldEdit::Keep));
            assert_eq!(repos_edit(block, true, &flags), Ok(FieldEdit::Keep));
        }
    }

    #[test]
    fn removal_targets() {
        let cfg = parse(
            "sources:\n  - path: /r\n    label: r\n    retention:\n      keep_daily: 3\n  \
             - /a/p\n  - path: /s\n    label: s\n",
        );
        assert_eq!(
            found(&cfg, "r").1,
            Ok(Removal {
                index: 0,
                has_retention: true
            })
        );
        assert_eq!(found(&cfg, "p").1, removal_at(1));
        assert_eq!(found(&cfg, "s").1, removal_at(2));

        let cfg = parse("sources:\n  - /a\n  - /b\n");
        assert_eq!(found(&cfg, "default").1, Err(SEVERAL_PLAIN.to_string()));

        let cfg = parse("sources: [/a]\n");
        let (_, remove) = read_only(&cfg, "a");
        assert_eq!(remove, Err(sentence_of(&ReadOnlyReason::FlowStyle)));
    }

    #[test]
    fn several_plain_entries_are_removable_after_conversion() {
        let text = "sources:\n  - /a\n  - /b\n";
        let seed = seed_of(text, "default");
        let toggles = Toggles {
            git_ignore: 1,
            ..seed.toggles
        };
        let edit = edit_with(&seed, &seed.lists, toggles).unwrap();
        let out = apply(text, &edit).unwrap();
        let (after, remove) = found(&parse(&out), "default");
        assert!(matches!(after.target, Target::Rich { index: 0, .. }));
        assert_eq!(after.lists.folders, ["/a", "/b"]);
        assert_eq!(remove, removal_at(0));
    }

    #[test]
    fn new_folder_checks() {
        let current = strings(&["~/d/"]);
        assert_eq!(
            check_new_folder(&current, &[], "~/d"),
            Err("This folder is already in the list.".to_string())
        );
        assert_eq!(
            check_new_folder(&[], &strings(&["/r/x"]), "/r/x"),
            Err("/r/x is already a folder of another source.".to_string())
        );
        assert!(check_new_folder(&[], &[], "  ").is_err());
        assert_eq!(
            check_new_folder(&current, &strings(&["/r/x"]), "/new"),
            Ok(())
        );

        let cfg = parse(
            "sources:\n  - /p/one\n  - path: /r/x\n    label: r\n  - /p/two\n  \
             - label: s\n    paths:\n      - /s/1\n      - /s/2\n",
        );
        let plain = Target::PlainGroup {
            label: "default".into(),
        };
        assert_eq!(other_paths(&cfg, &plain), ["/r/x", "/s/1", "/s/2"]);
        let rich = Target::Rich {
            index: 1,
            pin_label: None,
        };
        assert_eq!(
            other_paths(&cfg, &rich),
            ["/p/one", "/p/two", "/s/1", "/s/2"]
        );
    }

    #[test]
    fn picked_folder_needs_the_same_form() {
        let a: FormKey = (3, Some("a".into()));
        let b: FormKey = (3, Some("b".into()));
        let a_next: FormKey = (4, Some("a".into()));
        assert!(pick_matches(&a, Some(&a), &a));
        // Switched to b while the dialog was open: b was seeded.
        assert!(!pick_matches(&a, Some(&b), &b));
        // Selection changed but the form was not re-seeded yet.
        assert!(!pick_matches(&a, Some(&a), &b));
        // Config reloaded meanwhile.
        assert!(!pick_matches(&a, Some(&a_next), &a_next));
        assert!(!pick_matches(&a, None, &a));
    }

    #[test]
    fn add_pattern_trims_and_dedups() {
        let mut list = Vec::new();
        assert!(add_pattern(&mut list, "  *.tmp "));
        assert!(!add_pattern(&mut list, "*.tmp"));
        assert!(!add_pattern(&mut list, "   "));
        assert!(add_pattern(&mut list, "*.o"));
        assert_eq!(list, ["*.tmp", "*.o"]);
    }

    #[test]
    fn remove_confirmation_mentions_own_retention() {
        let plain = remove_confirm_text("docs", false);
        assert!(plain.contains("“docs”"));
        assert!(plain.contains("No snapshots are deleted"));
        let own = remove_confirm_text("Sam's \"docs\"", true);
        assert!(own.contains("retention rules will be removed"));
        for message in [plain, own] {
            assert!(!message.contains(['\'', '"']));
        }
    }
}
