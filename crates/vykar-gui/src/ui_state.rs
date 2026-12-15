use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Write;
use std::rc::Rc;

use slint::{ComponentHandle, Model, ModelRc, SharedString, StandardListViewItem, VecModel};

use vykar_core::config::edit::NewRepository;

use crate::messages::{
    FormsData, RepoInfoData, SnapshotRowData, SnapshotSelection, SourceInfoData,
};
use crate::state;
use crate::view_models::{build_repo_source_model, repo_card};
use crate::{AppData, MainWindow, Page, RepoInfo, SourceInfo, source_form, source_page};

/// Glyph prefixed onto the ID cell when a snapshot row is selected.
const SELECTED_PREFIX: &str = "● ";

thread_local! {
    static UI_STATE: RefCell<Option<UiState>> = const { RefCell::new(None) };
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SelectedSnapshot {
    pub repo_name: String,
    pub snapshot_id: String,
}

pub(crate) struct UiState {
    snapshot_data: Vec<SnapshotRowData>,
    snapshot_selection: SnapshotSelection,
    observations: HashMap<String, Option<HashMap<String, chrono::DateTime<chrono::Utc>>>>,
    source_cache: Vec<SourceInfoData>,
    pending_repo_name: Option<String>,
    last_gui_state: Option<state::GuiState>,
    snapshot_rows: Rc<VecModel<ModelRc<StandardListViewItem>>>,
    recent_snapshot_rows: Rc<VecModel<crate::RecentSnapshot>>,
    repo_labels: Rc<VecModel<SharedString>>,
    repo_model: Rc<VecModel<RepoInfo>>,
    repo_schedules: HashMap<String, SharedString>,
    source_model: Rc<VecModel<SourceInfo>>,
    repo_source_model: Rc<VecModel<SourceInfo>>,
    /// The sidebar's sources (`source_page::nav_sources`).
    source_nav: Rc<VecModel<SourceInfo>>,
    source_nav_labels: Vec<String>,
    /// Label of the selected source; the index is re-derived from it.
    selected_source: Option<String>,
    /// The last ConfigForms; the form pages were seeded from it.
    forms: Option<FormsData>,
    /// (forms revision, repository name) the Settings page was last seeded for.
    repo_form_key: Option<(u64, Option<String>)>,
    /// The repository a pending "Remove from configuration" removes.
    removing_repo: Option<String>,
    /// The source form as it is being edited.
    source_form: Option<source_form::Live>,
    /// The source label a pending "Remove source" removes.
    removing_source: Option<String>,
    /// The source label a pending source form save edits.
    saving_source: Option<String>,
    /// The repository a pending Settings save edits.
    saving_repo: Option<String>,
    /// The Add source step's folder list.
    new_sources: Vec<String>,
    /// The label a pending Add source save adds.
    adding_source: Option<String>,
    /// The entry the setup flow's location step checked.
    setup_repo: Option<NewRepository>,
    /// True until the first ConfigForms decided whether the wizard opens.
    auto_open_pending: bool,
}

impl UiState {
    fn new(pending_repo_name: Option<String>, selected_source: Option<String>) -> Self {
        Self {
            snapshot_data: Vec::new(),
            snapshot_selection: SnapshotSelection::default(),
            observations: HashMap::new(),
            source_cache: Vec::new(),
            pending_repo_name,
            last_gui_state: None,
            snapshot_rows: Rc::new(VecModel::default()),
            recent_snapshot_rows: Rc::new(VecModel::default()),
            repo_labels: Rc::new(VecModel::default()),
            repo_model: Rc::new(VecModel::default()),
            repo_schedules: HashMap::new(),
            source_model: Rc::new(VecModel::default()),
            repo_source_model: Rc::new(VecModel::default()),
            source_nav: Rc::new(VecModel::default()),
            source_nav_labels: Vec::new(),
            selected_source,
            forms: None,
            repo_form_key: None,
            removing_repo: None,
            source_form: None,
            removing_source: None,
            saving_source: None,
            saving_repo: None,
            new_sources: Vec::new(),
            adding_source: None,
            setup_repo: None,
            auto_open_pending: true,
        }
    }

    fn rebuild_overview_sources(&self) {
        let rows: Vec<_> = self
            .source_cache
            .iter()
            .map(|source| {
                let mut row = SourceInfo::from(source);
                let targets = &source.target_repo_names;
                let mut found = 0;
                let mut available = 0;
                let total = if targets.is_empty() {
                    self.observations.len()
                } else {
                    targets.len()
                };
                let mut latest = None;
                for (repo, obs) in &self.observations {
                    if !targets.is_empty() && !targets.contains(repo) {
                        continue;
                    }
                    if let Some(obs) = obs {
                        available += 1;
                        if let Some(t) = obs.get(source.label.as_str()) {
                            latest = latest.max(Some(*t));
                            found += 1;
                        }
                    }
                }
                let mut text = if latest.is_some() {
                    format!(
                        "Last snapshot: {}",
                        vykar_core::app::views::format_last_snapshot(latest)
                    )
                } else if available > 0 {
                    "No snapshots found".into()
                } else {
                    "Last snapshot: unknown".into()
                };
                if found > 0 && found < total {
                    let _ = write!(text, "\n{found} of {total} repositories");
                    if total > available {
                        let _ = write!(text, " ({} unavailable)", total - available);
                    }
                } else if total > available {
                    let count = total - available;
                    let noun = if count == 1 {
                        "repository"
                    } else {
                        "repositories"
                    };
                    let _ = write!(text, "\n{count} {noun} unavailable");
                }
                row.observation = text.into();
                row
            })
            .collect();
        self.source_model.set_vec(rows);
    }

    fn schedule_for(&self, name: &str) -> SharedString {
        let Some(brief) = self.repo_schedules.get(name) else {
            return "—".into();
        };
        crate::config_forms::display_schedule(brief.as_str())
    }

    // Schedule-only edits do not re-probe repositories. Refresh existing cards
    // immediately and retain the values for future probes and retries.
    fn update_schedules(&mut self, schedules: HashMap<String, SharedString>) {
        self.repo_schedules = schedules;
        for (index, mut row) in self.repo_model.iter().enumerate() {
            let schedule = self.schedule_for(row.name.as_str());
            if row.schedule != schedule {
                row.schedule = schedule;
                self.repo_model.set_row_data(index, row);
            }
        }
    }

    fn install_models(&self, ui: &MainWindow) {
        ui.set_snapshot_rows(ModelRc::from(self.snapshot_rows.clone()));
        ui.set_recent_snapshot_rows(ModelRc::from(self.recent_snapshot_rows.clone()));
        ui.set_repo_model(ModelRc::from(self.repo_model.clone()));
        ui.set_source_model(ModelRc::from(self.source_model.clone()));
        ui.set_repo_source_model(ModelRc::from(self.repo_source_model.clone()));
        ui.set_source_nav_model(ModelRc::from(self.source_nav.clone()));
        ui.global::<AppData>()
            .set_repo_labels(ModelRc::from(self.repo_labels.clone()));
    }

    /// Rebuild the sidebar's source list from the last resolved list and the
    /// last ConfigForms. Returns the rows, whether they are the raw ones and
    /// the selected label's index in them (-1 when absent).
    fn rebuild_source_nav(&mut self) -> (Vec<SourceInfo>, bool, i32) {
        let raw = self.forms.as_ref().and_then(|f| f.config.as_ref().ok());
        let (items, unresolved) = source_page::nav_sources(&self.source_cache, raw);
        self.source_nav_labels = items.iter().map(|d| d.label.to_string()).collect();
        let index =
            source_page::source_index(&self.source_nav_labels, self.selected_source.as_deref());
        (
            items.iter().map(SourceInfo::from).collect(),
            unresolved,
            index,
        )
    }

    /// Labels a new source must not take (add_sources::existing_labels of
    /// the last resolved list and the last ConfigForms).
    fn existing_source_labels(&self) -> Vec<String> {
        let resolved: Vec<String> = self
            .source_cache
            .iter()
            .map(|d| d.label.to_string())
            .collect();
        let raw = self.forms.as_ref().and_then(|f| f.config.as_ref().ok());
        crate::add_sources::existing_labels(&resolved, raw)
    }

    /// Select the sidebar source at `index`; false when out of range.
    fn select_source_at(&mut self, index: i32) -> bool {
        let label = usize::try_from(index)
            .ok()
            .and_then(|i| self.source_nav_labels.get(i));
        match label {
            Some(label) => {
                self.selected_source = Some(label.clone());
                true
            }
            None => false,
        }
    }
}

pub(crate) fn install(
    ui: &MainWindow,
    pending_repo_name: Option<String>,
    selected_source: Option<String>,
) {
    let state = UiState::new(pending_repo_name, selected_source);
    state.install_models(ui);
    UI_STATE.with(|cell| {
        *cell.borrow_mut() = Some(state);
    });
}

fn with_state<R>(f: impl FnOnce(&UiState) -> R) -> R {
    UI_STATE.with(|cell| {
        let borrow = cell.borrow();
        let state = borrow
            .as_ref()
            .expect("vykar GUI UI state was not initialized");
        f(state)
    })
}

fn with_state_mut<R>(f: impl FnOnce(&mut UiState) -> R) -> R {
    UI_STATE.with(|cell| {
        let mut borrow = cell.borrow_mut();
        let state = borrow
            .as_mut()
            .expect("vykar GUI UI state was not initialized");
        f(state)
    })
}

pub(crate) fn pending_repo_name() -> Option<String> {
    with_state(|state| state.pending_repo_name.clone())
}

pub(crate) fn take_pending_repo_name() -> Option<String> {
    with_state_mut(|state| state.pending_repo_name.take())
}

pub(crate) fn set_pending_repo_name(name: Option<String>) {
    with_state_mut(|state| state.pending_repo_name = name);
}

pub(crate) fn set_setup_repo(repo: Option<NewRepository>) {
    with_state_mut(|state| state.setup_repo = repo);
}

pub(crate) fn setup_repo() -> Option<NewRepository> {
    with_state(|state| state.setup_repo.clone())
}

/// True once per process: the first ConfigForms decides auto-open.
pub(crate) fn take_auto_open_pending() -> bool {
    with_state_mut(|state| std::mem::take(&mut state.auto_open_pending))
}

pub(crate) fn set_last_gui_state(gui_state: state::GuiState) {
    with_state_mut(|state| {
        state.last_gui_state = Some(gui_state);
    });
}

pub(crate) fn last_gui_state() -> Option<state::GuiState> {
    with_state(|state| state.last_gui_state.clone())
}

pub(crate) fn set_config_forms(data: FormsData) {
    with_state_mut(|state| state.forms = Some(data));
}

/// Read the last ConfigForms (None before the first). `f` must not call
/// other ui_state functions that borrow the state mutably.
pub(crate) fn with_config_forms<R>(f: impl FnOnce(Option<&FormsData>) -> R) -> R {
    with_state(|state| f(state.forms.as_ref()))
}

pub(crate) fn repo_form_key() -> Option<(u64, Option<String>)> {
    with_state(|state| state.repo_form_key.clone())
}

pub(crate) fn set_repo_form_key(key: Option<(u64, Option<String>)>) {
    with_state_mut(|state| state.repo_form_key = key);
}

pub(crate) fn set_removing_repo(name: Option<String>) {
    with_state_mut(|state| state.removing_repo = name);
}

pub(crate) fn take_removing_repo() -> Option<String> {
    with_state_mut(|state| state.removing_repo.take())
}

pub(crate) fn source_form_key() -> Option<(u64, Option<String>)> {
    with_state(|state| state.source_form.as_ref().map(|live| live.key.clone()))
}

pub(crate) fn set_source_form(live: Option<source_form::Live>) {
    with_state_mut(|state| state.source_form = live);
}

/// Run `f` on the live source form. `f` must not call other ui_state functions.
pub(crate) fn with_source_form<R>(f: impl FnOnce(&mut Option<source_form::Live>) -> R) -> R {
    with_state_mut(|state| f(&mut state.source_form))
}

pub(crate) fn set_removing_source(label: Option<String>) {
    with_state_mut(|state| state.removing_source = label);
}

pub(crate) fn take_removing_source() -> Option<String> {
    with_state_mut(|state| state.removing_source.take())
}

pub(crate) fn set_saving_source(label: Option<String>) {
    with_state_mut(|state| state.saving_source = label);
}

pub(crate) fn take_saving_source() -> Option<String> {
    with_state_mut(|state| state.saving_source.take())
}

pub(crate) fn saving_source() -> Option<String> {
    with_state(|state| state.saving_source.clone())
}

pub(crate) fn set_saving_repo(name: Option<String>) {
    with_state_mut(|state| state.saving_repo = name);
}

pub(crate) fn take_saving_repo() -> Option<String> {
    with_state_mut(|state| state.saving_repo.take())
}

pub(crate) fn saving_repo() -> Option<String> {
    with_state(|state| state.saving_repo.clone())
}

/// Labels a new source must not take.
pub(crate) fn existing_source_labels() -> Vec<String> {
    with_state(|state| state.existing_source_labels())
}

pub(crate) fn set_adding_source(label: Option<String>) {
    with_state_mut(|state| state.adding_source = label);
}

pub(crate) fn take_adding_source() -> Option<String> {
    with_state_mut(|state| state.adding_source.take())
}

/// Forget the selected source (after it was removed).
pub(crate) fn clear_selected_source() {
    with_state_mut(|state| state.selected_source = None);
}

/// Run `f` on the Add source step's folder list.
pub(crate) fn with_new_sources<R>(f: impl FnOnce(&mut Vec<String>) -> R) -> R {
    with_state_mut(|state| f(&mut state.new_sources))
}

/// Drop one repository's row from the sidebar labels and the repo model.
pub(crate) fn remove_repo(name: &str) {
    with_state(|state| {
        if let Some(pos) = state
            .repo_labels
            .iter()
            .position(|label| label.as_str() == name)
        {
            state.repo_labels.remove(pos);
            if pos < state.repo_model.row_count() {
                state.repo_model.remove(pos);
            }
        }
    });
}

/// Revision of the last ConfigForms; 0 before the first.
pub(crate) fn config_forms_revision() -> u64 {
    with_state(|state| state.forms.as_ref().map_or(0, |f| f.revision))
}

/// The seeded top-level schedule has neither `every` nor `cron`.
pub(crate) fn schedule_every_absent() -> bool {
    with_state(|state| {
        state
            .forms
            .as_ref()
            .and_then(|f| f.config.as_ref().ok())
            .is_none_or(|c| {
                !c.schedule.present
                    || (c.schedule.view.every.is_none() && c.schedule.view.cron.is_none())
            })
    })
}

pub(crate) fn repo_name_at(index: i32) -> Option<String> {
    if index < 0 {
        return None;
    }
    with_state(|state| {
        state
            .repo_labels
            .row_data(index as usize)
            .map(|label| label.to_string())
    })
}

pub(crate) fn current_repo_name(ui: &MainWindow) -> Option<String> {
    repo_name_at(ui.get_current_repo_index())
}

pub(crate) fn set_repo_schedules(schedules: HashMap<String, SharedString>) {
    with_state_mut(|state| state.update_schedules(schedules));
}

pub(crate) fn replace_repo_model(items: Vec<RepoInfoData>, labels: Vec<SharedString>) {
    with_state_mut(|state| {
        state.repo_labels.set_vec(labels);
        let repo_rows: Vec<RepoInfo> = items
            .iter()
            .map(|item| repo_card(item, state.schedule_for(item.name.as_str())))
            .collect();
        state.observations = items
            .into_iter()
            .map(|r| {
                (
                    r.name.to_string(),
                    (!r.has_error).then_some(r.latest_by_source),
                )
            })
            .collect();
        state.rebuild_overview_sources();
        state.repo_model.set_vec(repo_rows);
    });
}

pub(crate) fn replace_source_model(items: Vec<SourceInfoData>, current_repo: Option<&str>) {
    with_state_mut(|state| {
        state
            .repo_source_model
            .set_vec(build_repo_source_model(&items, current_repo));
        state.source_cache = items;
        state.rebuild_overview_sources();
    });
}

pub(crate) fn refresh_repo_source_model(current_repo: Option<&str>) {
    with_state(|state| {
        state
            .repo_source_model
            .set_vec(build_repo_source_model(&state.source_cache, current_repo));
    });
}

/// Expand or collapse a row of the Summary page's source list.
pub(crate) fn toggle_source_expanded(idx: i32) -> bool {
    with_state(|state| toggle_source_row_expanded(&state.repo_source_model, idx))
}

/// Rebuild the sidebar's source list from the last resolved list and the
/// last ConfigForms, and re-derive the selected index from its label.
pub(crate) fn publish_source_nav(ui: &MainWindow) {
    let (unresolved, index) = with_state_mut(|state| {
        let (rows, unresolved, index) = state.rebuild_source_nav();
        state.source_nav.set_vec(rows);
        (unresolved, index)
    });
    ui.set_sources_unresolved(unresolved);
    ui.set_current_source_index(index);
    source_form::seed(ui, false);
}

/// Select the source at `index` of the sidebar list and show its page.
/// False (nothing changes) when the index is out of range.
pub(crate) fn select_source(ui: &MainWindow, index: i32) -> bool {
    if !with_state_mut(|state| state.select_source_at(index)) {
        return false;
    }
    ui.set_setup_added_repo(SharedString::default());
    ui.set_current_source_index(index);
    ui.set_current_page(Page::Source);
    source_form::seed(ui, false);
    true
}

/// Select the source labelled `label` and show its page; false when the
/// sidebar list has no such label.
pub(crate) fn open_source(ui: &MainWindow, label: &str) -> bool {
    let index =
        with_state(|state| source_page::source_index(&state.source_nav_labels, Some(label)));
    select_source(ui, index)
}

pub(crate) fn selected_source() -> Option<String> {
    with_state(|state| state.selected_source.clone())
}

pub(crate) fn toggle_source_row_expanded(model: &Rc<VecModel<SourceInfo>>, idx: i32) -> bool {
    if idx < 0 {
        return false;
    }
    let idx = idx as usize;
    let Some(mut item) = model.row_data(idx) else {
        return false;
    };
    item.expanded.toggle();
    model.set_row_data(idx, item);
    true
}

impl UiState {
    fn replace_snapshot_data(&mut self, mut data: Vec<SnapshotRowData>) {
        data.reverse();
        self.snapshot_selection.reset(data.len());
        self.snapshot_data = data;
        publish_all_snapshot_rows(self);
        publish_recent_snapshot_rows(self);
    }

    fn retain_snapshots_for(&mut self, repo: Option<&str>) {
        if self
            .snapshot_data
            .iter()
            .any(|row| Some(row.repo_name.as_str()) != repo)
        {
            self.replace_snapshot_data(Vec::new());
        }
    }
}

pub(crate) fn retain_snapshots_for(ui: &MainWindow, repo: Option<&str>) {
    with_state_mut(|state| {
        state.retain_snapshots_for(repo);
        ui.set_snapshot_selected_count(state.snapshot_selection.count());
    });
}

pub(crate) fn replace_snapshot_data(ui: &MainWindow, data: Vec<SnapshotRowData>) {
    with_state_mut(|state| {
        state.replace_snapshot_data(data);
        ui.set_snapshot_selected_count(state.snapshot_selection.count());
    });
}

pub(crate) fn sort_snapshots(ui: &MainWindow, col_idx: i32, ascending: bool) {
    with_state_mut(|state| {
        if !sort_snapshot_data(&mut state.snapshot_data, col_idx, ascending) {
            return;
        }
        state.snapshot_selection.reset(state.snapshot_data.len());
        publish_all_snapshot_rows(state);
        ui.set_snapshot_selected_count(state.snapshot_selection.count());
    });
}

pub(crate) fn click_snapshot_row(ui: &MainWindow, row: i32, toggle: bool, range: bool) {
    with_state_mut(|state| {
        let len = state.snapshot_data.len();
        let changed =
            apply_snapshot_selection(&mut state.snapshot_selection, len, row, toggle, range);
        for idx in changed {
            if let Some(data) = state.snapshot_data.get(idx) {
                let selected = state
                    .snapshot_selection
                    .selected
                    .get(idx)
                    .copied()
                    .unwrap_or(false);
                state
                    .snapshot_rows
                    .set_row_data(idx, snapshot_table_row(data, selected));
            }
        }
        ui.set_snapshot_selected_count(state.snapshot_selection.count());
    });
}

pub(crate) fn single_selected_snapshot() -> Option<SelectedSnapshot> {
    let snapshots = selected_snapshots(1);
    snapshots.and_then(|mut snapshots| snapshots.pop())
}

pub(crate) fn selected_snapshots(expected: usize) -> Option<Vec<SelectedSnapshot>> {
    with_state(|state| {
        let indices: Vec<usize> = state
            .snapshot_selection
            .selected
            .iter()
            .enumerate()
            .filter_map(|(idx, selected)| selected.then_some(idx))
            .collect();
        if indices.len() != expected {
            return None;
        }
        indices
            .into_iter()
            .map(|idx| {
                state.snapshot_data.get(idx).map(|row| SelectedSnapshot {
                    repo_name: row.repo_name.to_string(),
                    snapshot_id: row.id.to_string(),
                })
            })
            .collect()
    })
}

pub(crate) fn selected_snapshots_by_repo() -> std::collections::BTreeMap<String, Vec<String>> {
    with_state(|state| {
        let mut by_repo: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for (idx, selected) in state.snapshot_selection.selected.iter().enumerate() {
            if !*selected {
                continue;
            }
            if let Some(row) = state.snapshot_data.get(idx) {
                by_repo
                    .entry(row.repo_name.to_string())
                    .or_default()
                    .push(row.id.to_string());
            }
        }
        by_repo
    })
}

fn publish_all_snapshot_rows(state: &UiState) {
    let rows: Vec<ModelRc<StandardListViewItem>> = state
        .snapshot_data
        .iter()
        .enumerate()
        .map(|(idx, row)| {
            let selected = state
                .snapshot_selection
                .selected
                .get(idx)
                .copied()
                .unwrap_or(false);
            snapshot_table_row(row, selected)
        })
        .collect();
    state.snapshot_rows.set_vec(rows);
}

fn publish_recent_snapshot_rows(state: &UiState) {
    let rows: Vec<_> = state
        .snapshot_data
        .iter()
        .take(3)
        .map(|row| crate::RecentSnapshot {
            repo_name: row.repo_name.clone(),
            id: row.id.clone(),
            time: row.time_str.clone(),
            source: row.label.clone(),
            files: row.files.clone(),
            size: row.size.clone(),
        })
        .collect();
    state.recent_snapshot_rows.set_vec(rows);
}

fn snapshot_table_row(row: &SnapshotRowData, selected: bool) -> ModelRc<StandardListViewItem> {
    let id = if selected {
        SharedString::from(format!("{SELECTED_PREFIX}{}", row.id))
    } else {
        row.id.clone()
    };
    standard_row([
        id,
        row.time_str.clone(),
        row.hostname.clone(),
        row.label.clone(),
        row.files.clone(),
        row.size.clone(),
        row.added.clone(),
    ])
}

fn standard_row<const N: usize>(cells: [SharedString; N]) -> ModelRc<StandardListViewItem> {
    let items: Vec<StandardListViewItem> =
        cells.into_iter().map(StandardListViewItem::from).collect();
    ModelRc::new(VecModel::from(items))
}

pub(crate) fn apply_snapshot_selection(
    selection: &mut SnapshotSelection,
    len: usize,
    row: i32,
    toggle: bool,
    range: bool,
) -> Vec<usize> {
    if row < 0 || (row as usize) >= len {
        return Vec::new();
    }
    let old_selected = if selection.selected.len() == len {
        selection.selected.clone()
    } else {
        selection.reset(len);
        vec![false; len]
    };

    let row = row as usize;
    if let (true, Some(anchor)) = (range, selection.anchor) {
        let (lo, hi) = if anchor <= row {
            (anchor, row)
        } else {
            (row, anchor)
        };
        for selected in selection.selected.iter_mut() {
            *selected = false;
        }
        if let Some(range_slice) = selection.selected.get_mut(lo..=hi) {
            for selected in range_slice {
                *selected = true;
            }
        }
    } else if toggle {
        if let Some(selected) = selection.selected.get_mut(row) {
            selected.toggle();
        }
        selection.anchor = Some(row);
    } else {
        for selected in selection.selected.iter_mut() {
            *selected = false;
        }
        if let Some(selected) = selection.selected.get_mut(row) {
            *selected = true;
        }
        selection.anchor = Some(row);
    }

    old_selected
        .into_iter()
        .zip(selection.selected.iter().copied())
        .enumerate()
        .filter_map(|(idx, (old, new))| (old != new).then_some(idx))
        .collect()
}

pub(crate) fn sort_snapshot_data(
    data: &mut [SnapshotRowData],
    col_idx: i32,
    ascending: bool,
) -> bool {
    // Columns: 0=ID, 1=Time, 2=Host, 3=Label, 4=Files, 5=Size, 6=Added
    match col_idx {
        0 => data.sort_by(|a, b| a.id.cmp(&b.id)),
        1 => data.sort_by_key(|row| row.time_epoch),
        2 => data.sort_by(|a, b| a.hostname.cmp(&b.hostname)),
        3 => data.sort_by(|a, b| a.label.cmp(&b.label)),
        4 => data.sort_by(|a, b| match (a.nfiles, b.nfiles) {
            (Some(a), Some(b)) => a.cmp(&b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }),
        5 => data.sort_by(|a, b| match (a.size_bytes, b.size_bytes) {
            (Some(a), Some(b)) => a.cmp(&b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }),
        6 => data.sort_by(|a, b| match (a.added_bytes, b.added_bytes) {
            (Some(a), Some(b)) => a.cmp(&b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }),
        _ => return false,
    }
    if !ascending {
        data.reverse();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_updates_match_loaded_cards_by_name() {
        let mut state = UiState::new(None, None);
        state.repo_model.push(RepoInfo {
            name: "usb".into(),
            ..Default::default()
        });
        state.update_schedules(HashMap::from([
            ("nas".to_owned(), "6h".into()),
            ("usb".to_owned(), "Off".into()),
        ]));
        assert_eq!(
            state.repo_model.row_data(0).unwrap().schedule.as_str(),
            "Off"
        );
        assert_eq!(state.schedule_for("nas").as_str(), "Every 6 hours");
        state.update_schedules(HashMap::from([("usb".to_owned(), "2h".into())]));
        assert_eq!(
            state.repo_model.row_data(0).unwrap().schedule.as_str(),
            "Every 2 hours"
        );
        assert_eq!(state.schedule_for("nas").as_str(), "—");
    }

    fn snapshot(
        id: &str,
        repo_name: &str,
        time_epoch: i64,
        nfiles: Option<u64>,
        size_bytes: Option<u64>,
    ) -> SnapshotRowData {
        SnapshotRowData {
            id: id.into(),
            hostname: format!("host-{id}").into(),
            time_str: format!("time-{time_epoch}").into(),
            label: format!("label-{id}").into(),
            files: nfiles
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".to_string())
                .into(),
            size: size_bytes
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".to_string())
                .into(),
            added: size_bytes
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".to_string())
                .into(),
            nfiles,
            size_bytes,
            added_bytes: size_bytes,
            time_epoch,
            repo_name: repo_name.into(),
        }
    }

    fn source_info(label: &str, expanded: bool) -> SourceInfo {
        SourceInfo {
            observation: SharedString::default(),
            label: label.into(),
            paths: SharedString::default(),
            excludes: SharedString::default(),
            target_repos: SharedString::default(),
            expanded,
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
    fn selection_reports_only_changed_rows() {
        let mut selection = SnapshotSelection::default();
        selection.reset(4);

        assert_eq!(
            apply_snapshot_selection(&mut selection, 4, 1, false, false),
            vec![1]
        );
        assert_eq!(
            apply_snapshot_selection(&mut selection, 4, 3, true, false),
            vec![3]
        );
        assert_eq!(
            apply_snapshot_selection(&mut selection, 4, 2, false, true),
            vec![1, 2]
        );
        assert_eq!(selection.selected, vec![false, false, true, true]);
    }

    #[test]
    fn switching_or_losing_a_repository_clears_snapshots_and_selection() {
        for target in [Some("usb"), None] {
            let mut state = UiState::new(None, None);
            state.replace_snapshot_data(vec![snapshot("a", "nas", 10, None, None)]);
            apply_snapshot_selection(&mut state.snapshot_selection, 1, 0, false, false);
            state.retain_snapshots_for(Some("nas"));
            assert_eq!(state.snapshot_selection.count(), 1);
            assert_eq!(state.snapshot_rows.row_count(), 1);

            state.retain_snapshots_for(target);
            assert!(state.snapshot_data.is_empty());
            assert_eq!(state.snapshot_rows.row_count(), 0);
            assert_eq!(state.recent_snapshot_rows.row_count(), 0);
            assert_eq!(state.snapshot_selection.count(), 0);
        }
    }

    #[test]
    fn recent_snapshots_keep_restore_targets_when_the_full_table_is_sorted() {
        let mut state = UiState::new(None, None);
        state.snapshot_data = vec![
            snapshot("d", "nas", 40, None, None),
            snapshot("c", "usb", 30, None, None),
            snapshot("b", "nas", 20, None, None),
            snapshot("a", "usb", 10, None, None),
        ];
        publish_recent_snapshot_rows(&state);
        assert!(sort_snapshot_data(&mut state.snapshot_data, 1, true));

        assert_eq!(state.snapshot_data.first().unwrap().id.as_str(), "a");
        assert_eq!(state.recent_snapshot_rows.row_count(), 3);
        let first = state.recent_snapshot_rows.row_data(0).unwrap();
        assert_eq!(first.repo_name.as_str(), "nas");
        assert_eq!(first.id.as_str(), "d");
        assert_eq!(first.source.as_str(), "label-d");
    }

    #[test]
    fn sorting_resets_selection_and_preserves_row_alignment() {
        let mut rows = vec![
            snapshot("b", "repo-b", 20, Some(2), Some(200)),
            snapshot("a", "repo-a", 10, Some(1), Some(100)),
        ];
        let mut selection = SnapshotSelection {
            selected: vec![true, false],
            anchor: Some(0),
        };

        assert!(sort_snapshot_data(&mut rows, 0, true));
        selection.reset(rows.len());

        assert_eq!(rows.len(), 2);
        let first = rows.first().expect("non-empty");
        let second = rows.get(1).expect("len == 2");
        assert_eq!(first.id, SharedString::from("a"));
        assert_eq!(first.repo_name, SharedString::from("repo-a"));
        assert_eq!(second.id, SharedString::from("b"));
        assert_eq!(second.repo_name, SharedString::from("repo-b"));
        assert_eq!(selection.selected, vec![false, false]);
        assert_eq!(selection.anchor, None);
    }

    #[test]
    fn source_expansion_toggles_one_row_in_place() {
        let model = Rc::new(VecModel::from(vec![
            source_info("one", false),
            source_info("two", false),
        ]));

        assert!(toggle_source_row_expanded(&model, 1));

        assert_eq!(model.row_count(), 2);
        assert!(!model.row_data(0).unwrap().expanded);
        assert!(model.row_data(1).unwrap().expanded);
    }

    #[test]
    fn overview_distinguishes_empty_and_unreachable_repositories() {
        let mut state = UiState::new(None, None);
        state.source_cache = vec![source_data("docs")];
        state.observations.insert("a".into(), Some(HashMap::new()));
        state.observations.insert("b".into(), None);
        state.rebuild_overview_sources();
        let row = state.source_model.row_data(0).unwrap();
        assert_eq!(
            row.observation.as_str(),
            "No snapshots found\n1 repository unavailable"
        );
        state.observations.insert(
            "a".into(),
            Some(HashMap::from([("docs".into(), chrono::Utc::now())])),
        );
        state.rebuild_overview_sources();
        let row = state.source_model.row_data(0).unwrap();
        assert!(row.observation.starts_with("Last snapshot: "));
        assert!(
            row.observation
                .ends_with("\n1 of 2 repositories (1 unavailable)")
        );
    }

    fn source_data(label: &str) -> SourceInfoData {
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

    fn nav_labels(rows: &[SourceInfo]) -> Vec<String> {
        rows.iter().map(|r| r.label.to_string()).collect()
    }

    #[test]
    fn source_nav_uses_raw_rows_when_nothing_resolves() {
        let mut state = UiState::new(None, Some("docs".into()));
        state.forms = Some(FormsData {
            revision: 1,
            repo_names: Vec::new(),
            config: Ok(vykar_core::config::edit::EditableConfig::parse(
                "sources:\n  - /a/docs\n  - path: /r\n    label: r\n",
            )
            .unwrap()),
        });
        let (rows, unresolved, index) = state.rebuild_source_nav();
        assert_eq!(nav_labels(&rows), ["docs", "r"]);
        assert!(unresolved);
        assert_eq!(index, 0);
    }

    #[test]
    fn source_nav_selection_follows_the_label() {
        let mut state = UiState::new(None, Some("r".into()));
        state.source_cache = vec![source_data("docs"), source_data("r")];
        let (rows, unresolved, index) = state.rebuild_source_nav();
        assert_eq!(nav_labels(&rows), ["docs", "r"]);
        assert!(!unresolved);
        assert_eq!(index, 1);

        state.source_cache = vec![source_data("r"), source_data("docs")];
        assert_eq!(state.rebuild_source_nav().2, 0);

        state.source_cache = vec![source_data("docs")];
        assert_eq!(state.rebuild_source_nav().2, -1);
        // The label stays selected while it is missing.
        assert_eq!(state.selected_source.as_deref(), Some("r"));
    }

    #[test]
    fn select_source_stores_the_label() {
        let mut state = UiState::new(None, None);
        state.source_cache = vec![source_data("docs"), source_data("r")];
        state.rebuild_source_nav();
        assert!(state.select_source_at(1));
        assert_eq!(state.selected_source.as_deref(), Some("r"));
        assert!(!state.select_source_at(2));
        assert!(!state.select_source_at(-1));
        assert_eq!(state.selected_source.as_deref(), Some("r"));
    }

    #[test]
    fn existing_source_labels_combine_cache_and_forms() {
        let mut state = UiState::new(None, None);
        state.source_cache = vec![source_data("a")];
        state.forms = Some(FormsData {
            revision: 1,
            repo_names: Vec::new(),
            config: Ok(vykar_core::config::edit::EditableConfig::parse(
                "sources:\n  - path: /b\n    label: b\n",
            )
            .unwrap()),
        });
        assert_eq!(state.existing_source_labels(), ["a", "b"]);
    }
}
