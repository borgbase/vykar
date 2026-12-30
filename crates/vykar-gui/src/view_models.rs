use std::cmp::Ordering;
use std::collections::HashMap;

use crossbeam_channel::Sender;
use slint::{ModelRc, SharedString, StandardListViewItem, VecModel};
use vykar_core::app::views;
use vykar_core::config::ResolvedRepo;

use crate::messages::{FindSnapshotGroup, RepoInfoData, SourceInfoData, UiEvent};
use crate::{FindSnapshotGroup as UiFindSnapshotGroup, RepoInfo, SourceInfo};

/// Combine the latest probe with the cadence from the current configuration.
pub(crate) fn repo_card(d: &RepoInfoData, schedule: SharedString) -> RepoInfo {
    RepoInfo {
        name: d.name.clone(),
        url: d.url.clone(),
        snapshots: d.snapshots.clone(),
        last_snapshot: d.last_snapshot.clone(),
        original: d.original.clone(),
        compressed: d.compressed.clone(),
        compression_change: d.compression_change.clone(),
        chunks: d.chunks.clone(),
        size: d.size.clone(),
        schedule,
        has_error: d.has_error,
        error: d.error.clone(),
        warning: d.warning.clone(),
    }
}

/// Sole conversion site for the source DTO → Slint `SourceInfo`.
impl From<&SourceInfoData> for SourceInfo {
    fn from(d: &SourceInfoData) -> Self {
        SourceInfo {
            observation: SharedString::default(),
            label: d.label.clone(),
            paths: d.paths.clone(),
            folder_count: d.folder_count,
            target_repos: d.target_repo_names.join(", ").into(),
            all_repos: d.all_repos,
            expanded: false,
            detail_paths: d.detail_paths.clone(),
            detail_excludes: d.detail_excludes.clone(),
            detail_exclude_if_present: d.detail_exclude_if_present.clone(),
            detail_flags: d.detail_flags.clone(),
            detail_hooks: d.detail_hooks.clone(),
            detail_retention: d.detail_retention.clone(),
            detail_command_dumps: d.detail_command_dumps.clone(),
        }
    }
}

/// One row of a StandardTableView.
pub(crate) fn table_row<S: Into<SharedString>>(
    cells: impl IntoIterator<Item = S>,
) -> ModelRc<StandardListViewItem> {
    let items: Vec<StandardListViewItem> = cells
        .into_iter()
        .map(|cell| StandardListViewItem::from(cell.into()))
        .collect();
    ModelRc::new(VecModel::from(items))
}

pub(crate) fn to_table_model(rows: Vec<Vec<String>>) -> ModelRc<ModelRc<StandardListViewItem>> {
    let outer: Vec<ModelRc<StandardListViewItem>> = rows.into_iter().map(table_row).collect();
    ModelRc::new(VecModel::from(outer))
}

/// Order two cells of a sortable table column. Missing values (None) sort
/// last in either direction.
pub(crate) fn cmp_column<K: Ord>(a: Option<K>, b: Option<K>, ascending: bool) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) if ascending => a.cmp(&b),
        (Some(a), Some(b)) => b.cmp(&a),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub(crate) fn to_find_groups_model(groups: Vec<FindSnapshotGroup>) -> ModelRc<UiFindSnapshotGroup> {
    let items: Vec<UiFindSnapshotGroup> = groups
        .into_iter()
        .map(|g| {
            let row_count = g.rows.len() as i32;
            let table_rows: Vec<Vec<String>> = g
                .rows
                .into_iter()
                .map(|r| vec![r.path, r.mtime, r.size, r.status])
                .collect();
            UiFindSnapshotGroup {
                snapshot_id: g.snapshot_id.into(),
                snapshot_time: g.snapshot_time.into(),
                row_count,
                rows: to_table_model(table_rows),
            }
        })
        .collect();
    ModelRc::new(VecModel::from(items))
}

pub(crate) fn build_source_model_data(repos: &[ResolvedRepo]) -> Vec<SourceInfoData> {
    let mut items = Vec::new();
    // The first source of each label, as collect_source_summaries keeps it.
    let mut retention = HashMap::new();
    for source in repos.iter().flat_map(|r| &r.sources) {
        retention
            .entry(source.label.as_str())
            .or_insert(source.retention.as_ref());
    }

    for s in views::collect_source_summaries(repos) {
        items.push(SourceInfoData {
            detail_excludes: s.excludes.join("\n").into(),
            detail_exclude_if_present: s.exclude_if_present.join("\n").into(),
            detail_flags: s
                .options
                .iter()
                .map(|key| crate::form_common::toggle_label(key).unwrap_or(key))
                .collect::<Vec<_>>()
                .join(", ")
                .into(),
            detail_hooks: s.hooks.join("\n").into(),
            detail_retention: retention
                .get(s.label.as_str())
                .copied()
                .flatten()
                .map(crate::config_forms::resolved_retention)
                .unwrap_or_default()
                .into(),
            detail_command_dumps: s.command_dumps.join("\n").into(),
            ..SourceInfoData::new(s.label, &s.paths, s.target_repo_names)
        });
    }

    items
}

/// Build the per-repo sources model: those targeting the given repo, or all repos.
pub(crate) fn build_repo_source_model(
    items: &[SourceInfoData],
    current_repo: Option<&str>,
) -> Vec<SourceInfo> {
    items
        .iter()
        .filter(|d| {
            d.target_repo_names.is_empty()
                || current_repo
                    .map(|r| d.target_repo_names.iter().any(|n| n == r))
                    .unwrap_or(false)
        })
        .map(SourceInfo::from)
        .collect()
}

pub(crate) fn send_structured_data(ui_tx: &Sender<UiEvent>, repos: &[ResolvedRepo]) {
    let items = build_source_model_data(repos);
    let _ = ui_tx.send(UiEvent::SourceModelData { items });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(label: &str, target_repo_names: &[&str]) -> SourceInfoData {
        let repos = target_repo_names.iter().map(|s| (*s).to_string()).collect();
        SourceInfoData::new(label, &[] as &[&str], repos)
    }

    fn labels_of(model: &[SourceInfo]) -> Vec<String> {
        model.iter().map(|s| s.label.to_string()).collect()
    }

    #[test]
    fn empty_target_list_means_all_repos() {
        // Sources without a targets list appear for every repo, and also when
        // no repo is selected.
        let items = vec![source("everywhere", &[])];
        assert_eq!(
            labels_of(&build_repo_source_model(&items, None)),
            ["everywhere"]
        );
        assert_eq!(
            labels_of(&build_repo_source_model(&items, Some("any-repo"))),
            ["everywhere"]
        );
    }

    #[test]
    fn target_list_filters_by_current_repo() {
        let items = vec![
            source("docs", &["main"]),
            source("photos", &["main", "offsite"]),
            source("vm", &["offsite"]),
        ];
        assert_eq!(
            labels_of(&build_repo_source_model(&items, Some("main"))),
            ["docs", "photos"]
        );
        assert_eq!(
            labels_of(&build_repo_source_model(&items, Some("offsite"))),
            ["photos", "vm"]
        );
    }

    #[test]
    fn unmatched_repo_hides_targeted_sources() {
        let items = vec![source("docs", &["main"]), source("any", &[])];
        // "any" is still visible (empty target = all); "docs" is filtered out.
        assert_eq!(
            labels_of(&build_repo_source_model(&items, Some("other"))),
            ["any"]
        );
    }

    #[test]
    fn no_selected_repo_shows_only_untargeted_sources() {
        let items = vec![source("docs", &["main"]), source("any", &[])];
        assert_eq!(labels_of(&build_repo_source_model(&items, None)), ["any"]);
    }

    #[test]
    fn missing_column_values_sort_last_in_both_directions() {
        let mut values = vec![Some(2), None, Some(1), None, Some(3)];
        values.sort_by(|a, b| cmp_column(*a, *b, true));
        assert_eq!(values, [Some(1), Some(2), Some(3), None, None]);
        values.sort_by(|a, b| cmp_column(*a, *b, false));
        assert_eq!(values, [Some(3), Some(2), Some(1), None, None]);
    }
}
