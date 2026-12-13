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
            excludes: d.excludes.clone(),
            target_repos: d.target_repos.clone(),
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

pub(crate) fn to_table_model(rows: Vec<Vec<String>>) -> ModelRc<ModelRc<StandardListViewItem>> {
    let outer: Vec<ModelRc<StandardListViewItem>> = rows
        .into_iter()
        .map(|row| {
            let items: Vec<StandardListViewItem> = row
                .into_iter()
                .map(|cell| StandardListViewItem::from(SharedString::from(cell)))
                .collect();
            ModelRc::new(VecModel::from(items))
        })
        .collect();
    ModelRc::new(VecModel::from(outer))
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

pub(crate) fn collect_repo_names(repos: &[ResolvedRepo]) -> Vec<SharedString> {
    repos
        .iter()
        .map(|repo| SharedString::from(repo.label_or_url().to_string()))
        .collect()
}

pub(crate) fn build_source_model_data(
    repos: &[ResolvedRepo],
) -> (Vec<SourceInfoData>, Vec<SharedString>) {
    let mut items = Vec::new();
    let mut labels = Vec::new();

    for s in views::collect_source_summaries(repos) {
        labels.push(SharedString::from(s.label.clone()));
        items.push(SourceInfoData {
            label: s.label.into(),
            paths: s.paths.join(", ").into(),
            excludes: s.excludes.join(", ").into(),
            target_repos: s.target_repos.into(),
            target_repo_names: s.target_repo_names,
            detail_paths: s.paths.join("\n").into(),
            detail_excludes: s.excludes.join("\n").into(),
            detail_exclude_if_present: s.exclude_if_present.join("\n").into(),
            detail_flags: s
                .options
                .iter()
                .map(|name| match name.as_str() {
                    "one_file_system" => "Stay on one file system",
                    "git_ignore" => "Respect .gitignore files",
                    "xattrs" => "Back up extended attributes",
                    other => other,
                })
                .collect::<Vec<_>>()
                .join(", ")
                .into(),
            detail_hooks: s.hooks.join("\n").into(),
            detail_retention: s
                .retention
                .iter()
                .map(|rule| match rule.split_once(": ") {
                    Some(("keep_last", count)) => format!("Keep last {count}"),
                    Some(("keep_within", duration)) => format!("Keep everything within {duration}"),
                    Some((key, count)) if key.starts_with("keep_") => {
                        format!("Keep {count} {}", key.trim_start_matches("keep_"))
                    }
                    _ => rule.clone(),
                })
                .collect::<Vec<_>>()
                .join(", ")
                .into(),
            detail_command_dumps: s.command_dumps.join("\n").into(),
        });
    }

    (items, labels)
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
    let _ = ui_tx.send(UiEvent::RepoNames(collect_repo_names(repos)));

    let (items, labels) = build_source_model_data(repos);
    let _ = ui_tx.send(UiEvent::SourceModelData { items, labels });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(label: &str, target_repo_names: &[&str]) -> SourceInfoData {
        SourceInfoData {
            label: label.into(),
            paths: SharedString::default(),
            excludes: SharedString::default(),
            target_repos: target_repo_names.join(", ").into(),
            target_repo_names: target_repo_names.iter().map(|s| (*s).to_string()).collect(),
            detail_paths: SharedString::default(),
            detail_excludes: SharedString::default(),
            detail_exclude_if_present: SharedString::default(),
            detail_flags: SharedString::default(),
            detail_hooks: SharedString::default(),
            detail_retention: SharedString::default(),
            detail_command_dumps: SharedString::default(),
        }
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
}
