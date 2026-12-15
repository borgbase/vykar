use crossbeam_channel::Sender;
use vykar_core::app::views::SnapshotRowView;
use vykar_core::commands::list;
use vykar_core::repo::OpenOptions;

use crate::messages::{SnapshotRowData, UiEvent};
use crate::repo_helpers::{
    PassphraseRun, find_repo_for_snapshot, run_with_passphrase, select_repos, send_log,
};

use super::WorkerContext;
use super::shared::OpGuard;

pub(super) fn handle_refresh_snapshots(ctx: &mut WorkerContext, repo_selector: String) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Loading snapshots…",
    );

    let repos_to_scan = match select_repos(&ctx.runtime.repos, &repo_selector) {
        Ok(repos) => repos,
        Err(e) => {
            guard.fail(format!("Failed to select repository: {e}"));
            return;
        }
    };

    let mut data = Vec::new();
    // Aggregate per-repo failures into a single `guard.fail` after the loop so a
    // partial failure yields "N of M refreshed; [X] failed: …" rather than a
    // misleading all-red status when only some repos failed.
    let total = repos_to_scan.len();
    let mut failures: Vec<(String, String)> = Vec::new();

    for repo in repos_to_scan {
        if ctx.cancel_requested.is_cancelled() {
            break;
        }
        let repo_name = repo.label_or_url().to_string();
        let outcome = run_with_passphrase(&mut ctx.service, repo, |pass| {
            list::list_snapshots_with_stats(&repo.config, pass)
        });

        let listing = match outcome {
            Ok(PassphraseRun::Ran(listing)) => listing,
            Ok(PassphraseRun::Canceled) => {
                send_log(
                    &ctx.ui_tx,
                    format!("[{repo_name}] passphrase prompt canceled; skipping."),
                );
                continue;
            }
            Err(e) => {
                send_log(
                    &ctx.ui_tx,
                    format!("[{repo_name}] snapshot listing failed: {e}"),
                );
                failures.push((repo_name.clone(), format!("{e}")));
                continue;
            }
        };

        // Say so rather than rendering a silently short snapshot table.
        if let Some(msg) = vykar_core::repo::snapshot_cache::describe_skipped(&listing.hidden) {
            send_log(&ctx.ui_tx, format!("[{repo_name}] {msg}"));
        }

        let mut snapshots = listing.snapshots;
        snapshots.sort_by_key(|(s, _)| s.time);
        for (s, stats) in snapshots {
            let row = SnapshotRowView::new(&s, stats.as_ref());
            data.push(SnapshotRowData {
                id: row.id.into(),
                hostname: row.hostname.into(),
                time_str: row.time.into(),
                label: row.label.into(),
                files: row.files.into(),
                size: row.size.into(),
                added: row.added.into(),
                nfiles: row.nfiles,
                size_bytes: row.size_bytes,
                added_bytes: row.added_bytes,
                time_epoch: row.time_epoch,
                repo_name: repo_name.clone().into(),
            });
        }
    }

    if !failures.is_empty() {
        let detail = failures
            .iter()
            .map(|(name, reason)| format!("[{name}] {reason}"))
            .collect::<Vec<_>>()
            .join("; ");
        let refreshed = total.saturating_sub(failures.len());
        guard.fail(format!(
            "{refreshed} of {total} repositories refreshed; {} failed: {detail}",
            failures.len()
        ));
    }

    let _ = ctx.ui_tx.send(UiEvent::SnapshotTableData {
        repo_selector,
        data,
    });
}

pub(super) fn handle_fetch_snapshot_contents(
    ctx: &mut WorkerContext,
    repo_name: String,
    snapshot_name: String,
) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Loading snapshot contents…",
    );
    // Taken after `OpGuard::ui`, which installs a fresh token at operation
    // start.
    let cancel = ctx.cancel_requested.current();

    match find_repo_for_snapshot(
        &ctx.runtime.repos,
        &repo_name,
        &snapshot_name,
        &mut ctx.service,
        OpenOptions::new(),
        &cancel,
    ) {
        Ok(PassphraseRun::Ran((repo, mut handle))) => {
            let mut items = Vec::new();
            let listed = list::for_each_listed_item_on_repo(
                &mut handle,
                &snapshot_name,
                None,
                &cancel,
                |item| {
                    items.push(item);
                    Ok(())
                },
            );
            match listed {
                Ok(source_paths) => {
                    send_log(
                        &ctx.ui_tx,
                        format!(
                            "Loaded {} item(s) from snapshot {} in [{}]",
                            items.len(),
                            snapshot_name,
                            repo.label_or_url()
                        ),
                    );

                    let _ = ctx.ui_tx.send(UiEvent::SnapshotContentsData {
                        repo_name: repo_name.clone(),
                        snapshot_name: snapshot_name.clone(),
                        items,
                        source_paths,
                        error: None,
                    });
                }
                Err(e) => {
                    guard.fail(format!("Failed to load snapshot items: {e}"));
                    send_contents_error(&ctx.ui_tx, repo_name, snapshot_name, e.to_string());
                }
            }
        }
        Ok(PassphraseRun::Canceled) => {
            send_log(
                &ctx.ui_tx,
                format!("[{repo_name}] passphrase prompt canceled; skipping."),
            );
            send_contents_error(
                &ctx.ui_tx,
                repo_name,
                snapshot_name,
                "Passphrase required".to_string(),
            );
        }
        Err(e) => {
            guard.fail(format!("Failed to resolve snapshot: {e}"));
            send_contents_error(&ctx.ui_tx, repo_name, snapshot_name, e.to_string());
        }
    }
}

/// Tell the restore window that loading a snapshot's contents failed.
fn send_contents_error(
    ui_tx: &Sender<UiEvent>,
    repo_name: String,
    snapshot_name: String,
    message: String,
) {
    let _ = ui_tx.send(UiEvent::SnapshotContentsData {
        repo_name,
        snapshot_name,
        items: Vec::new(),
        source_paths: Vec::new(),
        error: Some(message),
    });
}

#[cfg(test)]
mod tests {
    use vykar_core::commands::init;

    use super::super::test_support::{Harness, harness, snapshot_harness, yaml_str};
    use super::*;

    /// A worker over an initialized repo `nas` (AES-256-GCM, the test
    /// passphrase in its config) with one source.
    fn initialized_harness() -> Harness {
        let h = harness(|tmp| {
            let source = tmp.join("source");
            std::fs::create_dir_all(&source).unwrap();
            format!(
                "repositories:\n  - url: {}\n    label: nas\n\
                 encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
                 cache_dir: {}\n\
                 sources:\n  - path: {}\n    label: src\n",
                yaml_str(&tmp.join("repo").display().to_string()),
                yaml_str(vykar_core::testing::TEST_PASSPHRASE),
                yaml_str(&tmp.join("cache").display().to_string()),
                yaml_str(&source.display().to_string()),
            )
        });
        vykar_core::testing::with_cheap_kdf(|| {
            init::run(
                &h.ctx.runtime.repos.first().unwrap().config,
                vykar_core::testing::TEST_PASSPHRASE,
            )
        })
        .unwrap();
        h
    }

    /// A failed contents fetch reaches the restore window as an error event
    /// (instead of leaving it on "Loading contents…"), and the footer still
    /// gets its error.
    #[test]
    fn contents_fetch_failure_reaches_the_restore_window() {
        let mut h = initialized_harness();

        handle_fetch_snapshot_contents(&mut h.ctx, "nas".into(), "deadbeef".into());

        let events: Vec<UiEvent> = h.ui_rx.try_iter().collect();
        let contents: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                UiEvent::SnapshotContentsData {
                    repo_name,
                    snapshot_name,
                    items,
                    source_paths,
                    error,
                } => Some((repo_name, snapshot_name, items, source_paths, error)),
                _ => None,
            })
            .collect();
        assert_eq!(contents.len(), 1);
        let (repo_name, snapshot_name, items, source_paths, error) = *contents.first().unwrap();
        assert_eq!(repo_name.as_str(), "nas");
        assert_eq!(snapshot_name.as_str(), "deadbeef");
        assert!(items.is_empty() && source_paths.is_empty());
        let error = error.as_deref().expect("a failure carries its error");
        assert!(error.contains("deadbeef"), "{error}");
        assert!(
            events.iter().any(|e| matches!(
                e,
                UiEvent::ErrorStatus(m) if m.starts_with("Failed to resolve snapshot")
            )),
            "the footer still reports the failure"
        );
    }

    /// The contents load opens the repository once: the lookup's handle is
    /// the one the listing is read from.
    #[test]
    fn contents_fetch_opens_the_repository_once() {
        let mut h = snapshot_harness();

        let ((), opens) = vykar_core::testing::count_repo_opens(|| {
            handle_fetch_snapshot_contents(&mut h.ctx, "nas".into(), "latest".into())
        });

        assert_eq!(opens, 1);
        let events: Vec<UiEvent> = h.ui_rx.try_iter().collect();
        let contents: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                UiEvent::SnapshotContentsData {
                    items,
                    source_paths,
                    error,
                    ..
                } => Some((items, source_paths, error)),
                _ => None,
            })
            .collect();
        assert_eq!(contents.len(), 1);
        let (items, source_paths, error) = *contents.first().unwrap();
        assert_eq!(error, &None);
        assert!(!source_paths.is_empty());
        assert!(
            items.iter().any(|i| i.path.ends_with("a.txt")),
            "{:?}",
            items.iter().map(|i| &i.path).collect::<Vec<_>>()
        );
        assert!(
            !events.iter().any(|e| matches!(e, UiEvent::ErrorStatus(_))),
            "{events:?}"
        );
    }
}
