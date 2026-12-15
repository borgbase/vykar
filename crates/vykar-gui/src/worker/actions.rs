use std::collections::BTreeMap;

use chrono::{DateTime, Local, Utc};
use vykar_core::app::service::HookedCommand;
use vykar_core::app::views::format_mtime_nanos;
use vykar_core::commands;
use vykar_core::commands::find::{FileStatus, FindFilter, FindScope};
use vykar_core::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use vykar_core::repo::OpenOptions;
use vykar_core::repo::control::FnMutSink;

use crate::messages::{AppCommand, DiffResultRow, FindResultRow, FindSnapshotGroup, UiEvent};
use crate::repo_helpers::{PassphraseRun, find_repo_for_snapshot, send_log};
use vykar_common::display::format_bytes;
use vykar_types::error::VykarError;

use super::WorkerContext;
use super::shared::{OpGuard, with_hooked_repo_op, with_open_repo_op};

pub(super) fn handle_restore_selected(
    ctx: &mut WorkerContext,
    repo_name: String,
    snapshot: String,
    dest: String,
    paths: Vec<String>,
) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Restoring selected items…",
    );
    // Taken after `OpGuard::ui`, which installs a fresh token at operation
    // start (see `with_open_repo_op`).
    let cancel = ctx.cancel_requested.current();

    match find_repo_for_snapshot(
        &ctx.runtime.repos,
        &repo_name,
        &snapshot,
        &mut ctx.service,
        OpenOptions::new(),
        &cancel,
    ) {
        Ok(PassphraseRun::Ran((repo, mut handle))) => {
            let path_set: std::collections::HashSet<String> = paths.into_iter().collect();
            let req = RestoreRequest {
                snapshot: &snapshot,
                dest: &dest,
                selection: RestoreSelection::Paths(&path_set),
                options: RestoreOptions {
                    xattrs_enabled: repo.config.xattrs.enabled,
                    ..Default::default()
                },
            };
            match commands::restore::run_on_repo(&mut handle, &req, None, &cancel) {
                Ok(stats) => {
                    send_log(
                        &ctx.ui_tx,
                        format!(
                            "Restored selected items from {} -> {} (files={}, dirs={}, symlinks={}, bytes={})",
                            snapshot,
                            dest,
                            stats.files,
                            stats.dirs,
                            stats.symlinks,
                            format_bytes(stats.total_bytes),
                        ),
                    );
                    for w in &stats.warnings {
                        send_log(&ctx.ui_tx, format!("warning: {w}"));
                    }
                    if stats.warnings_suppressed > 0 {
                        send_log(
                            &ctx.ui_tx,
                            format!(
                                "warning: {} additional metadata warnings suppressed",
                                stats.warnings_suppressed
                            ),
                        );
                    }
                    let _ = ctx.ui_tx.send(UiEvent::RestoreFinished {
                        success: true,
                        message: format!(
                            "files={}, dirs={}, symlinks={}, bytes={}",
                            stats.files,
                            stats.dirs,
                            stats.symlinks,
                            format_bytes(stats.total_bytes),
                        ),
                    });
                }
                Err(e) => {
                    let message = if matches!(e, VykarError::RestoreSourceUnreadable(_))
                        && !e.is_removed_during_read()
                    {
                        format!(
                            "{e}. To restore the intact files, run \
                             `vykar restore --continue-on-error` from the command line."
                        )
                    } else {
                        e.to_string()
                    };
                    guard.fail(format!("Restore failed: {message}"));
                    let _ = ctx.ui_tx.send(UiEvent::RestoreFinished {
                        success: false,
                        message,
                    });
                }
            }
        }
        Ok(PassphraseRun::Canceled) => {
            send_log(
                &ctx.ui_tx,
                format!("[{repo_name}] passphrase prompt canceled; restore skipped."),
            );
            let _ = ctx.ui_tx.send(UiEvent::RestoreFinished {
                success: false,
                message: "Passphrase required".to_string(),
            });
        }
        Err(e) => {
            guard.fail(format!("Failed to resolve snapshot: {e}"));
            let _ = ctx.ui_tx.send(UiEvent::RestoreFinished {
                success: false,
                message: format!("{e}"),
            });
        }
    }
}

pub(super) fn handle_delete_snapshots(
    ctx: &mut WorkerContext,
    repo_name: String,
    snapshot_names: Vec<String>,
) {
    if snapshot_names.is_empty() {
        return;
    }

    let prompt = if let [only] = snapshot_names.as_slice() {
        format!("Are you sure you want to delete snapshot {only} from {repo_name}?")
    } else {
        format!(
            "Are you sure you want to delete {} snapshots from {repo_name}?\n\nThis is a batch \
             operation: either all selected snapshots are deleted, or none.",
            snapshot_names.len()
        )
    };
    let confirmed = tinyfiledialogs::message_box_yes_no(
        "Delete snapshots",
        &prompt,
        tinyfiledialogs::MessageBoxIcon::Question,
        tinyfiledialogs::YesNo::No,
    );

    if confirmed == tinyfiledialogs::YesNo::No {
        send_log(&ctx.ui_tx, "Snapshot deletion cancelled.");
        return;
    }

    let status = if snapshot_names.len() == 1 {
        "Deleting snapshot…"
    } else {
        "Deleting snapshots…"
    };

    // Single batch call: validates all names up front and runs in one
    // session (see `commands::delete::run_on_repo`). Avoids per-row partial
    // failures and a session registration per row. A pre-mutation
    // validation failure (e.g. SnapshotNotFound) leaves the repo untouched, so
    // one error covers the whole batch.
    let names: Vec<&str> = snapshot_names.iter().map(String::as_str).collect();
    let removed = match with_open_repo_op(ctx, &repo_name, status, "delete", |_, r, cancel| {
        commands::delete::run_on_repo(r, &names, false, cancel)
    }) {
        Ok(r) => r,
        Err(_) => return,
    };

    if let [name] = removed.as_slice() {
        send_log(
            &ctx.ui_tx,
            format!("[{repo_name}] Deleted snapshot '{name}'; compact reclaims its space"),
        );
    } else {
        send_log(
            &ctx.ui_tx,
            format!(
                "[{repo_name}] Deleted {} snapshots; compact reclaims their space",
                removed.len(),
            ),
        );
    }
    let _ = ctx
        .app_tx
        .send(AppCommand::RefreshRepoAfterAction { repo_name });
}

fn send_diff_error(
    ctx: &WorkerContext,
    repo_name: String,
    snapshot_a: String,
    snapshot_b: String,
    message: String,
) {
    let _ = ctx.ui_tx.send(UiEvent::DiffResultsData {
        repo_name,
        snapshot_a,
        snapshot_b,
        base_snapshot: String::new(),
        target_snapshot: String::new(),
        rows: Vec::new(),
        error: Some(message),
    });
}

pub(super) fn handle_diff_snapshots(
    ctx: &mut WorkerContext,
    repo_name: String,
    snapshot_a: String,
    snapshot_b: String,
) {
    // Diff is the one conventional handler that must also push a result event
    // on failure, so it consumes `with_open_repo_op`'s reason string.
    let result = match with_open_repo_op(
        ctx,
        &repo_name,
        "Comparing snapshots…",
        "diff",
        |_, r, cancel| commands::diff::run_on_repo(r, &snapshot_a, &snapshot_b, cancel),
    ) {
        Ok(r) => r,
        Err(reason) => {
            send_diff_error(ctx, repo_name, snapshot_a, snapshot_b, reason);
            return;
        }
    };

    let rows: Vec<DiffResultRow> = result
        .entries
        .iter()
        .map(|entry| DiffResultRow {
            change: entry.change,
            path: entry.path.clone(),
            old_size_bytes: entry.old_size,
            new_size_bytes: entry.new_size,
            delta_bytes: entry.size_delta,
        })
        .collect();
    send_log(
        &ctx.ui_tx,
        format!(
            "[{repo_name}] Compared {} and {}: {} file changes",
            result.base_snapshot,
            result.target_snapshot,
            rows.len(),
        ),
    );
    let _ = ctx.ui_tx.send(UiEvent::DiffResultsData {
        repo_name,
        snapshot_a,
        snapshot_b,
        base_snapshot: result.base_snapshot,
        target_snapshot: result.target_snapshot,
        rows,
        error: None,
    });
}

pub(super) fn handle_prune_repo(ctx: &mut WorkerContext, repo_name: String) {
    let Ok((stats, _)) = with_hooked_repo_op(
        ctx,
        &repo_name,
        "Pruning snapshots…",
        HookedCommand::Prune,
        |repo, r, cancel| {
            commands::prune::run_on_repo(
                r,
                &repo.config,
                &commands::prune::PruneRequest {
                    sources: &repo.sources,
                    ..Default::default()
                },
                cancel,
            )
        },
    ) else {
        return;
    };

    send_log(
        &ctx.ui_tx,
        format!(
            "[{repo_name}] Pruned {} snapshots (kept {}); compact reclaims their space",
            stats.pruned, stats.kept,
        ),
    );
    let _ = ctx
        .app_tx
        .send(AppCommand::RefreshRepoAfterAction { repo_name });
}

pub(super) fn handle_verify_data(ctx: &mut WorkerContext, repo_name: String) {
    let ui_tx = ctx.ui_tx.clone();
    let Ok(result) = with_hooked_repo_op(
        ctx,
        &repo_name,
        "Verifying backup data…",
        HookedCommand::Check,
        |repo, r, cancel| {
            let progress = FnMutSink::new(|event| {
                let status = crate::progress::format_check_status(&repo_name, &event);
                let _ = ui_tx.send(UiEvent::Status(status));
            });
            // Like standalone check --verify-data, check all data regardless
            // of the scheduled check budget and never request repairs.
            let result = commands::check::run_on_repo(
                r,
                &repo.config,
                &commands::check::CheckRequest {
                    verify_data: true,
                    ..Default::default()
                },
                Some(&progress),
                cancel,
            )?;
            for error in &result.errors {
                send_log(
                    &ui_tx,
                    format!("[{repo_name}] [{}] {}", error.context, error.message),
                );
            }
            if !result.errors.is_empty() {
                return Err(VykarError::Other(format!(
                    "Found {} integrity error(s). See the log for details.",
                    result.errors.len()
                )));
            }
            Ok(result)
        },
    ) else {
        return;
    };
    let summary = format!(
        "[{repo_name}] Verification complete. Checked {} snapshots and verified {} chunks. No errors found.",
        result.snapshots_checked, result.chunks_data_verified
    );
    send_log(&ui_tx, summary.clone());
    let _ = ui_tx.send(UiEvent::Status(summary));
}

pub(super) fn handle_find_files(
    ctx: &mut WorkerContext,
    repo_name: String,
    name_pattern: String,
    generation: i32,
) {
    // Built before the operation starts: a bad pattern is a user input error,
    // not a repository failure, so it never opens a repo.
    let filter = match FindFilter::build(None, None, Some(&name_pattern), None, None, None, None) {
        Ok(f) => f,
        Err(e) => {
            // No OpGuard is in scope yet, so surface the error in the status
            // bar explicitly — the log line alone is easy to miss.
            let msg = format!("Invalid name pattern: {e}");
            send_log(&ctx.ui_tx, msg.clone());
            let _ = ctx.ui_tx.send(UiEvent::ErrorStatus(msg));
            return;
        }
    };
    let scope = FindScope {
        source_label: None,
        last_n: None,
    };

    let Ok(timelines) = with_open_repo_op(
        ctx,
        &repo_name,
        "Searching files…",
        "find",
        |_, r, cancel| commands::find::run_on_repo(r, &scope, &filter, cancel),
    ) else {
        return;
    };

    let mut by_snap: BTreeMap<(DateTime<Utc>, String), Vec<FindResultRow>> = BTreeMap::new();
    let mut total_hits: usize = 0;
    for tl in &timelines {
        for ah in &tl.hits {
            by_snap
                .entry((ah.hit.snapshot_time, ah.hit.snapshot_name.clone()))
                .or_default()
                .push(FindResultRow {
                    path: tl.path.clone(),
                    mtime: format_mtime_nanos(ah.hit.mtime, &Local).unwrap_or_default(),
                    size: format_bytes(ah.hit.size),
                    status: match ah.status {
                        FileStatus::Added => "Added".to_string(),
                        FileStatus::Modified => "Modified".to_string(),
                        FileStatus::Unchanged => "Unchanged".to_string(),
                    },
                });
            total_hits += 1;
        }
    }
    // Newest snapshot first.
    let groups: Vec<FindSnapshotGroup> = by_snap
        .into_iter()
        .rev()
        .map(|((ts, id), rows)| {
            let local: DateTime<Local> = ts.with_timezone(&Local);
            FindSnapshotGroup {
                snapshot_id: id,
                snapshot_time: local.format("%Y-%m-%d %H:%M:%S").to_string(),
                rows,
            }
        })
        .collect();
    send_log(
        &ctx.ui_tx,
        format!(
            "[{repo_name}] Find '{}': {} paths, {} total hits, {} snapshots",
            name_pattern,
            timelines.len(),
            total_hits,
            groups.len(),
        ),
    );
    let _ = ctx.ui_tx.send(UiEvent::FindResultsData {
        generation,
        repo_name,
        groups,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::test_support::{Harness, cmd_append, drain, harness, snapshot_harness};

    fn yaml_str(s: &str) -> String {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    }

    /// A worker over an initialized repo `nas` (AES-256-GCM, the test
    /// passphrase in its config) with one source and the given global hooks.
    fn prune_harness(hooks: &[(&str, String)]) -> Harness {
        let h = harness(|tmp| {
            let source = tmp.join("source");
            std::fs::create_dir_all(&source).unwrap();
            std::fs::write(source.join("a.txt"), b"a").unwrap();
            let hooks = hooks
                .iter()
                .map(|(k, v)| format!("  {k}: {}\n", yaml_str(v)))
                .collect::<Vec<_>>()
                .concat();
            format!(
                "repositories:\n  - url: {}\n    label: nas\n\
                 encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
                 cache_dir: {}\n\
                 retention:\n  keep_last: 1\n\
                 hooks:\n{hooks}\
                 sources:\n  - path: {}\n    label: src\n",
                yaml_str(&tmp.join("repo").display().to_string()),
                yaml_str(vykar_core::testing::TEST_PASSPHRASE),
                yaml_str(&tmp.join("cache").display().to_string()),
                yaml_str(&source.display().to_string()),
            )
        });
        vykar_core::testing::with_cheap_kdf(|| {
            commands::init::run(
                &h.ctx.runtime.repos.first().unwrap().config,
                vykar_core::testing::TEST_PASSPHRASE,
            )
        })
        .unwrap();
        h
    }

    /// Restoring selected items opens the repository once: the lookup's handle
    /// is the one the restore reads from.
    #[test]
    fn restore_selected_opens_the_repository_once() {
        let mut h = snapshot_harness();
        super::super::snapshots::handle_fetch_snapshot_contents(
            &mut h.ctx,
            "nas".into(),
            "latest".into(),
        );
        let path = h
            .ui_rx
            .try_iter()
            .find_map(|e| match e {
                UiEvent::SnapshotContentsData { items, .. } => items
                    .into_iter()
                    .find(|i| i.path.ends_with("a.txt"))
                    .map(|i| i.path),
                _ => None,
            })
            .expect("the snapshot lists a.txt");
        let dest = h.tmp.path().join("restored");

        let ((), opens) = vykar_core::testing::count_repo_opens(|| {
            handle_restore_selected(
                &mut h.ctx,
                "nas".into(),
                "latest".into(),
                dest.display().to_string(),
                vec![path.clone()],
            )
        });

        assert_eq!(opens, 1);
        let events: Vec<UiEvent> = h.ui_rx.try_iter().collect();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, UiEvent::RestoreFinished { success: true, .. })),
            "{events:?}"
        );
        assert_eq!(std::fs::read(dest.join(&path)).unwrap(), b"hello");
    }

    #[test]
    fn verify_data_checks_the_snapshot_and_reports_progress() {
        let mut h = snapshot_harness();
        handle_verify_data(&mut h.ctx, "nas".into());
        let events: Vec<_> = h.ui_rx.try_iter().collect();
        assert!(
            !events.iter().any(|e| matches!(e, UiEvent::ErrorStatus(_))),
            "{events:?}"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, UiEvent::Status(s) if s.contains("verifying data"))),
            "{events:?}"
        );
        assert!(events.iter().any(|e| matches!(e, UiEvent::LogEntry { message, .. }
            if message.contains("[nas] Verification complete") && message.contains("Checked 1 snapshot"))), "{events:?}");
    }

    #[test]
    fn prune_runs_prune_hooks() {
        let log = tempfile::tempdir().unwrap();
        let log = log.path().join("hooks.log");
        let mut h = prune_harness(&[
            ("before_prune", cmd_append(&log, "before_prune")),
            ("after_prune", cmd_append(&log, "after_prune")),
            ("finally_prune", cmd_append(&log, "finally_prune")),
        ]);

        handle_prune_repo(&mut h.ctx, "nas".into());
        let (logs, errors) = drain(&h.ui_rx);

        let lines: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(|l| l.trim().to_string())
            .collect();
        assert_eq!(lines, ["before_prune", "after_prune", "finally_prune"]);
        assert!(errors.is_empty(), "{errors:?}");
        assert!(logs.iter().any(|l| l.contains("Pruned")), "{logs:?}");
        assert!(h.tmp.path().join("cache").exists());
    }

    /// A prune queues a refresh of its repository only: no fetch of every
    /// repo, and the snapshot table is reloaded by the model that refresh emits.
    #[test]
    fn prune_refreshes_only_its_repo() {
        let mut h = prune_harness(&[]);

        handle_prune_repo(&mut h.ctx, "nas".into());

        let cmds: Vec<AppCommand> = h.app_rx.try_iter().collect();
        assert!(
            matches!(cmds.as_slice(), [AppCommand::RefreshRepoAfterAction { repo_name }] if repo_name == "nas"),
            "{cmds:?}"
        );
    }

    #[test]
    fn prune_hook_skip_is_logged_not_failed() {
        let mut h = prune_harness(&[("before_prune", "exit 75".to_string())]);

        handle_prune_repo(&mut h.ctx, "nas".into());
        let (logs, errors) = drain(&h.ui_rx);

        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            logs.iter()
                .any(|l| l.contains("prune skipped") && l.contains("requested skip")),
            "{logs:?}"
        );
        assert!(!logs.iter().any(|l| l.contains("Pruned")), "{logs:?}");
    }

    #[test]
    fn prune_after_hook_failure_is_a_logged_warning() {
        let mut h = prune_harness(&[("after_prune", "exit 3".to_string())]);

        handle_prune_repo(&mut h.ctx, "nas".into());
        let (logs, errors) = drain(&h.ui_rx);

        assert!(errors.is_empty(), "{errors:?}");
        assert!(logs.iter().any(|l| l.contains("hook warning")), "{logs:?}");
    }

    #[test]
    fn prune_before_hook_failure_fails_once() {
        let mut h = prune_harness(&[("before_prune", "exit 3".to_string())]);

        handle_prune_repo(&mut h.ctx, "nas".into());
        let (_, errors) = drain(&h.ui_rx);

        assert!(
            matches!(errors.as_slice(), [e] if e.contains("prune failed")),
            "{errors:?}"
        );
    }
}
