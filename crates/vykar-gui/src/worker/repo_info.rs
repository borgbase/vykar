use std::collections::HashMap;

use slint::SharedString;
use vykar_core::app::views::format_last_snapshot;
use vykar_core::app::{AppService, passphrase};
use vykar_core::commands::info::InfoStats;
use vykar_core::config;
use vykar_types::error::VykarError;

use crate::messages::{RepoInfoData, SnapshotRefresh, UiEvent};
use crate::repo_helpers::{
    FOLDER_MISSING, InitTarget, NOT_EMPTY, PassphraseRun, classify_init_target,
    run_with_passphrase, send_log,
};
use vykar_common::display::format_bytes;

use super::WorkerContext;
use super::repo_setup::{init_repo_interactive, needs_upgrade_card, upgrade_repo_interactive};
use super::shared::{OpGuard, RepoFailures, log_prompt_canceled, select_repo_or_fail};

/// Placeholder shown for metric cells of a repo that failed to load.
const METRIC_PLACEHOLDER: &str = "\u{2014}"; // em dash

fn load_error(message: &str) -> &'static str {
    let lower = message.to_lowercase();
    if lower.contains("connection refused") {
        "Connection refused. Check that the backup server is running."
    } else if lower.contains("timed out") {
        "Connection timed out. Check the network and server address."
    } else if lower.contains("permission denied") {
        "Access denied. Check the repository permissions."
    } else {
        "Unable to load repository. See the log for details."
    }
}

fn compression_change(original: u64, compressed: u64) -> SharedString {
    if original == 0 {
        return METRIC_PLACEHOLDER.into();
    }
    // Round to the nearest percent without overflowing for large repositories.
    let difference = u128::from(original.abs_diff(compressed));
    let total = u128::from(original);
    let percent = (100 * difference + total / 2) / total;
    let direction = if compressed > original {
        "larger"
    } else {
        "smaller"
    };
    if percent == 0 {
        "About the same".into()
    } else {
        format!("{percent}% {direction}").into()
    }
}

pub(super) fn probe(
    repo_name: &str,
    url: &str,
    config: &config::VykarConfig,
    pass: &str,
) -> Result<RepoInfoData, VykarError> {
    let mut latest = HashMap::<String, chrono::DateTime<chrono::Utc>>::new();
    let stats = vykar_core::commands::info::run_with_snapshots(config, pass, |entry| {
        let label = vykar_core::app::views::SnapshotRowView::effective_label(entry);
        latest
            .entry(label.to_owned())
            .and_modify(|time| *time = (*time).max(entry.time))
            .or_insert(entry.time);
    })?;
    let mut data = ok_repo_info(repo_name, url, &stats);
    data.latest_by_source = latest;
    Ok(data)
}

fn ok_repo_info(repo_name: &str, url: &str, stats: &InfoStats) -> RepoInfoData {
    RepoInfoData {
        latest_by_source: HashMap::new(),
        name: repo_name.into(),
        url: url.into(),
        snapshots: stats.snapshot_count.to_string().into(),
        last_snapshot: format_last_snapshot(stats.last_snapshot_at).into(),
        original: format_bytes(stats.original_size).into(),
        compressed: format_bytes(stats.compressed_size).into(),
        compression_change: compression_change(stats.original_size, stats.compressed_size),
        chunks: match stats.unique_chunk_count {
            1 => "1 chunk".into(),
            n => format!("{n} chunks").into(),
        },
        size: format_bytes(stats.unique_stored_size).into(),
        has_error: false,
        error: SharedString::default(),
        warning: stats
            .compact_refused
            .as_ref()
            .map(|r| {
                format!(
                    "Compact has refused since {}: {}",
                    r.first
                        .with_timezone(&chrono::Local)
                        .format(super::DATE_TIME_FORMAT),
                    r.detail
                )
                .into()
            })
            .unwrap_or_default(),
    }
}

pub(super) fn error_repo_info(repo_name: &str, url: &str, error: &str) -> RepoInfoData {
    RepoInfoData {
        latest_by_source: HashMap::new(),
        name: repo_name.into(),
        url: url.into(),
        snapshots: METRIC_PLACEHOLDER.into(),
        last_snapshot: METRIC_PLACEHOLDER.into(),
        original: METRIC_PLACEHOLDER.into(),
        compressed: METRIC_PLACEHOLDER.into(),
        compression_change: METRIC_PLACEHOLDER.into(),
        chunks: METRIC_PLACEHOLDER.into(),
        size: METRIC_PLACEHOLDER.into(),
        has_error: true,
        error: error.into(),
        warning: SharedString::default(),
    }
}

/// Log `log` for `repo_name` and return its error card showing `card`, with
/// `footer` as the footer failure reason (`None`: log only).
pub(super) fn error_card(
    ui_tx: &crossbeam_channel::Sender<UiEvent>,
    repo_name: &str,
    url: &str,
    log: &str,
    card: &str,
    footer: Option<String>,
) -> (RepoInfoData, Option<String>) {
    send_log(ui_tx, format!("[{repo_name}] {log}"));
    (error_repo_info(repo_name, url, card), footer)
}

/// Probe a single repository and return its card data plus an optional footer
/// failure reason. Never omits a repo: a failure (locked/unreachable/wrong
/// passphrase/declined init or upgrade) yields a `has_error` card with
/// placeholder metrics so the repo stays in the sidebar. The second tuple
/// element is `Some(reason)` only for failures that should redden the footer —
/// a canceled passphrase prompt or a user-declined init or upgrade is `None`
/// (log-only), matching `handle_refresh_snapshots` semantics.
///
/// Takes the disjoint context fields it needs (rather than `&mut WorkerContext`)
/// so callers can iterate `ctx.runtime.repos` while mutating `ctx.service`.
fn fetch_one_repo_info(
    ui_tx: &crossbeam_channel::Sender<UiEvent>,
    service: &mut AppService,
    upgrade_offer_closed: &mut HashMap<String, u32>,
    repo: &config::ResolvedRepo,
) -> (RepoInfoData, Option<String>) {
    let repo_name = repo.label_or_url().to_string();
    let url = repo.config.repository.url.clone();

    // An old-format repository refuses the probe before its key check, so a
    // typed passphrase is never accepted or cached: probing one whose upgrade
    // offer is closed would show the passphrase dialog on every fetch.
    if let Some(&from) = upgrade_offer_closed.get(&url)
        && !passphrase::has_configured_source(&repo.config)
        && !service.is_cached(&repo.config)
    {
        return (needs_upgrade_card(&repo_name, &url, from), None);
    }

    // Stash the passphrase the probe resolved so an uninitialized-repo init can
    // reuse it (a configured passcommand is then not executed a second time).
    let mut probe_pass: Option<zeroize::Zeroizing<String>> = None;
    let outcome = run_with_passphrase(service, repo, |pass| {
        probe_pass = Some(zeroize::Zeroizing::new(pass.to_string()));
        probe(&repo_name, &url, &repo.config, pass)
    });

    let card = |log: &str, card: &str, footer: Option<String>| {
        error_card(ui_tx, &repo_name, &url, log, card, footer)
    };
    match outcome {
        Ok(PassphraseRun::Ran(data)) => (data, None),
        Ok(PassphraseRun::Canceled) => {
            log_prompt_canceled(ui_tx, &repo_name);
            (
                error_repo_info(&repo_name, &url, "Passphrase required"),
                None,
            )
        }
        Err(VykarError::RepoNotFound(_)) => match classify_init_target(&url) {
            InitTarget::Remote | InitTarget::Offerable => {
                init_repo_interactive(ui_tx, service, repo, &repo_name, &url, probe_pass)
            }
            // Expected for removable drives: log only, keep the footer clean.
            InitTarget::Unavailable => {
                card(FOLDER_MISSING, "Not available (drive not connected?)", None)
            }
            InitTarget::NotEmpty => card(
                NOT_EMPTY,
                "Folder not empty – not a vykar repository",
                Some(NOT_EMPTY.to_string()),
            ),
            InitTarget::Invalid(reason) => card(
                &format!("invalid repository path: {reason}"),
                &reason,
                Some(reason.clone()),
            ),
        },
        Err(VykarError::RepoNeedsUpgrade { from, to }) => upgrade_repo_interactive(
            ui_tx,
            service,
            upgrade_offer_closed,
            repo,
            (from, to),
            probe_pass,
        ),
        Err(ref e) if e.is_passphrase_failure() => card(
            &format!("incorrect passphrase: {e}"),
            "Incorrect passphrase",
            Some("incorrect passphrase".to_string()),
        ),
        Err(e) => {
            let reason = load_error(&e.to_string());
            card(&format!("info failed: {e}"), reason, Some(reason.into()))
        }
    }
}

/// Re-emit a full `RepoModelData` from the cached per-repo cards, in configured
/// order. Repos not yet probed are simply omitted (the sidebar keeps its
/// "Loading…" row until their first result arrives). `snapshots` tells the
/// UI whether to reload the snapshot table.
fn emit_repo_model(ctx: &WorkerContext, snapshots: SnapshotRefresh) {
    let items = ctx
        .runtime
        .repos
        .iter()
        .filter_map(|repo| ctx.repo_info.get(&repo.config.repository.url).cloned())
        .collect();
    let _ = ctx.ui_tx.send(UiEvent::RepoModelData { items, snapshots });
}

/// Probe every repository. `after_backup`: a multi-repo backup ran, so the
/// UI reloads the selected repo's snapshots even when its card has an error.
pub(super) fn handle_fetch_all_repo_info(ctx: &mut WorkerContext, after_backup: bool) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Fetching repository info…",
    );

    // Pre-seed a placeholder card for every configured repo not already cached,
    // so `emit_repo_model` emits all repos even if the probe loop is cancelled
    // partway through — cancelled rows keep a Retry button instead of vanishing.
    for repo in &ctx.runtime.repos {
        let url = repo.config.repository.url.clone();
        ctx.repo_info
            .entry(url.clone())
            .or_insert_with(|| error_repo_info(repo.label_or_url(), &url, "Not loaded"));
    }

    let total = ctx.runtime.repos.len();
    let mut failures = RepoFailures::default();
    for (i, repo) in ctx.runtime.repos.iter().enumerate() {
        if ctx.cancel_requested.is_cancelled() {
            send_log(&ctx.ui_tx, "Repository info fetch cancelled.");
            break;
        }
        let repo_name = repo.label_or_url().to_string();
        let _ = ctx.ui_tx.send(UiEvent::Status(format!(
            "Loading repo info: [{}] ({}/{total})…",
            repo_name,
            i + 1
        )));
        let (data, failure) = fetch_one_repo_info(
            &ctx.ui_tx,
            &mut ctx.service,
            &mut ctx.upgrade_offer_closed,
            repo,
        );
        if let Some(reason) = failure {
            failures.push(repo_name, reason);
        }
        ctx.repo_info
            .insert(repo.config.repository.url.clone(), data);
    }

    // The log keeps the reasons; the status bar points to the cards.
    if let Some(detail) = failures.detail() {
        let counts = format!("{} of {total} repositories", failures.count());
        guard.fail_with_status(
            format!("{counts} failed to load: {detail}"),
            format!("{counts} failed to load. See Overview."),
        );
    }

    emit_repo_model(
        ctx,
        if after_backup {
            SnapshotRefresh::Always
        } else {
            SnapshotRefresh::IfHealthy
        },
    );
}

/// The Summary "Retry" button: re-probe `repo_name`, offering a declined or
/// failed upgrade again.
pub(super) fn handle_fetch_repo_info(ctx: &mut WorkerContext, repo_name: String) {
    fetch_single_repo_info(ctx, repo_name, true);
}

/// The refresh after a single-repo action (delete, prune, backup, clear
/// sessions) changed `repo_name`: re-probe that repository only, so a repo
/// whose passphrase prompt was dismissed is not asked again, and keep a
/// declined or failed upgrade closed (only Retry and a config reload
/// re-offer it). The UI reloads the snapshot table if it is the selected repo.
pub(super) fn handle_refresh_repo_after_action(ctx: &mut WorkerContext, repo_name: String) {
    fetch_single_repo_info(ctx, repo_name, false);
}

/// Probe one repository and re-emit the model. `retry`: the Retry button,
/// which re-offers a closed upgrade and reloads snapshots only for a healthy
/// card; otherwise the refresh after a single-repo action.
fn fetch_single_repo_info(ctx: &mut WorkerContext, repo_name: String, retry: bool) {
    if !retry {
        // A config reload queued while the action ran has since emptied the
        // card cache (or dropped the repo) and queued a fetch of every repo
        // behind this command: that fetch covers it, and probing here would
        // emit a partial model. Checked before the guard: no status flicker.
        let Some(repo) = config::select_repo(&ctx.runtime.repos, &repo_name) else {
            return;
        };
        if !ctx.repo_info.contains_key(&repo.config.repository.url) {
            return;
        }
    }

    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        format!("Refreshing [{repo_name}]…"),
    );

    let repo = match select_repo_or_fail(&mut guard, &ctx.runtime.repos, &repo_name) {
        Some(r) => r,
        None => return,
    };
    let url = repo.config.repository.url.clone();
    let snapshots = if retry {
        // Retry is the explicit way to be offered a declined or failed upgrade again.
        ctx.upgrade_offer_closed.remove(&url);
        SnapshotRefresh::IfHealthy
    } else {
        SnapshotRefresh::AfterActionOn(repo.label_or_url().to_string())
    };
    let (data, failure) = fetch_one_repo_info(
        &ctx.ui_tx,
        &mut ctx.service,
        &mut ctx.upgrade_offer_closed,
        repo,
    );
    if let Some(reason) = failure {
        guard.fail(format!("[{repo_name}] {reason}"));
    }
    ctx.repo_info.insert(url, data);
    emit_repo_model(ctx, snapshots);
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{Harness, drain_models, harness, init_first_repo, yaml_str};
    use super::*;

    /// `nas` initialized at `<tmp>/repo` and `other` at `<tmp>/volume/repo`,
    /// whose parent is missing: probing it logs "not available", never a dialog.
    fn two_repo_harness() -> Harness {
        let h = harness(|tmp| {
            format!(
                "repositories:\n  - url: {}\n    label: nas\n\
                 \x20 - url: {}\n    label: other\n\
                 encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
                 cache_dir: {}\n\
                 sources: []\n",
                yaml_str(&tmp.join("repo").display().to_string()),
                yaml_str(&tmp.join("volume/repo").display().to_string()),
                yaml_str(vykar_core::testing::TEST_PASSPHRASE),
                yaml_str(&tmp.join("cache").display().to_string()),
            )
        });
        init_first_repo(&h);
        h
    }

    /// The status bar gets the short summary from the worker; the log keeps the reasons.
    #[test]
    fn failed_fetch_shows_a_short_status_and_logs_the_reasons() {
        let mut h = two_repo_harness();
        let other = h.tmp.path().join("volume/repo");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("file.txt"), b"x").unwrap();
        handle_fetch_all_repo_info(&mut h.ctx, false);
        let (logs, errors, _) = drain_models(&h);
        assert_eq!(
            errors,
            ["1 of 2 repositories failed to load. See Overview."]
        );
        let full = format!("1 of 2 repositories failed to load: [other] {NOT_EMPTY}");
        assert!(logs.contains(&full), "{logs:?}");
    }

    #[test]
    fn connection_failure_has_actionable_summary() {
        let message = load_error("REST GET config: io: Connection refused (os error 61)");
        assert!(message.contains("server"));
        assert!(!message.contains("REST"));
        assert!(!message.contains("os error"));
    }

    #[test]
    fn compression_change_handles_empty_and_expansion() {
        assert_eq!(compression_change(0, 0).as_str(), "—");
        assert_eq!(compression_change(100, 68).as_str(), "32% smaller");
        assert_eq!(compression_change(100, 103).as_str(), "3% larger");
        assert_eq!(compression_change(u64::MAX, 1).as_str(), "100% smaller");
        assert_eq!(compression_change(100, 100).as_str(), "About the same");
    }

    fn card_of(h: &Harness, label: &str) -> RepoInfoData {
        h.ctx
            .repo_info
            .values()
            .find(|c| c.name.as_str() == label)
            .unwrap()
            .clone()
    }

    /// Clear Sessions queues a refresh of its repository only, and that
    /// refresh probes it alone: the other repository is not opened again and
    /// keeps its card, and the UI is told to reload `nas`'s snapshots.
    #[test]
    fn clear_sessions_refreshes_only_that_repo() {
        let mut h = two_repo_harness();
        handle_fetch_all_repo_info(&mut h.ctx, false);
        let (logs, errors, models) = drain_models(&h);
        // Guard: the fetch of every repo does probe `other`.
        assert!(
            logs.iter()
                .any(|l| *l == format!("[other] {}", crate::repo_helpers::FOLDER_MISSING)),
            "{logs:?}"
        );
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(
            models,
            [(
                vec!["nas".into(), "other".into()],
                SnapshotRefresh::IfHealthy
            )]
        );
        let other_before = card_of(&h, "other");
        assert!(other_before.has_error);
        assert!(
            !card_of(&h, "nas").has_error,
            "{}",
            card_of(&h, "nas").error
        );

        super::super::config_cmds::handle_clear_repo_sessions(&mut h.ctx, "nas".into());
        let cmds: Vec<_> = h.app_rx.try_iter().collect();
        assert!(
            matches!(cmds.as_slice(), [crate::messages::AppCommand::RefreshRepoAfterAction { repo_name }] if repo_name == "nas"),
            "{cmds:?}"
        );
        drain_models(&h);

        handle_refresh_repo_after_action(&mut h.ctx, "nas".into());
        let (logs, errors, models) = drain_models(&h);
        assert!(!logs.iter().any(|l| l.starts_with("[other]")), "{logs:?}");
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(
            models,
            [(
                vec!["nas".into(), "other".into()],
                SnapshotRefresh::AfterActionOn("nas".into())
            )]
        );
        let other_after = card_of(&h, "other");
        assert_eq!(
            (other_after.has_error, other_after.error),
            (other_before.has_error, other_before.error)
        );
        assert!(!card_of(&h, "nas").has_error);
        assert_eq!(h.ctx.repo_info.len(), 2);
        assert_eq!(h.app_rx.try_iter().count(), 0);
    }

    /// With no card cached (a config reload emptied the cache while the action
    /// ran, and its fetch of every repo is queued behind), the refresh after an
    /// action probes nothing and emits no model; neither does it for a repo no
    /// longer in the config.
    #[test]
    fn refresh_after_action_waits_for_a_pending_fetch_of_every_repo() {
        let mut h = two_repo_harness();
        handle_refresh_repo_after_action(&mut h.ctx, "nas".into());
        handle_refresh_repo_after_action(&mut h.ctx, "gone".into());
        let events: Vec<UiEvent> = h.ui_rx.try_iter().collect();
        assert!(events.is_empty(), "{events:?}");
        assert!(h.ctx.repo_info.is_empty());
        assert_eq!(h.app_rx.try_iter().count(), 0);
    }
}
