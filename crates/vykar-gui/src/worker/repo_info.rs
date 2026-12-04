use std::collections::HashMap;

use crossbeam_channel::Sender;
use slint::SharedString;
use vykar_core::app::views::{SnapshotRowView, format_last_snapshot};
use vykar_core::app::{AppService, passphrase};
use vykar_core::commands::info::InfoStats;
use vykar_core::commands::{init, list, upgrade};
use vykar_core::config;
use vykar_core::repo::{OpenOptions, UpgradeOutcome};
use vykar_types::error::VykarError;

use crate::APP_TITLE;
use crate::controllers;
use crate::messages::{RepoInfoData, SnapshotRefresh, SnapshotRowData, UiEvent};
use crate::repo_helpers::{
    InitTarget, PassphraseRun, classify_init_target, find_repo_for_snapshot, run_with_passphrase,
    run_with_passphrase_after_refusal, select_repos, send_log,
};
use vykar_common::display::format_bytes;

use super::WorkerContext;
use super::shared::{OpGuard, select_repo_or_fail};

/// Placeholder shown for metric cells of a repo that failed to load.
const METRIC_PLACEHOLDER: &str = "\u{2014}"; // em dash

fn ok_repo_info(repo_name: &str, url: &str, stats: &InfoStats) -> RepoInfoData {
    RepoInfoData {
        name: repo_name.into(),
        url: url.into(),
        snapshots: stats.snapshot_count.to_string().into(),
        last_snapshot: format_last_snapshot(stats.last_snapshot_at).into(),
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
                        .format("%Y-%m-%d %H:%M:%S"),
                    r.detail
                )
                .into()
            })
            .unwrap_or_default(),
    }
}

fn error_repo_info(repo_name: &str, url: &str, error: &str) -> RepoInfoData {
    RepoInfoData {
        name: repo_name.into(),
        url: url.into(),
        snapshots: METRIC_PLACEHOLDER.into(),
        last_snapshot: METRIC_PLACEHOLDER.into(),
        size: METRIC_PLACEHOLDER.into(),
        has_error: true,
        error: error.into(),
        warning: SharedString::default(),
    }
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
        probe_pass = pass.map(|s| zeroize::Zeroizing::new(s.to_string()));
        vykar_core::commands::info::run(&repo.config, pass)
    });

    match outcome {
        Ok(PassphraseRun::Ran(stats)) => (ok_repo_info(&repo_name, &url, &stats), None),
        Ok(PassphraseRun::Canceled) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] passphrase prompt canceled; skipping."),
            );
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
                send_log(
                    ui_tx,
                    format!("[{repo_name}] repository path not available (drive not connected?)."),
                );
                (
                    error_repo_info(&repo_name, &url, "Not available (drive not connected?)"),
                    None,
                )
            }
            InitTarget::NotEmpty => {
                send_log(
                    ui_tx,
                    format!("[{repo_name}] folder is not empty and not a vykar repository."),
                );
                (
                    error_repo_info(
                        &repo_name,
                        &url,
                        "Folder not empty – not a vykar repository",
                    ),
                    Some("folder not empty – not a vykar repository".to_string()),
                )
            }
            InitTarget::Invalid(reason) => {
                send_log(
                    ui_tx,
                    format!("[{repo_name}] invalid repository path: {reason}"),
                );
                (error_repo_info(&repo_name, &url, &reason), Some(reason))
            }
        },
        Err(VykarError::RepoNeedsUpgrade { from, to }) => upgrade_repo_interactive(
            ui_tx,
            service,
            upgrade_offer_closed,
            repo,
            (from, to),
            probe_pass,
        ),
        Err(ref e) if e.is_passphrase_failure() => {
            send_log(ui_tx, format!("[{repo_name}] incorrect passphrase: {e}"));
            (
                error_repo_info(&repo_name, &url, "Incorrect passphrase"),
                Some("incorrect passphrase".to_string()),
            )
        }
        Err(e) => {
            send_log(ui_tx, format!("[{repo_name}] info failed: {e}"));
            (
                error_repo_info(&repo_name, &url, &format!("{e}")),
                Some(format!("{e}")),
            )
        }
    }
}

/// Offer to initialize an uninitialized repo, then re-probe it. Returns the
/// resulting card (success, declined, or failed) plus an optional footer failure
/// reason — `None` when the user declines/cancels, `Some` for real failures
/// (passphrase mismatch, init error, post-init probe error).
fn init_repo_interactive(
    ui_tx: &crossbeam_channel::Sender<UiEvent>,
    service: &mut AppService,
    repo: &config::ResolvedRepo,
    repo_name: &str,
    url: &str,
    probe_pass: Option<zeroize::Zeroizing<String>>,
) -> (RepoInfoData, Option<String>) {
    let confirmed = tinyfiledialogs::message_box_yes_no(
        &format!("{APP_TITLE} - Repository Not Initialized"),
        &format!(
            "Repository {repo_name} at {url} is not initialized.\n\
             Would you like to initialize it now?",
        ),
        tinyfiledialogs::MessageBoxIcon::Question,
        tinyfiledialogs::YesNo::Yes,
    );
    if confirmed == tinyfiledialogs::YesNo::No {
        send_log(
            ui_tx,
            format!("[{repo_name}] Repository initialization skipped."),
        );
        return (error_repo_info(repo_name, url, "Not initialized"), None);
    }

    // Only a passphrase the probe resolved from a *configured* source
    // (encryption.passphrase / passcommand) may skip enter-and-confirm; one the
    // user typed at the probe prompt must not, or a typo there would lock the
    // new repository behind it.
    let has_configured_source =
        repo.config.encryption.passphrase.is_some() || repo.config.encryption.passcommand.is_some();
    let pre_resolved = if has_configured_source {
        probe_pass
    } else {
        None
    };

    let outcome = passphrase::resolve_init_passphrase(
        &repo.config,
        repo.label.as_deref(),
        pre_resolved,
        |stage, _ctx| {
            let (title, message) = match stage {
                passphrase::InitPromptStage::Enter => (
                    format!("{APP_TITLE} - New Passphrase ({repo_name})"),
                    "Enter new passphrase:",
                ),
                passphrase::InitPromptStage::Confirm => (
                    format!("{APP_TITLE} - Confirm Passphrase ({repo_name})"),
                    "Confirm passphrase:",
                ),
            };
            Ok(
                controllers::password_dialog::show_password_dialog(&title, message)
                    .map(zeroize::Zeroizing::new),
            )
        },
    );

    let init_pass: Option<zeroize::Zeroizing<String>> = match outcome {
        Ok(passphrase::InitPassphrase::Provided(p)) => Some(p),
        // Dismissing either dialog, or leaving the first one blank, means "don't
        // create the repository" — log-only, so the footer stays clean.
        Ok(passphrase::InitPassphrase::Cancelled) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] Init cancelled (no passphrase)."),
            );
            return (error_repo_info(repo_name, url, "Not initialized"), None);
        }
        // An empty passphrase from a configured source is a config bug, not a
        // user gesture: `encryption.passphrase: ""` would otherwise create an
        // encrypted repo keyed on nothing. Only the blank-dialog case above is
        // treated as a cancel, and it cannot reach here — a configured source
        // suppresses the prompt entirely.
        Err(VykarError::EmptyPassphrase) if has_configured_source => {
            send_log(
                ui_tx,
                format!(
                    "[{repo_name}] encryption.passphrase / passcommand resolved to an empty \
                     passphrase; refusing to initialize."
                ),
            );
            return (
                error_repo_info(repo_name, url, "Empty passphrase configured"),
                Some("empty passphrase configured".to_string()),
            );
        }
        Err(VykarError::EmptyPassphrase) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] Init cancelled (no passphrase)."),
            );
            return (error_repo_info(repo_name, url, "Not initialized"), None);
        }
        Err(VykarError::PassphraseMismatch) => {
            send_log(ui_tx, format!("[{repo_name}] Passphrases do not match."));
            return (
                error_repo_info(repo_name, url, "Passphrases did not match"),
                Some("passphrases did not match".to_string()),
            );
        }
        Err(e) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] passphrase resolution failed: {e}"),
            );
            return (
                error_repo_info(repo_name, url, &format!("{e}")),
                Some(format!("{e}")),
            );
        }
    };

    let retry_pass = init_pass.clone();
    match init::run(&repo.config, init_pass.as_deref().map(|s| s.as_str())) {
        Ok(_) => {
            send_log(ui_tx, format!("[{repo_name}] Repository initialized."));
            if let Some(p) = init_pass {
                service.remember(&repo.config, p);
            }
        }
        Err(VykarError::RepoAlreadyExists(_)) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] Repository was initialized concurrently."),
            );
        }
        Err(init_err) => {
            send_log(ui_tx, format!("[{repo_name}] init failed: {init_err}"));
            return (
                error_repo_info(repo_name, url, &format!("Init failed: {init_err}")),
                Some(format!("init failed: {init_err}")),
            );
        }
    }

    // Re-probe with the init passphrase to populate the card.
    match vykar_core::commands::info::run(&repo.config, retry_pass.as_deref().map(|s| s.as_str())) {
        Ok(stats) => (ok_repo_info(repo_name, url, &stats), None),
        Err(e) => {
            send_log(ui_tx, format!("[{repo_name}] info failed after init: {e}"));
            (
                error_repo_info(repo_name, url, &format!("{e}")),
                Some(format!("info failed after init: {e}")),
            )
        }
    }
}

/// The yes/no box of [`upgrade_repo_interactive`]; "No" is the default button.
#[cfg(not(test))]
fn confirm_upgrade(title: &str, message: &str) -> bool {
    tinyfiledialogs::message_box_yes_no(
        title,
        message,
        tinyfiledialogs::MessageBoxIcon::Warning,
        tinyfiledialogs::YesNo::No,
    ) == tinyfiledialogs::YesNo::Yes
}

#[cfg(test)]
thread_local! {
    /// The answers the next upgrade offers get, in order; an offer with none
    /// queued fails the test. Each asked message is recorded.
    static UPGRADE_ANSWERS: std::cell::RefCell<std::collections::VecDeque<bool>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    static UPGRADE_OFFERS: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
fn confirm_upgrade(_title: &str, message: &str) -> bool {
    UPGRADE_OFFERS.with(|o| o.borrow_mut().push(message.to_string()));
    UPGRADE_ANSWERS
        .with(|a| a.borrow_mut().pop_front())
        .expect("an upgrade offer the test did not expect")
}

/// The card of an old-format repository that was not upgraded.
fn needs_upgrade_card(repo_name: &str, url: &str, from: u32) -> RepoInfoData {
    error_repo_info(
        repo_name,
        url,
        &format!("Older repository format (v{from}) \u{2013} Retry to upgrade"),
    )
}

/// Offer to upgrade a repository in an older format (`formats`: the one it is
/// in and the one `vykar upgrade` converts it to), run the upgrade, then
/// re-probe. Not specific to one pair of formats: any open that returns
/// [`VykarError::RepoNeedsUpgrade`] lands here.
///
/// Returns the resulting card plus an optional footer failure reason — `None`
/// when the user declines or cancels, `Some` when the upgrade or the probe
/// after it failed. Unless the upgrade succeeded, the repository's URL goes
/// into `offer_closed`, and the next fetches show the card without asking
/// (see `WorkerContext::upgrade_offer_closed`).
fn upgrade_repo_interactive(
    ui_tx: &crossbeam_channel::Sender<UiEvent>,
    service: &mut AppService,
    offer_closed: &mut HashMap<String, u32>,
    repo: &config::ResolvedRepo,
    (from, to): (u32, u32),
    probe_pass: Option<zeroize::Zeroizing<String>>,
) -> (RepoInfoData, Option<String>) {
    let repo_name = repo.label_or_url();
    let url = repo.config.repository.url.as_str();
    let needs_upgrade = || needs_upgrade_card(repo_name, url, from);
    if offer_closed.contains_key(url) {
        return (needs_upgrade(), None);
    }
    // Closed until the upgrade succeeds: every other way out is an answer.
    offer_closed.insert(url.to_string(), from);

    // No quotes or backticks: tinyfiledialogs drops them on some platforms.
    let confirmed = confirm_upgrade(
        &format!("{APP_TITLE} - Upgrade Repository"),
        &format!(
            "Repository {repo_name} at {url} uses an older repository format (v{from}), \
             which this version of Vykar can only upgrade.\n\n\
             Upgrading it to format v{to} cannot be undone: older versions of Vykar can \
             no longer read or write the repository afterwards. Stop every other client \
             of this repository first, and update Vykar on all of them.\n\n\
             The upgrade can take a long time on a large repository and cannot be \
             cancelled here; keep Vykar open until it finishes.\n\n\
             Upgrade the repository now?",
        ),
    );
    if !confirmed {
        send_log(
            ui_tx,
            format!(
                "[{repo_name}] Repository upgrade from format v{from} skipped; \
                 Retry offers it again."
            ),
        );
        return (needs_upgrade(), None);
    }

    let _ = ui_tx.send(UiEvent::Status(format!(
        "Upgrading [{repo_name}] to format v{to}..."
    )));
    send_log(
        ui_tx,
        format!("[{repo_name}] Upgrading repository from format v{from} to v{to}..."),
    );

    // The probe refused before the key check, so the passphrase it resolved
    // is neither verified nor cached. Try it first, so one typed at the
    // probe's prompt is not asked for twice (and a passcommand not run
    // twice). A refused typed one is asked for again; a refused configured
    // one is the error (resolving it again gives the same value).
    let configured = passphrase::has_configured_source(&repo.config);
    let mut typed_refused = false;
    let first = probe_pass.and_then(|p| match upgrade::run(&repo.config, Some(p.as_str())) {
        Ok(outcome) => {
            service.remember(&repo.config, p);
            Some(Ok(PassphraseRun::Ran(outcome)))
        }
        Err(e) if e.is_passphrase_failure() && !configured => {
            typed_refused = true;
            None
        }
        Err(e) => Some(Err(e)),
    });
    let run_upgrade = |pass: Option<&str>| upgrade::run(&repo.config, pass);
    let outcome = match first {
        Some(result) => result,
        None if typed_refused => run_with_passphrase_after_refusal(service, repo, run_upgrade),
        None => run_with_passphrase(service, repo, run_upgrade),
    };

    match outcome {
        Ok(PassphraseRun::Ran(UpgradeOutcome::Upgraded {
            from,
            to,
            entries,
            packs_mapped,
            packs_unmapped,
            resumed,
            ..
        })) => {
            let resumed = if resumed {
                " (completed an interrupted upgrade)"
            } else {
                ""
            };
            send_log(
                ui_tx,
                format!(
                    "[{repo_name}] Upgraded repository from format v{from} to v{to}{resumed}: \
                     {entries} index entries, {packs_mapped} packs mapped."
                ),
            );
            if packs_unmapped > 0 {
                send_log(
                    ui_tx,
                    format!(
                        "[{repo_name}] Warning: {packs_unmapped} pack(s) hold more entries \
                         than a pack map can describe; only the index describes them, so a \
                         repair cannot rebuild their entries if the index is lost."
                    ),
                );
            }
        }
        // Another client upgraded it between the probe and this run.
        Ok(PassphraseRun::Ran(UpgradeOutcome::AlreadyCurrent { version, .. })) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] Repository is already at format v{version}."),
            );
        }
        Ok(PassphraseRun::Canceled) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] passphrase prompt canceled; repository not upgraded."),
            );
            return (needs_upgrade(), None);
        }
        Err(ref e) if e.is_passphrase_failure() => {
            send_log(
                ui_tx,
                format!("[{repo_name}] incorrect passphrase; repository not upgraded: {e}"),
            );
            return (
                error_repo_info(repo_name, url, "Incorrect passphrase"),
                Some("incorrect passphrase".to_string()),
            );
        }
        Err(e) => {
            send_log(ui_tx, format!("[{repo_name}] upgrade failed: {e}"));
            return (
                error_repo_info(repo_name, url, &format!("Upgrade failed: {e}")),
                Some(format!("upgrade failed: {e}")),
            );
        }
    }
    offer_closed.remove(url);

    // Re-probe (the passphrase is cached now) to populate the card.
    match run_with_passphrase(service, repo, |pass| {
        vykar_core::commands::info::run(&repo.config, pass)
    }) {
        Ok(PassphraseRun::Ran(stats)) => (ok_repo_info(repo_name, url, &stats), None),
        Ok(PassphraseRun::Canceled) => {
            (error_repo_info(repo_name, url, "Passphrase required"), None)
        }
        Err(e) => {
            send_log(
                ui_tx,
                format!("[{repo_name}] info failed after upgrade: {e}"),
            );
            (
                error_repo_info(repo_name, url, &format!("{e}")),
                Some(format!("info failed after upgrade: {e}")),
            )
        }
    }
}

/// Re-emit a full `RepoModelData` from the cached per-repo cards, in configured
/// order. Repos not yet probed are simply omitted (the sidebar keeps its
/// "Loading..." row until their first result arrives). `snapshots` tells the
/// UI whether to reload the snapshot table.
fn emit_repo_model(ctx: &WorkerContext, snapshots: SnapshotRefresh) {
    let mut items = Vec::new();
    let mut labels = Vec::new();
    for repo in &ctx.runtime.repos {
        if let Some(data) = ctx.repo_info.get(&repo.config.repository.url) {
            labels.push(data.name.clone());
            items.push(data.clone());
        }
    }
    let _ = ctx.ui_tx.send(UiEvent::RepoModelData {
        items,
        labels,
        snapshots,
    });
}

/// Probe every repository. `after_backup`: a multi-repo backup ran, so the
/// UI reloads the selected repo's snapshots even when its card has an error.
pub(super) fn handle_fetch_all_repo_info(ctx: &mut WorkerContext, after_backup: bool) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Fetching repository info...",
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
    // Aggregate per-repo failures into a single `guard.fail` after the loop, so a
    // partial failure yields a persistent red footer rather than silently
    // returning to "Idle". Mirrors `handle_refresh_snapshots`.
    let mut failures: Vec<(String, String)> = Vec::new();
    for (i, repo) in ctx.runtime.repos.iter().enumerate() {
        if ctx.cancel_requested.is_cancelled() {
            send_log(&ctx.ui_tx, "Repository info fetch cancelled.");
            break;
        }
        let repo_name = repo.label_or_url().to_string();
        let _ = ctx.ui_tx.send(UiEvent::Status(format!(
            "Loading repo info: [{}] ({}/{total})...",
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
            failures.push((repo_name, reason));
        }
        ctx.repo_info
            .insert(repo.config.repository.url.clone(), data);
    }

    if !failures.is_empty() {
        let detail = failures
            .iter()
            .map(|(name, reason)| format!("[{name}] {reason}"))
            .collect::<Vec<_>>()
            .join("; ");
        guard.fail(format!(
            "{} of {total} repositories failed to load: {detail}",
            failures.len()
        ));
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

/// The Overview "Retry" button: re-probe `repo_name`, offering a declined or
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
        format!("Refreshing [{repo_name}]..."),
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

pub(super) fn handle_refresh_snapshots(ctx: &mut WorkerContext, repo_selector: String) {
    let mut guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Loading snapshots...",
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

    let _ = ctx.ui_tx.send(UiEvent::SnapshotTableData { data });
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
        "Loading snapshot contents...",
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
    use std::path::{Path, PathBuf};

    use super::super::test_support::{Harness, drain, harness, snapshot_harness};
    use super::*;

    /// A worker over a copy of the frozen v3 fixture (label `old`), with its
    /// passphrase configured; the repository directory.
    fn v3_harness() -> (Harness, PathBuf) {
        let h = harness(|tmp| {
            let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../vykar-core/tests/fixtures/v3-aes256gcm.tar.gz");
            let root = tmp.join("v3");
            tar::Archive::new(flate2::read::GzDecoder::new(
                std::fs::File::open(&archive).unwrap(),
            ))
            .unpack(&root)
            .unwrap();
            let meta: serde_json::Value =
                serde_json::from_slice(&std::fs::read(root.join("meta.json")).unwrap()).unwrap();
            format!(
                "repositories:\n  - url: '{}'\n    label: old\n\
                 encryption:\n  mode: {}\n  passphrase: \"{}\"\nsources: []\n",
                root.join("repo").display(),
                meta.get("encryption").and_then(|v| v.as_str()).unwrap(),
                meta.get("passphrase").and_then(|v| v.as_str()).unwrap(),
            )
        });
        let repo = h.tmp.path().join("v3/repo");
        (h, repo)
    }

    fn yaml_str(s: &str) -> String {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    }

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
                Some(vykar_core::testing::TEST_PASSPHRASE),
            )
        })
        .unwrap();
        h
    }

    /// A failed contents fetch reaches the restore window as an error event
    /// (instead of leaving it on "Loading contents..."), and the footer still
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

    fn answer(yes: bool) {
        UPGRADE_ANSWERS.with(|a| a.borrow_mut().push_back(yes));
    }

    fn offers() -> Vec<String> {
        UPGRADE_OFFERS.with(|o| o.borrow().clone())
    }

    fn card(h: &Harness) -> RepoInfoData {
        h.ctx.repo_info.values().next().unwrap().clone()
    }

    /// An old-format repository is offered once: "No" changes nothing and
    /// later fetches do not ask again; Retry offers again, and "Yes" upgrades.
    #[test]
    fn old_format_repo_is_offered_an_upgrade() {
        let (mut h, repo) = v3_harness();
        let config = std::fs::read(repo.join("config")).unwrap();

        answer(false);
        handle_fetch_all_repo_info(&mut h.ctx, false);
        let asked = offers();
        assert_eq!(asked.len(), 1, "{asked:?}");
        let asked = asked.first().unwrap();
        assert!(asked.contains("format (v3)"), "{}", asked);
        assert!(asked.contains("format v6"), "{}", asked);
        assert!(asked.contains("cannot be undone"), "{}", asked);
        let c = card(&h);
        assert!(c.has_error && c.error.contains("(v3)"), "{}", c.error);
        let (logs, errors) = drain(&h.ui_rx);
        assert!(errors.is_empty(), "declining is not a failure: {errors:?}");
        assert!(logs.iter().any(|m| m.contains("skipped")), "{logs:?}");
        assert_eq!(std::fs::read(repo.join("config")).unwrap(), config);
        assert!(repo.join("index").is_file() && !repo.join("index.d").exists());

        // The fetch of every repo after a backup cycle: no offer (an
        // unexpected one panics), the card stays.
        handle_fetch_all_repo_info(&mut h.ctx, true);
        assert_eq!(offers().len(), 1);
        assert!(card(&h).has_error);
        assert!(drain(&h.ui_rx).1.is_empty());

        answer(true);
        handle_fetch_repo_info(&mut h.ctx, "old".into());
        assert_eq!(offers().len(), 2);
        let (logs, errors) = drain(&h.ui_rx);
        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            logs.iter()
                .any(|m| m.contains("Upgraded repository from format v3 to v6")),
            "{logs:?}"
        );
        let c = card(&h);
        assert!(!c.has_error, "{}", c.error);
        assert_eq!(c.snapshots.as_str(), "3");
        assert!(h.ctx.upgrade_offer_closed.is_empty());
        assert!(repo.join("index.d").is_dir() && !repo.join("index").exists());

        // Upgraded: a later fetch has nothing to offer.
        handle_fetch_all_repo_info(&mut h.ctx, false);
        assert_eq!(offers().len(), 2);
        assert!(!card(&h).has_error);
        assert!(UPGRADE_ANSWERS.with(|a| a.borrow().is_empty()));
    }

    /// An upgrade that fails (here beside a leftover 0.24 lock) reddens the
    /// footer, leaves the repository in its format and is not offered again
    /// until Retry.
    #[test]
    fn failed_upgrade_is_reported_and_not_offered_again() {
        let (mut h, repo) = v3_harness();
        let config = std::fs::read(repo.join("config")).unwrap();
        std::fs::create_dir_all(repo.join("locks")).unwrap();
        std::fs::write(repo.join("locks/planted.json"), b"{}").unwrap();

        answer(true);
        handle_fetch_all_repo_info(&mut h.ctx, false);
        let c = card(&h);
        assert!(
            c.has_error && c.error.starts_with("Upgrade failed: "),
            "{}",
            c.error
        );
        let (_, errors) = drain(&h.ui_rx);
        assert!(
            errors.iter().any(|m| m.contains("upgrade failed")),
            "{errors:?}"
        );
        assert_eq!(std::fs::read(repo.join("config")).unwrap(), config);

        handle_fetch_all_repo_info(&mut h.ctx, false);
        assert_eq!(offers().len(), 1);
        assert!(card(&h).error.contains("Retry to upgrade"));

        std::fs::remove_file(repo.join("locks/planted.json")).unwrap();
        answer(true);
        handle_fetch_repo_info(&mut h.ctx, "old".into());
        assert!(!card(&h).has_error, "{}", card(&h).error);
        assert!(UPGRADE_ANSWERS.with(|a| a.borrow().is_empty()));
    }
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
        vykar_core::testing::with_cheap_kdf(|| {
            init::run(
                &h.ctx.runtime.repos.first().unwrap().config,
                Some(vykar_core::testing::TEST_PASSPHRASE),
            )
        })
        .unwrap();
        h
    }

    /// Log lines, red-status messages and `RepoModelData` (labels, snapshot
    /// intent) emitted so far.
    #[allow(clippy::type_complexity)]
    fn drain_models(
        h: &Harness,
    ) -> (
        Vec<String>,
        Vec<String>,
        Vec<(Vec<String>, SnapshotRefresh)>,
    ) {
        let (mut logs, mut errors, mut models) = (Vec::new(), Vec::new(), Vec::new());
        for event in h.ui_rx.try_iter() {
            match event {
                UiEvent::LogEntry { message, .. } => logs.push(message),
                UiEvent::ErrorStatus(message) => errors.push(message),
                UiEvent::RepoModelData {
                    labels, snapshots, ..
                } => models.push((labels.iter().map(|l| l.to_string()).collect(), snapshots)),
                _ => {}
            }
        }
        (logs, errors, models)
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
                .any(|l| l.starts_with("[other] repository path not available")),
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

    /// A declined upgrade stays closed across the refresh after an action:
    /// no new offer, the card keeps its "Retry to upgrade" error.
    #[test]
    fn refresh_after_action_keeps_a_declined_upgrade_closed() {
        let (mut h, _repo) = v3_harness();
        answer(false);
        handle_fetch_all_repo_info(&mut h.ctx, false);
        assert_eq!(offers().len(), 1);
        drain_models(&h);
        let url = h
            .ctx
            .runtime
            .repos
            .first()
            .unwrap()
            .config
            .repository
            .url
            .clone();
        assert!(h.ctx.upgrade_offer_closed.contains_key(&url));

        // An unexpected offer panics (no queued answer).
        handle_refresh_repo_after_action(&mut h.ctx, "old".into());
        assert_eq!(offers().len(), 1);
        let c = card(&h);
        assert!(
            c.has_error && c.error.contains("Retry to upgrade"),
            "{}",
            c.error
        );
        assert!(h.ctx.upgrade_offer_closed.contains_key(&url));
        let (_, errors, models) = drain_models(&h);
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(
            models,
            [(
                vec!["old".into()],
                SnapshotRefresh::AfterActionOn("old".into())
            )]
        );
    }
}
