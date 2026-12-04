use std::collections::HashMap;

use vykar_core::app::{AppService, passphrase};
use vykar_core::commands::{init, upgrade};
use vykar_core::config;
use vykar_core::repo::UpgradeOutcome;
use vykar_types::error::VykarError;

use crate::APP_TITLE;
use crate::controllers;
use crate::messages::{RepoInfoData, UiEvent};
use crate::repo_helpers::{
    PassphraseRun, run_with_passphrase, run_with_passphrase_after_refusal, send_log,
};

use super::repo_info::{error_repo_info, ok_repo_info};

/// Offer to initialize an uninitialized repo, then re-probe it. Returns the
/// resulting card (success, declined, or failed) plus an optional footer failure
/// reason — `None` when the user declines/cancels, `Some` for real failures
/// (passphrase mismatch, init error, post-init probe error).
pub(super) fn init_repo_interactive(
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
    // VYKAR_PASSPHRASE is left out on purpose but is still honoured:
    // resolve_init_passphrase reads it again from the process memo (nothing
    // to re-run), and an empty value counts as unset, so it can never reach
    // the empty-configured-source arm below.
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
pub(super) fn needs_upgrade_card(repo_name: &str, url: &str, from: u32) -> RepoInfoData {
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
pub(super) fn upgrade_repo_interactive(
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

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::super::repo_info::{
        handle_fetch_all_repo_info, handle_fetch_repo_info, handle_refresh_repo_after_action,
    };
    use super::super::test_support::{Harness, drain, drain_models, harness};
    use super::*;
    use crate::messages::SnapshotRefresh;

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
