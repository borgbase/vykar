//! The worker side of the setup flows (Add repository, first-run wizard):
//! check the location of a new repository, then create or verify it and
//! write it, with the first-run sources, to the config file.

use std::path::PathBuf;
use std::sync::Arc;

use vykar_core::commands::{info, init};
use vykar_core::config::edit::{
    self as config_edit, ConfigEdit, EditableConfig, NewRepository, NewSource,
};
use vykar_core::config::{self, ResolvedRepo};
use vykar_core::repo::control::CancelToken;
use vykar_core::storage;
use vykar_types::error::VykarError;
use zeroize::Zeroizing;

use crate::messages::{SetupAccess, SetupRequest, SetupTarget, UiEvent};
use crate::repo_helpers::{InitTarget, classify_init_target, send_log};

use super::WorkerContext;
use super::config_cmds::{ApplyScope, cleanup_tmp, commit_staged, read_for_edit, stage_candidate};
use super::shared::OpGuard;

pub(crate) const WRONG_PASSPHRASE: &str = "The passphrase is not correct for this repository.";
pub(crate) const NO_LONGER_THERE: &str =
    "No repository was found at this location any more. Go back and check it.";
pub(crate) const NOT_EMPTY: &str =
    "This folder is not empty and is not a Vykar repository. Choose an empty or new folder.";
pub(crate) const UNAVAILABLE: &str =
    "This folder and its parent do not exist. Is the drive connected?";
const NO_LABEL: &str = "The new repository needs a name.";
const NOT_FOUND_AFTER_CHECK: &str =
    "The new repository was not found in the checked configuration.";
pub(crate) const COMMAND_FAILED: &str =
    "The command did not print a passphrase. Check it, or go back and choose another option.";

fn old_format(from: u32) -> String {
    format!(
        "This repository uses an older format (v{from}). Add it in the Configuration editor; Vykar then \
         offers to upgrade it."
    )
}

pub(super) fn handle_setup_probe(ctx: &mut WorkerContext, request: SetupRequest) {
    let target = probe(ctx, &request);
    let _ = ctx.ui_tx.send(UiEvent::SetupProbeResult(target));
}

pub(super) fn handle_setup_commit(
    ctx: &mut WorkerContext,
    request: SetupRequest,
    access: SetupAccess,
    expect_existing: bool,
) {
    let error = commit(ctx, &request, access, expect_existing).err();
    if let Some(e) = &error {
        send_log(&ctx.ui_tx, format!("Add repository: {e}"));
    }
    let _ = ctx.ui_tx.send(UiEvent::SetupCommitResult { error });
}

fn probe(ctx: &WorkerContext, request: &SetupRequest) -> SetupTarget {
    let Some(label) = request.repo.label.as_deref() else {
        return SetupTarget::Refused(NO_LABEL.into());
    };
    let _guard = OpGuard::ui(
        &ctx.ui_tx,
        &ctx.cancel_requested,
        &ctx.operation_running,
        "Checking repository location…",
    );
    let staged = read_for_edit(ctx, request.revision)
        .and_then(|on_disk| candidate_text(ctx, &on_disk, &request.repo, request.source.as_ref()))
        .and_then(|text| stage_new(ctx, &text, label));
    match staged {
        Ok((tmp, repo)) => {
            // The probe never renames.
            cleanup_tmp(ctx, &tmp);
            probe_target(&repo, &ctx.cancel_requested.current())
        }
        Err(msg) => SetupTarget::Refused(msg),
    }
}

fn commit(
    ctx: &mut WorkerContext,
    request: &SetupRequest,
    access: SetupAccess,
    expect_existing: bool,
) -> Result<(), String> {
    let label = request.repo.label.as_deref().ok_or(NO_LABEL)?;
    // The guard borrows these copies, so ctx stays free for the apply; it
    // lives until the end, so the busy state covers the apply too.
    let ui_tx = ctx.ui_tx.clone();
    let running = Arc::clone(&ctx.operation_running);
    let _guard = OpGuard::ui(
        &ui_tx,
        &ctx.cancel_requested,
        &running,
        format!("Adding repository [{label}]…"),
    );
    let on_disk = read_for_edit(ctx, request.revision)?;
    let (passphrase, passcommand) = access.entry_secret();
    let with_pass = NewRepository {
        passphrase,
        passcommand,
        ..request.repo.clone()
    };
    let text = candidate_text(ctx, &on_disk, &with_pass, request.source.as_ref())?;
    let (tmp, repo) = stage_new(ctx, &text, label)?;
    let result = setup_passphrase(&repo, access).and_then(|pass| {
        create_or_verify(ctx, &repo, label, &pass, expect_existing)?;
        Ok(pass)
    });
    let pass = match result {
        Ok(pass) => pass,
        Err(e) => {
            cleanup_tmp(ctx, &tmp);
            return Err(e);
        }
    };
    commit_staged(ctx, &tmp, ApplyScope::Full)?;
    ctx.service.remember(&repo.config, pass);
    Ok(())
}

/// Resolve once, after staging: a command (the entry's or the default's)
/// runs here. Never forward a command's stderr to the log.
fn setup_passphrase(repo: &ResolvedRepo, access: SetupAccess) -> Result<Zeroizing<String>, String> {
    let configured = || {
        vykar_core::app::passphrase::configured_passphrase(&repo.config)
            .ok()
            .flatten()
    };
    let pass = match access {
        SetupAccess::Typed(secret) => secret.0,
        SetupAccess::Command(_) => configured()
            .filter(|p| !p.is_empty())
            .ok_or(COMMAND_FAILED)?,
        SetupAccess::Inherit => {
            let enc = &repo.config.encryption;
            if enc.passphrase.is_none() && enc.passcommand.is_none() {
                return Err(
                    "No global passphrase is configured. Go back and enter a passphrase.".into(),
                );
            }
            configured().ok_or("Could not obtain the global passphrase. Check the command in Passphrase & compression or go back and enter a passphrase.")?
        }
    };
    if pass.is_empty() {
        return Err("The passphrase is empty. Go back and enter a passphrase.".into());
    }
    Ok(pass)
}

/// The candidate text: AddRepository, then AddSource when `source` is Some.
/// The source is checked as the Add source step's save is (check_add_source).
fn candidate_text(
    ctx: &WorkerContext,
    on_disk: &str,
    repo: &NewRepository,
    source: Option<&NewSource>,
) -> Result<String, String> {
    let text = config_edit::apply(on_disk, &ConfigEdit::AddRepository(repo.clone()))
        .map_err(|e| e.to_string())?;
    let Some(source) = source else {
        return Ok(text);
    };
    let view = EditableConfig::parse(&text).ok();
    crate::add_sources::check_add_source(view.as_ref(), &ctx.runtime.repos, source)?;
    config_edit::apply(&text, &ConfigEdit::AddSource(source.clone())).map_err(|e| e.to_string())
}

/// Stage the candidate and find the new entry by label. Removes the tmp file
/// on every Err.
fn stage_new(
    ctx: &WorkerContext,
    text: &str,
    label: &str,
) -> Result<(PathBuf, ResolvedRepo), String> {
    let (tmp, repos) = stage_candidate(ctx, text)?;
    match config::select_repo(&repos, label) {
        Some(repo) => Ok((tmp, repo.clone())),
        None => {
            cleanup_tmp(ctx, &tmp);
            Err(NOT_FOUND_AFTER_CHECK.into())
        }
    }
}

/// Classify the target with one storage request; observes `cancel`.
pub(super) fn probe_target(repo: &ResolvedRepo, cancel: &CancelToken) -> SetupTarget {
    let cfg = &repo.config;
    let backend = match storage::backend_from_config(
        &cfg.repository
            .storage_config(cfg.limits.connections)
            .with_cancel(cancel.clone()),
    ) {
        Ok(b) => b,
        Err(e) => return SetupTarget::Refused(e.to_string()),
    };
    match backend.exists("config") {
        Ok(true) => SetupTarget::Existing,
        Ok(false) => match classify_init_target(&cfg.repository.url) {
            InitTarget::Remote | InitTarget::Offerable => SetupTarget::New,
            InitTarget::NotEmpty => SetupTarget::NotEmpty,
            InitTarget::Unavailable => SetupTarget::Unavailable,
            InitTarget::Invalid(reason) => SetupTarget::Refused(reason),
        },
        Err(e) => SetupTarget::Refused(format!("The location cannot be reached: {e}")),
    }
}

/// Create the repository, or verify the passphrase of the one that is there.
fn create_or_verify(
    ctx: &WorkerContext,
    repo: &ResolvedRepo,
    label: &str,
    pass: &str,
    expect_existing: bool,
) -> Result<(), String> {
    match probe_target(repo, &ctx.cancel_requested.current()) {
        SetupTarget::New if expect_existing => Err(NO_LONGER_THERE.into()),
        SetupTarget::New => match init::run(&repo.config, pass) {
            Ok(_) => {
                send_log(&ctx.ui_tx, format!("[{label}] Repository initialized."));
                Ok(())
            }
            // Created by someone else since the check: treated as existing.
            Err(VykarError::RepoAlreadyExists(_)) => verify(repo, pass),
            Err(e) => Err(format!("The repository could not be created: {e}")),
        },
        SetupTarget::Existing => verify(repo, pass),
        SetupTarget::NotEmpty => Err(NOT_EMPTY.into()),
        SetupTarget::Unavailable => Err(UNAVAILABLE.into()),
        SetupTarget::Refused(msg) => Err(msg),
    }
}

fn verify(repo: &ResolvedRepo, pass: &str) -> Result<(), String> {
    match info::run(&repo.config, pass) {
        Ok(_) => Ok(()),
        Err(e) if e.is_passphrase_failure() => Err(WRONG_PASSPHRASE.into()),
        Err(VykarError::RepoNotFound(_)) => Err(NO_LONGER_THERE.into()),
        Err(VykarError::RepoNeedsUpgrade { from, .. }) => Err(old_format(from)),
        Err(e) => Err(format!("The repository could not be opened: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use vykar_core::config::minimal_config_template;
    use vykar_core::testing::{TEST_PASSPHRASE, with_cheap_kdf, with_quick_cipher_selection};

    use super::super::config_cmds::{CHANGED_ON_DISK, STALE_FORM};
    use super::super::test_support::{Harness, harness, yaml_str};
    use super::*;
    use crate::messages::{AppCommand, SetupSecret};

    fn setup_harness(template: &str) -> Harness {
        let template = template.to_string();
        harness(move |tmp| template.replace("{tmp}", &tmp.display().to_string()))
    }

    fn config_path(h: &Harness) -> PathBuf {
        h.tmp.path().join("config.yaml")
    }

    fn read(h: &Harness) -> Vec<u8> {
        std::fs::read(config_path(h)).unwrap()
    }

    fn no_tmp_file(h: &Harness) -> bool {
        !h.tmp.path().join("config.yaml.tmp").exists()
    }

    fn path_in(h: &Harness, name: &str) -> String {
        h.tmp.path().join(name).display().to_string()
    }

    fn request(h: &Harness, label: &str, url: &str, source: Option<NewSource>) -> SetupRequest {
        SetupRequest {
            repo: NewRepository {
                url: url.into(),
                label: Some(label.into()),
                ..NewRepository::default()
            },
            source,
            revision: h.ctx.config_revision,
        }
    }

    /// A first-run source labelled "docs".
    fn docs(paths: &[String]) -> Option<NewSource> {
        Some(NewSource {
            label: "docs".into(),
            paths: paths.to_vec(),
        })
    }

    /// Run a probe; exactly one SetupProbeResult is sent.
    fn probe(request: SetupRequest, h: &mut Harness) -> SetupTarget {
        handle_setup_probe(&mut h.ctx, request);
        let results: Vec<SetupTarget> = h
            .ui_rx
            .try_iter()
            .filter_map(|e| match e {
                UiEvent::SetupProbeResult(t) => Some(t),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1, "{results:?}");
        results.into_iter().next().unwrap()
    }

    /// Run a commit with the cheap KDF; exactly one SetupCommitResult is sent.
    fn commit(
        request: SetupRequest,
        h: &mut Harness,
        pass: &str,
        expect_existing: bool,
    ) -> Option<String> {
        let secret = SetupSecret(Zeroizing::new(pass.to_string()));
        with_cheap_kdf(|| {
            with_quick_cipher_selection(|| {
                handle_setup_commit(
                    &mut h.ctx,
                    request,
                    SetupAccess::Typed(secret),
                    expect_existing,
                )
            })
        });
        let results: Vec<Option<String>> = h
            .ui_rx
            .try_iter()
            .filter_map(|e| match e {
                UiEvent::SetupCommitResult { error } => Some(error),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1, "{results:?}");
        results.into_iter().next().unwrap()
    }

    /// A commit that must be refused: the config file stays byte-identical
    /// and no tmp file is left.
    fn refused_commit(
        request: SetupRequest,
        h: &mut Harness,
        pass: &str,
        expect_existing: bool,
    ) -> String {
        let before = read(h);
        let error = commit(request, h, pass, expect_existing).expect("the commit should fail");
        assert_eq!(read(h), before, "file changed");
        assert!(no_tmp_file(h));
        error
    }

    fn fetch_queued(h: &Harness) -> bool {
        h.app_rx
            .try_iter()
            .any(|c| matches!(c, AppCommand::FetchAllRepoInfo { .. }))
    }

    fn init_repo_at(url: &str) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("init.yaml");
        std::fs::write(
            &path,
            format!(
                "repositories:\n  - url: {}\n\
                 encryption:\n  mode: aes256gcm\n  passphrase: {}\n",
                yaml_str(url),
                yaml_str(TEST_PASSPHRASE)
            ),
        )
        .unwrap();
        let repos = config::load_and_resolve(&path).unwrap();
        with_cheap_kdf(|| init::run(&repos.first().unwrap().config, TEST_PASSPHRASE)).unwrap();
    }

    #[test]
    fn default_passphrase_creates_and_verifies_without_an_override() {
        for existing in [false, true] {
            let mut h = setup_harness(&format!(
                "encryption:\n  passphrase: {}\n",
                yaml_str(TEST_PASSPHRASE)
            ));
            let url = path_in(&h, "repo");
            if existing {
                init_repo_at(&url);
            }
            let req = request(&h, "backup", &url, None);
            with_cheap_kdf(|| {
                with_quick_cipher_selection(|| {
                    super::commit(&mut h.ctx, &req, SetupAccess::Inherit, existing)
                })
            })
            .unwrap();
            let text = String::from_utf8(read(&h)).unwrap();
            let view = EditableConfig::parse(&text).unwrap();
            assert!(!view.repositories.items.first().unwrap().encryption.present);
            let config = &h.ctx.runtime.repos.first().unwrap().config;
            assert!(h.ctx.service.is_cached(config));
            with_cheap_kdf(|| info::run(config, TEST_PASSPHRASE)).unwrap();
        }
    }

    #[test]
    fn rejected_defaults_leave_the_configuration_unchanged() {
        for top in [
            "",
            "encryption:\n  passphrase: ''\n",
            "encryption:\n  passphrase: incorrect\n",
        ] {
            let mut h = setup_harness(top);
            let url = path_in(&h, "repo");
            init_repo_at(&url);
            let before = read(&h);
            let req = request(&h, "backup", &url, None);
            let error =
                with_cheap_kdf(|| super::commit(&mut h.ctx, &req, SetupAccess::Inherit, true))
                    .unwrap_err();
            if top.contains("incorrect") {
                assert_eq!(error, WRONG_PASSPHRASE);
            }
            assert_eq!(read(&h), before);
            assert!(no_tmp_file(&h));
        }
    }

    #[cfg(unix)]
    #[test]
    fn failed_default_command_does_not_log_its_output_or_create_a_repository() {
        let mut h =
            setup_harness("encryption:\n  passcommand: 'echo private-detail >&2 && exit 1'\n");
        let url = path_in(&h, "repo");
        let req = request(&h, "backup", &url, None);
        let before = read(&h);
        let error = super::commit(&mut h.ctx, &req, SetupAccess::Inherit, false).unwrap_err();
        assert!(!error.contains("private-detail"));
        assert_eq!(read(&h), before);
        assert!(no_tmp_file(&h));
        assert!(!Path::new(&url).join("config").exists());
    }

    #[cfg(unix)]
    #[test]
    fn default_command_runs_once_on_commit_and_never_on_probe() {
        let mut h = setup_harness(
            "encryption:\n  passcommand: \"echo run >> '{tmp}/calls' && echo example-secret\"\n",
        );
        let url = path_in(&h, "repo");
        let calls = h.tmp.path().join("calls");
        let req = request(&h, "backup", &url, None);
        assert_eq!(super::probe(&h.ctx, &req), SetupTarget::New);
        assert!(!calls.exists());
        with_cheap_kdf(|| {
            with_quick_cipher_selection(|| {
                super::commit(&mut h.ctx, &req, SetupAccess::Inherit, false)
            })
        })
        .unwrap();
        assert_eq!(std::fs::read_to_string(calls).unwrap(), "run\n");
        let text = String::from_utf8(read(&h)).unwrap();
        assert!(!text.contains("passphrase:"));
        assert!(
            h.ctx
                .service
                .is_cached(&h.ctx.runtime.repos.first().unwrap().config)
        );
    }

    /// A command of the entry's own: written as its passcommand, run once to
    /// create the repository or to verify an existing one.
    #[cfg(unix)]
    #[test]
    fn own_command_creates_and_verifies_with_an_override() {
        for existing in [false, true] {
            let mut h = setup_harness(minimal_config_template());
            let url = path_in(&h, "repo");
            if existing {
                init_repo_at(&url);
            }
            let calls = h.tmp.path().join("calls");
            let command = format!(
                "echo run >> {} && echo {}",
                yaml_str(&calls.display().to_string()),
                TEST_PASSPHRASE
            );
            let req = request(&h, "backup", &url, None);
            with_cheap_kdf(|| {
                with_quick_cipher_selection(|| {
                    super::commit(
                        &mut h.ctx,
                        &req,
                        SetupAccess::Command(command.clone()),
                        existing,
                    )
                })
            })
            .unwrap();
            assert_eq!(std::fs::read_to_string(&calls).unwrap(), "run\n");
            let text = String::from_utf8(read(&h)).unwrap();
            let view = EditableConfig::parse(&text).unwrap();
            let enc = &view.repositories.items.first().unwrap().encryption.view;
            assert_eq!(enc.passcommand.as_ref().unwrap().text(), command);
            assert!(enc.passphrase.is_none());
            let config = &h.ctx.runtime.repos.first().unwrap().config;
            assert!(h.ctx.service.is_cached(config));
            with_cheap_kdf(|| info::run(config, TEST_PASSPHRASE)).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejected_own_commands_leave_the_configuration_unchanged() {
        for (command, expected) in [
            ("echo private-detail >&2 && exit 1", COMMAND_FAILED),
            ("true", COMMAND_FAILED),
            ("echo incorrect", WRONG_PASSPHRASE),
        ] {
            let mut h = setup_harness(minimal_config_template());
            let url = path_in(&h, "repo");
            init_repo_at(&url);
            let before = read(&h);
            let req = request(&h, "backup", &url, None);
            let error = with_cheap_kdf(|| {
                super::commit(&mut h.ctx, &req, SetupAccess::Command(command.into()), true)
            })
            .unwrap_err();
            assert_eq!(error, expected, "{command}");
            assert!(!error.contains("private-detail"));
            assert_eq!(read(&h), before);
            assert!(no_tmp_file(&h));
        }
    }

    #[test]
    fn starter_template_first_run_commit() {
        let mut h = setup_harness(minimal_config_template());
        let repo_url = path_in(&h, "repo");
        let source = path_in(&h, "a");
        std::fs::create_dir_all(&source).unwrap();
        let sources = vec![source.clone()];

        let target = probe(request(&h, "backup", &repo_url, docs(&sources)), &mut h);
        assert_eq!(target, SetupTarget::New);
        assert!(no_tmp_file(&h));

        let error = commit(
            request(&h, "backup", &repo_url, docs(&sources)),
            &mut h,
            TEST_PASSPHRASE,
            false,
        );
        assert_eq!(error, None);

        let repos = config::load_and_resolve(&config_path(&h)).unwrap();
        assert_eq!(repos.len(), 1);
        let repo = repos.first().unwrap();
        assert_eq!(repo.label.as_deref(), Some("backup"));
        assert!(
            repo.sources
                .iter()
                .any(|s| s.label == "docs" && s.paths == [source.clone()]),
            "{:?}",
            repo.sources
        );
        with_cheap_kdf(|| info::run(&repo.config, TEST_PASSPHRASE)).unwrap();
        assert!(fetch_queued(&h));
        assert!(no_tmp_file(&h));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(config_path(&h))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0);
        }
        let loaded = h.ctx.runtime.repos.first().unwrap();
        assert!(h.ctx.service.is_cached(&loaded.config));
    }

    #[test]
    fn first_run_source_label_is_checked() {
        let mut h = setup_harness("sources:\n  - path: '{tmp}/x'\n    label: docs\n");
        let url = path_in(&h, "repo");
        let target = probe(
            request(&h, "backup", &url, docs(&[path_in(&h, "a")])),
            &mut h,
        );
        assert_eq!(
            target,
            SetupTarget::Refused("A source named docs already exists.".into())
        );
        assert!(no_tmp_file(&h));
    }

    #[test]
    fn repository_only_keeps_sources_block() {
        let mut h = setup_harness("# c\nsources:\n  - '{tmp}/a'   # keep\n");
        let original = String::from_utf8(read(&h)).unwrap();
        let repo_url = path_in(&h, "repo");
        let error = commit(
            request(&h, "backup", &repo_url, None),
            &mut h,
            TEST_PASSPHRASE,
            false,
        );
        assert_eq!(error, None);
        let new = String::from_utf8(read(&h)).unwrap();
        assert!(new.starts_with(&original), "{new}");
    }

    #[test]
    fn second_repository_keeps_comments() {
        let mut h = setup_harness(
            "# top comment\n\
             repositories:\n  - url: '{tmp}/repo'\n    label: nas   # repo comment\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}'\n\
             # trailing comment\n",
        );
        let nas = h.ctx.runtime.repos.first().unwrap().config.clone();
        with_cheap_kdf(|| init::run(&nas, "gui-test")).unwrap();
        let original = String::from_utf8(read(&h)).unwrap();
        let two = path_in(&h, "two");
        let error = commit(
            request(&h, "two", &two, None),
            &mut h,
            TEST_PASSPHRASE,
            false,
        );
        assert_eq!(error, None);

        let new = String::from_utf8(read(&h)).unwrap();
        let original_lines: Vec<&str> = original.lines().collect();
        let added: Vec<&str> = new
            .lines()
            .filter(|l| !original_lines.contains(l))
            .collect();
        let kept: Vec<&str> = new.lines().filter(|l| !added.contains(l)).collect();
        assert_eq!(kept, original_lines);
        let added = added.join("\n");
        assert!(added.contains(&two), "{added}");
        assert!(added.contains("label: two"), "{added}");
        assert!(added.contains("mode: aes256gcm"), "{added}");
        assert!(added.contains(TEST_PASSPHRASE), "{added}");
        assert_eq!(h.ctx.runtime.repos.len(), 2);
    }

    #[test]
    fn not_empty_target() {
        let mut h = setup_harness(minimal_config_template());
        let full = h.tmp.path().join("full");
        std::fs::create_dir_all(&full).unwrap();
        std::fs::write(full.join("notes.txt"), b"x").unwrap();
        let url = full.display().to_string();
        let sources = vec![path_in(&h, "a")];

        assert_eq!(
            probe(request(&h, "backup", &url, docs(&sources)), &mut h),
            SetupTarget::NotEmpty
        );
        let error = refused_commit(
            request(&h, "backup", &url, docs(&sources)),
            &mut h,
            TEST_PASSPHRASE,
            false,
        );
        assert_eq!(error, NOT_EMPTY);
        let entries: Vec<_> = std::fs::read_dir(&full)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, ["notes.txt"]);
    }

    #[test]
    fn unavailable_target() {
        let mut h = setup_harness(minimal_config_template());
        let url = path_in(&h, "missing/repo");
        assert_eq!(
            probe(request(&h, "backup", &url, None), &mut h),
            SetupTarget::Unavailable
        );
        assert!(no_tmp_file(&h));
    }

    #[test]
    fn existing_repository_wrong_then_right() {
        let mut h = setup_harness(minimal_config_template());
        let url = path_in(&h, "existing");
        init_repo_at(&url);
        let repo_config = Path::new(&url).join("config");
        let config_bytes = std::fs::read(&repo_config).unwrap();
        let sources = vec![path_in(&h, "a")];

        assert_eq!(
            probe(request(&h, "backup", &url, docs(&sources)), &mut h),
            SetupTarget::Existing
        );
        let error = refused_commit(
            request(&h, "backup", &url, docs(&sources)),
            &mut h,
            "wrong",
            true,
        );
        assert_eq!(error, WRONG_PASSPHRASE);

        let error = commit(
            request(&h, "backup", &url, docs(&sources)),
            &mut h,
            TEST_PASSPHRASE,
            true,
        );
        assert_eq!(error, None);
        let repos = config::load_and_resolve(&config_path(&h)).unwrap();
        assert_eq!(repos.first().unwrap().label.as_deref(), Some("backup"));
        assert_eq!(std::fs::read(&repo_config).unwrap(), config_bytes);
    }

    #[test]
    fn expected_existing_but_gone() {
        let mut h = setup_harness(minimal_config_template());
        let url = path_in(&h, "repo");
        let error = refused_commit(
            request(&h, "backup", &url, None),
            &mut h,
            TEST_PASSPHRASE,
            true,
        );
        assert_eq!(error, NO_LONGER_THERE);
        assert!(!Path::new(&url).exists());
    }

    #[test]
    fn old_format_existing_is_refused() {
        let mut h = setup_harness(minimal_config_template());
        let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../vykar-core/tests/fixtures/v3-aes256gcm.tar.gz");
        let root = h.tmp.path().join("v3");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(&archive).unwrap(),
        ))
        .unpack(&root)
        .unwrap();
        let meta: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("meta.json")).unwrap()).unwrap();
        let pass = meta.get("passphrase").and_then(|v| v.as_str()).unwrap();
        let repo = root.join("repo");
        let config_bytes = std::fs::read(repo.join("config")).unwrap();
        let url = repo.display().to_string();

        assert_eq!(
            probe(request(&h, "old", &url, None), &mut h),
            SetupTarget::Existing
        );
        let error = refused_commit(request(&h, "old", &url, None), &mut h, pass, true);
        assert!(
            error.starts_with("This repository uses an older format (v3)"),
            "{error}"
        );
        assert_eq!(std::fs::read(repo.join("config")).unwrap(), config_bytes);
    }

    #[test]
    fn duplicate_label_refused_before_storage() {
        let mut h = setup_harness(
            "repositories:\n  - url: '{tmp}/repo'\n    label: nas\n\
             encryption:\n  mode: aes256gcm\n  passphrase: gui-test\n\
             sources:\n  - path: '{tmp}'\n",
        );
        let mut req = request(&h, "nas", "s3+http://127.0.0.1:1/b", None);
        req.repo.access_key_id = Some("id".into());
        req.repo.secret_access_key = Some("secret".into());
        req.repo.allow_insecure_http = true;
        let target = probe(req, &mut h);
        assert!(
            matches!(&target, SetupTarget::Refused(msg) if msg.contains("duplicate repository label")),
            "{target:?}"
        );
        assert!(no_tmp_file(&h));
    }

    #[test]
    fn stale_revision_refused() {
        let mut h = setup_harness(minimal_config_template());
        let url = path_in(&h, "repo");
        let mut req = request(&h, "backup", &url, None);
        req.revision += 1;
        assert_eq!(
            probe(req.clone(), &mut h),
            SetupTarget::Refused(STALE_FORM.into())
        );
        let error = refused_commit(req, &mut h, TEST_PASSPHRASE, false);
        assert_eq!(error, STALE_FORM);
        assert!(!Path::new(&url).exists());
    }

    #[test]
    fn changed_on_disk_refused() {
        let mut h = setup_harness(minimal_config_template());
        std::fs::write(config_path(&h), "# edited elsewhere\n").unwrap();
        let url = path_in(&h, "repo");
        let error = refused_commit(
            request(&h, "backup", &url, None),
            &mut h,
            TEST_PASSPHRASE,
            false,
        );
        assert_eq!(error, CHANGED_ON_DISK);
    }

    #[test]
    fn missing_label_refused() {
        let mut h = setup_harness(minimal_config_template());
        let url = path_in(&h, "repo");
        let mut req = request(&h, "backup", &url, None);
        req.repo.label = None;
        assert_eq!(
            probe(req.clone(), &mut h),
            SetupTarget::Refused(NO_LABEL.into())
        );
        assert_eq!(
            refused_commit(req, &mut h, TEST_PASSPHRASE, false),
            NO_LABEL
        );
    }
}
