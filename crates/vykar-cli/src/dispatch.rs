use std::process::ExitCode;
use std::sync::atomic::Ordering;

use vykar_core::app::AppService;
use vykar_core::app::passphrase::RepoPassphrase;
use vykar_core::app::service::HookedCommand;
use vykar_core::config::{ResolvedRepo, VykarConfig};
use vykar_core::repo::control::CancelToken;
use vykar_core::storage::{ParsedUrl, parse_repo_url};

use crate::cli::{Cli, Commands, KeyCommand};
use crate::cmd;
use crate::cmd::backup::BackupRunOpts;
use crate::error::{CliError, CliResult};
use crate::json::{self, JsonResult, Output};
use crate::passphrase::TtyPrompt;
use crate::{EXIT_ERROR, EXIT_INTERRUPTED, EXIT_PARTIAL, signal};

pub(crate) fn warn_if_untrusted_rest(config: &VykarConfig, label: Option<&str>) {
    let Ok(parsed) = parse_repo_url(&config.repository.url) else {
        return;
    };
    let ParsedUrl::Rest { url } = parsed else {
        return;
    };

    let repo_name = label.unwrap_or(&config.repository.url);
    if url.starts_with("http://") {
        eprintln!(
            "Warning: repository '{repo_name}' uses non-HTTPS REST URL '{url}'. Transport is not TLS-protected."
        );
    }
}

/// Backup: hooks, passphrase and sources through the app service. Returns
/// `Ok(had_partial)` — `true` if backup had soft errors but still succeeded.
pub(crate) fn dispatch_backup(
    command: &Commands,
    repo: &ResolvedRepo,
    service: &mut AppService,
    cancel: &CancelToken,
    verbose: u8,
    out: Output<'_>,
) -> CliResult<bool> {
    let Commands::Backup {
        label: user_label,
        compression,
        connections,
        threads,
        source,
        paths,
        ..
    } = command
    else {
        return Err(CliError::from("dispatch_backup called for another command"));
    };
    cmd::backup::run_backup(
        service,
        repo,
        BackupRunOpts {
            user_label: user_label.clone(),
            compression_override: compression.clone(),
            connections: connections.map(usize::from),
            threads: threads.map(usize::from),
            paths: paths.clone(),
            source_filter: source,
            cancel,
            verbose,
        },
        out,
    )
}

/// Every other per-repository command. `passphrase` is lazy: commands that
/// need none (init, delete, clear-sessions) never resolve it. Returns
/// `Ok(had_partial)`. `out` reaches list, info, prune, compact and check;
/// the other commands never see `Output::Json` (`--json` refuses them).
pub(crate) fn dispatch_command(
    command: &Commands,
    repo: &ResolvedRepo,
    passphrase: &mut RepoPassphrase<'_>,
    cancel: &CancelToken,
    out: Output<'_>,
) -> CliResult<bool> {
    let cfg = &repo.config;
    let label = repo.label.as_deref();
    let sources = &repo.sources;

    match command {
        Commands::Init { .. } => cmd::init::run_init(cfg, label).map(|()| false),
        Commands::Backup { .. } => Err(CliError::from(
            "'backup' is dispatched through the app service",
        )),
        Commands::List { source, last, .. } => {
            cmd::list::run_list(source, *last, cancel, passphrase, out).map(|()| false)
        }
        Commands::Snapshot { command, .. } => {
            cmd::snapshot::run_snapshot_command(command, cancel, passphrase).map(|()| false)
        }
        Commands::Restore {
            snapshot,
            dest,
            pattern,
            verify,
            continue_on_error,
            ..
        } => cmd::restore::run_restore(
            cfg,
            snapshot.clone(),
            dest.clone(),
            pattern.clone(),
            *verify,
            *continue_on_error,
            cancel,
            passphrase,
        ),
        Commands::Delete {
            yes_delete_this_repo,
            ..
        } => cmd::delete::run_delete_repo(cfg, label, *yes_delete_this_repo).map(|()| false),
        Commands::Prune {
            dry_run,
            list,
            source,
            compact,
            ..
        } => cmd::prune::run_prune(
            cfg, *dry_run, *list, *compact, sources, source, cancel, passphrase, out,
        )
        .map(|()| false),
        Commands::Check {
            verify_data,
            distrust_server,
            repair,
            dry_run,
            yes,
            ..
        } => cmd::check::run_check(
            cfg,
            *verify_data,
            *distrust_server,
            *repair,
            *dry_run,
            *yes,
            cancel,
            passphrase,
            out,
        )
        .map(|()| false),
        Commands::Info { .. } => cmd::info::run_info(cfg, label, passphrase, out).map(|()| false),
        Commands::Key { command, .. } => match command {
            KeyCommand::Export { output, .. } => {
                cmd::key::run_key_export(cfg, output.as_deref(), passphrase).map(|()| false)
            }
            KeyCommand::Import { file, force, .. } => {
                cmd::key::run_key_import(cfg, file, *force, passphrase).map(|()| false)
            }
        },
        Commands::Mount {
            snapshot,
            source,
            address,
            cache_size,
            ..
        } => cmd::mount::run_mount(
            snapshot.as_deref(),
            address,
            *cache_size,
            source,
            cancel,
            passphrase,
        )
        .map(|()| false),
        Commands::ClearSessions { stale, .. } => {
            cmd::clear_sessions::run_clear_sessions(cfg, *stale).map(|()| false)
        }
        Commands::Compact {
            report_unreferenced: true,
            ..
        } => cmd::compact::run_report_unreferenced(cancel, passphrase).map(|()| false),
        Commands::Compact {
            threshold,
            max_repack_size,
            dry_run,
            ..
        } => {
            let t = threshold.unwrap_or(cfg.compact.threshold);
            cmd::compact::run_compact(
                cfg,
                t,
                max_repack_size.clone(),
                *dry_run,
                cancel,
                passphrase,
                out,
            )
            .map(|()| false)
        }
        Commands::Upgrade {
            yes, commit_mode, ..
        } => cmd::upgrade::run_upgrade(cfg, *yes, commit_mode.map(Into::into), passphrase)
            .map(|()| false),
        Commands::Config { .. } => Err(CliError::from(
            "'config' command should be handled before config resolution",
        )),
        Commands::Daemon { .. } => Err(CliError::from(
            "'daemon' command should be handled before per-repo dispatch",
        )),
    }
}

/// Run the subcommand against every selected repository, aggregating the
/// outcome: any hard error wins over a partial, which wins over success.
/// With `json_command`, every repository's result is collected and printed
/// as one document before the exit code is returned.
pub(crate) fn run_all_repos(
    cli: &Cli,
    repos: &[&ResolvedRepo],
    service: &mut AppService,
    json_command: Option<&str>,
) -> ExitCode {
    let mut entries: Vec<json::RepoEntry> = Vec::new();
    let code = run_each_repo(cli, repos, service, json_command.map(|_| &mut entries));
    let Some(command) = json_command else {
        return code;
    };
    if !json::print_document(command, &entries) && code == ExitCode::SUCCESS {
        return ExitCode::from(EXIT_ERROR);
    }
    code
}

/// The loop of [`run_all_repos`]: `entries` collects one entry per
/// repository that ran, in JSON mode.
fn run_each_repo(
    cli: &Cli,
    repos: &[&ResolvedRepo],
    service: &mut AppService,
    mut entries: Option<&mut Vec<json::RepoEntry>>,
) -> ExitCode {
    let multi = repos.len() > 1;
    let mut had_error = false;
    let mut had_partial = false;

    for repo in repos {
        if signal::SHUTDOWN.load(Ordering::SeqCst) {
            break;
        }

        if multi {
            eprintln!("--- Repository: {} ---", repo.label_or_url());
        }
        warn_if_untrusted_rest(&repo.config, repo.label.as_deref());

        let mut slot = None;
        let out = Output::from_slot(entries.is_some().then_some(&mut slot));
        let result = run_repo_command(cli, repo, service, out);
        if let Some(entries) = entries.as_deref_mut() {
            entries.push(json::RepoEntry {
                repository: json::RepoRef {
                    name: repo.label_or_url().to_string(),
                    label: repo.label.clone(),
                    url: repo.config.repository.url.clone(),
                },
                outcome: json::outcome_of(&result),
                result: slot,
            });
        }
        let result = swallow_skip(result);
        if signal::SHUTDOWN.load(Ordering::SeqCst) {
            eprintln!("Interrupted");
            return ExitCode::from(EXIT_INTERRUPTED);
        }
        match result {
            Ok(partial) => {
                if partial {
                    had_partial = true;
                }
            }
            Err(e) => {
                eprintln!("Error: {e}");
                had_error = true;
                if multi {
                    continue;
                }
                return ExitCode::from(EXIT_ERROR);
            }
        }
    }

    if signal::SHUTDOWN.load(Ordering::SeqCst) {
        eprintln!("Interrupted");
        return ExitCode::from(EXIT_INTERRUPTED);
    }
    if had_error {
        return ExitCode::from(EXIT_ERROR);
    }
    if had_partial {
        return ExitCode::from(EXIT_PARTIAL);
    }
    ExitCode::SUCCESS
}

/// A skip requested by a hook, or a dismissed passphrase prompt, is reported
/// and counts as success.
pub(crate) fn swallow_skip(result: CliResult<bool>) -> CliResult<bool> {
    match result {
        Err(CliError::Ops(vykar_core::app::OpsError::Skipped(reason))) => {
            eprintln!("Skipped: {reason}");
            Ok(false)
        }
        other => other,
    }
}

/// Execute a subcommand against one repo. Returns `Ok(had_partial)` where
/// `true` means backup had soft errors. A skip (a hook's, or a dismissed
/// passphrase prompt) is returned as `OpsError::Skipped`: callers pass the
/// result through [`swallow_skip`]. In JSON mode `out` receives the result.
/// The caller prints the untrusted-REST warning for `repo` first, once per
/// repository and before any backend is probed.
pub(crate) fn run_repo_command(
    cli: &Cli,
    repo: &ResolvedRepo,
    service: &mut AppService,
    out: Output<'_>,
) -> CliResult<bool> {
    let shutdown = signal::shutdown_token();
    let Some(cmd) = &cli.command else {
        return Err(CliError::from("the bare command runs through the cycle"));
    };
    let mut prompt = TtyPrompt;
    let mut slot = match out {
        Output::Human => None,
        Output::Json(slot) => Some(slot),
    };
    if matches!(cmd, Commands::Backup { .. }) {
        // Repo and source hooks run inside the service's backup.
        dispatch_backup(
            cmd,
            repo,
            service,
            shutdown,
            cli.verbose,
            Output::from_slot(slot),
        )
    } else if let Some((hooked, dry_run)) = cmd.hooked() {
        let result = service.run_hooked(repo, hooked, dry_run, &mut prompt, &mut |_| {}, |pass| {
            dispatch_command(
                cmd,
                repo,
                pass,
                shutdown,
                Output::from_slot(slot.as_deref_mut()),
            )
        });
        match (result, cmd) {
            // Compact runs as its own hooked command once prune's lifecycle
            // has ended, as in the default cycle. A failed or skipped prune
            // does not compact, nor does one interrupted by a shutdown.
            (
                Ok(partial),
                Commands::Prune {
                    compact: true,
                    dry_run,
                    ..
                },
            ) if !signal::SHUTDOWN.load(Ordering::SeqCst) => {
                let mut compact_slot = None;
                let compact_out = Output::from_slot(slot.is_some().then_some(&mut compact_slot));
                let result = service.run_hooked(
                    repo,
                    HookedCommand::Compact,
                    *dry_run,
                    &mut prompt,
                    &mut |_| {},
                    |pass| {
                        crate::cmd::compact::run_compact(
                            &repo.config,
                            repo.config.compact.threshold,
                            None,
                            *dry_run,
                            shutdown,
                            pass,
                            compact_out,
                        )
                        .map(|()| partial)
                    },
                );
                // Both halves land in the prune's entry.
                if let Some(Some(JsonResult::Prune(p))) = slot.as_deref_mut() {
                    p.compact_outcome = Some(json::outcome_of(&result));
                    if let Some(JsonResult::Compact(c)) = compact_slot {
                        p.compact_stats = Some(c.stats);
                    }
                }
                result
            }
            (other, _) => other,
        }
    } else {
        let mut pass = service.passphrase(&repo.config, repo.label.as_deref(), &mut prompt);
        dispatch_command(cmd, repo, &mut pass, shutdown, Output::from_slot(slot))
    }
}

#[cfg(test)]
mod tests {
    /// A repository whose `failed_prune` hook appends `failed` to `log`.
    #[cfg(unix)]
    fn repo_with_failed_hook(log: &std::path::Path) -> super::ResolvedRepo {
        use vykar_core::config::{HooksConfig, RepositoryConfig, VykarConfig};
        let config = VykarConfig {
            repository: RepositoryConfig {
                url: "/nonexistent/repo".into(),
                ..RepositoryConfig::default()
            },
            ..VykarConfig::default()
        };
        let cmd = format!("echo failed >> '{}'", log.display());
        super::ResolvedRepo {
            label: None,
            config,
            global_hooks: HooksConfig::default(),
            repo_hooks: HooksConfig {
                hooks: [("failed_prune".to_string(), vec![cmd])].into(),
            },
            sources: Vec::new(),
        }
    }

    #[cfg(unix)]
    #[test]
    fn service_run_hooked_keeps_the_cli_error() {
        use super::{AppService, CliError, HookedCommand};
        use vykar_core::app::passphrase::NoPrompt;
        use vykar_types::error::VykarError;

        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("log");
        let repo = repo_with_failed_hook(&log);
        let mut service = AppService::new();
        let mut run = |dry_run: bool, err: CliError| {
            service.run_hooked(
                &repo,
                HookedCommand::Prune,
                dry_run,
                &mut NoPrompt,
                &mut |_| {},
                |_| Err::<(), _>(err),
            )
        };

        let r = run(false, CliError::Msg("boom".into()));
        assert!(matches!(&r, Err(CliError::Msg(m)) if m == "boom"), "{r:?}");
        assert_eq!(std::fs::read_to_string(&log).unwrap().trim(), "failed");

        let r = run(false, CliError::Vykar(VykarError::Interrupted));
        assert!(
            matches!(r, Err(CliError::Vykar(VykarError::Interrupted))),
            "{r:?}"
        );

        // A dry run runs no hooks: `failed_prune` does not fire.
        std::fs::remove_file(&log).unwrap();
        let r = run(true, CliError::Msg("boom".into()));
        assert!(matches!(&r, Err(CliError::Msg(m)) if m == "boom"), "{r:?}");
        assert!(!log.exists());
    }
}
