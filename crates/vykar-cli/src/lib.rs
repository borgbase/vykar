#![allow(clippy::print_stderr, clippy::print_stdout)]
#![cfg_attr(
    test,
    allow(
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unwrap_used
    )
)]

mod cli;
mod cmd;
mod config_gen;
mod cycle;
mod dispatch;
mod error;
mod format;
mod json;
mod logging;
mod passphrase;
mod progress;
mod prompt;
mod resolve;
pub(crate) mod signal;
mod table;

use std::process::ExitCode;

use clap::Parser;

use vykar_core::app::AppService;
use vykar_core::app::service::{CycleRequest, RepoSelection};
use vykar_core::config::{self, ResolvedRepo};

use crate::cli::{Cli, Commands};
use crate::config_gen::run_config_generate;
use crate::dispatch::run_all_repos;
use crate::logging::init_logging;
use crate::passphrase::TtyPrompt;
use crate::resolve::dispatch_targeted;

/// Exit code: hard error (backup failed, config error, etc.).
pub(crate) const EXIT_ERROR: u8 = 1;
/// Exit code: partial success (backup completed but some files were skipped,
/// or `restore --continue-on-error` left out damaged files).
pub(crate) const EXIT_PARTIAL: u8 = 3;
/// Exit code: cooperative shutdown via signal (SIGINT/SIGTERM).
pub(crate) const EXIT_INTERRUPTED: u8 = 130;

pub fn run() -> ExitCode {
    run_cli(Cli::parse())
}

pub(crate) fn run_cli(cli: Cli) -> ExitCode {
    signal::install_signal_handlers();
    init_logging(&cli);

    // Refused before any config is read, so a refused run has no side effects.
    let json_command = if cli.json {
        match json::json_command(cli.command.as_ref()) {
            Ok(name) => {
                // Stdout carries the document: hook output goes to stderr.
                vykar_core::app::set_hook_stdout_to_stderr();
                Some(name)
            }
            Err(msg) => {
                eprintln!("Error: {msg}");
                return ExitCode::from(EXIT_ERROR);
            }
        }
    } else {
        None
    };

    let source = match resolve_config_source(&cli) {
        Ok(s) => s,
        Err(code) => return code,
    };

    let all_repos = match load_repos(&cli, &source) {
        Ok(r) => r,
        Err(code) => return code,
    };

    let repo_selector = effective_repo_selector(&cli);
    let repos: Vec<&ResolvedRepo> = match repo_selector {
        Some(selector) => {
            vec![config::select_repo(&all_repos, selector).expect("repo selector was validated")]
        }
        None => all_repos.iter().collect(),
    };

    // One process, one command: values the probe validated are trusted.
    let mut service = AppService::one_shot();

    if let Some(code) = dispatch_targeted(&cli, &repos, &mut service) {
        return code;
    }

    if cli.command.is_none() {
        // An explicitly selected repository runs and fails if it is missing.
        let selection = match repo_selector {
            Some(_) => {
                let index = repos
                    .first()
                    .and_then(|selected| all_repos.iter().position(|r| std::ptr::eq(r, *selected)));
                // Never widen a named repository to all of them.
                let Some(index) = index else {
                    eprintln!("Error: the selected repository is not in the configuration");
                    return ExitCode::from(EXIT_ERROR);
                };
                RepoSelection::Explicit(index)
            }
            None => RepoSelection::All,
        };
        let multi = matches!(selection, RepoSelection::All) && all_repos.len() > 1;
        let request = CycleRequest {
            selection,
            source_filter: cli.source.clone(),
            verbose: cli.verbose >= 1,
        };
        let report = cycle::run_bare_cycle(
            &mut service,
            &all_repos,
            &request,
            cli.verbose,
            multi,
            &mut TtyPrompt,
        );
        return cycle::exit_code(&report);
    }

    run_all_repos(&cli, &repos, &mut service, json_command)
}

/// Point the per-user config and cache directories at a per-process temp
/// directory, so tests that open repositories in-process never write into
/// the developer's real home (installation ID, identity pins). Idempotent;
/// call before the test's first repository open.
#[cfg(test)]
#[allow(unsafe_code)]
pub(crate) fn init_test_environment() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let base = std::env::temp_dir().join(format!("vykar-cli-unit-{}", std::process::id()));
        let (home, config, cache) = (base.join("home"), base.join("config"), base.join("cache"));
        for dir in [&home, &config, &cache] {
            let _ = std::fs::create_dir_all(dir);
        }
        // SAFETY: Rust 2024 marks env mutation as unsafe due to process-global
        // races. This runs once behind `Once`, before the first repository
        // open of whichever test calls it first; other tests read the
        // environment only through `std::env`, which takes the same lock.
        unsafe {
            std::env::set_var("HOME", &home);
            std::env::set_var("USERPROFILE", &home);
            std::env::set_var("XDG_CONFIG_HOME", &config);
            std::env::set_var("APPDATA", &config);
            std::env::set_var("XDG_CACHE_HOME", &cache);
            std::env::set_var("LOCALAPPDATA", &cache);
        }
    });
}

/// Effective `--repo` selector: the subcommand's flag wins over the top-level one.
fn effective_repo_selector(cli: &Cli) -> Option<&str> {
    cli.command
        .as_ref()
        .and_then(|cmd| cmd.repo())
        .or(cli.repo.as_deref())
}

/// Validate the flags that must be checked before any config is read, run the
/// commands that own their own config lifecycle, and locate the config file for
/// everything else. `Err(code)` means the process is finished.
fn resolve_config_source(cli: &Cli) -> Result<config::ConfigSource, ExitCode> {
    // Reject top-level --repo/--source when a subcommand is present.
    // These flags belong on the subcommand itself (e.g. `vykar backup -R repo`).
    if cli.command.is_some() && (cli.repo.is_some() || !cli.source.is_empty()) {
        eprintln!(
            "Error: --repo/--source on the bare command cannot be combined with a subcommand.\n\
             Place -R/--repo and -S/--source after the subcommand instead."
        );
        return Err(ExitCode::from(EXIT_ERROR));
    }

    // Handle `config` subcommand early — no config file needed
    if let Some(Commands::Config { dest }) = &cli.command {
        if let Err(e) = run_config_generate(dest.as_deref()) {
            eprintln!("Error: {e}");
            return Err(ExitCode::from(EXIT_ERROR));
        }
        return Err(ExitCode::SUCCESS);
    }

    // Resolve config file
    let Some(source) = config::resolve_config_path(cli.config.as_deref()) else {
        eprintln!("Error: no configuration file found.");
        eprintln!("Searched:");
        for (path, level) in config::default_config_search_paths() {
            eprintln!("  {} ({})", path.display(), level);
        }
        eprintln!();
        eprintln!("Run `vykar config` to generate a starter config file.");
        return Err(ExitCode::from(EXIT_ERROR));
    };

    tracing::info!("Using config: {source}");

    // Handle `daemon` subcommand early — it owns its own config lifecycle
    // (loads, validates, and reloads config internally).
    if let Some(Commands::Daemon {
        http_listen,
        http_allow_public,
    }) = &cli.command
    {
        if cli.trust_repo {
            eprintln!("Error: --trust-repo cannot be used with the daemon command");
            return Err(ExitCode::from(EXIT_ERROR));
        }
        if let Some(addr) = http_listen
            && !addr.ip().is_loopback()
            && !*http_allow_public
        {
            eprintln!(
                "Error: --http-listen {addr} binds to a non-loopback address; \
                     pass --http-allow-public (or set VYKAR_HTTP_ALLOW_PUBLIC=1) to confirm"
            );
            return Err(ExitCode::from(EXIT_ERROR));
        }
        if let Err(e) = cmd::daemon::run_daemon(source, *http_listen) {
            eprintln!("Error: {e}");
            return Err(ExitCode::from(EXIT_ERROR));
        }
        return Err(ExitCode::SUCCESS);
    }

    Ok(source)
}

/// Load the configured repositories and apply `--repo` / `--trust-repo`.
/// `Err(code)` means the flags were rejected or the config was unusable.
fn load_repos(cli: &Cli, source: &config::ConfigSource) -> Result<Vec<ResolvedRepo>, ExitCode> {
    let mut all_repos = match config::load_and_resolve(source.path()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("Error: {e}");
            return Err(ExitCode::from(EXIT_ERROR));
        }
    };

    if all_repos.is_empty() {
        eprintln!(
            "Error: no repositories configured. Edit your config file and add a 'repositories' section."
        );
        return Err(ExitCode::from(EXIT_ERROR));
    }

    let repo_selector = effective_repo_selector(cli);

    // --trust-repo validation: must target exactly one repo.
    // Rejected for multi-repo without -R (would silently re-pin unrelated
    // repos during probing/dispatch).
    if cli.trust_repo && repo_selector.is_none() && all_repos.len() > 1 {
        eprintln!(
            "Error: --trust-repo requires -R / --repo when multiple repositories are configured"
        );
        return Err(ExitCode::from(EXIT_ERROR));
    }

    // Resolve --repo selector and set --trust-repo on the single targeted repo.
    if let Some(selector) = repo_selector {
        let matches_selector = |r: &ResolvedRepo| {
            r.label.as_deref() == Some(selector) || r.config.repository.url == selector
        };
        if !all_repos.iter().any(matches_selector) {
            eprintln!("Error: no repository matching '{selector}'");
            eprintln!("Available repositories:");
            for r in &all_repos {
                let label = r.label.as_deref().unwrap_or("-");
                eprintln!("  {label:12} {}", r.config.repository.url);
            }
            return Err(ExitCode::from(EXIT_ERROR));
        }
        if cli.trust_repo {
            for repo in all_repos.iter_mut().filter(|r| matches_selector(r)) {
                repo.config.trust_repo = true;
            }
        }
    } else if cli.trust_repo {
        // Single-repo config (multi-repo already rejected above).
        all_repos
            .first_mut()
            .expect("single-repo config was validated")
            .config
            .trust_repo = true;
    }

    Ok(all_repos)
}
