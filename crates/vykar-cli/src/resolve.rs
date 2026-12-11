use std::process::ExitCode;
use std::sync::atomic::Ordering;

use vykar_core::app::AppService;
use vykar_core::app::passphrase::RepoPassphrase;
use vykar_core::app::preflight::{Availability, availability};
use vykar_core::config::ResolvedRepo;

use crate::cli::{self, Cli};
use crate::dispatch::{run_repo_command, swallow_skip, warn_if_untrusted_rest};
use crate::error::CliResult;
use crate::json::Output;
use crate::passphrase::TtyPrompt;
use crate::{EXIT_ERROR, EXIT_INTERRUPTED, EXIT_PARTIAL, signal};

/// Display name of the repo at a probe-result index. Every index handed here
/// comes from a classifier in this module, so an out-of-range one is a bug.
pub(crate) fn repo_name_at<'a>(repos: &[&'a ResolvedRepo], idx: usize) -> &'a str {
    repos
        .get(idx)
        .copied()
        .expect("dispatch repo index is valid")
        .label_or_url()
}

/// [`repo_name_at`] over a list of indices — the shape every "found in
/// multiple repositories" message needs.
pub(crate) fn repo_names_at<'a>(repos: &[&'a ResolvedRepo], indices: &[usize]) -> Vec<&'a str> {
    indices.iter().map(|i| repo_name_at(repos, *i)).collect()
}

/// Result of probing multiple repos for a snapshot name.
pub(crate) enum SnapshotDispatch {
    /// "latest" is ambiguous across repos — caller must specify --repo.
    RequireRepo,
    /// Snapshot not found in any repo (and all probes succeeded).
    NotFound,
    /// Exactly one available repo contains the snapshot.
    /// `skipped` lists any other repos that could not be probed.
    Unique {
        repo_idx: usize,
        skipped: Vec<(usize, String)>,
    },
    /// Multiple repos contain the snapshot.
    Ambiguous(Vec<usize>),
    /// Snapshot was not found in any available repo and at least one probe failed.
    ProbeError { errors: Vec<(usize, String)> },
}

/// Classify where a snapshot lives across multiple repos.
/// Pure decision logic — no I/O side effects beyond the lightweight probes.
pub(crate) fn classify_snapshot_target(
    service: &mut AppService,
    snap: &str,
    repos: &[&ResolvedRepo],
) -> SnapshotDispatch {
    if snap.eq_ignore_ascii_case("latest") {
        return SnapshotDispatch::RequireRepo;
    }

    let mut matches: Vec<usize> = Vec::new();
    let mut errors: Vec<(usize, String)> = Vec::new();

    for (i, repo) in repos.iter().enumerate() {
        if signal::SHUTDOWN.load(Ordering::SeqCst) {
            break;
        }
        if let Availability::LocalMissing(path) = availability(repo) {
            errors.push((i, format!("repository not found at '{path}'")));
            continue;
        }
        let mut prompt = TtyPrompt;
        let mut pass = service.passphrase(&repo.config, repo.label.as_deref(), &mut prompt);
        match probe_snapshot(&mut pass, &repo.config, snap) {
            Ok(true) => matches.push(i),
            Ok(false) => {}
            Err(e) => errors.push((i, e.to_string())),
        }
    }

    match matches.as_slice() {
        [only] => SnapshotDispatch::Unique {
            repo_idx: *only,
            skipped: errors,
        },
        [_, _, ..] => SnapshotDispatch::Ambiguous(matches),
        [] if !errors.is_empty() => SnapshotDispatch::ProbeError { errors },
        [] => SnapshotDispatch::NotFound,
    }
}

/// Probe whether a repo's manifest contains a snapshot (lightweight open).
fn probe_snapshot(
    passphrase: &mut RepoPassphrase<'_>,
    config: &vykar_core::config::VykarConfig,
    snapshot_name: &str,
) -> CliResult<bool> {
    passphrase.with(|passphrase| -> CliResult<_> {
        let repo = vykar_core::commands::util::open_repo(
            config,
            passphrase,
            vykar_core::OpenOptions::new(),
            crate::signal::shutdown_token(),
        )?;
        Ok(repo.manifest().find_snapshot(snapshot_name).is_some())
    })
}

/// Probe whether a repo's manifest contains each of two snapshots in a single open.
fn probe_diff_snapshots(
    passphrase: &mut RepoPassphrase<'_>,
    config: &vykar_core::config::VykarConfig,
    snap_a: &str,
    snap_b: &str,
) -> CliResult<(bool, bool)> {
    passphrase.with(|passphrase| -> CliResult<_> {
        let repo = vykar_core::commands::util::open_repo(
            config,
            passphrase,
            vykar_core::OpenOptions::new(),
            crate::signal::shutdown_token(),
        )?;
        let manifest = repo.manifest();
        Ok((
            manifest.find_snapshot(snap_a).is_some(),
            manifest.find_snapshot(snap_b).is_some(),
        ))
    })
}

/// Result of probing multiple repos for two snapshot names (snapshot diff).
pub(crate) enum DiffDispatch {
    /// Both snapshots found uniquely in the same available repo.
    /// `skipped` lists any other repos that could not be probed.
    Unique {
        repo_idx: usize,
        skipped: Vec<(usize, String)>,
    },
    /// One of the snapshots is missing in every probed repo.
    SnapshotNotFound { snapshot: String },
    /// Snapshots resolve to different repos.
    DifferentRepos { a_repo: String, b_repo: String },
    /// One of the snapshots matches multiple repos with no unique pairing.
    Ambiguous { snapshot: String, repos: Vec<usize> },
    /// "latest" is meaningless across repos.
    LatestRequiresRepo,
    /// No available repo contained both snapshots and at least one probe failed.
    ProbeError { errors: Vec<(usize, String)> },
}

/// Classify where two snapshots live across multiple repos.
pub(crate) fn classify_diff_target(
    service: &mut AppService,
    snap_a: &str,
    snap_b: &str,
    repos: &[&ResolvedRepo],
) -> DiffDispatch {
    if snap_a.eq_ignore_ascii_case("latest") || snap_b.eq_ignore_ascii_case("latest") {
        return DiffDispatch::LatestRequiresRepo;
    }

    let mut matches_a: Vec<usize> = Vec::new();
    let mut matches_b: Vec<usize> = Vec::new();
    let mut errors: Vec<(usize, String)> = Vec::new();

    for (i, repo) in repos.iter().enumerate() {
        if signal::SHUTDOWN.load(Ordering::SeqCst) {
            break;
        }
        if let Availability::LocalMissing(path) = availability(repo) {
            errors.push((i, format!("repository not found at '{path}'")));
            continue;
        }
        // One open and one passphrase scope for both snapshots.
        let mut prompt = TtyPrompt;
        let mut pass = service.passphrase(&repo.config, repo.label.as_deref(), &mut prompt);
        match probe_diff_snapshots(&mut pass, &repo.config, snap_a, snap_b) {
            Ok((found_a, found_b)) => {
                if found_a {
                    matches_a.push(i);
                }
                if found_b {
                    matches_b.push(i);
                }
            }
            Err(e) => errors.push((i, e.to_string())),
        }
    }

    // Classify by intersection: the diff can run iff there is exactly one
    // available repo containing both snapshots, even if another configured
    // repo is unavailable or one name also appears elsewhere without its pair.
    let intersection: Vec<usize> = matches_a
        .iter()
        .copied()
        .filter(|i| matches_b.contains(i))
        .collect();
    match intersection.as_slice() {
        [unique] => DiffDispatch::Unique {
            repo_idx: *unique,
            skipped: errors,
        },
        [_, _, ..] => {
            // Both snapshot names collide in multiple repos. Report the
            // narrower of the two name's match sets so the user can see
            // exactly where the ambiguity is.
            let (snapshot, ambiguous_in) = if matches_a.len() <= matches_b.len() {
                (snap_a, intersection)
            } else {
                (snap_b, intersection)
            };
            DiffDispatch::Ambiguous {
                snapshot: snapshot.to_string(),
                repos: ambiguous_in,
            }
        }
        [] => {
            if !errors.is_empty() {
                return DiffDispatch::ProbeError { errors };
            }
            if matches_a.is_empty() {
                return DiffDispatch::SnapshotNotFound {
                    snapshot: snap_a.to_string(),
                };
            }
            if matches_b.is_empty() {
                return DiffDispatch::SnapshotNotFound {
                    snapshot: snap_b.to_string(),
                };
            }
            // matches_a/matches_b are non-empty (checked above), so .first() is Some.
            let a_idx = *matches_a.first().expect("matches_a non-empty");
            let b_idx = *matches_b.first().expect("matches_b non-empty");
            let a_repo = repo_name_at(repos, a_idx).to_string();
            let b_repo = repo_name_at(repos, b_idx).to_string();
            DiffDispatch::DifferentRepos { a_repo, b_repo }
        }
    }
}

/// Reduce a single-repo command's outcome to an exit code, honoring a shutdown
/// signal that arrived while it ran.
fn finish(result: CliResult<bool>) -> ExitCode {
    if signal::SHUTDOWN.load(Ordering::SeqCst) {
        eprintln!("Interrupted");
        return ExitCode::from(EXIT_INTERRUPTED);
    }
    match result {
        Ok(true) => ExitCode::from(EXIT_PARTIAL),
        Ok(false) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::from(EXIT_ERROR)
        }
    }
}

/// Multi-repo dispatch for commands that name a specific snapshot: probe the
/// repositories, pick the one that actually holds it, and run there. Returns
/// `None` when the command should fall through to the run-everywhere path.
pub(crate) fn dispatch_targeted(
    cli: &Cli,
    repos: &[&ResolvedRepo],
    service: &mut AppService,
) -> Option<ExitCode> {
    if repos.len() < 2 {
        return None;
    }

    // A key belongs to exactly one repository. `key export` across several
    // would concatenate armor blocks (to stdout) or overwrite one file (with
    // `-o`), and `key import` carries one repository's key. Refused here,
    // before any repository is opened, so nothing is touched.
    if let Some(cli::Commands::Key { command }) = cli.command.as_ref() {
        let sub = match command {
            cli::KeyCommand::Export { .. } => "export",
            cli::KeyCommand::Import { .. } => "import",
        };
        eprintln!(
            "Error: `key {sub}` requires -R / --repo when multiple repositories are \
             configured — a key belongs to exactly one repository."
        );
        return Some(ExitCode::from(EXIT_ERROR));
    }

    // Bulk snapshot delete requires -R when multiple repos are configured,
    // since the smart single-snapshot probe cannot handle multiple names.
    if let Some(cli::Commands::Snapshot {
        command: cli::SnapshotCommand::Delete { snapshots, .. },
    }) = cli.command.as_ref()
        && snapshots.len() > 1
    {
        eprintln!(
            "Error: deleting multiple snapshots requires -R / --repo \
                 when multiple repositories are configured"
        );
        return Some(ExitCode::from(EXIT_ERROR));
    }

    if let Some(cli::Commands::Snapshot {
        command:
            cli::SnapshotCommand::Diff {
                snapshot_a,
                snapshot_b,
                ..
            },
    }) = cli.command.as_ref()
    {
        return Some(dispatch_diff(cli, repos, service, snapshot_a, snapshot_b));
    }

    let snap = cli.command.as_ref().and_then(|c| c.snapshot_name())?;
    Some(dispatch_snapshot(cli, repos, service, snap))
}

/// Probe both snapshot names and run the diff in the single repository that
/// holds them both, or explain why that could not be determined.
fn dispatch_diff(
    cli: &Cli,
    repos: &[&ResolvedRepo],
    service: &mut AppService,
    snapshot_a: &str,
    snapshot_b: &str,
) -> ExitCode {
    // Emit REST warnings before probing backends.
    for repo in repos {
        warn_if_untrusted_rest(&repo.config, repo.label.as_deref());
    }
    let outcome = classify_diff_target(service, snapshot_a, snapshot_b, repos);
    if signal::SHUTDOWN.load(Ordering::SeqCst) {
        eprintln!("Interrupted");
        return ExitCode::from(EXIT_INTERRUPTED);
    }
    match outcome {
        DiffDispatch::LatestRequiresRepo => {
            eprintln!(
                "Error: \'latest\' requires -R / --repo in snapshot diff when multiple \
                 repositories are configured"
            );
            ExitCode::from(EXIT_ERROR)
        }
        DiffDispatch::SnapshotNotFound { snapshot } => {
            eprintln!("Error: snapshot \'{snapshot}\' not found in any configured repository");
            ExitCode::from(EXIT_ERROR)
        }
        DiffDispatch::DifferentRepos { a_repo, b_repo } => {
            eprintln!(
                "Error: snapshot diff requires both snapshots to live in the same \
                 repository: \'{snapshot_a}\' is in \'{a_repo}\', \'{snapshot_b}\' is in \'{b_repo}\'"
            );
            ExitCode::from(EXIT_ERROR)
        }
        DiffDispatch::Ambiguous {
            snapshot,
            repos: rs,
        } => {
            eprintln!(
                "Error: snapshot \'{snapshot}\' is present in multiple repositories: {}. \
                 Use -R / --repo to select one.",
                repo_names_at(repos, &rs).join(", ")
            );
            ExitCode::from(EXIT_ERROR)
        }
        DiffDispatch::ProbeError { errors } => {
            eprintln!("Error: could not probe all repositories");
            for (i, err) in &errors {
                eprintln!("  {}:  {err}", repo_name_at(repos, *i));
            }
            eprintln!("Use -R / --repo to target a specific repository.");
            ExitCode::from(EXIT_ERROR)
        }
        DiffDispatch::Unique { repo_idx, skipped } => {
            for (i, err) in &skipped {
                eprintln!(
                    "Warning: skipping unavailable repository '{}': {err}",
                    repo_name_at(repos, *i)
                );
            }
            let Some(repo) = repos.get(repo_idx).copied() else {
                eprintln!("Internal error: diff target repo index out of range");
                return ExitCode::from(EXIT_ERROR);
            };
            finish(swallow_skip(run_repo_command(
                cli,
                repo,
                service,
                Output::Human,
            )))
        }
    }
}

/// Probe the repositories for `snap` and run the command in the one that holds
/// it, or explain why that could not be determined.
fn dispatch_snapshot(
    cli: &Cli,
    repos: &[&ResolvedRepo],
    service: &mut AppService,
    snap: &str,
) -> ExitCode {
    // Emit REST warnings before probing backends.
    for repo in repos {
        warn_if_untrusted_rest(&repo.config, repo.label.as_deref());
    }

    let outcome = classify_snapshot_target(service, snap, repos);
    if signal::SHUTDOWN.load(Ordering::SeqCst) {
        eprintln!("Interrupted");
        return ExitCode::from(EXIT_INTERRUPTED);
    }
    match outcome {
        SnapshotDispatch::RequireRepo => {
            eprintln!(
                "Error: \'latest\' requires -R / --repo when multiple repositories are configured"
            );
            ExitCode::from(EXIT_ERROR)
        }
        SnapshotDispatch::NotFound => {
            eprintln!("Error: snapshot \'{snap}\' not found in any configured repository");
            ExitCode::from(EXIT_ERROR)
        }
        SnapshotDispatch::Unique { repo_idx, skipped } => {
            for (i, err) in &skipped {
                eprintln!(
                    "Warning: skipping unavailable repository '{}': {err}",
                    repo_name_at(repos, *i)
                );
            }
            // Single match — dispatch without banner
            let Some(repo) = repos.get(repo_idx).copied() else {
                eprintln!("Internal error: snapshot dispatch index out of range");
                return ExitCode::from(EXIT_ERROR);
            };
            finish(swallow_skip(run_repo_command(
                cli,
                repo,
                service,
                Output::Human,
            )))
        }
        SnapshotDispatch::Ambiguous(indices) => {
            eprintln!(
                "Error: snapshot \'{snap}\' found in multiple repositories: {}. \
                 Use -R / --repo to select one.",
                repo_names_at(repos, &indices).join(", ")
            );
            ExitCode::from(EXIT_ERROR)
        }
        SnapshotDispatch::ProbeError { errors } => {
            eprintln!("Error: could not probe all repositories");
            for (i, err) in &errors {
                eprintln!("  {}:  {err}", repo_name_at(repos, *i));
            }
            eprintln!("Use -R / --repo to target a specific repository.");
            ExitCode::from(EXIT_ERROR)
        }
    }
}
