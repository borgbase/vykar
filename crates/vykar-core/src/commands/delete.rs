use std::collections::HashSet;

use vykar_types::error::Result;

use super::snapshot_ops::{RemovalTarget, prepare_removal_targets, remove_snapshots};
use super::util::{open_repo, refuse_on_append_only_server, with_snapshot_removal_session};
use crate::repo::control::CancelToken;
use crate::repo::{OpenOptions, Repo, RepoWriter};

pub struct DeleteStats {
    pub snapshot_name: String,
}

/// Aggregate result of a delete operation: the removed (or, in a dry run,
/// the resolved) snapshot names, deduplicated, in request order. Every
/// failure is returned as an error.
///
/// Delete only deletes `snapshots/<id>` objects (the commit point of each
/// removal); it does not read or write the index. The space the deleted
/// snapshots alone used is reclaimed by the next `vykar compact`.
pub struct DeleteResult {
    pub stats: Vec<DeleteStats>,
}

pub fn run(
    config: &crate::config::VykarConfig,
    passphrase: Option<&str>,
    snapshot_names: &[&str],
    dry_run: bool,
    cancel: &CancelToken,
) -> Result<DeleteResult> {
    // The backend observes `cancel` in its retry waits. The phases past
    // the commit point do not poll it, so after a cancel their requests get
    // one attempt each and no retries, and on SFTP a read in flight is
    // abandoned; they are crash-safe by design.
    let mut repo = open_repo(config, passphrase, OpenOptions::new(), cancel)?;
    run_on_repo(&mut repo, snapshot_names, dry_run, cancel)
}

/// [`run`] on a repository opened with `OpenOptions::new()`. A removal runs
/// in a registered session (`with_snapshot_removal_session`); a dry run
/// registers none: it only resolves the names against the snapshot list
/// loaded at open and writes nothing, so it needs no write access and never
/// fails `Locked`.
pub fn run_on_repo(
    repo: &mut Repo,
    snapshot_names: &[&str],
    dry_run: bool,
    cancel: &CancelToken,
) -> Result<DeleteResult> {
    if dry_run {
        let targets = resolve_targets(repo, snapshot_names)?;
        return Ok(delete_result(
            targets.into_iter().map(|t| t.snapshot_name).collect(),
        ));
    }
    with_snapshot_removal_session(repo, |repo| delete_on_writer(repo, snapshot_names, cancel))
}

/// The names deduplicated in order and resolved against the manifest
/// (`SnapshotNotFound` for the first unknown one).
fn resolve_targets(repo: &Repo, snapshot_names: &[&str]) -> Result<Vec<RemovalTarget>> {
    let mut seen = HashSet::new();
    let unique_names: Vec<&str> = snapshot_names
        .iter()
        .copied()
        .filter(|name| seen.insert(*name))
        .collect();
    prepare_removal_targets(repo, &unique_names)
}

fn delete_result(names: Vec<String>) -> DeleteResult {
    DeleteResult {
        stats: names
            .into_iter()
            .map(|snapshot_name| DeleteStats { snapshot_name })
            .collect(),
    }
}

/// The delete itself on a writer in a session (a shared one, or in the
/// simulator's `Call::ExclusiveDelete` an exclusive one): names
/// deduplicated in order, resolved and removed.
pub(crate) fn delete_on_writer(
    repo: &mut RepoWriter<'_>,
    snapshot_names: &[&str],
    cancel: &CancelToken,
) -> Result<DeleteResult> {
    let targets = resolve_targets(repo, snapshot_names)?;
    if !targets.is_empty() {
        refuse_on_append_only_server(repo.storage().as_ref(), "vykar snapshot delete")?;
    }
    Ok(delete_result(remove_snapshots(repo, targets, cancel)?))
}
