use std::collections::HashMap;

use crate::config::{RetentionConfig, SourceEntry, VykarConfig};
use crate::prune::{PruneDecision, apply_policy_by_label};
use crate::repo::control::CancelToken;
use vykar_types::error::{Result, VykarError};

use super::session_run::with_snapshot_removal_session;
use super::snapshot_ops::{prepare_removal_targets, remove_snapshots};
use super::util::{open_repo, refuse_on_append_only_server};
use crate::repo::{OpenOptions, Repo};

/// Aggregate result of a prune operation.
///
/// Prune only deletes `snapshots/<id>` objects (the commit point of each
/// removal); it does not read or write the index. The space the pruned
/// snapshots alone used is reclaimed by the next `vykar compact`.
///
/// Serialized in `vykar prune --json` (schema 1): the field names are JSON
/// names, so only add fields. The document's `stats` also carries
/// `warnings`, always empty, which the CLI adds (`vykar-cli/src/json.rs`
/// `PruneStatsJson`): every prune failure is returned as an error.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PruneStats {
    pub kept: usize,
    pub pruned: usize,
}

/// Formatted list entry for --list output (and `vykar prune --json`).
#[derive(Debug, Clone, serde::Serialize)]
pub struct PruneListEntry {
    /// "keep" or "prune".
    pub action: String,
    pub snapshot_name: String,
    pub reasons: Vec<String>,
}

/// One prune run's knobs. Retention comes from the config passed alongside
/// (`retention`) and from `sources` (per-source `retention`).
#[derive(Debug, Clone, Copy, Default)]
pub struct PruneRequest<'a> {
    /// Decide and list; delete nothing.
    pub dry_run: bool,
    /// Return every keep/prune decision (`--list`); a dry run always does.
    pub list: bool,
    pub sources: &'a [SourceEntry],
    /// Only snapshots of these source labels; empty: all.
    pub source_filter: &'a [String],
}

pub fn run(
    config: &VykarConfig,
    passphrase: Option<&str>,
    req: &PruneRequest<'_>,
    cancel: &CancelToken,
) -> Result<(PruneStats, Vec<PruneListEntry>)> {
    // The backend observes `cancel` in its retry waits. The phases past
    // the commit point do not poll it, so after a cancel their requests get
    // one attempt each and no retries, and on SFTP a read in flight is
    // abandoned; they are crash-safe by design.
    let mut repo = open_repo(config, passphrase, OpenOptions::new(), cancel)?;
    run_on_repo(&mut repo, config, req, cancel)
}

/// One run's keep/prune decisions, from the snapshot list loaded at open and
/// "now" on this client's clock.
struct PruneDecisions {
    kept: usize,
    /// Newest first, as `apply_policy_by_label` orders them.
    to_prune: Vec<String>,
    /// Every decision when `list` or `dry_run`, else empty.
    list_entries: Vec<PruneListEntry>,
}

/// The decision part of a prune: no storage access.
///
/// # Errors
///
/// `Config` when no retention rule is configured; `apply_policy_by_label`'s.
fn decide(repo: &Repo, config: &VykarConfig, req: &PruneRequest<'_>) -> Result<PruneDecisions> {
    let now = repo.host_env().now_utc();

    // When --source is given, restrict to matching snapshots only
    let target_snapshots = if req.source_filter.is_empty() {
        repo.manifest().snapshots.clone()
    } else {
        repo.manifest()
            .snapshots
            .iter()
            .filter(|e| req.source_filter.contains(&e.source_label))
            .cloned()
            .collect()
    };

    // Build per-source retention map
    let source_retentions: HashMap<String, RetentionConfig> = req
        .sources
        .iter()
        .filter_map(|s| s.retention.as_ref().map(|r| (s.label.clone(), r.clone())))
        .collect();

    // Always group by source_label — labels are intrinsic to each
    // snapshot (recorded at backup time), so retention must apply
    // per-label regardless of whether the local config has a
    // `sources:` block. (Issue #138.)
    if !config.retention.has_any_rule() && source_retentions.values().all(|r| !r.has_any_rule()) {
        return Err(VykarError::Config(
            "no retention rules configured — set at least one keep_* option in the retention section or per-source".into(),
        ));
    }

    let decisions = apply_policy_by_label(
        &target_snapshots,
        &config.retention,
        &source_retentions,
        now,
    )?;

    // Build list output
    let mut list_entries = Vec::new();
    let mut kept = 0usize;
    let mut to_prune: Vec<String> = Vec::new();

    for entry in &decisions {
        match &entry.decision {
            PruneDecision::Keep { reasons } => {
                kept += 1;
                if req.list || req.dry_run {
                    list_entries.push(PruneListEntry {
                        action: "keep".into(),
                        snapshot_name: entry.snapshot_name.clone(),
                        reasons: reasons.clone(),
                    });
                }
            }
            PruneDecision::Prune => {
                to_prune.push(entry.snapshot_name.clone());
                if req.list || req.dry_run {
                    list_entries.push(PruneListEntry {
                        action: "prune".into(),
                        snapshot_name: entry.snapshot_name.clone(),
                        reasons: Vec::new(),
                    });
                }
            }
        }
    }

    Ok(PruneDecisions {
        kept,
        to_prune,
        list_entries,
    })
}

/// [`run`] on a repository opened with `OpenOptions::new()`. A prune runs in
/// a registered session (`with_snapshot_removal_session`) and decides in it;
/// a dry run registers none: it decides from the snapshot list loaded at
/// open and writes nothing, so it needs no write access and never fails
/// `Locked`.
pub fn run_on_repo(
    repo: &mut Repo,
    config: &VykarConfig,
    req: &PruneRequest<'_>,
    cancel: &CancelToken,
) -> Result<(PruneStats, Vec<PruneListEntry>)> {
    if req.dry_run {
        let d = decide(repo, config, req)?;
        return Ok((
            PruneStats {
                kept: d.kept,
                pruned: d.to_prune.len(),
            },
            d.list_entries,
        ));
    }
    with_snapshot_removal_session(repo, |repo| {
        let PruneDecisions {
            kept,
            mut to_prune,
            list_entries,
        } = decide(repo, config, req)?;
        if !to_prune.is_empty() {
            refuse_on_append_only_server(repo.storage().as_ref(), "vykar prune")?;
        }

        // Process oldest first
        to_prune.reverse();

        let targets = prepare_removal_targets(repo, &to_prune)?;
        let removed = remove_snapshots(repo, targets, cancel)?;

        Ok((
            PruneStats {
                kept,
                pruned: removed.len(),
            },
            list_entries,
        ))
    })
}
