//! `vykar compact --report-unreferenced`: what a mark finds, with nothing changed.

use std::collections::HashMap;

use tracing::debug;

use crate::commands::mark;
use crate::commands::util::open_repo;
use crate::config::VykarConfig;
use crate::repo::OpenOptions;
use crate::repo::Repo;
use crate::repo::control::CancelToken;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::{COMPACT_MARK_ATTEMPTS, head_moved, mark_snapshots};

/// What a mark found in the index (`vykar compact --report-unreferenced`).
/// Nothing on storage changes to produce it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnreferencedReport {
    pub snapshots: usize,
    pub tree_chunks: usize,
    pub tree_stored_bytes: u64,
    pub items: u64,
    pub references: u64,
    pub entries: usize,
    pub referenced: usize,
    /// Index entries no live snapshot references, sorted by chunk ID. The
    /// next compact keeps those a backup segment younger than T_pack added.
    pub unreferenced: Vec<ChunkId>,
    pub unreferenced_bytes: u64,
    /// Packs holding at least one unreferenced entry / only unreferenced ones.
    pub packs_with_unreferenced: usize,
    pub packs_only_unreferenced: usize,
    /// Stored bytes (sum of `stored_size`) of the entries in the packs
    /// counted by `packs_only_unreferenced`.
    pub packs_only_unreferenced_bytes: u64,
}

/// Open the repository and run `report_unreferenced_on_repo`: the report of
/// `vykar compact --report-unreferenced`.
pub fn report_unreferenced(
    config: &VykarConfig,
    passphrase: Option<&str>,
    cancel: &CancelToken,
) -> Result<UnreferencedReport> {
    let mut repo = open_repo(config, passphrase, OpenOptions::new(), cancel)?;
    report_unreferenced_on_repo(&mut repo, cancel)
}

/// Load the index, list snapshots strictly, mark from the tree-chunk cache
/// first, and tally the index against the mark. Fails closed. On success,
/// drops cached tree chunks no live snapshot uses.
///
/// Read-only for the repository's data: no index, pack or snapshot object is
/// written. It registers no session and reaps nothing, on either kind of
/// repository: it writes nothing a writer depends on. A mark that fails
/// because a backup committed between the head read and the snapshot listing
/// (a moved head) is retried on the latest head, at most
/// [`COMPACT_MARK_ATTEMPTS`] times.
pub fn report_unreferenced_on_repo(
    repo: &mut Repo,
    cancel: &CancelToken,
) -> Result<UnreferencedReport> {
    let frame = |e: VykarError| {
        if mark::passes_through(&e) {
            e
        } else {
            VykarError::Other(format!(
                "cannot report unreferenced chunks, nothing was changed: {e}. {}",
                vykar_types::error::mark_refusal_advice(&e)
            ))
        }
    };
    // Refuses `MultiWriterUnsupported` before anything.
    repo.commit_mode()?;
    repo.load_latest_chunk_index()?;
    let mut attempt = 1;
    loop {
        match report_marked(repo, cancel) {
            Ok(report) => return Ok(report),
            Err(e) if mark::passes_through(&e) => return Err(e),
            Err(e) if attempt < COMPACT_MARK_ATTEMPTS && head_moved(repo)? => {
                debug!("the index head moved during the report's mark ({e}); marking again");
                repo.load_latest_chunk_index()?;
                attempt += 1;
            }
            Err(e) => return Err(frame(e)),
        }
    }
}

/// The report of [`report_unreferenced_on_repo`] over the loaded index.
fn report_marked(repo: &mut Repo, cancel: &CancelToken) -> Result<UnreferencedReport> {
    let snaps = mark::load_snapshots_strict(repo, cancel)?;
    let refs: Vec<&mark::LiveSnapshot> = snaps.iter().collect();
    let positions = repo.chunk_index().positions();
    let (set, found) = mark_snapshots(repo, &refs, &positions, false, cancel)?;

    let mut report = UnreferencedReport {
        snapshots: snaps.len(),
        tree_chunks: set.len(),
        tree_stored_bytes: found.walk.stored_bytes,
        items: found.items,
        references: found.references,
        ..UnreferencedReport::default()
    };
    // Per pack: (unreferenced entries, referenced entries, stored bytes).
    let mut packs: HashMap<PackId, (u32, u32, u64)> = HashMap::new();
    positions.for_each_live(|p, id, e| {
        report.entries += 1;
        let tally = packs.entry(e.pack_id).or_default();
        tally.2 += u64::from(e.stored_size);
        let marked = found.is_marked(p);
        if marked {
            report.referenced += 1;
            tally.1 += 1;
        } else {
            report.unreferenced.push(id);
            report.unreferenced_bytes += u64::from(e.stored_size);
            tally.0 += 1;
        }
    });
    drop(positions);
    for (unreferenced, referenced, bytes) in packs.values() {
        if *unreferenced > 0 {
            report.packs_with_unreferenced += 1;
            if *referenced == 0 {
                report.packs_only_unreferenced += 1;
                report.packs_only_unreferenced_bytes += bytes;
            }
        }
    }
    report
        .unreferenced
        .sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));

    if let Some(cache) = repo.tree_cache() {
        cache.retain(|id| set.contains(id));
    }
    Ok(report)
}
