use crate::config::VykarConfig;
use crate::repo::control::CancelToken;
use crate::repo::manifest::SnapshotEntry;
use crate::repo::{Repo, TreeChunkSource};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::Item;
use vykar_types::error::Result;

use super::listing::{ListingRead, ListingView};
use super::util::open_repo;
use crate::repo::OpenOptions;

pub(crate) use super::listing::batched::*;
pub use super::listing::meta::*;
pub use super::listing::stream::*;

/// List all snapshots in the repository.
#[cfg(any(test, feature = "testing"))]
pub fn list_snapshots(
    config: &VykarConfig,
    passphrase: Option<&str>,
) -> Result<Vec<SnapshotEntry>> {
    let repo = open_repo(config, passphrase, OpenOptions::new(), &CancelToken::new())?;
    Ok(repo.manifest().snapshots.clone())
}

/// List all items in a specific snapshot, reading the listing a batch of
/// tree chunks at a time and decoding each tree chunk on its own.
/// Resolves the item stream through the local chunk table where there is
/// one, so no index download is needed.
#[cfg(any(test, feature = "testing"))]
pub fn list_snapshot_items(
    config: &VykarConfig,
    passphrase: Option<&str>,
    snapshot_name: &str,
) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    for_each_listed_item_inner(config, passphrase, snapshot_name, |item| {
        items.push(item);
        Ok(())
    })?;
    Ok(items)
}

/// Call `visit` for each item of snapshot `snapshot_name`, in stream order,
/// without holding the listing in memory: tree chunks are read in bounded
/// batches (the local tree-chunk cache first) and each is decoded on its own.
/// Resolves the item stream through the local chunk table where there is one.
#[cfg(any(test, feature = "testing"))]
pub fn for_each_listed_item(
    config: &VykarConfig,
    passphrase: Option<&str>,
    snapshot_name: &str,
    visit: impl FnMut(Item) -> Result<()>,
) -> Result<()> {
    for_each_listed_item_inner(config, passphrase, snapshot_name, visit).map(|_| ())
}

/// Call `visit` for each item of snapshot `snapshot_name`, in stream order,
/// on a freshly opened repository; returns the snapshot's `source_paths`.
#[cfg(any(test, feature = "testing"))]
fn for_each_listed_item_inner(
    config: &VykarConfig,
    passphrase: Option<&str>,
    snapshot_name: &str,
    visit: impl FnMut(Item) -> Result<()>,
) -> Result<Vec<String>> {
    let cancel = CancelToken::new();
    let mut repo = open_repo(config, passphrase, OpenOptions::new(), &cancel)?;
    for_each_listed_item_on_repo(&mut repo, snapshot_name, None, &cancel, visit)
}

/// Resolve `snapshot_name`, load its meta and the chunk index. Also returns
/// where the read started, for [`ReadOrigin::explain`].
fn listing_on_repo(repo: &mut Repo, snapshot_name: &str) -> Result<(SnapshotMeta, ReadOrigin)> {
    let resolved_name = repo
        .manifest()
        .resolve_snapshot(snapshot_name)?
        .name
        .clone();

    let origin = ReadOrigin::of(repo, &resolved_name)?;
    let meta = load_snapshot_meta(repo, &resolved_name)?;
    ensure_snapshot_view_index(repo)?;
    Ok((meta, origin))
}

/// Call `visit` for each item of `snapshot_name`, in stream order, reading
/// tree chunks in bounded batches, on a repository opened with
/// `OpenOptions::new()`. With `dir` given and
/// non-empty, only items whose display path (`Item::path`) equals `dir` or
/// starts with `dir + "/"` are visited, in stream order: the filter of
/// `vykar snapshot list --path`. That reads only the tree chunks of the
/// subtree when the snapshot's key index is usable and `dir` is a clean
/// path without U+FFFD (`list_under_on_repo`). Returns the snapshot's
/// `source_paths`. Loads the index ([`ensure_snapshot_view_index`]).
pub fn for_each_listed_item_on_repo(
    repo: &mut Repo,
    snapshot_name: &str,
    dir: Option<&str>,
    cancel: &CancelToken,
    visit: impl FnMut(Item) -> Result<()>,
) -> Result<Vec<String>> {
    let (meta, origin) = listing_on_repo(repo, snapshot_name)?;
    match dir.filter(|d| !d.is_empty()) {
        None => for_each_item_by_chunk(
            repo,
            &meta.item_ptrs,
            TreeChunkSource::CacheFirst,
            LISTING_BATCH_CHUNKS,
            LISTING_BATCH_STORED_BYTES,
            cancel,
            visit,
        )
        .map(drop),
        Some(dir) => list_under_on_repo(repo, &meta, dir, cancel, visit).map(drop),
    }
    .map_err(|e| origin.explain(repo, e))?;
    Ok(meta.source_paths)
}

/// How [`list_under_on_repo`] read, for the debug line and tests.
#[derive(Debug)]
pub(crate) enum ListUnderRead {
    Index(ListingRead),
    Whole(ChunkedListingStats),
}

impl ListUnderRead {
    /// The debug line of one [`list_under_on_repo`] read.
    fn log(&self) {
        match self {
            Self::Index(stats) => tracing::debug!(
                "list under: index (via_index {}, fallback {:?}, {} tree chunks, {} B stored, {} matches)",
                stats.via_index,
                stats.fallback,
                stats.chunks_read,
                stats.stored_bytes,
                stats.matches
            ),
            Self::Whole(stats) => {
                tracing::debug!("list under: whole listing ({} tree chunks)", stats.chunks)
            }
        }
    }
}

/// Whether a display path can be narrowed to the raw-byte subtree of the
/// same bytes: it is clean (no empty component, no leading or trailing
/// "/") and holds no U+FFFD, so every display path equal to it or under it
/// has a raw path equal to it or under it.
pub(crate) fn narrowable_display_path(path: &str) -> bool {
    !path.contains('\u{FFFD}') && crate::snapshot::listing::is_clean(path.as_bytes())
}

/// Whether display path `path` is `dir` or under `dir + "/"`.
pub(crate) fn display_path_under(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// [`for_each_listed_item_on_repo`] with a non-empty `dir`, on an open
/// repository whose chunk index is loaded.
///
/// Every pointer of the listing is resolved first, so a pointer the chunk
/// index lacks fails with [`VykarError::ChunkNotInIndex`] even where the
/// subtree read would not reach it.
///
/// [`VykarError::ChunkNotInIndex`]: vykar_types::error::VykarError::ChunkNotInIndex
pub(crate) fn list_under_on_repo(
    repo: &Repo,
    meta: &SnapshotMeta,
    dir: &str,
    cancel: &CancelToken,
    mut visit: impl FnMut(Item) -> Result<()>,
) -> Result<ListUnderRead> {
    resolve_from_index(repo.chunk_index(), &meta.item_ptrs)?;
    let mut keep = |item: Item| {
        if display_path_under(&item.path, dir) {
            visit(item)
        } else {
            Ok(())
        }
    };
    let view = ListingView::new(meta);
    let read = if narrowable_display_path(dir) && view.index().is_ok() {
        ListUnderRead::Index(view.subtree(repo, dir.as_bytes(), cancel, &mut keep)?)
    } else {
        let stats = for_each_item_by_chunk(
            repo,
            &meta.item_ptrs,
            TreeChunkSource::CacheFirst,
            LISTING_BATCH_CHUNKS,
            LISTING_BATCH_STORED_BYTES,
            cancel,
            keep,
        )?;
        ListUnderRead::Whole(stats)
    };
    read.log();
    Ok(read)
}

/// A snapshot listing, plus any snapshot this binary could not read.
///
/// `hidden` is the honesty flag: when it is non-empty, `snapshots` is an
/// incomplete view of the repository and the caller must say so instead of
/// presenting a silently truncated list.
#[derive(Debug, Default)]
pub struct SnapshotListing {
    pub snapshots: Vec<(SnapshotEntry, Option<crate::snapshot::SnapshotStats>)>,
    pub hidden: Vec<crate::repo::snapshot_cache::SkippedSnapshot>,
}

/// List all snapshots with their stats (loaded from snapshot metadata).
/// Returns `None` for stats when the snapshot blob cannot be read or decrypted.
pub fn list_snapshots_with_stats(
    config: &VykarConfig,
    passphrase: Option<&str>,
) -> Result<SnapshotListing> {
    let repo = open_repo(config, passphrase, OpenOptions::new(), &CancelToken::new())?;
    Ok(list_snapshots_with_stats_on_repo(&repo))
}

/// [`list_snapshots_with_stats`] on an open repository.
pub fn list_snapshots_with_stats_on_repo(repo: &Repo) -> SnapshotListing {
    let entries = repo.manifest().snapshots.clone();
    let mut snapshots = Vec::with_capacity(entries.len());
    for entry in entries {
        let stats = load_snapshot_meta_of(repo, &entry)
            .ok()
            .map(|meta| meta.stats);
        snapshots.push((entry, stats));
    }
    SnapshotListing {
        snapshots,
        hidden: repo.skipped_snapshots().to_vec(),
    }
}
