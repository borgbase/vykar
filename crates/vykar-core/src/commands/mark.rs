//! The mark engine: which index entries do the live snapshots reference?
//!
//! What is read once:
//! - every object under `snapshots/`, listed on storage and decoded strictly
//!   ([`load_snapshots_strict`]);
//! - every distinct tree chunk of those snapshots, resolved through the
//!   index before any read, read in batches sorted by pack and offset, and
//!   decoded once on a pool of decode threads ([`walk_tree_chunks`]),
//!   whatever the number of snapshots naming it.
//!
//! The mark ([`mark_live`]) sets one bit per referenced index position
//! ([`IndexPositions`]) and can count references with snapshot multiplicity,
//! for the sweep record's referenced bytes. It fails closed: a key under
//! `snapshots/` that is not a snapshot ID, a listed object that is gone
//! and still listed by a second listing, a
//! snapshot object that cannot be read, decrypted or decoded, a foreign
//! envelope, a newer format, a tree pointer missing from the index, a tree
//! chunk that cannot be read or does not decode on its own, and (with
//! [`MissingRefs::Abort`]) a data reference missing from the index all fail
//! it.
//!
//! The tree-chunk source is the caller's: the report (`compact
//! --report-unreferenced`) reads the local tree-chunk cache first
//! ([`TreeChunkSource::CacheFirst`]); check and the sweep of the repair
//! read storage only ([`TreeChunkSource::Storage`]), since they verify what
//! the repository holds. The cache never supplies locations.
//!
//! Items are decoded through `Item`'s serde decoder; there is no
//! chunk-ID-only walker.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use crate::commands::list::{decode_snapshot_meta, for_each_decoded_item};
use crate::index::table::IndexPositions;
use crate::repo::bounded::try_for_each_bounded;
use crate::repo::control::CancelToken;
use crate::repo::{Repo, TreeChunkSource};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::ItemType;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::snapshot_id::SnapshotId;

pub(crate) use super::listing::walk::*;

/// Whether `e` belongs to the errors that pass through every context frame:
/// a cancellation, and the newer-vykar class whose message carries the
/// "upgrade vykar" remedy.
pub(crate) fn passes_through(e: &VykarError) -> bool {
    matches!(
        e,
        VykarError::Interrupted
            | VykarError::UnsupportedSnapshotVersion { .. }
            | VykarError::IncompatibleSnapshotEnvelope { .. }
    )
}

// ---------------------------------------------------------------------------
// Strict listing
// ---------------------------------------------------------------------------

/// A snapshot as the strict listing loaded it.
pub(crate) struct LiveSnapshot {
    pub(crate) id: SnapshotId,
    pub(crate) meta: SnapshotMeta,
}

impl LiveSnapshot {
    /// The name for messages: the snapshot's name and its ID's 8-hex prefix.
    pub(crate) fn label(&self) -> String {
        let hex = self.id.to_hex();
        format!("{} ({})", self.meta.name, hex.get(..8).unwrap_or(&hex))
    }
}

/// Every object under `snapshots/` on storage, fetched, authenticated and
/// decoded, sorted by (time, id). Fails closed: a key that is not a snapshot
/// ID, a listed object that is gone and still listed, any read, decrypt or
/// decode failure, a foreign envelope and a format version newer than this
/// build all fail the call. A listed object whose GET finds nothing is
/// skipped only when a second listing of `snapshots/`, taken after every
/// GET, no longer shows it: a concurrent `delete` or `prune` removed it
/// (they run beside compact), and a deleted snapshot needs no marking. Reads
/// storage only; the local snapshot list is neither read nor written.
/// Objects are fetched at the backend's request width.
pub(crate) fn load_snapshots_strict(
    repo: &Repo,
    cancel: &CancelToken,
) -> Result<Vec<LiveSnapshot>> {
    cancel.check()?;
    let started = Instant::now();
    let keys = repo.storage().list("snapshots/")?;
    let mut listed: Vec<(String, SnapshotId)> = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(hex) = key.strip_prefix("snapshots/") else {
            return Err(VykarError::Other(format!(
                "unexpected object {key} under snapshots/"
            )));
        };
        // Some backends list the directory itself.
        if hex.is_empty() {
            continue;
        }
        let id = SnapshotId::from_hex(hex)
            .map_err(|_| VykarError::Other(format!("unexpected object {key} under snapshots/")))?;
        listed.push((key, id));
    }

    let loaded: Mutex<Vec<LiveSnapshot>> = Mutex::new(Vec::with_capacity(listed.len()));
    let gone: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let width = repo.storage().profile().request_width;
    try_for_each_bounded(width, &listed, |(key, id)| {
        cancel.check()?;
        let frame = |e: VykarError| {
            if passes_through(&e) {
                e
            } else {
                VykarError::Other(format!("snapshot object {key}: {e}"))
            }
        };
        // A listed key that is gone is a concurrent delete or prune (they
        // run beside compact), an out-of-band delete or a false "not found"
        // (a proxy's 404, a pooled filesystem branch dropping out), and in
        // the last cases the snapshot may be live. It is skipped only after
        // a second listing, taken after every GET, no longer shows it; a key
        // still listed with a not-found fails closed.
        let Some(blob) = repo.storage().get(key).map_err(frame)? else {
            gone.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(key.clone());
            return Ok(());
        };
        let meta = decode_snapshot_meta(id, &blob, repo.crypto().as_ref()).map_err(frame)?;
        loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(LiveSnapshot { id: *id, meta });
        Ok::<(), VykarError>(())
    })?;
    let gone = gone.into_inner().unwrap_or_else(PoisonError::into_inner);
    if !gone.is_empty() {
        cancel.check()?;
        let again: std::collections::HashSet<String> =
            repo.storage().list("snapshots/")?.into_iter().collect();
        for key in &gone {
            if again.contains(key) {
                return Err(VykarError::Other(format!("{key} was listed but is gone")));
            }
            tracing::debug!(
                key,
                "mark: a listed snapshot was deleted before its read; skipped"
            );
        }
    }
    let mut snaps = loaded.into_inner().unwrap_or_else(PoisonError::into_inner);
    snaps.sort_by(|a, b| {
        a.meta
            .time
            .cmp(&b.meta.time)
            .then_with(|| a.id.as_bytes().cmp(b.id.as_bytes()))
    });
    tracing::debug!(
        "mark: listed {} snapshot objects in {:?}",
        snaps.len(),
        started.elapsed()
    );
    Ok(snaps)
}

// ---------------------------------------------------------------------------
// Mark
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingRefs {
    /// A data-chunk reference with no index entry fails the mark.
    Abort,
    /// Such a reference is skipped (the repair sweep's rule).
    Ignore,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct MarkOptions {
    /// Also count references with snapshot multiplicity (reference
    /// multiplicity, for the sweep record's referenced bytes).
    pub(crate) count: bool,
    pub(crate) missing_refs: MissingRefs,
    /// Decode threads ([`default_decode_threads`] for the callers here).
    pub(crate) decode_threads: usize,
}

/// The result of a mark over one index state.
pub(crate) struct Mark {
    bits: Vec<u64>,
    counts: Option<Vec<u32>>,
    pub(crate) items: u64,
    pub(crate) references: u64,
    pub(crate) walk: WalkStats,
}

impl Mark {
    pub(crate) fn is_marked(&self, position: u32) -> bool {
        self.bits
            .get(position as usize / 64)
            .is_some_and(|w| w & (1 << (position % 64)) != 0)
    }

    /// Counted references with snapshot multiplicity (`count: true` only).
    pub(crate) fn count(&self, position: u32) -> Option<u32> {
        self.counts
            .as_ref()
            .map(|c| c.get(position as usize).copied().unwrap_or(0))
    }
}

/// What decoding one tree chunk found.
struct ChunkTally {
    items: u64,
    references: u64,
    missing: Option<ChunkId>,
    error: Option<VykarError>,
}

fn set_bit(bits: &[AtomicU64], position: u32) {
    if let Some(w) = bits.get(position as usize / 64) {
        w.fetch_or(1 << (position % 64), Ordering::Relaxed);
    }
}

fn add_count(counts: Option<&[AtomicU32]>, position: u32, n: u32) {
    if let Some(c) = counts.and_then(|c| c.get(position as usize)) {
        c.fetch_add(n, Ordering::Relaxed);
    }
}

/// Mark every index entry the snapshots reference, failing closed on any
/// unreadable or unresolvable tree chunk and on a tree chunk that does not
/// decode alone. `names[s]` names snapshot `s` of `set` in messages.
///
/// Every chunk reference of every item is marked, whatever the item type.
/// Counting (reference multiplicity, for the sweep record's referenced
/// bytes): each tree chunk counts its occurrences in `item_ptrs`, and each
/// `RegularFile` chunk reference counts as often as its tree chunk occurs.
pub(crate) fn mark_live(
    repo: &Repo,
    set: &TreeChunkSet,
    names: &[String],
    positions: &IndexPositions<'_>,
    source: TreeChunkSource,
    opts: MarkOptions,
    cancel: &CancelToken,
) -> Result<Mark> {
    let started = Instant::now();
    let name = |k: usize| {
        names
            .get(set.first_snapshot(k))
            .map_or("?", String::as_str)
            .to_string()
    };
    let bits: Vec<AtomicU64> = (0..positions.len().div_ceil(64))
        .map(|_| AtomicU64::new(0))
        .collect();
    let counts: Option<Vec<AtomicU32>> = opts
        .count
        .then(|| (0..positions.len()).map(|_| AtomicU32::new(0)).collect());

    // The tree chunks themselves.
    for k in 0..set.len() {
        let id = set.id(k);
        let Some(p) = positions.find(id) else {
            return Err(VykarError::LiveChunkNotInIndex {
                snapshot: name(k),
                chunk: *id,
                tree: true,
            });
        };
        set_bit(&bits, p);
        add_count(counts.as_deref(), p, set.occurrences(k));
    }

    let decode = |k: usize, plain: &[u8]| {
        let m = set.occurrences(k);
        let mut tally = ChunkTally {
            items: 0,
            references: 0,
            missing: None,
            error: None,
        };
        let mut missing = None;
        let result = for_each_decoded_item(plain, |item| {
            if cancel.is_cancelled() {
                return Err(VykarError::Interrupted);
            }
            tally.items += 1;
            let counted = item.entry_type == ItemType::RegularFile;
            for r in &item.chunks {
                tally.references += 1;
                match positions.find(&r.id) {
                    Some(p) => {
                        set_bit(&bits, p);
                        if counted {
                            add_count(counts.as_deref(), p, m);
                        }
                    }
                    None => {
                        if opts.missing_refs == MissingRefs::Abort {
                            missing = Some(r.id);
                            return Err(VykarError::ChunkNotInIndex(r.id));
                        }
                    }
                }
            }
            Ok(())
        });
        tally.missing = missing;
        if let Err(e) = result
            && tally.missing.is_none()
        {
            tally.error = Some(e);
        }
        tally
    };

    let mut items = 0u64;
    let mut references = 0u64;
    let mut decoded = 0usize;
    let mut collect_failed = false;
    let walked = walk_tree_chunks(
        repo,
        set,
        source,
        OnChunkError::Abort,
        opts.decode_threads,
        cancel,
        decode,
        |k, outcome| {
            let ChunkOutcome::Decoded(tally) = outcome else {
                // Abort mode hands `collect` decoded chunks only.
                collect_failed = true;
                return Err(VykarError::Other(format!(
                    "internal error: tree chunk {} not decoded",
                    set.id(k)
                )));
            };
            decoded += 1;
            items += tally.items;
            references += tally.references;
            if let Some(id) = tally.missing {
                collect_failed = true;
                return Err(VykarError::LiveChunkNotInIndex {
                    snapshot: name(k),
                    chunk: id,
                    tree: false,
                });
            }
            if let Some(e) = tally.error {
                if matches!(e, VykarError::Interrupted) {
                    return Err(e);
                }
                collect_failed = true;
                return Err(VykarError::Other(format!(
                    "tree chunk {} of snapshot '{}' does not decode: {e}",
                    set.id(k),
                    name(k)
                )));
            }
            Ok(())
        },
    );
    let walk = match walked {
        Ok(walk) => walk,
        Err(e) if collect_failed || passes_through(&e) => return Err(e),
        Err(e) => return Err(VykarError::Other(format!("reading tree chunks: {e}"))),
    };
    // The mark is only as complete as the walk: every tree chunk decoded.
    if decoded != set.len() {
        return Err(VykarError::Other(format!(
            "internal error: {decoded} of {} tree chunks decoded",
            set.len()
        )));
    }

    let mark = Mark {
        bits: bits.into_iter().map(AtomicU64::into_inner).collect(),
        counts: counts.map(|c| c.into_iter().map(AtomicU32::into_inner).collect()),
        items,
        references,
        walk,
    };
    tracing::debug!(
        "mark: {} snapshots, {} distinct tree chunks ({} B stored, {} B plaintext) in {} batches; {} items, {} refs; read {:?}, decode {:?} on {} threads, total {:?}",
        names.len(),
        set.len(),
        walk.stored_bytes,
        walk.plaintext_bytes,
        walk.batches,
        mark.items,
        mark.references,
        walk.read_time,
        walk.decode_time,
        walk.decode_threads,
        started.elapsed()
    );
    Ok(mark)
}
