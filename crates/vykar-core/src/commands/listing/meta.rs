//! Loading and decoding a snapshot's metadata object, and where a read of
//! one snapshot started ([`ReadOrigin`]).

use crate::repo::Repo;
use crate::repo::format::{ObjectType, unpack_object_expect_with_context};
use crate::repo::manifest::SnapshotEntry;
use crate::snapshot::SnapshotMeta;
use vykar_crypto::CryptoEngine;
use vykar_types::error::{Result, VykarError};
use vykar_types::snapshot_id::SnapshotId;

/// Where a read of one snapshot started: the generation of the head it
/// was opened at and the snapshot.
///
/// A snapshot deleted and compacted between the open and the index load
/// finds its chunks gone from the index the load installed (it re-read a
/// newer head because a fold removed an object of the open one), and fails
/// with [`VykarError::ChunkNotInIndex`]. [`Self::explain`] tells that
/// apart from damage.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReadOrigin {
    opened_at: u64,
    snapshot: SnapshotId,
}

impl ReadOrigin {
    /// Before the index load: the handle's head generation and the
    /// snapshot `snapshot_name` names.
    pub(crate) fn of(repo: &Repo, snapshot_name: &str) -> Result<Self> {
        let entry = repo
            .manifest()
            .find_snapshot(snapshot_name)
            .ok_or_else(|| VykarError::SnapshotNotFound(snapshot_name.into()))?;
        Ok(Self {
            opened_at: repo.index_generation(),
            snapshot: entry.id,
        })
    }

    /// `e`, or [`VykarError::ChunkRemovedDuringRead`] in its place (wrapped
    /// as `e` was) when `e` is a chunk missing from the index, the index
    /// was loaded at a head newer than the open one, and the snapshot is no
    /// longer stored (one existence probe). Otherwise it is damage and `e`
    /// stays.
    pub(crate) fn explain(&self, repo: &Repo, e: VykarError) -> VykarError {
        let chunk_id = match &e {
            VykarError::ChunkNotInIndex(id) => *id,
            VykarError::RestoreSourceUnreadable(inner) => match **inner {
                VykarError::ChunkNotInIndex(id) => id,
                _ => return e,
            },
            _ => return e,
        };
        if repo.index_generation() <= self.opened_at
            || !matches!(
                repo.storage().exists(&self.snapshot.storage_key()),
                Ok(false)
            )
        {
            return e;
        }
        let removed = VykarError::ChunkRemovedDuringRead { chunk_id };
        match e {
            VykarError::RestoreSourceUnreadable(_) => {
                VykarError::RestoreSourceUnreadable(Box::new(removed))
            }
            _ => removed,
        }
    }
}

/// Load the SnapshotMeta for a snapshot by name.
pub fn load_snapshot_meta(repo: &Repo, snapshot_name: &str) -> Result<SnapshotMeta> {
    let entry = repo
        .manifest()
        .find_snapshot(snapshot_name)
        .ok_or_else(|| VykarError::SnapshotNotFound(snapshot_name.into()))?;
    load_snapshot_meta_of(repo, entry)
}

/// [`load_snapshot_meta`] of the object `entry` names, not of the first
/// entry with its name: for a caller holding a manifest entry (two objects
/// can carry one name). [`VykarError::SnapshotNotFound`] when the object is
/// gone.
pub(crate) fn load_snapshot_meta_of(repo: &Repo, entry: &SnapshotEntry) -> Result<SnapshotMeta> {
    let meta_data = repo
        .storage()
        .get(&entry.id.storage_key())?
        .ok_or_else(|| VykarError::SnapshotNotFound(entry.name.clone()))?;
    decode_snapshot_meta(&entry.id, &meta_data, repo.crypto().as_ref())
}

/// Authenticate and decode the stored object of snapshot `id`, refusing a
/// foreign envelope ([`VykarError::IncompatibleSnapshotEnvelope`]) and a
/// format newer than this build ([`VykarError::UnsupportedSnapshotVersion`]).
pub(crate) fn decode_snapshot_meta(
    id: &SnapshotId,
    blob: &[u8],
    crypto: &dyn CryptoEngine,
) -> Result<SnapshotMeta> {
    let meta_bytes =
        unpack_object_expect_with_context(blob, ObjectType::SnapshotMeta, id.as_bytes(), crypto)?;
    // A length mismatch here is a foreign envelope, not corruption: decryption
    // already authenticated the blob. Report it as such so the user gets the
    // remedy instead of a raw serde error.
    let meta: SnapshotMeta = rmp_serde::from_slice(&meta_bytes).map_err(|e| {
        match crate::repo::snapshot_cache::classify_decode_error(&e, &meta_bytes) {
            reason @ crate::repo::snapshot_cache::SkipReason::IncompatibleEnvelope { .. } => {
                VykarError::IncompatibleSnapshotEnvelope {
                    detail: reason.to_string(),
                }
            }
            _ => VykarError::Deserialization(e),
        }
    })?;
    // Fail closed on snapshots written by a newer format than we support so
    // every item-reading op (restore, ls, diff, find, mount) refuses rather
    // than misinterpreting a future layout. Snapshot *listing* reads the
    // manifest, not this function, so it is unaffected.
    meta.supported()?;
    Ok(meta)
}
