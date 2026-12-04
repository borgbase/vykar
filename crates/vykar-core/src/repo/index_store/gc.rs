//! Index garbage collection by age (old heads and unreferenced `index.d/`
//! objects), and which index-read errors mean a damaged object.

use tracing::debug;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::head::{classify_head, head_key};
use super::{HEAD_PREFIX, HEADS_KEPT, INDEX_OBJECT_DIR, IndexGcGrace, invalid, object_key};
use crate::index::head::{IndexHead, ObjectName};

/// Object name of an `index.d/` key, when it is one.
fn object_name_of_key(key: &str) -> Option<ObjectName> {
    if !vykar_protocol::is_index_object_key(key) {
        return None;
    }
    let hex = key.strip_prefix(INDEX_OBJECT_DIR)?;
    let bytes: [u8; 32] = hex::decode(hex).ok()?.try_into().ok()?;
    Some(ObjectName(bytes))
}

/// The mtime of every `index.d/` object one LIST_META returns, by name
/// (keys that are not object names are skipped). `None` = listed without
/// one.
pub(crate) fn list_index_object_mtimes(
    storage: &dyn StorageBackend,
) -> Result<std::collections::HashMap<ObjectName, Option<std::time::SystemTime>>> {
    Ok(storage
        .list_meta(INDEX_OBJECT_DIR)?
        .into_iter()
        .filter_map(|o| Some((object_name_of_key(&o.key)?, o.mtime)))
        .collect())
}

/// What [`collect_index_garbage`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IndexGcStats {
    pub heads_deleted: usize,
    pub objects_deleted: usize,
    /// Why (part of) the run was skipped.
    pub skipped: Option<&'static str>,
}

/// Log a failed best-effort delete: at debug for a write refusal (an
/// append-only backend that does not advertise it, a read-only mount), at
/// warn otherwise.
fn log_failed_delete(what: &str, key: &str, e: &VykarError) {
    if e.is_write_refusal() {
        debug!("{what} {key} not deleted (refused): {e}");
    } else {
        tracing::warn!("failed to delete {what} {key}: {e}");
    }
}

/// Delete old heads and old unreferenced `index.d/` objects by age, on the
/// storage's clock (the index garbage collection):
/// - heads: keep `latest`, every generation >= `latest.generation - HEADS_KEPT`,
///   and every head younger than `grace.heads`; delete the others;
/// - objects: keep every object a kept head names
///   ([`IndexHead::named_objects`]) and every object younger than
///   `grace.objects`; delete the others.
///
/// "Now" is the listed mtime of `latest`, the head the caller created (the
/// storage's clock, not the client's: the mtime of an object this client
/// has just written). Not the newest listed mtime: one entry with a future
/// mtime (a stepped server clock) would move "now" forward and make every
/// young unnamed object look old. When the heads listing lacks `latest` (a
/// stale listing) nothing is deleted (`skipped = "own head not listed"`);
/// when it lists `latest` without an mtime (a store without mtimes),
/// neither (`skipped = "no mtimes"`). Another entry without an mtime counts
/// as age 0. A kept head other than `latest` that cannot be read stops the
/// object part (`skipped = "unreadable retained head"`); heads already
/// deleted stay deleted. A head whose delete failed is still treated as not
/// kept, so its objects may go: it is never read, because readers take the
/// latest. Deletes are best-effort and logged (at debug when refused, as on
/// an append-only server). Storage errors on the two listings are returned.
///
/// On a server that advertises append-only mode
/// ([`vykar_storage::ServerOps::append_only`]) nothing is listed or deleted
/// (`skipped = "append-only server"`): old heads and objects accumulate until
/// a compact in a maintenance window.
///
/// Precondition: the caller **created** `latest`, so a writer that read an
/// older head creates a generation at or below `latest` and finds it taken;
/// it never publishes a head naming what this run deletes. `index.d/` is
/// listed before `index.h/`: a writer that read `latest` or later PUTs its
/// new objects after that read, so an object the heads listing does not
/// cover was PUT after the object listing (not listed, not deleted) or is
/// younger than `grace.objects` at "now" (the heads listing includes
/// `latest`, so "now" is its mtime) — unless the writer's head lands more
/// than `grace.objects` after its first object PUT started, which the
/// writer itself refuses ([`INDEX_OBJECT_GRACE`](super::INDEX_OBJECT_GRACE)).
pub(crate) fn collect_index_garbage(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    latest: &IndexHead,
    grace: IndexGcGrace,
) -> Result<IndexGcStats> {
    let mut stats = IndexGcStats::default();
    // An append-only server refuses every delete below: skip the listings too.
    if storage.server_ops().is_some_and(|s| s.append_only()) {
        stats.skipped = Some("append-only server");
        return Ok(stats);
    }
    // Objects before heads: see the doc.
    let objects: Vec<(ObjectName, Option<std::time::SystemTime>)> = storage
        .list_meta(INDEX_OBJECT_DIR)?
        .into_iter()
        .filter_map(|o| Some((object_name_of_key(&o.key)?, o.mtime)))
        .collect();
    let heads: Vec<(u64, Option<std::time::SystemTime>)> = storage
        .list_meta(HEAD_PREFIX)?
        .into_iter()
        .filter_map(|o| Some((vykar_protocol::head_generation(&o.key)?, o.mtime)))
        .collect();
    // "Now" on the store's clock: the mtime of the head the caller created,
    // listed after the objects. Not the newest listed mtime: one entry with
    // a future mtime would make every young unnamed object look old.
    let Some(own) = heads.iter().find(|h| h.0 == latest.generation) else {
        stats.skipped = Some("own head not listed");
        return Ok(stats);
    };
    let Some(now) = own.1 else {
        stats.skipped = Some("no mtimes");
        return Ok(stats);
    };
    // Age 0 when the mtime is missing or newer than "now".
    let old = |mtime: Option<std::time::SystemTime>, grace: std::time::Duration| {
        mtime.is_some_and(|m| now.duration_since(m).unwrap_or_default() >= grace)
    };

    let (doomed, kept) = partition_heads(&heads, latest.generation, now, grace.heads);

    // Read the kept heads before deleting anything.
    let mut keep: std::collections::HashSet<ObjectName> = latest.named_objects().collect();
    let mut readable = true;
    for &(generation, _) in &kept {
        if generation == latest.generation {
            continue;
        }
        let head = storage
            .get(&head_key(generation))
            .and_then(|d| d.ok_or_else(|| invalid("index head vanished")))
            .and_then(|d| classify_head(generation, &d, crypto).into_head());
        match head {
            Ok(h) => keep.extend(h.named_objects()),
            Err(e) => {
                debug!(
                    generation,
                    "retained index head unreadable ({e}); keeping every index object"
                );
                readable = false;
                break;
            }
        }
    }

    for &(generation, _) in &doomed {
        let key = head_key(generation);
        match storage.delete(&key) {
            Ok(()) => stats.heads_deleted += 1,
            Err(e) => log_failed_delete("index head", &key, &e),
        }
    }
    if !readable {
        stats.skipped = Some("unreadable retained head");
        return Ok(stats);
    }

    let garbage: Vec<String> = objects
        .iter()
        .filter(|(name, mtime)| !keep.contains(name) && old(*mtime, grace.objects))
        .map(|(name, _)| object_key(name))
        .collect();
    if garbage.is_empty() {
        return Ok(stats);
    }
    if let Some(batch) = storage.batch_delete() {
        match batch.delete_keys(&garbage, vykar_storage::BatchDeleteScope::KeysOnly) {
            Ok(()) => {
                stats.objects_deleted = garbage.len();
                return Ok(stats);
            }
            Err(e) => tracing::warn!(
                "batch delete of {} index object(s) failed ({e}); deleting one by one",
                garbage.len()
            ),
        }
    }
    for key in &garbage {
        match storage.delete(key) {
            Ok(()) => stats.objects_deleted += 1,
            Err(e) => log_failed_delete("index object", key, &e),
        }
    }
    Ok(stats)
}

/// `heads` split into those a collection deletes (not `latest`, more than
/// [`HEADS_KEPT`] below it, and at least `grace` old at `now`; a missing
/// or future mtime is age 0) and those it keeps.
#[allow(clippy::type_complexity)]
fn partition_heads(
    heads: &[(u64, Option<std::time::SystemTime>)],
    latest: u64,
    now: std::time::SystemTime,
    grace: std::time::Duration,
) -> (
    Vec<(u64, Option<std::time::SystemTime>)>,
    Vec<(u64, Option<std::time::SystemTime>)>,
) {
    let floor = latest.saturating_sub(HEADS_KEPT);
    heads.iter().copied().partition(|&(generation, mtime)| {
        generation != latest
            && generation < floor
            && mtime.is_some_and(|m| now.duration_since(m).unwrap_or_default() >= grace)
    })
}

/// The head part of [`collect_index_garbage`] alone: one listing of
/// `index.h/`, then the deletes of the heads it would delete; no object is
/// listed, read or deleted. For the head a backup that added no chunk
/// creates (the reuse-only head): such heads add no segment and trigger no
/// fold, so without this `index.h/` would grow by one key per unchanged
/// backup until the next fold or compact. Same precondition, "now" and
/// skips as [`collect_index_garbage`]; the objects old heads named are
/// collected by the next full collection, after their 12 h grace.
pub(crate) fn collect_old_heads(
    storage: &dyn StorageBackend,
    latest: &IndexHead,
    grace: std::time::Duration,
) -> Result<IndexGcStats> {
    let mut stats = IndexGcStats::default();
    if storage.server_ops().is_some_and(|s| s.append_only()) {
        stats.skipped = Some("append-only server");
        return Ok(stats);
    }
    let heads: Vec<(u64, Option<std::time::SystemTime>)> = storage
        .list_meta(HEAD_PREFIX)?
        .into_iter()
        .filter_map(|o| Some((vykar_protocol::head_generation(&o.key)?, o.mtime)))
        .collect();
    let Some(own) = heads.iter().find(|h| h.0 == latest.generation) else {
        stats.skipped = Some("own head not listed");
        return Ok(stats);
    };
    let Some(now) = own.1 else {
        stats.skipped = Some("no mtimes");
        return Ok(stats);
    };
    let (doomed, _) = partition_heads(&heads, latest.generation, now, grace);
    for &(generation, _) in &doomed {
        let key = head_key(generation);
        match storage.delete(&key) {
            Ok(()) => stats.heads_deleted += 1,
            Err(e) => log_failed_delete("index head", &key, &e),
        }
    }
    Ok(stats)
}

/// Whether `e`, raised while verifying, decrypting, decoding or applying a
/// fetched `index.d/` object, means the object is damaged, or (for
/// [`VykarError::IndexObjectMissing`]) lost. Storage and local I/O errors,
/// `UnsupportedVersion` and [`VykarError::IndexHeadUnstable`] are not:
/// repair propagates them instead of dropping index state.
pub(crate) fn is_object_damage(e: &VykarError) -> bool {
    matches!(
        e,
        VykarError::InvalidFormat(_)
            | VykarError::IndexObjectMissing { .. }
            | VykarError::DecryptionFailed
            | VykarError::Decompression(_)
            | VykarError::Deserialization(_)
            | VykarError::UnknownObjectType(_)
            | VykarError::UnknownCompressionTag(_)
    )
}
