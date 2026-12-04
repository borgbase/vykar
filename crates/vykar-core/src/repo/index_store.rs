//! Storage side of the index (format v6).
//!
//! ```text
//! index.h/<gen>        # write-once: the IndexHead of generation <gen>; the highest wins
//! index.d/<64 hex>     # write-once: base, segment or sweep record, name = BLAKE3 of the stored bytes
//! ```
//!
//! Each index write puts a new head one generation above the one it read.
//! Old heads and the objects no kept head names are deleted by age
//! ([`collect_index_garbage`]), never by name alone, so a concurrent
//! writer's fresh object survives.
//!
//! Every read of an `index.d/` object checks `BLAKE3(bytes) == name` and the
//! size the head records before anything else. The AEAD contexts are static,
//! because the name is the hash of the ciphertext and cannot be in its own
//! AAD; the binding to the head is that check.
//!
//! [`sync_index`] brings an in-memory index (`index::table`) to a head:
//! the base's local table file (downloaded once per base), then the head's
//! segments applied in memory, from the local segment cache or fetched.

mod gc;
mod head;
mod objects;
mod sync;

pub(crate) use gc::*;
pub(crate) use head::*;
pub(crate) use objects::*;
pub(crate) use sync::*;

use vykar_types::error::VykarError;

use crate::index::head::ObjectName;

/// Directory of the write-once base and segment objects.
pub(crate) const INDEX_OBJECT_DIR: &str = "index.d/";

pub(crate) const BASE_CONTEXT: &[u8] = b"index.d/base";
pub(crate) const SEGMENT_CONTEXT: &[u8] = b"index.d/segment";

/// Directory of the heads, one per generation.
pub(crate) const HEAD_PREFIX: &str = "index.h/";
pub(crate) const HEAD_CONTEXT: &[u8] = b"index.h";
pub(crate) const SWEEP_RECORD_CONTEXT: &[u8] = b"index.d/sweep";

/// How long an old head (below the kept generations) is kept, by the
/// storage's clock (T_idx, `repo/ages.rs`).
pub(crate) const INDEX_GC_GRACE: std::time::Duration = super::ages::T_IDX;

/// How long an unreferenced `index.d/` object is kept, by the storage's
/// clock: T_pack (12 h), not T_idx. A collector deletes an object O that no
/// listed retained head names only once now − mtime(O) reaches this grace,
/// "now" being the mtime of the head the collector created. A writer whose
/// head names O creates it above that head's generation, so after the
/// collector's listing: at least this grace after mtime(O), and mtime(O) is
/// at or after the writer's stamp taken before O's PUT started. A writer
/// refuses to create a head when its first object PUT started more than
/// [`super::ages::INDEX_WRITE_LIMIT`] (this grace − M) minus the landing
/// allowance before (about 11 h 20 min), and fails before its snapshot
/// after a create that returned more than `INDEX_WRITE_LIMIT` after it, so
/// no head it publishes names an object a collector judged old (M absorbs
/// the rate difference of the two clocks).
/// Objects a write did not PUT (kept segments, the predecessor's base) are
/// named by the predecessor head, which the collector retains. This is what
/// keeps a slow writer's objects; its cost is garbage that stays longer:
/// every fold in the last 12 h leaves its predecessor's base and folded
/// segments, and each lost fold attempt its own base.
pub(crate) const INDEX_OBJECT_GRACE: std::time::Duration = super::ages::T_PACK;

/// The two graces of [`collect_index_garbage`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexGcGrace {
    /// Old heads below the kept generations ([`INDEX_GC_GRACE`]).
    pub heads: std::time::Duration,
    /// Unreferenced `index.d/` objects ([`INDEX_OBJECT_GRACE`]).
    pub objects: std::time::Duration,
}

impl IndexGcGrace {
    pub(crate) const DEFAULT: Self = Self {
        heads: INDEX_GC_GRACE,
        objects: INDEX_OBJECT_GRACE,
    };

    /// Both graces `grace` (tests).
    #[cfg(test)]
    pub(crate) const fn both(grace: std::time::Duration) -> Self {
        Self {
            heads: grace,
            objects: grace,
        }
    }
}

/// Heads kept below the latest regardless of age (latest − 16). Protocol
/// between v6 clients (pinned in `tests::protocol_v6`).
pub(crate) const HEADS_KEPT: u64 = 16;

/// How often a reader retries on a re-read head after a named object
/// vanished and the re-read head no longer names it (a fold moved it),
/// before giving up.
const MAX_HEAD_RETRIES: usize = 3;

/// Storage key of an `index.d/` object.
pub(crate) fn object_key(name: &ObjectName) -> String {
    format!("{INDEX_OBJECT_DIR}{}", name.to_hex())
}

fn invalid(msg: impl Into<String>) -> VykarError {
    VykarError::InvalidFormat(msg.into())
}

#[cfg(test)]
pub(crate) mod tests;
