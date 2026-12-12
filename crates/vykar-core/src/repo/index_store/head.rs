//! Index heads (`index.h/<gen>`): keys, listing, fetching the latest, packing,
//! the write-once create and classifying the stored bytes.

use tracing::debug;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::{HEAD_CONTEXT, HEAD_PREFIX, MAX_HEAD_RETRIES, invalid};
use crate::index::head::{self, IndexHead};
use crate::repo::format::{
    ObjectType, pack_object_with_context, unpack_object_expect_with_context,
};

/// Storage key of the head of generation `generation`.
pub(crate) fn head_key(generation: u64) -> String {
    vykar_protocol::head_key(generation)
}

/// Generations under `index.h/`, ascending. Keys that are not canonical
/// generations (foreign files) are skipped.
pub(crate) fn list_head_generations(storage: &dyn StorageBackend) -> Result<Vec<u64>> {
    let mut gens: Vec<u64> = storage
        .list(HEAD_PREFIX)?
        .iter()
        .filter_map(|k| vykar_protocol::head_generation(k))
        .collect();
    gens.sort_unstable();
    gens.dedup();
    Ok(gens)
}

/// LIST `index.h/`, then GET the highest generation. A 404 on that GET
/// (the head was deleted between the two) re-lists and retries, at most
/// [`MAX_HEAD_RETRIES`] times, then [`VykarError::IndexHeadUnstable`].
/// `Ok(None)` when no head is listed.
pub(crate) fn fetch_latest_head_bytes(
    storage: &dyn StorageBackend,
) -> Result<Option<(u64, Vec<u8>)>> {
    let mut retries = 0;
    loop {
        let Some(&generation) = list_head_generations(storage)?.last() else {
            return Ok(None);
        };
        if let Some(bytes) = storage.get(&head_key(generation))? {
            return Ok(Some((generation, bytes)));
        }
        if retries == MAX_HEAD_RETRIES {
            return Err(VykarError::IndexHeadUnstable);
        }
        retries += 1;
        debug!(
            generation,
            attempt = retries,
            "listed index head vanished; re-listing"
        );
    }
}

/// Serialize and encrypt a head for its `index.h/<gen>` key.
pub(crate) fn pack_head(head: &IndexHead, crypto: &dyn CryptoEngine) -> Result<Vec<u8>> {
    pack_object_with_context(ObjectType::IndexHead, HEAD_CONTEXT, &head.encode()?, crypto)
}

/// PUT the head at `head_key(head.generation)` with a plain put: init's
/// first head (nothing can contend before the repository exists) and tests.
/// Every index write creates its head with [`create_head`].
pub(crate) fn put_head(
    storage: &dyn StorageBackend,
    head: &IndexHead,
    crypto: &dyn CryptoEngine,
) -> Result<()> {
    storage.put(&head_key(head.generation), &pack_head(head, crypto)?)
}

/// How a head create ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadPut {
    /// The head at the key is the one this write sent (this call created
    /// it, or an earlier attempt of the same bytes did).
    Created,
    /// Another head holds the generation (or held it and was collected).
    Taken,
}

/// How [`create_head`] writes: the repository's writer mode.
#[derive(Clone, Copy, Debug)]
pub(crate) enum HeadWrite<'a> {
    /// Single-writer: EXISTS, plain PUT, GET-compare (the plain head write).
    Plain,
    /// Multi-writer: put-if-absent, never a plain PUT. `backend` names the
    /// storage in a `MultiWriterUnsupported`.
    IfAbsent { backend: &'a str },
}

/// Create the head bytes `packed` at `head_key(generation)`.
///
/// `Plain` (single-writer: the best-effort single-writer check keeps
/// other head writers out, this catches what it missed):
/// - EXISTS → `Taken`, nothing written: another writer finished this
///   generation after our head read (a stale base). An EXISTS error passes
///   through, nothing written.
/// - PUT ok → GET the key: our bytes → `Created`; other bytes →
///   `ConcurrentHeadWrite` (two writers wrote the generation; ours may have
///   replaced a head another writer already committed on); absent →
///   `Taken` (collected since, or the read lags: the rebase reads the
///   latest head again).
/// - PUT refused by a write-once store (vykar-server's 409: nothing was
///   stored, the other head stands) → GET the key: our bytes →
///   `Created`, other bytes → `Taken`; absent, or the GET fails → the
///   PUT's error.
/// - `Err(InvalidFormat)` passes through.
/// - Any other PUT error (outcome unknown) → GET the key: our bytes →
///   `Created`; other bytes → `ConcurrentHeadWrite`; absent, or the GET
///   fails → the PUT's error.
///
/// `IfAbsent`:
/// - `Ok(Yes)` → `Created`.
/// - `Ok(AlreadyExists)` → GET the key: the same bytes → `Created` (the
///   backend's own retry after a lost reply); other bytes or none (collected
///   since, or a soft-deleted key on S3) → `Taken`.
/// - `Err(InvalidFormat)` passes through.
/// - `Err(ConditionalWriteUnsupported)` (the storage withdrew put-if-absent after the
///   check passed), or a backend that offers no put-if-absent →
///   `MultiWriterUnsupported`, with nothing written: never a plain PUT on a
///   multi-writer repository.
/// - Any other `Err` (outcome unknown) → GET the key: the same bytes →
///   `Created`; other bytes → `Taken`; absent, or the GET fails → the
///   original error (the create may still land, and only at a generation
///   nobody created).
///
/// A head over [`vykar_storage::MAX_PUT_IF_ABSENT_BYTES`] fails with
/// `InvalidFormat` (about 200 000 segments; unreachable) rather than being
/// written unconditionally.
pub(crate) fn create_head(
    storage: &dyn StorageBackend,
    generation: u64,
    packed: &[u8],
    write: HeadWrite<'_>,
) -> Result<HeadPut> {
    let key = head_key(generation);
    let backend = match write {
        HeadWrite::Plain => return create_head_plain(storage, generation, &key, packed),
        HeadWrite::IfAbsent { backend } => backend,
    };
    let unsupported = |reason: String| VykarError::MultiWriterUnsupported {
        backend: backend.to_string(),
        reason,
    };
    let Some(cond) = storage.conditional() else {
        return Err(unsupported(
            crate::repo::writer_mode::NO_PUT_IF_ABSENT.to_string(),
        ));
    };
    let compare = |storage: &dyn StorageBackend| -> Result<Option<HeadPut>> {
        Ok(storage.get(&key)?.map(|stored| {
            if stored == packed {
                HeadPut::Created
            } else {
                HeadPut::Taken
            }
        }))
    };
    match cond.put_if_absent(&key, packed) {
        Ok(vykar_storage::Created::Yes) => Ok(HeadPut::Created),
        Ok(vykar_storage::Created::AlreadyExists) => {
            Ok(compare(storage)?.unwrap_or(HeadPut::Taken))
        }
        Err(VykarError::ConditionalWriteUnsupported(reason)) => Err(unsupported(reason)),
        Err(VykarError::InvalidFormat(m)) => Err(VykarError::InvalidFormat(m)),
        Err(e) => match compare(storage) {
            Ok(Some(outcome)) => Ok(outcome),
            Ok(None) | Err(_) => Err(e),
        },
    }
}

/// [`create_head`]'s `Plain` arm.
fn create_head_plain(
    storage: &dyn StorageBackend,
    generation: u64,
    key: &str,
    packed: &[u8],
) -> Result<HeadPut> {
    // A key already there: another writer finished this generation after
    // our head read.
    if storage.exists(key)? {
        return Ok(HeadPut::Taken);
    }
    let concurrent = || VykarError::ConcurrentHeadWrite { generation };
    match storage.put(key, packed) {
        Ok(()) => match storage.get(key)? {
            Some(stored) if stored == packed => Ok(HeadPut::Created),
            Some(_) => Err(concurrent()),
            // Gone right after our PUT: a collector took it (the generation
            // is far below the latest) or the storage's read lags; rebase.
            None => Ok(HeadPut::Taken),
        },
        Err(e @ VykarError::InvalidFormat(_)) => Err(e),
        Err(e) if is_write_once_refusal(&e) => match storage.get(key) {
            Ok(Some(stored)) if stored == packed => Ok(HeadPut::Created),
            Ok(Some(_)) => Ok(HeadPut::Taken),
            // Not the write-once rule (a 409 for a digest mismatch, say).
            Ok(None) | Err(_) => Err(e),
        },
        Err(e) => match storage.get(key) {
            Ok(Some(stored)) if stored == packed => Ok(HeadPut::Created),
            Ok(Some(_)) => Err(concurrent()),
            Ok(None) | Err(_) => Err(e),
        },
    }
}

/// Whether a plain head PUT's error is a write-once store's definite
/// refusal: vykar-server answers 409 to a PUT of an existing `index.h/`
/// key with other bytes, publishing with a no-clobber rename, so nothing
/// was stored and the head there stands (its retry of a PUT whose reply
/// was lost answers 204 for our own bytes instead). The REST backend
/// carries the status only in its text ("HTTP 409"); the simulator's
/// conditional store answers "409 Conflict" as vykar-server does.
///
/// Every branch a match leads to is safe whatever the 409 meant: the GET
/// decides, and only other bytes at the key turn it into `Taken`, which
/// stores nothing of ours and makes the caller rebase onto the head there.
/// Our own bytes are `Created` (they are stored), and an absent key or a
/// failed GET gives back the PUT's error, as any unknown outcome does. A
/// 409 that was not the write-once rule therefore cannot make us skip a
/// head we need or claim one we did not write. A typed error from the
/// backend would still be sturdier than matching its text.
fn is_write_once_refusal(e: &VykarError) -> bool {
    matches!(e, VykarError::Other(m) if m.contains("HTTP 409") || m.starts_with("409 Conflict"))
}

/// What the object at `index.h/<gen>` is.
#[derive(Debug)]
pub(crate) enum StoredHead {
    Head(IndexHead),
    /// Decrypts, and names a head layout this binary does not read.
    UnknownLayout(u32),
    /// Layout 3 (or a layout that cannot be read on its own), and names
    /// features this binary does not know; the rest of the head need not
    /// decode.
    UnknownFeatures(Vec<String>),
    /// An object type tag this binary does not know (a newer writer).
    UnknownType(u8),
    /// Fails to decrypt, decode or validate; the original error.
    Unreadable(VykarError),
}

/// Classify the bytes stored at `head_key(generation)`. A head whose `generation` field
/// differs from `generation` is unreadable. No storage access. A body that fails to
/// decode is classed by its `layout` and then its `features`, each read on its own
/// (`head::peek_layout`, `head::peek_features`); only when neither names something
/// newer is it `Unreadable`.
pub(crate) fn classify_head(generation: u64, data: &[u8], crypto: &dyn CryptoEngine) -> StoredHead {
    let plain = match unpack_object_expect_with_context(
        data,
        ObjectType::IndexHead,
        HEAD_CONTEXT,
        crypto,
    ) {
        Ok(plain) => plain,
        Err(VykarError::UnknownObjectType(tag)) => return StoredHead::UnknownType(tag),
        Err(e) => return StoredHead::Unreadable(e),
    };
    let decoded = match IndexHead::decode_unchecked(&plain) {
        Ok(h) => h,
        Err(e) => {
            // A newer writer may change a field behind a feature name while
            // keeping layout 3, so the typed decode fails: read the layout and
            // then the features on their own before calling the head damaged
            // (same precedence as for a head that decodes).
            if let Some(layout) = head::peek_layout(&plain)
                && layout != head::HEAD_LAYOUT_VERSION
            {
                return StoredHead::UnknownLayout(layout);
            }
            let unknown = head::peek_features(&plain)
                .map(|f| head::unknown_head_features(&f))
                .unwrap_or_default();
            if !unknown.is_empty() {
                return StoredHead::UnknownFeatures(unknown);
            }
            return StoredHead::Unreadable(e);
        }
    };
    if decoded.layout != head::HEAD_LAYOUT_VERSION {
        return StoredHead::UnknownLayout(decoded.layout);
    }
    let unknown = decoded.unknown_features();
    if !unknown.is_empty() {
        return StoredHead::UnknownFeatures(unknown);
    }
    if let Err(e) = decoded.validate() {
        return StoredHead::Unreadable(e);
    }
    if decoded.generation != generation {
        return StoredHead::Unreadable(invalid(format!(
            "index head at {} names generation {}",
            head_key(generation),
            decoded.generation
        )));
    }
    StoredHead::Head(decoded)
}

impl StoredHead {
    /// The head, or the error a reader returns for this object.
    pub(crate) fn into_head(self) -> Result<IndexHead> {
        match self {
            Self::Head(head) => Ok(head),
            Self::UnknownLayout(layout) => Err(head::unsupported_layout(layout)),
            Self::UnknownFeatures(names) => Err(head::unknown_features(&names)),
            Self::UnknownType(tag) => Err(VykarError::UnknownObjectType(tag)),
            Self::Unreadable(e) => Err(e),
        }
    }
}

/// LIST and GET the latest head and decode it. A v6 repository always has
/// one (`init` writes `index.h/1`).
pub(crate) fn fetch_head(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
) -> Result<IndexHead> {
    let (generation, data) =
        fetch_latest_head_bytes(storage)?.ok_or_else(|| invalid("index head missing"))?;
    classify_head(generation, &data, crypto).into_head()
}
