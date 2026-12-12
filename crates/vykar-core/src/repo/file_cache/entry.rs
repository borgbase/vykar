//! File-cache keys and entries: [`PathHash`], [`CachedChunks`] and
//! [`FileCacheEntry`].

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::snapshot::item::ChunkRef;
use vykar_types::chunk_id::ChunkId;

/// 16-byte BLAKE3 hash of a file path, the key of a file-cache entry.
/// It decodes from 16 raw bytes (a msgpack bin, the encoding every writer of
/// the current format byte used); a path string as key (what
/// pre-format-byte caches held) fails the decode, so the whole cache falls
/// back to empty.
/// `Ord` (lexicographic over the bytes) is the order of a loaded section's
/// [`DenseTable`](super::dense::DenseTable), of the saved file and of the sorted retained-hit list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PathHash(pub(super) [u8; 16]);

impl serde::Serialize for PathHash {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for PathHash {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct PathHashVisitor;

        impl<'de> serde::de::Visitor<'de> for PathHashVisitor {
            type Value = PathHash;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("16-byte path hash")
            }

            fn visit_bytes<E: serde::de::Error>(
                self,
                v: &[u8],
            ) -> std::result::Result<PathHash, E> {
                if v.len() != 16 {
                    return Err(E::invalid_length(v.len(), &"16 bytes"));
                }
                let mut arr = [0u8; 16];
                arr.copy_from_slice(v);
                Ok(PathHash(arr))
            }
        }

        deserializer.deserialize_bytes(PathHashVisitor)
    }
}

/// Hash a path to its 16-byte file-cache key: the first 16 bytes of
/// `BLAKE3(path)`.
pub(super) fn hash_path(path: &str) -> PathHash {
    let digest = blake3::hash(path.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest.as_bytes()[..16]);
    PathHash(out)
}

/// Compact chunk reference used only in the local filecache. Drops the
/// `csize` field that `ChunkRef` carries — it's recomputed authoritatively
/// from the repo index at commit time via `reuse_cached_chunk_ref`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CachedChunkRef {
    pub id: ChunkId,
    pub size: u32,
}

/// Inline-single-chunk container for cached chunk refs. The common case for
/// million-small-file backups is one chunk per file; `Single` avoids both
/// the heap allocation and the `Arc` refcount for that path.
#[derive(Debug, Clone)]
pub enum CachedChunks {
    Single(CachedChunkRef),
    Many(Arc<Vec<CachedChunkRef>>),
}

impl CachedChunks {
    /// Build from a `Vec`, picking the inline variant for 1-chunk entries.
    pub fn from_vec(v: Vec<CachedChunkRef>) -> Self {
        match v.as_slice() {
            [only] => CachedChunks::Single(*only),
            _ => CachedChunks::Many(Arc::new(v)),
        }
    }

    /// Build from a snapshot-wire `ChunkRef` slice, dropping `csize` (the
    /// filecache no longer carries it — it's rehydrated at commit time).
    ///
    /// The single-chunk path is intentionally allocation-free: it does not
    /// build an intermediate `Vec<CachedChunkRef>`, which matters because
    /// this is the hot insert path for every regular file in a backup.
    pub fn from_chunk_refs(refs: &[ChunkRef]) -> Self {
        match refs {
            [cr] => CachedChunks::Single(CachedChunkRef {
                id: cr.id,
                size: cr.size,
            }),
            _ => CachedChunks::Many(Arc::new(
                refs.iter()
                    .map(|cr| CachedChunkRef {
                        id: cr.id,
                        size: cr.size,
                    })
                    .collect(),
            )),
        }
    }

    pub fn as_slice(&self) -> &[CachedChunkRef] {
        match self {
            CachedChunks::Single(r) => std::slice::from_ref(r),
            CachedChunks::Many(arc) => arc.as_slice(),
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}

/// Serde codec for `CachedChunks` that serializes both variants as a plain
/// msgpack sequence of `CachedChunkRef`. Crucially this does NOT add any
/// enum-variant framing — the wire format is identical to a
/// `Vec<CachedChunkRef>`. A derived enum `Serialize` would emit a tag and
/// erase the per-entry byte savings.
///
/// The deserializer is a hand-written `SeqAccess` visitor rather than
/// `Vec::<CachedChunkRef>::deserialize`: for million-entry single-chunk
/// workloads that avoids a million transient `Vec` allocations on load.
///
/// A list of two or more refs is pre-sized from its msgpack length prefix
/// only within the input budget of `compress::decode_metadata_msgpack` (or
/// serde's 1 MiB cautious clamp when no budget is installed, e.g. a direct
/// `rmp_serde` decode), never from the bare prefix: a corrupt prefix can
/// claim up to `u32::MAX` refs in 5 bytes.
pub(super) mod cached_chunks_serde {
    use super::{Arc, CachedChunkRef, CachedChunks, ChunkId};
    use serde::de::{Deserializer, SeqAccess, Visitor};
    use serde::{Serialize, Serializer};
    use std::fmt;

    pub fn serialize<S: Serializer>(
        c: &CachedChunks,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match c {
            CachedChunks::Single(r) => [*r][..].serialize(s),
            CachedChunks::Many(arc) => arc.as_slice().serialize(s),
        }
    }

    /// Capacity for a chunk-ref list of two or more, after the first two
    /// refs were read and the prefix claims `remaining` more. The prefix is
    /// untrusted, so the reservation goes through the decode's input budget
    /// (see `crate::compress::presize`): a genuine ref costs at least its
    /// 32-byte chunk id in the input, so honest data is pre-sized exactly,
    /// while a lying prefix reserves at most budget / 32 refs, shared with
    /// every other claim of the decode.
    pub(in crate::repo::file_cache) fn many_capacity(remaining: Option<usize>) -> usize {
        crate::compress::presize::claim_vec_capacity::<CachedChunkRef>(
            remaining,
            std::mem::size_of::<ChunkId>(),
        )
        .saturating_add(2)
    }

    struct CachedChunksVisitor;

    impl<'de> Visitor<'de> for CachedChunksVisitor {
        type Value = CachedChunks;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a sequence of CachedChunkRef")
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let Some(first) = seq.next_element::<CachedChunkRef>()? else {
                // Empty sequence: rare, but preserves round-trip symmetry
                // with `from_vec(Vec::new())`.
                return Ok(CachedChunks::Many(Arc::new(Vec::new())));
            };
            let Some(second) = seq.next_element::<CachedChunkRef>()? else {
                return Ok(CachedChunks::Single(first));
            };
            // Two or more: pre-size from the length prefix, within the
            // decode's input budget. The prefix is not trusted (a corrupt one
            // claims up to u32::MAX refs for 5 bytes); see `many_capacity`.
            let mut v = Vec::with_capacity(many_capacity(seq.size_hint()));
            v.push(first);
            v.push(second);
            while let Some(next) = seq.next_element::<CachedChunkRef>()? {
                v.push(next);
            }
            // A list that outgrew its claim (budget short: repeated ids
            // compress below 32 bytes per ref) grew by doubling; don't keep
            // the slack.
            if v.capacity() > v.len() {
                v.shrink_to_fit();
            }
            Ok(CachedChunks::Many(Arc::new(v)))
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<CachedChunks, D::Error> {
        d.deserialize_seq(CachedChunksVisitor)
    }
}

/// Cached filesystem metadata for a file, used to skip re-reading unchanged files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCacheEntry {
    pub device: u64,
    pub inode: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub size: u64,
    #[serde(with = "cached_chunks_serde")]
    pub chunk_refs: CachedChunks,
}
