use super::entry::PathHash;
use super::persist::{CacheDecode, FORMAT_VERSION_BYTE, LEGACY_BLAKE2B_FORMAT_BYTE};
use super::section::Slot;
use super::*;
use crate::snapshot::item::ChunkRef;
use vykar_types::chunk_id::ChunkId;

mod decode;
mod dense;
mod lookup;
mod parent_reuse;
mod retained;

fn sample_chunk_refs() -> CachedChunks {
    CachedChunks::Single(CachedChunkRef {
        id: ChunkId::from_bytes([0xAA; 32]),
        size: 1024,
    })
}

/// Encode a cache to the v2 plaintext layout used on disk, without
/// encryption. Used by the persistence-roundtrip tests that want to
/// exercise `decode_from_plaintext_outcome` without spinning up a
/// `CryptoEngine`.
fn encode_plaintext_v2(cache: &FileCache) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(FORMAT_VERSION_BYTE);
    crate::compress::compress_stream_zstd(&mut buf, 3, |enc| {
        rmp_serde::encode::write(enc, cache)?;
        Ok(())
    })
    .unwrap();
    buf
}

/// Helper to build a Vec<String> from path literals.
fn roots(paths: &[&str]) -> Vec<String> {
    paths.iter().map(|p| p.to_string()).collect()
}

/// Comparable view of a section: key -> every stored field.
type SectionView = BTreeMap<PathHash, (u64, u64, i64, i64, u64, Vec<CachedChunkRef>)>;

fn section_view(cache: &FileCache, key: &str) -> Option<SectionView> {
    cache.sections.get(key).map(|s| {
        s.iter_entries()
            .into_iter()
            .map(|(k, e)| {
                (
                    k,
                    (
                        e.device,
                        e.inode,
                        e.mtime_ns,
                        e.ctime_ns,
                        e.size,
                        e.chunk_refs.as_slice().to_vec(),
                    ),
                )
            })
            .collect()
    })
}

/// The entry `cache` holds for `path` in section `root`, in its base or
/// its overlay.
fn section_entry(cache: &FileCache, root: &str, path: &str) -> Option<FileCacheEntry> {
    let section = cache.sections.get(root)?;
    match section.slot(&hash_path(path))? {
        Slot::Overlay(e) => Some(e.clone()),
        Slot::Base(i) => Some(section.base.entry(i)),
    }
}

fn section_has(cache: &FileCache, root: &str, path: &str) -> bool {
    section_entry(cache, root, path).is_some()
}

/// Deterministic xorshift so a failure reproduces from the printed seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
