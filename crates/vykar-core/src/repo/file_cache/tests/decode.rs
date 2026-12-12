use std::collections::HashMap;

use super::super::dense;
use super::super::entry::{cached_chunks_serde, hash_path};
use super::super::parent_reuse::ParentEntry;
use super::*;

/// Fill all 32 bytes of a ChunkId with a splitmix64 stream seeded
/// from `i`. A weaker pattern (only populating the lower half)
/// makes the test look artificially good — zstd compresses the
/// run of zeroes in the upper 16 B, understating bytes/entry.
fn random_id(i: u32) -> ChunkId {
    let mut out = [0u8; 32];
    let mut x = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    for chunk in out.chunks_mut(8) {
        x = x
            .wrapping_add(0x9E37_79B9_7F4A_7C15)
            .wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 30;
        x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 27;
        chunk.copy_from_slice(&x.to_le_bytes());
    }
    ChunkId::from_bytes(out)
}

/// Sections /a, /b, /c, each with one entry and its own anchor.
fn three_sections() -> FileCache {
    let mut cache = FileCache::new();
    for (i, root) in ["/a", "/b", "/c"].into_iter().enumerate() {
        let mut write = FileCache::new();
        write.begin_sections(&roots(&[root]), &[0]);
        write.insert(&format!("{root}/f"), 1, 1, 1, 1, 1, sample_chunk_refs());
        write.finalize_sections(SnapshotId::from_bytes([i as u8 + 1; 32]));
        for (key, section) in write.take_active_sections() {
            cache.merge_section(&key, section);
        }
    }
    cache
}

fn decoded_except(plaintext: &[u8], skip: &[&str]) -> FileCache {
    let skip: BTreeSet<String> = skip.iter().map(|s| s.to_string()).collect();
    match FileCache::decode_from_plaintext_outcome_except(plaintext, Some(&skip)) {
        CacheDecode::Loaded(cache) => cache,
        _ => panic!("not loaded"),
    }
}

#[test]
fn decode_except_skips_named_sections() {
    let plaintext = encode_plaintext_v2(&three_sections());
    let cache = decoded_except(&plaintext, &["/b"]);
    assert_eq!(
        cache.section_keys(),
        vec!["/a".to_string(), "/c".to_string()]
    );
    assert_eq!(cache.section_len("/a"), 1);
    assert_eq!(
        cache.section_anchor("/c"),
        Some(SnapshotId::from_bytes([3; 32]))
    );
    // Skipping nothing decodes what the derived decode does.
    let all = decoded_except(&plaintext, &[]);
    let derived = FileCache::decode_from_plaintext(&plaintext).unwrap();
    assert_eq!(all.section_keys(), derived.section_keys());
    assert_eq!(all.len(), derived.len());

    // The map form of the struct (field names) decodes too.
    let mut named = vec![FORMAT_VERSION_BYTE];
    crate::compress::compress_stream_zstd(&mut named, 3, |enc| {
        three_sections().serialize(&mut rmp_serde::Serializer::new(enc).with_struct_map())?;
        Ok(())
    })
    .unwrap();
    let cache = decoded_except(&named, &["/a", "/c"]);
    assert_eq!(cache.section_keys(), vec!["/b".to_string()]);

    // A malformed or absent file is not mergeable; a stream that fails
    // mid-decode contributes nothing.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("filecache");
    std::fs::write(&path, b"not a file cache").unwrap();
    let crypto = vykar_crypto::testing::DeterministicEngine::new(
        crate::testutil::chunk_hasher_for([0xAA; 32]),
    );
    assert!(FileCache::read_mergeable(&path, &crypto).is_none());
    assert!(FileCache::read_mergeable(&dir.path().join("absent"), &crypto).is_none());
    let truncated = &plaintext[..plaintext.len() / 2];
    assert!(FileCache::decode_except(&path, truncated, &BTreeSet::new()).is_empty());
}

#[test]
fn round_trip_serialization() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    for i in 0..10 {
        cache.insert(
            &format!("/tmp/file_{i}.txt"),
            1,
            1000 + i as u64,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );
    }
    cache.finalize_sections(SnapshotId::from_bytes([0xDD; 32]));

    let key = "/tmp".to_string();
    let plaintext = encode_plaintext_v2(&cache);
    let decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
    assert_eq!(decoded.sections.len(), 1);
    assert!(decoded.sections.contains_key(&key));
    let section = &decoded.sections[&key];
    assert_eq!(section.len(), 10);
    assert!(section.overlay.is_empty());
    assert_eq!(section.base.len(), 10);
    assert_eq!(
        section.anchor_snapshot_id,
        SnapshotId::from_bytes([0xDD; 32])
    );
}

/// `save` (at FILE_CACHE_ZSTD_LEVEL) and `load` through the encrypted
/// on-disk file: the reader does not depend on the writer's zstd level.
#[test]
fn save_load_round_trip_on_disk() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    for i in 0..10 {
        cache.insert(
            &format!("/tmp/file_{i}.txt"),
            1,
            1000 + i as u64,
            1234567890,
            1234567890,
            4096,
            sample_chunk_refs(),
        );
    }
    cache.finalize_sections(SnapshotId::from_bytes([0xDD; 32]));

    let dir = tempfile::tempdir().unwrap();
    let crypto = vykar_crypto::testing::DeterministicEngine::new(
        crate::testutil::chunk_hasher_for([0xAA; 32]),
    );
    let repo_id = [0x42u8; 32];
    cache.save(&repo_id, &crypto, Some(dir.path())).unwrap();

    let loaded = FileCache::load(&repo_id, &crypto, Some(dir.path()));
    assert_eq!(loaded.section_keys(), vec!["/tmp".to_string()]);
    assert_eq!(loaded.len(), 10);
    assert_eq!(
        loaded.section_anchor("/tmp"),
        Some(SnapshotId::from_bytes([0xDD; 32]))
    );
}

#[test]
fn v1_blob_yields_empty_cache() {
    // v1-shape plaintext: raw msgpack, no FORMAT_VERSION_BYTE prefix.
    // A first load after upgrade will trip the version-byte mismatch
    // and degrade to a one-time cold walk.
    #[derive(Serialize)]
    struct OldFileCache {
        entries: HashMap<String, FileCacheEntry>,
    }
    let mut entries = HashMap::new();
    entries.insert(
        "/tmp/old.txt".to_string(),
        FileCacheEntry {
            device: 1,
            inode: 1,
            mtime_ns: 1,
            ctime_ns: 1,
            size: 100,
            chunk_refs: sample_chunk_refs(),
        },
    );
    let old = OldFileCache { entries };
    let plaintext = rmp_serde::to_vec(&old).unwrap();
    let decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
    assert!(decoded.is_empty());
}

#[test]
fn corrupt_after_version_byte_yields_empty_cache() {
    // Version byte followed by non-zstd garbage must collapse to empty
    // cache (no panic), same as any other corruption.
    let mut blob = vec![FORMAT_VERSION_BYTE];
    blob.extend_from_slice(b"\xFF\xFE\xFD not a zstd frame");
    let decoded = FileCache::decode_from_plaintext(&blob).unwrap();
    assert!(decoded.is_empty());
}

#[test]
fn decoded_sections_are_presized_from_length_prefix() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    for i in 0..20_000 {
        cache.insert(&format!("/a/f{i}"), 1, i, 1, 1, 10, sample_chunk_refs());
        if i % 4 == 0 {
            cache.insert(&format!("/b/f{i}"), 1, i, 1, 1, 10, sample_chunk_refs());
        }
    }
    cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));
    let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();
    assert_eq!(decoded.len(), 25_000);
    for (key, n) in [("/a", 20_000), ("/b", 5_000)] {
        let section = &decoded.sections[key];
        assert!(section.overlay.is_empty());
        assert_eq!(section.base.len(), n);
        // Allocated once at the exact size rather than grown by doubling
        // from serde's cautious hint.
        assert_eq!(section.base.capacity(), n);
    }
}

#[test]
fn forged_section_length_yields_empty_cache() {
    // A section map whose length prefix claims u32::MAX entries must be a
    // clean decode failure (bounded pre-size), not an allocation abort.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a"]), &[0]);
    let mut msgpack = rmp_serde::to_vec(&cache).unwrap();
    // The empty entries map (fixmap 0x80) is the last byte.
    assert_eq!(msgpack.pop(), Some(0x80));
    msgpack.push(0xdf);
    msgpack.extend_from_slice(&u32::MAX.to_be_bytes());
    let mut blob = vec![FORMAT_VERSION_BYTE];
    crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
        std::io::Write::write_all(enc, &msgpack)?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        FileCache::decode_from_plaintext_outcome(&blob),
        CacheDecode::Malformed { .. }
    ));
}

#[test]
fn forged_chunk_ref_length_yields_empty_cache() {
    // A chunk-ref list whose length prefix claims u32::MAX refs must be a
    // clean decode failure (budget-bounded pre-size), not an allocation
    // abort: without the bound this asks for u32::MAX x 36 bytes.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a"]), &[0]);
    let refs = vec![
        CachedChunkRef {
            id: random_id(1),
            size: 10,
        },
        CachedChunkRef {
            id: random_id(2),
            size: 20,
        },
    ];
    cache.insert("/a/f", 1, 1, 1, 1, 30, CachedChunks::from_vec(refs.clone()));
    let mut msgpack = rmp_serde::to_vec(&cache).unwrap();
    // The list is the last field of the last entry of the last section.
    let tail = rmp_serde::to_vec(&refs).unwrap();
    assert!(msgpack.ends_with(&tail));
    let at = msgpack.len() - tail.len();
    assert_eq!(msgpack[at], 0x92);

    let wrap = |msgpack: &[u8]| {
        let mut blob = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
            std::io::Write::write_all(enc, msgpack)?;
            Ok(())
        })
        .unwrap();
        blob
    };
    // Unpatched, the same wrapping decodes, so the failure below is the patch.
    assert_eq!(
        FileCache::decode_from_plaintext(&wrap(&msgpack))
            .unwrap()
            .len(),
        1
    );

    msgpack.splice(at..=at, [0xdd, 0xff, 0xff, 0xff, 0xff]);
    let blob = wrap(&msgpack);
    assert!(matches!(
        FileCache::decode_from_plaintext_outcome(&blob),
        CacheDecode::Malformed { .. }
    ));
    assert!(FileCache::decode_from_plaintext(&blob).unwrap().is_empty());
}

#[test]
fn string_path_key_yields_empty_cache() {
    // Only pre-format-byte caches keyed entries by path strings; no writer
    // of FORMAT_VERSION_BYTE did. A string key after a valid one fails the
    // whole decode: no panic, no partial cache.
    let blob = |string_key: bool| {
        let mut msgpack = Vec::new();
        // FileCache [ {"/a": CacheSection [anchor, {entries}]} ]
        rmp::encode::write_array_len(&mut msgpack, 1).unwrap();
        rmp::encode::write_map_len(&mut msgpack, 1).unwrap();
        rmp::encode::write_str(&mut msgpack, "/a").unwrap();
        rmp::encode::write_array_len(&mut msgpack, 2).unwrap();
        msgpack.extend(rmp_serde::to_vec(&SnapshotId::from_bytes([1; 32])).unwrap());
        rmp::encode::write_map_len(&mut msgpack, 2).unwrap();
        for (i, path) in ["/a/x", "/a/y"].into_iter().enumerate() {
            if string_key && i == 1 {
                rmp::encode::write_str(&mut msgpack, path).unwrap();
            } else {
                msgpack.extend(rmp_serde::to_vec(&hash_path(path)).unwrap());
            }
            let entry = FileCacheEntry {
                device: 1,
                inode: i as u64,
                mtime_ns: 1,
                ctime_ns: 1,
                size: 1024,
                chunk_refs: sample_chunk_refs(),
            };
            msgpack.extend(rmp_serde::to_vec(&entry).unwrap());
        }
        let mut blob = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
            std::io::Write::write_all(enc, &msgpack)?;
            Ok(())
        })
        .unwrap();
        blob
    };
    // With both keys hashed the same layout loads, so the failure below is
    // the string key.
    assert_eq!(
        FileCache::decode_from_plaintext(&blob(false))
            .unwrap()
            .len(),
        2
    );
    let forged = blob(true);
    assert!(matches!(
        FileCache::decode_from_plaintext_outcome(&forged),
        CacheDecode::Malformed { .. }
    ));
    assert!(
        FileCache::decode_from_plaintext(&forged)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn chunk_ref_capacity_is_bounded_by_budget() {
    use crate::compress::presize::with_input_budget;
    // A lying prefix claims at most budget / 32 refs, and the claim is
    // deducted from the budget shared by the whole decode.
    with_input_budget(3200, || {
        assert_eq!(
            cached_chunks_serde::many_capacity(Some(usize::MAX)),
            3200 / 32 + 2
        );
        assert_eq!(cached_chunks_serde::many_capacity(Some(usize::MAX)), 2);
    });
    // An honest hint within the budget is claimed exactly.
    assert_eq!(
        with_input_budget(3200, || cached_chunks_serde::many_capacity(Some(5))),
        7
    );
    // Without a budget, serde's cautious 1 MiB clamp applies.
    assert_eq!(
        cached_chunks_serde::many_capacity(Some(usize::MAX)),
        (1024 * 1024) / std::mem::size_of::<CachedChunkRef>() + 2
    );
    assert_eq!(cached_chunks_serde::many_capacity(None), 2);
}

#[test]
fn decoded_chunk_lists_have_exact_capacity() {
    // Honest chunk lists (distinct, incompressible ids) keep no spare
    // capacity after a decode, also in a later section. That the honest
    // length is claimed in one allocation is pinned by
    // `chunk_ref_capacity_is_bounded_by_budget`.
    let list = |base: u32, n: u32| -> Vec<CachedChunkRef> {
        (0..n)
            .map(|i| CachedChunkRef {
                id: random_id(base + i),
                size: i,
            })
            .collect()
    };
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    let expected = [
        ("/a", "/a/big", list(0, 1000)),
        ("/a", "/a/small", list(10_000, 3)),
        ("/b", "/b/small", list(20_000, 3)),
    ];
    for (_, path, refs) in &expected {
        cache.insert(path, 1, 1, 1, 1, 1, CachedChunks::from_vec(refs.clone()));
    }
    cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));
    let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();

    for key in ["/a", "/b"] {
        let base = &decoded.sections[key].base;
        let mut lens: Vec<usize> = (0..base.len())
            .map(|i| {
                let CachedChunks::Many(arc) = base.chunks(i) else {
                    panic!("expected a multi-ref list");
                };
                assert_eq!(arc.capacity(), arc.len());
                arc.len()
            })
            .collect();
        lens.sort_unstable();
        let mut want: Vec<usize> = expected
            .iter()
            .filter(|(s, _, _)| *s == key)
            .map(|(_, _, refs)| refs.len())
            .collect();
        want.sort_unstable();
        assert_eq!(lens, want);
    }

    let mut decoded = decoded;
    assert!(decoded.activate_for_walk_roots(&roots(&["/a", "/b"])));
    for (_, path, refs) in &expected {
        let got = decoded.lookup(path, 1, 1, 1, 1, 1).unwrap();
        assert_eq!(got.as_slice(), refs.as_slice());
    }
}

#[test]
fn chunk_list_past_budget_is_shrunk() {
    // With no budget left the list grows by doubling; the decoded list
    // must not keep the slack.
    let refs: Vec<CachedChunkRef> = (0..100)
        .map(|i| CachedChunkRef {
            id: random_id(i),
            size: i,
        })
        .collect();
    let bytes = rmp_serde::to_vec(&refs).unwrap();
    let decoded = crate::compress::presize::with_input_budget(0, || {
        cached_chunks_serde::deserialize(&mut rmp_serde::Deserializer::new(&bytes[..])).unwrap()
    });
    let CachedChunks::Many(arc) = decoded else {
        panic!("expected a multi-ref list");
    };
    assert_eq!(arc.as_slice(), refs.as_slice());
    assert_eq!(arc.capacity(), arc.len());
}

#[test]
fn bogus_data_returns_empty_cache() {
    let garbage = vec![0xFF, 0xFE, 0xFD];
    let result = FileCache::decode_from_plaintext(&garbage);
    assert!(result.is_ok());
    assert!(result.unwrap().is_empty());
}

#[test]
fn v2_roundtrip_single_and_many_chunks() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);

    // Single-chunk entry.
    cache.insert(
        "/tmp/one.txt",
        1,
        10,
        1,
        1,
        100,
        CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0xAA; 32]),
            size: 100,
        }),
    );
    // Many-chunk entry.
    let many = CachedChunks::from_vec(vec![
        CachedChunkRef {
            id: ChunkId::from_bytes([0xBB; 32]),
            size: 200,
        },
        CachedChunkRef {
            id: ChunkId::from_bytes([0xCC; 32]),
            size: 300,
        },
        CachedChunkRef {
            id: ChunkId::from_bytes([0xDD; 32]),
            size: 400,
        },
    ]);
    cache.insert("/tmp/many.txt", 1, 11, 2, 2, 900, many);
    cache.finalize_sections(SnapshotId::from_bytes([0xEE; 32]));

    let plaintext = encode_plaintext_v2(&cache);
    let mut decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
    assert!(decoded.activate_for_walk_roots(&roots(&["/tmp"])));

    let one = decoded.lookup("/tmp/one.txt", 1, 10, 1, 1, 100).unwrap();
    assert!(matches!(one, CachedChunks::Single(_)));
    assert_eq!(one.len(), 1);
    assert_eq!(one.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));

    let many = decoded.lookup("/tmp/many.txt", 1, 11, 2, 2, 900).unwrap();
    assert!(matches!(many, CachedChunks::Many(_)));
    assert_eq!(many.len(), 3);
    assert_eq!(many.as_slice()[2].id, ChunkId::from_bytes([0xDD; 32]));
}

#[test]
fn cached_chunks_serde_no_enum_framing() {
    // Guard: the custom codec must emit the same bytes as a plain
    // `Vec<CachedChunkRef>`. A derived enum Serialize would add a
    // variant tag, defeating the wire-format compatibility goal.
    #[derive(Serialize, Deserialize)]
    struct Wrap(#[serde(with = "cached_chunks_serde")] CachedChunks);

    let single = CachedChunks::Single(CachedChunkRef {
        id: ChunkId::from_bytes([0x33; 32]),
        size: 42,
    });
    let wrapped_bytes = rmp_serde::to_vec(&Wrap(single)).unwrap();
    let vec_bytes = rmp_serde::to_vec(&vec![CachedChunkRef {
        id: ChunkId::from_bytes([0x33; 32]),
        size: 42,
    }])
    .unwrap();
    assert_eq!(wrapped_bytes, vec_bytes);
}

#[test]
fn size_regression_unique_chunks_10k() {
    // Pessimal 1-chunk-per-file workload: every entry carries a random
    // PathHash + ChunkId. Target: well under 88 B/entry on disk after
    // zstd level 3. The 48 B random-bytes floor (16 B PathHash + 32 B
    // ChunkId) is incompressible; the ~30 B metadata/framing is what
    // zstd trims.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/r"]), &[10_000]);
    for i in 0u32..10_000 {
        cache.insert(
            &format!("/r/file_{i:08}"),
            1,
            i as u64,
            i as i64,
            i as i64,
            4096,
            CachedChunks::Single(CachedChunkRef {
                id: random_id(i),
                size: 4096,
            }),
        );
    }
    cache.finalize_sections(SnapshotId::from_bytes([0x99; 32]));

    let bytes = encode_plaintext_v2(&cache);
    assert!(
        bytes.len() <= 880_000,
        "cache plaintext {} > 88 B/entry budget for 10k unique chunks",
        bytes.len(),
    );
}

// Compile-time guards: the inline container must stay cheap and the
// entry-level record must not regress in size if fields grow.
const _CACHED_CHUNK_REF_SIZE_OK: () = assert!(std::mem::size_of::<CachedChunkRef>() == 36);
const _CACHED_CHUNKS_SIZE_OK: () = assert!(std::mem::size_of::<CachedChunks>() <= 48);
const _PARENT_ENTRY_SIZE_OK: () = assert!(std::mem::size_of::<ParentEntry>() <= 88);
const _DENSE_RECORD_SIZE_OK: () = assert!(std::mem::size_of::<dense::DenseRecord>() == 92);
const _DENSE_RECORD_ALIGN_OK: () = assert!(std::mem::align_of::<dense::DenseRecord>() == 1);

/// Pins the 16-byte file-cache path key (truncated BLAKE3). A change here
/// silently invalidates every user's local file cache, so this is a
/// compatibility assertion, not a stale expectation to regenerate.
#[test]
fn path_hash_known_answer() {
    assert_eq!(
        hex::encode(hash_path("/var/lib/vykar/example.bin").0),
        "a1e0b61df2afa5f0d0d44a12737d088c"
    );
}

#[test]
fn blake2b_keyed_cache_is_rejected() {
    let mut blob = vec![LEGACY_BLAKE2B_FORMAT_BYTE];
    crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
        std::io::Write::write_all(enc, &rmp_serde::to_vec(&FileCache::new()).unwrap())?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        FileCache::decode_from_plaintext_outcome(&blob),
        CacheDecode::Rejected { .. }
    ));
}
