use std::collections::HashMap;
use std::sync::Arc;

use super::*;

/// A chunk list of 0-4 refs with random ids and sizes, including the
/// sizes the dense table cannot keep inline.
fn random_refs_any(rng: &mut Rng) -> CachedChunks {
    let refs = |rng: &mut Rng, n: usize| -> Vec<CachedChunkRef> {
        (0..n)
            .map(|_| {
                let mut id = [0u8; 32];
                id[..8].copy_from_slice(&rng.next().to_le_bytes());
                id[24..].copy_from_slice(&rng.next().to_be_bytes());
                CachedChunkRef {
                    id: ChunkId::from_bytes(id),
                    size: rng.next() as u32,
                }
            })
            .collect()
    };
    match rng.below(8) {
        0 => CachedChunks::Many(Arc::new(Vec::new())),
        1..=3 => CachedChunks::from_vec(refs(rng, 1)),
        4 => {
            let mut one = refs(rng, 1);
            one[0].size = u32::MAX - rng.below(2) as u32;
            CachedChunks::from_vec(one)
        }
        _ => {
            let n = 2 + rng.below(3) as usize;
            CachedChunks::from_vec(refs(rng, n))
        }
    }
}

fn random_entry(rng: &mut Rng) -> FileCacheEntry {
    FileCacheEntry {
        device: rng.next(),
        inode: rng.next(),
        mtime_ns: rng.next() as i64,
        ctime_ns: rng.next() as i64,
        size: rng.next(),
        chunk_refs: random_refs_any(rng),
    }
}

fn insert_entry(cache: &mut FileCache, path: &str, e: &FileCacheEntry) {
    cache.insert(
        path,
        e.device,
        e.inode,
        e.mtime_ns,
        e.ctime_ns,
        e.size,
        e.chunk_refs.clone(),
    );
}

fn refs_of(c: Option<CachedChunks>) -> Option<Vec<CachedChunkRef>> {
    c.map(|c| c.as_slice().to_vec())
}

#[test]
fn dense_lookups_match_inserted_randomized() {
    for n in [0usize, 1, 7, 8, 9, 1000, 50_000] {
        for seed in 1..=3u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ n as u64 | 1);
            let mut inserted = FileCache::new();
            inserted.begin_sections(&roots(&["/r"]), &[0]);
            let mut entries = Vec::with_capacity(n);
            for i in 0..n {
                let path = format!("/r/f{i}");
                let e = random_entry(&mut rng);
                insert_entry(&mut inserted, &path, &e);
                entries.push((path, e));
            }
            inserted.finalize_sections(SnapshotId::from_bytes([0x31; 32]));
            let mut decoded =
                FileCache::decode_from_plaintext(&encode_plaintext_v2(&inserted)).unwrap();
            assert_eq!(decoded.len(), n);
            if n > 0 {
                let section = &decoded.sections["/r"];
                assert!(section.overlay.is_empty());
                assert_eq!(section.base.len(), n);
            }
            assert!(inserted.activate_for_walk_roots(&roots(&["/r"])) || n == 0);
            decoded.activate_for_walk_roots(&roots(&["/r"]));
            let check = |path: &str, e: &FileCacheEntry| {
                let (dev, ino, mt, ct, sz) = (e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size);
                assert_eq!(
                    refs_of(decoded.lookup(path, dev, ino, mt, ct, sz)),
                    refs_of(inserted.lookup(path, dev, ino, mt, ct, sz)),
                    "n {n} seed {seed} {path}"
                );
                assert_eq!(
                    refs_of(
                        decoded
                            .lookup_retainable(path, dev, ino, mt, ct, sz)
                            .map(|(c, _)| c)
                    ),
                    refs_of(
                        inserted
                            .lookup_retainable(path, dev, ino, mt, ct, sz)
                            .map(|(c, _)| c)
                    ),
                );
                assert_eq!(
                    refs_of(decoded.lookup_dataless(path, dev, ino, mt, sz)),
                    refs_of(inserted.lookup_dataless(path, dev, ino, mt, sz)),
                );
                // A changed field misses.
                assert!(
                    decoded
                        .lookup(path, dev, ino, mt, ct, sz.wrapping_add(1))
                        .is_none()
                );
                assert_eq!(decoded.contains(path), inserted.contains(path));
            };
            for (path, e) in &entries {
                assert!(decoded.contains(path));
                assert_eq!(
                    refs_of(
                        decoded.lookup(path, e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)
                    ),
                    Some(e.chunk_refs.as_slice().to_vec())
                );
                check(path, e);
            }
            for i in 0..1000 {
                let path = format!("/r/absent{i}");
                let e = random_entry(&mut rng);
                assert!(!decoded.contains(&path));
                check(&path, &e);
            }
        }
    }
}

/// The derived encoding of earlier binaries, with the entries of each
/// section in key order.
#[derive(Serialize)]
#[serde(rename = "CacheSection")]
struct OldSection {
    anchor_snapshot_id: SnapshotId,
    entries: BTreeMap<PathHash, FileCacheEntry>,
}

#[derive(Serialize)]
#[serde(rename = "FileCache")]
struct OldCache {
    sections: BTreeMap<String, OldSection>,
}

/// Model of a cache: per root, path hash -> entry.
type Model = BTreeMap<String, (SnapshotId, BTreeMap<PathHash, FileCacheEntry>)>;

fn old_cache(model: &Model) -> OldCache {
    OldCache {
        sections: model
            .iter()
            .map(|(root, (anchor, entries))| {
                (
                    root.clone(),
                    OldSection {
                        anchor_snapshot_id: *anchor,
                        entries: entries.clone(),
                    },
                )
            })
            .collect(),
    }
}

fn assert_same_encoding(cache: &FileCache, model: &Model) {
    let old = old_cache(model);
    assert_eq!(
        rmp_serde::to_vec(cache).unwrap(),
        rmp_serde::to_vec(&old).unwrap()
    );
    assert_eq!(
        rmp_serde::to_vec_named(cache).unwrap(),
        rmp_serde::to_vec_named(&old).unwrap()
    );
}

fn many(ids: &[u8]) -> CachedChunks {
    CachedChunks::Many(Arc::new(
        ids.iter()
            .map(|&b| CachedChunkRef {
                id: ChunkId::from_bytes([b; 32]),
                size: u32::from(b) * 10,
            })
            .collect(),
    ))
}

fn single(b: u8) -> CachedChunks {
    CachedChunks::Single(CachedChunkRef {
        id: ChunkId::from_bytes([b; 32]),
        size: u32::from(b),
    })
}

fn entry_with(n: u64, chunk_refs: CachedChunks) -> FileCacheEntry {
    FileCacheEntry {
        device: 1,
        inode: n,
        mtime_ns: n as i64,
        ctime_ns: n as i64,
        size: n * 100,
        chunk_refs,
    }
}

/// A cache of three sections: `/o` built by `insert` (overlay only),
/// `/b` decoded (base only) and `/m` after an absorb (base and overlay,
/// with hits, re-reads across chunk shapes and new paths); and its model.
fn mixed_cache() -> (FileCache, Model) {
    let mut model = Model::new();
    let mut cache = FileCache::new();

    // /o: overlay only.
    let anchor_o = SnapshotId::from_bytes([0x0a; 32]);
    let mut o = FileCache::new();
    o.begin_sections(&roots(&["/o"]), &[0]);
    let mut entries = BTreeMap::new();
    for i in 0..40u64 {
        let e = entry_with(
            i,
            if i % 3 == 0 {
                many(&[1, 2, 3])
            } else {
                single(i as u8)
            },
        );
        insert_entry(&mut o, &format!("/o/f{i}"), &e);
        entries.insert(hash_path(&format!("/o/f{i}")), e);
    }
    o.finalize_sections(anchor_o);
    for (key, section) in o.take_active_sections() {
        assert!(section.base.is_empty());
        cache.merge_section(&key, section);
    }
    model.insert("/o".into(), (anchor_o, entries));

    // /b: base only.
    let anchor_b = SnapshotId::from_bytes([0x0b; 32]);
    let mut b = FileCache::new();
    b.begin_sections(&roots(&["/b"]), &[0]);
    let mut entries = BTreeMap::new();
    for i in 0..40u64 {
        let e = entry_with(
            i,
            if i % 4 == 0 {
                many(&[])
            } else {
                single(i as u8)
            },
        );
        insert_entry(&mut b, &format!("/b/f{i}"), &e);
        entries.insert(hash_path(&format!("/b/f{i}")), e);
    }
    b.finalize_sections(anchor_b);
    let mut b = FileCache::decode_from_plaintext(&encode_plaintext_v2(&b)).unwrap();
    let section = b.sections.remove("/b").unwrap();
    assert!(section.overlay.is_empty());
    cache.merge_section("/b", section);
    model.insert("/b".into(), (anchor_b, entries));

    // /m: base and overlay after an absorb.
    let anchor_m = SnapshotId::from_bytes([0x0c; 32]);
    let shapes = [
        single(1),
        many(&[2, 3]),
        many(&[4, 5]),
        single(6),
        many(&[7, 8]),
    ];
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/m"]), &[0]);
    for i in 0..50u64 {
        let e = entry_with(i, shapes[i as usize % shapes.len()].clone());
        insert_entry(&mut read, &format!("/m/f{i}"), &e);
    }
    read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
    let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
    read.activate_for_walk_roots(&roots(&["/m"]));
    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/m"]), &[50]);
    let mut entries = BTreeMap::new();
    // New values by old shape: single -> many, many -> single,
    // many -> many, single -> none, many -> none.
    let reread_to = [
        many(&[9, 10]),
        single(11),
        many(&[12, 13, 14]),
        many(&[]),
        many(&[]),
    ];
    for i in 0..50u64 {
        let path = format!("/m/f{i}");
        match i % 5 {
            // Not walked (deleted): dropped.
            0 if i % 10 == 0 => {}
            // Unchanged hit.
            0 | 1 => {
                let (refs, hit) = read
                    .lookup_retainable(&path, 1, i, i as i64, i as i64, i * 100)
                    .unwrap();
                write.insert_cache_hit(&path, Some(hit), 1, i, i as i64, i as i64, i * 100, refs);
                entries.insert(
                    hash_path(&path),
                    entry_with(i, shapes[i as usize % 5].clone()),
                );
            }
            // Re-read with new content.
            _ => {
                let mut e = entry_with(i, reread_to[(i as usize + i as usize / 5) % 5].clone());
                e.mtime_ns += 1;
                write.insert_reread(
                    &mut read,
                    &path,
                    e.device,
                    e.inode,
                    e.mtime_ns,
                    e.ctime_ns,
                    e.size,
                    e.chunk_refs.clone(),
                );
                entries.insert(hash_path(&path), e);
            }
        }
    }
    for i in 0..10u64 {
        let path = format!("/m/new{i}");
        let e = entry_with(
            1000 + i,
            if i % 2 == 0 {
                single(20)
            } else {
                many(&[21, 22])
            },
        );
        write.insert_reread(
            &mut read,
            &path,
            e.device,
            e.inode,
            e.mtime_ns,
            e.ctime_ns,
            e.size,
            e.chunk_refs.clone(),
        );
        entries.insert(hash_path(&path), e);
    }
    write.absorb_read_sections(&mut read);
    write.finalize_sections(anchor_m);
    for (key, section) in write.take_active_sections() {
        assert_eq!(section.overlay.len(), 10);
        assert_eq!(section.base.len(), 45);
        cache.merge_section(&key, section);
    }
    model.insert("/m".into(), (anchor_m, entries));
    (cache, model)
}

/// The view of a section through its entries, for comparison with a
/// model.
fn model_of(cache: &FileCache) -> Vec<(String, SnapshotId, SectionView)> {
    cache
        .sections
        .iter()
        .map(|(root, s)| {
            (
                root.clone(),
                s.anchor_snapshot_id,
                section_view(cache, root).unwrap(),
            )
        })
        .collect()
}

fn view_of_model(model: &Model) -> Vec<(String, SnapshotId, SectionView)> {
    model
        .iter()
        .map(|(root, (anchor, entries))| {
            let view = entries
                .iter()
                .map(|(k, e)| {
                    let fields = (
                        e.device,
                        e.inode,
                        e.mtime_ns,
                        e.ctime_ns,
                        e.size,
                        e.chunk_refs.as_slice().to_vec(),
                    );
                    (*k, fields)
                })
                .collect();
            (root.clone(), *anchor, view)
        })
        .collect()
}

#[test]
fn section_encoding_matches_sorted_derive() {
    let (cache, model) = mixed_cache();
    assert_eq!(model_of(&cache), view_of_model(&model));
    assert_same_encoding(&cache, &model);
    // And so does the cache decoded from those bytes.
    let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&cache)).unwrap();
    assert_eq!(model_of(&decoded), view_of_model(&model));
    assert_same_encoding(&decoded, &model);
}

#[test]
fn unsorted_old_file_is_sorted_on_load() {
    /// What earlier binaries wrote: each section's map in hash-map order.
    #[derive(Serialize)]
    #[serde(rename = "CacheSection")]
    struct HashMapSection {
        anchor_snapshot_id: SnapshotId,
        entries: HashMap<PathHash, FileCacheEntry>,
    }
    #[derive(Serialize)]
    #[serde(rename = "FileCache")]
    struct HashMapCache {
        sections: BTreeMap<String, HashMapSection>,
    }

    let (_, model) = mixed_cache();
    let old = (0..20)
        .map(|_| HashMapCache {
            sections: model
                .iter()
                .map(|(root, (anchor, entries))| {
                    let entries: HashMap<PathHash, FileCacheEntry> =
                        entries.iter().map(|(k, e)| (*k, e.clone())).collect();
                    let section = HashMapSection {
                        anchor_snapshot_id: *anchor,
                        entries,
                    };
                    (root.clone(), section)
                })
                .collect(),
        })
        .find(|old| old.sections.values().all(|s| !s.entries.keys().is_sorted()))
        .expect("a hash-map order that is not sorted");
    let mut plaintext = vec![FORMAT_VERSION_BYTE];
    crate::compress::compress_stream_zstd(&mut plaintext, 3, |enc| {
        rmp_serde::encode::write(enc, &old)?;
        Ok(())
    })
    .unwrap();
    let mut decoded = FileCache::decode_from_plaintext(&plaintext).unwrap();
    assert_eq!(model_of(&decoded), view_of_model(&model));
    assert!(decoded.sections.values().all(|s| s.overlay.is_empty()));
    assert_same_encoding(&decoded, &model);
    decoded.activate_for_walk_roots(&roots(&["/m"]));
    let e = &model["/m"].1[&hash_path("/m/new3")];
    assert_eq!(
        refs_of(decoded.lookup("/m/new3", e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)),
        Some(e.chunk_refs.as_slice().to_vec())
    );
}

#[test]
fn duplicate_path_hash_is_malformed() {
    let section_bytes = |keys: &[&str]| {
        let mut msgpack = Vec::new();
        // FileCache [ {"/a": CacheSection [anchor, {entries}]} ]
        rmp::encode::write_array_len(&mut msgpack, 1).unwrap();
        rmp::encode::write_map_len(&mut msgpack, 1).unwrap();
        rmp::encode::write_str(&mut msgpack, "/a").unwrap();
        rmp::encode::write_array_len(&mut msgpack, 2).unwrap();
        msgpack.extend(rmp_serde::to_vec(&SnapshotId::from_bytes([1; 32])).unwrap());
        rmp::encode::write_map_len(&mut msgpack, keys.len() as u32).unwrap();
        for (i, path) in keys.iter().enumerate() {
            msgpack.extend(rmp_serde::to_vec(&hash_path(path)).unwrap());
            let e = entry_with(i as u64, single(i as u8));
            msgpack.extend(rmp_serde::to_vec(&e).unwrap());
        }
        let mut blob = vec![FORMAT_VERSION_BYTE];
        crate::compress::compress_stream_zstd(&mut blob, 3, |enc| {
            std::io::Write::write_all(enc, &msgpack)?;
            Ok(())
        })
        .unwrap();
        blob
    };
    // The hand-written layout decodes with distinct keys ...
    match FileCache::decode_from_plaintext_outcome(&section_bytes(&["/a/x", "/a/y"])) {
        CacheDecode::Loaded(cache) => assert_eq!(cache.section_len("/a"), 2),
        _ => panic!("distinct keys must load"),
    }
    // ... and is malformed with a repeated one, adjacent or not.
    for keys in [&["/a/x", "/a/x"][..], &["/a/x", "/a/y", "/a/x"]] {
        assert!(matches!(
            FileCache::decode_from_plaintext_outcome(&section_bytes(keys)),
            CacheDecode::Malformed { .. }
        ));
    }
}

#[test]
fn reread_writes_over_the_dense_base() {
    // Paths f0..f6 with chunk shapes; the re-reads move them through
    // single -> many, many -> single, many -> many, single -> none,
    // many -> none and none -> many; f6 is an unchanged hit and f7 is
    // not walked.
    let before = [
        single(1),
        many(&[2, 3]),
        many(&[4, 5]),
        single(6),
        many(&[7, 8]),
        many(&[]),
        single(9),
        many(&[10, 11]),
    ];
    let after = [
        many(&[20, 21]),
        single(22),
        many(&[23, 24, 25]),
        many(&[]),
        many(&[]),
        many(&[26, 27]),
    ];
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/a"]), &[0]);
    for (i, shape) in before.iter().enumerate() {
        insert_entry(
            &mut read,
            &format!("/a/f{i}"),
            &entry_with(i as u64, shape.clone()),
        );
    }
    read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
    let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
    read.activate_for_walk_roots(&roots(&["/a"]));
    assert_eq!(read.sections["/a"].base.len(), 8);
    // f1, f2, f4 and f7 use the side list.
    assert_eq!(read.sections["/a"].base.side_len(), 4);

    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a"]), &[8]);
    let reread = |i: usize, shape: &CachedChunks| {
        let mut e = entry_with(i as u64, shape.clone());
        e.mtime_ns += 1;
        e
    };
    for (i, shape) in after.iter().enumerate() {
        let e = reread(i, shape);
        write.insert_reread(
            &mut read,
            &format!("/a/f{i}"),
            e.device,
            e.inode,
            e.mtime_ns,
            e.ctime_ns,
            e.size,
            e.chunk_refs.clone(),
        );
    }
    let (refs, hit) = read.lookup_retainable("/a/f6", 1, 6, 6, 6, 600).unwrap();
    write.insert_cache_hit("/a/f6", Some(hit), 1, 6, 6, 6, 600, refs);
    let new = entry_with(99, many(&[30, 31]));
    write.insert_reread(
        &mut read,
        "/a/new",
        new.device,
        new.inode,
        new.mtime_ns,
        new.ctime_ns,
        new.size,
        new.chunk_refs.clone(),
    );

    // The base took the re-reads in place; only the new path went to
    // the write overlay.
    assert_eq!(read.sections["/a"].base.len(), 8);
    assert!(read.sections["/a"].overlay.is_empty());
    assert_eq!(write.sections["/a"].overlay.len(), 1);
    assert!(write.sections["/a"].base.is_empty());
    for (i, shape) in after.iter().enumerate() {
        let e = reread(i, shape);
        let path = format!("/a/f{i}");
        assert_eq!(
            refs_of(read.lookup(&path, e.device, e.inode, e.mtime_ns, e.ctime_ns, e.size)),
            Some(shape.as_slice().to_vec()),
            "{path}"
        );
        assert!(
            read.lookup(&path, 1, i as u64, i as i64, i as i64, i as u64 * 100)
                .is_none()
        );
    }

    assert_eq!(write.absorb_read_sections(&mut read), 7);
    let section = &write.sections["/a"];
    assert_eq!(section.base.len(), 7);
    assert_eq!(section.overlay.len(), 1);
    // The kept lists: f0, f2 and f5 (re-read to many). The lists of
    // f1 and f4 (re-read to single or none) and of f7 (dropped) are gone.
    assert_eq!(section.base.side_len(), 3);
    assert!(!section_has(&write, "/a", "/a/f7"));

    let check = |cache: &FileCache| {
        for (i, shape) in after.iter().enumerate() {
            let e = section_entry(cache, "/a", &format!("/a/f{i}")).unwrap();
            assert_eq!(e.mtime_ns, i as i64 + 1);
            assert_eq!(e.chunk_refs.as_slice(), shape.as_slice());
        }
        let e = section_entry(cache, "/a", "/a/f6").unwrap();
        assert_eq!(e.chunk_refs.as_slice(), before[6].as_slice());
        let e = section_entry(cache, "/a", "/a/new").unwrap();
        assert_eq!(e.chunk_refs.as_slice(), new.chunk_refs.as_slice());
        assert_eq!(cache.section_len("/a"), 8);
    };
    check(&write);
    write.finalize_sections(SnapshotId::from_bytes([0x02; 32]));
    let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&write)).unwrap();
    check(&decoded);
    assert_eq!(decoded.sections["/a"].base.len(), 8);
}

#[test]
fn later_insert_drops_the_base_copy() {
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/a"]), &[0]);
    insert_entry(&mut read, "/a/p", &entry_with(1, single(1)));
    insert_entry(&mut read, "/a/q", &entry_with(2, many(&[2, 3])));
    read.finalize_sections(SnapshotId::from_bytes([0x01; 32]));
    let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
    read.activate_for_walk_roots(&roots(&["/a"]));

    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a"]), &[2]);
    for (path, n) in [("/a/p", 1u64), ("/a/q", 2)] {
        let (refs, hit) = read
            .lookup_retainable(path, 1, n, n as i64, n as i64, n * 100)
            .unwrap();
        write.insert_cache_hit(path, Some(hit), 1, n, n as i64, n as i64, n * 100, refs);
    }
    // A later insert of the same path (overlapping walk, say) wins.
    let other = entry_with(7, many(&[8, 9]));
    insert_entry(&mut write, "/a/p", &other);

    // q was kept; p counts as inserted.
    assert_eq!(write.absorb_read_sections(&mut read), 1);
    let section = &write.sections["/a"];
    assert_eq!(section.base.len(), 1);
    assert!(section.base.find(&hash_path("/a/p")).is_none());
    assert_eq!(section.overlay.len(), 1);
    assert_eq!(write.section_len("/a"), 2);
    let check = |cache: &FileCache| {
        let p = section_entry(cache, "/a", "/a/p").unwrap();
        assert_eq!(
            (p.inode, p.chunk_refs.as_slice()),
            (7, other.chunk_refs.as_slice())
        );
        let q = section_entry(cache, "/a", "/a/q").unwrap();
        assert_eq!(q.chunk_refs.as_slice(), many(&[2, 3]).as_slice());
    };
    check(&write);
    let decoded = FileCache::decode_from_plaintext(&encode_plaintext_v2(&write)).unwrap();
    assert_eq!(decoded.section_len("/a"), 2);
    check(&decoded);
}
