use super::*;

fn random_refs(rng: &mut Rng) -> CachedChunks {
    let n = 1 + rng.below(3) as usize;
    CachedChunks::from_vec(
        (0..n)
            .map(|_| {
                let mut id = [0u8; 32];
                id[..8].copy_from_slice(&rng.next().to_le_bytes());
                CachedChunkRef {
                    id: ChunkId::from_bytes(id),
                    size: rng.below(1 << 20) as u32,
                }
            })
            .collect(),
    )
}

/// One file's metadata as the walk sees it.
#[derive(Clone)]
struct Meta {
    device: u64,
    inode: u64,
    mtime_ns: i64,
    ctime_ns: i64,
    size: u64,
}

/// The metadata of the read cache's entry for `path` as its lookups
/// see it now (`insert_reread` may have written over the loaded one).
fn read_meta(read: &FileCache, path: &str) -> Option<Meta> {
    let key = read.find_section_key(path)?;
    let section = read.sections.get(key)?;
    let e = section.meta_of(&section.slot(&hash_path(path))?);
    Some(Meta {
        device: e.device,
        inode: e.inode,
        mtime_ns: e.mtime_ns,
        ctime_ns: e.ctime_ns,
        size: e.size,
    })
}

/// Where the entries of the read cache in
/// [`check_retained_matches_reinsert`] live.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReadShape {
    /// Built in memory by `insert`: overlay only.
    Built,
    /// Round-tripped through the encoding: base only, as in a backup.
    Decoded,
    /// Decoded, then inserted into: both a base and an overlay, the
    /// shape `merge_section` can leave on a handle that runs a second
    /// backup.
    DecodedWithOverlay,
}

/// Feed one randomized backup walk over a loaded cache through both the
/// previous code path (every walked file, hit or not, `insert`ed into a
/// fresh write cache; loaded sections dropped afterwards) and the
/// retained-hit path (`insert_cache_hit` and `insert_reread` +
/// `absorb_read_sections`). The sections must be identical field by
/// field for every root.
///
/// `shape` picks where the read cache's entries live (see [`ReadShape`]).
fn check_retained_matches_reinsert(
    seed: u64,
    read_roots: &[&str],
    walk_roots: &[&str],
    shape: ReadShape,
) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let walk_roots = roots(walk_roots);
    // Paths under each walk root (overlapping roots share some).
    let mut paths: Vec<String> = Vec::new();
    for (r, root) in walk_roots.iter().enumerate() {
        let root = root.trim_end_matches('/');
        for i in 0..40 {
            paths.push(format!("{root}/f{r}_{i}"));
        }
    }
    paths.sort();
    paths.dedup();

    // Loaded cache: a section per `read_roots`, plus one for a root this
    // run does not back up.
    let mut all_read_roots = roots(read_roots);
    all_read_roots.push("/other".into());
    let mut read = FileCache::new();
    read.begin_sections(&all_read_roots, &vec![0; all_read_roots.len()]);
    for path in &paths {
        let p = Path::new(path);
        if !read.active_keys.iter().any(|k| p.starts_with(k)) || rng.below(5) == 0 {
            continue; // no loaded entry: a new file
        }
        let m = Meta {
            device: 1 + rng.below(2),
            inode: rng.next(),
            mtime_ns: rng.next() as i64,
            ctime_ns: rng.next() as i64,
            size: 1 + rng.below(1 << 30),
        };
        let refs = random_refs(&mut rng);
        read.insert(
            path, m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size, refs,
        );
    }
    read.insert("/other/x", 1, 1, 1, 1, 1, sample_chunk_refs());
    read.finalize_sections(SnapshotId::from_bytes([0x10; 32]));
    // Round-trip so the read cache is a loaded one, as in a backup.
    if shape != ReadShape::Built {
        read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        assert!(read.sections.values().all(|s| s.overlay.is_empty()));
    }
    if shape == ReadShape::DecodedWithOverlay {
        // Insert into the loaded sections, as a second backup on the
        // same handle does after `merge_section`: a loaded path is
        // written over in the base, a new path (walked or not) goes to
        // the overlay.
        read.activate_for_walk_roots(&all_read_roots);
        let extra: Vec<String> = all_read_roots
            .iter()
            .flat_map(|root| {
                let root = root.trim_end_matches('/');
                (0..5).map(move |i| format!("{root}/extra{i}"))
            })
            .collect();
        for path in paths.iter().chain(&extra) {
            let p = Path::new(path);
            if !read.active_keys.iter().any(|k| p.starts_with(k)) || rng.below(3) != 0 {
                continue;
            }
            let refs = random_refs(&mut rng);
            let (d, i, mt, ct) = (1 + rng.below(2), rng.next(), rng.next() as i64, 0);
            read.insert(path, d, i, mt, ct, 1 + rng.below(1 << 30), refs);
        }
        for (key, s) in &read.sections {
            if key != "/other" {
                assert!(
                    !s.base.is_empty() && !s.overlay.is_empty(),
                    "seed {seed}: {key}"
                );
            }
        }
    }
    read.activate_for_walk_roots(&walk_roots);
    let other_before = section_view(&read, "/other");

    let hints: Vec<usize> = walk_roots.iter().map(|r| read.section_len(r)).collect();
    let mut old = FileCache::new();
    old.begin_sections(&walk_roots, &hints);
    let mut new = FileCache::new();
    new.begin_sections(&walk_roots, &hints);

    // Arbitrary walk order; a few paths are visited twice to pin
    // last-write-wins between hits and inserts.
    let mut events: Vec<String> = paths.clone();
    for _ in 0..8 {
        let i = rng.below(paths.len() as u64) as usize;
        events.push(paths[i].clone());
    }
    for i in (1..events.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        events.swap(i, j);
    }

    for path in &events {
        let loaded = read_meta(&read, path);
        match rng.below(8) {
            // Deleted, excluded or skipped (soft error, drift): no insert.
            0 => continue,
            // Changed: one field the lookup compares differs, or new.
            1 | 2 => {
                let mut m = loaded.unwrap_or(Meta {
                    device: 1,
                    inode: rng.next(),
                    mtime_ns: 0,
                    ctime_ns: 0,
                    size: 1,
                });
                match rng.below(5) {
                    0 => m.device += 1,
                    1 => m.inode = m.inode.wrapping_add(1),
                    2 => m.mtime_ns = m.mtime_ns.wrapping_add(1),
                    3 => m.ctime_ns = m.ctime_ns.wrapping_add(1),
                    _ => m.size += 1,
                }
                assert!(
                    read.lookup_retainable(path, m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size)
                        .is_none()
                );
                let refs = random_refs(&mut rng);
                let (d, i, mt, ct, sz) = (m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size);
                old.insert(path, d, i, mt, ct, sz, refs.clone());
                new.insert_reread(&mut read, path, d, i, mt, ct, sz, refs);
            }
            // A hit not taken from the read cache (parent reuse, or a
            // dataless lookup with a fresh ctime): no token.
            3 => {
                let m = loaded.unwrap_or(Meta {
                    device: 2,
                    inode: 5,
                    mtime_ns: 6,
                    ctime_ns: 7,
                    size: 8,
                });
                let ct = m.ctime_ns.wrapping_add(rng.below(2) as i64);
                let refs = random_refs(&mut rng);
                let (d, i, mt, sz) = (m.device, m.inode, m.mtime_ns, m.size);
                old.insert(path, d, i, mt, ct, sz, refs.clone());
                new.insert_cache_hit(path, None, d, i, mt, ct, sz, refs);
            }
            // Unchanged: an exact read-cache hit, when there is an entry.
            _ => {
                let Some(m) = loaded else { continue };
                let (d, i, mt, ct, sz) = (m.device, m.inode, m.mtime_ns, m.ctime_ns, m.size);
                let (refs, hit) = read
                    .lookup_retainable(path, d, i, mt, ct, sz)
                    .expect("unchanged file must hit");
                old.insert(path, d, i, mt, ct, sz, refs.clone());
                new.insert_cache_hit(path, Some(hit), d, i, mt, ct, sz, refs);
            }
        }
    }

    new.absorb_read_sections(&mut read);
    for root in &walk_roots {
        assert_eq!(
            section_view(&new, root),
            section_view(&old, root),
            "seed {seed}, roots {walk_roots:?}: section {root} differs"
        );
        assert!(
            !read.sections.contains_key(root),
            "seed {seed}: {root} kept"
        );
    }
    assert_eq!(section_view(&read, "/other"), other_before);
    let anchor = SnapshotId::from_bytes([0x77; 32]);
    old.finalize_sections(anchor);
    new.finalize_sections(anchor);
    let old_taken = old.take_active_sections();
    let new_taken = new.take_active_sections();
    assert_eq!(old_taken.len(), new_taken.len());
    for ((ok, os), (nk, ns)) in old_taken.iter().zip(&new_taken) {
        assert_eq!(ok, nk);
        assert_eq!(os.anchor_snapshot_id, ns.anchor_snapshot_id);
    }
}

#[test]
fn retained_hits_match_reinsert_randomized() {
    let layouts: &[(&[&str], &[&str])] = &[
        // Warm cache for every root.
        (&["/a", "/b"], &["/a", "/b"]),
        // Partial activation: /b is new this run.
        (&["/a"], &["/a", "/b"]),
        // Cold start: nothing loaded.
        (&[], &["/a"]),
        // Overlapping roots, loaded for both or only the outer one.
        (&["/data", "/data/sub"], &["/data", "/data/sub"]),
        (&["/data"], &["/data", "/data/sub"]),
        // The same canonical root twice.
        (&["/a"], &["/a", "/a"]),
        // Filesystem root.
        (&["/"], &["/"]),
    ];
    for seed in 1..=60u64 {
        for (read_roots, walk_roots) in layouts {
            for shape in [
                ReadShape::Built,
                ReadShape::Decoded,
                ReadShape::DecodedWithOverlay,
            ] {
                check_retained_matches_reinsert(seed, read_roots, walk_roots, shape);
            }
        }
    }
}

#[test]
fn hit_after_insert_of_same_path_wins() {
    // Both a read cache built in memory (loaded overlay) and one decoded
    // from disk (base).
    for decoded in [false, true] {
        let mut read = FileCache::new();
        read.begin_sections(&roots(&["/a"]), &[0]);
        read.insert("/a/f", 1, 1, 1, 1, 10, sample_chunk_refs());
        if decoded {
            read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
        }
        read.activate_for_walk_roots(&roots(&["/a"]));

        let mut write = FileCache::new();
        write.begin_sections(&roots(&["/a"]), &[1]);
        write.insert("/a/f", 9, 9, 9, 9, 99, sample_chunk_refs());
        let (refs, hit) = read.lookup_retainable("/a/f", 1, 1, 1, 1, 10).unwrap();
        write.insert_cache_hit("/a/f", Some(hit), 1, 1, 1, 1, 10, refs);
        assert_eq!(write.absorb_read_sections(&mut read), 1);
        let e = section_entry(&write, "/a", "/a/f").unwrap();
        assert_eq!((e.device, e.inode, e.size), (1, 1, 10));
        assert_eq!(write.section_len("/a"), 1);
    }
}

/// The read cache here is built by `insert` (loaded overlay); what this
/// pins is the sizing of the write overlay, which does not depend on
/// where the loaded entries are.
#[test]
fn mostly_misses_grow_the_write_map_to_the_loaded_size() {
    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a"]), &[100_000]);
    for i in 0..20_000u64 {
        write.insert(&format!("/a/f{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
    }
    // Reserved in one step instead of doubling up to it.
    assert!(write.sections["/a"].overlay.capacity() >= 100_000);

    // With hits keeping pace, misses stay in a small map.
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/a"]), &[0]);
    for i in 0..2_000u64 {
        read.insert(&format!("/a/h{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
    }
    read.activate_for_walk_roots(&roots(&["/a"]));
    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a"]), &[100_000]);
    for i in 0..2_000u64 {
        let path = format!("/a/h{i}");
        let (refs, hit) = read.lookup_retainable(&path, 1, i, 1, 1, 1).unwrap();
        write.insert_cache_hit(&path, Some(hit), 1, i, 1, 1, 1, refs);
        write.insert(&format!("/a/m{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
    }
    assert!(write.sections["/a"].overlay.capacity() < 100_000);
    assert_eq!(write.absorb_read_sections(&mut read), 2_000);
    assert_eq!(write.section_len("/a"), 4_000);
}

#[test]
fn rereads_write_over_the_loaded_table() {
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/a"]), &[0]);
    for i in 0..20_000u64 {
        read.insert(&format!("/a/f{i}"), 1, i, 1, 1, 1, sample_chunk_refs());
    }
    // Loaded from disk, as in a backup: every entry is in the base.
    let mut read = FileCache::decode_from_plaintext(&encode_plaintext_v2(&read)).unwrap();
    read.activate_for_walk_roots(&roots(&["/a"]));
    let loaded_len = read.sections["/a"].base.len();
    let loaded_capacity = read.sections["/a"].base.capacity();

    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a"]), &[20_000]);
    for i in 0..20_000u64 {
        let path = format!("/a/f{i}");
        assert!(read.lookup(&path, 1, i, 2, 1, 1).is_none(), "mtime changed");
        write.insert_reread(&mut read, &path, 1, i, 2, 1, 1, sample_chunk_refs());
    }
    write.insert_reread(&mut read, "/a/new", 1, 0, 2, 1, 1, sample_chunk_refs());
    // Only the new path went to the write map; the loaded table took
    // the rest in place, without growing.
    assert_eq!(write.sections["/a"].overlay.len(), 1);
    assert!(write.sections["/a"].overlay.capacity() < 20_000);
    assert_eq!(read.sections["/a"].base.len(), loaded_len);
    assert_eq!(read.sections["/a"].base.capacity(), loaded_capacity);
    assert!(read.sections["/a"].overlay.is_empty());
    assert!(read.contains("/a/f7"), "verbose New/Modified still sees it");

    assert_eq!(write.absorb_read_sections(&mut read), 20_000);
    assert_eq!(write.section_len("/a"), 20_001);
    assert!(write.lookup("/a/f7", 1, 7, 2, 1, 1).is_some());
    assert!(write.lookup("/a/f7", 1, 7, 1, 1, 1).is_none());
    assert!(write.lookup("/a/new", 1, 0, 2, 1, 1).is_some());
}

#[test]
fn reread_under_overlapping_roots_inserts() {
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);
    read.insert("/data/sub/f", 1, 1, 1, 1, 1, sample_chunk_refs());
    read.activate_for_walk_roots(&roots(&["/data", "/data/sub"]));

    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/data", "/data/sub"]), &[1, 1]);
    write.insert_reread(&mut read, "/data/sub/f", 1, 1, 2, 1, 1, sample_chunk_refs());
    assert!(
        read.lookup("/data/sub/f", 1, 1, 1, 1, 1).is_some(),
        "loaded entry kept"
    );
    assert_eq!(write.section_len("/data"), 1);
    assert_eq!(write.section_len("/data/sub"), 1);
    assert_eq!(write.absorb_read_sections(&mut read), 0);
    assert!(write.lookup("/data/sub/f", 1, 1, 2, 1, 1).is_some());
}
