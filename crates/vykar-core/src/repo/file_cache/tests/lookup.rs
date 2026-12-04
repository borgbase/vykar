use super::*;

#[test]
fn section_based_insert_and_lookup() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
    assert!(result.is_some());
    assert_eq!(result.unwrap().len(), 1);
}

#[test]
fn lookup_requires_active_section() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    // Activate a different path — should not find the entry.
    assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
    let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
    assert!(result.is_none());

    // Switch back — should find it again.
    assert!(cache.activate_for_walk_roots(&roots(&["/tmp"])));
    let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096);
    assert!(result.is_some());
}

#[test]
fn lookup_miss_wrong_path() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/other.txt", 1, 1000, 1234567890, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_miss_changed_mtime() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 1, 1000, 9999999999, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_miss_changed_ctime() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 9999999999, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_miss_changed_size() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 8192);
    assert!(result.is_none());
}

#[test]
fn lookup_miss_changed_inode() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 1, 2000, 1234567890, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_miss_changed_device() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup("/tmp/test.txt", 2, 1000, 1234567890, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_ignores_ctime() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    // (device, inode, mtime, size) match — ctime difference must be
    // ignored, since SF_DATALESS toggles bump ctime.
    let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 4096);
    assert!(result.is_some());
    assert_eq!(result.unwrap().len(), 1);
}

#[test]
fn lookup_dataless_miss_changed_size() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 8192);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_miss_changed_mtime() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 9999999999, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_miss_changed_inode() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    // Inode change must miss — the placeholder is a different on-disk
    // inode even if path/size/mtime collide.
    let result = cache.lookup_dataless("/tmp/test.txt", 1, 2000, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_miss_changed_device() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    // Device change must miss — same inode number on a different device
    // is a different file.
    let result = cache.lookup_dataless("/tmp/test.txt", 2, 1000, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_miss_unknown_path() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    let result = cache.lookup_dataless("/tmp/other.txt", 1, 1000, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn lookup_dataless_miss_no_active_section() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );

    // Activating an unrelated path leaves no section matching /tmp.
    assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
    let result = cache.lookup_dataless("/tmp/test.txt", 1, 1000, 1234567890, 4096);
    assert!(result.is_none());
}

#[test]
fn insert_overwrites_existing() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        1234567890,
        1234567890,
        4096,
        sample_chunk_refs(),
    );
    cache.insert(
        "/tmp/test.txt",
        1,
        1000,
        9999999999,
        9999999999,
        8192,
        CachedChunks::from_vec(Vec::new()),
    );

    assert_eq!(cache.len(), 1);
    assert!(
        cache
            .lookup("/tmp/test.txt", 1, 1000, 1234567890, 1234567890, 4096)
            .is_none()
    );
    assert!(
        cache
            .lookup("/tmp/test.txt", 1, 1000, 9999999999, 9999999999, 8192)
            .is_some()
    );
}

#[test]
fn empty_cache() {
    let cache = FileCache::new();
    assert!(cache.is_empty());
    assert_eq!(cache.len(), 0);
}

#[test]
fn independent_sections() {
    let mut cache = FileCache::new();

    cache.begin_sections(&roots(&["/a"]), &[0]);
    cache.insert("/a/file.txt", 1, 100, 111, 111, 4096, sample_chunk_refs());

    cache.begin_sections(&roots(&["/b"]), &[0]);
    cache.insert("/b/file.txt", 1, 200, 222, 222, 8192, sample_chunk_refs());

    // Looking up in /b should not find /a's entry.
    assert!(
        cache
            .lookup("/a/file.txt", 1, 100, 111, 111, 4096)
            .is_none()
    );
    assert!(
        cache
            .lookup("/b/file.txt", 1, 200, 222, 222, 8192)
            .is_some()
    );

    // Switch to /a.
    assert!(cache.activate_for_walk_roots(&roots(&["/a"])));
    assert!(
        cache
            .lookup("/a/file.txt", 1, 100, 111, 111, 4096)
            .is_some()
    );
    assert!(
        cache
            .lookup("/b/file.txt", 1, 200, 222, 222, 8192)
            .is_none()
    );

    assert_eq!(cache.len(), 2);
}

#[test]
fn invalidate_missing_snapshots() {
    let mut cache = FileCache::new();
    let id_a = SnapshotId::from_bytes([0xAA; 32]);
    let id_b = SnapshotId::from_bytes([0xBB; 32]);

    let key_a = "/a".to_string();
    let key_b = "/b".to_string();
    cache
        .sections
        .insert(key_a.clone(), CacheSection::new_empty(id_a));
    cache
        .sections
        .insert(key_b.clone(), CacheSection::new_empty(id_b));

    // Only id_a exists — id_b's section should be invalidated.
    let removed = cache.invalidate_missing_snapshots(&|id| *id == id_a);
    assert_eq!(removed, vec![id_b]);
    assert!(cache.sections.contains_key(&key_a));
    assert!(!cache.sections.contains_key(&key_b));
}

#[test]
fn activate_for_walk_roots_finds_sections() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data", "/config"]), &[0, 0]);
    cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

    // Both paths activate.
    assert!(cache.activate_for_walk_roots(&roots(&["/data", "/config"])));
    // Subset activates (all requested roots found).
    assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
    // Superset returns false (not all found), but partial activation works.
    assert!(!cache.activate_for_walk_roots(&roots(&["/data", "/config", "/other"])));
    // Unrelated paths do not match.
    assert!(!cache.activate_for_walk_roots(&roots(&["/other"])));
}

#[test]
fn activate_for_walk_roots_is_label_independent() {
    // Sections are keyed by canonicalized paths, not label.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data"]), &[0]);
    cache.insert("/data/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x22; 32]));

    // Activate by the same path (regardless of what label was used).
    assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
    assert!(cache.lookup("/data/a.txt", 1, 1, 1, 1, 100).is_some());
}

#[test]
fn merge_section_replaces_only_target() {
    let mut cache = FileCache::new();
    let id_a = SnapshotId::from_bytes([0xAA; 32]);
    let id_b = SnapshotId::from_bytes([0xBB; 32]);

    let key_a = "/a".to_string();
    let key_b = "/b".to_string();
    cache
        .sections
        .insert(key_a.clone(), CacheSection::new_empty(id_a));

    let new_section = CacheSection::new_empty(id_b);
    cache.merge_section(&key_b, new_section);

    assert_eq!(cache.sections.len(), 2);
    assert!(cache.sections.contains_key(&key_a));
    assert!(cache.sections.contains_key(&key_b));
}

#[test]
fn merge_section_overwrites_same_paths() {
    let mut cache = FileCache::new();
    let id_old = SnapshotId::from_bytes([0xAA; 32]);
    let id_new = SnapshotId::from_bytes([0xBB; 32]);
    let key = "/data".to_string();

    cache
        .sections
        .insert(key.clone(), CacheSection::new_empty(id_old));

    let new_section = CacheSection::new_empty(id_new);
    cache.merge_section(&key, new_section);

    // Only one section — natural key overwrite, no duplicates.
    assert_eq!(cache.sections.len(), 1);
    assert_eq!(cache.sections[&key].anchor_snapshot_id, id_new);
}

#[test]
fn take_active_sections() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/src"]), &[0]);
    cache.insert("/src/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x42; 32]));

    let taken = cache.take_active_sections();
    assert_eq!(taken.len(), 1);
    let (key, section) = &taken[0];
    assert_eq!(key, "/src");
    assert_eq!(section.len(), 1);
    assert_eq!(
        section.anchor_snapshot_id,
        SnapshotId::from_bytes([0x42; 32])
    );
    assert!(cache.sections.is_empty());
}

#[test]
fn absorb_moves_only_the_backed_up_roots_out_of_the_read_cache() {
    // Read cache with sections /a, /b; this run backs up /a and /new.
    // Built by `insert`, so its entries are in the overlay: this covers
    // `merge_retained`'s loaded-overlay branch. A loaded section from
    // disk (base only) is covered by `reread_writes_over_the_dense_base`,
    // `later_insert_drops_the_base_copy` and the decoded variant of
    // `retained_hits_match_reinsert_randomized`.
    let mut read = FileCache::new();
    read.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    read.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    read.insert("/a/g.txt", 1, 2, 2, 2, 100, sample_chunk_refs());
    read.insert("/b/h.txt", 1, 3, 3, 3, 200, sample_chunk_refs());
    read.finalize_sections(SnapshotId::from_bytes([0x42; 32]));
    read.activate_for_walk_roots(&roots(&["/a", "/new"]));

    let mut write = FileCache::new();
    write.begin_sections(&roots(&["/a", "/new"]), &[2, 0]);
    let (chunks, hit) = read
        .lookup_retainable("/a/f.txt", 1, 1, 1, 1, 100)
        .expect("unchanged file hits");
    write.insert_cache_hit("/a/f.txt", Some(hit), 1, 1, 1, 1, 100, chunks);
    // The hit is only recorded, not copied.
    assert_eq!(write.section_len("/a"), 0);
    write.insert("/new/n.txt", 1, 9, 9, 9, 10, sample_chunk_refs());

    assert_eq!(write.absorb_read_sections(&mut read), 1);
    // /a/g.txt was not walked (deleted): gone. /a/f.txt carried over.
    assert_eq!(write.section_len("/a"), 1);
    assert!(section_has(&write, "/a", "/a/f.txt"));
    assert_eq!(write.section_len("/new"), 1);
    // Read cache: /a moved out, /b (not part of this run) kept, lookups off.
    assert!(!read.sections.contains_key("/a"));
    assert_eq!(read.section_len("/b"), 1);
    assert!(read.lookup("/b/h.txt", 1, 3, 3, 3, 200).is_none());

    write.finalize_sections(SnapshotId::from_bytes([0x43; 32]));
    let taken = write.take_active_sections();
    assert_eq!(taken.len(), 2);
    assert!(
        taken
            .iter()
            .all(|(_, s)| s.anchor_snapshot_id == SnapshotId::from_bytes([0x43; 32]))
    );
}

#[test]
fn take_active_sections_multi() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x42; 32]));

    let taken = cache.take_active_sections();
    assert_eq!(taken.len(), 2);
    assert!(cache.sections.is_empty());
}

#[test]
fn contains_checks_active_section() {
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/tmp"]), &[0]);
    cache.insert("/tmp/a.txt", 1, 1, 1, 1, 100, sample_chunk_refs());

    assert!(cache.contains("/tmp/a.txt"));
    assert!(!cache.contains("/tmp/b.txt"));
}

// ── Per-path section tests ──────────────────────────────────────────

#[test]
fn add_path_preserves_existing_sections() {
    // Build cache with ["/a", "/b"], persist, then activate with ["/a", "/b", "/c"].
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

    // Simulate persistence round-trip.
    let plaintext = encode_plaintext_v2(&cache);
    let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

    // Activate with a superset: /a and /b should activate, /c should not.
    let all_found = cache.activate_for_walk_roots(&roots(&["/a", "/b", "/c"]));
    assert!(!all_found, "not all found because /c is new");

    // /a and /b lookups still work.
    assert!(cache.lookup("/a/f.txt", 1, 1, 1, 1, 100).is_some());
    assert!(cache.lookup("/b/g.txt", 1, 2, 2, 2, 200).is_some());
    // /c has no section — lookups return None.
    assert!(cache.lookup("/c/h.txt", 1, 3, 3, 3, 300).is_none());
}

#[test]
fn remove_path_leaves_remaining_sections() {
    // Build cache with ["/a", "/b"], persist, then activate with ["/a"] only.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/a", "/b"]), &[0, 0]);
    cache.insert("/a/f.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.insert("/b/g.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

    let plaintext = encode_plaintext_v2(&cache);
    let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

    // Activate with subset ["/a"].
    let all_found = cache.activate_for_walk_roots(&roots(&["/a"]));
    assert!(all_found, "all requested roots found");

    // /a lookups work.
    assert!(cache.lookup("/a/f.txt", 1, 1, 1, 1, 100).is_some());
    // /b is not active — lookups miss (but section still in persistent cache).
    assert!(cache.lookup("/b/g.txt", 1, 2, 2, 2, 200).is_none());
    assert_eq!(
        cache.sections.len(),
        2,
        "/b section still in persistent cache"
    );
}

#[test]
fn longest_prefix_match_routing() {
    // Active keys ["/data", "/data/sub"]. Lookup routes to longest match.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);

    let refs_a = CachedChunks::Single(CachedChunkRef {
        id: ChunkId::from_bytes([0xAA; 32]),
        size: 100,
    });
    let refs_b = CachedChunks::Single(CachedChunkRef {
        id: ChunkId::from_bytes([0xBB; 32]),
        size: 200,
    });

    cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, refs_a.clone());
    cache.insert("/data/other.txt", 1, 2, 2, 2, 200, refs_b.clone());

    // Lookup routes to longest-prefix section.
    let hit = cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).unwrap();
    assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));
    let hit = cache.lookup("/data/other.txt", 1, 2, 2, 2, 200).unwrap();
    assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xBB; 32]));

    // Insert wrote to ALL matching sections, so /data/sub/foo.txt is also
    // in the /data section. Verify by switching to /data only.
    assert!(cache.activate_for_walk_roots(&roots(&["/data"])));
    let hit = cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).unwrap();
    assert_eq!(hit.as_slice()[0].id, ChunkId::from_bytes([0xAA; 32]));
}

#[test]
fn overlapping_roots_remove_specific() {
    // Build cache with ["/data", "/data/sub"], persist, then activate
    // with just ["/data"]. Files under /data/sub/ should still be found
    // in the /data section.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data", "/data/sub"]), &[0, 0]);
    cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.insert("/data/sub/bar.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
    cache.insert("/data/top.txt", 1, 3, 3, 3, 300, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

    // Persistence round-trip.
    let plaintext = encode_plaintext_v2(&cache);
    let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

    // Activate with just /data (removed /data/sub from config).
    assert!(cache.activate_for_walk_roots(&roots(&["/data"])));

    // All files still hit via the /data section.
    assert!(cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).is_some());
    assert!(cache.lookup("/data/sub/bar.txt", 1, 2, 2, 2, 200).is_some());
    assert!(cache.lookup("/data/top.txt", 1, 3, 3, 3, 300).is_some());
}

#[test]
fn overlapping_roots_add_specific() {
    // Build cache with ["/data"] only, persist, then activate with
    // ["/data", "/data/sub"]. Files under /data/sub/ should still hit
    // via the /data section (partial activation — /data/sub is new).
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data"]), &[0]);
    cache.insert("/data/sub/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());
    cache.insert("/data/top.txt", 1, 2, 2, 2, 200, sample_chunk_refs());
    cache.finalize_sections(SnapshotId::from_bytes([0x11; 32]));

    let plaintext = encode_plaintext_v2(&cache);
    let mut cache = FileCache::decode_from_plaintext(&plaintext).unwrap();

    // Activate with superset ["/data", "/data/sub"].
    // Returns false because /data/sub section doesn't exist.
    let all_found = cache.activate_for_walk_roots(&roots(&["/data", "/data/sub"]));
    assert!(!all_found);

    // /data is partially activated; lookups for /data/sub/foo.txt still
    // route to /data (the only active key) and hit.
    assert!(cache.lookup("/data/sub/foo.txt", 1, 1, 1, 1, 100).is_some());
    assert!(cache.lookup("/data/top.txt", 1, 2, 2, 2, 200).is_some());
}

#[test]
fn root_source_matches_all() {
    // Active key ["/"] — should match any absolute path.
    let mut cache = FileCache::new();
    // Root path: basename is "", use "/" as walk_root.
    cache.begin_sections(&roots(&["/"]), &[0]);
    cache.insert("/etc/foo.txt", 1, 1, 1, 1, 100, sample_chunk_refs());

    assert!(cache.lookup("/etc/foo.txt", 1, 1, 1, 1, 100).is_some());
    assert!(cache.lookup("/var/bar.txt", 1, 1, 1, 1, 100).is_none());
}

#[test]
fn begin_sections_applies_capacity_hints() {
    // The hint pre-sizes each root's retained-hit list; the entry map,
    // which holds only misses, starts empty.
    let mut cache = FileCache::new();
    cache.begin_sections(&roots(&["/data", "/data/sub"]), &[100, 50]);

    assert!(cache.retained_hits["/data"].hashes.capacity() >= 100);
    assert!(cache.retained_hits["/data/sub"].hashes.capacity() >= 50);
    assert_eq!(cache.sections["/data"].overlay.capacity(), 0);

    // Zero hint produces no allocation (same as cold start).
    let mut cache2 = FileCache::new();
    cache2.begin_sections(&roots(&["/x"]), &[0]);
    assert_eq!(cache2.sections["/x"].overlay.capacity(), 0);
    assert_eq!(cache2.retained_hits["/x"].hashes.capacity(), 0);
}
