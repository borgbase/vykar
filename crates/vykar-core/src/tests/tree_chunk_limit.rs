//! Tree chunks above the 32 MiB file-data limit: one file's chunk-reference
//! list is one listing entry, so a large enough file makes a tree chunk
//! that readers must accept (up to `MAX_TREE_DECOMPRESS_SIZE`) and that the
//! writer refuses beyond that.

use vykar_types::chunk_id::ChunkId;
use vykar_types::error::VykarError;
use vykar_types::pack_id::PackId;

use crate::commands;
use crate::commands::backup::ListingWriter;
use crate::commands::check::{CheckRequest, IntegrityIssue};
use crate::commands::list::{LazyItemStream, for_each_decoded_item, load_snapshot_items};
use crate::compress::Compression;
use crate::repo::control::CancelToken;
use crate::repo::{TreeChunkSource, WriteSessionOptions};
use crate::snapshot::item::{ChunkRef, Item, ItemType};
use crate::snapshot::listing_writer::override_max_tree_chunk_len;

use super::helpers::{make_test_config, open_local_repo, pass, try_backup_single_source};
use super::mark::{Fx, decode_items, encode_items, replace_tree_chunk_with};

type Loc = (ChunkId, PackId, u64, u32);

/// The file-data chunk limit, which tree chunks used to be decoded with.
const DATA_LIMIT: usize = 32 << 20;

/// A plaintext that clears `DATA_LIMIT` by a few percent.
const OVER_DATA_LIMIT: usize = DATA_LIMIT + DATA_LIMIT / 25;

/// xorshift64: reproducible pseudo-random words without a dependency.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn file_item(path: &str, chunks: Vec<ChunkRef>) -> Item {
    Item {
        path: path.into(),
        entry_type: ItemType::RegularFile,
        mode: 0o644,
        uid: 1000,
        gid: 1000,
        user: None,
        group: None,
        mtime: 1_700_000_000_000_000_000,
        atime: None,
        ctime: None,
        size: chunks.iter().map(|c| u64::from(c.size)).sum(),
        chunks,
        link_target: None,
        xattrs: None,
        raw_names: None,
        hardlink: None,
    }
}

/// `n` references with random IDs and sizes of at least 64 KiB (each size
/// field then encodes in 5 bytes): about 45 bytes per reference, and
/// incompressible IDs.
fn random_refs(n: usize) -> Vec<ChunkRef> {
    let mut state = 0x9e37_79b9_7f4a_7c15;
    (0..n)
        .map(|_| {
            let mut id = [0u8; 32];
            for word in id.chunks_mut(8) {
                word.copy_from_slice(&next(&mut state).to_le_bytes());
            }
            let r = next(&mut state);
            ChunkRef {
                id: ChunkId::from_bytes(id),
                size: 65_536 + (r % 4_000_000) as u32,
                csize: 65_536 + ((r >> 32) % 4_000_000) as u32,
            }
        })
        .collect()
}

fn paths_and_refs(items: &[Item]) -> Vec<(String, Vec<ChunkRef>)> {
    items
        .iter()
        .map(|i| (i.path.clone(), i.chunks.clone()))
        .collect()
}

/// A zstd tree chunk above the data limit round-trips through every
/// item-stream reader: the coalesced reader from storage, the same through
/// the tree-chunk cache, and the lazy stream from storage and from the cache.
#[test]
fn zstd_tree_chunk_above_data_limit_round_trips() {
    let item = file_item("big.bin", random_refs(800_000));
    let encoded = rmp_serde::to_vec(&item).unwrap();
    assert!(encoded.len() > OVER_DATA_LIMIT, "{}", encoded.len());

    let fx = Fx::new();
    let mut repo = fx.open();
    let mut ws = repo.begin_write_session(&WriteSessionOptions::default());
    let mut listing =
        ListingWriter::new(repo.crypto().chunk_hasher(), Compression::Zstd { level: 3 });
    listing.push(&repo, &mut ws, &item).unwrap();
    let ptrs = listing.finish(&repo, &mut ws).unwrap().item_ptrs;
    assert_eq!(ptrs.len(), 1);
    crate::testutil::save_and_resume(&mut repo, &mut ws);
    let locs: Vec<Loc> = ptrs
        .iter()
        .map(|id| {
            let e = repo.chunk_index().get(id).unwrap();
            (*id, e.pack_id, e.pack_offset, e.stored_size)
        })
        .collect();
    // Stored compressed (random IDs still leave the sizes and framing).
    assert!((locs[0].3 as usize) < encoded.len(), "{}", locs[0].3);

    let read = |source| {
        let mut out = Vec::new();
        repo.read_tree_chunks_split(
            &locs,
            &mut out,
            &mut Vec::new(),
            &CancelToken::new(),
            source,
        )
        .unwrap();
        out
    };
    assert!(read(TreeChunkSource::Storage) == encoded);
    // The first fills the cache, the second decodes the cached entry.
    assert!(read(TreeChunkSource::CacheFirst) == encoded);
    assert!(read(TreeChunkSource::CacheFirst) == encoded);

    let never = CancelToken::new();
    let expected = paths_and_refs(std::slice::from_ref(&item));
    let mut lazy = LazyItemStream::for_test(&repo, locs.clone(), false, u64::MAX, &never);
    let mut items = Vec::new();
    lazy.for_each_item(|i| {
        items.push(i);
        Ok(())
    })
    .unwrap();
    let same = paths_and_refs(&items) == expected;
    assert!(same, "lazy stream from storage differs");

    let mut cached = LazyItemStream::for_test_with_cache(&repo, locs, false, u64::MAX, &never);
    let mut items = Vec::new();
    cached
        .for_each_item(|i| {
            items.push(i);
            Ok(())
        })
        .unwrap();
    let same = paths_and_refs(&items) == expected;
    assert!(same, "lazy stream from the cache differs");
}

/// A snapshot whose file entry repeats one real chunk reference past the
/// data limit, stored with the default (`auto`) compression: it compresses
/// far below the limit, so only the decompressed size is at stake. The
/// listing, the mark and check (with and without data verification) read it.
#[test]
fn auto_compressed_tree_chunk_above_data_limit_is_readable() {
    let fx = Fx::new();
    let src = fx.src("s");
    std::fs::write(src.join("small.txt"), b"one small file").unwrap();
    fx.backup(&src, "a");
    assert_eq!(fx.item_ptrs("a").len(), 1);

    let mut repeats = 0;
    let mut plain_len = 0;
    let id = replace_tree_chunk_with(&fx, "a", 0, Compression::default(), |plain| {
        let mut items = decode_items(&plain);
        let file = items
            .iter_mut()
            .find(|i| i.entry_type == ItemType::RegularFile)
            .unwrap();
        let one = file.chunks.clone();
        assert_eq!(one.len(), 1);
        let ref_len = rmp_serde::to_vec(&one[0]).unwrap().len();
        repeats = OVER_DATA_LIMIT / ref_len + 1;
        file.chunks = one.iter().cycle().take(repeats).cloned().collect();
        file.size = u64::from(one[0].size) * repeats as u64;
        let chunk = encode_items(&items);
        plain_len = chunk.len();
        chunk
    });
    assert!(plain_len > OVER_DATA_LIMIT, "{plain_len}");
    let repo = fx.open();
    let stored = repo.chunk_index().get(&id).unwrap().stored_size as usize;
    assert!(stored < plain_len / 10, "stored {stored} of {plain_len}");

    let items = load_snapshot_items(&repo, "a", &CancelToken::new()).unwrap();
    let file = items
        .iter()
        .find(|i| i.entry_type == ItemType::RegularFile)
        .unwrap();
    assert_eq!(file.chunks.len(), repeats);
    drop(repo);

    fx.report().unwrap();

    let mut repo = fx.open();
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    for issue in &scan.issues {
        assert!(
            !matches!(
                issue,
                IntegrityIssue::UnreadableSnapshot { .. }
                    | IntegrityIssue::SnapshotReadFailed { .. }
                    | IntegrityIssue::CorruptChunk { .. }
            ),
            "{issue:?}"
        );
    }
    drop(repo);
    for verify_data in [false, true] {
        let result = commands::check::run(
            &fx.config,
            fx.pass,
            &CheckRequest {
                verify_data,
                ..Default::default()
            },
        )
        .unwrap();
        let errors: Vec<String> = result
            .errors
            .iter()
            .map(|e| format!("{}: {}", e.context, e.message))
            .collect();
        assert!(errors.is_empty(), "verify_data {verify_data}: {errors:?}");
        if verify_data {
            assert!(result.chunks_data_verified > 0);
        }
    }
}

/// The writer refuses an entry that makes the open tree chunk larger than
/// its limit, naming the file, its chunk count and the remedy; the limit is
/// read when a writer is created.
#[test]
fn listing_writer_refuses_an_oversized_tree_chunk() {
    let mut repo = crate::testutil::test_repo();
    let mut ws = repo.begin_write_session(&WriteSessionOptions::default());
    let item = file_item("dir/huge.bin", random_refs(8_000));
    let len = rmp_serde::to_vec(&item).unwrap().len();
    // Above the forced cut (128 KiB), so only this entry can trip the check.
    let limit = 256 << 10;
    assert!(len > limit, "{len}");

    let guard = override_max_tree_chunk_len(limit);
    let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
    let err = listing.push(&repo, &mut ws, &item).unwrap_err();
    drop(listing);
    assert!(!err.is_soft_file_error());
    assert!(matches!(err, VykarError::Other(_)), "{err:?}");
    let msg = err.to_string();
    for needle in ["dir/huge.bin", "8000 chunks", "chunker", &limit.to_string()] {
        assert!(msg.contains(needle), "{needle:?} not in {msg}");
    }
    drop(guard);

    let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
    listing.push(&repo, &mut ws, &item).unwrap();
    let ptrs = listing.finish(&repo, &mut ws).unwrap().item_ptrs;
    crate::testutil::save_and_resume(&mut repo, &mut ws);
    let mut out = Vec::new();
    let locs: Vec<Loc> = ptrs
        .iter()
        .map(|id| {
            let e = repo.chunk_index().get(id).unwrap();
            (*id, e.pack_id, e.pack_offset, e.stored_size)
        })
        .collect();
    repo.read_tree_chunks_split(
        &locs,
        &mut out,
        &mut Vec::new(),
        &CancelToken::new(),
        TreeChunkSource::Storage,
    )
    .unwrap();
    let mut decoded = Vec::new();
    for_each_decoded_item(&out, |i| {
        decoded.push(i);
        Ok(())
    })
    .unwrap();
    let same = paths_and_refs(&decoded) == paths_and_refs(std::slice::from_ref(&item));
    assert!(same, "read back differs");
}

/// A backup whose file needs a tree chunk over the limit fails with the
/// writer's error and writes no snapshot. Small chunker sizes give a 4 MiB
/// file over ten thousand chunk references (about 41 bytes each).
#[test]
fn backup_fails_on_a_file_whose_tree_chunk_is_too_large() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    let mut config = make_test_config(&repo_dir);
    config.chunker.min_size = 64;
    config.chunker.avg_size = 256;
    config.chunker.max_size = 1024;
    commands::init::run(&config, pass(&config)).unwrap();
    let mut state = 0x2545_f491_4f6c_dd1d;
    let data: Vec<u8> = (0..(4usize << 20) / 8)
        .flat_map(|_| next(&mut state).to_le_bytes())
        .collect();
    std::fs::write(src.join("many-chunks.bin"), &data).unwrap();

    let guard = override_max_tree_chunk_len(256 << 10);
    let Err(err) = try_backup_single_source(&config, &src, "src", "a") else {
        panic!("backup must fail");
    };
    drop(guard);
    let msg = err.to_string();
    assert!(msg.contains("many-chunks.bin"), "{msg}");
    assert!(msg.contains("chunker"), "{msg}");
    assert!(open_local_repo(&repo_dir).manifest().snapshots.is_empty());
}
