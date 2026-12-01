use std::sync::{PoisonError, RwLock};

use tracing::debug;

use crate::index::table::DedupPrefilter;
use crate::platform::fs;
use crate::repo::file_cache::{CachedChunks, FileCache, RetainedHit};
use crate::repo::pack::PackType;
use crate::repo::{ChunkInput, Repo, StoredChunk, WriteSession};
use crate::snapshot::item::{ChunkRef, Item};
use crate::snapshot::{ByteCounterSnapshot, SnapshotStats};
use vykar_types::error::Result;

use super::chunk_process::WorkerChunk;
use super::{
    BackupProgressEvent, FileStatus, ListingWriter, emit_progress, emit_stats_progress,
    stamp_item_metadata,
};
use crate::repo::control::EventSink;

/// Store one content chunk of a file or a command dump and account for it:
/// its reference goes to `chunks`, its sizes to `stats` (`deduplicated_size`
/// only when the chunk is new).
pub(super) fn commit_file_chunk(
    repo: &Repo,
    ws: &mut WriteSession,
    chunk: ChunkInput<'_>,
    stats: &mut SnapshotStats,
    chunks: &mut Vec<ChunkRef>,
) -> Result<()> {
    let StoredChunk { chunk_ref, new } = ws.store(repo, chunk, PackType::Data)?;
    stats.original_size += chunk_ref.size as u64;
    stats.compressed_size += chunk_ref.csize as u64;
    if new {
        stats.deduplicated_size += chunk_ref.csize as u64;
    }
    chunks.push(chunk_ref);
    Ok(())
}

/// Commit worker chunks into a repository through
/// [`WriteSession::store`], updating item and stats. `prefilter` is the
/// one the workers classified with.
///
/// Shared by `ProcessedFile` and `FileSegment` consumer arms.
pub(super) fn process_worker_chunks(
    repo: &Repo,
    ws: &mut WriteSession,
    item: &mut Item,
    chunks: impl IntoIterator<Item = WorkerChunk>,
    stats: &mut SnapshotStats,
    prefilter: Option<&DedupPrefilter>,
) -> Result<()> {
    for chunk in chunks {
        commit_file_chunk(
            repo,
            ws,
            ChunkInput::Worker { chunk, prefilter },
            stats,
            &mut item.chunks,
        )?;
    }
    Ok(())
}

/// Resolve cache-hit chunks and record their reuse, update stats, populate item.chunks.
///
/// Uses `reuse_cached_chunk_ref` which correctly handles committed, recovered
/// (with promotion), and pending chunks. Returns an error if any chunk is
/// unresolvable — this indicates storage corruption, not a recoverable
/// condition (and must NOT silently fall back to a cache miss, which would
/// mask repo/index corruption).
///
/// `csize` is not carried in the local filecache (see `CachedChunkRef`);
/// it's hydrated here from the authoritative `stored_size` returned by
/// `reuse_cached_chunk_ref`.
///
/// Counting the file, the listing append and the file-cache update are the
/// epilogue's ([`finish_file`]).
pub(super) fn commit_cache_hit(
    repo: &Repo,
    ws: &mut WriteSession,
    item: &mut Item,
    cached_refs: &CachedChunks,
    stats: &mut SnapshotStats,
) -> Result<()> {
    let refs = cached_refs.as_slice();
    let mut hydrated = Vec::with_capacity(refs.len());
    let mut file_original: u64 = 0;
    let mut file_compressed: u64 = 0;
    for cr in refs {
        let stored_size = ws.reuse_cached_chunk_ref(repo, &cr.id)?;
        file_original += cr.size as u64;
        file_compressed += stored_size as u64;
        hydrated.push(ChunkRef {
            id: cr.id,
            size: cr.size,
            csize: stored_size,
        });
    }
    // Commit only after every ref resolved — leaves `item` untouched on
    // the unresolvable-chunk error path.
    item.chunks = hydrated;
    stats.original_size += file_original;
    stats.compressed_size += file_compressed;
    Ok(())
}

/// What the per-file epilogue needs to know about the file cache.
pub(super) struct FileCaches<'c> {
    /// The loaded cache of the previous run: decides New vs Modified in
    /// verbose output, and takes the entries of re-read files in place
    /// ([`FileCache::insert_reread`]). Locked only around each access: the
    /// walk thread looks files up in it meanwhile.
    pub(super) old: &'c RwLock<FileCache>,
    /// This run's write cache.
    pub(super) new: &'c mut FileCache,
}

/// How a finished file's content was obtained; decides stamping, the
/// verbose status, the file-cache update and where the item goes.
pub(super) enum FileKind<'c> {
    /// Content read and committed by the pipeline (a whole file, or every
    /// segment of a large one). The item is stamped from `pre_meta`, the
    /// descriptor `fstat` the drift checks validated, and a fresh cache
    /// entry is built from the item's chunk list.
    Read {
        abs_path: &'c str,
        pre_meta: fs::MetadataSummary,
        caches: FileCaches<'c>,
    },
    /// Unchanged file whose chunks came from the file cache or the parent
    /// reuse index. The item keeps its walk metadata.
    CacheHit {
        abs_path: &'c str,
        metadata: fs::MetadataSummary,
        cached_refs: CachedChunks,
        retained: Option<RetainedHit>,
        caches: FileCaches<'c>,
    },
    /// A command dump: no file cache, no stamp, no verbose event. Dumps run
    /// in config order but are listed in name order, so the item is
    /// collected into `items` and appended by the caller after sorting.
    Dump { items: &'c mut Vec<Item> },
}

/// A file (or command dump) whose content is fully committed.
pub(super) struct FileOutcome<'c> {
    /// `item.chunks` is complete.
    pub(super) item: Item,
    /// `stats.deduplicated_size` when the file started (from
    /// [`start_file`]); the verbose `added_bytes` is measured from it.
    pub(super) dedup_before: u64,
    pub(super) kind: FileKind<'c>,
}

/// Announce a file to progress; `reused` marks a file-cache hit, whose
/// content is not read. Returns the `dedup_before` baseline for its
/// [`FileOutcome`]. Call before any of the file's chunks are committed.
pub(super) fn start_file(
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    stats: &SnapshotStats,
    path: &str,
    reused: bool,
) -> u64 {
    if let Some(sink) = progress {
        sink.emit(BackupProgressEvent::FileStarted {
            path: path.to_owned(),
            reused,
        });
    }
    stats.deduplicated_size
}

/// What a file committed in pieces (a segmented large file) can still take
/// back until its last piece lands: the reuse it recorded (staged on the
/// session) and its share of the stats byte counters. Its new chunks are not
/// taken back: they are in the session's packs and dedup map, and a skipped
/// file's chunks stay in the index unreferenced until a compact sweeps them.
/// The item is appended only after [`FileTxn::commit`], by [`finish_file`].
pub(super) struct FileTxn {
    dedup_before: u64,
    stats_snap: ByteCounterSnapshot,
}

impl FileTxn {
    /// Open the file's transaction; `dedup_before` is [`start_file`]'s
    /// result. Panics if another file's transaction is open.
    pub(super) fn begin(ws: &mut WriteSession, stats: &SnapshotStats, dedup_before: u64) -> Self {
        ws.stage_file_reuse();
        Self {
            dedup_before,
            stats_snap: stats.snapshot_byte_counters(),
        }
    }

    /// Every piece landed: keep the staged reuse. Returns the
    /// `dedup_before` for the file's [`FileOutcome`].
    pub(super) fn commit(self, ws: &mut WriteSession) -> u64 {
        ws.keep_file_reuse();
        self.dedup_before
    }

    /// The file is skipped: drop its staged reuse and restore the byte
    /// counters to their values at [`FileTxn::begin`].
    pub(super) fn abort(self, ws: &mut WriteSession, stats: &mut SnapshotStats) {
        ws.drop_file_reuse();
        stats.restore_byte_counters(self.stats_snap);
    }
}

/// The per-file epilogue, run once a file's content is fully committed:
/// counts the file, stamps its metadata, reports it, appends it to the
/// listing (or the dump list), updates the file cache, and emits the final
/// stats event (naming the file unless it is a cache hit). Knows nothing
/// about skips: call it only once the file's content is complete (after
/// [`FileTxn::commit`] for a segmented file).
pub(super) fn finish_file(
    repo: &Repo,
    ws: &mut WriteSession,
    stats: &mut SnapshotStats,
    listing: &mut ListingWriter,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    verbose: bool,
    outcome: FileOutcome<'_>,
) -> Result<()> {
    let FileOutcome {
        mut item,
        dedup_before,
        kind,
    } = outcome;
    stats.nfiles += 1;
    match kind {
        FileKind::Read {
            abs_path,
            pre_meta,
            caches,
        } => {
            stamp_item_metadata(&mut item, &pre_meta);
            if verbose {
                let cached = caches
                    .old
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains(abs_path);
                let status = if cached {
                    FileStatus::Modified
                } else {
                    FileStatus::New
                };
                emit_progress(
                    progress,
                    BackupProgressEvent::FileProcessed {
                        path: item.path.clone(),
                        status,
                        added_bytes: stats.deduplicated_size.saturating_sub(dedup_before),
                    },
                );
            }
            listing.push(repo, ws, &item)?;
            caches.new.insert_reread(
                &mut caches.old.write().unwrap_or_else(PoisonError::into_inner),
                abs_path,
                pre_meta.device,
                pre_meta.inode,
                pre_meta.mtime_ns,
                pre_meta.ctime_ns,
                pre_meta.size,
                CachedChunks::from_chunk_refs(&item.chunks),
            );
        }
        FileKind::CacheHit {
            abs_path,
            metadata,
            cached_refs,
            retained,
            caches,
        } => {
            if verbose {
                emit_progress(
                    progress,
                    BackupProgressEvent::FileProcessed {
                        path: item.path.clone(),
                        status: FileStatus::Unchanged,
                        added_bytes: 0,
                    },
                );
            }
            listing.push(repo, ws, &item)?;
            caches.new.insert_cache_hit(
                abs_path,
                retained,
                metadata.device,
                metadata.inode,
                metadata.mtime_ns,
                metadata.ctime_ns,
                metadata.size,
                cached_refs,
            );
            debug!(path = %item.path, "file cache hit");
            // Not read: progress names only files whose content was read.
            emit_stats_progress(progress, stats, None);
            return Ok(());
        }
        FileKind::Dump { items } => {
            let path = item.path.clone();
            items.push(item);
            emit_stats_progress(progress, stats, Some(path));
            return Ok(());
        }
    }
    emit_stats_progress(progress, stats, Some(std::mem::take(&mut item.path)));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::file_cache::CachedChunkRef;
    use crate::testutil::test_repo_with_session;
    use vykar_types::chunk_id::ChunkId;

    fn empty_item() -> Item {
        Item {
            ctime: Some(0),
            size: 42,
            ..Item::test_file("ghost.txt")
        }
    }

    mod prefilter {
        use super::*;
        use crate::commands::backup::chunk_process::{WorkerChunk, classify_chunk};
        use crate::compress::Compression;
        use crate::index::ChunkIndex;
        use crate::index::dedup_cache::chunk_id_to_u64;
        use std::borrow::Cow;
        use vykar_types::pack_id::PackId;

        /// An index holding `stored`.
        pub(super) fn index_of(stored: &[(ChunkId, u32)]) -> ChunkIndex {
            let mut index = ChunkIndex::new();
            for &(id, stored_size) in stored {
                index.add(id, stored_size, PackId::from_bytes([0x01; 32]), 0);
            }
            index
        }

        pub(super) fn classify(
            repo: &Repo,
            prefilter: &DedupPrefilter,
            data: &[u8],
        ) -> WorkerChunk {
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), data);
            classify_chunk(
                id,
                Cow::Borrowed(data),
                Some(prefilter),
                Compression::None,
                repo.crypto().as_ref(),
            )
            .unwrap()
        }

        #[test]
        fn presession_hit_records_reference_without_data() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"already stored before this session".to_vec();
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), &data);
            repo.set_session_table_for_test(&mut ws, &index_of(&[(id, 77)]));
            let prefilter = ws.dedup_prefilter().unwrap();

            let chunk = classify(&repo, &prefilter, &data);
            assert!(matches!(chunk, WorkerChunk::Existing(_)));
            let mut item = empty_item();
            let mut stats = SnapshotStats::default();
            process_worker_chunks(
                &repo,
                &mut ws,
                &mut item,
                [chunk],
                &mut stats,
                Some(&prefilter),
            )
            .unwrap();

            assert_eq!(item.chunks.len(), 1);
            assert_eq!(item.chunks[0].id, id);
            assert_eq!(item.chunks[0].size, data.len() as u32);
            assert_eq!(item.chunks[0].csize, 77);
            assert_eq!(stats.original_size, data.len() as u64);
            assert_eq!(stats.compressed_size, 77);
            assert_eq!(stats.deduplicated_size, 0);
            assert!(ws.delta_reuses(&id));
        }

        /// BK-2 (worker path): a chunk added by an applied segment is a
        /// data-less hit recorded by its position among the view's
        /// additions.
        #[test]
        fn presession_hit_on_an_applied_addition_records_positional_reuse() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"added by an earlier write".to_vec();
            let (id, size, _) = ws
                .store_chunk(&repo, &data, Compression::None, PackType::Data)
                .unwrap();
            repo.unchecked_writer().save_session(ws).unwrap();
            assert!(repo.chunk_index().table().unwrap().is_empty(), "no base");
            ws = repo.begin_write_session(&crate::repo::WriteSessionOptions::default());
            let prefilter = ws.dedup_prefilter().unwrap();

            let chunk = classify(&repo, &prefilter, &data);
            let WorkerChunk::Existing(existing) = &chunk else {
                panic!("an applied addition must be a data-less hit");
            };
            assert!(matches!(
                existing.at,
                crate::commands::backup::chunk_process::ExistingAt::Added(_)
            ));
            let mut item = empty_item();
            let mut stats = SnapshotStats::default();
            process_worker_chunks(
                &repo,
                &mut ws,
                &mut item,
                [chunk],
                &mut stats,
                Some(&prefilter),
            )
            .unwrap();
            assert_eq!(item.chunks[0].csize, size);
            assert_eq!(stats.deduplicated_size, 0);
            let delta = ws.write_session_delta_for_test();
            assert!(!delta.reused.is_keyed(&id));
            assert!(ws.delta_reuses(&id));
            ws.flush_packs(&repo).unwrap();
        }

        /// A data-less hit whose verdict came from a different table than
        /// the session's must fail loudly, not record a reference.
        #[test]
        fn presession_hit_from_foreign_prefilter_errors() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"already stored before this session".to_vec();
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), &data);
            let index = index_of(&[(id, 77)]);
            repo.set_session_table_for_test(&mut ws, &index);
            let foreign = crate::testutil::prefilter_of(&index);

            let chunk = classify(&repo, &foreign, &data);
            let mut item = empty_item();
            let mut stats = SnapshotStats::default();
            let err = process_worker_chunks(
                &repo,
                &mut ws,
                &mut item,
                [chunk],
                &mut stats,
                Some(&foreign),
            )
            .expect_err("foreign prefilter must be rejected");
            assert!(err.to_string().contains("pre-session dedup hit"), "{err}");
            assert!(item.chunks.is_empty());
            assert_eq!(stats.original_size, 0);
            assert!(!ws.delta_reuses(&id));
        }

        /// Filter false positives are packed in the worker; two copies of
        /// the same new chunk must still dedup against each other.
        #[test]
        fn false_positives_packed_in_worker_dedup_within_session() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"new in this session, colliding filter key".to_vec();
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), &data);
            let mut colliding = *id.as_bytes();
            colliding[31] ^= 0xFF;
            let colliding = ChunkId::from_bytes(colliding);
            assert_eq!(chunk_id_to_u64(&colliding), chunk_id_to_u64(&id));
            repo.set_session_table_for_test(&mut ws, &index_of(&[(colliding, 77)]));
            let prefilter = ws.dedup_prefilter().unwrap();

            let mut stats = SnapshotStats::default();
            let mut items = [empty_item(), empty_item()];
            for item in &mut items {
                let chunk = classify(&repo, &prefilter, &data);
                assert!(matches!(chunk, WorkerChunk::Prepared(_)));
                process_worker_chunks(&repo, &mut ws, item, [chunk], &mut stats, Some(&prefilter))
                    .unwrap();
            }

            let csize = items[0].chunks[0].csize;
            assert_eq!(items[1].chunks[0].id, id);
            assert_eq!(items[1].chunks[0].csize, csize);
            assert_eq!(stats.original_size, 2 * data.len() as u64);
            assert_eq!(stats.compressed_size, 2 * csize as u64);
            assert_eq!(stats.deduplicated_size, csize as u64, "stored once");
            ws.flush_packs(&repo).unwrap();
        }
    }

    mod store {
        use super::prefilter::{classify, index_of};
        use super::*;
        use crate::commands::backup::chunk_process::classify_chunk;
        use crate::compress::Compression;
        use std::borrow::Cow;

        fn plain(data: &[u8]) -> ChunkInput<'_> {
            ChunkInput::Plain {
                data,
                compression: Compression::None,
            }
        }

        /// A worker chunk classified without a prefilter: always `Prepared`.
        fn prepared(repo: &Repo, data: &[u8]) -> WorkerChunk {
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), data);
            classify_chunk(
                id,
                Cow::Borrowed(data),
                None,
                Compression::None,
                repo.crypto().as_ref(),
            )
            .unwrap()
        }

        #[test]
        fn plain_store_is_new_once_then_reused() {
            let (repo, mut ws) = test_repo_with_session();
            let data = b"one tree chunk of the item stream";
            let first = ws.store(&repo, plain(data), PackType::Tree).unwrap();
            let second = ws.store(&repo, plain(data), PackType::Tree).unwrap();
            assert!(first.new);
            assert!(!second.new);
            assert_eq!(
                first.chunk_ref.id,
                ChunkId::compute(repo.crypto().chunk_hasher(), data)
            );
            assert_eq!(second.chunk_ref.id, first.chunk_ref.id);
            assert_eq!(second.chunk_ref.csize, first.chunk_ref.csize);
            assert_eq!(first.chunk_ref.size, data.len() as u32);
            assert_eq!(second.chunk_ref.size, data.len() as u32);
            ws.flush_packs(&repo).unwrap();
        }

        #[test]
        fn plain_store_dedups_against_a_worker_chunk() {
            let (repo, mut ws) = test_repo_with_session();
            let data = b"a file chunk, later also a dump chunk";
            let mut stats = SnapshotStats::default();
            let mut chunks = Vec::new();
            let chunk = prepared(&repo, data);
            assert!(matches!(chunk, WorkerChunk::Prepared(_)));
            commit_file_chunk(
                &repo,
                &mut ws,
                ChunkInput::Worker {
                    chunk,
                    prefilter: None,
                },
                &mut stats,
                &mut chunks,
            )
            .unwrap();
            let dedup = stats.deduplicated_size;
            assert!(dedup > 0);

            let stored = ws.store(&repo, plain(data), PackType::Data).unwrap();
            assert!(!stored.new);
            assert_eq!(stored.chunk_ref.csize, chunks[0].csize);
            commit_file_chunk(&repo, &mut ws, plain(data), &mut stats, &mut chunks).unwrap();
            assert_eq!(stats.deduplicated_size, dedup, "stored once");
            ws.flush_packs(&repo).unwrap();
        }

        #[test]
        fn existing_chunk_without_prefilter_errors() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"already stored before this session";
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), data);
            repo.set_session_table_for_test(&mut ws, &index_of(&[(id, 77)]));
            let prefilter = ws.dedup_prefilter().unwrap();
            let chunk = classify(&repo, &prefilter, data);
            assert!(matches!(chunk, WorkerChunk::Existing(_)));

            let err = match ws.store(
                &repo,
                ChunkInput::Worker {
                    chunk,
                    prefilter: None,
                },
                PackType::Data,
            ) {
                Err(err) => err,
                Ok(_) => panic!("an existing chunk needs its prefilter"),
            };
            assert!(err.to_string().contains("without a prefilter"), "{err}");
            assert!(!ws.delta_reuses(&id));
        }

        /// A `Prepared` chunk classified without a prefilter gets the full
        /// lookup, table included, not the prefilter-miss one.
        #[test]
        fn prepared_chunk_without_prefilter_finds_the_table() {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"already stored before this session";
            let id = ChunkId::compute(repo.crypto().chunk_hasher(), data);
            repo.set_session_table_for_test(&mut ws, &index_of(&[(id, 77)]));
            let mut stats = SnapshotStats::default();
            let mut chunks = Vec::new();
            commit_file_chunk(
                &repo,
                &mut ws,
                ChunkInput::Worker {
                    chunk: prepared(&repo, data),
                    prefilter: None,
                },
                &mut stats,
                &mut chunks,
            )
            .unwrap();
            assert_eq!(chunks[0].id, id);
            assert_eq!(chunks[0].csize, 77);
            assert_eq!(stats.deduplicated_size, 0);
            assert!(ws.delta_reuses(&id));
            assert!(
                !ws.write_session_delta_for_test().reused.is_keyed(&id),
                "recorded by table position"
            );
        }

        #[test]
        fn commit_file_chunk_accounts_new_and_reused() {
            let (mut repo, mut ws) = test_repo_with_session();
            let old = b"already stored before this session";
            let fresh = b"new in this session";
            let old_id = ChunkId::compute(repo.crypto().chunk_hasher(), old);
            repo.set_session_table_for_test(&mut ws, &index_of(&[(old_id, 77)]));
            let prefilter = ws.dedup_prefilter().unwrap();

            let mut stats = SnapshotStats::default();
            let mut chunks = Vec::new();
            for data in [&fresh[..], &old[..]] {
                let chunk = classify(&repo, &prefilter, data);
                commit_file_chunk(
                    &repo,
                    &mut ws,
                    ChunkInput::Worker {
                        chunk,
                        prefilter: Some(&prefilter),
                    },
                    &mut stats,
                    &mut chunks,
                )
                .unwrap();
            }
            assert_eq!(chunks.len(), 2);
            let fresh_id = ChunkId::compute(repo.crypto().chunk_hasher(), fresh);
            assert_eq!(chunks[0].id, fresh_id);
            assert_eq!(chunks[1].id, old_id);
            assert_eq!(chunks[1].csize, 77);
            let new_csize = u64::from(chunks[0].csize);
            assert_eq!(stats.original_size, (fresh.len() + old.len()) as u64);
            assert_eq!(stats.compressed_size, new_csize + 77);
            assert_eq!(stats.deduplicated_size, new_csize);
            ws.flush_packs(&repo).unwrap();
        }
    }

    mod epilogue {
        use super::*;
        use crate::commands::list::for_each_decoded_item;
        use crate::compress::Compression;
        use crate::repo::control::FnMutSink;

        fn meta(base: u32) -> fs::MetadataSummary {
            fs::MetadataSummary {
                mode: 0o600 + base,
                uid: 1000 + base,
                gid: 2000 + base,
                mtime_ns: 3000 + base as i64,
                ctime_ns: 4000 + base as i64,
                device: 5,
                inode: 6 + base as u64,
                nlink: 1,
                size: 7000 + base as u64,
                is_dataless: false,
            }
        }

        fn caches() -> (FileCache, FileCache) {
            let mut old = FileCache::new();
            old.begin_sections(&["/src".into()], &[0]);
            let mut new = FileCache::new();
            new.begin_sections(&["/src".into()], &[0]);
            (old, new)
        }

        /// A file item with one stored chunk and walk metadata from `walk`.
        fn stored_item(repo: &Repo, ws: &mut WriteSession, walk: &fs::MetadataSummary) -> Item {
            let data = b"epilogue chunk";
            let (id, csize, _) = ws
                .store_chunk(repo, data, Compression::None, PackType::Data)
                .unwrap();
            Item {
                mode: walk.mode,
                uid: walk.uid,
                gid: walk.gid,
                mtime: walk.mtime_ns,
                ctime: Some(walk.ctime_ns),
                size: walk.size,
                chunks: vec![ChunkRef {
                    id,
                    size: data.len() as u32,
                    csize,
                }],
                ..Item::test_file("a")
            }
        }

        /// The items a finished listing holds.
        fn listed(mut repo: Repo, mut ws: WriteSession, listing: ListingWriter) -> Vec<Item> {
            let ptrs = listing.finish(&repo, &mut ws).unwrap().item_ptrs;
            ws.flush_packs(&repo).unwrap();
            repo.unchecked_writer().save_session(ws).unwrap();
            let mut items = Vec::new();
            for id in &ptrs {
                let chunk = repo.read_chunk(id).unwrap();
                for_each_decoded_item(&chunk, |item| {
                    items.push(item);
                    Ok(())
                })
                .unwrap();
            }
            items
        }

        fn assert_final_stats(event: &BackupProgressEvent, path: &str) {
            assert!(
                matches!(
                    event,
                    BackupProgressEvent::StatsUpdated { nfiles: 1, current_file: Some(p), .. }
                        if p == path
                ),
                "{event:?}"
            );
        }

        /// Finishes a read file whose `pre_meta` differs from its walk metadata
        /// and checks what every read file gets; returns the events.
        fn run_read(old_has_path: bool, verbose: bool) -> Vec<BackupProgressEvent> {
            let (repo, mut ws) = test_repo_with_session();
            let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
            let (mut old, mut new) = caches();
            if old_has_path {
                old.insert("/src/a", 1, 1, 1, 1, 1, CachedChunks::from_chunk_refs(&[]));
            }
            let old = RwLock::new(old);
            let walk = meta(0);
            let pre_meta = meta(1);
            let item = stored_item(&repo, &mut ws, &walk);
            let mut stats = SnapshotStats {
                deduplicated_size: 100,
                ..SnapshotStats::default()
            };
            let mut events = Vec::new();
            {
                let sink = FnMutSink::new(|e: BackupProgressEvent| events.push(e));
                let progress: Option<&dyn EventSink<BackupProgressEvent>> = Some(&sink);
                let dedup_before = stats.deduplicated_size;
                stats.deduplicated_size += 42;
                finish_file(
                    &repo,
                    &mut ws,
                    &mut stats,
                    &mut listing,
                    progress,
                    verbose,
                    FileOutcome {
                        item,
                        dedup_before,
                        kind: FileKind::Read {
                            abs_path: "/src/a",
                            pre_meta,
                            caches: FileCaches {
                                old: &old,
                                new: &mut new,
                            },
                        },
                    },
                )
                .unwrap();
            }
            assert_eq!(stats.nfiles, 1);
            // A previously cached path is written over its loaded entry.
            let mut old = old.into_inner().unwrap();
            assert_eq!(new.section_len("/src"), usize::from(!old_has_path));
            new.absorb_read_sections(&mut old);
            assert_eq!(new.section_len("/src"), 1);
            let hit = new
                .lookup(
                    "/src/a",
                    pre_meta.device,
                    pre_meta.inode,
                    pre_meta.mtime_ns,
                    pre_meta.ctime_ns,
                    pre_meta.size,
                )
                .expect("cache entry under pre_meta");
            let items = listed(repo, ws, listing);
            assert_eq!(items.len(), 1);
            assert_eq!(hit.as_slice()[0].id, items[0].chunks[0].id);
            let it = &items[0];
            assert_eq!(
                (it.mode, it.uid, it.gid, it.size, it.mtime, it.ctime),
                (
                    pre_meta.mode,
                    pre_meta.uid,
                    pre_meta.gid,
                    pre_meta.size,
                    pre_meta.mtime_ns,
                    Some(pre_meta.ctime_ns)
                ),
                "stamped from pre_meta"
            );
            events
        }

        #[test]
        fn finish_file_read_stamps_lists_caches_and_reports() {
            let events = run_read(false, true);
            assert_eq!(events.len(), 2, "{events:?}");
            assert!(
                matches!(
                    &events[0],
                    BackupProgressEvent::FileProcessed {
                        path,
                        status: FileStatus::New,
                        added_bytes: 42,
                    } if path == "a"
                ),
                "{:?}",
                events[0]
            );
            assert_final_stats(&events[1], "a");
        }

        #[test]
        fn finish_file_read_reports_modified_when_previously_cached() {
            let events = run_read(true, true);
            assert_eq!(events.len(), 2, "{events:?}");
            assert!(
                matches!(
                    &events[0],
                    BackupProgressEvent::FileProcessed {
                        status: FileStatus::Modified,
                        added_bytes: 42,
                        ..
                    }
                ),
                "{:?}",
                events[0]
            );
        }

        #[test]
        fn finish_file_not_verbose_emits_only_stats() {
            let events = run_read(false, false);
            assert_eq!(events.len(), 1, "{events:?}");
            assert_final_stats(&events[0], "a");
        }

        #[test]
        fn finish_file_cache_hit_keeps_walk_metadata() {
            let (repo, mut ws) = test_repo_with_session();
            let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
            let (old, mut new) = caches();
            let walk = meta(0);
            let item = stored_item(&repo, &mut ws, &walk);
            let cached_refs = CachedChunks::from_chunk_refs(&item.chunks);
            let mut stats = SnapshotStats::default();
            let mut events = Vec::new();
            {
                let sink = FnMutSink::new(|e: BackupProgressEvent| events.push(e));
                let progress: Option<&dyn EventSink<BackupProgressEvent>> = Some(&sink);
                finish_file(
                    &repo,
                    &mut ws,
                    &mut stats,
                    &mut listing,
                    progress,
                    true,
                    FileOutcome {
                        item,
                        dedup_before: 0,
                        kind: FileKind::CacheHit {
                            abs_path: "/src/a",
                            metadata: walk,
                            cached_refs,
                            retained: None,
                            caches: FileCaches {
                                old: &RwLock::new(old),
                                new: &mut new,
                            },
                        },
                    },
                )
                .unwrap();
            }
            assert_eq!(stats.nfiles, 1);
            assert_eq!(events.len(), 2, "{events:?}");
            assert!(
                matches!(
                    &events[0],
                    BackupProgressEvent::FileProcessed {
                        status: FileStatus::Unchanged,
                        added_bytes: 0,
                        ..
                    }
                ),
                "{:?}",
                events[0]
            );
            assert!(
                matches!(
                    &events[1],
                    BackupProgressEvent::StatsUpdated {
                        nfiles: 1,
                        current_file: None,
                        ..
                    }
                ),
                "a cache hit is not named: {:?}",
                events[1]
            );
            assert!(
                new.lookup(
                    "/src/a",
                    walk.device,
                    walk.inode,
                    walk.mtime_ns,
                    walk.ctime_ns,
                    walk.size
                )
                .is_some()
            );
            let items = listed(repo, ws, listing);
            assert_eq!(items.len(), 1);
            let it = &items[0];
            assert_eq!(
                (it.mode, it.uid, it.gid, it.size, it.mtime, it.ctime),
                (
                    walk.mode,
                    walk.uid,
                    walk.gid,
                    walk.size,
                    walk.mtime_ns,
                    Some(walk.ctime_ns)
                ),
                "cache hits keep the walk metadata"
            );
        }

        #[test]
        fn finish_file_dump_defers_item() {
            let (repo, mut ws) = test_repo_with_session();
            let mut listing = ListingWriter::new(repo.crypto().chunk_hasher(), Compression::None);
            let mut items = Vec::new();
            let mut stats = SnapshotStats::default();
            let mut events = Vec::new();
            {
                let sink = FnMutSink::new(|e: BackupProgressEvent| events.push(e));
                let progress: Option<&dyn EventSink<BackupProgressEvent>> = Some(&sink);
                finish_file(
                    &repo,
                    &mut ws,
                    &mut stats,
                    &mut listing,
                    progress,
                    true,
                    FileOutcome {
                        item: Item::test_file("vykar-dumps/x"),
                        dedup_before: 0,
                        kind: FileKind::Dump { items: &mut items },
                    },
                )
                .unwrap();
            }
            assert_eq!(stats.nfiles, 1);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].path, "vykar-dumps/x");
            assert_eq!(events.len(), 1, "no FileProcessed for a dump: {events:?}");
            assert_final_stats(&events[0], "vykar-dumps/x");
            assert!(listing.finish(&repo, &mut ws).unwrap().item_ptrs.is_empty());
        }

        #[test]
        fn start_file_announces_and_returns_baseline() {
            let stats = SnapshotStats {
                deduplicated_size: 77,
                ..SnapshotStats::default()
            };
            let mut events = Vec::new();
            {
                let sink = FnMutSink::new(|e: BackupProgressEvent| events.push(e));
                let progress: Option<&dyn EventSink<BackupProgressEvent>> = Some(&sink);
                assert_eq!(start_file(progress, &stats, "a/b", false), 77);
                assert_eq!(start_file(progress, &stats, "c", true), 77);
            }
            assert_eq!(events.len(), 2);
            assert!(
                matches!(
                    &events[0],
                    BackupProgressEvent::FileStarted { path, reused: false } if path == "a/b"
                ),
                "{:?}",
                events[0]
            );
            assert!(
                matches!(
                    &events[1],
                    BackupProgressEvent::FileStarted { path, reused: true } if path == "c"
                ),
                "{:?}",
                events[1]
            );
            assert_eq!(start_file(None, &stats, "a/b", false), 77);
        }
    }

    /// Counting the file is the epilogue's: a resolved cache hit leaves
    /// `nfiles` alone.
    #[test]
    fn commit_cache_hit_does_not_count_the_file() {
        let (repo, mut ws) = test_repo_with_session();
        let data = b"cached content";
        let (id, csize, _) = ws
            .store_chunk(
                &repo,
                data,
                crate::compress::Compression::None,
                PackType::Data,
            )
            .unwrap();
        let mut item = empty_item();
        let mut stats = SnapshotStats::default();
        let cached = CachedChunks::Single(CachedChunkRef {
            id,
            size: data.len() as u32,
        });
        commit_cache_hit(&repo, &mut ws, &mut item, &cached, &mut stats).unwrap();
        assert_eq!(item.chunks.len(), 1);
        assert_eq!(item.chunks[0].csize, csize);
        assert_eq!(stats.nfiles, 0);
        assert_eq!(stats.original_size, data.len() as u64);
        ws.flush_packs(&repo).unwrap();
    }

    #[test]
    fn commit_cache_hit_errors_on_missing_chunk() {
        // Missing-chunk semantics: a cached chunk id that isn't resolvable
        // via `reuse_cached_chunk_ref` must surface as an error, never as
        // a silent downgrade to a cache miss (that would mask repo/index
        // corruption). This guards the invariant called out in the plan.
        let (repo, mut ws) = test_repo_with_session();
        let mut item = empty_item();
        let mut stats = SnapshotStats::default();
        let phantom = CachedChunks::Single(CachedChunkRef {
            id: ChunkId::from_bytes([0x77; 32]),
            size: 42,
        });

        let err = commit_cache_hit(&repo, &mut ws, &mut item, &phantom, &mut stats)
            .expect_err("missing chunk must surface as an error");
        assert!(
            err.to_string().contains("unresolvable chunk"),
            "expected 'unresolvable chunk' in error, got: {err}",
        );
        // On the error path, nothing should have been attributed to stats
        // or written into `item.chunks`.
        assert!(item.chunks.is_empty());
        assert_eq!(stats.nfiles, 0);
        assert_eq!(stats.original_size, 0);
        assert_eq!(stats.compressed_size, 0);
    }

    mod file_txn {
        use super::*;
        use crate::compress::Compression;
        use crate::index::ChunkIndex;
        use vykar_types::pack_id::PackId;

        /// A session over a table holding one chunk; returns that chunk's ID.
        fn session_over_one_chunk() -> (Repo, WriteSession, ChunkId) {
            let (mut repo, mut ws) = test_repo_with_session();
            let data = b"in the table before this session";
            let table_chunk = ChunkId::compute(repo.crypto().chunk_hasher(), data);
            let mut index = ChunkIndex::new();
            index.add(table_chunk, 77, PackId::from_bytes([0x01; 32]), 0);
            repo.set_session_table_for_test(&mut ws, &index);
            (repo, ws, table_chunk)
        }

        fn store_new(repo: &Repo, ws: &mut WriteSession, data: &[u8]) -> ChunkId {
            let (id, _, new) = ws
                .store_chunk(repo, data, Compression::None, PackType::Data)
                .unwrap();
            assert!(new, "new");
            id
        }

        /// A skipped file's reuse is dropped and its byte counters restored;
        /// its new chunk stays in the session (later files dedup against
        /// it) and in the delta's additions.
        #[test]
        fn file_txn_abort_drops_reuse_and_keeps_chunks() {
            let (repo, mut ws, table_chunk) = session_over_one_chunk();
            let mut stats = SnapshotStats {
                original_size: 10,
                compressed_size: 20,
                deduplicated_size: 30,
                ..Default::default()
            };

            let txn = FileTxn::begin(&mut ws, &stats, stats.deduplicated_size);
            assert!(ws.reuse_cached_chunk_ref(&repo, &table_chunk).is_ok());
            assert!(ws.delta_reuses(&table_chunk));
            let new_chunk = store_new(&repo, &mut ws, b"a skipped file's new chunk");
            stats.original_size += 100;
            stats.compressed_size += 100;
            stats.deduplicated_size += 100;

            txn.abort(&mut ws, &mut stats);
            assert!(!ws.file_reuse_staged());
            assert!(!ws.delta_reuses(&table_chunk));
            assert_eq!(
                (
                    stats.original_size,
                    stats.compressed_size,
                    stats.deduplicated_size
                ),
                (10, 20, 30)
            );
            assert!(
                ws.reuse_cached_chunk_ref(&repo, &new_chunk).is_ok(),
                "the skipped file's chunk is still found"
            );
            ws.flush_packs(&repo).unwrap();
            assert!(
                ws.chunks
                    .new_entries(&ws.journal.entries)
                    .any(|(id, _)| id == new_chunk),
                "the skipped file's chunk is an addition"
            );
        }

        /// A completed file keeps its staged reuse, and `commit` hands back
        /// the `dedup_before` passed to `begin`.
        #[test]
        fn file_txn_commit_keeps_reuse() {
            let (repo, mut ws, table_chunk) = session_over_one_chunk();
            let stats = SnapshotStats::default();

            let txn = FileTxn::begin(&mut ws, &stats, 42);
            assert!(ws.reuse_cached_chunk_ref(&repo, &table_chunk).is_ok());
            assert_eq!(txn.commit(&mut ws), 42);
            assert!(!ws.file_reuse_staged());
            assert!(ws.delta_reuses(&table_chunk));
            drop(ws);
        }
    }
}
