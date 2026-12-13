//! The mark engine against an independent sequential oracle: the report of
//! `compact --report-unreferenced`, check's shared tree-chunk traversal and
//! the repair's sweep.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use vykar_storage::local_backend::LocalBackend;
use vykar_storage::{InnerBackend, StorageBackend, delegate_storage_backend};
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

use crate::commands;
use crate::commands::check::{IntegrityIssue, RepairMode};
use crate::commands::compact::{UnreferencedReport, report_unreferenced_on_repo};
use crate::commands::list::{
    LISTING_BATCH_CHUNKS, LISTING_BATCH_STORED_BYTES, for_each_decoded_item,
    for_each_item_by_chunk, load_snapshot_meta,
};
use crate::commands::mark::{
    MarkOptions, MissingRefs, TreeChunkSet, load_snapshots_strict, mark_live,
};
use crate::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use crate::compress::Compression;
use crate::config::{RetentionConfig, VykarConfig};
use crate::repo::control::CancelToken;
use crate::repo::format::{ObjectType, pack_object_with_context};
use crate::repo::pack::PackType;
use crate::repo::{OpenOptions, Repo, TreeChunkSource, WriteSessionOptions};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::{Item, ItemType};

use super::helpers::{
    PAST_T_PACK, age_repo_objects, backup_single_source_with, load_snapshot_items_from_storage,
    make_test_config, source_entry,
};

use crate::testing::TEST_PASSPHRASE;

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

/// Range reads issued through a [`Probe`], by key and length.
pub(super) type Reads = Arc<Mutex<Vec<(String, u64)>>>;

/// Which range reads a [`Probe`] fails: those of `key` (only those
/// covering byte `at` of it, when set), the first `times` times
/// (`usize::MAX`: always). With an I/O error, or with `backend` the
/// `VykarError::Other` REST, S3 and SFTP return after their retries.
struct Fail {
    key: String,
    at: Option<u64>,
    times: Mutex<usize>,
    backend: bool,
}

/// `LocalBackend` that records every range read and can fail some.
struct Probe {
    inner: LocalBackend,
    reads: Reads,
    fail: Option<Fail>,
}

impl Probe {
    fn range(&self, key: &str, offset: u64, length: u64) -> Result<()> {
        self.reads.lock().unwrap().push((key.to_string(), length));
        if let Some(fail) = &self.fail
            && fail.key == key
            && fail
                .at
                .is_none_or(|at| offset <= at && at < offset + length)
        {
            let mut times = fail.times.lock().unwrap();
            if *times > 0 {
                if *times != usize::MAX {
                    *times -= 1;
                }
                let msg = format!("injected range failure: {key}");
                return Err(if fail.backend {
                    VykarError::Other(msg)
                } else {
                    VykarError::Io(std::io::Error::other(msg))
                });
            }
        }
        Ok(())
    }
}

impl InnerBackend for Probe {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for Probe;
    except [get_range, get_range_into, open_range];

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        self.range(key, offset, length)?;
        self.inner.get_range(key, offset, length)
    }

    fn get_range_into(&self, key: &str, offset: u64, length: u64, buf: &mut Vec<u8>) -> Result<bool> {
        self.range(key, offset, length)?;
        self.inner.get_range_into(key, offset, length, buf)
    }

    fn open_range<'a>(
        &self,
        key: &str,
        offset: u64,
        length: u64,
        buf: &'a mut Vec<u8>,
    ) -> Result<Option<Box<dyn vykar_storage::RangeReader + 'a>>> {
        vykar_storage::buffered_range(self, key, offset, length, buf)
    }
}

/// A local repository and its source directories.
pub(super) struct Fx {
    tmp: tempfile::TempDir,
    pub(super) repo_dir: PathBuf,
    pub(super) config: VykarConfig,
    pub(super) pass: &'static str,
}

impl Fx {
    pub(super) fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("repo");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let mut config = make_test_config(&repo_dir);
        config.xattrs.enabled = false;
        let pass = TEST_PASSPHRASE;
        commands::init::run(&config, pass).unwrap();
        Self {
            tmp,
            repo_dir,
            config,
            pass,
        }
    }

    /// A source directory under the fixture, created if needed.
    pub(super) fn src(&self, name: &str) -> PathBuf {
        let dir = self.tmp.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    pub(super) fn backup(&self, src: &Path, name: &str) {
        backup_single_source_with(&self.config, self.pass, src, "src", name);
        // Distinct snapshot times.
        std::thread::sleep(Duration::from_millis(5));
    }

    pub(super) fn open_probe(&self, fail: Option<(String, usize)>) -> (Repo, Reads) {
        self.open_probe_with(fail.map(|(key, times)| Fail {
            key,
            at: None,
            times: Mutex::new(times),
            backend: false,
        }))
    }

    /// [`Self::open_probe`] failing `key`'s range reads `times` times
    /// with a backend error when `backend`, an I/O error otherwise.
    fn open_probe_kind(&self, key: &str, times: usize, backend: bool) -> (Repo, Reads) {
        self.open_probe_with(Some(Fail {
            key: key.to_string(),
            at: None,
            times: Mutex::new(times),
            backend,
        }))
    }

    fn open_probe_with(&self, fail: Option<Fail>) -> (Repo, Reads) {
        let (backend, reads) = self.probe(fail);
        let repo = Repo::open(
            Box::new(backend),
            self.pass,
            None,
            OpenOptions::new().with_index(),
        )
        .unwrap();
        (repo, reads)
    }

    /// A [`Probe`] over the repository and the range reads it records.
    fn probe(&self, fail: Option<Fail>) -> (Probe, Reads) {
        let reads = Reads::default();
        let backend = Probe {
            inner: LocalBackend::new(self.repo_dir.to_str().unwrap()).unwrap(),
            reads: Arc::clone(&reads),
            fail,
        };
        (backend, reads)
    }

    pub(super) fn open(&self) -> Repo {
        self.open_probe(None).0
    }

    pub(super) fn item_ptrs(&self, name: &str) -> Vec<ChunkId> {
        load_snapshot_meta(&self.open(), name).unwrap().item_ptrs
    }

    pub(super) fn report(&self) -> Result<UnreferencedReport> {
        commands::compact::report_unreferenced(&self.config, self.pass, &CancelToken::new())
    }

    /// Delete snapshot `name`'s object behind vykar's back.
    fn leak_snapshot(&self, name: &str) {
        let repo = self.open();
        let id = repo.manifest().find_snapshot(name).unwrap().id;
        repo.storage().delete(&id.storage_key()).unwrap();
    }

    fn cache_root(&self) -> PathBuf {
        self.open()
            .tree_cache()
            .expect("test repositories have a cache dir")
            .root()
            .to_path_buf()
    }

    pub(super) fn cached(&self) -> HashSet<ChunkId> {
        let mut ids = HashSet::new();
        let Ok(shards) = std::fs::read_dir(self.cache_root()) else {
            return ids;
        };
        for shard in shards {
            let Ok(entries) = std::fs::read_dir(shard.unwrap().path()) else {
                continue;
            };
            for entry in entries {
                let name = entry.unwrap().file_name().into_string().unwrap();
                if let Ok(bytes) = hex::decode(&name)
                    && let Ok(bytes) = <[u8; 32]>::try_from(bytes)
                {
                    ids.insert(ChunkId::from_bytes(bytes));
                }
            }
        }
        ids
    }

    /// The index head and the names under `index.d/`: what a report must
    /// not change.
    fn state(&self) -> (Vec<u8>, Vec<String>) {
        let head = std::fs::read(super::helpers::latest_head_path(&self.repo_dir)).unwrap();
        let mut objects = Vec::new();
        collect_files(&self.repo_dir.join("index.d"), &mut objects);
        objects.sort();
        (head, objects)
    }

    /// Edit the index in an exclusive session and persist it.
    pub(super) fn edit_index(&self, f: impl FnOnce(&mut Repo)) {
        let mut repo = self.open();
        commands::util::with_exclusive_session(&mut repo, |repo| {
            repo.load_latest_chunk_index()?;
            f(repo);
            repo.save_state()
        })
        .unwrap();
    }
}

fn collect_files(dir: &Path, out: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect_files(&path, out);
        } else {
            out.push(path.to_string_lossy().into_owned());
        }
    }
}

fn write_files(dir: &Path, prefix: &str, n: usize) {
    for i in 0..n {
        std::fs::write(
            dir.join(format!("{prefix}-{i:03}.txt")),
            format!("{prefix} file {i} {}", "z".repeat(i % 7)),
        )
        .unwrap();
    }
}

/// `dirs` × 600 small files with unique content: several tree chunks
/// (each dir is roughly two).
pub(super) fn write_tree(dir: &Path, tag: &str, dirs: usize) {
    for d in 0..dirs {
        let sub = dir.join(format!("{tag}-{d:02}"));
        std::fs::create_dir_all(&sub).unwrap();
        for f in 0..600 {
            std::fs::write(sub.join(format!("f-{f:04}.txt")), format!("{tag}/{d}/{f}")).unwrap();
        }
    }
}

/// [`write_tree`] directories whose snapshot has at least 3 tree chunks
/// whatever the repository's random cut key: a file entry encodes to about
/// 100 bytes, so 5 × 600 of them are about 300 KiB, more than two chunks
/// at the forced cut (128 KiB plus one entry). With 3 directories (about
/// 190 KiB) the count depends on the key, and about 1 key in 270 gives 2.
const THREE_TREE_CHUNK_DIRS: usize = 5;

/// The largest tree [`with_four_tree_chunks`] tries.
const TREE_DIRS_MAX: usize = 32;

/// A fixture from `build(fx, dirs)` (`dirs` for [`write_tree`]) whose
/// snapshot `name` has at least 4 tree chunks, all in one pack: rebuilt
/// from scratch with one more directory until it does, from 4. The count
/// depends on the repository's random chunker key, so no fixed size
/// guarantees it.
pub(super) fn with_four_tree_chunks(name: &str, build: impl Fn(&Fx, usize)) -> Fx {
    for dirs in 4..=TREE_DIRS_MAX {
        let fx = Fx::new();
        build(&fx, dirs);
        let ptrs = fx.item_ptrs(name);
        let repo = fx.open();
        let packs: HashSet<String> = ptrs
            .iter()
            .map(|id| repo.chunk_index().get(id).unwrap().pack_id.storage_key())
            .collect();
        drop(repo);
        if ptrs.len() >= 4 && packs.len() == 1 {
            return fx;
        }
    }
    panic!("no tree of up to {TREE_DIRS_MAX} directories gave 4 tree chunks in one pack");
}

/// The independent oracle: a sequential count of references with snapshot
/// multiplicity (the mark's counting rule), per snapshot of the manifest,
/// over the snapshot's whole item stream.
fn sequential_counts(repo: &mut Repo) -> HashMap<ChunkId, u32> {
    let mut counts: HashMap<ChunkId, u32> = HashMap::new();
    let names: Vec<String> = repo
        .manifest()
        .snapshots
        .iter()
        .map(|e| e.name.clone())
        .collect();
    for name in &names {
        let meta = load_snapshot_meta(repo, name).unwrap();
        for id in &meta.item_ptrs {
            if repo.chunk_index().contains(id) {
                *counts.entry(*id).or_insert(0) += 1;
            }
        }
        for_each_item_by_chunk(
            repo,
            &meta.item_ptrs,
            TreeChunkSource::Storage,
            LISTING_BATCH_CHUNKS,
            LISTING_BATCH_STORED_BYTES,
            &CancelToken::new(),
            |item| {
                if item.entry_type == ItemType::RegularFile {
                    for r in &item.chunks {
                        if repo.chunk_index().contains(&r.id) {
                            *counts.entry(r.id).or_insert(0) += 1;
                        }
                    }
                }
                Ok(())
            },
        )
        .unwrap();
    }
    counts
}

/// Per index entry: (marked, counted references), by `mark_live` over the
/// strict listing.
fn mark_counts(
    repo: &Repo,
    source: TreeChunkSource,
    decode_threads: usize,
) -> HashMap<ChunkId, (bool, u32)> {
    let cancel = CancelToken::new();
    let snaps = load_snapshots_strict(repo, &cancel).unwrap();
    let names: Vec<String> = snaps.iter().map(|s| s.meta.name.clone()).collect();
    let ptrs: Vec<&[ChunkId]> = snaps.iter().map(|s| s.meta.item_ptrs.as_slice()).collect();
    let set = TreeChunkSet::build(&ptrs);
    let positions = repo.chunk_index().positions();
    let mark = mark_live(
        repo,
        &set,
        &names,
        &positions,
        source,
        MarkOptions {
            count: true,
            missing_refs: MissingRefs::Abort,
            decode_threads,
        },
        &cancel,
    )
    .unwrap();
    assert_eq!(mark.walk.chunks, set.len());
    let mut out = HashMap::new();
    positions.for_each_live(|p, id, _| {
        out.insert(id, (mark.is_marked(p), mark.count(p).unwrap()));
    });
    out
}

/// Four backups of two sources sharing files, one `delete` (which
/// decrements), then the object of `s2` deleted behind vykar's back: a
/// leak. Returns the fixture and `s2`'s item pointers.
fn leaky() -> (Fx, Vec<ChunkId>) {
    let fx = Fx::new();
    let (a, b) = (fx.src("a"), fx.src("b"));
    write_files(&a, "a", 40);
    write_files(&b, "b", 40);
    std::fs::write(a.join("shared.bin"), vec![7u8; 300_000]).unwrap();
    std::fs::write(b.join("shared.bin"), vec![7u8; 300_000]).unwrap();
    fx.backup(&a, "s1");
    fx.backup(&b, "s2");
    write_files(&a, "a2", 10);
    std::fs::write(a.join("a-000.txt"), "changed").unwrap();
    fx.backup(&a, "s3");
    write_files(&b, "b2", 10);
    fx.backup(&b, "s4");
    commands::delete::run(&fx.config, fx.pass, &["s1"], false, &CancelToken::new()).unwrap();
    let leaked = fx.item_ptrs("s2");
    fx.leak_snapshot("s2");
    (fx, leaked)
}

// ---------------------------------------------------------------------------
// Tree-chunk set
// ---------------------------------------------------------------------------

#[test]
fn tree_chunk_set_counts_occurrences_and_first_snapshot() {
    let id = |n: u8| ChunkId::from_bytes([n; 32]);
    let s0 = vec![id(1), id(2), id(1)];
    let s1 = vec![id(2), id(3)];
    let s2: Vec<ChunkId> = Vec::new();
    let s3 = vec![id(3), id(3), id(4)];
    let set = TreeChunkSet::build(&[&s0, &s1, &s2, &s3]);
    assert_eq!(set.len(), 4);
    assert!(!set.is_empty());
    let expect = [(1, 2, 0), (2, 2, 0), (3, 3, 1), (4, 1, 3)];
    for (n, occurrences, first) in expect {
        let k = set.slot(&id(n)).unwrap();
        assert_eq!(set.id(k), &id(n));
        assert_eq!(set.occurrences(k), occurrences, "chunk {n}");
        assert_eq!(set.first_snapshot(k), first, "chunk {n}");
        assert!(set.contains(&id(n)));
    }
    assert!(!set.contains(&id(9)));
    assert!(TreeChunkSet::build(&[]).is_empty());
}

// ---------------------------------------------------------------------------
// The report against the sequential oracle
// ---------------------------------------------------------------------------

#[test]
fn report_matches_a_sequential_walk() {
    let (fx, _) = leaky();
    let mut repo = fx.open();
    let oracle = sequential_counts(&mut repo);
    let entries: Vec<_> = repo.chunk_index().iter().collect();

    let report = fx.report().unwrap();
    let mut zero: Vec<ChunkId> = entries
        .iter()
        .filter(|(id, _)| !oracle.contains_key(id))
        .map(|(id, _)| *id)
        .collect();
    zero.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert!(!zero.is_empty(), "the leak left entries");
    assert_eq!(report.unreferenced, zero);
    assert_eq!(report.entries, entries.len());
    assert_eq!(report.referenced + report.unreferenced.len(), entries.len());
    let zero_bytes: u64 = entries
        .iter()
        .filter(|(id, _)| !oracle.contains_key(id))
        .map(|(_, e)| u64::from(e.stored_size))
        .sum();
    assert_eq!(report.unreferenced_bytes, zero_bytes);
    assert_eq!(report.snapshots, 2);
    assert!(report.packs_with_unreferenced > 0);

    for threads in [1, 4] {
        let counts = mark_counts(&repo, TreeChunkSource::Storage, threads);
        assert_eq!(counts.len(), entries.len());
        for (id, _) in &entries {
            let (marked, count) = counts[id];
            let expected = oracle.get(id).copied().unwrap_or(0);
            assert_eq!(count, expected, "count of {id}");
            assert_eq!(marked, expected > 0, "mark of {id}");
        }
    }
}

#[test]
fn report_on_a_healthy_repository_is_clean() {
    let fx = Fx::new();
    let src = fx.src("src");
    write_files(&src, "f", 30);
    for (n, name) in ["s1", "s2", "s3", "s4"].iter().enumerate() {
        write_files(&src, &format!("g{n}"), 5);
        fx.backup(&src, name);
    }
    let mut config = fx.config.clone();
    config.retention = RetentionConfig {
        keep_last: Some(2),
        ..RetentionConfig::default()
    };
    let (stats, _) = commands::prune::run(
        &config,
        fx.pass,
        &commands::prune::PruneRequest {
            sources: &[source_entry(&src, "src")],
            ..Default::default()
        },
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(stats.pruned, 2);
    // Their backup segments are old, so the sweep takes their entries (it
    // keeps those of segments younger than T_pack).
    age_repo_objects(&fx.repo_dir, &["index.d", "packs"], PAST_T_PACK);

    // Prune leaves the pruned snapshots' entries for compact to sweep.
    let report = fx.report().unwrap();
    assert_eq!(report.snapshots, 2);
    assert!(!report.unreferenced.is_empty());
    let swept = commands::compact::run(
        &fx.config,
        fx.pass,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(
        swept.chunks_unreferenced as usize,
        report.unreferenced.len()
    );

    let report = fx.report().unwrap();
    assert_eq!(report.snapshots, 2);
    assert!(report.unreferenced.is_empty(), "{:?}", report.unreferenced);
    assert_eq!(report.referenced, report.entries);
    assert_eq!(report.packs_with_unreferenced, 0);
    assert!(report.items > 0 && report.references > 0 && report.tree_chunks > 0);
}

#[test]
fn report_with_no_snapshots_lists_every_entry() {
    let fx = Fx::new();
    let src = fx.src("src");
    write_files(&src, "f", 10);
    fx.backup(&src, "s1");
    fx.leak_snapshot("s1");
    let report = fx.report().unwrap();
    assert_eq!(report.snapshots, 0);
    assert!(report.entries > 0);
    assert_eq!(report.unreferenced.len(), report.entries);
    assert_eq!(
        report.packs_only_unreferenced,
        report.packs_with_unreferenced
    );
}

/// D7: the chunk references of a non-regular item are marked but not
/// counted (the mark's counting rule).
#[test]
fn references_of_non_regular_items_are_marked_not_counted() {
    let fx = Fx::new();
    let src = fx.src("src");
    write_files(&src, "f", 10);
    fx.backup(&src, "s1");
    let mut moved: Option<ChunkId> = None;
    let mut kept: Option<ChunkId> = None;
    replace_tree_chunk(&fx, "s1", 0, |plain| {
        let mut items = decode_items(&plain);
        let mut files = items
            .iter_mut()
            .filter(|i| i.entry_type == ItemType::RegularFile && i.chunks.len() == 1);
        let a = files.next().unwrap();
        a.entry_type = ItemType::Symlink;
        moved = Some(a.chunks[0].id);
        kept = Some(files.next().unwrap().chunks[0].id);
        encode_items(&items)
    });
    let (moved, kept) = (moved.unwrap(), kept.unwrap());
    let repo = fx.open();
    for threads in [1, 4] {
        let counts = mark_counts(&repo, TreeChunkSource::Storage, threads);
        assert_eq!(counts[&moved], (true, 0), "threads={threads}");
        assert_eq!(counts[&kept], (true, 1), "threads={threads}");
    }
    drop(repo);
    let report = fx.report().unwrap();
    assert!(!report.unreferenced.contains(&moved));
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

/// Bytes read from the packs that hold `ids`.
fn bytes_read_from(reads: &Reads, repo: &Repo, ids: &[ChunkId]) -> (usize, u64) {
    let keys: HashSet<String> = ids
        .iter()
        .map(|id| repo.chunk_index().get(id).unwrap().pack_id.storage_key())
        .collect();
    let reads = reads.lock().unwrap();
    let hits: Vec<_> = reads.iter().filter(|(k, _)| keys.contains(k)).collect();
    (hits.len(), hits.iter().map(|(_, n)| n).sum())
}

#[test]
fn mark_decodes_each_distinct_tree_chunk_once() {
    let fx = with_four_tree_chunks("s1", |fx, dirs| {
        let src = fx.src("src");
        write_tree(&src, "t", dirs);
        for name in ["s1", "s2", "s3"] {
            fx.backup(&src, name);
        }
    });
    let p1 = fx.item_ptrs("s1");
    assert!(p1.len() >= 4, "only {} tree chunks", p1.len());
    assert_eq!(fx.item_ptrs("s2"), p1);
    assert_eq!(fx.item_ptrs("s3"), p1);
    let distinct: HashSet<ChunkId> = p1.iter().copied().collect();

    // One snapshot's listing, read from storage.
    let (mut repo, reads) = fx.open_probe(None);
    repo.set_tree_cache(None);
    load_snapshot_items_from_storage(&repo, "s1");
    let one_copy = bytes_read_from(&reads, &repo, &p1);
    assert!(one_copy.1 > 0);

    reads.lock().unwrap().clear();
    let snaps = load_snapshots_strict(&repo, &CancelToken::new()).unwrap();
    let names: Vec<String> = snaps.iter().map(|s| s.meta.name.clone()).collect();
    let ptrs: Vec<&[ChunkId]> = snaps.iter().map(|s| s.meta.item_ptrs.as_slice()).collect();
    let set = TreeChunkSet::build(&ptrs);
    assert_eq!(set.len(), distinct.len());
    let positions = repo.chunk_index().positions();
    let mark = mark_live(
        &repo,
        &set,
        &names,
        &positions,
        TreeChunkSource::CacheFirst,
        MarkOptions {
            count: false,
            missing_refs: MissingRefs::Abort,
            decode_threads: 4,
        },
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(mark.walk.chunks, distinct.len());
    assert_eq!(mark.walk.batches, 1);
    assert_eq!(bytes_read_from(&reads, &repo, &p1).1, one_copy.1);
    assert_eq!(mark.count(0), None, "no counts without count: true");
}

#[test]
fn report_reads_tree_chunks_from_the_cache() {
    let fx = Fx::new();
    let src = fx.src("src");
    write_tree(&src, "t", 2);
    fx.backup(&src, "s1");
    write_files(&src, "more", 5);
    fx.backup(&src, "s2");
    let ptrs: Vec<ChunkId> = [fx.item_ptrs("s1"), fx.item_ptrs("s2")].concat();

    let (mut repo, reads) = fx.open_probe(None);
    reads.lock().unwrap().clear();
    let report = report_unreferenced_on_repo(&mut repo, &CancelToken::new()).unwrap();
    assert!(report.tree_chunks > 0);
    assert_eq!(bytes_read_from(&reads, &repo, &ptrs).0, 0);
}

#[test]
fn report_drops_cached_tree_chunks_no_snapshot_uses() {
    let (fx, leaked) = leaky();
    let live: HashSet<ChunkId> = [fx.item_ptrs("s3"), fx.item_ptrs("s4")]
        .concat()
        .into_iter()
        .collect();
    let unique: Vec<ChunkId> = leaked
        .iter()
        .filter(|id| !live.contains(id))
        .copied()
        .collect();
    assert!(!unique.is_empty());
    assert!(unique.iter().all(|id| fx.cached().contains(id)));

    fx.report().unwrap();
    let cached = fx.cached();
    assert!(unique.iter().all(|id| !cached.contains(id)));
    assert!(live.is_subset(&cached));
}

// ---------------------------------------------------------------------------
// Fail closed
// ---------------------------------------------------------------------------

/// Damage `fx`, run the report and return its error. A refused report
/// changes nothing on storage and drops nothing from the tree-chunk cache
/// (its reads may fill it).
fn refused(fx: &Fx, damage: impl FnOnce(&Fx)) -> VykarError {
    damage(fx);
    let before = fx.state();
    let cached = fx.cached();
    let err = fx.report().unwrap_err();
    assert_eq!(
        fx.state(),
        before,
        "a refused report changed something: {err}"
    );
    assert!(
        cached.is_subset(&fx.cached()),
        "a refused report dropped cached tree chunks: {err}"
    );
    err
}

fn two_snapshots() -> Fx {
    let fx = Fx::new();
    let src = fx.src("src");
    write_files(&src, "f", 20);
    fx.backup(&src, "s1");
    write_files(&src, "g", 5);
    fx.backup(&src, "s2");
    fx
}

fn assert_framed(err: &VykarError, needle: &str) {
    let msg = err.to_string();
    assert!(
        msg.starts_with("cannot report unreferenced chunks, nothing was changed:")
            && msg.contains(needle),
        "expected a framed error naming {needle:?}, got: {msg}"
    );
}

#[test]
fn report_refuses_a_garbage_snapshot_object() {
    let fx = two_snapshots();
    let key = format!("snapshots/{}", "ab".repeat(32));
    let err = refused(&fx, |fx| {
        std::fs::write(fx.repo_dir.join(&key), rand::random::<[u8; 32]>()).unwrap();
    });
    assert_framed(&err, &format!("snapshot object {key}"));
}

#[test]
fn report_refuses_a_non_id_key_under_snapshots() {
    let fx = two_snapshots();
    let err = refused(&fx, |fx| {
        std::fs::write(fx.repo_dir.join("snapshots/not-an-id"), b"x").unwrap();
    });
    assert_framed(
        &err,
        "unexpected object snapshots/not-an-id under snapshots/",
    );
}

#[test]
fn report_refuses_a_newer_snapshot_format() {
    let fx = two_snapshots();
    let err = refused(&fx, |fx| {
        let repo = fx.open();
        let entry = repo.manifest().find_snapshot("s2").unwrap().clone();
        let mut meta = load_snapshot_meta(&repo, "s2").unwrap();
        meta.format_version += 1;
        let packed = pack_object_with_context(
            ObjectType::SnapshotMeta,
            entry.id.as_bytes(),
            &rmp_serde::to_vec(&meta).unwrap(),
            repo.crypto().as_ref(),
        )
        .unwrap();
        repo.storage()
            .put(&entry.id.storage_key(), &packed)
            .unwrap();
    });
    assert!(
        matches!(err, VykarError::UnsupportedSnapshotVersion { .. }),
        "got {err:?}"
    );
}

/// A local backend whose GET of `hidden` finds nothing, while its listing
/// of `snapshots/` shows the key (added when storage does not hold it): a
/// false "not found", or a snapshot deleted between the listing and its GET.
struct Ghost {
    inner: LocalBackend,
    hidden: String,
}

impl InnerBackend for Ghost {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for Ghost;
    except [get, list, list_sized, list_meta, server_ops];

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        if key == self.hidden {
            return Ok(None);
        }
        self.inner.get(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = self.inner.list(prefix)?;
        if prefix == "snapshots/" && !keys.contains(&self.hidden) {
            keys.push(self.hidden.clone());
        }
        Ok(keys)
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<vykar_storage::ListedObject>> {
        Ok(self.with_ghost(prefix, self.inner.list_sized(prefix)?))
    }

    fn list_meta(&self, prefix: &str) -> Result<Vec<vykar_storage::ListedObject>> {
        Ok(self.with_ghost(prefix, self.inner.list_meta(prefix)?))
    }

    fn server_ops(&self) -> Option<&dyn vykar_storage::ServerOps> {
        None
    }
}

impl Ghost {
    fn open(fx: &Fx, hidden: &str) -> Repo {
        Repo::open(
            Box::new(Ghost {
                inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
                hidden: hidden.to_string(),
            }),
            fx.pass,
            None,
            OpenOptions::new().with_index(),
        )
        .unwrap()
    }

    fn with_ghost(
        &self,
        prefix: &str,
        mut objects: Vec<vykar_storage::ListedObject>,
    ) -> Vec<vykar_storage::ListedObject> {
        if prefix == "snapshots/" && !objects.iter().any(|o| o.key == self.hidden) {
            objects.push(vykar_storage::ListedObject {
                key: self.hidden.clone(),
                size: None,
                mtime: None,
            });
        }
        objects
    }
}

/// A listed snapshot whose GET finds nothing, and that a second listing still
/// shows, may be live (an out-of-band delete, a false "not found"): the
/// strict listing fails closed on it.
#[test]
fn the_strict_listing_fails_on_a_listed_snapshot_that_is_gone() {
    let fx = two_snapshots();
    let ghost = format!("snapshots/{}", "cd".repeat(32));
    let err = load_snapshots_strict(&Ghost::open(&fx, &ghost), &CancelToken::new())
        .err()
        .unwrap();
    assert!(
        err.to_string()
            .contains(&format!("{ghost} was listed but is gone")),
        "{err}"
    );
}

/// A `RegularFile` chunk reference of snapshot `name`.
fn a_file_chunk(fx: &Fx, name: &str) -> ChunkId {
    let repo = fx.open();
    commands::list::load_snapshot_items(&repo, name, &CancelToken::new())
        .unwrap()
        .iter()
        .find(|i| i.entry_type == ItemType::RegularFile && !i.chunks.is_empty())
        .unwrap()
        .chunks[0]
        .id
}

#[test]
fn report_refuses_a_data_reference_missing_from_the_index() {
    let fx = two_snapshots();
    let id = a_file_chunk(&fx, "s2");
    let err = refused(&fx, |fx| {
        fx.edit_index(|repo| {
            repo.unchecked_writer()
                .chunk_index_mut()
                .remove(&id)
                .unwrap();
        });
    });
    assert_framed(
        &err,
        &format!("references chunk {id}, which is not in the index"),
    );
}

#[test]
fn report_refuses_a_tree_chunk_missing_from_the_index() {
    let fx = two_snapshots();
    let id = fx.item_ptrs("s2")[0];
    let err = refused(&fx, |fx| {
        fx.edit_index(|repo| {
            repo.unchecked_writer()
                .chunk_index_mut()
                .remove(&id)
                .unwrap();
        });
        assert!(fx.cached().contains(&id), "the chunk stays cached");
    });
    assert_framed(
        &err,
        &format!("names tree chunk {id}, which is not in the index"),
    );
}

#[test]
fn report_refuses_an_unreadable_tree_chunk() {
    let fx = two_snapshots();
    let err = refused(&fx, |fx| {
        let repo = fx.open();
        let id = fx.item_ptrs("s2")[0];
        let pack = repo.chunk_index().get(&id).unwrap().pack_id;
        std::fs::remove_file(fx.repo_dir.join(pack.storage_key())).unwrap();
        std::fs::remove_dir_all(fx.cache_root()).unwrap();
    });
    assert_framed(&err, "reading tree chunks:");
}

#[test]
fn report_is_cancellable() {
    let fx = two_snapshots();
    let mut repo = fx.open();
    let token = CancelToken::new();
    token.cancel();
    let err = report_unreferenced_on_repo(&mut repo, &token).unwrap_err();
    assert!(matches!(err, VykarError::Interrupted), "got {err:?}");
}

/// The report runs beside a live session, and the session changes nothing
/// in it.
#[test]
fn report_runs_beside_a_live_session() {
    let fx = two_snapshots();
    let without = fx.report().unwrap();
    let sessions = fx.repo_dir.join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    std::fs::write(
        sessions.join("deadbeef-1234-5678-9abc-def012345678.json"),
        format!(
            r#"{{"hostname":"other-host","pid":99999,"registered_at":"{now}","last_refresh":"{now}"}}"#
        ),
    )
    .unwrap();
    let with = fx.report().unwrap();
    assert_eq!(format!("{with:?}"), format!("{without:?}"));
}

// ---------------------------------------------------------------------------
// check on the traversal
// ---------------------------------------------------------------------------

/// Re-seal snapshot `name`'s object with its `item_ptrs` edited by `f`.
pub(super) fn edit_item_ptrs(repo: &Repo, name: &str, f: impl FnOnce(&mut Vec<ChunkId>)) {
    edit_meta(repo, name, |meta| f(&mut meta.item_ptrs));
}

/// Snapshot `name`'s object re-sealed after `f` edited its metadata.
pub(super) fn edit_meta(repo: &Repo, name: &str, f: impl FnOnce(&mut SnapshotMeta)) {
    let entry = repo.manifest().find_snapshot(name).unwrap().clone();
    let mut meta = load_snapshot_meta(repo, name).unwrap();
    f(&mut meta);
    let packed = pack_object_with_context(
        ObjectType::SnapshotMeta,
        entry.id.as_bytes(),
        &rmp_serde::to_vec(&meta).unwrap(),
        repo.crypto().as_ref(),
    )
    .unwrap();
    repo.storage()
        .put(&entry.id.storage_key(), &packed)
        .unwrap();
}

/// Snapshot `name` with its tree chunk `k` replaced by `edit` of its
/// plaintext: the result is stored as a new tree chunk and the snapshot
/// object re-sealed with the new pointer, which is returned.
pub(super) fn replace_tree_chunk(
    fx: &Fx,
    name: &str,
    k: usize,
    edit: impl FnOnce(Vec<u8>) -> Vec<u8>,
) -> ChunkId {
    replace_tree_chunk_with(fx, name, k, Compression::None, edit)
}

/// [`replace_tree_chunk`], storing the new tree chunk with `compression`.
pub(super) fn replace_tree_chunk_with(
    fx: &Fx,
    name: &str,
    k: usize,
    compression: Compression,
    edit: impl FnOnce(Vec<u8>) -> Vec<u8>,
) -> ChunkId {
    let mut repo = fx.open();
    let old = load_snapshot_meta(&repo, name).unwrap().item_ptrs[k];
    let chunk = edit(repo.read_tree_chunk(&old).unwrap());
    let mut ws = repo.begin_write_session(&WriteSessionOptions::default());
    let (id, _, _) = ws
        .store_chunk(&repo, &chunk, compression, PackType::Tree)
        .unwrap();
    repo.unchecked_writer().save_session(ws).unwrap();
    edit_item_ptrs(&repo, name, |ptrs| ptrs[k] = id);
    id
}

pub(super) fn decode_items(plain: &[u8]) -> Vec<Item> {
    let mut items = Vec::new();
    for_each_decoded_item(plain, |item| {
        items.push(item);
        Ok(())
    })
    .unwrap();
    items
}

pub(super) fn encode_items(items: &[Item]) -> Vec<u8> {
    let mut chunk = Vec::new();
    for item in items {
        chunk.extend_from_slice(&rmp_serde::to_vec(item).unwrap());
    }
    chunk
}

/// Snapshot `name` with one item of its tree chunk `k` made invalid
/// (its size disagrees with its chunks). Returns the item's path.
fn invalidate_item(fx: &Fx, name: &str, k: usize) -> String {
    let mut path = String::new();
    replace_tree_chunk(fx, name, k, |plain| {
        let mut items = decode_items(&plain);
        let item = items
            .iter_mut()
            .find(|i| i.entry_type == ItemType::RegularFile && !i.chunks.is_empty())
            .unwrap();
        item.size += 1;
        path = item.path.clone();
        encode_items(&items)
    });
    path
}

fn sequential_check(repo: &mut Repo) -> (Vec<String>, usize, Vec<Vec<HashSet<ChunkId>>>) {
    let mut issues = Vec::new();
    let mut items_total = 0;
    let mut per_item_all = Vec::new();
    let entries = repo.manifest().snapshots.clone();
    for entry in &entries {
        let meta = load_snapshot_meta(repo, &entry.name).unwrap();
        for id in &meta.item_ptrs {
            if !repo.chunk_index().contains(id) {
                issues.push(format!(
                    "{:?}",
                    IntegrityIssue::DanglingItemPtr {
                        snapshot_name: entry.name.clone(),
                        chunk_id: *id,
                    }
                ));
            }
        }
        let mut idx = 0;
        let mut per_item = Vec::new();
        for_each_item_by_chunk(
            repo,
            &meta.item_ptrs,
            TreeChunkSource::Storage,
            LISTING_BATCH_CHUNKS,
            LISTING_BATCH_STORED_BYTES,
            &CancelToken::new(),
            |item| {
                if let Err(e) = item.validate() {
                    issues.push(format!(
                        "{:?}",
                        IntegrityIssue::InvalidItem {
                            snapshot_id: entry.id,
                            snapshot_name: Some(entry.name.clone()),
                            item_index: idx,
                            item_path: item.path.clone(),
                            reason: e.to_string(),
                        }
                    ));
                }
                let mut set = HashSet::new();
                if item.entry_type == ItemType::RegularFile {
                    for r in &item.chunks {
                        set.insert(r.id);
                        if !repo.chunk_index().contains(&r.id) {
                            issues.push(format!(
                                "{:?}",
                                IntegrityIssue::DanglingFileChunk {
                                    snapshot_name: entry.name.clone(),
                                    item_index: idx,
                                    path: item.path.clone(),
                                    chunk_id: r.id,
                                }
                            ));
                        }
                    }
                }
                per_item.push(set);
                idx += 1;
                Ok(())
            },
        )
        .unwrap();
        items_total += idx;
        per_item_all.push(per_item);
    }
    (issues, items_total, per_item_all)
}

#[test]
fn check_reports_unchanged_issues() {
    let fx = Fx::new();
    let (x, y) = (fx.src("x"), fx.src("y"));
    write_tree(&x, "x", THREE_TREE_CHUNK_DIRS);
    write_tree(&y, "y", 2);
    fx.backup(&x, "A");
    write_files(&x.join("x-01"), "new", 30);
    fx.backup(&x, "B");
    fx.backup(&y, "C");
    assert!(fx.item_ptrs("B").len() >= 3, "B needs several tree chunks");
    let path = invalidate_item(&fx, "B", 1);
    // A file both A and B hold.
    let repo = fx.open();
    let items_a = commands::list::load_snapshot_items(&repo, "A", &CancelToken::new()).unwrap();
    let shared = items_a
        .iter()
        .rev()
        .find(|i| i.entry_type == ItemType::RegularFile && !i.chunks.is_empty())
        .unwrap()
        .chunks[0]
        .id;
    drop(repo);
    fx.edit_index(|repo| {
        repo.unchecked_writer()
            .chunk_index_mut()
            .remove(&shared)
            .unwrap();
    });

    let mut repo = fx.open();
    let (expected, items_total, per_item) = sequential_check(&mut repo);
    let entries = repo.manifest().snapshots.clone();
    let item_ptrs: HashMap<String, Vec<ChunkId>> = entries
        .iter()
        .map(|e| {
            let ptrs = load_snapshot_meta(&repo, &e.name).unwrap().item_ptrs;
            (e.name.clone(), ptrs)
        })
        .collect();
    let first_chunk_items = {
        let plain = repo.read_chunk(&item_ptrs["B"][0]).unwrap();
        let mut n = 0;
        for_each_decoded_item(&plain, |_| {
            n += 1;
            Ok(())
        })
        .unwrap();
        n
    };
    assert!(
        expected
            .iter()
            .any(|i| i.contains("InvalidItem") && i.contains(&path)),
        "{expected:?}"
    );
    assert_eq!(
        expected
            .iter()
            .filter(|i| i.contains("DanglingFileChunk"))
            .count(),
        2
    );

    for collect in [false, true] {
        let scan = commands::check::scan_for_test(&mut repo, &fx.config, collect).unwrap();
        let got: Vec<String> = scan.issues.iter().map(|i| format!("{i:?}")).collect();
        assert_eq!(got, expected, "collect={collect}");
        assert_eq!(scan.snapshots_checked, 3);
        assert_eq!(scan.items_checked, items_total);
        for (entry, sets) in entries.iter().zip(&per_item) {
            assert_eq!(scan.snapshot_item_counts[&entry.id], sets.len());
            if collect {
                assert_eq!(&scan.snapshot_per_item_chunks[&entry.id], sets);
                let files: HashSet<ChunkId> = sets.iter().flatten().copied().collect();
                let ptrs: HashSet<ChunkId> = item_ptrs[&entry.name].iter().copied().collect();
                let all: HashSet<ChunkId> = files.union(&ptrs).copied().collect();
                assert_eq!(scan.snapshot_chunk_refs[&entry.name], all);
            } else {
                assert!(scan.snapshot_per_item_chunks.is_empty());
            }
        }
    }
    let invalid_index = commands::check::scan_for_test(&mut repo, &fx.config, false)
        .unwrap()
        .issues
        .iter()
        .find_map(|i| match i {
            IntegrityIssue::InvalidItem { item_index, .. } => Some(*item_index),
            _ => None,
        })
        .unwrap();
    assert!(
        invalid_index >= first_chunk_items,
        "item_index {invalid_index} is the item's position in the snapshot"
    );
}

/// Flip a byte in the middle of the stored blob of `id`; the pack stays.
fn flip_blob(fx: &Fx, id: &ChunkId) {
    let repo = fx.open();
    let e = repo.chunk_index().get(id).unwrap();
    let path = fx.repo_dir.join(e.pack_id.storage_key());
    let mut pack = std::fs::read(&path).unwrap();
    pack[e.pack_offset as usize + e.stored_size as usize / 2] ^= 0x01;
    std::fs::write(&path, pack).unwrap();
}

/// A and B back up the same unchanged source (same tree chunks), C another.
/// A has at least 4 tree chunks, in one pack.
fn shared_trees() -> Fx {
    let fx = with_four_tree_chunks("A", |fx, dirs| {
        let (x, y) = (fx.src("x"), fx.src("y"));
        write_tree(&x, "x", dirs);
        write_tree(&y, "y", 1);
        fx.backup(&x, "A");
        fx.backup(&x, "B");
        fx.backup(&y, "C");
    });
    assert_eq!(fx.item_ptrs("A"), fx.item_ptrs("B"));
    fx
}

#[test]
fn check_attributes_a_bad_tree_chunk_to_every_snapshot_that_uses_it() {
    let fx = shared_trees();
    let c: HashSet<ChunkId> = fx.item_ptrs("C").into_iter().collect();
    let ptrs = fx.item_ptrs("A");
    assert!(ptrs.len() <= crate::commands::mark::MARK_BATCH_CHUNKS);
    let bad = *ptrs.iter().find(|id| !c.contains(id)).unwrap();
    flip_blob(&fx, &bad);

    let mut repo = fx.open();
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    let names: Vec<&str> = scan
        .issues
        .iter()
        .map(|i| match i {
            IntegrityIssue::UnreadableSnapshot {
                snapshot_name,
                detail,
            } => {
                assert!(detail.starts_with("load item stream: "), "{detail}");
                snapshot_name.as_str()
            }
            other => panic!("unexpected issue {other:?}"),
        })
        .collect();
    assert_eq!(names, ["A", "B"]);
    assert_eq!(scan.snapshots_checked, 1);

    let result = commands::check::run(
        &fx.config,
        fx.pass,
        &commands::check::CheckRequest::default(),
    )
    .unwrap();
    assert_eq!(result.errors.len(), 2, "{:?}", result.errors);
    assert_eq!(result.snapshots_checked, 1);
}

/// The pack holding A's tree chunks, which B shares and C does not use.
fn shared_tree_pack(fx: &Fx) -> String {
    let repo = fx.open();
    let pack = |id: &ChunkId| repo.chunk_index().get(id).unwrap().pack_id.storage_key();
    let a: HashSet<String> = fx.item_ptrs("A").iter().map(pack).collect();
    let c: HashSet<String> = fx.item_ptrs("C").iter().map(pack).collect();
    assert_eq!(a.len(), 1, "A's tree chunks are in one pack");
    let key = a.into_iter().next().unwrap();
    assert!(!c.contains(&key));
    key
}

/// Range reads of `key` recorded in `reads`.
fn reads_of(reads: &Reads, key: &str) -> usize {
    reads
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k == key)
        .count()
}

/// The snapshot names of `issues`, each of which must be `issue` with a
/// detail starting with `prefix`.
fn stream_issue_names<'a>(
    issues: &'a [IntegrityIssue],
    read_failed: bool,
    prefix: &str,
) -> Vec<&'a str> {
    issues
        .iter()
        .map(|i| match (i, read_failed) {
            (
                IntegrityIssue::SnapshotReadFailed {
                    snapshot_name,
                    detail,
                },
                true,
            )
            | (
                IntegrityIssue::UnreadableSnapshot {
                    snapshot_name,
                    detail,
                },
                false,
            ) => {
                assert!(detail.starts_with(prefix), "{detail}");
                snapshot_name.as_str()
            }
            (other, _) => panic!("unexpected issue {other:?}"),
        })
        .collect()
}

/// A range read of the pack failing with an I/O error, or with the
/// `Other` error a network backend returns after its retries: the same.
#[test]
fn check_attributes_a_read_failure_only_when_it_recurs() {
    let fx = shared_trees();
    let key = shared_tree_pack(&fx);
    let chunks = fx.item_ptrs("A").len();
    assert!(chunks >= 4);

    for backend in [false, true] {
        // Persistent: attributed, with bounded reads.
        let (mut repo, reads) = fx.open_probe_kind(&key, usize::MAX, backend);
        let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
        for i in &scan.issues {
            if let IntegrityIssue::SnapshotReadFailed { detail, .. } = i {
                assert!(detail.contains("injected range failure"), "{detail}");
            }
        }
        let names = stream_issue_names(&scan.issues, true, "load item stream: ");
        assert_eq!(names, ["A", "B"], "backend={backend}");
        assert_eq!(scan.snapshots_checked, 1);
        // The batch, the pack, and the first chunk of the pack.
        let tries = reads_of(&reads, &key);
        assert_eq!(
            tries, 3,
            "backend={backend}: {tries} reads of the failing pack ({chunks} chunks)"
        );
        drop(repo);

        // Transient: nothing to report.
        let (mut repo, _) = fx.open_probe_kind(&key, 1, backend);
        let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
        assert!(
            scan.issues.is_empty(),
            "backend={backend}: {:?}",
            scan.issues
        );
        assert_eq!(scan.snapshots_checked, 3);
    }
}

#[test]
fn check_spreads_a_storage_failure_to_the_rest_of_its_pack() {
    // A, B and D back up the same source; then B keeps only the pack's
    // first tree chunk and D only its last.
    let fx = with_four_tree_chunks("A", |fx, dirs| {
        let x = fx.src("x");
        write_tree(&x, "x", dirs);
        for name in ["A", "B", "D"] {
            fx.backup(&x, name);
        }
    });
    let repo = fx.open();
    let mut ordered: Vec<(ChunkId, u64, u32)> = fx
        .item_ptrs("A")
        .iter()
        .map(|id| {
            let e = repo.chunk_index().get(id).unwrap();
            (*id, e.pack_offset, e.stored_size)
        })
        .collect();
    let packs: HashSet<String> = fx
        .item_ptrs("A")
        .iter()
        .map(|id| repo.chunk_index().get(id).unwrap().pack_id.storage_key())
        .collect();
    assert_eq!(packs.len(), 1, "A's tree chunks are in one pack");
    let key = packs.into_iter().next().unwrap();
    ordered.sort_unstable_by_key(|(_, offset, _)| *offset);
    let n = ordered.len();
    assert!(n >= 4, "only {n} tree chunks");
    let (first, target, last) = (ordered[0], ordered[1], ordered[n - 1]);
    edit_item_ptrs(&repo, "B", |ptrs| *ptrs = vec![first.0]);
    edit_item_ptrs(&repo, "D", |ptrs| *ptrs = vec![last.0]);
    drop(repo);

    // A storage failure on the pack's second chunk, an I/O error or a
    // backend's: the first chunk is read, the second fails, and its error
    // goes to the rest of the pack unread.
    for backend in [false, true] {
        let (mut repo, reads) = fx.open_probe_with(Some(Fail {
            key: key.clone(),
            at: Some(target.1 + u64::from(target.2) / 2),
            times: Mutex::new(usize::MAX),
            backend,
        }));
        let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
        let names = stream_issue_names(&scan.issues, true, "load item stream: ");
        assert_eq!(names, ["A", "D"], "backend={backend}");
        assert_eq!(scan.snapshots_checked, 1);
        // The batch, the pack, the first chunk and the second.
        assert_eq!(reads_of(&reads, &key), 4, "backend={backend}");
    }

    // Damage stays with its chunk: every chunk of the pack is re-read on
    // its own, and only A, which uses the bad one, fails.
    flip_blob(&fx, &target.0);
    let (mut repo, reads) = fx.open_probe(None);
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    let names = stream_issue_names(&scan.issues, false, "load item stream: ");
    assert_eq!(names, ["A"]);
    assert_eq!(scan.snapshots_checked, 2);
    assert_eq!(reads_of(&reads, &key), 2 + n);
}

/// A pack that ends inside a tree chunk is damage, though the local backend
/// reports the short range read as a plain `Other` error: the pack's size
/// proves the bytes are not stored.
#[test]
fn check_reports_a_truncated_tree_pack_as_damage() {
    let fx = shared_trees();
    let key = shared_tree_pack(&fx);
    let repo = fx.open();
    let last = fx
        .item_ptrs("A")
        .iter()
        .map(|id| repo.chunk_index().get(id).unwrap().pack_offset)
        .max()
        .unwrap();
    drop(repo);
    std::fs::OpenOptions::new()
        .write(true)
        .open(fx.repo_dir.join(&key))
        .unwrap()
        .set_len(last + 1)
        .unwrap();

    let mut repo = fx.open();
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    let names = stream_issue_names(&scan.issues, false, "load item stream: ");
    assert_eq!(names, ["A", "B"]);
    for i in &scan.issues {
        if let IntegrityIssue::UnreadableSnapshot { detail, .. } = i {
            assert!(detail.contains("short read from pack"), "{detail}");
        }
    }
}

/// A `helpers::FailGet` (a backend's `Other` error) on the object of snapshot
/// `name`, armed once `armed` is set.
fn fail_meta_get(fx: &Fx, name: &str, armed: &Arc<AtomicBool>) -> super::helpers::FailGet {
    let key = fx
        .open()
        .manifest()
        .find_snapshot(name)
        .unwrap()
        .id
        .storage_key();
    let armed = Arc::clone(armed);
    super::helpers::FailGet::new(
        Arc::new(LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap()),
        move |k| armed.load(Ordering::SeqCst) && k == key,
        usize::MAX,
    )
}

/// A failed GET of a snapshot object is a read failure, not corruption:
/// check reports it as such, and repair neither plans nor applies a removal.
/// The failure is armed after the open and the snapshot-list refresh, which
/// read the object themselves (the refresh strictly, failing on its own).
#[test]
fn check_and_repair_treat_a_failed_metadata_get_as_a_read_failure() {
    let fx = shared_trees();
    let files = repo_files(&fx);

    let armed = Arc::new(AtomicBool::new(false));
    let mut repo = Repo::open(
        Box::new(fail_meta_get(&fx, "A", &armed)),
        fx.pass,
        None,
        OpenOptions::new().with_index(),
    )
    .unwrap();
    armed.store(true, Ordering::SeqCst);
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    match scan.issues.as_slice() {
        [
            IntegrityIssue::SnapshotReadFailed {
                snapshot_name,
                detail,
            },
        ] => {
            assert_eq!(snapshot_name, "A");
            assert!(detail.starts_with("load metadata: "), "{detail}");
            assert!(detail.contains("injected GET failure"), "{detail}");
        }
        other => panic!("unexpected issues {other:?}"),
    }
    drop(repo);

    for mode in [RepairMode::PlanOnly, RepairMode::Apply] {
        let armed = Arc::new(AtomicBool::new(false));
        let mut repo = Repo::open(
            Box::new(fail_meta_get(&fx, "A", &armed)),
            fx.pass,
            None,
            commands::check::repair_open_options(mode),
        )
        .unwrap();
        repo.refresh_snapshot_list().unwrap();
        armed.store(true, Ordering::SeqCst);
        let result = commands::check::run_with_repair_on_repo(
            &mut repo,
            &fx.config,
            false,
            mode,
            None,
            &CancelToken::new(),
        );
        match mode {
            RepairMode::PlanOnly => {
                let shown = result.unwrap();
                assert!(
                    !shown.plan.actions.iter().any(|a| matches!(
                        a,
                        commands::check::RepairAction::RemoveCorruptSnapshot { .. }
                            | commands::check::RepairAction::RemoveDanglingSnapshot { .. }
                    )),
                    "{:?}",
                    shown.plan.actions
                );
            }
            _ => {
                let err = result.unwrap_err().to_string();
                assert!(
                    err.contains("aborting repair: snapshot 'A' had a transient read failure")
                        && err.contains("injected GET failure"),
                    "{err}"
                );
            }
        }
        drop(repo);
        assert_eq!(repo_files(&fx), files, "{mode:?}: nothing changed");
    }
}

/// A tree chunk whose range reads keep failing with a backend's error makes
/// repair refuse; it removes neither snapshot that uses the chunk.
#[test]
fn repair_refuses_when_a_tree_chunk_read_fails() {
    let fx = shared_trees();
    let key = shared_tree_pack(&fx);
    let files = repo_files(&fx);
    let (backend, _) = fx.probe(Some(Fail {
        key,
        at: None,
        times: Mutex::new(usize::MAX),
        backend: true,
    }));
    let mut repo = Repo::open(
        Box::new(backend),
        fx.pass,
        None,
        commands::check::repair_open_options(RepairMode::Apply),
    )
    .unwrap();
    let err = commands::check::run_with_repair_on_repo(
        &mut repo,
        &fx.config,
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("aborting repair") && err.contains("injected range failure"),
        "{err}"
    );
    drop(repo);
    assert_eq!(repo_files(&fx), files, "nothing changed");
    let repo = fx.open();
    for name in ["A", "B", "C"] {
        assert!(repo.manifest().find_snapshot(name).is_some(), "{name} kept");
    }
}

/// A storage failure anywhere in a stream comes before damage, even damage
/// earlier in it. A's first tree chunk is damaged, and a pointer added at its
/// end names a tree chunk of C in another pack, whose range reads fail with a
/// backend's error: A is not judged (a read failure, not an unreadable
/// snapshot), B, which uses only A's own chunks, is unreadable, and C fails to
/// read.
#[test]
fn check_puts_a_read_failure_before_earlier_damage() {
    let fx = shared_trees();
    let a_pack = shared_tree_pack(&fx);
    let ptrs = fx.item_ptrs("A");
    let c_ptr = fx.item_ptrs("C")[0];
    let repo = fx.open();
    let c_pack = repo
        .chunk_index()
        .get(&c_ptr)
        .unwrap()
        .pack_id
        .storage_key();
    assert_ne!(c_pack, a_pack);
    edit_item_ptrs(&repo, "A", |p| p.push(c_ptr));
    drop(repo);
    flip_blob(&fx, &ptrs[0]);

    let (mut repo, _) = fx.open_probe_kind(&c_pack, usize::MAX, true);
    let scan = commands::check::scan_for_test(&mut repo, &fx.config, false).unwrap();
    match scan.issues.as_slice() {
        [
            IntegrityIssue::SnapshotReadFailed {
                snapshot_name: a,
                detail: a_detail,
            },
            IntegrityIssue::UnreadableSnapshot {
                snapshot_name: b, ..
            },
            IntegrityIssue::SnapshotReadFailed {
                snapshot_name: c, ..
            },
        ] => {
            assert_eq!([a, b, c], ["A", "B", "C"]);
            assert!(
                a_detail.starts_with("load item stream: ")
                    && a_detail.contains("injected range failure"),
                "{a_detail}"
            );
        }
        other => panic!("unexpected issues {other:?}"),
    }
}

/// A tree pack that is gone is damage, not a read failure: the lone read
/// finds the pack missing and the latest head names no other place for its
/// chunks. Every snapshot using it is unreadable (beside the missing pack),
/// and repair plans their removal (their data is missing) instead of
/// refusing.
#[test]
fn check_and_repair_treat_a_gone_tree_pack_as_damage() {
    let fx = shared_trees();
    let key = shared_tree_pack(&fx);
    std::fs::remove_file(fx.repo_dir.join(&key)).unwrap();

    let mut repo = fx.open();
    let (missing, stream): (Vec<_>, Vec<_>) =
        commands::check::scan_for_test(&mut repo, &fx.config, false)
            .unwrap()
            .issues
            .into_iter()
            .partition(|i| matches!(i, IntegrityIssue::MissingPack { .. }));
    match missing.as_slice() {
        [IntegrityIssue::MissingPack { pack_id }] => assert_eq!(pack_id.storage_key(), key),
        other => panic!("unexpected issues {other:?}"),
    }
    let names = stream_issue_names(&stream, false, "load item stream: ");
    assert_eq!(names, ["A", "B"]);
    for i in &stream {
        if let IntegrityIssue::UnreadableSnapshot { detail, .. } = i {
            assert!(detail.contains("pack not found"), "{detail}");
        }
    }
    drop(repo);

    let shown = commands::check::run_with_repair(
        &fx.config,
        fx.pass,
        false,
        RepairMode::PlanOnly,
        None,
        &CancelToken::new(),
    )
    .unwrap();
    let mut removed: Vec<&str> = shown
        .plan
        .actions
        .iter()
        .filter_map(|a| match a {
            commands::check::RepairAction::RemoveDanglingSnapshot { snapshot_name, .. } => {
                Some(snapshot_name.as_str())
            }
            _ => None,
        })
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, ["A", "B"], "{:?}", shown.plan.actions);
}

#[test]
fn a_tree_chunk_that_does_not_decode_alone() {
    // A's tree chunk 1 loses its last byte; chunks 0 and 2 each hold an
    // invalid item.
    let fx = Fx::new();
    let (x, y) = (fx.src("x"), fx.src("y"));
    write_tree(&x, "x", THREE_TREE_CHUNK_DIRS);
    write_tree(&y, "y", 1);
    fx.backup(&x, "A");
    fx.backup(&y, "C");
    assert!(fx.item_ptrs("A").len() >= 3, "A needs three tree chunks");
    let path0 = invalidate_item(&fx, "A", 0);
    let path2 = invalidate_item(&fx, "A", 2);
    let cut = replace_tree_chunk(&fx, "A", 1, |mut plain| {
        plain.pop();
        plain
    });

    // The items decoded before the cut, and those of the other chunks.
    let mut repo = fx.open();
    let count = |plain: &[u8]| {
        let mut n = 0usize;
        let r = for_each_decoded_item(plain, |_| {
            n += 1;
            Ok(())
        });
        (n, r.is_ok())
    };
    let ptrs_a = fx.item_ptrs("A");
    let (items0, ok0) = count(&repo.read_chunk(&ptrs_a[0]).unwrap());
    let (items1, ok1) = count(&repo.read_chunk(&cut).unwrap());
    assert!(ok0 && !ok1 && items1 > 0);
    let items_c: usize = fx
        .item_ptrs("C")
        .iter()
        .map(|id| count(&repo.read_chunk(id).unwrap()).0)
        .sum();
    let id_c = repo.manifest().find_snapshot("C").unwrap().id;
    let id_a = repo.manifest().find_snapshot("A").unwrap().id;

    for collect in [false, true] {
        let scan = commands::check::scan_for_test(&mut repo, &fx.config, collect).unwrap();
        // The decode error first, then the items before it; chunk 2 is
        // not walked.
        match scan.issues.as_slice() {
            [
                IntegrityIssue::UnreadableSnapshot {
                    snapshot_name,
                    detail,
                },
                IntegrityIssue::InvalidItem {
                    snapshot_name: Some(invalid_in),
                    item_path,
                    item_index,
                    ..
                },
            ] => {
                assert_eq!(snapshot_name, "A");
                assert!(detail.starts_with("decode items: "), "{detail}");
                assert_eq!(invalid_in, "A");
                assert_eq!(item_path, &path0);
                assert!(*item_index < items0);
            }
            other => panic!("collect={collect}: unexpected issues {other:?}"),
        }
        assert!(!scan.issues.iter().any(
            |i| matches!(i, IntegrityIssue::InvalidItem { item_path, .. } if *item_path == path2)
        ));
        assert_eq!(scan.snapshots_checked, 2);
        assert_eq!(scan.items_checked, items0 + items1 + items_c);
        assert!(!scan.snapshot_item_counts.contains_key(&id_a));
        assert_eq!(scan.snapshot_item_counts[&id_c], items_c);
        assert!(!scan.snapshot_per_item_chunks.contains_key(&id_a));
        assert_eq!(
            scan.snapshot_per_item_chunks.get(&id_c).map(Vec::len),
            collect.then_some(items_c)
        );
    }
    drop(repo);

    let err = refused(&fx, |_| {});
    assert_framed(&err, &format!("tree chunk {cut} of snapshot"));
    assert_framed(&err, "does not decode");
}

// ---------------------------------------------------------------------------
// Repair on the traversal
// ---------------------------------------------------------------------------

#[test]
fn repair_sweep_matches_a_sequential_walk() {
    let (fx, _) = leaky();
    let oracle = sequential_counts(&mut fx.open());
    let result = commands::check::run_with_repair(
        &fx.config,
        fx.pass,
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert!(
        result.repair_errors.is_empty(),
        "{:?}",
        result.repair_errors
    );

    // The swept index holds exactly the referenced chunks.
    let repo = fx.open();
    let after: std::collections::HashSet<ChunkId> =
        repo.chunk_index().iter().map(|(id, _)| id).collect();
    assert_eq!(after, oracle.keys().copied().collect());
    let report = fx.report().unwrap();
    assert!(report.unreferenced.is_empty());
}

// ---------------------------------------------------------------------------
// Mark and sweep
// ---------------------------------------------------------------------------

/// Every file of the repository by its relative path, without lock and
/// session keys: what a refused or dry-run compact must leave as it was.
fn repo_files(fx: &Fx) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut files = Vec::new();
    collect_files(&fx.repo_dir, &mut files);
    files
        .into_iter()
        .filter_map(|p| {
            let rel = Path::new(&p)
                .strip_prefix(&fx.repo_dir)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            (!rel.starts_with("locks/") && !rel.starts_with("sessions/"))
                .then(|| (rel, std::fs::read(&p).unwrap()))
        })
        .collect()
}

fn compact(fx: &Fx, dry_run: bool) -> Result<commands::compact::CompactStats> {
    commands::compact::run(
        &fx.config,
        fx.pass,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run,
        },
        &CancelToken::new(),
    )
}

fn head(fx: &Fx) -> crate::index::head::IndexHead {
    fx.open().index_head().unwrap().clone()
}

fn last_record(fx: &Fx) -> crate::index::sweep_record::SweepRecord {
    let repo = fx.open();
    crate::repo::index_store::fetch_sweep_record(
        repo.storage().as_ref(),
        repo.crypto().as_ref(),
        repo.index_head().unwrap(),
    )
    .unwrap()
    .expect("a sweep record")
}

/// Two snapshots that share nothing but some tree structure: deleting
/// `s1` leaves its file chunks unreferenced.
fn two_disjoint_snapshots() -> Fx {
    let fx = Fx::new();
    let a = fx.src("a");
    write_files(&a, "f", 20);
    fx.backup(&a, "s1");
    let b = fx.src("b");
    write_files(&b, "g", 5);
    backup_single_source_with(&fx.config, fx.pass, &b, "other", "s2");
    fx
}

/// CP-1: compact on a clean repository removes nothing, writes no segment
/// and one head that records the sweep.
#[test]
fn compact_on_a_clean_repository_records_the_sweep() {
    let fx = two_snapshots();
    let before = head(&fx);
    let entries = fx.open().chunk_index().len();
    let stats = compact(&fx, false).unwrap();
    assert_eq!(stats.chunks_unreferenced, 0);
    assert_eq!(stats.snapshots_marked, 2);
    let after = head(&fx);
    assert_eq!(after.generation, before.generation + 1);
    assert_eq!(after.segments, before.segments, "no segment");
    assert_eq!(after.sweep.generation, after.generation);
    let record = last_record(&fx);
    assert_eq!(record.generation, after.generation);
    assert_eq!(record.entries_removed, 0);
    assert_eq!(record.entries_live as usize, entries);
    let repo = fx.open();
    let mut ids: Vec<Vec<u8>> = repo
        .manifest()
        .snapshots
        .iter()
        .map(|s| s.id.as_bytes().to_vec())
        .collect();
    ids.sort();
    let recorded: Vec<Vec<u8>> = record.snapshots.iter().map(|b| b.to_vec()).collect();
    assert_eq!(recorded, ids);
}

/// CP-2 (and PD-2): after a delete, compact removes exactly the entries the
/// report calls unreferenced, records them, and the rest restores.
#[test]
fn compact_after_a_delete_sweeps_what_the_report_names() {
    let fx = two_disjoint_snapshots();
    commands::delete::run(&fx.config, fx.pass, &["s1"], false, &CancelToken::new()).unwrap();
    age_repo_objects(&fx.repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let report = fx.report().unwrap();
    assert!(!report.unreferenced.is_empty());

    let stats = compact(&fx, false).unwrap();
    assert_eq!(
        stats.chunks_unreferenced as usize,
        report.unreferenced.len()
    );
    assert_eq!(stats.bytes_unreferenced, report.unreferenced_bytes);
    let record = last_record(&fx);
    assert_eq!(record.entries_removed as usize, report.unreferenced.len());
    assert_eq!(record.bytes_removed, report.unreferenced_bytes);
    let repo = fx.open();
    assert!(
        report
            .unreferenced
            .iter()
            .all(|id| !repo.chunk_index().contains(id))
    );
    drop(repo);

    let dest = fx.tmp.path().join("restore");
    commands::restore::run(
        &fx.config,
        fx.pass,
        &RestoreRequest {
            snapshot: "s2",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                verify_chunks: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    let after = fx.report().unwrap();
    assert!(after.unreferenced.is_empty(), "{:?}", after.unreferenced);
    let check = commands::check::run(
        &fx.config,
        fx.pass,
        &commands::check::CheckRequest {
            verify_data: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(check.errors.is_empty(), "{:?}", check.errors);
}

/// Damage `fx`, run compact and return its error. A refused compact
/// changes nothing on storage, byte for byte (locks and sessions aside).
fn compact_refused(fx: &Fx, damage: impl FnOnce(&Fx)) -> VykarError {
    damage(fx);
    let before = repo_files(fx);
    let err = compact(fx, false).unwrap_err();
    assert_eq!(
        repo_files(fx),
        before,
        "a refused compact changed something: {err}"
    );
    err
}

fn assert_mark_refused(err: &VykarError, needle: &str) {
    let msg = err.to_string();
    assert!(
        msg.starts_with(crate::sim::history::MARK_REFUSED)
            && msg.contains("nothing was changed")
            && msg.contains(needle),
        "expected a mark refusal naming {needle:?}, got: {msg}"
    );
}

/// CP-3 (a, b): an undecryptable object or a foreign key under snapshots/.
#[test]
fn compact_refuses_a_bad_object_under_snapshots() {
    let fx = two_snapshots();
    let key = format!("snapshots/{}", "ab".repeat(32));
    let err = compact_refused(&fx, |fx| {
        std::fs::write(fx.repo_dir.join(&key), rand::random::<[u8; 32]>()).unwrap();
    });
    assert_mark_refused(&err, &format!("snapshot object {key}"));
    let fx = two_snapshots();
    let err = compact_refused(&fx, |fx| {
        std::fs::write(fx.repo_dir.join("snapshots/not-an-id"), b"x").unwrap();
    });
    assert_mark_refused(
        &err,
        "unexpected object snapshots/not-an-id under snapshots/",
    );
}

/// CP-3 (c, d) and CP-7: an index that lost a live tree chunk or data
/// chunk (a valid maintenance segment removed it) makes compact refuse and
/// delete nothing.
#[test]
fn compact_refuses_an_index_missing_live_entries() {
    let fx = two_snapshots();
    let id = fx.item_ptrs("s2")[0];
    let err = compact_refused(&fx, |fx| {
        fx.edit_index(|repo| {
            repo.unchecked_writer()
                .chunk_index_mut()
                .remove(&id)
                .unwrap();
        });
    });
    assert_mark_refused(
        &err,
        &format!("names tree chunk {id}, which is not in the index"),
    );

    let fx = two_snapshots();
    let id = a_file_chunk(&fx, "s2");
    let err = compact_refused(&fx, |fx| {
        fx.edit_index(|repo| {
            repo.unchecked_writer()
                .chunk_index_mut()
                .remove(&id)
                .unwrap();
        });
    });
    assert_mark_refused(
        &err,
        &format!("references chunk {id}, which is not in the index"),
    );
}

/// CP-3 (e): a tree chunk whose pack is gone, with no cached copy.
#[test]
fn compact_refuses_an_unreadable_tree_chunk() {
    let fx = two_snapshots();
    let err = compact_refused(&fx, |fx| {
        let repo = fx.open();
        let id = fx.item_ptrs("s2")[0];
        let pack = repo.chunk_index().get(&id).unwrap().pack_id;
        std::fs::remove_file(fx.repo_dir.join(pack.storage_key())).unwrap();
        std::fs::remove_dir_all(fx.cache_root()).unwrap();
    });
    assert_mark_refused(&err, "reading tree chunks:");
}

/// CP-3, R1a: no snapshot listed while the index has entries: compact
/// does not sweep a repository to empty; the report still reports.
#[test]
fn compact_refuses_to_sweep_to_empty() {
    let fx = two_snapshots();
    let entries = fx.open().chunk_index().len();
    let err = compact_refused(&fx, |fx| {
        commands::delete::run(
            &fx.config,
            fx.pass,
            &["s1", "s2"],
            false,
            &CancelToken::new(),
        )
        .unwrap();
    });
    assert_mark_refused(&err, "no snapshot was listed under snapshots/");
    assert!(
        err.to_string().contains(&format!("holds {entries} chunks")),
        "{err}"
    );
    let report = fx.report().unwrap();
    assert_eq!(report.unreferenced.len(), entries);
}

/// Hides one key from every listing of `snapshots/`; `exists` still sees it.
struct HideFromListing {
    inner: LocalBackend,
    hidden: String,
}

impl HideFromListing {
    fn filter(&self, keys: Vec<String>) -> Vec<String> {
        keys.into_iter().filter(|k| *k != self.hidden).collect()
    }
}

impl InnerBackend for HideFromListing {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for HideFromListing;
    except [list, list_sized, list_meta, server_ops];

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self.filter(self.inner.list(prefix)?))
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<vykar_storage::ListedObject>> {
        Ok(self
            .inner
            .list_sized(prefix)?
            .into_iter()
            .filter(|o| o.key != self.hidden)
            .collect())
    }

    fn list_meta(&self, prefix: &str) -> Result<Vec<vykar_storage::ListedObject>> {
        Ok(self
            .inner
            .list_meta(prefix)?
            .into_iter()
            .filter(|o| o.key != self.hidden)
            .collect())
    }

    fn server_ops(&self) -> Option<&dyn vykar_storage::ServerOps> {
        None
    }
}

/// CP-3, R1b: a snapshot the last sweep marked, missing from the listing
/// but still on storage: the listing is stale, and compact refuses.
#[test]
fn compact_refuses_a_listing_that_hides_a_marked_snapshot() {
    let fx = two_disjoint_snapshots();
    compact(&fx, false).unwrap();
    let hidden = fx
        .open()
        .manifest()
        .find_snapshot("s1")
        .unwrap()
        .id
        .storage_key();
    let before = repo_files(&fx);
    let backend = HideFromListing {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
        hidden: hidden.clone(),
    };
    let mut repo = Repo::open(Box::new(backend), fx.pass, None, OpenOptions::new()).unwrap();
    let err = commands::compact::run_on_repo(
        &mut repo,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap_err();
    drop(repo);
    assert_mark_refused(&err, &format!("{hidden} exists but the listing"));
    assert_eq!(repo_files(&fx), before);
}

/// A live snapshot whose GET finds nothing (a false "not found" under the
/// lock) does not get its chunks swept: compact refuses before it changes
/// anything, so no entry is removed and no pack deleted, though every
/// object is past the 12 h graces.
#[test]
fn compact_refuses_a_live_snapshot_whose_get_finds_nothing() {
    let fx = two_disjoint_snapshots();
    commands::delete::run(&fx.config, fx.pass, &["s1"], false, &CancelToken::new()).unwrap();
    age_repo_objects(&fx.repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let hidden = fx
        .open()
        .manifest()
        .find_snapshot("s2")
        .unwrap()
        .id
        .storage_key();
    let before = repo_files(&fx);
    let mut repo = Ghost::open(&fx, &hidden);
    let err = commands::compact::run_on_repo(
        &mut repo,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap_err();
    drop(repo);
    assert_mark_refused(&err, &format!("{hidden} was listed but is gone"));
    assert_eq!(repo_files(&fx), before);
    compact(&fx, false).unwrap();
    let dest = fx.tmp.path().join("restore");
    commands::restore::run(
        &fx.config,
        fx.pass,
        &RestoreRequest {
            snapshot: "s2",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                verify_chunks: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
}

/// Fails every `get` of one key with an I/O error.
struct FailGet {
    inner: LocalBackend,
    key: String,
}

impl InnerBackend for FailGet {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for FailGet;
    except [get];

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        if key == self.key {
            return Err(VykarError::Io(std::io::Error::other(format!(
                "injected get failure: {key}"
            ))));
        }
        self.inner.get(key)
    }
}

/// The storage key of the sweep record the latest head names.
fn record_key(fx: &Fx) -> String {
    let r = head(fx).sweep.record.expect("a sweep record");
    crate::repo::index_store::object_key(&r.name)
}

/// A lost or damaged sweep record only skips the listing check: compact
/// proceeds and records a new sweep.
#[test]
fn compact_proceeds_past_a_lost_or_damaged_sweep_record() {
    for lose in [false, true] {
        let fx = two_disjoint_snapshots();
        compact(&fx, false).unwrap();
        let key = record_key(&fx);
        let path = fx.repo_dir.join(&key);
        if lose {
            std::fs::remove_file(&path).unwrap();
        } else {
            std::fs::write(&path, rand::random::<[u8; 64]>()).unwrap();
        }
        compact(&fx, false).unwrap();
        assert_ne!(record_key(&fx), key, "lose={lose}");
        last_record(&fx);
    }
}

/// A storage error on the sweep record's GET is not damage: compact
/// refuses and changes nothing.
#[test]
fn compact_refuses_when_the_sweep_record_cannot_be_fetched() {
    let fx = two_disjoint_snapshots();
    compact(&fx, false).unwrap();
    let key = record_key(&fx);
    let before = repo_files(&fx);
    let backend = FailGet {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
        key: key.clone(),
    };
    let mut repo = Repo::open(Box::new(backend), fx.pass, None, OpenOptions::new()).unwrap();
    let err = commands::compact::run_on_repo(
        &mut repo,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap_err();
    drop(repo);
    assert_mark_refused(&err, &format!("injected get failure: {key}"));
    assert_eq!(repo_files(&fx), before);
}

/// A sweep record of a newer version is not damage: compact refuses and
/// changes nothing.
#[test]
fn compact_refuses_a_newer_sweep_record() {
    let fx = two_disjoint_snapshots();
    compact(&fx, false).unwrap();
    let mut record = last_record(&fx);
    record.version = crate::index::sweep_record::SWEEP_RECORD_VERSION + 1;
    fx.edit_index(|repo| {
        repo.set_pending_sweep(crate::repo::index_write::PendingSweep::Swept(record));
        repo.unchecked_writer().mark_index_dirty();
    });
    let err = compact_refused(&fx, |_| {});
    assert_mark_refused(
        &err,
        &format!(
            "unsupported repository version: {}",
            crate::index::sweep_record::SWEEP_RECORD_VERSION + 1
        ),
    );
}

/// CP-4: a dry run reports what the real run then removes, and changes
/// nothing, the tree-chunk cache included.
#[test]
fn compact_dry_run_reports_the_sweep_and_writes_nothing() {
    let fx = two_disjoint_snapshots();
    commands::delete::run(&fx.config, fx.pass, &["s1"], false, &CancelToken::new()).unwrap();
    age_repo_objects(&fx.repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let before = repo_files(&fx);
    let cached = fx.cached();
    let dry = compact(&fx, true).unwrap();
    assert!(dry.chunks_unreferenced > 0);
    assert_eq!(repo_files(&fx), before);
    assert_eq!(fx.cached(), cached);
    let real = compact(&fx, false).unwrap();
    assert_eq!(real.chunks_unreferenced, dry.chunks_unreferenced);
    assert_eq!(real.bytes_unreferenced, dry.bytes_unreferenced);
}

/// CP-6: compact deletes a pack map once every pack it names is gone, and
/// keeps the maps of surviving packs and a damaged map.
#[test]
fn compact_deletes_the_maps_of_deleted_packs() {
    let fx = two_disjoint_snapshots();
    let mut repo = fx.open();
    commands::util::with_exclusive_session(&mut repo, |repo| {
        repo.load_latest_chunk_index()?;
        repo.write_pack_maps_grouped(None, 1, &CancelToken::new())
            .map(|_| ())
    })
    .unwrap();
    drop(repo);
    let maps = |fx: &Fx| -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(fx.repo_dir.join("packmaps"))
            .map(|d| {
                d.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        v.sort();
        v
    };
    let all = maps(&fx);
    assert!(all.len() >= 2, "{all:?}");
    let damaged = blake3::hash(b"damaged map").to_hex().to_string();
    std::fs::write(fx.repo_dir.join("packmaps").join(&damaged), b"not this").unwrap();

    commands::delete::run(&fx.config, fx.pass, &["s1"], false, &CancelToken::new()).unwrap();
    age_repo_objects(&fx.repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let stats = compact(&fx, false).unwrap();
    assert!(stats.packs_deleted_empty > 0, "{stats:?}");

    let left = maps(&fx);
    assert!(left.contains(&damaged), "a damaged map is kept");
    assert!(left.len() < all.len() + 1, "{left:?} vs {all:?}");
    // Every pack a remaining (readable) map names still exists.
    let scan = crate::repo::pack_map::read_pack_maps(
        fx.open().storage().as_ref(),
        fx.open().crypto().as_ref(),
        2,
        false,
        &CancelToken::new(),
    )
    .unwrap();
    for pack in scan.by_pack.keys() {
        assert!(fx.repo_dir.join(pack.storage_key()).exists(), "{pack}");
    }
    assert!(!scan.by_pack.is_empty());
}

/// CP-8: `check --repair` sets `sweep.gen` to its own head and keeps the
/// last sweep record.
#[test]
fn repair_records_itself_as_a_sweep_and_keeps_the_record() {
    let fx = two_snapshots();
    compact(&fx, false).unwrap();
    let swept = head(&fx);
    let record = swept.sweep.record.expect("a record");
    commands::check::run_with_repair(
        &fx.config,
        fx.pass,
        false,
        RepairMode::Apply,
        None,
        &CancelToken::new(),
    )
    .unwrap();
    let repaired = head(&fx);
    assert!(repaired.generation > swept.generation);
    assert_eq!(repaired.sweep.generation, repaired.generation);
    assert_eq!(repaired.sweep.record, Some(record));
}

/// CP-9: index garbage is collected through compact: with no grace, the
/// heads below latest − 16 and the objects no kept head names go; with the
/// default grace nothing young is deleted.
#[test]
fn compact_collects_old_heads_and_unnamed_objects() {
    let fx = two_snapshots();
    let mut repo = fx.open();
    for _ in 0..20u32 {
        commands::util::with_exclusive_session(&mut repo, |repo| {
            repo.load_latest_chunk_index()?;
            // No edit: a requested (full) fold makes each round a head.
            repo.mark_index_dirty();
            repo.request_full_index_fold();
            repo.save_state()
        })
        .unwrap();
    }
    drop(repo);
    let heads = |fx: &Fx| {
        crate::repo::index_store::list_head_generations(fx.open().storage().as_ref()).unwrap()
    };
    let objects = |fx: &Fx| {
        let mut v = Vec::new();
        collect_files(&fx.repo_dir.join("index.d"), &mut v);
        v.len()
    };
    let (heads_before, objects_before) = (heads(&fx), objects(&fx));
    assert!(heads_before.len() > 17);

    // Default grace: everything is young, nothing is deleted (the compact
    // adds its sweep head, and a fold at the soft limit).
    compact(&fx, false).unwrap();
    let after = heads(&fx);
    assert!(heads_before.iter().all(|g| after.contains(g)), "{after:?}");
    assert!(after.len() > heads_before.len());
    assert!(objects(&fx) > objects_before);

    let mut repo = fx.open();
    repo.set_index_gc_grace(Duration::ZERO);
    let mut policy = crate::repo::index_write::FoldPolicy::default();
    policy.soft.segments = 1;
    repo.set_fold_policy(policy);
    commands::compact::run_on_repo(
        &mut repo,
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap();
    let latest = repo.index_head().unwrap().clone();
    drop(repo);
    let kept = heads(&fx);
    assert!(
        kept.iter().all(|g| *g + 16 >= latest.generation),
        "{kept:?}"
    );
    assert_eq!(kept.last(), Some(&latest.generation));
    // Every remaining object is named by a kept head.
    let repo = fx.open();
    let mut named = HashSet::new();
    for g in &kept {
        let bytes = repo
            .storage()
            .get(&crate::repo::index_store::head_key(*g))
            .unwrap()
            .unwrap();
        let h = crate::repo::index_store::classify_head(*g, &bytes, repo.crypto().as_ref())
            .into_head()
            .unwrap();
        named.extend(h.named_objects().map(|n| n.to_hex()));
    }
    let mut left = Vec::new();
    collect_files(&fx.repo_dir.join("index.d"), &mut left);
    for p in &left {
        let name = Path::new(p)
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert!(named.contains(&name), "{name} is not named by a kept head");
    }
    drop(repo);
    let check = commands::check::run(
        &fx.config,
        fx.pass,
        &commands::check::CheckRequest {
            verify_data: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(check.errors.is_empty(), "{:?}", check.errors);
}
