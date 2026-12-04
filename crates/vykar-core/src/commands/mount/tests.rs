//! Tests of the snapshot VFS, the HTML listing, the dav files and `serve`.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dav_server::fs::{DavFile, FsError, FsResult};
use lru::LruCache;
use percent_encoding::percent_decode_str;

use super::browser::{BrowserAction, classify_browser_request, render_directory_html};
use super::dav::{ChunkCache, VykarDavFile, read_chunk_cached};
use super::vfs::{
    DirChildren, DirLoader, IndexedSnapshot, LoadOnce, VfsDir, VfsMeta, VfsNode, build_vfs_tree,
    indexed_roots, load_indexed, lookup, node_meta, open_snapshot,
};
use super::{MountProgressEvent, MountRequest, multi_snapshot_root, run_on_repo};
use crate::commands::list as list_cmd;
use crate::repo::Repo;
use crate::repo::control::CancelToken;
use crate::snapshot::item::ChunkRef;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

/// Helper: build a simple VFS tree with a single directory entry.
fn tree_with_dir(name: &str) -> VfsNode {
    let mut children = HashMap::new();
    children.insert(
        name.to_string(),
        VfsNode::Dir(Arc::new(VfsDir::ready(
            HashMap::new(),
            VfsMeta::dir_default(),
        ))),
    );
    VfsNode::Dir(Arc::new(VfsDir::ready(children, VfsMeta::dir_default())))
}

/// Helper: build a hyper GET request with the given URI and Accept header.
fn browser_get(uri: &str) -> hyper::Request<()> {
    hyper::Request::builder()
        .method(hyper::Method::GET)
        .uri(uri)
        .header("accept", "text/html")
        .body(())
        .unwrap()
}

#[test]
fn test_classify_encoded_dir_as_html() {
    // VFS tree has "form c" (with a real space); request uses percent-encoded path.
    let tree = tree_with_dir("form c");
    let req = browser_get("/form%20c/");
    match classify_browser_request(&req, &tree) {
        BrowserAction::ServeHtml => {} // expected
        other => panic!("expected ServeHtml, got {other:?}"),
    }
}

#[test]
fn test_classify_encoded_dir_redirect() {
    let tree = tree_with_dir("form c");
    // No trailing slash → should redirect, preserving the encoded path.
    let req = browser_get("/form%20c");
    match classify_browser_request(&req, &tree) {
        BrowserAction::Redirect(loc) => assert_eq!(loc, "/form%20c/"),
        other => panic!("expected Redirect, got {other:?}"),
    }
}

#[test]
fn test_render_html_decoded_path() {
    let tree = tree_with_dir("form c");
    // After decoding, render_directory_html should find the "form c" dir.
    let decoded = percent_decode_str("/form%20c/").decode_utf8_lossy();
    let html = render_directory_html(&decoded, &tree, false).unwrap();
    assert!(
        !html.contains("Not Found"),
        "decoded path should resolve the directory"
    );
}

/// Helper: build a VFS tree with multiple snapshot dirs at root, each with a given mtime.
fn tree_with_snapshots(snapshots: &[(&str, SystemTime)]) -> VfsNode {
    let mut children = HashMap::new();
    for (name, mtime) in snapshots {
        children.insert(
            name.to_string(),
            VfsNode::Dir(Arc::new(VfsDir::ready(
                HashMap::new(),
                VfsMeta {
                    size: 0,
                    mtime: *mtime,
                    is_dir: true,
                    is_symlink: false,
                },
            ))),
        );
    }
    VfsNode::Dir(Arc::new(VfsDir::ready(children, VfsMeta::dir_default())))
}

/// Helper: build a VFS tree with files at root for testing data-sort attributes.
fn tree_with_files(files: &[(&str, u64, SystemTime)]) -> VfsNode {
    let mut children = HashMap::new();
    for (name, size, mtime) in files {
        children.insert(
            name.to_string(),
            VfsNode::File {
                chunks: Arc::new(vec![]),
                meta: VfsMeta {
                    size: *size,
                    mtime: *mtime,
                    is_dir: false,
                    is_symlink: false,
                },
            },
        );
    }
    VfsNode::Dir(Arc::new(VfsDir::ready(children, VfsMeta::dir_default())))
}

#[test]
fn test_snapshot_root_sort_order() {
    let t1 = UNIX_EPOCH + std::time::Duration::from_secs(1000);
    let t2 = UNIX_EPOCH + std::time::Duration::from_secs(2000);
    let t3 = UNIX_EPOCH + std::time::Duration::from_secs(3000);
    let tree = tree_with_snapshots(&[("snap-old", t1), ("snap-new", t3), ("snap-mid", t2)]);
    let html = render_directory_html("/", &tree, true).unwrap();
    // Newest first: snap-new before snap-mid before snap-old
    let pos_new = html.find("snap-new").expect("snap-new should appear");
    let pos_mid = html.find("snap-mid").expect("snap-mid should appear");
    let pos_old = html.find("snap-old").expect("snap-old should appear");
    assert!(
        pos_new < pos_mid && pos_mid < pos_old,
        "snapshot root should sort by mtime descending: new={pos_new}, mid={pos_mid}, old={pos_old}"
    );
}

#[test]
fn test_data_sort_attributes() {
    let mtime = UNIX_EPOCH + std::time::Duration::from_secs(1_700_000);
    let tree = tree_with_files(&[("readme.txt", 4096, mtime)]);
    let html = render_directory_html("/", &tree, false).unwrap();
    // File size data-sort should be the raw byte count
    assert!(
        html.contains(r#"data-sort="4096""#),
        "file row should have data-sort with raw byte count"
    );
    // File mtime data-sort should be millis since epoch
    let expected_ms = format!("data-sort=\"{}\"", 1_700_000u128 * 1000);
    assert!(
        html.contains(&expected_ms),
        "file row should have data-sort with mtime in millis"
    );
}

#[test]
fn test_sortable_headers_present() {
    let tree = tree_with_dir("test");
    let html = render_directory_html("/", &tree, false).unwrap();
    assert!(
        html.contains(r#"class="sortable" data-col="1" data-type="text""#),
        "Name header should be sortable"
    );
    assert!(
        html.contains(r#"class="sortable" data-col="2" data-type="num""#),
        "Size header should be sortable"
    );
    assert!(
        html.contains(r#"class="sortable" data-col="3" data-type="num""#),
        "Modified header should be sortable"
    );
}

#[test]
fn test_initial_sort_attribute() {
    let tree = tree_with_dir("test");
    // Snapshot root: sort by modified descending
    let html_root = render_directory_html("/", &tree, true).unwrap();
    assert!(
        html_root.contains(r#"data-sort-col="3" data-sort-dir="desc""#),
        "snapshot root table should default to col 3 desc"
    );
    // Inner directory: sort by name ascending
    let html_inner = render_directory_html("/", &tree, false).unwrap();
    assert!(
        html_inner.contains(r#"data-sort-col="1" data-sort-dir="asc""#),
        "inner directory table should default to col 1 asc"
    );
}

// ─── Lazy tree ──────────────────────────────────────────────────────

use crate::tests::helpers::open_local_repo;
use crate::tests::listing_index::{backup, make_awkward, multi_root_repo, reseal};

/// Every directory of `lazy` (loading it) has the children of `eager`
/// with the same kind, metadata, chunks and link targets.
fn assert_same_tree(lazy: &VfsNode, eager: &VfsNode, path: &str) {
    assert_eq!(node_meta(lazy), node_meta(eager), "{path:?}");
    match (lazy, eager) {
        (VfsNode::Dir(l), VfsNode::Dir(e)) => {
            let lc = l.children().unwrap();
            let ec = e.children_if_loaded().unwrap();
            let mut ln: Vec<&String> = lc.keys().collect();
            let mut en: Vec<&String> = ec.keys().collect();
            ln.sort();
            en.sort();
            assert_eq!(ln, en, "{path:?}");
            for (name, child) in lc.iter() {
                assert_same_tree(child, &ec[name], &format!("{path}/{name}"));
            }
        }
        (VfsNode::File { chunks: l, .. }, VfsNode::File { chunks: e, .. }) => {
            assert_eq!(l, e, "{path:?}");
        }
        (VfsNode::Symlink { target: l, .. }, VfsNode::Symlink { target: e, .. }) => {
            assert_eq!(l, e, "{path:?}");
        }
        _ => panic!("{path:?}: kinds differ"),
    }
}

/// Directory `node`'s children (loading them) under a default root meta.
fn contents(node: &VfsNode) -> VfsNode {
    VfsNode::Dir(Arc::new(VfsDir::ready(
        (*dir_of(node).children().unwrap()).clone(),
        VfsMeta::dir_default(),
    )))
}

/// The eager tree of snapshot `name`, the oracle.
fn eager_tree(repo: &mut Repo, name: &str) -> VfsNode {
    build_vfs_tree(&list_cmd::load_snapshot_items(repo, name, &CancelToken::new()).unwrap())
}

fn dir_of(node: &VfsNode) -> &Arc<VfsDir> {
    match node {
        VfsNode::Dir(d) => d,
        _ => panic!("not a directory"),
    }
}

/// The child directory `name` of `dir`, which must be loaded.
fn loaded_child(dir: &VfsDir, name: &str) -> VfsNode {
    dir.children_if_loaded().unwrap()[name].clone()
}

#[cfg(unix)]
#[test]
#[ignore = "slow: runs in CI"]
fn lazy_tree_equals_the_eager_tree() {
    let tmp = tempfile::tempdir().unwrap();
    multi_root_repo(tmp.path(), "multi", make_awkward);
    let mut repo = open_local_repo(&tmp.path().join("repo"));
    let eager = eager_tree(&mut repo, "multi");
    let repo = Arc::new(repo);
    let (lazy, count) = open_snapshot(&repo, "multi").unwrap();
    assert_eq!(count, None, "the snapshot has a key index");
    assert_same_tree(&lazy, &eager, "");
    // Through the multi-snapshot root too.
    let entries = repo.manifest().snapshots.clone();
    let root = multi_snapshot_root(&repo, &entries);
    let snap = lookup(&root, b"/multi").unwrap().unwrap();
    assert_same_tree(&contents(&snap), &eager, "");
}

/// Two snapshots of `a/b/c/f`, `a/x/g` and `top`.
fn two_snapshots() -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source = tmp.path().join("src");
    std::fs::create_dir_all(source.join("a/b/c")).unwrap();
    std::fs::create_dir_all(source.join("a/x")).unwrap();
    std::fs::write(source.join("a/b/c/f"), "f").unwrap();
    std::fs::write(source.join("a/x/g"), "g").unwrap();
    std::fs::write(source.join("top"), "t").unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let config = crate::tests::helpers::init_repo(&repo_dir);
    let paths = [source.to_string_lossy().to_string()];
    backup(&config, &paths, "s1", &[]);
    backup(&config, &paths, "s2", &[]);
    (tmp, repo_dir)
}

/// Serve `two_snapshots` on a thread bound to a free port; events go
/// to the returned channel.
fn spawn_mount(
    cancel: &CancelToken,
) -> (
    tempfile::TempDir,
    std::sync::mpsc::Receiver<MountProgressEvent>,
    std::thread::JoinHandle<Result<()>>,
) {
    let (tmp, repo_dir) = two_snapshots();
    let repo = open_local_repo(&repo_dir);
    let (tx, rx) = std::sync::mpsc::channel();
    let cancel = cancel.clone();
    let join = std::thread::spawn(move || {
        let sink = move |e: MountProgressEvent| {
            let _ = tx.send(e);
        };
        let req = MountRequest {
            snapshot: None,
            address: "127.0.0.1:0",
            cache_size: 16,
            source_filter: &[],
        };
        run_on_repo(repo, &req, Some(&sink), &cancel)
    });
    (tmp, rx, join)
}

#[test]
fn serve_stops_on_cancel() {
    let cancel = CancelToken::new();
    let (_tmp, rx, join) = spawn_mount(&cancel);
    loop {
        let event = rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the mount reports Serving");
        if matches!(event, MountProgressEvent::Serving { .. }) {
            break;
        }
    }
    cancel.cancel();
    join.join().unwrap().unwrap();
    let rest: Vec<_> = rx.try_iter().collect();
    assert!(
        matches!(rest.as_slice(), [MountProgressEvent::ShuttingDown]),
        "{rest:?}"
    );
}

#[test]
fn pre_cancelled_mount_returns_ok() {
    let cancel = CancelToken::new();
    cancel.cancel();
    let (_tmp, rx, join) = spawn_mount(&cancel);
    join.join().unwrap().unwrap();
    let events: Vec<_> = rx.try_iter().collect();
    assert!(
        matches!(
            events.as_slice(),
            [
                MountProgressEvent::LoadingSnapshots,
                MountProgressEvent::Serving { .. },
                MountProgressEvent::ShuttingDown,
            ]
        ),
        "{events:?}"
    );
}

/// `latest` mounts the newest snapshot, and the progress event names
/// it; an unknown name still fails the mount.
#[test]
fn single_snapshot_mount_resolves_latest() {
    let (_tmp, repo_dir) = two_snapshots();
    // Built whole (no key index), the served snapshot reports its name.
    reseal(&repo_dir, "s2", |m| m.ext = None);
    let cancel = CancelToken::new();
    cancel.cancel();
    let (tx, rx) = std::sync::mpsc::channel();
    let sink = move |e: MountProgressEvent| {
        let _ = tx.send(e);
    };
    for query in ["latest", "LATEST"] {
        let req = MountRequest {
            snapshot: Some(query),
            address: "127.0.0.1:0",
            cache_size: 16,
            source_filter: &[],
        };
        run_on_repo(open_local_repo(&repo_dir), &req, Some(&sink), &cancel).unwrap();
        let loaded: Vec<_> = rx
            .try_iter()
            .filter_map(|e| match e {
                MountProgressEvent::SnapshotLoaded { name, item_count } => Some((name, item_count)),
                _ => None,
            })
            .collect();
        assert_eq!(loaded, vec![("s2".to_string(), 7)], "{query}");
    }
    let req = MountRequest {
        snapshot: Some("nosuch"),
        address: "127.0.0.1:0",
        cache_size: 16,
        source_filter: &[],
    };
    let err = run_on_repo(open_local_repo(&repo_dir), &req, Some(&sink), &cancel).unwrap_err();
    assert!(
        matches!(err, VykarError::SnapshotNotFound(ref n) if n == "nosuch"),
        "{err}"
    );
}

#[test]
fn multi_snapshot_root_reads_no_listing() {
    let (_tmp, repo_dir) = two_snapshots();
    let repo = Arc::new(open_local_repo(&repo_dir));
    let entries = repo.manifest().snapshots.clone();
    let root = multi_snapshot_root(&repo, &entries);
    let rd = dir_of(&root);
    let mut names: Vec<String> = rd.children().unwrap().keys().cloned().collect();
    names.sort();
    assert_eq!(names, vec!["s1".to_string(), "s2".to_string()]);
    let snaps = rd.children().unwrap();
    assert!(snaps.values().all(|s| !dir_of(s).is_loaded()));
    // What WebDAV `metadata` does on the snapshot directory.
    assert!(lookup(&root, b"/s1").unwrap().is_some());
    assert!(!dir_of(&snaps["s1"]).is_loaded());

    // A lookup three levels deep loads exactly the directories on the way.
    let node = lookup(&root, b"/s1/a/b").unwrap().unwrap();
    assert!(!dir_of(&node).is_loaded());
    let s1 = dir_of(&snaps["s1"]);
    assert!(s1.is_loaded());
    let a = loaded_child(s1, "a");
    assert!(dir_of(&a).is_loaded());
    assert!(!dir_of(&loaded_child(dir_of(&a), "x")).is_loaded());
    assert!(!dir_of(&snaps["s2"]).is_loaded());
    assert!(lookup(&root, b"/s1/a/b/c/f").unwrap().is_some());
    assert!(lookup(&root, b"/s1/a/nosuch").unwrap().is_none());
}

#[test]
fn snapshot_without_an_index_is_built_whole() {
    let (_tmp, repo_dir) = two_snapshots();
    reseal(&repo_dir, "s1", |m| m.ext = None);
    let mut repo = open_local_repo(&repo_dir);
    let eager = eager_tree(&mut repo, "s1");
    let repo = Arc::new(repo);
    let entries = repo.manifest().snapshots.clone();
    let root = multi_snapshot_root(&repo, &entries);
    let s1 = lookup(&root, b"/s1").unwrap().unwrap();
    assert_same_tree(&contents(&s1), &eager, "");
    // Every directory of the whole-built snapshot is known.
    let a = lookup(&root, b"/s1/a").unwrap().unwrap();
    assert!(dir_of(&a).is_loaded());
    // The other snapshot still reads one directory at a time.
    let a2 = lookup(&root, b"/s2/a").unwrap().unwrap();
    assert!(!dir_of(&a2).is_loaded());
    let (_, count) = open_snapshot(&repo, "s1").unwrap();
    assert_eq!(count, Some(7));
}

#[test]
fn unreadable_snapshot_fails_only_its_directory() {
    let (_tmp, repo_dir) = two_snapshots();
    let repo = Arc::new(open_local_repo(&repo_dir));
    let entries = repo.manifest().snapshots.clone();
    let root = multi_snapshot_root(&repo, &entries);
    let bad = repo.manifest().find_snapshot("s1").unwrap().id;
    repo.storage().delete(&bad.storage_key()).unwrap();
    assert!(lookup(&root, b"/s1/a").is_err());
    assert!(lookup(&root, b"/s2/a/b/c/f").unwrap().is_some());
    let mut names: Vec<String> = dir_of(&root).children().unwrap().keys().cloned().collect();
    names.sort();
    assert_eq!(names, vec!["s1".to_string(), "s2".to_string()]);
    // A failed load is not cached.
    assert!(!dir_of(&lookup(&root, b"/s1").unwrap().unwrap()).is_loaded());
}

/// A directory read that falls back to a scan switches the snapshot to
/// its whole tree for further directories; the results stay the same.
#[test]
fn a_fallback_switches_the_snapshot_to_the_whole_tree() {
    let (_tmp, repo_dir) = two_snapshots();
    let mut repo = open_local_repo(&repo_dir);
    let eager = eager_tree(&mut repo, "s1");
    let repo = Arc::new(repo);
    let mut meta = list_cmd::load_snapshot_meta(&repo, "s1").unwrap();
    let roots = indexed_roots(&meta).unwrap();
    // The key index says nothing is wrong; a view ignoring it scans.
    meta.ext = Some(b"garbage".to_vec());
    let snap = Arc::new(IndexedSnapshot {
        repo: Arc::clone(&repo),
        meta,
        roots,
        degraded: AtomicBool::new(false),
        whole: LoadOnce::new(),
    });
    let children = load_indexed(&snap, &[Vec::new()], "").unwrap();
    assert!(snap.degraded.load(AtomicOrdering::Relaxed));
    assert!(snap.whole.get().is_none());
    let lazy = VfsNode::Dir(Arc::new(VfsDir::ready(
        (*children).clone(),
        VfsMeta::dir_default(),
    )));
    assert_same_tree(&lazy, &eager, "");
    assert!(snap.whole.get().is_some());
}

/// Reading a directory's loaded children takes no lock: while another
/// thread loads that directory, `children_if_loaded` answers at once.
#[test]
fn a_loading_directory_does_not_block_readers() {
    let (tx, rx) = std::sync::mpsc::channel();
    let dir = Arc::new(VfsDir::lazy(
        DirLoader::Gate(Mutex::new(rx)),
        VfsMeta::dir_default(),
    ));
    let loader = {
        let dir = Arc::clone(&dir);
        std::thread::spawn(move || dir.children().map(|c| c.len()))
    };
    // Wait until the loader holds the directory's loading lock.
    let DirChildren::Lazy { loaded, .. } = &dir.children else {
        panic!("not lazy")
    };
    let t0 = std::time::Instant::now();
    while loaded.loading.try_lock().is_ok() {
        assert!(t0.elapsed() < std::time::Duration::from_secs(30));
        std::thread::yield_now();
    }
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    {
        let dir = Arc::clone(&dir);
        std::thread::spawn(move || done_tx.send(dir.children_if_loaded().is_none()));
    }
    let answered = done_rx.recv_timeout(std::time::Duration::from_secs(10));
    tx.send(()).unwrap();
    assert_eq!(answered, Ok(true), "children_if_loaded waited for the load");
    assert_eq!(loader.join().unwrap().unwrap(), 0);
    assert!(dir.is_loaded());
}

/// Shared state of a [`RendezvousBackend`]: (reads in flight, most at once).
#[derive(Default)]
struct Rendezvous {
    armed: std::sync::atomic::AtomicBool,
    state: Mutex<(usize, usize)>,
    cond: std::sync::Condvar,
}

/// MemoryBackend whose armed range reads wait until two are in flight.
struct RendezvousBackend {
    inner: crate::testutil::MemoryBackend,
    rv: Arc<Rendezvous>,
}

impl vykar_storage::InnerBackend for RendezvousBackend {
    fn inner_backend(&self) -> &dyn vykar_storage::StorageBackend {
        &self.inner
    }
}

vykar_storage::delegate_storage_backend! {
    for RendezvousBackend;
    except [get_range];

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        use std::sync::atomic::Ordering;
        if !self.rv.armed.load(Ordering::SeqCst) {
            return self.inner.get_range(key, offset, length);
        }
        {
            let mut s = self.rv.state.lock().unwrap();
            s.0 += 1;
            s.1 = s.1.max(s.0);
            self.rv.cond.notify_all();
            let _ = self
                .rv
                .cond
                .wait_timeout_while(s, std::time::Duration::from_secs(30), |s| s.1 < 2)
                .unwrap();
        }
        let result = self.inner.get_range(key, offset, length);
        self.rv.state.lock().unwrap().0 -= 1;
        result
    }
}

/// Two uncached reads through one `Repo` reach storage at the same
/// time. Guards against a lock held across the storage read in
/// `read_chunk_cached`: with one, the second read cannot enter `get_range`
/// while the first waits, the first times out and `max` stays 1.
#[test]
fn uncached_reads_run_concurrently() {
    use crate::compress::Compression;
    use crate::repo::pack::PackType;
    use crate::repo::{EncryptionMode, WriteSessionOptions};

    crate::testutil::init_test_environment();
    let rv = Arc::new(Rendezvous::default());
    let backend = RendezvousBackend {
        inner: crate::testutil::MemoryBackend::new(),
        rv: Arc::clone(&rv),
    };
    let mut repo = Repo::init(
        Box::new(backend),
        EncryptionMode::Aes256Gcm,
        crate::repo::ChunkerParams::default(),
        Some(crate::testing::TEST_PASSPHRASE),
        None,
        None,
    )
    .unwrap();
    let mut ws = repo.begin_write_session(&WriteSessionOptions::default());
    let data_a = b"mount chunk a".repeat(100);
    let data_b = b"mount chunk b".repeat(100);
    let (id_a, _, _) = ws
        .store_chunk(&repo, &data_a, Compression::None, PackType::Data)
        .unwrap();
    let (id_b, _, _) = ws
        .store_chunk(&repo, &data_b, Compression::None, PackType::Data)
        .unwrap();
    // A session's chunks are in the index once it is saved.
    repo.unchecked_writer().save_session(ws).unwrap();
    rv.armed.store(true, std::sync::atomic::Ordering::SeqCst);

    let repo = Arc::new(repo);
    let cache = new_cache();
    let (ref_a, ref_b) = (chunk_ref(id_a, data_a.len()), chunk_ref(id_b, data_b.len()));
    let (a, b) = std::thread::scope(|s| {
        let a = s.spawn(|| read_chunk_cached(&repo, &cache, &ref_a));
        let b = s.spawn(|| read_chunk_cached(&repo, &cache, &ref_b));
        (a.join().unwrap(), b.join().unwrap())
    });

    assert_eq!(*a.ok().unwrap(), data_a);
    assert_eq!(*b.ok().unwrap(), data_b);
    assert_eq!(rv.state.lock().unwrap().1, 2);
}

/// A repository on a MemoryBackend holding one uncompressed chunk per
/// entry of `datas`.
fn repo_with_chunks(datas: &[&[u8]]) -> (Arc<Repo>, Vec<ChunkId>) {
    use crate::compress::Compression;
    use crate::repo::pack::PackType;
    use crate::repo::{EncryptionMode, WriteSessionOptions};

    crate::testutil::init_test_environment();
    let mut repo = Repo::init(
        Box::new(crate::testutil::MemoryBackend::new()),
        EncryptionMode::Aes256Gcm,
        crate::repo::ChunkerParams::default(),
        Some(crate::testing::TEST_PASSPHRASE),
        None,
        None,
    )
    .unwrap();
    let mut ws = repo.begin_write_session(&WriteSessionOptions::default());
    let ids = datas
        .iter()
        .map(|d| {
            ws.store_chunk(&repo, d, Compression::None, PackType::Data)
                .unwrap()
                .0
        })
        .collect();
    repo.unchecked_writer().save_session(ws).unwrap();
    (Arc::new(repo), ids)
}

fn chunk_ref(id: ChunkId, size: usize) -> ChunkRef {
    ChunkRef {
        id,
        size: u32::try_from(size).unwrap(),
        csize: 0,
    }
}

fn new_cache() -> ChunkCache {
    Arc::new(Mutex::new(LruCache::new(NonZeroUsize::new(16).unwrap())))
}

/// A file over `refs` claiming `size` bytes, positioned at `pos`.
fn dav_file(
    repo: &Arc<Repo>,
    cache: &ChunkCache,
    refs: Vec<ChunkRef>,
    size: u64,
    pos: u64,
) -> VykarDavFile {
    VykarDavFile {
        chunks: Arc::new(refs),
        meta: VfsMeta {
            size,
            mtime: UNIX_EPOCH,
            is_dir: false,
            is_symlink: false,
        },
        pos,
        repo: Arc::clone(repo),
        cache: Arc::clone(cache),
    }
}

/// `read_bytes(count)` driven on a runtime (`read_bytes` uses
/// `spawn_blocking`).
fn read(file: &mut VykarDavFile, count: usize) -> FsResult<Bytes> {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(file.read_bytes(count))
}

fn chunk_data() -> (Vec<u8>, Vec<u8>) {
    (b"mount chunk a".repeat(100), b"mount chunk b".repeat(50))
}

#[test]
fn read_bytes_serves_chunks_whose_size_matches() {
    let (a, b) = chunk_data();
    let (repo, ids) = repo_with_chunks(&[&a, &b]);
    let cache = new_cache();
    let refs = vec![chunk_ref(ids[0], a.len()), chunk_ref(ids[1], b.len())];
    let whole = [a.as_slice(), b.as_slice()].concat();

    let mut file = dav_file(&repo, &cache, refs.clone(), 1950, 0);
    assert_eq!(read(&mut file, 1950).unwrap(), whole);
    assert_eq!(file.pos, 1950);

    // Across the chunk boundary.
    let mut file = dav_file(&repo, &cache, refs, 1950, 1000);
    assert_eq!(read(&mut file, 600).unwrap(), whole[1000..1600]);
    assert_eq!(file.pos, 1600);
}

/// Before the fix, the read served all of `a` and then `b` shifted.
#[test]
fn read_bytes_refuses_a_chunk_larger_than_recorded() {
    let (a, b) = chunk_data();
    let (repo, ids) = repo_with_chunks(&[&a, &b]);
    let cache = new_cache();
    let refs = vec![chunk_ref(ids[0], 1000), chunk_ref(ids[1], b.len())];
    let mut file = dav_file(&repo, &cache, refs, 1650, 0);
    assert_eq!(read(&mut file, 1650), Err(FsError::GeneralFailure));
    assert_eq!(file.pos, 0);
}

/// Before the fix, a read from the start was short and a read past the
/// decoded end underflowed (a panic, which aborts a release build).
#[test]
fn read_bytes_refuses_a_chunk_smaller_than_recorded() {
    let (a, _) = chunk_data();
    let (repo, ids) = repo_with_chunks(&[&a]);
    let cache = new_cache();
    let refs = vec![chunk_ref(ids[0], 2000)];

    let mut file = dav_file(&repo, &cache, refs.clone(), 2000, 0);
    assert_eq!(read(&mut file, 2000), Err(FsError::GeneralFailure));

    let mut file = dav_file(&repo, &cache, refs, 2000, 1500);
    assert_eq!(read(&mut file, 100), Err(FsError::GeneralFailure));
    assert_eq!(file.pos, 1500);
}

/// The cache is keyed by id alone: a cached chunk is still checked
/// against the size each ref records, and a refusal leaves it cached.
#[test]
fn cached_chunk_is_checked_against_each_ref() {
    let (a, _) = chunk_data();
    let (repo, ids) = repo_with_chunks(&[&a]);
    let cache = new_cache();
    let good = chunk_ref(ids[0], a.len());
    assert_eq!(read_chunk_cached(&repo, &cache, &good).unwrap().len(), 1300);
    assert!(cache.lock().unwrap().contains(&ids[0]));
    assert_eq!(
        read_chunk_cached(&repo, &cache, &chunk_ref(ids[0], 1000)),
        Err(FsError::GeneralFailure)
    );
    assert_eq!(*read_chunk_cached(&repo, &cache, &good).unwrap(), a);
}
