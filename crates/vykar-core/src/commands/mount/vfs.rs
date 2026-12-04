//! The snapshot virtual filesystem: directory nodes read on first use
//! (through a snapshot's key index, or its tree built whole) and lookup.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::commands::list as list_cmd;
use crate::commands::listing::ListingView;
use crate::repo::control::CancelToken;
use crate::repo::{Repo, TreeChunkSource};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::{ChunkRef, Item, ItemType};
use vykar_types::error::Result;

// ─── VFS tree ──────────────────────────────────────────────────────────────

/// A node of the virtual filesystem. Directories are shared, so a node is
/// cheap to clone.
#[derive(Clone)]
pub(super) enum VfsNode {
    Dir(Arc<VfsDir>),
    File {
        chunks: Arc<Vec<ChunkRef>>,
        meta: VfsMeta,
    },
    Symlink {
        target: String,
        meta: VfsMeta,
    },
}

/// A directory's children by name.
pub(super) type Children = Arc<HashMap<String, VfsNode>>;

/// A directory: its metadata and its children, known up front or read on
/// first use.
pub(super) struct VfsDir {
    meta: VfsMeta,
    pub(super) children: DirChildren,
}

pub(super) enum DirChildren {
    /// Known up front (whole-built snapshots, the multi-snapshot root, tests).
    Ready(Children),
    /// Read on first use; a failed load is not cached.
    Lazy {
        loader: DirLoader,
        loaded: LoadOnce<Children>,
    },
}

/// What a lazy directory reads its children from.
pub(super) enum DirLoader {
    /// The root of a snapshot not opened yet.
    Snapshot { repo: Arc<Repo>, name: String },
    /// A directory of a snapshot with a usable key index: its raw paths
    /// (several when non-UTF-8 names share a display name; an empty path is
    /// the snapshot root) and its display path from the snapshot root.
    Indexed {
        snap: Arc<IndexedSnapshot>,
        raws: Vec<Vec<u8>>,
        display: String,
    },
    /// Tests: blocks until the channel delivers, then has no children.
    #[cfg(test)]
    Gate(Mutex<std::sync::mpsc::Receiver<()>>),
}

/// A value loaded at most once. Readers of a loaded value take no lock; a
/// load holds only this value's own lock, so concurrent requests for the
/// same value wait while other values load in parallel. A failed load stores
/// nothing.
pub(super) struct LoadOnce<T> {
    value: OnceLock<T>,
    pub(super) loading: Mutex<()>,
}

impl<T> LoadOnce<T> {
    pub(super) fn new() -> Self {
        Self {
            value: OnceLock::new(),
            loading: Mutex::new(()),
        }
    }

    pub(super) fn get(&self) -> Option<&T> {
        self.value.get()
    }

    fn get_or_load(&self, load: impl FnOnce() -> Result<T>) -> Result<&T> {
        if let Some(v) = self.value.get() {
            return Ok(v);
        }
        let _loading = self.loading.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(v) = self.value.get() {
            return Ok(v);
        }
        let v = load()?;
        Ok(self.value.get_or_init(|| v))
    }
}

/// An opened snapshot whose key index is usable.
pub(super) struct IndexedSnapshot {
    pub(super) repo: Arc<Repo>,
    pub(super) meta: SnapshotMeta,
    /// Non-empty segment roots of the index (implicit ancestors come from
    /// them).
    pub(super) roots: Vec<Vec<u8>>,
    /// Set once a directory read fell back to a scan: further directories
    /// come from the snapshot's tree built whole.
    pub(super) degraded: AtomicBool,
    pub(super) whole: LoadOnce<VfsNode>,
}

impl VfsDir {
    pub(super) fn ready(children: HashMap<String, VfsNode>, meta: VfsMeta) -> Self {
        Self {
            meta,
            children: DirChildren::Ready(Arc::new(children)),
        }
    }

    pub(super) fn lazy(loader: DirLoader, meta: VfsMeta) -> Self {
        Self {
            meta,
            children: DirChildren::Lazy {
                loader,
                loaded: LoadOnce::new(),
            },
        }
    }

    /// The children, loading them on first use (blocking I/O).
    pub(super) fn children(&self) -> Result<Children> {
        match &self.children {
            DirChildren::Ready(c) => Ok(c.clone()),
            DirChildren::Lazy { loader, loaded } => loaded.get_or_load(|| loader.load()).cloned(),
        }
    }

    /// The children if already known, without I/O or waiting.
    pub(super) fn children_if_loaded(&self) -> Option<Children> {
        match &self.children {
            DirChildren::Ready(c) => Some(c.clone()),
            DirChildren::Lazy { loaded, .. } => loaded.get().cloned(),
        }
    }

    #[cfg(test)]
    pub(super) fn is_loaded(&self) -> bool {
        self.children_if_loaded().is_some()
    }
}

impl DirLoader {
    fn load(&self) -> Result<Children> {
        match self {
            DirLoader::Snapshot { repo, name } => load_snapshot_root(repo, name),
            DirLoader::Indexed {
                snap,
                raws,
                display,
            } => load_indexed(snap, raws, display),
            #[cfg(test)]
            DirLoader::Gate(rx) => {
                let _ = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                Ok(Arc::new(HashMap::new()))
            }
        }
    }
}

/// Metadata for a VFS node, compatible with WebDAV metadata requirements.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct VfsMeta {
    pub(super) size: u64,
    pub(super) mtime: SystemTime,
    pub(super) is_dir: bool,
    pub(super) is_symlink: bool,
}

impl VfsMeta {
    fn from_item(item: &Item) -> Self {
        let mtime = if item.mtime >= 0 {
            UNIX_EPOCH + std::time::Duration::from_nanos(item.mtime as u64)
        } else {
            UNIX_EPOCH
        };
        Self {
            size: item.size,
            mtime,
            is_dir: item.entry_type == ItemType::Directory,
            is_symlink: item.entry_type == ItemType::Symlink,
        }
    }

    pub(super) fn dir_default() -> Self {
        Self {
            size: 0,
            mtime: UNIX_EPOCH,
            is_dir: true,
            is_symlink: false,
        }
    }
}

pub(super) fn node_meta(node: &VfsNode) -> &VfsMeta {
    match node {
        VfsNode::Dir(d) => &d.meta,
        VfsNode::File { meta, .. } => meta,
        VfsNode::Symlink { meta, .. } => meta,
    }
}

/// The non-empty segment roots of `meta`'s key index, or `None` when it has
/// no usable index.
pub(super) fn indexed_roots(meta: &SnapshotMeta) -> Option<Vec<Vec<u8>>> {
    let view = ListingView::new(meta);
    let index = view.index().ok()?;
    Some(
        index
            .segments
            .iter()
            .filter(|s| !s.root.is_empty())
            .map(|s| s.root.to_vec())
            .collect(),
    )
}

/// The root directory of snapshot `name`: read through its key index one
/// directory at a time when it has a usable one (the root's children are
/// read here), else its whole tree (built here); the item count is returned
/// for a whole build. A pointer the chunk index lacks is refused up front.
pub(super) fn open_snapshot(repo: &Arc<Repo>, name: &str) -> Result<(VfsNode, Option<usize>)> {
    let meta = list_cmd::load_snapshot_meta(repo, name)?;
    list_cmd::resolve_from_index(repo.chunk_index(), &meta.item_ptrs)?;
    match indexed_roots(&meta) {
        Some(roots) => {
            let snap = Arc::new(IndexedSnapshot {
                repo: Arc::clone(repo),
                meta,
                roots,
                degraded: AtomicBool::new(false),
                whole: LoadOnce::new(),
            });
            let children = load_indexed(&snap, &[Vec::new()], "")?;
            Ok((
                VfsNode::Dir(Arc::new(VfsDir {
                    meta: VfsMeta::dir_default(),
                    children: DirChildren::Ready(children),
                })),
                None,
            ))
        }
        None => {
            let (root, count) = build_whole(repo, &meta)?;
            Ok((root, Some(count)))
        }
    }
}

/// The children of snapshot `name`'s root directory.
fn load_snapshot_root(repo: &Arc<Repo>, name: &str) -> Result<Children> {
    match open_snapshot(repo, name)?.0 {
        VfsNode::Dir(d) => Ok(d.children_if_loaded().unwrap_or_default()),
        _ => Ok(Children::default()),
    }
}

/// A child while a directory's children are collected.
enum ChildBuild {
    Dir {
        meta: VfsMeta,
        raws: Vec<Vec<u8>>,
    },
    File {
        chunks: Vec<ChunkRef>,
        meta: VfsMeta,
    },
    Symlink {
        target: String,
        meta: VfsMeta,
    },
}

/// `a/b` (`b` when `a` is empty).
fn join_path(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut p = a.to_vec();
    if !p.is_empty() {
        p.push(b'/');
    }
    p.extend_from_slice(b);
    p
}

/// Children of the directory whose raw paths are `raws` (display path
/// `display`): the implicit ancestors of segment roots under it, then its
/// entries through the key index (`dir_entries`), merged as
/// `insert_into_tree` merges.
pub(super) fn load_indexed(
    snap: &Arc<IndexedSnapshot>,
    raws: &[Vec<u8>],
    display_path: &str,
) -> Result<Children> {
    if snap.degraded.load(AtomicOrdering::Relaxed) {
        return whole_children(snap, display_path);
    }
    let mut build: HashMap<String, ChildBuild> = HashMap::new();
    let view = ListingView::new(&snap.meta);
    let mut done: Vec<&[u8]> = Vec::new();
    for raw in raws {
        if done.contains(&raw.as_slice()) {
            continue;
        }
        done.push(raw);
        for root in &snap.roots {
            let rest = if raw.is_empty() {
                Some(root.as_slice())
            } else {
                root.strip_prefix(raw.as_slice())
                    .and_then(|r| r.strip_prefix(b"/"))
            };
            let Some(c) = rest
                .and_then(|r| r.split(|b| *b == b'/').next())
                .filter(|c| !c.is_empty())
            else {
                continue;
            };
            let child_raw = join_path(raw, c);
            let name = String::from_utf8_lossy(c).into_owned();
            match build.get_mut(&name) {
                Some(ChildBuild::Dir { raws, .. }) => {
                    if !raws.contains(&child_raw) {
                        raws.push(child_raw);
                    }
                }
                Some(_) => {}
                None => {
                    build.insert(
                        name,
                        ChildBuild::Dir {
                            meta: VfsMeta::dir_default(),
                            raws: vec![child_raw],
                        },
                    );
                }
            }
        }
        let mut entries = 0usize;
        let read = view.dir_entries(&snap.repo, raw, &CancelToken::new(), |item| {
            entries += 1;
            let Some(name) = item.path.rsplit('/').next().filter(|n| !n.is_empty()) else {
                return Ok(());
            };
            let meta = VfsMeta::from_item(&item);
            match item.entry_type {
                ItemType::Directory => {
                    if let Some(ChildBuild::Dir { meta: m, raws }) = build.get_mut(name) {
                        *m = meta;
                        if !raws.iter().any(|r| r.as_slice() == item.path_bytes()) {
                            raws.push(item.path_bytes().to_vec());
                        }
                    } else {
                        build.insert(
                            name.to_string(),
                            ChildBuild::Dir {
                                meta,
                                raws: vec![item.path_bytes().to_vec()],
                            },
                        );
                    }
                }
                ItemType::RegularFile => {
                    build.insert(
                        name.to_string(),
                        ChildBuild::File {
                            chunks: item.chunks,
                            meta,
                        },
                    );
                }
                ItemType::Symlink => {
                    build.insert(
                        name.to_string(),
                        ChildBuild::Symlink {
                            target: item.link_target.unwrap_or_default(),
                            meta,
                        },
                    );
                }
            }
            Ok(())
        })?;
        tracing::debug!(
            "mount: snapshot {} dir {:?}: {} entries, via index {}, {} tree chunks",
            snap.meta.name,
            display_path,
            entries,
            read.via_index,
            read.chunks_read
        );
        if !read.via_index {
            tracing::warn!(
                "mount: snapshot {}: a directory read fell back to a scan ({}); \
                 reading its further directories from the whole listing",
                snap.meta.name,
                read.fallback.as_deref().unwrap_or("unknown reason")
            );
            snap.degraded.store(true, AtomicOrdering::Relaxed);
        }
    }
    let children = build
        .into_iter()
        .map(|(name, child)| {
            let node = match child {
                ChildBuild::Dir { meta, raws } => {
                    let display = if display_path.is_empty() {
                        name.clone()
                    } else {
                        format!("{display_path}/{name}")
                    };
                    VfsNode::Dir(Arc::new(VfsDir::lazy(
                        DirLoader::Indexed {
                            snap: Arc::clone(snap),
                            raws,
                            display,
                        },
                        meta,
                    )))
                }
                ChildBuild::File { chunks, meta } => VfsNode::File {
                    chunks: Arc::new(chunks),
                    meta,
                },
                ChildBuild::Symlink { target, meta } => VfsNode::Symlink { target, meta },
            };
            (name, node)
        })
        .collect();
    Ok(Arc::new(children))
}

/// The children of display path `display` in the snapshot's tree built
/// whole (built on first use).
fn whole_children(snap: &IndexedSnapshot, display: &str) -> Result<Children> {
    let root = snap
        .whole
        .get_or_load(|| build_whole(&snap.repo, &snap.meta).map(|(root, _)| root))?;
    Ok(match lookup_loaded(root, display.as_bytes()) {
        Ok(Some(VfsNode::Dir(d))) => d.children_if_loaded().unwrap_or_default(),
        _ => Children::default(),
    })
}

/// A node of a tree under construction (the whole-built tree).
enum BuildNode {
    Dir {
        children: HashMap<String, BuildNode>,
        meta: VfsMeta,
    },
    File {
        chunks: Vec<ChunkRef>,
        meta: VfsMeta,
    },
    Symlink {
        target: String,
        meta: VfsMeta,
    },
}

impl BuildNode {
    fn finish(self) -> VfsNode {
        match self {
            BuildNode::Dir { children, meta } => VfsNode::Dir(Arc::new(VfsDir::ready(
                children
                    .into_iter()
                    .map(|(name, child)| (name, child.finish()))
                    .collect(),
                meta,
            ))),
            BuildNode::File { chunks, meta } => VfsNode::File {
                chunks: Arc::new(chunks),
                meta,
            },
            BuildNode::Symlink { target, meta } => VfsNode::Symlink { target, meta },
        }
    }
}

/// Insert `item` into a tree under construction.
fn insert_item(root: &mut HashMap<String, BuildNode>, item: &Item) {
    let path = item.path.trim_start_matches('/');
    if path.is_empty() {
        return;
    }
    let components: Vec<&str> = path.split('/').collect();
    insert_into_tree(root, &components, item);
}

/// Snapshot `meta`'s whole tree with every directory known, read a batch of
/// tree chunks at a time; also returns the item count.
fn build_whole(repo: &Repo, meta: &SnapshotMeta) -> Result<(VfsNode, usize)> {
    let mut root = HashMap::new();
    let mut count = 0usize;
    list_cmd::for_each_item_by_chunk(
        repo,
        &meta.item_ptrs,
        TreeChunkSource::CacheFirst,
        list_cmd::LISTING_BATCH_CHUNKS,
        list_cmd::LISTING_BATCH_STORED_BYTES,
        &CancelToken::new(),
        |item| {
            count += 1;
            insert_item(&mut root, &item);
            Ok(())
        },
    )?;
    tracing::debug!("mount: snapshot {} built whole: {count} items", meta.name);
    let tree = BuildNode::Dir {
        children: root,
        meta: VfsMeta::dir_default(),
    };
    Ok((tree.finish(), count))
}

/// Build a VFS tree from a list of snapshot items.
#[cfg(test)]
pub(super) fn build_vfs_tree(items: &[Item]) -> VfsNode {
    let mut root = HashMap::new();
    for item in items {
        insert_item(&mut root, item);
    }
    BuildNode::Dir {
        children: root,
        meta: VfsMeta::dir_default(),
    }
    .finish()
}

fn insert_into_tree(children: &mut HashMap<String, BuildNode>, components: &[&str], item: &Item) {
    let (head, tail) = match components.split_first() {
        Some(parts) => parts,
        None => return,
    };

    if tail.is_empty() {
        let name = (*head).to_string();
        // If this is a directory and one already exists as an intermediate,
        // just update its metadata rather than replacing it (which would lose children).
        if item.entry_type == ItemType::Directory
            && let Some(BuildNode::Dir { meta, .. }) = children.get_mut(&name)
        {
            *meta = VfsMeta::from_item(item);
            return;
        }
        let node = match item.entry_type {
            ItemType::Directory => BuildNode::Dir {
                children: HashMap::new(),
                meta: VfsMeta::from_item(item),
            },
            ItemType::RegularFile => BuildNode::File {
                chunks: item.chunks.clone(),
                meta: VfsMeta::from_item(item),
            },
            ItemType::Symlink => BuildNode::Symlink {
                target: item.link_target.clone().unwrap_or_default(),
                meta: VfsMeta::from_item(item),
            },
        };
        children.insert(name, node);
    } else {
        let dir_name = (*head).to_string();
        let entry = children.entry(dir_name).or_insert_with(|| BuildNode::Dir {
            children: HashMap::new(),
            meta: VfsMeta::dir_default(),
        });
        if let BuildNode::Dir {
            children: dir_children,
            ..
        } = entry
        {
            insert_into_tree(dir_children, tail, item);
        }
    }
}

/// The components of a node path (DavPath bytes): UTF-8 required, empty
/// components skipped.
fn path_components(path: &[u8]) -> Option<impl Iterator<Item = &str>> {
    let s = std::str::from_utf8(path).ok()?;
    Some(s.split('/').filter(|c| !c.is_empty()))
}

/// The node at `path` (DavPath bytes, UTF-8, empty components skipped),
/// loading directories on the way (blocking I/O). The node itself is not
/// loaded.
pub(super) fn lookup(root: &VfsNode, path: &[u8]) -> Result<Option<VfsNode>> {
    let Some(components) = path_components(path) else {
        return Ok(None);
    };
    let mut current = root.clone();
    for component in components {
        let next = match &current {
            VfsNode::Dir(d) => d.children()?.get(component).cloned(),
            _ => None,
        };
        match next {
            Some(n) => current = n,
            None => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// A directory on the way of [`lookup_loaded`] is not loaded yet.
struct NotLoaded;

/// [`lookup`] without I/O: `Err(NotLoaded)` when a directory on the way is
/// not loaded yet.
fn lookup_loaded(root: &VfsNode, path: &[u8]) -> std::result::Result<Option<VfsNode>, NotLoaded> {
    let Some(components) = path_components(path) else {
        return Ok(None);
    };
    let mut current = root.clone();
    for component in components {
        let next = match &current {
            VfsNode::Dir(d) => d
                .children_if_loaded()
                .ok_or(NotLoaded)?
                .get(component)
                .cloned(),
            _ => None,
        };
        match next {
            Some(n) => current = n,
            None => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// [`lookup_loaded`], else [`lookup`] inside `tokio::task::block_in_place`
/// (the server's multi-thread runtime; outside a runtime it just runs).
pub(super) fn lookup_in_runtime(root: &VfsNode, path: &[u8]) -> Result<Option<VfsNode>> {
    if let Ok(found) = lookup_loaded(root, path) {
        return Ok(found);
    }
    tokio::task::block_in_place(|| lookup(root, path))
}

/// A directory's children, loading them inside `block_in_place` when they
/// are not known yet.
pub(super) fn children_in_runtime(dir: &VfsDir) -> Result<Children> {
    match dir.children_if_loaded() {
        Some(c) => Ok(c),
        None => tokio::task::block_in_place(|| dir.children()),
    }
}
