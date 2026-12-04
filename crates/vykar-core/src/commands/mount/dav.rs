//! The read-only `dav_server` filesystem over the snapshot VFS.

use std::fmt;
use std::io::SeekFrom;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use dav_server::davpath::DavPath;
use dav_server::fs::*;
use futures_util::stream;
use lru::LruCache;

use crate::repo::Repo;
use crate::snapshot::item::ChunkRef;
use vykar_types::chunk_id::ChunkId;

use super::vfs::{VfsMeta, VfsNode, children_in_runtime, lookup_in_runtime, node_meta};

pub(super) type ChunkCache = Arc<Mutex<LruCache<ChunkId, Arc<Vec<u8>>>>>;

// ─── DavMetaData ───────────────────────────────────────────────────────────

impl DavMetaData for VfsMeta {
    fn len(&self) -> u64 {
        self.size
    }

    fn modified(&self) -> FsResult<SystemTime> {
        Ok(self.mtime)
    }

    fn is_dir(&self) -> bool {
        self.is_dir
    }

    fn is_symlink(&self) -> bool {
        self.is_symlink
    }
}

// ─── DavDirEntry ───────────────────────────────────────────────────────────

struct VykarDirEntry {
    name: String,
    meta: VfsMeta,
}

impl DavDirEntry for VykarDirEntry {
    fn name(&self) -> Vec<u8> {
        self.name.as_bytes().to_vec()
    }

    fn metadata(&self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = self.meta.clone();
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) })
    }
}

// ─── DavFileSystem ─────────────────────────────────────────────────────────

/// Read-only WebDAV filesystem backed by vykar snapshot data.
#[derive(Clone)]
pub(super) struct VykarDavFs {
    pub(super) root: VfsNode,
    pub(super) repo: Arc<Repo>,
    pub(super) cache: Arc<Mutex<LruCache<ChunkId, Arc<Vec<u8>>>>>,
}

impl VykarDavFs {
    /// The node at `path`, loading directories on the way.
    fn lookup(&self, path: &DavPath) -> FsResult<VfsNode> {
        match lookup_in_runtime(&self.root, path.as_bytes()) {
            Ok(Some(node)) => Ok(node),
            Ok(None) => Err(FsError::NotFound),
            Err(e) => {
                tracing::warn!("mount: {path}: {e}");
                Err(FsError::GeneralFailure)
            }
        }
    }
}

impl DavFileSystem for VykarDavFs {
    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        Box::pin(async move {
            let node = self.lookup(path)?;
            Ok(Box::new(node_meta(&node).clone()) as Box<dyn DavMetaData>)
        })
    }

    // The snapshot VFS never follows links, so `metadata` already describes the link itself.
    fn symlink_metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        DavFileSystem::metadata(self, path)
    }

    fn read_dir<'a>(
        &'a self,
        path: &'a DavPath,
        _meta: ReadDirMeta,
    ) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        Box::pin(async move {
            let node = self.lookup(path)?;
            match node {
                VfsNode::Dir(d) => {
                    let children = children_in_runtime(&d).map_err(|e| {
                        tracing::warn!("mount: {path}: {e}");
                        FsError::GeneralFailure
                    })?;
                    let entries: Vec<_> = children
                        .iter()
                        .map(|(name, child)| {
                            Ok(Box::new(VykarDirEntry {
                                name: name.clone(),
                                meta: node_meta(child).clone(),
                            }) as Box<dyn DavDirEntry>)
                        })
                        .collect();
                    Ok(Box::pin(stream::iter(entries)) as FsStream<Box<dyn DavDirEntry>>)
                }
                _ => Err(FsError::Forbidden),
            }
        })
    }

    fn open<'a>(
        &'a self,
        path: &'a DavPath,
        options: OpenOptions,
    ) -> FsFuture<'a, Box<dyn DavFile>> {
        Box::pin(async move {
            if options.write || options.append || options.create || options.create_new {
                return Err(FsError::Forbidden);
            }

            let node = self.lookup(path)?;
            match node {
                VfsNode::File { chunks, meta } => Ok(Box::new(VykarDavFile {
                    chunks,
                    meta,
                    pos: 0,
                    repo: self.repo.clone(),
                    cache: self.cache.clone(),
                }) as Box<dyn DavFile>),
                _ => Err(FsError::Forbidden),
            }
        })
    }
}

// ─── DavFile ───────────────────────────────────────────────────────────────

pub(super) struct VykarDavFile {
    pub(super) chunks: Arc<Vec<ChunkRef>>,
    pub(super) meta: VfsMeta,
    pub(super) pos: u64,
    pub(super) repo: Arc<Repo>,
    pub(super) cache: ChunkCache,
}

impl fmt::Debug for VykarDavFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VykarDavFile")
            .field("pos", &self.pos)
            .field("size", &self.meta.size)
            .field("chunks", &self.chunks.len())
            .finish()
    }
}

/// Read a chunk via the LRU cache, falling back to the repository. Neither
/// lock is held across the storage read, so concurrent misses read in
/// parallel (and two misses on the same chunk both read it).
///
/// The decoded chunk must be exactly `chunk_ref.size` bytes. The cache is
/// keyed by id alone and holds the chunk as decoded, so the length is checked
/// against the ref on every return, hit or miss: another item may name the
/// same chunk with a different, wrong size.
pub(super) fn read_chunk_cached(
    repo: &Repo,
    cache: &ChunkCache,
    chunk_ref: &ChunkRef,
) -> FsResult<Arc<Vec<u8>>> {
    let cached = {
        let mut guard = cache.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(&chunk_ref.id).cloned()
    };
    let data = match cached {
        Some(data) => data,
        None => {
            let data = Arc::new(repo.read_chunk(&chunk_ref.id).map_err(|e| {
                tracing::warn!("mount: chunk {}: {e}", chunk_ref.id);
                FsError::GeneralFailure
            })?);
            let mut guard = cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.put(chunk_ref.id, Arc::clone(&data));
            data
        }
    };
    if data.len() != chunk_ref.size as usize {
        tracing::warn!(
            "mount: chunk {}: decoded {} bytes, the snapshot records {}",
            chunk_ref.id,
            data.len(),
            chunk_ref.size
        );
        return Err(FsError::GeneralFailure);
    }
    Ok(data)
}

impl DavFile for VykarDavFile {
    fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = self.meta.clone();
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) })
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
        let repo = self.repo.clone();
        let cache = self.cache.clone();
        let chunks = self.chunks.clone();
        let start_pos = self.pos;
        let file_size = self.meta.size;

        Box::pin(async move {
            if start_pos >= file_size {
                return Ok(Bytes::new());
            }

            let count = count.min((file_size - start_pos) as usize);

            let result = tokio::task::spawn_blocking(move || -> FsResult<Vec<u8>> {
                let mut buf = Vec::with_capacity(count);
                let mut remaining = count;
                let mut offset = start_pos;
                let mut chunk_start: u64 = 0;

                for chunk_ref in chunks.iter() {
                    let chunk_end = chunk_start + chunk_ref.size as u64;

                    if offset >= chunk_end {
                        chunk_start = chunk_end;
                        continue;
                    }
                    if remaining == 0 {
                        break;
                    }

                    let chunk_data = read_chunk_cached(&repo, &cache, chunk_ref)?;

                    // read_chunk_cached guarantees the chunk is chunk_ref.size
                    // bytes, so chunk_start <= offset < chunk_end holds; the
                    // checked arithmetic keeps a broken invariant an error
                    // rather than a panic.
                    let rest = offset
                        .checked_sub(chunk_start)
                        .and_then(|s| usize::try_from(s).ok())
                        .and_then(|s| chunk_data.get(s..))
                        .ok_or(FsError::GeneralFailure)?;
                    let to_copy = remaining.min(rest.len());
                    buf.extend_from_slice(rest.get(..to_copy).ok_or(FsError::GeneralFailure)?);

                    remaining -= to_copy;
                    offset += to_copy as u64;
                    chunk_start = chunk_end;
                }

                Ok(buf)
            })
            .await
            .map_err(|_| FsError::GeneralFailure)??;

            let bytes_read = result.len() as u64;
            self.pos += bytes_read;
            Ok(Bytes::from(result))
        })
    }

    fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        Box::pin(async move {
            let new_pos = match pos {
                SeekFrom::Start(p) => p,
                SeekFrom::Current(p) => {
                    if p >= 0 {
                        self.pos.saturating_add(p as u64)
                    } else {
                        self.pos
                            .checked_sub((-p) as u64)
                            .ok_or(FsError::GeneralFailure)?
                    }
                }
                SeekFrom::End(p) => {
                    if p >= 0 {
                        self.meta.size.saturating_add(p as u64)
                    } else {
                        self.meta
                            .size
                            .checked_sub((-p) as u64)
                            .ok_or(FsError::GeneralFailure)?
                    }
                }
            };
            self.pos = new_pos;
            Ok(new_pos)
        })
    }

    fn write_buf(&mut self, _buf: Box<dyn bytes::Buf + Send>) -> FsFuture<'_, ()> {
        Box::pin(async { Err(FsError::Forbidden) })
    }

    fn write_bytes(&mut self, _buf: Bytes) -> FsFuture<'_, ()> {
        Box::pin(async { Err(FsError::Forbidden) })
    }

    fn flush(&mut self) -> FsFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}
