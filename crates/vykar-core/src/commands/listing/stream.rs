//! A listing's item stream: the lazy reader ([`LazyItemStream`]), the
//! whole-stream loaders and the item decoder ([`for_each_decoded_item`]).

use std::io::{BufRead, Read};
use std::sync::Arc;

use serde::Deserialize;
use tracing::info;

use crate::repo::control::CancelToken;
use crate::repo::format::{BlobLocation, decode_chunk_into};
use crate::repo::relocate::{self, MAX_RELOCATE_ROUNDS, RelocationSource, pack_not_found};
use crate::repo::tree_cache::TreeChunkCache;
use crate::repo::{Repo, TreeChunkSource};
use crate::snapshot::SnapshotMeta;
use crate::snapshot::item::Item;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::meta::load_snapshot_meta;

/// Load and deserialize all items from a snapshot.
pub fn load_snapshot_items(
    repo: &Repo,
    snapshot_name: &str,
    cancel: &CancelToken,
) -> Result<Vec<Item>> {
    let items_stream = load_snapshot_item_stream(repo, snapshot_name, cancel)?;
    decode_items_stream(&items_stream)
}

/// Load the raw concatenated item stream bytes for a snapshot, reading tree
/// chunks from the local tree-chunk cache first.
pub fn load_snapshot_item_stream(
    repo: &Repo,
    snapshot_name: &str,
    cancel: &CancelToken,
) -> Result<Vec<u8>> {
    let snapshot_meta = load_snapshot_meta(repo, snapshot_name)?;
    load_item_stream_from_ptrs(repo, &snapshot_meta.item_ptrs, cancel)
}

/// [`load_snapshot_item_stream`], reading every tree chunk from storage (never
/// the local tree-chunk cache, which is not filled either). For commands that
/// verify the repository.
pub fn load_snapshot_item_stream_from_storage(
    repo: &Repo,
    snapshot_name: &str,
    cancel: &CancelToken,
) -> Result<Vec<u8>> {
    let snapshot_meta = load_snapshot_meta(repo, snapshot_name)?;
    load_item_stream_of_meta(repo, &snapshot_meta, cancel)
}

/// The item stream of `meta`, read like
/// [`load_snapshot_item_stream_from_storage`].
pub(crate) fn load_item_stream_of_meta(
    repo: &Repo,
    meta: &SnapshotMeta,
    cancel: &CancelToken,
) -> Result<Vec<u8>> {
    resolve_and_read(
        repo,
        &meta.item_ptrs,
        resolve_through_index,
        cancel,
        TreeChunkSource::Storage,
    )
}

/// Load the chunk index of the snapshot view captured at open (the local
/// chunk table when it is at the open head, so without an index download).
/// Item-stream reads resolve through it.
pub fn ensure_snapshot_view_index(repo: &mut Repo) -> Result<()> {
    repo.load_chunk_index_for_snapshot_view()
}

/// `(chunk_id, pack_id, pack_offset, stored_size)` of one item-stream chunk.
pub(crate) type ChunkLoc = (ChunkId, PackId, u64, u32);

/// Upper bound on one range read of [`LazyItemStream`]. Smaller than the
/// eager reader's 16 MiB coalescing cap because the raw window stays resident
/// while its chunks are decoded; item-stream chunks average about 32 KiB
/// plaintext, so one window still spans dozens of them.
const LAZY_WINDOW_MAX: u64 = 4 * 1024 * 1024;

/// Largest gap between two stream-consecutive chunks of one pack that is
/// still read through rather than split into two range reads.
const LAZY_WINDOW_GAP: u64 = 256 * 1024;

pub(crate) fn resolve_from_index(
    index: &crate::index::LiveIndex,
    ids: &[ChunkId],
) -> Result<Vec<ChunkLoc>> {
    ids.iter()
        .map(|id| {
            let e = index.get(id).ok_or(VykarError::ChunkNotInIndex(*id))?;
            Ok((*id, e.pack_id, e.pack_offset, e.stored_size))
        })
        .collect()
}

/// A snapshot's item stream read on demand: only the current range read
/// (at most `LAZY_WINDOW_MAX`, 4 MiB) and the plaintext of the chunk being decoded
/// are resident, instead of the whole decompressed stream. Every tree chunk
/// holds whole entries (see `ListingWriter`); this reader does not rely on it
/// and decodes across chunk boundaries through its [`BufRead`] impl.
///
/// A chunk held by the local tree-chunk cache is decoded from there on its
/// own, and windows stop before such a chunk, so it is not downloaded;
/// downloaded chunks are written to the cache.
///
/// Holds its own storage and crypto handles so the caller can keep using the
/// repository mutably while the stream is being consumed. Every chunk is
/// authenticated (AEAD), exactly like [`Repo::read_chunks_coalesced_into`].
///
/// A pack that answers 404 (a concurrent compact repacked or removed it
/// after the index was loaded) is re-resolved against the latest head
/// (`repo::relocate`), on every such 404: the remaining chunks of that pack
/// are looked up again and the read retried where the latest head stores
/// them; a chunk the latest head no longer has fails the stream with
/// [`VykarError::ChunkRemovedDuringRead`]. Any other failure to read or
/// decode a chunk at its location re-resolves the remaining locations once
/// through the index at a freshly read head, downloaded and dropped right
/// after, and the read is retried.
pub struct LazyItemStream<'a> {
    storage: Arc<dyn StorageBackend>,
    crypto: Arc<dyn CryptoEngine>,
    cancel: &'a CancelToken,
    chunks: Vec<ChunkLoc>,
    /// Re-resolves the chunks of a pack that answered 404.
    relocation: RelocationSource,
    /// The last error came from the 404 path, which re-resolved already.
    pack_missing: bool,
    /// The local tree-chunk cache: read before a window is planned, filled
    /// from every window. `None` reads storage only.
    cache: Option<TreeChunkCache>,
    /// Chunks decoded from the cache, for the end-of-stream debug line.
    cache_hits: usize,
    /// Whether the locations were already re-resolved once.
    retried: bool,
    /// Range-read cap; [`LAZY_WINDOW_MAX`] outside tests.
    window_max: u64,
    /// Index into `chunks` of the next chunk to decode.
    next: usize,
    /// Raw bytes of the current range read, starting at pack offset
    /// `window_start` and covering `chunks[next..window_end]`.
    window: Vec<u8>,
    window_start: u64,
    window_end: usize,
    /// Plaintext of the chunk being decoded and the read position in it.
    cur: Vec<u8>,
    pos: usize,
    /// The repository error behind the last failed read; `io::Error` cannot
    /// carry it through the msgpack decoder, so it is recovered from here.
    error: Option<VykarError>,
    /// Range reads issued, for the end-of-stream debug line.
    reads: usize,
    done: bool,
}

impl<'a> LazyItemStream<'a> {
    /// Open the stream of `item_ptrs` on a repository whose chunk index is
    /// already loaded ([`ensure_snapshot_view_index`], or a repository
    /// opened with `OpenOptions::with_index`). Resolves every pointer, then
    /// performs the first read.
    pub(crate) fn open(
        repo: &Repo,
        item_ptrs: &[ChunkId],
        cancel: &'a CancelToken,
    ) -> Result<LazyItemStream<'a>> {
        cancel.check()?;
        let chunks = resolve_from_index(repo.chunk_index(), item_ptrs)?;

        let mut stream = LazyItemStream {
            storage: Arc::clone(repo.storage()),
            crypto: Arc::clone(repo.crypto()),
            cancel,
            chunks,
            relocation: repo.relocation_source(),
            pack_missing: false,
            cache: repo.tree_cache().cloned(),
            cache_hits: 0,
            retried: false,
            window_max: LAZY_WINDOW_MAX,
            next: 0,
            window: Vec::new(),
            window_start: 0,
            window_end: 0,
            cur: Vec::new(),
            pos: 0,
            error: None,
            reads: 0,
            done: false,
        };
        if let Err(e) = stream.fill_buf() {
            return Err(stream.error.take().unwrap_or(VykarError::Io(e)));
        }
        Ok(stream)
    }

    /// A stream over explicit chunk locations with a custom range-read cap,
    /// for tests that exercise window and chunk boundaries.
    #[cfg(test)]
    /// `retry: false` disables the re-resolve on a failed read.
    pub(crate) fn for_test(
        repo: &Repo,
        chunks: Vec<ChunkLoc>,
        retry: bool,
        window_max: u64,
        cancel: &'a CancelToken,
    ) -> Self {
        Self {
            storage: Arc::clone(repo.storage()),
            crypto: Arc::clone(repo.crypto()),
            cancel,
            chunks,
            relocation: repo.relocation_source(),
            pack_missing: false,
            cache: None,
            cache_hits: 0,
            retried: !retry,
            window_max,
            next: 0,
            window: Vec::new(),
            window_start: 0,
            window_end: 0,
            cur: Vec::new(),
            pos: 0,
            error: None,
            reads: 0,
            done: false,
        }
    }

    /// [`Self::for_test`] reading through the repository's tree-chunk cache.
    #[cfg(test)]
    pub(crate) fn for_test_with_cache(
        repo: &Repo,
        chunks: Vec<ChunkLoc>,
        retry: bool,
        window_max: u64,
        cancel: &'a CancelToken,
    ) -> Self {
        Self {
            cache: repo.tree_cache().cloned(),
            ..Self::for_test(repo, chunks, retry, window_max, cancel)
        }
    }

    /// Whether a location failed and the stream re-resolved the rest.
    #[cfg(test)]
    pub(crate) fn retried(&self) -> bool {
        self.retried
    }

    /// Call `visit` for each item in stream order.
    pub fn for_each_item(&mut self, visit: impl FnMut(Item) -> Result<()>) -> Result<()> {
        let result = for_each_item_in(&mut *self, visit);
        result.map_err(|e| self.error.take().unwrap_or(e))
    }

    /// Pick the range read that starts at chunk `first`: it extends over the
    /// following stream chunks while they sit forward in the same pack and
    /// are not in the tree-chunk cache, with gaps of at most
    /// [`LAZY_WINDOW_GAP`], up to [`LAZY_WINDOW_MAX`] bytes.
    /// Returns `(start, end, end_chunk)`.
    fn plan_window(&self, first: usize) -> Result<(PackId, u64, u64, usize)> {
        let overflow = |pack: &PackId| {
            VykarError::InvalidFormat(format!("pack offset overflow in item stream (pack {pack})"))
        };
        let &(_, pack, start, size) = self
            .chunks
            .get(first)
            .ok_or_else(|| VykarError::Other("item stream window out of range".into()))?;
        let mut end = start
            .checked_add(u64::from(size))
            .ok_or_else(|| overflow(&pack))?;
        let mut next = first + 1;
        while let Some(&(id, p, offset, size)) = self.chunks.get(next) {
            if p != pack || offset < end {
                break;
            }
            // A cached chunk is decoded from the cache, not downloaded.
            if self.cache.as_ref().is_some_and(|c| c.contains(&id)) {
                break;
            }
            let blob_end = offset
                .checked_add(u64::from(size))
                .ok_or_else(|| overflow(&pack))?;
            if offset - end > LAZY_WINDOW_GAP || blob_end - start > self.window_max {
                break;
            }
            end = blob_end;
            next += 1;
        }
        Ok((pack, start, end, next))
    }

    /// Decode `chunks[next]` into `cur`, fetching a new window first if the
    /// chunk is not in the current one.
    fn try_load_next(&mut self) -> Result<()> {
        let idx = self.next;
        if idx >= self.window_end {
            // Free the consumed window before fetching the next one.
            self.window = Vec::new();
            self.cancel.check()?;
            if self.load_cached(idx) {
                return Ok(());
            }
            let mut rounds = 0;
            let (window, start, end_chunk) = loop {
                let (pack, start, end, end_chunk) = self.plan_window(idx)?;
                if let Some(window) =
                    self.storage
                        .get_range(&pack.storage_key(), start, end - start)?
                {
                    break (window, start, end_chunk);
                }
                let relocated = if rounds == MAX_RELOCATE_ROUNDS {
                    Err(pack_not_found(&pack))
                } else {
                    self.relocate_rest(&pack)
                };
                if let Err(e) = relocated {
                    self.pack_missing = true;
                    return Err(e);
                }
                rounds += 1;
            };
            self.window = window;
            self.window_start = start;
            self.window_end = end_chunk;
            self.reads += 1;
        }
        let &(chunk_id, pack_id, offset, stored_size) = self
            .chunks
            .get(idx)
            .ok_or_else(|| VykarError::Other("item stream chunk out of range".into()))?;
        let blob = usize::try_from(offset - self.window_start)
            .ok()
            .and_then(|local| {
                self.window
                    .get(local..local.checked_add(stored_size as usize)?)
            })
            .ok_or_else(|| {
                VykarError::Other(format!(
                    "blob extends beyond downloaded range in pack {pack_id}"
                ))
            })?;
        // Decode a copy: after a failed decode the window is kept and the
        // same bytes are decoded again on retry.
        let mut raw = blob.to_vec();
        let mut plaintext = Vec::new();
        decode_chunk_into(
            &mut raw,
            BlobLocation {
                chunk_id,
                pack_id,
                pack_offset: offset,
                stored_size,
            },
            self.crypto.as_ref(),
            None,
            false,
            &mut plaintext,
        )?;
        if let Some(cache) = &self.cache {
            cache.insert(&chunk_id, blob);
        }
        self.cur = plaintext;
        self.pos = 0;
        self.next += 1;
        Ok(())
    }

    /// `pack` answered 404: look the stream's remaining chunks in it up at
    /// the latest head and move them there. A chunk the latest head no
    /// longer has is [`VykarError::ChunkRemovedDuringRead`].
    fn relocate_rest(&mut self, pack: &PackId) -> Result<()> {
        let at: Vec<usize> = (self.next..self.chunks.len())
            .filter(|&i| self.chunks.get(i).is_some_and(|c| c.1 == *pack))
            .collect();
        let ids: Vec<ChunkId> = at
            .iter()
            .filter_map(|&i| self.chunks.get(i).map(|c| c.0))
            .collect();
        let located = self.relocation.relocator().relocate(pack, &ids)?;
        for (i, loc) in at.into_iter().zip(located) {
            let Some(chunk) = self.chunks.get_mut(i) else {
                continue;
            };
            match loc {
                relocate::Located::Gone => {
                    return Err(VykarError::ChunkRemovedDuringRead { chunk_id: chunk.0 });
                }
                relocate::Located::At {
                    pack_id,
                    pack_offset,
                    stored_size,
                } => *chunk = (chunk.0, pack_id, pack_offset, stored_size),
            }
        }
        Ok(())
    }

    /// Decode `chunks[idx]` from the tree-chunk cache into `cur`. False when
    /// there is no cache or no entry, or the entry does not decode (it is
    /// deleted then); the caller downloads the chunk.
    fn load_cached(&mut self, idx: usize) -> bool {
        let Some(cache) = &self.cache else {
            return false;
        };
        let Some(&(chunk_id, pack_id, pack_offset, stored_size)) = self.chunks.get(idx) else {
            return false;
        };
        let Some(mut stored) = cache.get(&chunk_id) else {
            return false;
        };
        let mut plaintext = Vec::new();
        let at = BlobLocation {
            chunk_id,
            pack_id,
            pack_offset,
            stored_size,
        };
        if let Err(e) = decode_chunk_into(
            &mut stored,
            at,
            self.crypto.as_ref(),
            None,
            false,
            &mut plaintext,
        ) {
            tracing::debug!("tree-chunk cache: entry {chunk_id} does not decode: {e:?}");
            cache.remove(&chunk_id);
            return false;
        }
        self.cur = plaintext;
        self.pos = 0;
        self.next += 1;
        // The next chunk plans a window afresh.
        self.window_end = self.next;
        self.cache_hits += 1;
        true
    }

    fn load_next(&mut self) -> Result<()> {
        match self.try_load_next() {
            Ok(()) => Ok(()),
            // A cancellation is not a stale location.
            Err(e @ VykarError::Interrupted) => Err(e),
            // A 404 was re-resolved against the latest head already.
            Err(e) if self.pack_missing => {
                self.pack_missing = false;
                Err(e)
            }
            Err(e) if !self.retried => {
                info!("item-stream chunk unreadable, re-resolving against the latest index: {e}");
                self.retried = true;
                // When the retry cannot be set up, the read error is the one
                // to report, not the retry's.
                let rest = self.chunks.get(self.next..).unwrap_or_default();
                let ids: Vec<ChunkId> = rest.iter().map(|c| c.0).collect();
                let resolved = Repo::fetch_full_index(self.storage.as_ref(), self.crypto.as_ref())
                    .and_then(|index| resolve_from_index(&index, &ids));
                let resolved = match resolved {
                    Ok(resolved) => resolved,
                    Err(retry @ VykarError::Interrupted) => return Err(retry),
                    Err(retry) => {
                        info!("cannot re-resolve the item stream: {retry}");
                        return Err(e);
                    }
                };
                self.chunks.truncate(self.next);
                self.chunks.extend(resolved);
                self.window = Vec::new();
                self.window_end = self.next;
                self.try_load_next()
            }
            Err(e) => Err(e),
        }
    }
}

impl BufRead for LazyItemStream<'_> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        while self.pos >= self.cur.len() {
            if self.next >= self.chunks.len() {
                self.cur = Vec::new();
                self.window = Vec::new();
                self.pos = 0;
                if !self.done {
                    self.done = true;
                    tracing::debug!(
                        "item stream: {} chunks, {} from cache, in {} range reads",
                        self.chunks.len(),
                        self.cache_hits,
                        self.reads
                    );
                }
                break;
            }
            if let Err(e) = self.load_next() {
                let msg = e.to_string();
                self.error = Some(e);
                // Not `ErrorKind::Interrupted`: rmp-serde retries those.
                return Err(std::io::Error::other(msg));
            }
        }
        Ok(self.cur.get(self.pos..).unwrap_or_default())
    }

    fn consume(&mut self, amt: usize) {
        self.pos = self.pos.saturating_add(amt).min(self.cur.len());
    }
}

impl Read for LazyItemStream<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let avail = self.fill_buf()?;
        let n = avail.len().min(buf.len());
        if let (Some(dst), Some(src)) = (buf.get_mut(..n), avail.get(..n)) {
            dst.copy_from_slice(src);
        }
        self.consume(n);
        Ok(n)
    }
}

/// Decode concatenated msgpack items from `reader` until it is exhausted.
fn for_each_item_in<R: BufRead>(
    reader: R,
    mut visit: impl FnMut(Item) -> Result<()>,
) -> Result<()> {
    let mut de = rmp_serde::Deserializer::new(reader);
    // Between items the decoder holds no peeked marker, so an empty buffer
    // here is a clean end of stream.
    while !de.get_mut().fill_buf()?.is_empty() {
        let item = Item::deserialize(&mut de)?;
        visit(item)?;
    }
    Ok(())
}

/// Anything restore can stream items from: a materialized item stream or a
/// [`LazyItemStream`].
pub trait ItemSource {
    fn for_each_item(self, visit: impl FnMut(Item) -> Result<()>) -> Result<()>;
}

impl<T: AsRef<[u8]> + ?Sized> ItemSource for &T {
    fn for_each_item(self, visit: impl FnMut(Item) -> Result<()>) -> Result<()> {
        for_each_decoded_item(self.as_ref(), visit)
    }
}

impl ItemSource for &mut LazyItemStream<'_> {
    fn for_each_item(self, visit: impl FnMut(Item) -> Result<()>) -> Result<()> {
        LazyItemStream::for_each_item(self, visit)
    }
}

/// Load the raw concatenated item stream bytes from chunk pointers using the chunk index,
/// reading tree chunks from the local tree-chunk cache first.
/// Returns ChunkNotInIndex if a chunk is missing from the chunk index, cached or not.
pub fn load_item_stream_from_ptrs(
    repo: &Repo,
    item_ptrs: &[ChunkId],
    cancel: &CancelToken,
) -> Result<Vec<u8>> {
    resolve_and_read(
        repo,
        item_ptrs,
        resolve_through_index,
        cancel,
        TreeChunkSource::CacheFirst,
    )
}

/// The location of `chunk_id` in the repository's chunk index.
fn resolve_through_index(chunk_id: &ChunkId, repo: &Repo) -> Result<(PackId, u64, u32)> {
    let entry = repo
        .chunk_index()
        .get(chunk_id)
        .ok_or(VykarError::ChunkNotInIndex(*chunk_id))?;
    Ok((entry.pack_id, entry.pack_offset, entry.stored_size))
}

/// Resolve every chunk location first, then read them via coalesced range
/// reads from `source`. Resolution comes before any read, so a pointer the
/// index lacks fails even when its chunk is cached.
fn resolve_and_read<R>(
    repo: &Repo,
    item_ptrs: &[ChunkId],
    resolve: R,
    cancel: &CancelToken,
    source: TreeChunkSource,
) -> Result<Vec<u8>>
where
    R: Fn(&ChunkId, &Repo) -> Result<(PackId, u64, u32)>,
{
    cancel.check()?;
    let chunks: Vec<(ChunkId, PackId, u64, u32)> = item_ptrs
        .iter()
        .map(|chunk_id| {
            let (pack_id, pack_offset, stored_size) = resolve(chunk_id, repo)?;
            Ok((*chunk_id, pack_id, pack_offset, stored_size))
        })
        .collect::<Result<_>>()?;

    let mut items_stream = Vec::new();
    repo.read_tree_chunks_into(&chunks, &mut items_stream, cancel, source)?;
    Ok(items_stream)
}

/// Decode item stream bytes and call `visit` for each item in stream order.
///
/// Applied to one tree chunk, an error includes a chunk that ends inside an
/// entry; the mark and `check` decode each tree chunk on its own this way.
pub fn for_each_decoded_item(
    items_stream: &[u8],
    mut visit: impl FnMut(Item) -> Result<()>,
) -> Result<()> {
    if items_stream.is_empty() {
        return Ok(());
    }

    // Items are encoded as concatenated MsgPack Item objects.
    let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(items_stream));
    while (de.position() as usize) < items_stream.len() {
        let item = Item::deserialize(&mut de)?;
        visit(item)?;
    }
    Ok(())
}

/// Stream items from a snapshot without materializing `Vec<Item>`.
pub fn for_each_snapshot_item(
    repo: &Repo,
    snapshot_name: &str,
    cancel: &CancelToken,
    visit: impl FnMut(Item) -> Result<()>,
) -> Result<()> {
    let items_stream = load_snapshot_item_stream(repo, snapshot_name, cancel)?;
    for_each_decoded_item(&items_stream, visit)
}

fn decode_items_stream(items_stream: &[u8]) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    for_each_decoded_item(items_stream, |item| {
        items.push(item);
        Ok(())
    })?;
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::decode_items_stream;
    use crate::snapshot::item::Item;

    #[test]
    fn decode_streamed_item_sequence() {
        let item = Item {
            path: "b.txt".into(),
            entry_type: crate::snapshot::item::ItemType::RegularFile,
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            user: None,
            group: None,
            mtime: 0,
            atime: None,
            ctime: None,
            size: 0,
            chunks: Vec::new(),
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&rmp_serde::to_vec(&item).unwrap());
        bytes.extend_from_slice(&rmp_serde::to_vec(&item).unwrap());

        let decoded = decode_items_stream(&bytes).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].path, "b.txt");
        assert_eq!(decoded[1].path, "b.txt");
    }
}
