//! The one writer of snapshot listings (backup, command dumps, the
//! `check --repair` rewriter): entries are encoded into the item stream
//! one at a time, the stream is cut into tree chunks after whole entries
//! (see [`ItemStreamCutter`]), and each chunk is stored as it closes,
//! through [`WriteSession::store`].
//!
//! Entries are encoded in snapshot format `CURRENT_FORMAT_VERSION`, which
//! [`ListingWriter::finish`] reports.
//!
//! Invariant: a tree chunk holds whole entries, so it decodes on its own.
//! The mark and `check` decode each distinct tree chunk once and rely
//! on this; they reject a chunk that ends inside an entry.
//!
//! The writer also builds the listing's key index (see
//! [`crate::snapshot::listing`]) from the paths it appends.
//! [`ListingWriter::begin_segment`] starts a listing segment (a source root,
//! or the command dumps) at a tree-chunk boundary, closing the open chunk
//! even when it is below the minimum size. The first entry that breaks order
//! 1 (out of order, outside its segment root, or with an empty path
//! component) makes the index order 0, which readers scan.
//!
//! A tree chunk is never larger than [`MAX_TREE_CHUNK_LEN`]: one file's
//! chunk-reference list is one entry and is never split, so an entry that
//! would push the open chunk past it is refused with an error that names the
//! file (readers refuse a larger tree chunk, see
//! `compress::MAX_TREE_DECOMPRESS_SIZE`).

use vykar_types::chunk_id::{ChunkHasher, ChunkId};
use vykar_types::error::{Result, VykarError};

use super::item_cut::ItemStreamCutter;
use crate::compress::Compression;
use crate::repo::pack::PackType;
use crate::repo::{ChunkInput, Repo, WriteSession};
use crate::snapshot::item::Item;
use crate::snapshot::listing::{ListingIndexBuilder, encode_ext};

/// Largest tree chunk the writer stores: the readers' limit
/// (`MAX_TREE_DECOMPRESS_SIZE`) less a margin. A tree chunk is stored raw
/// when compression does not pay, and the stored blob (tag, encryption
/// envelope) is then slightly larger than its plaintext; SFTP refuses a range
/// read over 1 GiB (`MAX_GET_RANGE_BYTES`), so a plaintext right at the
/// readers' limit would be stored but unreadable over SFTP.
const MAX_TREE_CHUNK_LEN: usize = crate::compress::MAX_TREE_DECOMPRESS_SIZE as usize - (64 << 10);

#[cfg(test)]
thread_local! {
    /// Tree-chunk limit override for tests (0: [`MAX_TREE_CHUNK_LEN`]).
    static MAX_CHUNK_LEN_OVERRIDE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Tests: writers created on this thread while the guard lives refuse
/// tree chunks over `n` bytes.
#[cfg(test)]
pub(crate) fn override_max_tree_chunk_len(n: usize) -> impl Drop {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            MAX_CHUNK_LEN_OVERRIDE.with(|c| c.set(0));
        }
    }
    MAX_CHUNK_LEN_OVERRIDE.with(|c| c.set(n));
    Guard
}

/// The tree-chunk limit a writer created now uses.
fn max_tree_chunk_len() -> usize {
    #[cfg(test)]
    {
        let n = MAX_CHUNK_LEN_OVERRIDE.with(std::cell::Cell::get);
        if n != 0 {
            return n;
        }
    }
    MAX_TREE_CHUNK_LEN
}

/// Accumulates one snapshot's listing. No `Debug`: the cutter's key
/// derives from the chunk-ID key.
///
/// [`Self::push`] refuses an entry that would make the open tree chunk
/// larger than [`MAX_TREE_CHUNK_LEN`]; the writer must be dropped after
/// that error (or any other).
pub(crate) struct ListingWriter {
    cutter: ItemStreamCutter,
    compression: Compression,
    /// Largest tree chunk this writer stores.
    max_chunk_len: usize,
    /// Encoded entries of the open tree chunk.
    buf: Vec<u8>,
    item_ptrs: Vec<ChunkId>,
    index: ListingIndexBuilder,
}

/// What a finished listing contributes to `SnapshotMeta`.
#[derive(Debug)]
pub(crate) struct FinishedListing {
    pub(crate) item_ptrs: Vec<ChunkId>,
    /// The snapshot format the tree chunks are encoded in.
    pub(crate) format_version: u32,
    /// `SnapshotMeta.ext`: the encoded key index. Always `Some`.
    pub(crate) ext: Option<Vec<u8>>,
}

impl ListingWriter {
    pub(crate) fn new(chunk_hasher: &ChunkHasher, compression: Compression) -> Self {
        Self {
            cutter: ItemStreamCutter::new(chunk_hasher),
            compression,
            max_chunk_len: max_tree_chunk_len(),
            buf: Vec::new(),
            item_ptrs: Vec::new(),
            index: ListingIndexBuilder::new(),
        }
    }

    /// [`Self::new`] with an explicit cutter, so tests can force many small
    /// tree chunks.
    #[cfg(test)]
    pub(crate) fn with_cutter(cutter: ItemStreamCutter, compression: Compression) -> Self {
        Self {
            cutter,
            compression,
            max_chunk_len: max_tree_chunk_len(),
            buf: Vec::new(),
            item_ptrs: Vec::new(),
            index: ListingIndexBuilder::new(),
        }
    }

    /// Start a listing segment (one per resolved source root, and one for
    /// the command dumps): closes the open tree chunk so the segment begins
    /// at a chunk boundary, and records `root` for the key index.
    pub(crate) fn begin_segment(
        &mut self,
        repo: &Repo,
        ws: &mut WriteSession,
        root: Vec<u8>,
    ) -> Result<()> {
        self.close_chunk(repo, ws)?;
        self.index.begin_segment(root);
        Ok(())
    }

    /// Append `item` to the listing. Closes and stores the open tree
    /// chunk right after it when the cut rule says so. Fails, naming the
    /// file, when the entry would make the tree chunk too large to read.
    pub(crate) fn push(&mut self, repo: &Repo, ws: &mut WriteSession, item: &Item) -> Result<()> {
        let start = self.buf.len();
        self.index
            .observe(item.path_bytes(), self.item_ptrs.len(), start == 0);
        rmp_serde::encode::write(&mut self.buf, item)?;
        self.end_entry(repo, ws, &item.path, Some(item.chunks.len()), start)
    }

    /// `push` for an entry already encoded, for tests that write
    /// format-1 listings. `entry` must be exactly one encoded `Item`.
    #[cfg(test)]
    pub(crate) fn push_encoded(
        &mut self,
        repo: &Repo,
        ws: &mut WriteSession,
        path: &str,
        entry: &[u8],
    ) -> Result<()> {
        let start = self.buf.len();
        self.index
            .observe(path.as_bytes(), self.item_ptrs.len(), start == 0);
        self.buf.extend_from_slice(entry);
        self.end_entry(repo, ws, path, None, start)
    }

    /// Refuse the entry that starts at `start` when the open tree chunk is
    /// now over the limit; otherwise cut after it when the rule says so.
    /// `chunk_refs`: the entry's chunk-reference count, when known.
    fn end_entry(
        &mut self,
        repo: &Repo,
        ws: &mut WriteSession,
        path: &str,
        chunk_refs: Option<usize>,
        start: usize,
    ) -> Result<()> {
        let entry_len = self.buf.len() - start;
        if self.buf.len() > self.max_chunk_len {
            return Err(entry_too_large(
                path,
                chunk_refs,
                entry_len,
                self.max_chunk_len,
            ));
        }
        if self.cutter.should_cut(path, entry_len, self.buf.len()) {
            self.close_chunk(repo, ws)?;
        }
        Ok(())
    }

    /// Store the last, partial tree chunk and return the listing.
    pub(crate) fn finish(mut self, repo: &Repo, ws: &mut WriteSession) -> Result<FinishedListing> {
        self.close_chunk(repo, ws)?;
        let index = std::mem::replace(&mut self.index, ListingIndexBuilder::new())
            .finish(self.item_ptrs.len());
        Ok(FinishedListing {
            item_ptrs: std::mem::take(&mut self.item_ptrs),
            format_version: crate::snapshot::CURRENT_FORMAT_VERSION,
            ext: Some(encode_ext(&index)?),
        })
    }

    fn close_chunk(&mut self, repo: &Repo, ws: &mut WriteSession) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::take(&mut self.buf);
        let stored = ws.store(
            repo,
            ChunkInput::Plain {
                data: &chunk,
                compression: self.compression,
            },
            PackType::Tree,
        )?;
        self.item_ptrs.push(stored.chunk_ref.id);
        Ok(())
    }
}

/// The error for an entry that does not fit in a readable tree chunk.
fn entry_too_large(
    path: &str,
    chunk_refs: Option<usize>,
    entry_len: usize,
    limit: usize,
) -> VykarError {
    let refs = chunk_refs.map_or(String::new(), |n| format!(" ({n} chunks)"));
    VykarError::Other(format!(
        "cannot back up '{path}'{refs}: its listing entry is {entry_len} bytes and its tree \
         chunk would exceed the {limit}-byte tree-chunk limit; a file this large needs \
         larger chunker sizes (chunker.min_size/avg_size/max_size, fixed when a repository \
         is initialized), so back it up to a repository created with larger chunker sizes, \
         or exclude it"
    ))
}
