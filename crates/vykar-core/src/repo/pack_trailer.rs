//! Pack trailers: the last framed blob of a pack, listing the pack's blobs.
//!
//! Layout (architecture.md, "Pack File Format"):
//!
//! ~~~text
//! pack         = [magic "VGERPACK"][ver=1] { [u32 LE len][blob] }* [u32 LE L][trailer blob]
//! trailer blob = object ++ footer                                    (L bytes in total)
//! object       = envelope(ObjectType::PackTrailer, context b"pack-trailer", tagged_body)
//! tagged_body  = [codec tag u8][body]   (written uncompressed)
//! body         = [version u8 = 1][pack_type u8][count u32 LE] then count x entry
//! entry        = [chunk_id 32][offset u32 LE][stored_size u32 LE][kind u8]
//! footer       = [L u32 LE][b"VYKTRLR1"]
//! ~~~
//!
//! The trailer is an ordinary length-framed blob, so every reader that scans
//! frames or reads indexed ranges ignores it; the pack ID covers it. Its
//! length is a function of the entry count ([`trailer_blob_len`]), so writers
//! can size it before building it.

use vykar_crypto::CryptoEngine;
use vykar_protocol::{
    BLOB_LEN_PREFIX_SIZE, FIRST_BLOB_OFFSET, PACK_HEADER_SIZE, validate_pack_header,
};
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};

use crate::compress::{self, Compression};
use crate::repo::format::{
    ObjectType, pack_object_with_context, unpack_object_expect_with_context,
};

/// Last 8 bytes of a pack that ends in a trailer.
pub const TRAILER_MAGIC: &[u8; 8] = b"VYKTRLR1";
/// `[L u32 LE][TRAILER_MAGIC]`.
pub(crate) const TRAILER_FOOTER_LEN: usize = 12;
/// AEAD object context of a trailer.
// Wire-format constant — DO NOT rename.
pub const TRAILER_CONTEXT: &[u8] = b"pack-trailer";
/// The body version this binary writes and reads.
pub const TRAILER_BODY_VERSION: u8 = 1;
/// Bytes per entry in the body.
pub(crate) const TRAILER_ENTRY_LEN: usize = 41;
/// `[version][pack_type][count u32]`.
const BODY_HEADER_LEN: usize = 6;
/// Reader bound: ~16 MiB of entries, the largest trailer a server repack
/// carries ([`vykar_protocol::MAX_REPACK_TRAILER_BYTES`]). Writers stay at
/// [`crate::repo::pack::MAX_BLOBS_PER_PACK`] per backup pack.
pub const MAX_TRAILER_ENTRIES: usize = 400_000;
/// One tail read finds the trailer of a pack with up to ~1 500 blobs.
pub(crate) const TRAILER_TAIL_READ: u64 = 64 * 1024;

/// Smallest `L` a footer may claim: the footer plus the object's tag.
const MIN_TRAILER_BLOB_LEN: u32 = 13;
/// AEAD overhead: 12-byte nonce + 16-byte tag.
const AEAD_OVERHEAD: usize = 28;
/// Envelope tag byte plus codec tag byte.
const TAG_BYTES: usize = 2;

/// What the trailer says the pack holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TrailerPackType {
    /// Backup data pack (file content).
    Data = 0,
    /// Backup tree pack (item-stream metadata).
    Tree = 1,
    /// Compact output; the source packs' types are not known.
    Repacked = 2,
}

impl TrailerPackType {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Data),
            1 => Ok(Self::Tree),
            2 => Ok(Self::Repacked),
            _ => Err(VykarError::InvalidFormat(format!(
                "pack trailer: unknown pack type {v}"
            ))),
        }
    }
}

/// What a listed blob is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TrailerBlobKind {
    /// An `ObjectType::ChunkData` blob.
    Chunk = 0,
}

impl TrailerBlobKind {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Chunk),
            _ => Err(VykarError::InvalidFormat(format!(
                "pack trailer: unknown blob kind {v}"
            ))),
        }
    }
}

/// One blob of the pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrailerEntry {
    pub chunk_id: ChunkId,
    /// Offset of the blob's first byte (after its length prefix).
    pub offset: u32,
    pub stored_size: u32,
    pub kind: TrailerBlobKind,
}

/// A decoded pack trailer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackTrailer {
    pub pack_type: TrailerPackType,
    pub entries: Vec<TrailerEntry>,
}

/// Offsets of blobs written in order after the pack header, each framed:
/// [`FIRST_BLOB_OFFSET`] for the first, then one length prefix plus `len`
/// further per blob. The layout `PackWriter::seal` and the server's repack both produce.
pub fn framed_offsets(lengths: impl IntoIterator<Item = u32>) -> impl Iterator<Item = u64> {
    let mut next = FIRST_BLOB_OFFSET;
    lengths.into_iter().map(move |len| {
        let offset = next;
        next = next
            .saturating_add(BLOB_LEN_PREFIX_SIZE)
            .saturating_add(u64::from(len));
        offset
    })
}

/// The layout rule a trailer and a pack map both hold their blobs to: in
/// pack order, each `(offset, stored_size)` starts at or after
/// [`FIRST_BLOB_OFFSET`] and at least one length prefix after the end of the
/// blob before it. Gaps and empty blobs are allowed; out-of-order blobs
/// overlap. Fed one blob at a time with [`Self::check_next`].
pub(crate) struct BlobLayout {
    /// Lowest offset the next blob may start at.
    min_offset: u64,
}

impl Default for BlobLayout {
    fn default() -> Self {
        Self {
            min_offset: FIRST_BLOB_OFFSET,
        }
    }
}

impl BlobLayout {
    /// Checks the next blob in pack order. Err names it when it breaks the
    /// rule; the state is then unspecified, so stop at the first Err.
    pub(crate) fn check_next(
        &mut self,
        offset: u32,
        stored_size: u32,
    ) -> std::result::Result<(), String> {
        if u64::from(offset) < self.min_offset {
            return Err(format!(
                "blob at offset {offset} overlaps the header or the previous blob"
            ));
        }
        self.min_offset = u64::from(offset) + u64::from(stored_size) + BLOB_LEN_PREFIX_SIZE;
        Ok(())
    }
}

/// [`BlobLayout`] over all of `blobs` in order. Err names the first blob
/// that breaks it, and `blobs` is not consumed past that blob.
pub(crate) fn check_blob_layout(
    blobs: impl IntoIterator<Item = (u32, u32)>,
) -> std::result::Result<(), String> {
    let mut layout = BlobLayout::default();
    for (offset, stored_size) in blobs {
        layout.check_next(offset, stored_size)?;
    }
    Ok(())
}

/// Exact length `L` of a sealed trailer blob with this many entries.
pub const fn trailer_blob_len(entries: usize) -> usize {
    TAG_BYTES + AEAD_OVERHEAD + BODY_HEADER_LEN + TRAILER_ENTRY_LEN * entries + TRAILER_FOOTER_LEN
}

/// Bytes of the trailer frame `PackWriter::seal` appends to a pack of
/// `blobs` blobs: the `trailer_len` an index records for the pack.
pub(crate) const fn trailer_frame_len(blobs: usize) -> u32 {
    (4 + trailer_blob_len(blobs)) as u32
}

/// `trailer_frame_len`, the frame `PackWriter::seal` appends for `entries`
/// blobs, as a heap size.
pub const fn trailer_frame_size(entries: usize) -> usize {
    4 + trailer_blob_len(entries)
}

fn invalid(msg: impl Into<String>) -> VykarError {
    VykarError::InvalidFormat(format!("pack trailer: {}", msg.into()))
}

fn u32_le(bytes: &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?))
}

impl PackTrailer {
    /// The trailer of a pack written as the header followed by the given
    /// blobs in order (offsets from [`framed_offsets`]). Err
    /// (`InvalidFormat`) when there are no blobs, more than
    /// [`MAX_TRAILER_ENTRIES`], or an offset does not fit u32.
    pub(crate) fn for_blobs(
        pack_type: TrailerPackType,
        blobs: impl IntoIterator<Item = (ChunkId, u32)>,
    ) -> Result<Self> {
        let mut entries = Vec::new();
        let mut next = FIRST_BLOB_OFFSET;
        for (chunk_id, stored_size) in blobs {
            let offset = u32::try_from(next)
                .map_err(|_| invalid(format!("blob offset {next} does not fit u32")))?;
            entries.push(TrailerEntry {
                chunk_id,
                offset,
                stored_size,
                kind: TrailerBlobKind::Chunk,
            });
            next = next
                .saturating_add(BLOB_LEN_PREFIX_SIZE)
                .saturating_add(u64::from(stored_size));
        }
        if entries.is_empty() {
            return Err(invalid("no blobs"));
        }
        if entries.len() > MAX_TRAILER_ENTRIES {
            return Err(invalid(format!(
                "{} blobs (max {MAX_TRAILER_ENTRIES})",
                entries.len()
            )));
        }
        Ok(Self { pack_type, entries })
    }

    /// Offsets of the entries, widened (what the index stores).
    pub fn offsets(&self) -> impl Iterator<Item = u64> + '_ {
        self.entries.iter().map(|e| u64::from(e.offset))
    }

    /// The body, uncompressed. Canonical: [`Self::decode_body`] accepts
    /// exactly one encoding of each trailer.
    pub fn encode_body(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(BODY_HEADER_LEN + TRAILER_ENTRY_LEN * self.entries.len());
        out.push(TRAILER_BODY_VERSION);
        out.push(self.pack_type as u8);
        // Entry counts come from `for_blobs` or `decode_body`, both bounded
        // by MAX_TRAILER_ENTRIES.
        let count = u32::try_from(self.entries.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&count.to_le_bytes());
        for e in &self.entries {
            out.extend_from_slice(e.chunk_id.as_bytes());
            out.extend_from_slice(&e.offset.to_le_bytes());
            out.extend_from_slice(&e.stored_size.to_le_bytes());
            out.push(e.kind as u8);
        }
        out
    }

    /// Strict decode. A body version other than [`TRAILER_BODY_VERSION`] is
    /// `UnsupportedVersion`; every other violation (unknown pack type or
    /// kind, a count of 0 or over [`MAX_TRAILER_ENTRIES`], a length that
    /// differs from the count, offsets that are not increasing, overlapping
    /// blobs, a blob inside the pack header) is `InvalidFormat`. For every
    /// accepted body `b`, `encode_body(decode_body(b)) == b`.
    pub fn decode_body(body: &[u8]) -> Result<Self> {
        let (&version, rest) = body.split_first().ok_or_else(|| invalid("empty body"))?;
        if version != TRAILER_BODY_VERSION {
            return Err(VykarError::UnsupportedVersion(u32::from(version)));
        }
        let (&pack_type, rest) = rest.split_first().ok_or_else(|| invalid("short body"))?;
        let pack_type = TrailerPackType::from_u8(pack_type)?;
        let (count, rest) = rest
            .split_at_checked(4)
            .ok_or_else(|| invalid("short body"))?;
        let count = u32_le(count).ok_or_else(|| invalid("short body"))? as usize;
        if count == 0 || count > MAX_TRAILER_ENTRIES {
            return Err(invalid(format!(
                "entry count {count} outside 1..={MAX_TRAILER_ENTRIES}"
            )));
        }
        if rest.len() != count * TRAILER_ENTRY_LEN {
            return Err(invalid(format!(
                "body of {} bytes for {count} entries",
                body.len()
            )));
        }
        let mut entries = Vec::with_capacity(count);
        // `rest` is exactly `count` entries long (checked above).
        let (raw_entries, _) = rest.as_chunks::<TRAILER_ENTRY_LEN>();
        // Each entry is parsed and then checked before the next, so a parse
        // error (an unknown kind) and a layout violation are reported in
        // entry order.
        let mut layout = BlobLayout::default();
        for raw in raw_entries {
            let e = Self::parse_entry(raw)?;
            layout
                .check_next(e.offset, e.stored_size)
                .map_err(invalid)?;
            entries.push(e);
        }
        Ok(Self { pack_type, entries })
    }

    /// One entry of [`Self::decode_body`].
    fn parse_entry(raw: &[u8; TRAILER_ENTRY_LEN]) -> Result<TrailerEntry> {
        let (id, raw) = raw
            .split_at_checked(32)
            .ok_or_else(|| invalid("short entry"))?;
        let (offset, raw) = raw
            .split_at_checked(4)
            .ok_or_else(|| invalid("short entry"))?;
        let (size, raw) = raw
            .split_at_checked(4)
            .ok_or_else(|| invalid("short entry"))?;
        let kind = raw.first().ok_or_else(|| invalid("short entry"))?;
        let chunk_id = ChunkId::from_bytes(id.try_into().map_err(|_| invalid("short entry"))?);
        let offset = u32_le(offset).ok_or_else(|| invalid("short entry"))?;
        let stored_size = u32_le(size).ok_or_else(|| invalid("short entry"))?;
        let kind = TrailerBlobKind::from_u8(*kind)?;
        Ok(TrailerEntry {
            chunk_id,
            offset,
            stored_size,
            kind,
        })
    }

    /// The trailer blob (object ++ footer): what follows the frame's u32.
    pub fn seal_blob(&self, crypto: &dyn CryptoEngine) -> Result<Vec<u8>> {
        let tagged = compress::compress(Compression::None, &self.encode_body())?;
        let mut blob =
            pack_object_with_context(ObjectType::PackTrailer, TRAILER_CONTEXT, &tagged, crypto)?;
        let len = u32::try_from(blob.len() + TRAILER_FOOTER_LEN)
            .map_err(|_| invalid("trailer does not fit u32"))?;
        blob.extend_from_slice(&len.to_le_bytes());
        blob.extend_from_slice(TRAILER_MAGIC);
        debug_assert_eq!(blob.len(), trailer_blob_len(self.entries.len()));
        Ok(blob)
    }

    /// Inverse of [`Self::seal_blob`]: footer check (magic, `L ==
    /// blob.len()`), decrypt under (tag 12, [`TRAILER_CONTEXT`]),
    /// decompress, [`Self::decode_body`]. Decryption errors pass through as
    /// the engine returns them.
    pub fn open_blob(blob: &[u8], crypto: &dyn CryptoEngine) -> Result<Self> {
        let split = blob
            .len()
            .checked_sub(TRAILER_FOOTER_LEN)
            .ok_or_else(|| invalid("shorter than its footer"))?;
        let (object, footer) = blob
            .split_at_checked(split)
            .ok_or_else(|| invalid("shorter than its footer"))?;
        let len = parse_footer(footer).ok_or_else(|| invalid("no footer"))?;
        if len as usize != blob.len() {
            return Err(invalid(format!(
                "footer says {len} bytes, blob has {}",
                blob.len()
            )));
        }
        let tagged = unpack_object_expect_with_context(
            object,
            ObjectType::PackTrailer,
            TRAILER_CONTEXT,
            crypto,
        )?;
        // Only a newer binary writes a codec this one does not know, so it is
        // refused like an unknown body version, not reported as damage.
        let body = compress::decompress(&tagged).map_err(|e| match e {
            VykarError::UnknownCompressionTag(tag) => {
                VykarError::UnsupportedVersion(u32::from(tag))
            }
            e => e,
        })?;
        Self::decode_body(&body)
    }

    /// Every entry lies between [`FIRST_BLOB_OFFSET`] (inclusive) and
    /// `frame_start` (exclusive).
    pub fn check_within(&self, frame_start: u64) -> Result<()> {
        for e in &self.entries {
            let end = u64::from(e.offset) + u64::from(e.stored_size);
            if u64::from(e.offset) < FIRST_BLOB_OFFSET || end > frame_start {
                return Err(invalid(format!(
                    "blob at offset {} ({} bytes) lies outside the pack's blobs (end {frame_start})",
                    e.offset, e.stored_size
                )));
            }
        }
        Ok(())
    }
}

/// `L` from the last 12 bytes of a pack, when they are a trailer footer.
/// `None` when `last.len() < 12` or the magic differs.
pub fn parse_footer(last: &[u8]) -> Option<u32> {
    let start = last.len().checked_sub(TRAILER_FOOTER_LEN)?;
    let footer = last.get(start..)?;
    let (len, magic) = footer.split_at_checked(4)?;
    if magic != TRAILER_MAGIC {
        return None;
    }
    u32_le(len)
}

/// Start of the trailer frame of a `pack_len`-byte pack whose footer says
/// `L`: `pack_len - 4 - L`. `None` unless `L >= 13` and the frame starts
/// at or after `PACK_HEADER_SIZE`.
pub(crate) fn trailer_frame_start(pack_len: u64, trailer_blob_len: u32) -> Option<u64> {
    if trailer_blob_len < MIN_TRAILER_BLOB_LEN {
        return None;
    }
    let start = pack_len
        .checked_sub(BLOB_LEN_PREFIX_SIZE)?
        .checked_sub(u64::from(trailer_blob_len))?;
    (start >= PACK_HEADER_SIZE as u64).then_some(start)
}

/// Open a whole frame (`[u32 LE L][trailer blob]`): the prefix must equal
/// `frame.len() - 4` and the footer's `L`; then [`PackTrailer::open_blob`].
pub fn open_trailer_frame(frame: &[u8], crypto: &dyn CryptoEngine) -> Result<PackTrailer> {
    let (prefix, blob) = frame
        .split_at_checked(4)
        .ok_or_else(|| invalid("frame shorter than its length prefix"))?;
    let prefix = u32_le(prefix).ok_or_else(|| invalid("frame shorter than its length prefix"))?;
    if prefix as usize != blob.len() {
        return Err(invalid(format!(
            "frame prefix says {prefix} bytes, frame holds {}",
            blob.len()
        )));
    }
    PackTrailer::open_blob(blob, crypto)
}

/// The trailer of a whole pack in memory. `Ok(None)` when the last 12 bytes
/// are not a footer (a pack from before this format); `Err` when the pack
/// header is invalid, or a footer is present but the frame, the AEAD, the
/// body or the layout ([`PackTrailer::check_within`]) is wrong.
pub fn read_trailer_from_pack_bytes(
    pack: &[u8],
    crypto: &dyn CryptoEngine,
) -> Result<Option<PackTrailer>> {
    validate_pack_header(pack).map_err(VykarError::InvalidFormat)?;
    let Some(len) = parse_footer(pack) else {
        return Ok(None);
    };
    let pack_len = pack.len() as u64;
    let start = trailer_frame_start(pack_len, len)
        .ok_or_else(|| invalid(format!("footer length {len} does not fit the pack")))?;
    let frame = usize::try_from(start)
        .ok()
        .and_then(|s| pack.get(s..))
        .ok_or_else(|| invalid("frame start outside the pack"))?;
    let trailer = open_trailer_frame(frame, crypto)?;
    trailer.check_within(start)?;
    Ok(Some(trailer))
}

/// Outcome of [`read_pack_trailer`]. Each case a caller must tell apart has
/// its own variant, so none depends on an error message.
#[derive(Debug)]
pub enum TrailerRead {
    /// The pack ends in a valid trailer.
    Found(PackTrailer),
    /// The pack exists but its last 12 bytes are not a trailer footer (a pack
    /// from before trailers).
    Absent,
    /// The storage has no object at the key.
    PackMissing,
    /// The trailer opens, but its body version or codec tag (the value held)
    /// is one this binary does not know: written by a newer binary, not
    /// broken. The AEAD authenticates the trailer, so damage never reads as
    /// this. Callers refuse the pack rather than repair it.
    Newer(u32),
    /// A footer is present, but the frame, the AEAD, the body or the layout
    /// is wrong. Never holds `VykarError::UnsupportedVersion` (that is
    /// `Newer`).
    ///
    /// Only the last 12 bytes decide between this and `Absent`.
    Damaged(VykarError),
}

impl TrailerRead {
    /// The outcome of opening a trailer frame that the footer announced.
    fn opened(opened: Result<PackTrailer>) -> Self {
        match opened {
            Ok(t) => Self::Found(t),
            Err(VykarError::UnsupportedVersion(v)) => Self::Newer(v),
            Err(e) => Self::Damaged(e),
        }
    }
}

/// The trailer of a pack in storage: one range read of the last
/// `min(TRAILER_TAIL_READ, pack_len)` bytes, and a second read of
/// `[frame_start, pack_len)` when the frame is longer. `pack_len` comes
/// from the caller's listing. The pack header is not read.
///
/// `Err` only for a failed request or a read shorter than asked (the pack
/// is not `pack_len` bytes long); every answer about the pack itself is a
/// [`TrailerRead`] variant.
pub fn read_pack_trailer(
    storage: &dyn StorageBackend,
    pack_key: &str,
    pack_len: u64,
    crypto: &dyn CryptoEngine,
) -> Result<TrailerRead> {
    // Too short for a footer: no request needed. The caller has the length
    // from a listing, so the pack exists.
    if pack_len < TRAILER_FOOTER_LEN as u64 {
        return Ok(TrailerRead::Absent);
    }
    let tail_len = TRAILER_TAIL_READ.min(pack_len);
    let tail_start = pack_len - tail_len;
    let Some(tail) = read_exact(storage, pack_key, tail_start, tail_len)? else {
        return Ok(TrailerRead::PackMissing);
    };
    let Some(len) = parse_footer(&tail) else {
        return Ok(TrailerRead::Absent);
    };
    let Some(start) = trailer_frame_start(pack_len, len) else {
        return Ok(TrailerRead::Damaged(invalid(format!(
            "footer length {len} does not fit a pack of {pack_len} bytes"
        ))));
    };
    let opened = if start >= tail_start {
        let skip = usize::try_from(start - tail_start).unwrap_or(usize::MAX);
        let frame = tail.get(skip..).unwrap_or_default();
        open_trailer_frame(frame, crypto)
    } else {
        let Some(frame) = read_exact(storage, pack_key, start, pack_len - start)? else {
            return Ok(TrailerRead::PackMissing);
        };
        open_trailer_frame(&frame, crypto)
    };
    Ok(TrailerRead::opened(
        opened.and_then(|t| t.check_within(start).map(|()| t)),
    ))
}

/// The trailer of a `pack_len`-byte pack that ends in the trailer frame for
/// `blobs` blobs (a journal names both): one range read of exactly that
/// frame. The variants mean what they mean for [`read_pack_trailer`]. A
/// frame that does not fit (`blobs` outside `1..=MAX_TRAILER_ENTRIES`, or a
/// pack too short for its header, one blob prefix and the frame) is
/// `Damaged` without a request, and so is a trailer that lists another
/// number of blobs.
///
/// `Err` only for a failed request or a short read.
pub(crate) fn read_pack_trailer_frame(
    storage: &dyn StorageBackend,
    pack_key: &str,
    pack_len: u64,
    blobs: usize,
    crypto: &dyn CryptoEngine,
) -> Result<TrailerRead> {
    if blobs == 0 || blobs > MAX_TRAILER_ENTRIES {
        return Ok(TrailerRead::Damaged(invalid(format!(
            "{blobs} blobs outside 1..={MAX_TRAILER_ENTRIES}"
        ))));
    }
    let frame_len = trailer_frame_size(blobs) as u64;
    let Some(start) = pack_len
        .checked_sub(frame_len)
        .filter(|&s| s >= FIRST_BLOB_OFFSET)
    else {
        return Ok(TrailerRead::Damaged(invalid(format!(
            "a frame for {blobs} blobs does not fit a pack of {pack_len} bytes"
        ))));
    };
    let Some(frame) = read_exact(storage, pack_key, start, frame_len)? else {
        return Ok(TrailerRead::PackMissing);
    };
    if parse_footer(&frame).is_none() {
        return Ok(TrailerRead::Absent);
    }
    let opened = open_trailer_frame(&frame, crypto)
        .and_then(|t| t.check_within(start).map(|()| t))
        .and_then(|t| {
            if t.entries.len() == blobs {
                Ok(t)
            } else {
                Err(invalid(format!(
                    "trailer lists {} blobs, expected {blobs}",
                    t.entries.len()
                )))
            }
        });
    Ok(TrailerRead::opened(opened))
}

/// A range read that must return exactly `len` bytes; `None` when the key
/// does not exist.
fn read_exact(
    storage: &dyn StorageBackend,
    key: &str,
    offset: u64,
    len: u64,
) -> Result<Option<Vec<u8>>> {
    let Some(data) = storage.get_range(key, offset, len)? else {
        return Ok(None);
    };
    if data.len() as u64 != len {
        return Err(VykarError::Other(format!(
            "short read from {key} at offset {offset}: expected {len} bytes, got {}",
            data.len()
        )));
    }
    Ok(Some(data))
}

/// Test support: seal the trailer of the pack `pack` again with its body
/// changed by `edit`, as a newer or a broken writer would have sealed it,
/// so an AEAD engine still authenticates it. The frame keeps its length.
#[cfg(test)]
pub(crate) fn reseal_trailer_body(
    pack: &mut Vec<u8>,
    crypto: &dyn CryptoEngine,
    edit: impl FnOnce(&mut Vec<u8>),
) {
    let trailer = read_trailer_from_pack_bytes(pack, crypto).unwrap().unwrap();
    let mut body = trailer.encode_body();
    edit(&mut body);
    let tagged = compress::compress(Compression::None, &body).unwrap();
    let object =
        pack_object_with_context(ObjectType::PackTrailer, TRAILER_CONTEXT, &tagged, crypto)
            .unwrap();
    let len = parse_footer(pack).unwrap();
    let start = trailer_frame_start(pack.len() as u64, len).unwrap() as usize;
    let n = pack.len();
    pack.truncate(start + 4);
    pack.extend_from_slice(&object);
    pack.extend_from_slice(&len.to_le_bytes());
    pack.extend_from_slice(TRAILER_MAGIC);
    assert_eq!(pack.len(), n, "the resealed frame keeps its length");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::pack::{PackType, PackWriter};
    use crate::testutil::{RecordingBackend, chunk_hasher_for};
    use vykar_crypto::aes_gcm::Aes256GcmEngine;
    use vykar_crypto::chacha20_poly1305::ChaCha20Poly1305Engine;
    use vykar_crypto::testing::DeterministicEngine;
    use vykar_types::hash::HashAlgorithm;

    fn det() -> DeterministicEngine {
        DeterministicEngine::new(chunk_hasher_for([0xAA; 32]))
    }

    fn aes() -> Aes256GcmEngine {
        Aes256GcmEngine::new(&[0x11; 32], chunk_hasher_for([0x22; 32]))
    }

    fn id(i: usize) -> ChunkId {
        let mut b = [0u8; 32];
        b[..8].copy_from_slice(&(i as u64).to_le_bytes());
        ChunkId::from_bytes(b)
    }

    fn trailer(n: usize, pack_type: TrailerPackType) -> PackTrailer {
        PackTrailer::for_blobs(pack_type, (0..n).map(|i| (id(i), (i % 300) as u32 + 1))).unwrap()
    }

    /// A pack sealed by `PackWriter` with `n` blobs, and its entries.
    fn sealed_pack(n: usize, crypto: &dyn CryptoEngine) -> (Vec<u8>, Vec<(ChunkId, u32, u64)>) {
        let mut w = PackWriter::new(PackType::Data, usize::MAX, HashAlgorithm::Blake2b);
        for i in 0..n {
            w.add_blob(id(i), vec![i as u8; 10 + i % 5]).unwrap();
        }
        let sealed = w.seal(crypto).unwrap();
        let entries = sealed
            .entries
            .iter()
            .map(|e| (e.chunk_id, e.stored_size, e.pack_offset))
            .collect();
        (sealed.data.as_bytes().unwrap().to_vec(), entries)
    }

    fn entries_of(t: &PackTrailer) -> Vec<(ChunkId, u32, u64)> {
        t.entries
            .iter()
            .map(|e| (e.chunk_id, e.stored_size, u64::from(e.offset)))
            .collect()
    }

    #[test]
    fn roundtrip_all_engines() {
        let chacha = ChaCha20Poly1305Engine::new(&[0x33; 32], chunk_hasher_for([0x44; 32]));
        let (det, aes) = (det(), aes());
        let engines: [&dyn CryptoEngine; 3] = [&det, &aes, &chacha];
        for engine in engines {
            for n in [1, 2, 10_000] {
                let t = trailer(n, TrailerPackType::Tree);
                let blob = t.seal_blob(engine).unwrap();
                assert_eq!(blob.len(), trailer_blob_len(n));
                assert_eq!(PackTrailer::open_blob(&blob, engine).unwrap(), t);
            }
        }
        // The fixed overhead per pack: 52 bytes.
        assert_eq!(4 + trailer_blob_len(0), 52);
        assert_eq!(trailer_frame_size(3), 52 + 3 * 41);
    }

    #[test]
    fn body_is_canonical() {
        for n in [1, 7, 500] {
            for pack_type in [
                TrailerPackType::Data,
                TrailerPackType::Tree,
                TrailerPackType::Repacked,
            ] {
                let body = trailer(n, pack_type).encode_body();
                assert_eq!(body.len(), BODY_HEADER_LEN + TRAILER_ENTRY_LEN * n);
                assert_eq!(PackTrailer::decode_body(&body).unwrap().encode_body(), body);
            }
        }
    }

    #[test]
    fn framed_offsets_match_the_pack_layout() {
        let offsets: Vec<u64> = framed_offsets([2, 3, 0]).collect();
        assert_eq!(offsets, vec![13, 19, 26]);
        let t = PackTrailer::for_blobs(TrailerPackType::Data, [(id(0), 2), (id(1), 3), (id(2), 0)])
            .unwrap();
        assert!(t.offsets().eq(offsets));
        assert!(PackTrailer::for_blobs(TrailerPackType::Data, []).is_err());
        // The fourth blob would start past u32.
        let huge = [(id(0), u32::MAX), (id(1), u32::MAX)];
        assert!(PackTrailer::for_blobs(TrailerPackType::Data, huge).is_err());
    }

    fn assert_invalid(body: &[u8], what: &str) {
        match PackTrailer::decode_body(body) {
            Err(VykarError::InvalidFormat(_)) => {}
            other => panic!("{what}: expected InvalidFormat, got {other:?}"),
        }
    }

    #[test]
    fn decode_rejects() {
        let good = trailer(3, TrailerPackType::Data).encode_body();
        let with = |i: usize, v: u8| {
            let mut b = good.clone();
            b[i] = v;
            b
        };
        let entry = |k: usize| BODY_HEADER_LEN + k * TRAILER_ENTRY_LEN;
        let with_u32 = |at: usize, v: u32| {
            let mut b = good.clone();
            b[at..at + 4].copy_from_slice(&v.to_le_bytes());
            b
        };

        // A newer body is refused by version, not as damage.
        assert!(matches!(
            PackTrailer::decode_body(&with(0, 2)),
            Err(VykarError::UnsupportedVersion(2))
        ));
        assert_invalid(&[], "empty");
        assert_invalid(&with(1, 3), "pack type");
        assert_invalid(&with(entry(1) + 40, 1), "kind");
        assert_invalid(&with_u32(2, 0), "count 0");
        let mut zero = good[..BODY_HEADER_LEN].to_vec();
        zero[2..6].copy_from_slice(&0u32.to_le_bytes());
        assert_invalid(&zero, "count 0, no entries");
        assert_invalid(
            &with_u32(2, MAX_TRAILER_ENTRIES as u32 + 1),
            "count over the bound",
        );
        assert_invalid(&good[..good.len() - 1], "one byte short");
        assert_invalid(&[good.clone(), vec![0]].concat(), "one byte long");
        assert_invalid(&with_u32(2, 4), "count above the entries");
        // Offsets: 13, 18, 24 for sizes 1, 2, 3.
        assert_invalid(&with_u32(entry(1) + 32, 13), "not increasing");
        assert_invalid(&with_u32(entry(1) + 32, 17), "overlaps the previous blob");
        assert_invalid(&with_u32(entry(0) + 32, 12), "inside the header");
        // The boundary itself is fine.
        assert!(PackTrailer::decode_body(&with_u32(entry(1) + 32, 18)).is_ok());
    }

    /// Both decoders accept and refuse the same blob layouts, with the same
    /// error text after their own prefix.
    #[test]
    fn blob_layout_table_for_both_decoders() {
        use crate::repo::pack_map::PackMap;
        let overlap = |o: u32| {
            Some(format!(
                "blob at offset {o} overlaps the header or the previous blob"
            ))
        };
        const MAX: u32 = u32::MAX;
        // (what, [(offset, stored_size)], violation)
        type Case = (&'static str, &'static [(u32, u32)], Option<String>);
        let cases: [Case; 14] = [
            ("first blob", &[(13, 10)], None),
            ("offset inside the header", &[(12, 10)], overlap(12)),
            ("offset 0", &[(0, 1)], overlap(0)),
            ("adjacent", &[(13, 10), (27, 1)], None),
            ("overlap by one", &[(13, 10), (26, 1)], overlap(26)),
            ("gap", &[(13, 10), (40, 1)], None),
            ("zero lengths", &[(13, 0), (17, 0)], None),
            (
                "zero length, no room for the prefix",
                &[(13, 0), (16, 0)],
                overlap(16),
            ),
            ("out of order", &[(30, 1), (13, 1)], overlap(13)),
            ("same offset twice", &[(30, 1), (30, 1)], overlap(30)),
            ("end past u32", &[(13, MAX)], None),
            ("offset and size at u32::MAX", &[(MAX, MAX)], None),
            (
                "second blob inside a huge first",
                &[(13, MAX), (MAX, 0)],
                overlap(MAX),
            ),
            (
                "reject stops at the first violation",
                &[(13, 1), (13, 1), (12, 1)],
                overlap(13),
            ),
        ];
        for (what, blobs, want) in cases {
            let mut trailer = vec![TRAILER_BODY_VERSION, TrailerPackType::Data as u8];
            trailer.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
            let mut map = vec![1u8];
            map.extend_from_slice(&1u32.to_le_bytes());
            map.extend_from_slice(&[7; 32]);
            map.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
            for (i, &(offset, size)) in blobs.iter().enumerate() {
                for body in [&mut trailer, &mut map] {
                    body.extend_from_slice(id(i).as_bytes());
                    body.extend_from_slice(&offset.to_le_bytes());
                    body.extend_from_slice(&size.to_le_bytes());
                }
                trailer.push(TrailerBlobKind::Chunk as u8);
            }
            let got_trailer = PackTrailer::decode_body(&trailer)
                .map(|_| ())
                .map_err(|e| e.to_string());
            let got_map = PackMap::decode_body(&map)
                .map(|_| ())
                .map_err(|e| e.to_string());
            let expect = |prefix: &str| match &want {
                None => Ok(()),
                Some(why) => Err(VykarError::InvalidFormat(format!("{prefix}: {why}")).to_string()),
            };
            assert_eq!(got_trailer, expect("pack trailer"), "trailer, {what}");
            assert_eq!(got_map, expect("pack map"), "map, {what}");
        }

        // The trailer checks each entry's kind before its layout and its
        // layout before the next entry's kind.
        let body = |entries: &[(u32, u32, u8)]| {
            let mut b = vec![TRAILER_BODY_VERSION, TrailerPackType::Data as u8];
            b.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for (i, &(offset, size, kind)) in entries.iter().enumerate() {
                b.extend_from_slice(id(i).as_bytes());
                b.extend_from_slice(&offset.to_le_bytes());
                b.extend_from_slice(&size.to_le_bytes());
                b.push(kind);
            }
            b
        };
        let err = |b: Vec<u8>| PackTrailer::decode_body(&b).unwrap_err().to_string();
        let kind =
            VykarError::InvalidFormat("pack trailer: unknown blob kind 9".into()).to_string();
        let layout = |o: u32| {
            VykarError::InvalidFormat(format!(
                "pack trailer: blob at offset {o} overlaps the header or the previous blob"
            ))
            .to_string()
        };
        assert_eq!(err(body(&[(12, 1, 0), (20, 1, 9)])), layout(12));
        assert_eq!(err(body(&[(12, 1, 9), (20, 1, 0)])), kind);
        assert_eq!(err(body(&[(13, 1, 0), (13, 1, 9)])), kind);
        assert_eq!(err(body(&[(13, 1, 9), (13, 1, 0)])), kind);
        assert_eq!(err(body(&[(13, 1, 0), (13, 1, 0), (30, 1, 9)])), layout(13));
    }

    #[test]
    fn open_blob_rejects() {
        let t = trailer(2, TrailerPackType::Data);
        let aes = aes();
        let blob = t.seal_blob(&aes).unwrap();

        let mut flipped = blob.clone();
        flipped[20] ^= 1;
        assert!(
            PackTrailer::open_blob(&flipped, &aes).is_err(),
            "flipped ciphertext"
        );

        let tagged = compress::compress(Compression::None, &t.encode_body()).unwrap();
        let reseal = |obj: Vec<u8>| {
            let mut b = obj;
            let len = (b.len() + TRAILER_FOOTER_LEN) as u32;
            b.extend_from_slice(&len.to_le_bytes());
            b.extend_from_slice(TRAILER_MAGIC);
            b
        };
        let wrong_context = reseal(
            pack_object_with_context(ObjectType::PackTrailer, b"pack-trailes", &tagged, &aes)
                .unwrap(),
        );
        assert!(
            PackTrailer::open_blob(&wrong_context, &aes).is_err(),
            "context"
        );
        let wrong_tag = reseal(
            pack_object_with_context(ObjectType::ChunkData, TRAILER_CONTEXT, &tagged, &aes)
                .unwrap(),
        );
        assert!(PackTrailer::open_blob(&wrong_tag, &aes).is_err(), "tag");
        assert!(
            PackTrailer::open_blob(&blob, &det()).is_err(),
            "other engine"
        );

        let n = blob.len();
        let mut wrong_len = blob.clone();
        wrong_len[n - 12..n - 8].copy_from_slice(&((n - 1) as u32).to_le_bytes());
        assert!(
            PackTrailer::open_blob(&wrong_len, &aes).is_err(),
            "footer length"
        );
        let mut wrong_magic = blob.clone();
        wrong_magic[n - 1] ^= 1;
        assert!(PackTrailer::open_blob(&wrong_magic, &aes).is_err(), "magic");
        assert!(PackTrailer::open_blob(&blob[..5], &aes).is_err(), "short");
    }

    #[test]
    fn footer_and_frame() {
        assert_eq!(parse_footer(b"VYKTRLR1"), None);
        let mut footer = 77u32.to_le_bytes().to_vec();
        footer.extend_from_slice(TRAILER_MAGIC);
        assert_eq!(parse_footer(&footer), Some(77));
        assert_eq!(parse_footer(&[&[0u8; 5][..], &footer].concat()), Some(77));
        footer[11] ^= 1;
        assert_eq!(parse_footer(&footer), None);

        assert_eq!(trailer_frame_start(100, 12), None, "L below 13");
        assert_eq!(trailer_frame_start(100, 13), Some(83));
        assert_eq!(trailer_frame_start(100, 87), Some(9));
        assert_eq!(
            trailer_frame_start(100, 88),
            None,
            "reaches into the header"
        );
        assert_eq!(trailer_frame_start(10, 200), None);

        let blob = trailer(1, TrailerPackType::Data).seal_blob(&det()).unwrap();
        let mut frame = (blob.len() as u32).to_le_bytes().to_vec();
        frame.extend_from_slice(&blob);
        assert!(open_trailer_frame(&frame, &det()).is_ok());
        frame[0] ^= 1;
        assert!(open_trailer_frame(&frame, &det()).is_err(), "prefix != L");
        assert!(open_trailer_frame(&frame[..3], &det()).is_err());
    }

    #[test]
    fn read_from_pack_bytes() {
        for crypto in [&det() as &dyn CryptoEngine, &aes()] {
            let (pack, entries) = sealed_pack(5, crypto);
            let t = read_trailer_from_pack_bytes(&pack, crypto)
                .unwrap()
                .unwrap();
            assert_eq!(entries_of(&t), entries);
            assert_eq!(t.pack_type, TrailerPackType::Data);
        }

        // A pack from before trailers.
        let mut old = vykar_protocol::PACK_MAGIC.to_vec();
        old.push(1);
        old.extend_from_slice(&[2, 0, 0, 0, 0xde, 0xad, 3, 0, 0, 0, 0xbe, 0xef, 0x42]);
        assert_eq!(read_trailer_from_pack_bytes(&old, &det()).unwrap(), None);
        assert!(read_trailer_from_pack_bytes(b"garbage", &det()).is_err());

        // A trailer whose last blob ends past the frame start.
        let t = PackTrailer::for_blobs(TrailerPackType::Data, [(id(0), 2), (id(1), 4)]).unwrap();
        let blob = t.seal_blob(&det()).unwrap();
        let mut bad = old.clone();
        bad.extend_from_slice(&(blob.len() as u32).to_le_bytes());
        bad.extend_from_slice(&blob);
        assert!(read_trailer_from_pack_bytes(&bad, &det()).is_err());
    }

    #[test]
    fn read_pack_trailer_tail_and_second_read() {
        let crypto = det();
        let (backend, log) = RecordingBackend::new();
        // Small: one tail read. 2 000 blobs: the trailer (~82 KB) is longer
        // than the tail read, so a second read fetches the frame.
        for (n, reads) in [(3, 1), (2_000, 2)] {
            let (pack, entries) = sealed_pack(n, &crypto);
            let key = format!("packs/00/{n}");
            backend.put(&key, &pack).unwrap();
            log.reset_get_range_count();
            match read_pack_trailer(&backend, &key, pack.len() as u64, &crypto).unwrap() {
                TrailerRead::Found(t) => assert_eq!(entries_of(&t), entries),
                other => panic!("{n}: {other:?}"),
            }
            assert_eq!(log.get_range_count(), reads, "{n}");
        }

        let mut old = vykar_protocol::PACK_MAGIC.to_vec();
        old.push(1);
        old.extend_from_slice(&[2, 0, 0, 0, 0xde, 0xad]);
        backend.put("packs/00/old", &old).unwrap();
        assert!(matches!(
            read_pack_trailer(&backend, "packs/00/old", old.len() as u64, &crypto).unwrap(),
            TrailerRead::Absent
        ));

        assert!(matches!(
            read_pack_trailer(&backend, "packs/00/gone", 100, &crypto).unwrap(),
            TrailerRead::PackMissing
        ));

        let (pack, _) = sealed_pack(3, &crypto);
        let n = pack.len();
        // The body: [version][pack type]...
        let mut newer = pack.clone();
        reseal_trailer_body(&mut newer, &crypto, |b| b[0] = 9);
        backend.put("packs/00/newer", &newer).unwrap();
        assert!(matches!(
            read_pack_trailer(&backend, "packs/00/newer", n as u64, &crypto).unwrap(),
            TrailerRead::Newer(9)
        ));
        let mut bad = pack;
        reseal_trailer_body(&mut bad, &crypto, |b| b[1] = 7);
        backend.put("packs/00/bad", &bad).unwrap();
        assert!(matches!(
            read_pack_trailer(&backend, "packs/00/bad", n as u64, &crypto).unwrap(),
            TrailerRead::Damaged(VykarError::InvalidFormat(_))
        ));
    }

    #[test]
    fn read_pack_trailer_frame_reads_once() {
        let crypto = det();
        let (backend, log) = RecordingBackend::new();
        // 1 500 and 3 000 blobs: frames longer than one tail read, which
        // `read_pack_trailer` would fetch with a second request.
        for n in [1, 1_500, 3_000] {
            let (pack, entries) = sealed_pack(n, &crypto);
            let key = format!("packs/00/{n}");
            backend.put(&key, &pack).unwrap();
            log.reset_get_range_count();
            match read_pack_trailer_frame(&backend, &key, pack.len() as u64, n, &crypto).unwrap() {
                TrailerRead::Found(t) => assert_eq!(entries_of(&t), entries, "{n}"),
                other => panic!("{n}: {other:?}"),
            }
            assert_eq!(log.get_range_count(), 1, "{n}");
        }
    }

    #[test]
    fn read_pack_trailer_frame_rejects() {
        let crypto = det();
        let (backend, log) = RecordingBackend::new();
        let (pack, entries) = sealed_pack(3, &crypto);
        let n = pack.len() as u64;
        backend.put("packs/00/p", &pack).unwrap();
        let read = |key: &str, len: u64, blobs: usize| {
            read_pack_trailer_frame(&backend, key, len, blobs, &crypto)
        };

        // Another blob count: the frame read is not the trailer's frame.
        for blobs in [2, 4] {
            assert!(
                !matches!(read("packs/00/p", n, blobs), Ok(TrailerRead::Found(_))),
                "{blobs}"
            );
        }
        // One byte short: the frame read starts one byte early.
        assert!(!matches!(
            read("packs/00/p", n - 1, 3),
            Ok(TrailerRead::Found(_))
        ));
        // One byte long: the read runs past the end.
        assert!(read("packs/00/p", n + 1, 3).is_err());

        // The same pack without its trailer, journaled at its real length
        // with a count whose frame fits.
        let end = entries.iter().map(|e| e.2 + u64::from(e.1)).max().unwrap() as usize;
        let mut old = pack[..end].to_vec();
        old.extend_from_slice(&[0u8; 300]);
        backend.put("packs/00/old", &old).unwrap();
        assert!(matches!(
            read("packs/00/old", old.len() as u64, 3).unwrap(),
            TrailerRead::Absent
        ));

        assert!(matches!(
            read("packs/00/gone", n, 3).unwrap(),
            TrailerRead::PackMissing
        ));

        let mut newer = pack.clone();
        reseal_trailer_body(&mut newer, &crypto, |b| b[0] = 9);
        backend.put("packs/00/newer", &newer).unwrap();
        assert!(matches!(
            read("packs/00/newer", n, 3).unwrap(),
            TrailerRead::Newer(9)
        ));

        // A flipped byte inside the sealed object fails the AEAD.
        let mut flipped = pack.clone();
        let at = flipped.len() - 30;
        flipped[at] ^= 1;
        backend.put("packs/00/flipped", &flipped).unwrap();
        assert!(matches!(
            read("packs/00/flipped", n, 3).unwrap(),
            TrailerRead::Damaged(_)
        ));
        // So does a byte in the footer's length.
        let mut footer = pack.clone();
        footer[pack.len() - 12] ^= 1;
        backend.put("packs/00/footer", &footer).unwrap();
        assert!(matches!(
            read("packs/00/footer", n, 3).unwrap(),
            TrailerRead::Damaged(_)
        ));

        // Shapes that cannot fit are refused without a request.
        log.reset_get_range_count();
        for (len, blobs) in [
            (n, 0),
            (u64::MAX, MAX_TRAILER_ENTRIES + 1),
            (trailer_frame_size(3) as u64, 3),
            (10, 3),
        ] {
            assert!(
                matches!(
                    read("packs/00/p", len, blobs).unwrap(),
                    TrailerRead::Damaged(_)
                ),
                "{len}/{blobs}"
            );
        }
        assert_eq!(log.get_range_count(), 0);
    }
}
