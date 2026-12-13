// LZ4 in-place compression uses raw pointer writes; SAFETY documented per block.
#![allow(unsafe_code)]
// Wire-format reads after explicit length checks (`data.is_empty()`,
// `payload.len() < 4`); the indexing and slicing into `data`/`payload` is
// unreachable for inputs that pass those guards.
#![allow(clippy::indexing_slicing)]

pub(crate) mod presize;

use std::io::Read;

use serde::{Deserialize, Serialize};

use vykar_types::error::{Result, VykarError};

fn read_u32_le(bytes: [u8; 4]) -> u32 {
    u32::from_le_bytes(bytes)
}

const TAG_NONE: u8 = 0x00;
const TAG_LZ4: u8 = 0x01;
pub(crate) const TAG_ZSTD: u8 = 0x02;

/// Maximum decompressed output size of a file-data chunk (32 MiB = 2× the
/// chunker's hard cap). Prevents decompression bombs from consuming
/// unbounded memory.
const MAX_DECOMPRESS_SIZE: u64 = 32 * 1024 * 1024;

/// Maximum decompressed size of a tree (item-stream) chunk: 1 GiB. One
/// file's chunk-reference list is one listing entry and is never split, so
/// a tree chunk grows with the largest file (about 45 bytes per chunk
/// reference: about 23.8M references, a file of about 46 TiB at the default
/// chunker). `ListingWriter` refuses to store a larger tree chunk. Stays
/// below the pack format's u32 blob length.
pub(crate) const MAX_TREE_DECOMPRESS_SIZE: u64 = 1024 * 1024 * 1024;
const _: () = assert!(MAX_TREE_DECOMPRESS_SIZE < (1u64 << 32));
const _: () = assert!(MAX_TREE_DECOMPRESS_SIZE >= MAX_DECOMPRESS_SIZE);

/// What a stored chunk holds, which decides its decompressed size limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkKind {
    /// File data: at most `CHUNK_MAX_SIZE_HARD_CAP` (16 MiB) from the
    /// chunker; decoded with the 32 MiB limit.
    Data,
    /// An item-stream chunk; decoded with `MAX_TREE_DECOMPRESS_SIZE`.
    Tree,
}

impl ChunkKind {
    /// Largest decompressed output a chunk of this kind may have.
    pub const fn max_decompressed_size(self) -> u64 {
        match self {
            ChunkKind::Data => MAX_DECOMPRESS_SIZE,
            ChunkKind::Tree => MAX_TREE_DECOMPRESS_SIZE,
        }
    }
}

/// Maximum decompressed output size for metadata objects (4 GiB).
/// The chunk index scales ~80 bytes/chunk, so 10M chunks ≈ 800 MB.
/// This limit accommodates very large repos while still bounding memory.
const MAX_METADATA_DECOMPRESS_SIZE: u64 = 4 * 1024 * 1024 * 1024;

/// zstd level used when none is configured; also `auto`'s default.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// zstd level of the metadata objects vykar compresses itself, whatever the
/// configured chunk compression: index bases, segments and sweep records,
/// pack maps and the pending-index journal (the local file cache uses its
/// own level). Readers do not depend on it; changing it changes the bytes
/// written, not their format.
pub(crate) const METADATA_ZSTD_LEVEL: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Compression {
    None,
    Lz4,
    Zstd {
        level: i32,
    },
    /// Per chunk: stored raw (tag none) when an entropy probe on a sample
    /// says the data is incompressible, else zstd at `level`; writes only
    /// the none and zstd tags. Readers need nothing new.
    Auto {
        level: i32,
    },
}

impl Default for Compression {
    /// The codec of a config without `compression.algorithm`.
    fn default() -> Self {
        Compression::Auto {
            level: DEFAULT_ZSTD_LEVEL,
        }
    }
}

impl Compression {
    /// Parse from config string like "auto", "lz4", "zstd", "none".
    pub fn from_config(algorithm: &str, zstd_level: i32) -> Result<Self> {
        let checked_level = || match zstd_level_error(zstd_level) {
            Some(reason) => Err(VykarError::Config(format!("zstd_level: {reason}"))),
            None => Ok(zstd_level),
        };
        match algorithm {
            "none" => Ok(Compression::None),
            "lz4" => Ok(Compression::Lz4),
            "zstd" => Ok(Compression::Zstd {
                level: checked_level()?,
            }),
            "auto" => Ok(Compression::Auto {
                level: checked_level()?,
            }),
            other => Err(VykarError::Config(format!(
                "unknown compression algorithm: {other}"
            ))),
        }
    }
}

/// The zstd levels libzstd uses as given: `ZSTD_minCLevel()` (-131072 in
/// libzstd 1.5.7) to `ZSTD_maxCLevel()` (22). libzstd clamps anything
/// outside; 0 selects its default level (3). Negative levels trade ratio for
/// speed.
pub fn zstd_level_range() -> std::ops::RangeInclusive<i32> {
    zstd::compression_level_range()
}

/// The reason `level` is refused (out of [`zstd_level_range`]), or `None`.
pub(crate) fn zstd_level_error(level: i32) -> Option<String> {
    let range = zstd_level_range();
    (!range.contains(&level)).then(|| {
        format!(
            "{level} is out of range (zstd accepts {} to {}; negative levels are \
             faster with a lower ratio, 0 means the default level 3)",
            range.start(),
            range.end()
        )
    })
}

/// Returns the worst-case output size of `compress_append` (including the
/// 1-byte codec tag). Useful for pre-allocating a buffer that will never
/// need to grow.
pub fn compressed_size_bound(compression: Compression, data_len: usize) -> usize {
    match compression {
        Compression::None => 1 + data_len,
        // TAG + 4-byte LE uncompressed-size + worst-case LZ4 output
        Compression::Lz4 => 1 + 4 + lz4_flex::block::get_maximum_output_size(data_len),
        Compression::Zstd { .. } | Compression::Auto { .. } => {
            1 + zstd::zstd_safe::compress_bound(data_len)
        }
    }
}

/// Append compressed data (including the 1-byte codec tag) directly into
/// `buf`. The caller should ensure `buf` has enough spare capacity (via
/// `compressed_size_bound`) to avoid reallocation. `Auto` writes the none
/// or zstd tag as its entropy probe decides, without the raw fallback of
/// [`compress_chunk_append`].
pub(crate) fn compress_append(
    compression: Compression,
    data: &[u8],
    buf: &mut Vec<u8>,
) -> Result<()> {
    match compression {
        Compression::Auto { level } => compress_append(auto_codec(level, data), data, buf),
        Compression::None => {
            buf.push(TAG_NONE);
            buf.extend_from_slice(data);
            Ok(())
        }
        Compression::Lz4 => {
            buf.push(TAG_LZ4);
            buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
            let start = buf.len();
            let max_out = lz4_flex::block::get_maximum_output_size(data.len());
            buf.reserve(max_out);
            // SAFETY: `reserve` guarantees `buf.capacity() >= start + max_out`.
            // `compress_into` writes exactly `actual` bytes to the output slice
            // and never reads from uninitialized memory. `actual <= max_out` is
            // guaranteed by the LZ4 specification.
            let actual = unsafe {
                let dst = std::slice::from_raw_parts_mut(buf.as_mut_ptr().add(start), max_out);
                lz4_flex::block::compress_into(data, dst)
                    .map_err(|e| VykarError::Other(format!("lz4: {e}")))?
            };
            // SAFETY: `compress_into` initialized exactly `actual` bytes at
            // `start`, all prior bytes were already initialized.
            unsafe { buf.set_len(start + actual) };
            Ok(())
        }
        Compression::Zstd { level } => {
            use std::cell::RefCell;
            thread_local! {
                static ZSTD_CX: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> =
                    const { RefCell::new(None) };
            }

            ZSTD_CX.with(|cell| {
                let mut slot = cell.borrow_mut();

                // Lazily init or reinit if the compression level changed.
                if !matches!(slot.as_ref(), Some((l, _)) if *l == level) {
                    let cx = zstd::bulk::Compressor::new(level)
                        .map_err(|e| VykarError::Other(format!("zstd init: {e}")))?;
                    *slot = Some((level, cx));
                }
                let (_, cx) = slot.as_mut().expect("zstd compressor initialized");

                buf.push(TAG_ZSTD);
                // Write compressed data directly into buf's spare capacity
                // via a Cursor, eliminating the intermediate Vec from
                // cx.compress(). The Cursor offsets the write pointer by its
                // position so ZSTD writes after the tag byte.
                let bound = zstd::zstd_safe::compress_bound(data.len());
                buf.reserve(bound);
                let pos = buf.len() as u64;
                let mut cursor = std::io::Cursor::new(&mut *buf);
                cursor.set_position(pos);
                cx.compress_to_buffer(data, &mut cursor)
                    .map_err(|e| VykarError::Other(format!("zstd compress: {e}")))?;
                Ok(())
            })
        }
    }
}

/// Append `data` to `buf` as a stored chunk payload: the tag plus the
/// `compression` output, or tag `none` plus `data` when the codec output is
/// not smaller than storing `data` raw. Only the existing tags are written,
/// so every reader decodes the result. `buf` may already hold bytes; only
/// what this call appended is replaced. The output is never longer than
/// `1 + data.len()`, which [`compressed_size_bound`] always covers.
/// `Auto` first probes `data` (see `auto_codec`); a chunk the probe flags
/// is stored raw without trying zstd.
pub fn compress_chunk_append(
    compression: Compression,
    data: &[u8],
    buf: &mut Vec<u8>,
) -> Result<()> {
    let compression = match compression {
        Compression::Auto { level } => auto_codec(level, data),
        other => other,
    };
    if compression == Compression::None {
        return compress_append(compression, data, buf);
    }
    let start = buf.len();
    compress_append(compression, data, buf)?;
    if !keeps_compressed(buf.len() - start, data.len()) {
        buf.truncate(start);
        buf.push(TAG_NONE);
        buf.extend_from_slice(data);
    }
    Ok(())
}

/// Whether a tagged codec output of `encoded_len` bytes is kept instead of
/// the raw encoding (`1 + data_len` bytes): only when strictly smaller.
fn keeps_compressed(encoded_len: usize, data_len: usize) -> bool {
    encoded_len < 1 + data_len
}

/// `auto` samples this many windows of `AUTO_PROBE_WINDOW_LEN` bytes,
/// evenly spaced (the first at 0, the last ending at the chunk end); a
/// chunk shorter than all of them together is probed whole.
const AUTO_PROBE_WINDOWS: usize = 4;
const AUTO_PROBE_WINDOW_LEN: usize = 16 * 1024;
/// Order-0 entropy (bits/byte) of the sample at or above which `auto`
/// stores the chunk raw without trying zstd.
const AUTO_RAW_ENTROPY_BITS: f64 = 7.5;

/// The codec `auto` at `level` uses for `data`.
fn auto_codec(level: i32, data: &[u8]) -> Compression {
    if sample_entropy_bits(data) >= AUTO_RAW_ENTROPY_BITS {
        Compression::None
    } else {
        Compression::Zstd { level }
    }
}

/// Start of probe window `i` (0-based, `< AUTO_PROBE_WINDOWS`) in a chunk
/// of `len >= AUTO_PROBE_WINDOWS * AUTO_PROBE_WINDOW_LEN` bytes.
fn probe_window_start(len: usize, i: usize) -> usize {
    (len - AUTO_PROBE_WINDOW_LEN) * i / (AUTO_PROBE_WINDOWS - 1)
}

/// Order-0 entropy of `auto`'s sample of `data`, in bits per byte.
fn sample_entropy_bits(data: &[u8]) -> f64 {
    let mut counts = [0u32; 256];
    let mut tally = |bytes: &[u8]| {
        for &b in bytes {
            counts[usize::from(b)] += 1;
        }
    };
    if data.len() < AUTO_PROBE_WINDOWS * AUTO_PROBE_WINDOW_LEN {
        tally(data);
    } else {
        for i in 0..AUTO_PROBE_WINDOWS {
            let start = probe_window_start(data.len(), i);
            tally(&data[start..start + AUTO_PROBE_WINDOW_LEN]);
        }
    }
    order0_entropy_bits(&counts)
}

/// Shannon entropy, in bits per symbol, of the byte histogram `counts`;
/// 0 for an empty histogram. Only called with the probe's histogram.
fn order0_entropy_bits(counts: &[u32; 256]) -> f64 {
    // At most 64 KiB sampled, so the sum fits u32 and converts to f64
    // exactly (the workspace denies `cast_precision_loss`).
    let total: u32 = counts.iter().sum();
    if total == 0 {
        return 0.0;
    }
    let total = f64::from(total);
    counts
        .iter()
        .filter(|&&c| c > 0)
        .map(|&c| {
            let p = f64::from(c) / total;
            -p * p.log2()
        })
        .sum()
}

/// Compress data and prepend a 1-byte tag identifying the codec.
pub fn compress(compression: Compression, data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(compressed_size_bound(compression, data.len()));
    compress_append(compression, data, &mut out)?;
    // compress_append (LZ4 path) resizes to worst-case then truncates length,
    // leaving excess capacity. Shrink so callers that hold the Vec don't
    // carry oversized buffers.
    out.shrink_to_fit();
    Ok(out)
}

/// Decompress data by reading the 1-byte tag prefix and dispatching.
pub fn decompress(data: &[u8]) -> Result<Vec<u8>> {
    decompress_with_hint(data, None)
}

/// How a ZSTD payload is decoded.
///
/// libzstd's streaming and one-shot decoders do not reject the same frames
/// (1.5.7's streaming decoder accepts a compressed block of declared size 0
/// that the one-shot decoder calls corrupt). Chunk data always goes through
/// `Bulk`, so `check` and restore use the same decoder. Their size limits
/// differ: `check --verify-data` cannot tell tree chunks from file data and
/// applies the tree limit to every chunk, so it accepts a data frame of
/// 32 MiB-1 GiB that restore refuses.
#[derive(Clone, Copy)]
enum ZstdDecode {
    /// One-shot decode via the thread-local decompressor. `hint` is the
    /// expected plaintext size; `None` takes it from the frame header.
    Bulk { hint: Option<usize> },
    /// Streaming decode, for metadata objects that record no content size.
    Stream,
}

/// Core decompression dispatch behind every `decompress*` entry point.
///
/// - `zstd_decode`: ZSTD decoder choice, see [`ZstdDecode`].
/// - `max_size`: Upper bound on decompressed output (bomb protection).
/// - `output`: cleared, then filled with the plaintext. Callers that hold the
///   buffer across calls keep their allocation.
fn decompress_into_impl(
    data: &[u8],
    zstd_decode: ZstdDecode,
    max_size: u64,
    output: &mut Vec<u8>,
) -> Result<()> {
    if data.is_empty() {
        return Err(VykarError::Decompression("empty data".into()));
    }
    let tag = data[0];
    let payload = &data[1..];
    match tag {
        TAG_NONE => {
            output.clear();
            output.extend_from_slice(payload);
            Ok(())
        }
        TAG_LZ4 => {
            if payload.len() < 4 {
                return Err(VykarError::Decompression("lz4: payload too short".into()));
            }
            let uncompressed_size = read_u32_le(
                payload[..4]
                    .try_into()
                    .expect("payload.len() >= 4 (checked above)"),
            ) as usize;
            if uncompressed_size as u64 > max_size {
                return Err(VykarError::Decompression(format!(
                    "lz4: decompressed size ({uncompressed_size}) exceeds limit of {max_size} bytes"
                )));
            }
            // LZ4 expands each compressed byte to at most 255 output bytes
            // (match-length extension bytes each add 255), so a declared size
            // beyond that is corrupt. Rejecting it before the `resize` bounds
            // the eager zero-fill by the payload we actually hold, instead of
            // committing up to `max_size` (4 GiB on the metadata path) of
            // resident memory from a forged 4-byte length header.
            let max_possible = ((payload.len() - 4) as u64)
                .saturating_mul(255)
                .saturating_add(64);
            if uncompressed_size as u64 > max_possible {
                return Err(VykarError::Decompression(format!(
                    "lz4: declared size ({uncompressed_size}) impossible for a {}-byte payload",
                    payload.len() - 4
                )));
            }
            output.clear();
            output.resize(uncompressed_size, 0);
            let written = lz4_flex::block::decompress_into(&payload[4..], output)
                .map_err(|e| VykarError::Decompression(format!("lz4: {e}")))?;
            if written != uncompressed_size {
                return Err(VykarError::Decompression(format!(
                    "lz4: declared size {uncompressed_size} but decompressed {written} bytes"
                )));
            }
            output.truncate(written);
            Ok(())
        }
        TAG_ZSTD => match zstd_decode {
            ZstdDecode::Bulk { hint } => decompress_zstd_bulk(payload, hint, max_size, output),
            ZstdDecode::Stream => {
                output.clear();
                let mut decoder = zstd::stream::Decoder::new(std::io::Cursor::new(payload))
                    .map_err(|e| VykarError::Decompression(format!("zstd init: {e}")))?;
                decoder
                    .by_ref()
                    .take(max_size + 1)
                    .read_to_end(output)
                    .map_err(|e| VykarError::Decompression(format!("zstd: {e}")))?;
                if output.len() as u64 > max_size {
                    return Err(VykarError::Decompression(format!(
                        "zstd: decompressed size exceeds limit of {max_size} bytes",
                    )));
                }
                Ok(())
            }
        },
        _ => Err(VykarError::UnknownCompressionTag(tag)),
    }
}

fn decompress_zstd_bulk(
    payload: &[u8],
    hint: Option<usize>,
    max_size: u64,
    output: &mut Vec<u8>,
) -> Result<()> {
    use std::cell::RefCell;
    thread_local! {
        static ZSTD_DX: RefCell<Option<zstd::bulk::Decompressor<'static>>> =
            const { RefCell::new(None) };
    }
    // The one-shot decoder reads zero bytes as zero frames. Every writer
    // emits a frame, even for empty plaintext, and streaming rejects it.
    if payload.is_empty() {
        return Err(VykarError::Decompression("zstd: empty frame".into()));
    }
    let limit = usize::try_from(max_size).unwrap_or(usize::MAX);
    let upper_bound = match hint {
        Some(_) => None,
        None => zstd::bulk::Decompressor::upper_bound(payload),
    };
    let (cap, sized) = zstd_bulk_capacity(hint, upper_bound, limit)?;
    ZSTD_DX.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(
                zstd::bulk::Decompressor::new()
                    .map_err(|e| VykarError::Decompression(format!("zstd init: {e}")))?,
            );
        }
        let dx = slot.as_mut().expect("zstd decompressor initialized");
        // The decompressor writes into capacity and sets the length itself.
        output.clear();
        output.reserve(cap);
        let mut decoded = dx.decompress_to_buffer(payload, output);
        if decoded.is_err() && !sized && cap < limit {
            // Fallible: this is the one reservation of the full tree limit
            // for a size the frame does not vouch for.
            output.clear();
            output.try_reserve(limit).map_err(|e| {
                VykarError::Decompression(format!("zstd: cannot reserve {limit} bytes: {e}"))
            })?;
            decoded = dx.decompress_to_buffer(payload, output);
        }
        decoded.map_err(|e| VykarError::Decompression(format!("zstd: {e}")))?;
        if output.len() as u64 > max_size {
            return Err(VykarError::Decompression(format!(
                "zstd: decompressed size exceeds limit of {max_size} bytes",
            )));
        }
        if !sized {
            output.shrink_to_fit();
        }
        Ok(())
    })
}

/// Output capacity of the first one-shot zstd decode attempt, and whether it
/// is the frame's size (`sized`) rather than a guess.
///
/// - `hint`: the caller's expected plaintext size, see
///   [`decompress_with_hint`].
/// - `upper_bound`: the content size the frame records, if any (only
///   consulted without a hint).
/// - `limit`: the output limit; a recorded size above it is refused.
fn zstd_bulk_capacity(
    hint: Option<usize>,
    upper_bound: Option<usize>,
    limit: usize,
) -> Result<(usize, bool)> {
    match (hint, upper_bound) {
        // A zero hint means "unknown": clamp to 1 so the decompressor gets a
        // minimal buffer rather than an empty one for a non-empty frame.
        (Some(n), _) => Ok((n.max(1).min(limit), true)),
        (None, Some(n)) if n > limit => Err(VykarError::Decompression(format!(
            "zstd: decompressed size ({n}) exceeds limit of {limit} bytes",
        ))),
        (None, Some(n)) => Ok((n.max(1), true)),
        // No recorded content size: decode into the data-chunk limit first
        // and into the full limit only if that fails, so a frame that
        // decodes today never reserves more than it does today.
        (None, None) => Ok((limit.min(MAX_DECOMPRESS_SIZE as usize), false)),
    }
}

/// Allocating wrapper over [`decompress_into_impl`].
fn decompress_impl(data: &[u8], zstd_decode: ZstdDecode, max_size: u64) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    decompress_into_impl(data, zstd_decode, max_size, &mut output)?;
    Ok(output)
}

/// Decompress data by reading the 1-byte tag prefix and dispatching.
///
/// Caps the output at the file-data chunk limit (32 MiB); see
/// [`decompress_chunk_into`] for tree chunks.
///
/// ZSTD always uses the one-shot decoder. `expected_size` sizes its output
/// buffer (capped by `MAX_DECOMPRESS_SIZE`):
/// - `Some(n)`: `n` must be >= the actual decompressed size or the call may
///   error. Restore passes the size from snapshot metadata.
/// - `None`: the size recorded in the frame header, or `MAX_DECOMPRESS_SIZE`
///   for a frame that records none.
///
/// For LZ4 and None codecs the parameter is unused.
pub fn decompress_with_hint(data: &[u8], expected_size: Option<usize>) -> Result<Vec<u8>> {
    decompress_impl(
        data,
        ZstdDecode::Bulk {
            hint: expected_size,
        },
        MAX_DECOMPRESS_SIZE,
    )
}

/// Decompress metadata objects (e.g. chunk index) with a higher size limit.
///
/// Allows up to 4 GiB of output, sized for metadata objects that scale with
/// the number of chunks in the repo. Unlike `decompress()`, ZSTD goes through
/// the streaming decoder: large metadata objects (index, caches) are
/// stream-compressed and record no content size.
pub fn decompress_metadata(data: &[u8]) -> Result<Vec<u8>> {
    decompress_impl(data, ZstdDecode::Stream, MAX_METADATA_DECOMPRESS_SIZE)
}

/// Decode a msgpack value directly from a compressed metadata payload.
///
/// Equivalent to `rmp_serde::from_slice(&decompress_metadata(data)?)`, but
/// for ZSTD the plaintext is never materialized: msgpack is decoded straight
/// out of the streaming decoder. For a large chunk index this avoids holding
/// the full decompressed msgpack (tens of MiB) alongside the structure being
/// built from it. The frame is still read to its end after decoding, so a
/// malformed or truncated frame and the size limit are rejected exactly as in
/// [`decompress_metadata`]. LZ4 and uncompressed payloads fall back to the
/// buffered path.
///
/// Maps that opt into `presize` are pre-sized from their length prefix,
/// within a budget proportional to `data.len()`.
///
/// Returns the value and the decompressed size in bytes.
pub fn decode_metadata_msgpack<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<(T, u64)> {
    decode_metadata_msgpack_seed(data, std::marker::PhantomData::<T>)
}

/// [`decode_metadata_msgpack`] through a [`serde::de::DeserializeSeed`], for
/// a decode that needs state (e.g. which parts of the value to skip).
pub(crate) fn decode_metadata_msgpack_seed<T, S>(data: &[u8], seed: S) -> Result<(T, u64)>
where
    S: for<'de> serde::de::DeserializeSeed<'de, Value = T>,
{
    presize::with_input_budget(data.len(), || decode_metadata_msgpack_inner(data, seed))
}

fn decode_metadata_msgpack_inner<T, S>(data: &[u8], seed: S) -> Result<(T, u64)>
where
    S: for<'de> serde::de::DeserializeSeed<'de, Value = T>,
{
    if data.first() != Some(&TAG_ZSTD) {
        let raw = decompress_metadata(data)?;
        let value = seed.deserialize(&mut rmp_serde::Deserializer::from_read_ref(&raw))?;
        return Ok((value, raw.len() as u64));
    }
    let decoder = zstd::stream::Decoder::new(std::io::Cursor::new(&data[1..]))
        .map_err(|e| VykarError::Decompression(format!("zstd init: {e}")))?;
    let mut reader = MsgpackStreamReader::new(decoder.take(MAX_METADATA_DECOMPRESS_SIZE + 1));
    let value = seed.deserialize(&mut rmp_serde::Deserializer::new(&mut reader))?;
    let total = reader
        .drain()
        .map_err(|e| VykarError::Decompression(format!("zstd: {e}")))?;
    if total > MAX_METADATA_DECOMPRESS_SIZE {
        return Err(VykarError::Decompression(format!(
            "zstd: decompressed size exceeds limit of {MAX_METADATA_DECOMPRESS_SIZE} bytes",
        )));
    }
    Ok((value, total))
}

/// A streaming reader over a ZSTD-tagged metadata payload, limited to the
/// metadata size bound. Empty input and the other known codec tags are
/// `Decompression` errors; a tag no codec has is `UnknownCompressionTag`.
/// The caller must read to the end to detect a truncated frame.
pub(crate) fn zstd_metadata_reader(data: &[u8]) -> Result<impl Read + '_> {
    let frame = match data.split_first() {
        Some((&TAG_ZSTD, frame)) => frame,
        Some((&tag, _)) if tag != TAG_NONE && tag != TAG_LZ4 => {
            return Err(VykarError::UnknownCompressionTag(tag));
        }
        _ => {
            return Err(VykarError::Decompression(
                "expected a zstd-compressed payload".into(),
            ));
        }
    };
    let decoder = zstd::stream::Decoder::with_buffer(frame)
        .map_err(|e| VykarError::Decompression(format!("zstd init: {e}")))?;
    Ok(LimitedRead {
        inner: decoder,
        left: MAX_METADATA_DECOMPRESS_SIZE,
    })
}

/// Fails, instead of ending early as `Read::take` would, once more than
/// `left` bytes were produced.
struct LimitedRead<R> {
    inner: R,
    left: u64,
}

impl<R: Read> Read for LimitedRead<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(out)?;
        self.left = self.left.checked_sub(n as u64).ok_or_else(|| {
            std::io::Error::other(format!(
                "zstd: decompressed size exceeds limit of {MAX_METADATA_DECOMPRESS_SIZE} bytes"
            ))
        })?;
        Ok(n)
    }
}

/// Buffered reader tuned for rmp-serde, which issues a `read_exact` for every
/// marker byte and every short field: millions of 1-32 byte reads for a large
/// index or file cache. `std::io::BufReader` (plus a counting wrapper) costs
/// enough per call that streaming decode ran ~1.6x slower than decoding a
/// buffered slice; here the in-buffer case is a bounds check and a copy.
/// Counts the bytes pulled from `inner` (at refill), so after [`Self::drain`]
/// the total is the full decompressed size.
struct MsgpackStreamReader<R> {
    inner: R,
    buf: Box<[u8]>,
    pos: usize,
    filled: usize,
    total: u64,
}

impl<R: Read> MsgpackStreamReader<R> {
    const CAPACITY: usize = 64 * 1024;

    fn new(inner: R) -> Self {
        Self {
            inner,
            buf: vec![0u8; Self::CAPACITY].into_boxed_slice(),
            pos: 0,
            filled: 0,
            total: 0,
        }
    }

    /// Refill the (fully consumed) buffer; returns the bytes read, 0 at EOF.
    fn refill(&mut self) -> std::io::Result<usize> {
        let n = loop {
            match self.inner.read(&mut self.buf) {
                Ok(n) => break n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        };
        self.pos = 0;
        self.filled = n;
        self.total += n as u64;
        Ok(n)
    }

    /// Read `inner` to its end (so a truncated or malformed frame tail is
    /// still detected) and return the total number of bytes it produced.
    fn drain(mut self) -> std::io::Result<u64> {
        while self.refill()? != 0 {}
        Ok(self.total)
    }
}

impl<R: Read> Read for MsgpackStreamReader<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos == self.filled && self.refill()? == 0 {
            return Ok(0);
        }
        let n = out.len().min(self.filled - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }

    #[inline]
    fn read_exact(&mut self, out: &mut [u8]) -> std::io::Result<()> {
        if self.filled - self.pos >= out.len() {
            let end = self.pos + out.len();
            out.copy_from_slice(&self.buf[self.pos..end]);
            self.pos = end;
            return Ok(());
        }
        let mut rest = out;
        while !rest.is_empty() {
            match self.read(rest)? {
                0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                n => rest = &mut rest[n..],
            }
        }
        Ok(())
    }
}

/// Staging buffer in front of the streaming ZSTD encoder (about
/// `ZSTD_CStreamInSize`). rmp-serde emits one `write_all` per marker byte and
/// short field; without this, each of those is a separate
/// `ZSTD_compressStream` FFI call.
const ZSTD_STREAM_INPUT_BUFFER: usize = 128 << 10;

/// Writer handed to the [`compress_stream_zstd`] callback: a buffered ZSTD
/// encoder appending to the output `Vec`.
pub type ZstdStreamWriter<'a> =
    std::io::BufWriter<zstd::stream::write::Encoder<'static, &'a mut Vec<u8>>>;

/// Stream-compress data into `buf` using ZSTD. Prepends the codec tag byte.
/// The `write_data` callback should write uncompressed data into the writer;
/// small writes are batched before they reach the encoder.
pub fn compress_stream_zstd<F>(buf: &mut Vec<u8>, level: i32, write_data: F) -> Result<()>
where
    F: FnOnce(&mut ZstdStreamWriter<'_>) -> Result<()>,
{
    buf.push(TAG_ZSTD);
    let encoder = zstd::stream::write::Encoder::new(&mut *buf, level)
        .map_err(|e| VykarError::Other(format!("zstd init: {e}")))?;
    let mut writer = std::io::BufWriter::with_capacity(ZSTD_STREAM_INPUT_BUFFER, encoder);
    write_data(&mut writer)?;
    // `into_inner` flushes the staged bytes into the encoder.
    let encoder = writer
        .into_inner()
        .map_err(|e| VykarError::Other(format!("zstd write: {}", e.error())))?;
    encoder
        .finish()
        .map_err(|e| VykarError::Other(format!("zstd finish: {e}")))?;
    Ok(())
}

/// Decompress data into a caller-provided buffer, reusing its allocation.
///
/// Caps the output at the file-data chunk limit (32 MiB), as
/// [`decompress_chunk_into`] with [`ChunkKind::Data`]. `expected_size`
/// sizes the ZSTD output buffer as in [`decompress_with_hint`]. All three
/// codec paths reuse the existing allocation in `output` from prior calls.
pub fn decompress_into_with_hint(
    data: &[u8],
    expected_size: Option<usize>,
    output: &mut Vec<u8>,
) -> Result<()> {
    decompress_chunk_into(data, expected_size, ChunkKind::Data, output)
}

/// [`decompress_into_with_hint`] with the output limit of `kind`.
pub fn decompress_chunk_into(
    data: &[u8],
    expected_size: Option<usize>,
    kind: ChunkKind,
    output: &mut Vec<u8>,
) -> Result<()> {
    decompress_into_impl(
        data,
        ZstdDecode::Bulk {
            hint: expected_size,
        },
        kind.max_decompressed_size(),
        output,
    )
}

#[cfg(test)]
pub(crate) mod tests;
