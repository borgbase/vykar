//! The write-once `index.d/` objects: packing bases, segments and sweep records,
//! and the verified decode of each.

use std::io::{Read, Write};
use std::path::Path;

use tempfile::TempPath;
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

use super::{BASE_CONTEXT, SEGMENT_CONTEXT, SWEEP_RECORD_CONTEXT, invalid, object_key};
use crate::compress;
use crate::index::base_v2::BASE_V2_VERSION;
use crate::index::head::{BaseRef, IndexHead, ObjectName, ObjectRef, SegmentRef};
use crate::index::segment_v2::{SegmentBody, SegmentBytes};
use crate::index::sweep_record::SweepRecord;
use crate::index::table::TableFileWriter;
use crate::repo::format::{
    ObjectType, pack_object_streaming_with_context, unpack_object_expect_with_context,
    unpack_object_expect_with_context_in_place,
};

/// A packed write-once object and its name.
pub(crate) struct PackedObject {
    pub name: ObjectName,
    pub bytes: Vec<u8>,
}

impl PackedObject {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            name: ObjectName::of(&bytes),
            bytes,
        }
    }

    pub(crate) fn key(&self) -> String {
        object_key(&self.name)
    }

    pub(crate) fn size(&self) -> u64 {
        self.bytes.len() as u64
    }
}

/// Compress and encrypt a base body (the bytes of a table's body).
pub(crate) fn pack_base_body(body: &[u8], crypto: &dyn CryptoEngine) -> Result<PackedObject> {
    let packed = pack_object_streaming_with_context(
        ObjectType::IndexBase,
        BASE_CONTEXT,
        body.len() / 2 + 64,
        crypto,
        |buf| {
            compress::compress_stream_zstd(buf, compress::METADATA_ZSTD_LEVEL, |w| {
                std::io::Write::write_all(w, body)?;
                Ok(())
            })
        },
    )?;
    Ok(PackedObject::new(packed))
}

/// Encode, compress and encrypt a keyed segment.
pub(crate) fn pack_segment_v2(
    seg: &SegmentBody,
    crypto: &dyn CryptoEngine,
) -> Result<PackedObject> {
    // The body is encoded straight into the compressor: no copy of it.
    let packed = pack_object_streaming_with_context(
        ObjectType::IndexSegment,
        SEGMENT_CONTEXT,
        seg.encoded_len() / 2 + 64,
        crypto,
        |buf| {
            compress::compress_stream_zstd(buf, compress::METADATA_ZSTD_LEVEL, |w| seg.encode_to(w))
        },
    )?;
    Ok(PackedObject::new(packed))
}

/// The name check every `index.d/` read starts with.
fn verify_object(name: &ObjectName, size: u64, bytes: &[u8]) -> Result<()> {
    if bytes.len() as u64 != size || ObjectName::of(bytes) != *name {
        return Err(invalid(format!(
            "index object {} does not match its name",
            name.to_hex()
        )));
    }
    Ok(())
}

/// Verify, decrypt and decode a fetched segment (body version 2), by the
/// checks of [`open_segment_v2`].
pub(crate) fn decode_segment_v2(
    r: &SegmentRef,
    bytes: &[u8],
    crypto: &dyn CryptoEngine,
) -> Result<SegmentBody> {
    Ok(open_segment_v2(r, bytes, crypto)?.to_body())
}

/// Verify, decrypt and check a fetched segment (body version 2), kept as
/// its body: the output is bounded by the entry count the head records,
/// and the body's kind and entry count must be the head's.
pub(crate) fn open_segment_v2(
    r: &SegmentRef,
    bytes: &[u8],
    crypto: &dyn CryptoEngine,
) -> Result<SegmentBytes> {
    verify_object(&r.name, r.size, bytes)?;
    let body = {
        // The decrypted copy goes once it is decompressed.
        let compressed = unpack_object_expect_with_context(
            bytes,
            ObjectType::IndexSegment,
            SEGMENT_CONTEXT,
            crypto,
        )?;
        decompress_segment_body(r, &compressed)?
    };
    check_segment_body(r, body)
}

/// [`open_segment_v2`] over bytes it may overwrite: once they match the
/// segment's name, `verified` sees them (the caller caches them), then they
/// are decrypted in place, so no decrypted copy is made. On error `bytes`
/// holds unspecified bytes; `verified` has run when the name matched.
pub(crate) fn open_segment_v2_in_place(
    r: &SegmentRef,
    bytes: &mut [u8],
    crypto: &dyn CryptoEngine,
    verified: impl FnOnce(&[u8]),
) -> Result<SegmentBytes> {
    verify_object(&r.name, r.size, bytes)?;
    verified(bytes);
    let compressed = unpack_object_expect_with_context_in_place(
        bytes,
        ObjectType::IndexSegment,
        SEGMENT_CONTEXT,
        crypto,
    )?;
    let body = decompress_segment_body(r, compressed)?;
    check_segment_body(r, body)
}

/// The decompressed body of a segment, at most the head's bound
/// (20 + 80 bytes per entry).
fn decompress_segment_body(r: &SegmentRef, compressed: &[u8]) -> Result<Vec<u8>> {
    let bound = 20u64.saturating_add(80u64.saturating_mul(r.entries));
    let mut body = Vec::new();
    compress::zstd_metadata_reader(compressed)?
        .take(bound.saturating_add(1))
        .read_to_end(&mut body)
        .map_err(|e| VykarError::Decompression(format!("zstd: {e}")))?;
    if body.len() as u64 > bound {
        return Err(invalid(format!(
            "index segment {} is larger than its head allows",
            r.name.to_hex()
        )));
    }
    Ok(body)
}

/// Parse `body` and check it is the segment the head names.
fn check_segment_body(r: &SegmentRef, body: Vec<u8>) -> Result<SegmentBytes> {
    let seg = SegmentBytes::parse(body, r.entries)?;
    if seg.kind() != r.kind || seg.entries() != r.entries {
        return Err(invalid(format!(
            "index segment {} is not the segment its head names",
            r.name.to_hex()
        )));
    }
    Ok(seg)
}

/// Encode, compress and encrypt a sweep record (at [`compress::METADATA_ZSTD_LEVEL`]).
pub(crate) fn pack_sweep_record(
    rec: &SweepRecord,
    crypto: &dyn CryptoEngine,
) -> Result<PackedObject> {
    let body = rec.encode()?;
    let packed = pack_object_streaming_with_context(
        ObjectType::SweepRecord,
        SWEEP_RECORD_CONTEXT,
        body.len() / 2 + 64,
        crypto,
        |buf| {
            compress::compress_stream_zstd(buf, compress::METADATA_ZSTD_LEVEL, |w| {
                std::io::Write::write_all(w, &body)?;
                Ok(())
            })
        },
    )?;
    Ok(PackedObject::new(packed))
}

/// Verify, decrypt and decode a fetched sweep record.
pub(crate) fn decode_sweep_record(
    r: &ObjectRef,
    bytes: &[u8],
    crypto: &dyn CryptoEngine,
) -> Result<SweepRecord> {
    verify_object(&r.name, r.size, bytes)?;
    let compressed = unpack_object_expect_with_context(
        bytes,
        ObjectType::SweepRecord,
        SWEEP_RECORD_CONTEXT,
        crypto,
    )?;
    SweepRecord::decode(&compress::decompress_metadata(&compressed)?)
}

/// GET and decode the sweep record `head` names; `Ok(None)` when it names
/// none.
pub(crate) fn fetch_sweep_record(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    head: &IndexHead,
) -> Result<Option<SweepRecord>> {
    let Some(r) = head.sweep.record else {
        return Ok(None);
    };
    let bytes =
        storage
            .get(&object_key(&r.name))?
            .ok_or_else(|| VykarError::IndexObjectMissing {
                kind: "sweep record",
                key: object_key(&r.name),
            })?;
    decode_sweep_record(&r, &bytes, crypto).map(Some)
}

/// Verify, decrypt and decode a fetched base into a table file in a temp
/// file beside `anchor`. The output is bounded by the entry count the head
/// records, and the body's entry count must be the head's; the rest of the
/// body is checked when the table is installed.
pub(crate) fn decode_base_v2_to_temp(
    base_ref: &BaseRef,
    mut bytes: Vec<u8>,
    crypto: &dyn CryptoEngine,
    anchor: &Path,
) -> Result<TempPath> {
    verify_object(&base_ref.name, base_ref.size, &bytes)?;
    let compressed = unpack_object_expect_with_context_in_place(
        &mut bytes,
        ObjectType::IndexBase,
        BASE_CONTEXT,
        crypto,
    )?;
    let bound = 12u64.saturating_add(80u64.saturating_mul(base_ref.entries));
    let mut reader = compress::zstd_metadata_reader(compressed)?;
    let mut w = TableFileWriter::with_limit(anchor, bound)?;
    let mut header = [0u8; 12];
    let mut header_len = 0usize;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(VykarError::Decompression(format!("zstd: {e}"))),
        };
        let chunk = buf.get(..n).unwrap_or_default();
        if header_len < header.len() {
            let take = (header.len() - header_len).min(n);
            if let (Some(dst), Some(src)) = (
                header.get_mut(header_len..header_len + take),
                chunk.get(..take),
            ) {
                dst.copy_from_slice(src);
            }
            header_len += take;
        }
        w.write_all(chunk).map_err(|e| {
            if e.kind() == std::io::ErrorKind::InvalidData {
                invalid(format!(
                    "index base {} is larger than its head allows",
                    base_ref.name.to_hex()
                ))
            } else {
                VykarError::from(e)
            }
        })?;
    }
    let entries = header
        .get(8..12)
        .filter(|_| header_len == header.len())
        .and_then(|b| b.try_into().ok())
        .map(u32::from_le_bytes);
    if header.first() == Some(&BASE_V2_VERSION) && entries.map(u64::from) != Some(base_ref.entries)
    {
        return Err(invalid(format!(
            "index base {} does not hold the entries its head names",
            base_ref.name.to_hex()
        )));
    }
    if let Some(&v) = header.first()
        && header_len > 0
        && v != BASE_V2_VERSION
    {
        return Err(VykarError::UnsupportedVersion(u32::from(v)));
    }
    w.finish()
}
