// ── Pack format constants ──────────────────────────────────────────────────

/// Magic bytes at the start of every pack file.
pub const PACK_MAGIC: &[u8; 8] = b"VGERPACK";

/// Size of the pack header (magic + version byte).
pub const PACK_HEADER_SIZE: usize = 9;

/// Size of the little-endian `u32` length prefix in front of every blob of
/// a pack, the trailer frame included.
pub const BLOB_LEN_PREFIX_SIZE: u64 = 4;

/// Offset of the first byte of a pack's first blob: the pack header plus one
/// length prefix. No blob of a valid pack starts before it.
pub const FIRST_BLOB_OFFSET: u64 = PACK_HEADER_SIZE as u64 + BLOB_LEN_PREFIX_SIZE;

// The prefix is a u32: keep the size and the type in step.
const _: () = assert!(BLOB_LEN_PREFIX_SIZE as usize == std::mem::size_of::<u32>());

/// Version byte written into new packs by this binary.
pub const PACK_VERSION_CURRENT: u8 = 1;

/// Oldest pack version this binary can read.
///
/// A repo contains packs from many backup runs — bumping `PACK_VERSION_CURRENT`
/// to 2 must not break reading existing v1 packs. Bump MIN only when a version
/// is truly retired (requires a migration).
pub const PACK_VERSION_MIN: u8 = 1;

/// Newest pack version this binary understands.
///
/// Always == `PACK_VERSION_CURRENT` (we can read anything we can write).
pub const PACK_VERSION_MAX: u8 = PACK_VERSION_CURRENT;

/// Validate a pack file's header bytes: magic, then version range.
///
/// Returns the pack's version byte. `hdr` must be at least
/// [`PACK_HEADER_SIZE`] long; extra bytes (e.g. the whole pack) are ignored.
/// Shared by the client's pack reader and both server-side verifiers so all
/// three agree on what a readable pack looks like.
///
/// # Errors
///
/// Returns a message when `hdr` is too short, the magic does not match, or the
/// version is outside `PACK_VERSION_MIN..=PACK_VERSION_MAX`.
pub fn validate_pack_header(hdr: &[u8]) -> Result<u8, String> {
    let Some(header) = hdr.get(..PACK_HEADER_SIZE) else {
        return Err("pack too small".to_string());
    };
    let (magic, rest) = header.split_at(PACK_MAGIC.len());
    if magic != PACK_MAGIC {
        return Err("invalid pack magic".to_string());
    }
    // PACK_HEADER_SIZE == PACK_MAGIC.len() + 1, so `rest` holds the version byte.
    let Some(&version) = rest.first() else {
        return Err("pack too small".to_string());
    };
    if !(PACK_VERSION_MIN..=PACK_VERSION_MAX).contains(&version) {
        return Err(format!(
            "unsupported pack version {version} (supported: {PACK_VERSION_MIN}..={PACK_VERSION_MAX})"
        ));
    }
    Ok(version)
}

/// Validate a single blob reference from a wire-format request.
///
/// Returns `Ok(())` on success, `Err(message)` on failure.
/// `context` appears in error messages (e.g. "operation 3 blob 5").
///
/// # Errors
///
/// Returns a message when the blob length is zero, exceeds the pack format's
/// `u32` length field, or when `offset + length` overflows.
pub fn validate_blob_ref(offset: u64, length: u64, context: &str) -> Result<(), String> {
    if length == 0 {
        return Err(format!("blob length must be > 0 at {context}"));
    }
    if length > u64::from(u32::MAX) {
        return Err(format!("blob length exceeds pack format max at {context}"));
    }
    if offset.checked_add(length).is_none() {
        return Err(format!("blob range overflow at {context}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── validate_pack_header ───────────────────────────────────────────

    fn header(version: u8) -> Vec<u8> {
        let mut hdr = PACK_MAGIC.to_vec();
        hdr.push(version);
        hdr
    }

    #[test]
    fn validate_pack_header_accepts_current_version() {
        assert_eq!(
            validate_pack_header(&header(PACK_VERSION_CURRENT)),
            Ok(PACK_VERSION_CURRENT)
        );
    }

    #[test]
    fn validate_pack_header_ignores_trailing_pack_bytes() {
        let mut pack = header(PACK_VERSION_CURRENT);
        pack.extend_from_slice(&[0xAA; 128]);
        assert_eq!(validate_pack_header(&pack), Ok(PACK_VERSION_CURRENT));
    }

    #[test]
    fn validate_pack_header_rejects_short_input() {
        for len in 0..PACK_HEADER_SIZE {
            let mut truncated = header(PACK_VERSION_CURRENT);
            truncated.truncate(len);
            let err = validate_pack_header(&truncated).unwrap_err();
            assert_eq!(err, "pack too small", "len {len}");
        }
    }

    #[test]
    fn validate_pack_header_rejects_bad_magic() {
        let mut hdr = b"XGERPACK".to_vec();
        hdr.push(PACK_VERSION_CURRENT);
        assert_eq!(hdr.len(), PACK_HEADER_SIZE);
        assert_eq!(
            validate_pack_header(&hdr).unwrap_err(),
            "invalid pack magic"
        );
    }

    #[test]
    fn validate_pack_header_rejects_out_of_range_version() {
        for version in [0u8, PACK_VERSION_MAX + 1, 255] {
            let err = validate_pack_header(&header(version)).unwrap_err();
            assert!(
                err.starts_with(&format!("unsupported pack version {version}")),
                "got: {err}"
            );
        }
    }

    // ── validate_blob_ref ──────────────────────────────────────────────

    #[test]
    fn validate_blob_ref_rejects_zero_length() {
        let err = validate_blob_ref(0, 0, "test").unwrap_err();
        assert!(err.contains("length must be > 0"));
    }

    #[test]
    fn validate_blob_ref_rejects_too_large_length() {
        let err = validate_blob_ref(0, u64::from(u32::MAX) + 1, "test").unwrap_err();
        assert!(err.contains("exceeds pack format max"));
    }

    #[test]
    fn validate_blob_ref_rejects_overflow() {
        let err = validate_blob_ref(u64::MAX, 1, "test").unwrap_err();
        assert!(err.contains("overflow"));
    }

    #[test]
    fn validate_blob_ref_accepts_valid() {
        assert!(validate_blob_ref(13, 100, "test").is_ok());
    }

    /// Pack format v1 layout: the header, the blob length prefix and the
    /// first blob offset every parser and writer agrees on. Changing one of
    /// these is a pack format change.
    #[test]
    fn pack_framing_constants_are_pinned() {
        assert_eq!(PACK_HEADER_SIZE, 9);
        assert_eq!(BLOB_LEN_PREFIX_SIZE, 4);
        assert_eq!(FIRST_BLOB_OFFSET, 13);
    }
}
