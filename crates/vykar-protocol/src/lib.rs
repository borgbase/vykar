//! Shared wire-format types and constants for vykar client ↔ server communication.
//!
//! This crate is intentionally minimal: DTOs, pack format constants, protocol
//! versioning, and transport-level validation. No storage I/O, no crypto.

#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::expect_used, clippy::unwrap_used))]

mod capabilities;
mod keys;
mod pack;
mod range;
mod repack;
mod verify;
mod version;

pub use capabilities::{
    MAX_OBJECT_SIZES_KEYS, PART_UPLOAD_TOKEN_LEN, ServerCapabilities, SizedKey,
    is_valid_upload_token,
};
pub use keys::{
    CONFIG_KEY, HEAD_DIR, INDEX_OBJECT_DIR, KNOWN_ROOT_DIRS, KNOWN_ROOT_FILES, KeyClass,
    LEGACY_ROOT_FILES, PACK_MAP_DIR, PutRule, TEMP_FILE_PREFIX, V6_KEY_DIRS, Verb,
    append_only_allows, head_generation, head_key, index_object_name, is_index_object_key,
    is_known_repo_key, is_pack_map_key, is_repo_temp_file, is_safe_relative_path, is_temp_file,
    is_valid_pack_key, is_valid_storage_key, key_class, put_rule,
};
pub use pack::{
    BLOB_LEN_PREFIX_SIZE, FIRST_BLOB_OFFSET, PACK_HEADER_SIZE, PACK_MAGIC, PACK_VERSION_CURRENT,
    PACK_VERSION_MAX, PACK_VERSION_MIN, validate_blob_ref, validate_pack_header,
};
pub use range::{format_content_range, parse_byte_range, parse_content_range};
pub use repack::{
    MAX_ADMIN_BODY_BYTES, MAX_KEEP_BLOBS_PER_OP, MAX_REPACK_OPS, MAX_REPACK_OUTPUT_BYTES,
    MAX_REPACK_PLAN_JSON_BYTES, MAX_REPACK_TRAILER_BYTES, REPACK_PLAN_JSON_ENVELOPE,
    REPACK_TRAILER_PROTOCOL_VERSION, RepackBlobRef, RepackOperationRequest, RepackOperationResult,
    RepackPlanRequest, RepackResultResponse, repack_op_json_bound, repack_op_output_size,
    repack_trailer_json_len,
};
pub use verify::{
    MAX_VERIFY_BYTES, MAX_VERIFY_PACKS, VerifyBlobRef, VerifyPackRequest, VerifyPackResult,
    VerifyPacksPlanRequest, VerifyPacksResponse,
};
pub use version::{MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, check_protocol_version};
