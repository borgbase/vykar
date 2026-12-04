#![no_main]
use libfuzzer_sys::fuzz_target;
use vykar_core::fuzzing::{BASE_CONTEXT, HEAD_CONTEXT, SEGMENT_CONTEXT, SWEEP_RECORD_CONTEXT};
use vykar_crypto::aes_gcm::Aes256GcmEngine;
use vykar_types::chunk_id::ChunkHasher;
use vykar_types::hash::HashAlgorithm;

/// Fixed key pair for deterministic fuzzing.
const ENC_KEY: [u8; 32] = [0xAA; 32];
const CID_KEY: [u8; 32] = [0xBB; 32];

/// Representative contexts used by production code.
const CONTEXT_CHUNK_ID: &[u8; 32] = &[0xCC; 32];
/// `repo/mod.rs` `INDEX_OBJECT_CONTEXT` (the monolithic index of v2/v3).
const CONTEXT_INDEX: &[u8] = b"index";

fuzz_target!(|data: &[u8]| {
    let engine = Aes256GcmEngine::new(&ENC_KEY, ChunkHasher::new(HashAlgorithm::Blake2b, CID_KEY));

    // Context-bound path (AAD = [tag] + prefix + context)
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::ChunkData,
        CONTEXT_CHUNK_ID,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::ChunkIndex,
        CONTEXT_INDEX,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::IndexHead,
        HEAD_CONTEXT,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::SweepRecord,
        SWEEP_RECORD_CONTEXT,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::IndexSegment,
        SEGMENT_CONTEXT,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::PackTrailer,
        vykar_core::repo::pack_trailer::TRAILER_CONTEXT,
        &engine,
    );
    let _ = vykar_core::repo::format::unpack_object_expect_with_context(
        data,
        vykar_core::repo::format::ObjectType::PackMap,
        vykar_core::repo::pack_map::PACK_MAP_CONTEXT,
        &engine,
    );
    let mut buf = data.to_vec();
    let _ = vykar_core::repo::format::unpack_object_expect_with_context_in_place(
        &mut buf,
        vykar_core::repo::format::ObjectType::IndexBase,
        BASE_CONTEXT,
        &engine,
    );
});
