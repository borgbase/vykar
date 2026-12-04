use serde::{Deserialize, Serialize};
use vykar_types::hash::HashAlgorithm;

use crate::version::{required_protocol_version, validate_hash_pairing};

/// Most packs one verify-packs plan may name. The server refuses a larger
/// plan with 400; the client batches below it. Guards against huge fanout on
/// repositories with many small packs.
pub const MAX_VERIFY_PACKS: usize = 100;

/// Most pack bytes one verify-packs plan may cover. The server refuses a plan
/// whose declared `expected_size`s sum past it (400), and stops reading,
/// marking the response `truncated`, once the actual file sizes would pass
/// it; the client batches below it by its own estimate. At 200 MB/s (HDD)
/// this is ~10 s of server I/O; at 500 MB/s (SSD) ~4 s.
pub const MAX_VERIFY_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

// ── Verify-packs wire types ────────────────────────────────────────────────

/// A single blob expected at a given offset+length in a pack.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyBlobRef {
    pub offset: u64,
    pub length: u64,
}

/// Request to verify a single pack file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyPackRequest {
    pub pack_key: String,
    /// Estimated on-disk size of the pack (used for server-side rate limiting).
    #[serde(default)]
    pub expected_size: u64,
    pub expected_blobs: Vec<VerifyBlobRef>,
}

/// Batch request to verify multiple packs.
///
/// Same construction discipline as [`RepackPlanRequest`](crate::RepackPlanRequest): `hash` and
/// `protocol_version` are private and derived together.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyPacksPlanRequest {
    pub packs: Vec<VerifyPackRequest>,
    #[serde(default)]
    hash: HashAlgorithm,
    #[serde(default)]
    protocol_version: u32,
}

impl VerifyPacksPlanRequest {
    pub fn new(packs: Vec<VerifyPackRequest>, hash: HashAlgorithm) -> Self {
        Self {
            packs,
            hash,
            protocol_version: required_protocol_version(hash),
        }
    }

    /// The algorithm the server must recompute pack digests with.
    pub fn hash(&self) -> HashAlgorithm {
        self.hash
    }

    pub fn protocol_version(&self) -> u32 {
        self.protocol_version
    }

    /// See [`RepackPlanRequest::validate_hash_pairing`](crate::RepackPlanRequest::validate_hash_pairing).
    ///
    /// # Errors
    ///
    /// Returns a message when the declared version is too low for the
    /// declared algorithm.
    pub fn validate_hash_pairing(&self) -> Result<(), String> {
        validate_hash_pairing(self.hash, self.protocol_version)
    }
}

/// Result of verifying a single pack file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyPackResult {
    pub pack_key: String,
    pub hash_valid: bool,
    pub header_valid: bool,
    pub blobs_valid: bool,
    pub error: Option<String>,
}

/// Batch response from verify-packs endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyPacksResponse {
    pub results: Vec<VerifyPackResult>,
    /// True when the server stopped early (e.g. byte-volume cap reached).
    /// The client should re-queue unprocessed packs in a subsequent batch.
    #[serde(default)]
    pub truncated: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Serde default round-trip ───────────────────────────────────────

    /// A pre-versioning client sends neither field. It must read back as
    /// "protocol 0, BLAKE2b" — that default is what keeps old clients working.
    #[test]
    fn verify_plan_defaults_without_optional_fields() {
        let json = r#"{"packs":[]}"#;
        let plan: VerifyPacksPlanRequest = serde_json::from_str(json).unwrap();
        assert_eq!(plan.protocol_version(), 0);
        assert_eq!(plan.hash(), HashAlgorithm::Blake2b);
        assert!(plan.packs.is_empty());
    }

    #[test]
    fn verify_plan_round_trip_with_all_fields() {
        let plan = VerifyPacksPlanRequest::new(
            vec![VerifyPackRequest {
                pack_key: "packs/ab/abcd".repeat(5),
                expected_size: 1024,
                expected_blobs: vec![VerifyBlobRef {
                    offset: 13,
                    length: 100,
                }],
            }],
            HashAlgorithm::Blake3,
        );
        let json = serde_json::to_string(&plan).unwrap();
        let deser: VerifyPacksPlanRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(deser.protocol_version(), 2);
        assert_eq!(deser.hash(), HashAlgorithm::Blake3);
        assert_eq!(deser.packs.first().unwrap().expected_size, 1024);
    }

    #[test]
    fn verify_response_defaults_without_truncated() {
        let json = r#"{"results":[]}"#;
        let resp: VerifyPacksResponse = serde_json::from_str(json).unwrap();
        assert!(!resp.truncated);
    }

    #[test]
    fn verify_pack_request_defaults_without_expected_size() {
        let json = r#"{"pack_key":"packs/ab/cc","expected_blobs":[]}"#;
        let req: VerifyPackRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.expected_size, 0);
    }

    /// Released servers enforce these values. A client that raised them
    /// would get 400 from those servers and fall back to client-side
    /// verification without saying so.
    #[test]
    fn verify_packs_caps_are_pinned() {
        assert_eq!(MAX_VERIFY_PACKS, 100);
        assert_eq!(MAX_VERIFY_BYTES, 2 * 1024 * 1024 * 1024);
    }
}
