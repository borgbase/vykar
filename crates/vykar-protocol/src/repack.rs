use serde::{Deserialize, Serialize};
use vykar_types::hash::HashAlgorithm;

use crate::pack::{BLOB_LEN_PREFIX_SIZE, PACK_HEADER_SIZE};
use crate::version::{required_protocol_version, validate_hash_pairing};

/// Maximum total output bytes a single server-side repack plan may produce.
/// The server rejects larger plans with 400; the client pre-chunks plans to
/// stay within this so both sides agree on the boundary.
pub const MAX_REPACK_OUTPUT_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

/// The protocol version a repack plan must declare when any of its operations
/// carries a [`RepackOperationRequest::trailer`]. Servers 0.8 through 0.24
/// refuse such a plan by version before reading any operation; older ones
/// never advertise `repack_trailer`, so a client gated on it never sends them
/// one.
pub const REPACK_TRAILER_PROTOCOL_VERSION: u32 = 3;

/// Largest trailer one repack operation may carry. A trailer holds 41 bytes
/// per chunk plus a fixed overhead (architecture.md, "Pack File Format"), so
/// 16 MiB covers the server's [`MAX_KEEP_BLOBS_PER_OP`] kept blobs per
/// operation with room to spare; the hex encoding doubles it on the wire,
/// which keeps one maximal trailer well inside [`MAX_ADMIN_BODY_BYTES`].
///
/// A caller that sends trailers must also bound each plan's JSON size: many
/// trailers can exceed the body limit before the output cap
/// ([`MAX_REPACK_OUTPUT_BYTES`]). [`repack_op_json_bound`] and
/// [`MAX_REPACK_PLAN_JSON_BYTES`] are that bound.
pub const MAX_REPACK_TRAILER_BYTES: u64 = 16 * 1024 * 1024;

/// Most operations one repack plan may hold. The server refuses a larger
/// plan with 400; the client batches below it.
pub const MAX_REPACK_OPS: usize = 10_000;

/// Most kept blobs one repack operation may hold. The server refuses a
/// larger operation with 400; the client repacks such a pack itself.
pub const MAX_KEEP_BLOBS_PER_OP: usize = 200_000;

/// Body limit of the server's admin JSON endpoints (repack, verify-packs).
/// The server enforces it; a client sizes its plans below it.
pub const MAX_ADMIN_BODY_BYTES: u64 = 64 * 1024 * 1024;

/// Room left in a repack plan's body for everything but its operations: the
/// braces and the `hash` and `protocol_version` fields.
pub const REPACK_PLAN_JSON_ENVELOPE: u64 = 4096;

/// What a client may spend on one plan's operations.
pub const MAX_REPACK_PLAN_JSON_BYTES: u64 = MAX_ADMIN_BODY_BYTES - REPACK_PLAN_JSON_ENVELOPE;

// ── Repack wire types ──────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepackBlobRef {
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepackOperationRequest {
    pub source_pack: String,
    pub keep_blobs: Vec<RepackBlobRef>,
    pub delete_after: bool,
    /// Bytes the server appends to this operation's output pack as one more
    /// length-prefixed blob (`[u32 LE len][trailer]`) after the last kept blob.
    /// The server treats them as opaque; their format is the client's (the pack
    /// trailer, architecture.md, "Pack File Format"). The pack ID covers them.
    /// Requires protocol version [`REPACK_TRAILER_PROTOCOL_VERSION`]; send only
    /// to a server that advertises `repack_trailer`. Non-empty, at most
    /// [`MAX_REPACK_TRAILER_BYTES`], and only on an operation that keeps blobs.
    /// JSON: a lowercase hex string; omitted when `None`, so a plan without
    /// trailers serializes exactly as before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "opt_hex")]
    pub trailer: Option<Vec<u8>>,
}

/// `Option<Vec<u8>>` as an optional hex string (JSON has no byte type, and a
/// number array costs ~3.6 bytes per byte).
mod opt_hex {
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(bytes) => s.serialize_str(&hex::encode(bytes)),
            None => s.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|s| hex::decode(s).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// Exact on-disk output size of one repack operation: `PACK_HEADER_SIZE +
/// Σ(BLOB_LEN_PREFIX_SIZE + blob.length)`, plus `BLOB_LEN_PREFIX_SIZE +
/// trailer.len()` when the operation carries
/// a trailer. Delete-only operations (empty `keep_blobs`) produce no
/// pack, so they count as 0. Saturating.
///
/// Shared by the server (plan validation against [`MAX_REPACK_OUTPUT_BYTES`])
/// and the client (pre-chunking plans), so both sides agree by construction.
pub fn repack_op_output_size(op: &RepackOperationRequest) -> u64 {
    if op.keep_blobs.is_empty() {
        return 0;
    }
    let mut total = u64::try_from(PACK_HEADER_SIZE).unwrap_or(u64::MAX);
    for blob in &op.keep_blobs {
        total = total
            .saturating_add(BLOB_LEN_PREFIX_SIZE)
            .saturating_add(blob.length);
    }
    if let Some(t) = &op.trailer {
        total = total
            .saturating_add(BLOB_LEN_PREFIX_SIZE)
            .saturating_add(u64::try_from(t.len()).unwrap_or(u64::MAX));
    }
    total
}

/// JSON bytes the keys, brackets and `delete_after` of one operation take,
/// with the comma separating it from the next.
const REPACK_OP_JSON_FIXED: u64 = 96;
/// JSON bytes of one `{"offset":N,"length":N}` object with its comma, for
/// any two u64 values.
const REPACK_BLOB_JSON_MAX: u64 = 64;
/// Worst-case JSON bytes of one key character (a `\u00XX` escape).
const JSON_ESCAPED_CHAR_MAX: u64 = 6;

/// Upper bound of the JSON bytes `op` adds to a plan's operations array,
/// separating comma included, with its trailer if it carries one. Numbers
/// count as 20 digits and key characters as 6 (worst-case escape), so the
/// bound holds for any value. Saturating.
pub fn repack_op_json_bound(op: &RepackOperationRequest) -> u64 {
    let key = u64::try_from(op.source_pack.len()).unwrap_or(u64::MAX);
    let blobs = u64::try_from(op.keep_blobs.len()).unwrap_or(u64::MAX);
    let trailer = op.trailer.as_ref().map_or(0, |t| {
        repack_trailer_json_len(u64::try_from(t.len()).unwrap_or(u64::MAX))
    });
    REPACK_OP_JSON_FIXED
        .saturating_add(key.saturating_mul(JSON_ESCAPED_CHAR_MAX))
        .saturating_add(blobs.saturating_mul(REPACK_BLOB_JSON_MAX))
        .saturating_add(trailer)
}

/// JSON bytes a trailer of `len` bytes adds to an operation: the
/// `,"trailer":` key and a quoted string of `2 * len` hex digits.
/// Saturating.
pub const fn repack_trailer_json_len(len: u64) -> u64 {
    len.saturating_mul(2).saturating_add(16)
}

/// A server-side repack plan.
///
/// `hash` and `protocol_version` are **private with read-only accessors**, and
/// the only way to build one is [`RepackPlanRequest::new`], which derives the
/// version from the algorithm and from whether any operation carries a
/// trailer. That makes the dangerous pair — BLAKE3 declared
/// at protocol 1 — unrepresentable in Rust.
///
/// `#[non_exhaustive]` would not be a substitute: it blocks external struct
/// literals but leaves `pub` fields assignable, so
/// `r.protocol_version = 1` would still compile.
///
/// Private fields still deserialize normally, so the server side is
/// unaffected — but a hand-crafted JSON body can declare any pair, which is
/// why the server validates the invariant semantically as well.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepackPlanRequest {
    pub operations: Vec<RepackOperationRequest>,
    #[serde(default)]
    hash: HashAlgorithm,
    #[serde(default)]
    protocol_version: u32,
}

impl RepackPlanRequest {
    pub fn new(operations: Vec<RepackOperationRequest>, hash: HashAlgorithm) -> Self {
        let mut protocol_version = required_protocol_version(hash);
        if operations.iter().any(|op| op.trailer.is_some()) {
            protocol_version = protocol_version.max(REPACK_TRAILER_PROTOCOL_VERSION);
        }
        Self {
            operations,
            hash,
            protocol_version,
        }
    }

    /// Whether any operation carries a trailer.
    pub fn has_trailer(&self) -> bool {
        self.operations.iter().any(|op| op.trailer.is_some())
    }

    /// Whether the declared protocol version is high enough for the trailers
    /// the plan carries. `operations` is public, so a trailer added after
    /// [`Self::new`] can leave the version behind; the client checks this
    /// before sending and the server before executing.
    ///
    /// # Errors
    ///
    /// A message when an operation carries a trailer and the declared version
    /// is below [`REPACK_TRAILER_PROTOCOL_VERSION`].
    pub fn validate_trailer_version(&self) -> Result<(), String> {
        if self.has_trailer() && self.protocol_version < REPACK_TRAILER_PROTOCOL_VERSION {
            return Err(format!(
                "a repack trailer requires protocol version >= {REPACK_TRAILER_PROTOCOL_VERSION}, \
                 but the plan declared {}",
                self.protocol_version
            ));
        }
        Ok(())
    }

    /// The algorithm the server must name output packs with.
    pub fn hash(&self) -> HashAlgorithm {
        self.hash
    }

    pub fn protocol_version(&self) -> u32 {
        self.protocol_version
    }

    /// Whether `hash` and `protocol_version` are a pair this binary would have
    /// produced. Only a hand-crafted request body can fail this.
    ///
    /// # Errors
    ///
    /// Returns a message when the declared version is too low for the
    /// declared algorithm.
    pub fn validate_hash_pairing(&self) -> Result<(), String> {
        validate_hash_pairing(self.hash, self.protocol_version)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepackOperationResult {
    pub source_pack: String,
    pub new_pack: Option<String>,
    pub new_offsets: Vec<u64>,
    pub deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepackResultResponse {
    pub completed: Vec<RepackOperationResult>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `repack_op_json_bound` is never below the bytes an operation (with
    /// its separating comma) really takes, and the envelope covers the rest.
    #[test]
    fn repack_op_json_bound_is_an_upper_bound() {
        let keys = [
            format!("packs/ab/{}", "ab".repeat(32)),
            "packs/\"\\\u{1}/x".to_string(),
        ];
        for key in &keys {
            for blobs in [0usize, 1, 1000] {
                for trailer in [None, Some(vec![0xA5; 1]), Some(vec![0xFF; 5000])] {
                    for extreme in [false, true] {
                        let n = if extreme { u64::MAX } else { 13 };
                        let op = RepackOperationRequest {
                            source_pack: key.clone(),
                            keep_blobs: (0..blobs)
                                .map(|_| RepackBlobRef {
                                    offset: n,
                                    length: n,
                                })
                                .collect(),
                            delete_after: extreme,
                            trailer: trailer.clone(),
                        };
                        let json = serde_json::to_vec(&op).unwrap().len() as u64;
                        assert!(
                            json < repack_op_json_bound(&op),
                            "{key:?}/{blobs}/{extreme}: {json} > {}",
                            repack_op_json_bound(&op)
                        );
                    }
                }
            }
        }
        let empty = RepackPlanRequest::new(Vec::new(), HashAlgorithm::Blake3);
        let mut with_trailer = empty.clone();
        with_trailer.protocol_version = REPACK_TRAILER_PROTOCOL_VERSION;
        let envelope = serde_json::to_vec(&with_trailer).unwrap().len() as u64;
        assert!(envelope < REPACK_PLAN_JSON_ENVELOPE, "{envelope}");
    }

    #[test]
    fn repack_plan_defaults_without_protocol_version() {
        let json = r#"{"operations":[]}"#;
        let plan: RepackPlanRequest = serde_json::from_str(json).unwrap();
        assert_eq!(plan.protocol_version(), 0);
        assert_eq!(plan.hash(), HashAlgorithm::Blake2b);
    }

    #[test]
    fn unknown_hash_name_fails_deserialization() {
        // This is what makes the server return 400 for an unknown algorithm:
        // nothing else validates the string.
        let json = r#"{"operations":[],"hash":"blake9","protocol_version":2}"#;
        assert!(serde_json::from_str::<RepackPlanRequest>(json).is_err());
    }

    #[test]
    fn repack_op_output_size_formula() {
        let op = |blobs: Vec<RepackBlobRef>| RepackOperationRequest {
            source_pack: "packs/ab/ab".to_string(),
            keep_blobs: blobs,
            delete_after: true,
            trailer: None,
        };
        // Delete-only ops produce no pack.
        assert_eq!(repack_op_output_size(&op(vec![])), 0);
        // Header + per-blob length prefix + blob bytes.
        let blobs = vec![
            RepackBlobRef {
                offset: 13,
                length: 100,
            },
            RepackBlobRef {
                offset: 117,
                length: 25,
            },
        ];
        assert_eq!(
            repack_op_output_size(&op(blobs)),
            PACK_HEADER_SIZE as u64 + (4 + 100) + (4 + 25)
        );
    }

    // ── repack trailer ─────────────────────────────────────────────────

    const TRAILER_TEST_PACK: &str =
        "packs/ab/ab00000000000000000000000000000000000000000000000000000000000000";

    fn trailer_test_op(trailer: Option<Vec<u8>>) -> RepackOperationRequest {
        RepackOperationRequest {
            source_pack: TRAILER_TEST_PACK.to_string(),
            keep_blobs: vec![RepackBlobRef {
                offset: 13,
                length: 5,
            }],
            delete_after: false,
            trailer,
        }
    }

    /// A plan without trailers is byte-identical to what this binary sent
    /// before the field existed, so it keeps working against old servers.
    #[test]
    fn plan_without_trailer_serializes_as_before() {
        for (hash, name, version) in [
            (HashAlgorithm::Blake3, "blake3", 2),
            (HashAlgorithm::Blake2b, "blake2b", 1),
        ] {
            let plan = RepackPlanRequest::new(vec![trailer_test_op(None)], hash);
            let expected = format!(
                r#"{{"operations":[{{"source_pack":"{TRAILER_TEST_PACK}","keep_blobs":[{{"offset":13,"length":5}}],"delete_after":false}}],"hash":"{name}","protocol_version":{version}}}"#
            );
            assert_eq!(serde_json::to_string(&plan).unwrap(), expected);
        }
    }

    #[test]
    fn old_shape_operation_decodes_without_trailer() {
        let json = format!(
            r#"{{"operations":[{{"source_pack":"{TRAILER_TEST_PACK}","keep_blobs":[{{"offset":13,"length":5}}],"delete_after":false}}],"hash":"blake3","protocol_version":2}}"#
        );
        let plan: RepackPlanRequest = serde_json::from_str(&json).unwrap();
        assert!(plan.operations.first().unwrap().trailer.is_none());
        assert!(!plan.has_trailer());
    }

    #[test]
    fn trailer_round_trips_as_hex() {
        let op = trailer_test_op(Some(vec![0x01, 0xab, 0xff]));
        let json = serde_json::to_string(&op).unwrap();
        assert!(json.ends_with(r#""trailer":"01abff"}"#), "got: {json}");
        let back: RepackOperationRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.trailer, Some(vec![0x01, 0xab, 0xff]));

        let json = format!(
            r#"{{"source_pack":"{TRAILER_TEST_PACK}","keep_blobs":[],"delete_after":false,"trailer":null}}"#
        );
        let back: RepackOperationRequest = serde_json::from_str(&json).unwrap();
        assert!(back.trailer.is_none());
    }

    #[test]
    fn invalid_trailer_hex_fails_deserialization() {
        for bad in ["abc", "zz"] {
            let json = format!(
                r#"{{"source_pack":"{TRAILER_TEST_PACK}","keep_blobs":[],"delete_after":false,"trailer":"{bad}"}}"#
            );
            assert!(
                serde_json::from_str::<RepackOperationRequest>(&json).is_err(),
                "{bad} decoded"
            );
        }
    }

    #[test]
    fn trailer_plan_declares_protocol_3() {
        for hash in [HashAlgorithm::Blake2b, HashAlgorithm::Blake3] {
            let plan = RepackPlanRequest::new(vec![trailer_test_op(Some(b"T".to_vec()))], hash);
            assert_eq!(plan.protocol_version(), REPACK_TRAILER_PROTOCOL_VERSION);
            assert!(plan.has_trailer());
            assert!(plan.validate_trailer_version().is_ok());
            assert!(plan.validate_hash_pairing().is_ok());
        }
    }

    #[test]
    fn trailer_at_protocol_2_is_rejected() {
        let json = format!(
            r#"{{"operations":[{{"source_pack":"{TRAILER_TEST_PACK}","keep_blobs":[{{"offset":13,"length":5}}],"delete_after":false,"trailer":"01"}}],"hash":"blake3","protocol_version":2}}"#
        );
        let plan: RepackPlanRequest = serde_json::from_str(&json).unwrap();
        let err = plan.validate_trailer_version().unwrap_err();
        assert!(err.contains("requires protocol version >= 3"), "got: {err}");

        // `operations` is public: a trailer added after `new` leaves the
        // version behind, and the check catches it.
        let mut plan = RepackPlanRequest::new(vec![trailer_test_op(None)], HashAlgorithm::Blake3);
        plan.operations.first_mut().unwrap().trailer = Some(b"T".to_vec());
        let err = plan.validate_trailer_version().unwrap_err();
        assert!(err.contains("requires protocol version >= 3"), "got: {err}");
    }

    /// Frozen copy of v0.24.0's repack plan types and version check
    /// (`git show v0.24.0:crates/vykar-protocol/src/lib.rs`). Never update it:
    /// it stands for the released server.
    mod v0_24 {
        use serde::Deserialize;
        use vykar_types::hash::HashAlgorithm;

        pub const PROTOCOL_VERSION: u32 = 2;

        #[derive(Debug, Deserialize)]
        pub struct RepackBlobRef {
            #[allow(dead_code)]
            pub offset: u64,
            #[allow(dead_code)]
            pub length: u64,
        }

        #[derive(Debug, Deserialize)]
        pub struct RepackOperationRequest {
            #[allow(dead_code)]
            pub source_pack: String,
            pub keep_blobs: Vec<RepackBlobRef>,
            #[allow(dead_code)]
            pub delete_after: bool,
        }

        #[derive(Debug, Deserialize)]
        pub struct RepackPlanRequest {
            pub operations: Vec<RepackOperationRequest>,
            #[serde(default)]
            #[allow(dead_code)]
            pub hash: HashAlgorithm,
            #[serde(default)]
            pub protocol_version: u32,
        }

        /// The comparison of 0.24's `check_protocol_version` for a version > 0.
        pub fn check_protocol_version(version: u32) -> Result<(), String> {
            if version > PROTOCOL_VERSION {
                return Err(format!(
                    "protocol version {version} not supported; server supports <= {PROTOCOL_VERSION}"
                ));
            }
            Ok(())
        }
    }

    /// A 0.24 server ignores the unknown `trailer` field (so the capability
    /// gate alone would let a trailer be dropped silently), but it checks the
    /// declared version first and refuses the plan by version.
    #[test]
    fn a_0_24_server_refuses_a_trailer_plan_by_version() {
        let plan = RepackPlanRequest::new(
            vec![trailer_test_op(Some(b"TRAILER".to_vec()))],
            HashAlgorithm::Blake3,
        );
        let json = serde_json::to_string(&plan).unwrap();
        let old: v0_24::RepackPlanRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(old.operations.first().unwrap().keep_blobs.len(), 1);
        assert_eq!(old.protocol_version, 3);
        let err = v0_24::check_protocol_version(old.protocol_version).unwrap_err();
        assert!(
            err.contains("protocol version 3 not supported"),
            "got: {err}"
        );
    }

    #[test]
    fn repack_op_output_size_counts_the_trailer() {
        let op = trailer_test_op(Some(b"abc".to_vec()));
        assert_eq!(
            repack_op_output_size(&op),
            PACK_HEADER_SIZE as u64 + (4 + 5) + (4 + 3)
        );
        let delete_only = RepackOperationRequest {
            keep_blobs: Vec::new(),
            delete_after: true,
            ..op
        };
        assert_eq!(repack_op_output_size(&delete_only), 0);
    }
}
