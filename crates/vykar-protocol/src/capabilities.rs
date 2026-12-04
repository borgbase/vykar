use serde::{Deserialize, Serialize};
use vykar_types::hash::HashAlgorithm;

use crate::keys::V6_KEY_DIRS;

// ── Sized listing (`GET ?list&sized`, `GET ?list&sized&mtime`) ─────────────

/// One entry of a `?list&sized` response. Servers that predate the `sized`
/// parameter ignore it and return plain key strings instead.
///
/// `?list&sized&mtime` adds `mtime_ms` to every entry. The flag is additive:
/// a server that predates it ignores the unknown query parameter and answers
/// as for `?list&sized`, so a client reads a missing `mtime_ms` as "not
/// reported". Without `&mtime` the field is omitted, keeping the
/// `?list&sized` response byte-identical to older servers'.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizedKey {
    pub key: String,
    pub size: u64,
    /// Last modification, ms since the Unix epoch, by the server's clock. Sent
    /// only when the request has `&mtime`; absent from older servers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ms: Option<u64>,
}

// ── Batch object sizes (`POST /<dir>?sizes`) ──────────────────────────────

/// Most keys one `POST /<dir>?sizes` request may name. Clients split larger
/// batches; the server rejects a request above it with 400.
///
/// The request body is a JSON array of full keys, every one below `<dir>/`;
/// the response is a JSON array of the same length and order holding each
/// object's size in bytes, or `null` when it does not exist. A server that
/// predates the endpoint answers 400, which clients treat as "unsupported".
pub const MAX_OBJECT_SIZES_KEYS: usize = 100_000;

// ── Server capabilities (`GET /health`) ────────────────────────────────────

/// The unauthenticated `GET /health` response.
///
/// `protocol_version` and `hashes` are additive: a pre-BLAKE3 server omits
/// both, so the client sees `protocol_version` 0 and an empty `hashes` list,
/// i.e. "blake2b only". That is what makes the `init` pre-flight probe able to
/// tell an old server from a new one without a separate endpoint.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerCapabilities {
    pub status: String,
    pub version: String,
    #[serde(default)]
    pub protocol_version: u32,
    /// Content-digest algorithms the server can verify, by wire name.
    ///
    /// `Vec<String>` rather than `Vec<HashAlgorithm>` deliberately: a *newer*
    /// server may advertise an algorithm this binary has never heard of, and
    /// that must not fail deserialization of the whole response.
    #[serde(default)]
    pub hashes: Vec<String>,
    /// The server accepts pack uploads in parts (`PUT packs/..?upload=..&offset=..&total=..`,
    /// then `POST packs/..?complete&upload=..`), so a client can send one pack
    /// over several connections. Absent on older servers, which a client reads
    /// as "whole-object PUT only".
    #[serde(default)]
    pub pack_parts: bool,
    /// The server serves the segmented index (format v6): it accepts
    /// `index.d/` keys, named by the BLAKE3 of their bytes (checked on every
    /// PUT). Absent on older servers.
    #[serde(default)]
    pub segmented_index: bool,
    /// Top-level key directories the server accepts (its `KNOWN_ROOT_DIRS`).
    /// Strings, like `hashes`, so a newer server's directories do not fail
    /// parsing. Absent on older servers: empty, i.e. only the directories every
    /// server accepted.
    #[serde(default)]
    pub key_dirs: Vec<String>,
    /// The server honours `If-None-Match: *` on PUT (412 when the key exists),
    /// atomically. Absent on older servers, which ignore the header and
    /// overwrite: a client must not send a conditional PUT without it.
    #[serde(default)]
    pub conditional_put: bool,
    /// The server answers `POST /<dir>?sizes` (see [`MAX_OBJECT_SIZES_KEYS`]).
    /// Absent on servers that predate the field; servers since 0.23 have the
    /// endpoint, and a client falls back on a 400 from an older one.
    #[serde(default)]
    pub object_sizes: bool,
    /// The server lists a whole tree in one `GET <prefix>?list&sized`. Absent on
    /// servers that predate the field, which all serve the listing.
    #[serde(default)]
    pub list_tree: bool,
    /// The server runs `POST /?verify-packs`. Absent on servers that predate the
    /// field, which all serve it.
    #[serde(default)]
    pub verify_packs: bool,
    /// The server runs `POST /?repack`. A client repacks server-side only when
    /// this is advertised; older servers omit it and get a client-side repack.
    #[serde(default)]
    pub repack: bool,
    /// The server accepts [`RepackOperationRequest::trailer`](crate::RepackOperationRequest::trailer) (protocol
    /// version 3). Servers that predate it omit the field; a client sends a
    /// trailer only when it is advertised.
    #[serde(default)]
    pub repack_trailer: bool,
    /// The server runs in append-only mode: it refuses overwrites and deletes
    /// per the key-class table ([`KeyClass::append_only_allows`](crate::KeyClass::append_only_allows)), which
    /// includes deletes of `index.d/`, `index.h/` and `packmaps/` keys. A
    /// client skips work the server would refuse. Absent on servers that
    /// predate the field, which reads as `false`: such a server may still be
    /// append-only, so `false` means "not known to be".
    #[serde(default)]
    pub append_only: bool,
}

impl ServerCapabilities {
    /// Whether the server can verify uploads under `algo`.
    ///
    /// BLAKE2b is unconditional: every server that ever existed verifies it,
    /// and the oldest ones advertise nothing at all.
    pub fn supports_hash(&self, algo: HashAlgorithm) -> bool {
        algo == HashAlgorithm::Blake2b || self.hashes.iter().any(|h| h == algo.as_str())
    }

    /// Whether the server accepts keys under `dir` (a [`KNOWN_ROOT_DIRS`](crate::KNOWN_ROOT_DIRS) name).
    pub fn accepts_key_dir(&self, dir: &str) -> bool {
        self.key_dirs.iter().any(|d| d == dir)
    }

    /// Whether the server accepts every key directory of format v6
    /// ([`V6_KEY_DIRS`]). A server that predates them answers 400 to those keys.
    pub fn serves_v6_key_dirs(&self) -> bool {
        V6_KEY_DIRS.iter().all(|d| self.accepts_key_dir(d))
    }
}

// ── Pack part uploads ──────────────────────────────────────────────────────

/// Length of a part-upload token: lowercase hex, chosen by the client per
/// upload attempt (128 random bits).
pub const PART_UPLOAD_TOKEN_LEN: usize = 32;

/// Whether `token` is a well-formed part-upload token. The server builds a
/// file name from it, so anything but [`PART_UPLOAD_TOKEN_LEN`] lowercase hex
/// characters is refused.
pub fn is_valid_upload_token(token: &str) -> bool {
    token.len() == PART_UPLOAD_TOKEN_LEN
        && token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HEAD_DIR;

    #[test]
    fn capabilities_without_conditional_put_read_as_false() {
        let caps: ServerCapabilities =
            serde_json::from_str(r#"{"status":"ok","version":"0.24.0"}"#).unwrap();
        assert!(!caps.conditional_put);
    }

    #[test]
    fn capabilities_without_operation_fields_read_as_false() {
        let caps: ServerCapabilities = serde_json::from_str(
            r#"{"status":"ok","version":"0.24.0","protocol_version":2,"hashes":["blake2b","blake3"]}"#,
        )
        .unwrap();
        assert!(!caps.object_sizes && !caps.list_tree && !caps.verify_packs);
        assert!(!caps.repack && !caps.repack_trailer);
        let caps: ServerCapabilities = serde_json::from_str(
            r#"{"status":"ok","version":"0.25.0","object_sizes":true,"list_tree":true,"verify_packs":true,"repack":true,"repack_trailer":true}"#,
        )
        .unwrap();
        assert!(caps.object_sizes && caps.list_tree && caps.verify_packs);
        assert!(caps.repack && caps.repack_trailer);
    }

    #[test]
    fn sized_key_mtime_is_optional_on_the_wire() {
        let k: SizedKey = serde_json::from_str(r#"{"key":"a","size":3}"#).unwrap();
        assert_eq!(k.mtime_ms, None);
        assert_eq!(
            serde_json::to_string(&k).unwrap(),
            r#"{"key":"a","size":3}"#
        );
        let k: SizedKey =
            serde_json::from_str(r#"{"key":"a","size":3,"mtime_ms":1700000000123}"#).unwrap();
        assert_eq!(k.mtime_ms, Some(1_700_000_000_123));
    }

    // ── Server capabilities / part uploads ────────────────────────────

    #[test]
    fn capabilities_without_pack_parts_default_to_false() {
        let caps: ServerCapabilities =
            serde_json::from_str(r#"{"status":"ok","version":"0.20.0","protocol_version":2}"#)
                .unwrap();
        assert!(!caps.pack_parts);
        let caps: ServerCapabilities = serde_json::from_str(
            r#"{"status":"ok","version":"0.21.0","protocol_version":2,"pack_parts":true}"#,
        )
        .unwrap();
        assert!(caps.pack_parts);
        assert!(!caps.append_only);
        let caps: ServerCapabilities =
            serde_json::from_str(r#"{"status":"ok","version":"0.25.0","append_only":true}"#)
                .unwrap();
        assert!(caps.append_only);
    }

    #[test]
    fn capabilities_without_key_dirs_default_to_empty() {
        let caps: ServerCapabilities =
            serde_json::from_str(r#"{"status":"ok","version":"0.24.0","protocol_version":2}"#)
                .unwrap();
        assert!(caps.key_dirs.is_empty());
        assert!(!caps.serves_v6_key_dirs());
        let caps: ServerCapabilities = serde_json::from_str(
            r#"{"status":"ok","version":"0.25.0","key_dirs":["index.h","packmaps","future"]}"#,
        )
        .unwrap();
        assert!(caps.serves_v6_key_dirs());
        assert!(caps.accepts_key_dir("future"));
        let caps: ServerCapabilities =
            serde_json::from_str(r#"{"status":"ok","version":"0.25.0","key_dirs":["index.h"]}"#)
                .unwrap();
        assert!(caps.accepts_key_dir(HEAD_DIR));
        assert!(!caps.serves_v6_key_dirs());
    }

    #[test]
    fn default_capabilities_are_the_oldest_server() {
        let caps = ServerCapabilities::default();
        assert!(caps.key_dirs.is_empty());
        assert!(!caps.pack_parts && !caps.segmented_index);
        assert!(!caps.object_sizes && !caps.list_tree && !caps.verify_packs);
        assert!(!caps.repack && !caps.repack_trailer);
        assert!(caps.supports_hash(HashAlgorithm::Blake2b));
        assert!(!caps.supports_hash(HashAlgorithm::Blake3));
    }

    #[test]
    fn upload_token_validation() {
        assert!(is_valid_upload_token(&"0123456789abcdef".repeat(2)));
        assert!(!is_valid_upload_token(&"0123456789ABCDEF".repeat(2)));
        assert!(!is_valid_upload_token("abc"));
        assert!(!is_valid_upload_token(&"g".repeat(32)));
        assert!(!is_valid_upload_token(&format!("{}/", "a".repeat(31))));
    }
}
