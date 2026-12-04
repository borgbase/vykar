use vykar_types::hash::HashAlgorithm;

// ── Protocol version ───────────────────────────────────────────────────────

/// Current protocol version. Sent by clients in requests.
///
/// Bumped to 2 by BLAKE3 repositories. A new client talking about a *v2*
/// repository still declares 1, so it keeps working against pre-BLAKE3
/// servers; only BLAKE3 traffic requires the newer server.
///
/// Bumped to 3 by repack plans that carry a pack trailer
/// ([`RepackOperationRequest::trailer`](crate::RepackOperationRequest::trailer)); a plan without one still declares
/// 1 or 2, so it keeps working against older servers.
pub const PROTOCOL_VERSION: u32 = 3;

/// Minimum protocol version the server accepts.
///
/// Bump this when a new version introduces breaking semantic changes
/// that make older request formats unsafe to process.
pub const MIN_PROTOCOL_VERSION: u32 = 1;

/// Validate a request's protocol version. Returns `Err(message)` if incompatible.
///
/// Compatibility contract:
/// - `version == 0` → legacy client (pre-versioning). Accepted while
///   `MIN_PROTOCOL_VERSION == 1`. When a future breaking change bumps MIN to 2,
///   legacy clients are rejected.
/// - `version < MIN_PROTOCOL_VERSION` (and != 0) → client too old, reject
/// - `version > PROTOCOL_VERSION` → client too new, reject
/// - `MIN_PROTOCOL_VERSION <= version <= PROTOCOL_VERSION` → accepted
///
/// # Errors
///
/// Returns a message when `version` is older than [`MIN_PROTOCOL_VERSION`] or
/// newer than [`PROTOCOL_VERSION`].
pub fn check_protocol_version(version: u32) -> Result<(), String> {
    if version == 0 {
        // Legacy client (pre-versioning). Accept while MIN == 1.
        if MIN_PROTOCOL_VERSION > 1 {
            return Err(format!(
                "legacy client (no protocol version); server requires >= {MIN_PROTOCOL_VERSION}"
            ));
        }
        return Ok(());
    }
    if version < MIN_PROTOCOL_VERSION {
        return Err(format!(
            "protocol version {version} too old; server requires >= {MIN_PROTOCOL_VERSION}"
        ));
    }
    if version > PROTOCOL_VERSION {
        return Err(format!(
            "protocol version {version} not supported; server supports <= {PROTOCOL_VERSION}"
        ));
    }
    Ok(())
}

/// The protocol version a request must declare to be safe under `hash`.
///
/// BLAKE3 requires 2 so an old server refuses the request outright. Silently
/// ignoring an unknown `hash` field would be actively dangerous: `verify_packs`
/// would report `hash_valid: false` for *every* pack — a false
/// whole-repository corruption report — and `repack` would write packs at
/// BLAKE2b-named keys, breaking the `pack_id == hash(contents)` invariant.
pub(crate) fn required_protocol_version(hash: HashAlgorithm) -> u32 {
    match hash {
        HashAlgorithm::Blake2b => 1,
        HashAlgorithm::Blake3 => 2,
    }
}

/// Shared by both plan types: a declared algorithm must come with a protocol
/// version high enough to mean it.
pub(crate) fn validate_hash_pairing(
    hash: HashAlgorithm,
    protocol_version: u32,
) -> Result<(), String> {
    let required = required_protocol_version(hash);
    // Version 0 is a pre-versioning client, which `check_protocol_version`
    // accepts as 1 — and which by definition predates BLAKE3, so it can only
    // legitimately pair with the default algorithm.
    let effective = if protocol_version == 0 {
        1
    } else {
        protocol_version
    };
    if effective >= required {
        return Ok(());
    }
    Err(format!(
        "hash {} requires protocol version >= {required}, but the request declared {protocol_version}",
        hash.as_str()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RepackPlanRequest, VerifyPacksPlanRequest};

    // ── hash / protocol_version pairing ────────────────────────────────

    /// The whole point of the private fields: the constructors cannot produce
    /// the dangerous pair, so a caller cannot either.
    #[test]
    fn constructors_pair_hash_with_protocol_version() {
        for (hash, expected) in [(HashAlgorithm::Blake2b, 1u32), (HashAlgorithm::Blake3, 2)] {
            let repack = RepackPlanRequest::new(Vec::new(), hash);
            assert_eq!(repack.hash(), hash);
            assert_eq!(repack.protocol_version(), expected);
            assert!(repack.validate_hash_pairing().is_ok());

            let verify = VerifyPacksPlanRequest::new(Vec::new(), hash);
            assert_eq!(verify.hash(), hash);
            assert_eq!(verify.protocol_version(), expected);
            assert!(verify.validate_hash_pairing().is_ok());
        }
    }

    /// A hand-crafted body can still declare any pair, so the server has to
    /// check it semantically. BLAKE3 at protocol 1 is the dangerous one.
    #[test]
    fn blake3_at_protocol_1_is_rejected() {
        let json = r#"{"operations":[],"hash":"blake3","protocol_version":1}"#;
        let plan: RepackPlanRequest = serde_json::from_str(json).unwrap();
        let err = plan.validate_hash_pairing().unwrap_err();
        assert!(err.contains("requires protocol version >= 2"), "got: {err}");

        let json = r#"{"packs":[],"hash":"blake3","protocol_version":1}"#;
        let plan: VerifyPacksPlanRequest = serde_json::from_str(json).unwrap();
        assert!(plan.validate_hash_pairing().is_err());
    }

    /// A legacy client declares version 0 and no hash at all; that pairing is
    /// fine, and must not be caught by the check above.
    #[test]
    fn legacy_pairing_is_accepted() {
        let json = r#"{"operations":[]}"#;
        let plan: RepackPlanRequest = serde_json::from_str(json).unwrap();
        assert!(plan.validate_hash_pairing().is_ok());
    }

    // ── check_protocol_version ─────────────────────────────────────────

    #[test]
    fn protocol_version_0_legacy_accepted() {
        assert!(check_protocol_version(0).is_ok());
    }

    #[test]
    fn protocol_version_current_accepted() {
        assert!(check_protocol_version(PROTOCOL_VERSION).is_ok());
    }

    #[test]
    fn protocol_version_too_new_rejected() {
        let err = check_protocol_version(PROTOCOL_VERSION + 1).unwrap_err();
        assert!(err.contains("not supported"));
    }

    #[test]
    fn protocol_version_max_rejected() {
        let err = check_protocol_version(u32::MAX).unwrap_err();
        assert!(err.contains("not supported"));
    }
}
