use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use vykar_common::paths;
use vykar_crypto::key::MasterKey;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};
use vykar_types::snapshot_id::SnapshotId;

use super::format::{ObjectType, unpack_object_expect_with_context};
use super::key::build_engine;
use super::{INDEX_OBJECT_CONTEXT, RepoConfig, RepoFormat};

/// Pin file format (one per repository URL).
#[derive(Debug, Serialize, Deserialize)]
struct PinFile {
    version: u32,
    repo_id: String,
    fingerprint: String,
    url: String,
}

/// Domain-separation context for [`compute_fingerprint`].
const FINGERPRINT_CONTEXT: &str = "vykar 2026-11-19 repository identity fingerprint v1";

/// Pin format version. Version 1 used BLAKE2b for both the fingerprint and
/// the file name; those pins live under the old `pin.` prefix and are ignored.
const PIN_FILE_VERSION: u32 = 2;

/// Compute a 32-byte fingerprint from repo identity and key material.
/// `BLAKE3-derive_key(FINGERPRINT_CONTEXT, repo_id || chunk_id_key)`
pub fn compute_fingerprint(repo_id: &[u8], chunk_id_key: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key(FINGERPRINT_CONTEXT);
    hasher.update(repo_id);
    hasher.update(chunk_id_key);
    hasher.finalize().into()
}

/// Derive the pin file path for a given URL.
/// `<cache_base>/vykar/pin3.<BLAKE3(url), all 32 bytes hex-encoded>`
///
/// The `pin3.` prefix keeps these apart from the BLAKE2b `pin.` files of
/// older binaries, so a downgraded binary still finds its own pins.
fn pin_file_path(url: &str, cache_dir: Option<&Path>) -> Option<PathBuf> {
    let base = match cache_dir {
        Some(dir) => Some(dir.to_path_buf()),
        None => paths::cache_dir().map(|d| d.join("vykar")),
    };
    base.map(|b| b.join(format!("pin3.{}", blake3::hash(url.as_bytes()).to_hex())))
}

/// Read the pinned fingerprint for `url` without creating one.
///
/// The read-only counterpart to [`verify_or_pin`], which must **not** be used
/// where a key is merely being *evaluated*: it pins on first use, so calling it
/// with an unproven candidate would turn a key that is about to be rejected
/// into this client's trusted identity.
///
/// Returns `Ok(None)` when no pin exists or the cache directory is
/// unavailable; a pin file that exists but cannot be read or parsed is an
/// error, so a tampered pin fails closed rather than reading as "no pin".
pub(crate) fn pinned_fingerprint(url: &str, cache_dir: Option<&Path>) -> Result<Option<String>> {
    let Some(path) = pin_file_path(url, cache_dir) else {
        return Ok(None);
    };
    match std::fs::read_to_string(&path) {
        Ok(contents) => {
            let pin: PinFile = serde_json::from_str(&contents).map_err(|e| {
                VykarError::Other(format!(
                    "corrupt identity pin file at {}: {e}",
                    path.display()
                ))
            })?;
            Ok(Some(pin.fingerprint))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(VykarError::Other(format!(
            "could not read identity pin file at {}: {e}. \
             Fix the file permissions or remove the pin file to re-establish trust.",
            path.display()
        ))),
    }
}

/// Evidence that a candidate master key is *this* repository's real key.
///
/// Unwrapping a key blob proves only that the passphrase matches that blob. It
/// says nothing about which repository the recovered key belongs to: the
/// wrapped payload carries no repository identifier, so a key from a different
/// repository that happens to share the passphrase unwraps perfectly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyProof {
    /// No pin, and the candidate decrypted repository-authored ciphertext.
    /// Conclusive.
    AuthenticatedData,
    /// The candidate's fingerprint matches this client's existing TOFU pin.
    /// Conclusive for this client; repository data is not consulted.
    PinMatch,
    /// The candidate's fingerprint contradicts an existing pin. Disproof.
    Mismatch,
    /// No pin, and no repository object was decryptable. Not proof.
    Unproven,
}

impl KeyProof {
    /// Whether this is positive proof the candidate is the repository's key.
    pub(crate) fn is_established(self) -> bool {
        matches!(self, Self::AuthenticatedData | Self::PinMatch)
    }
}

/// How many `snapshots/` blobs to try before giving up on data proof.
///
/// Only reached when `index` is missing or undecryptable, and a genuine key
/// succeeds on the first blob it touches — the bound exists so a wrong key
/// against a repository with thousands of snapshots does not turn into
/// thousands of round trips.
const MAX_SNAPSHOT_PROOF_ATTEMPTS: usize = 64;

/// Weigh a candidate master key against evidence outside the key blob itself.
///
/// **The pin is decisive in both directions.** A contradiction is a hard
/// disproof even when the candidate decrypts this repository's own
/// ciphertext: that is precisely the case TOFU exists to catch — the
/// repository at this URL is internally consistent but is not the one this
/// client trusted, whether legitimately re-initialized or replaced wholesale
/// by someone who controls the storage. Data proof establishes *that a key
/// matches this repository's contents*; only the pin establishes *that these
/// contents are the ones you trusted*. Conversely a matching pin is accepted
/// without touching storage: it is the strongest evidence this client has,
/// and the only evidence left when the index head is unreadable.
///
/// Only without a pin is repository data consulted — the latest index head
/// (`index.h/<gen>` for v6, which `init` writes even for an empty
/// repository; the `index` object for v2/v3), then a bounded number of
/// snapshot blobs.
///
/// `url` is optional because [`super::Repo::open`] does not always know
/// it; without it the pin cannot be consulted and only data proof is available.
/// Callers that *can* supply a URL must.
///
/// # Errors
///
/// Only a pin file that exists but cannot be read or parsed is an error;
/// unreadable repository objects count as absent evidence.
pub fn prove_key(
    storage: &dyn StorageBackend,
    repo_config: &RepoConfig,
    format: RepoFormat,
    url: Option<&str>,
    cache_dir: Option<&Path>,
    candidate: &MasterKey,
) -> Result<KeyProof> {
    let pinned = match url {
        Some(url) => pinned_fingerprint(url, cache_dir)?,
        None => None,
    };
    if let Some(pinned) = pinned {
        let candidate_fp = hex::encode(compute_fingerprint(
            &repo_config.id,
            &candidate.chunk_id_key,
        ));
        return Ok(if pinned == candidate_fp {
            KeyProof::PinMatch
        } else {
            KeyProof::Mismatch
        });
    }

    let engine = build_engine(&repo_config.encryption, format, candidate)?;

    if format.is_upgrade_only() {
        // A v2/v3 `index` holds the monolithic index, or the segmented head
        // a development build wrote there.
        if let Ok(Some(blob)) = storage.get("index")
            && [ObjectType::ChunkIndex, ObjectType::IndexHead]
                .into_iter()
                .any(|expected| {
                    unpack_object_expect_with_context(
                        &blob,
                        expected,
                        INDEX_OBJECT_CONTEXT,
                        engine.as_ref(),
                    )
                    .is_ok()
                })
        {
            return Ok(KeyProof::AuthenticatedData);
        }
    } else if let Ok(Some((_, blob))) = super::index_store::fetch_latest_head_bytes(storage)
        && unpack_object_expect_with_context(
            &blob,
            ObjectType::IndexHead,
            super::index_store::HEAD_CONTEXT,
            engine.as_ref(),
        )
        .is_ok()
    {
        return Ok(KeyProof::AuthenticatedData);
    }

    if let Ok(keys) = storage.list("snapshots/") {
        for key in keys.iter().take(MAX_SNAPSHOT_PROOF_ATTEMPTS) {
            let Some(id_hex) = key.strip_prefix("snapshots/") else {
                continue;
            };
            let Ok(snapshot_id) = SnapshotId::from_hex(id_hex) else {
                continue;
            };
            let Ok(Some(blob)) = storage.get(key) else {
                continue;
            };
            if unpack_object_expect_with_context(
                &blob,
                ObjectType::SnapshotMeta,
                snapshot_id.as_bytes(),
                engine.as_ref(),
            )
            .is_ok()
            {
                return Ok(KeyProof::AuthenticatedData);
            }
        }
    }

    Ok(KeyProof::Unproven)
}

/// Verify the repository identity against a locally pinned fingerprint,
/// or create a new pin on first use (TOFU).
///
/// - If no pin file exists: write one (trust on first use).
/// - If pin file exists and fingerprint matches: OK.
/// - If pin file exists and fingerprint differs: error (unless `trust` is true).
/// - If `trust` is true: overwrite any existing pin.
/// - If cache dir is unavailable: warn and skip (don't block the operation).
pub fn verify_or_pin(
    url: &str,
    repo_id: &[u8],
    chunk_id_key: &[u8; 32],
    cache_dir: Option<&Path>,
    trust: bool,
) -> Result<()> {
    let Some(path) = pin_file_path(url, cache_dir) else {
        tracing::warn!("cache directory unavailable; skipping repository identity verification");
        return Ok(());
    };

    let fingerprint = compute_fingerprint(repo_id, chunk_id_key);
    let fp_hex = hex::encode(fingerprint);

    if trust {
        return write_pin(&path, url, repo_id, &fp_hex);
    }

    match std::fs::read_to_string(&path) {
        Ok(contents) => {
            let pin: PinFile = serde_json::from_str(&contents).map_err(|e| {
                VykarError::Other(format!(
                    "corrupt identity pin file at {}: {e}",
                    path.display()
                ))
            })?;
            if pin.fingerprint == fp_hex {
                Ok(())
            } else {
                Err(VykarError::RepositoryMismatch(format!(
                    "expected fingerprint {}… but got {}… for repository at '{}'. \
                     If this is expected (e.g. after re-init), re-run with --trust-repo to re-pin.",
                    &pin.fingerprint[..16],
                    &fp_hex[..16],
                    url,
                )))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // TOFU: first use — pin the current identity.
            write_pin(&path, url, repo_id, &fp_hex)
        }
        Err(e) => Err(VykarError::Other(format!(
            "could not read identity pin file at {}: {e}. \
             Fix the file permissions or remove the pin file to re-establish trust.",
            path.display()
        ))),
    }
}

/// Atomically write a pin file via temp-file + rename.
fn write_pin(path: &Path, url: &str, repo_id: &[u8], fp_hex: &str) -> Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    if let Err(e) = std::fs::create_dir_all(parent) {
        tracing::warn!("could not create cache directory {}: {e}", parent.display());
        return Ok(());
    }

    let pin = PinFile {
        version: PIN_FILE_VERSION,
        repo_id: hex::encode(repo_id),
        fingerprint: fp_hex.to_string(),
        url: url.to_string(),
    };
    let json = serde_json::to_string_pretty(&pin)
        .map_err(|e| VykarError::Other(format!("failed to serialize pin: {e}")))?;

    let mut tmp = match tempfile::NamedTempFile::new_in(parent) {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!("could not create temp file for identity pin: {e}");
            return Ok(());
        }
    };
    if let Err(e) = tmp.write_all(json.as_bytes()) {
        tracing::warn!("could not write identity pin: {e}");
        return Ok(());
    }
    if let Err(e) = tmp.persist(path) {
        tracing::warn!("could not persist identity pin to {}: {e}", path.display());
        return Ok(());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_repo_id() -> Vec<u8> {
        vec![0xAA; 32]
    }

    fn test_chunk_id_key() -> [u8; 32] {
        [0xBB; 32]
    }

    #[test]
    fn fingerprint_deterministic() {
        let a = compute_fingerprint(&test_repo_id(), &test_chunk_id_key());
        let b = compute_fingerprint(&test_repo_id(), &test_chunk_id_key());
        assert_eq!(a, b);
    }

    #[test]
    fn fingerprint_differs_on_repo_id() {
        let a = compute_fingerprint(&[0xAA; 32], &test_chunk_id_key());
        let b = compute_fingerprint(&[0xCC; 32], &test_chunk_id_key());
        assert_ne!(a, b);
    }

    #[test]
    fn fingerprint_differs_on_key() {
        let a = compute_fingerprint(&test_repo_id(), &[0xBB; 32]);
        let b = compute_fingerprint(&test_repo_id(), &[0xDD; 32]);
        assert_ne!(a, b);
    }

    #[test]
    fn first_call_creates_pin() {
        let dir = tempfile::tempdir().unwrap();
        let result = verify_or_pin(
            "file:///tmp/test-repo",
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        );
        assert!(result.is_ok());
        // Verify pin file was created
        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("pin3."))
            .collect();
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn same_fingerprint_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let url = "file:///tmp/test-repo";
        verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        )
        .unwrap();
        let result = verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn different_fingerprint_fails() {
        let dir = tempfile::tempdir().unwrap();
        let url = "file:///tmp/test-repo";
        verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        )
        .unwrap();
        let other_key = [0xDD; 32];
        let result = verify_or_pin(url, &test_repo_id(), &other_key, Some(dir.path()), false);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("identity mismatch"), "got: {err}");
        assert!(err.contains("--trust-repo"), "got: {err}");
    }

    #[test]
    fn trust_overwrites_pin() {
        let dir = tempfile::tempdir().unwrap();
        let url = "file:///tmp/test-repo";
        verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        )
        .unwrap();
        let other_key = [0xDD; 32];
        // With trust=true, the mismatch is accepted and re-pinned
        let result = verify_or_pin(url, &test_repo_id(), &other_key, Some(dir.path()), true);
        assert!(result.is_ok());
        // Subsequent call with new key succeeds
        let result = verify_or_pin(url, &test_repo_id(), &other_key, Some(dir.path()), false);
        assert!(result.is_ok());
    }

    #[test]
    fn missing_cache_dir_degrades_gracefully() {
        let result = verify_or_pin(
            "file:///tmp/test-repo",
            &test_repo_id(),
            &test_chunk_id_key(),
            None::<&Path>,
            false,
        );
        // Should succeed (skip verification) when no cache dir — but only if
        // the platform has no default cache dir. On most dev machines it does,
        // so we just check it doesn't error.
        assert!(result.is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_pin_fails_closed() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let url = "file:///tmp/test-repo";
        // Create a valid pin first
        verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        )
        .unwrap();
        // Find the pin file and make it unreadable
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("pin3.") {
                std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o000))
                    .unwrap();
            }
        }
        // Verification must fail, not silently skip
        let result = verify_or_pin(
            url,
            &test_repo_id(),
            &test_chunk_id_key(),
            Some(dir.path()),
            false,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("could not read"), "got: {err}");
        // Restore permissions so tempdir cleanup works
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("pin3.") {
                std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o644))
                    .unwrap();
            }
        }
    }

    #[test]
    fn different_urls_independent() {
        let dir = tempfile::tempdir().unwrap();
        let key_a = [0xAA; 32];
        let key_b = [0xBB; 32];
        verify_or_pin(
            "s3://bucket-a",
            &test_repo_id(),
            &key_a,
            Some(dir.path()),
            false,
        )
        .unwrap();
        verify_or_pin(
            "s3://bucket-b",
            &test_repo_id(),
            &key_b,
            Some(dir.path()),
            false,
        )
        .unwrap();
        // Both survive independently
        assert!(
            verify_or_pin(
                "s3://bucket-a",
                &test_repo_id(),
                &key_a,
                Some(dir.path()),
                false
            )
            .is_ok()
        );
        assert!(
            verify_or_pin(
                "s3://bucket-b",
                &test_repo_id(),
                &key_b,
                Some(dir.path()),
                false
            )
            .is_ok()
        );
    }
}
