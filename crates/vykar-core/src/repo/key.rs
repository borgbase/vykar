//! Loading the repository key from its two stored copies.
//!
//! This is the single place `keys/repokey` and `keys/repokey.2` are read, so
//! the corroboration between copies, the corruption diagnosis, divergence
//! resolution and the backfill of a missing copy all live here — for
//! `Repo::open` and for `vykar key export`, which works on raw storage.

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use super::identity::{self, KeyProof};
use super::{EncryptionMode, KEY_PRIMARY, KEY_SECONDARY, KeyCopyState, RepoConfig, RepoFormat};
use vykar_crypto::key::{KeyBlobDefect, MasterKey};
use vykar_crypto::{self as crypto, CryptoEngine};
use vykar_storage::StorageBackend;
use vykar_types::chunk_id::ChunkHasher;
use vykar_types::error::{Result, VykarError};
use zeroize::Zeroizing;

/// Build the crypto engine for an encrypted repository from its master key.
///
/// # Errors
///
/// `EncryptionMode::None` is an error ([`super::UNENCRYPTED_REPOSITORY_REFUSAL`]);
/// it is refused by `validate` and `init` before this.
pub(super) fn build_engine(
    mode: &EncryptionMode,
    format: RepoFormat,
    key: &MasterKey,
) -> Result<Arc<dyn CryptoEngine>> {
    let hasher = ChunkHasher::new(format.chunk_hash(), key.chunk_id_key);
    match mode {
        EncryptionMode::None => Err(VykarError::Other(
            super::UNENCRYPTED_REPOSITORY_REFUSAL.into(),
        )),
        EncryptionMode::Aes256Gcm => Ok(Arc::new(crypto::aes_gcm::Aes256GcmEngine::new(
            &key.encryption_key,
            hasher,
        ))),
        EncryptionMode::Chacha20Poly1305 => Ok(Arc::new(
            crypto::chacha20_poly1305::ChaCha20Poly1305Engine::new(&key.encryption_key, hasher),
        )),
    }
}

/// The key the loader settled on.
pub struct LoadedKey {
    pub master_key: MasterKey,
    /// The stored bytes that unwrapped. `check` compares storage against these
    /// instead of unwrapping again, which would cost a second Argon2id
    /// derivation and need the passphrase threaded into the scan.
    pub blob: Vec<u8>,
    /// What the two copies looked like.
    pub copies: KeyCopyState,
}

/// Everything the loader needs beyond the storage backend itself.
pub(super) struct KeyProofCtx<'a> {
    pub(super) repo_config: &'a RepoConfig,
    pub(super) format: RepoFormat,
    /// Repository URL, when the caller knows it. Without it the identity pin
    /// cannot be consulted and only data proof is available.
    pub(super) url: Option<&'a str>,
    pub(super) cache_dir: Option<&'a Path>,
    /// Keys already unwrapped in this backup run. None: always derive.
    pub(super) key_memo: Option<&'a KeyMemo>,
}

/// Why one key copy could not be unwrapped.
enum CopyFault {
    /// Unambiguous damage, detectable without the passphrase.
    Corrupt(KeyBlobDefect),
    /// Well-formed but did not authenticate. Wrong passphrase or damage
    /// inside the AEAD payload — indistinguishable from the blob alone.
    Ambiguous,
}

impl std::fmt::Display for CopyFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Corrupt(defect) => write!(f, "{defect}"),
            Self::Ambiguous => write!(f, "did not authenticate"),
        }
    }
}

/// Most distinct key blobs one run remembers: the primary copy and a
/// divergent secondary. Allocated up front so entries never move (a
/// reallocation would leave unzeroized copies of the keys behind).
const KEY_MEMO_CAPACITY: usize = 2;

/// Repository keys already unwrapped during one backup run, so the opens
/// of later sources skip the Argon2id derivation.
///
/// An entry matches only the exact stored bytes and the exact passphrase it
/// was unwrapped from, so a hit returns the key a successful derivation
/// would return. Only the derivation is skipped: every open still reads,
/// screens, corroborates and backfills both copies, and the caller still
/// checks the identity pin. Only successful unwraps are remembered. A
/// handle: clones share the entries, which are zeroized when the last clone
/// is dropped.
#[derive(Clone)]
pub(crate) struct KeyMemo {
    entries: Arc<Mutex<Vec<KeyMemoEntry>>>,
}

struct KeyMemoEntry {
    /// The exact stored bytes that unwrapped (ciphertext; not secret).
    blob: Vec<u8>,
    passphrase: Zeroizing<String>,
    key: MasterKey,
}

impl KeyMemoEntry {
    fn matches(&self, blob: &[u8], passphrase: &str) -> bool {
        // Plain comparison: both passphrases are this run's own
        // (`run_backup_sources` takes one for all sources), so no input is
        // attacker-chosen and there is no timing oracle.
        self.blob == blob && self.passphrase.as_str() == passphrase
    }
}

impl KeyMemo {
    pub(crate) fn new() -> Self {
        Self {
            entries: Arc::new(Mutex::new(Vec::with_capacity(KEY_MEMO_CAPACITY))),
        }
    }

    /// The key an earlier unwrap of exactly these bytes under exactly this
    /// passphrase produced.
    fn lookup(&self, blob: &[u8], passphrase: &str) -> Option<MasterKey> {
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries
            .iter()
            .find(|e| e.matches(blob, passphrase))
            .map(|e| MasterKey {
                encryption_key: e.key.encryption_key,
                chunk_id_key: e.key.chunk_id_key,
            })
    }

    /// Remember a successful unwrap. Stores nothing when full or when the
    /// entry is already there.
    fn remember(&self, blob: &[u8], passphrase: &str, key: &MasterKey) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if entries.len() >= KEY_MEMO_CAPACITY || entries.iter().any(|e| e.matches(blob, passphrase))
        {
            return;
        }
        entries.push(KeyMemoEntry {
            blob: blob.to_vec(),
            passphrase: Zeroizing::new(passphrase.to_owned()),
            key: MasterKey {
                encryption_key: key.encryption_key,
                chunk_id_key: key.chunk_id_key,
            },
        });
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl Default for KeyMemo {
    fn default() -> Self {
        Self::new()
    }
}

/// Never prints key material, passphrases or blobs.
impl std::fmt::Debug for KeyMemo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyMemo").finish_non_exhaustive()
    }
}

#[cfg(test)]
thread_local! {
    /// Argon2id unwraps attempted by the key loader on this thread.
    static KEY_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Argon2id unwraps the key loader attempted on this thread so far,
/// failed ones included (tests).
#[cfg(test)]
pub(crate) fn key_derivations() -> usize {
    KEY_DERIVATIONS.with(std::cell::Cell::get)
}

/// Decode and unwrap one key copy.
///
/// The inner result classifies the *copy*: `Corrupt` only from the structural
/// screen, `Ambiguous` only from an authentication failure. Anything else out
/// of `from_encrypted` — a derivation failure on parameters that already
/// passed the screen — is an internal fault, not damaged storage, and is
/// propagated unchanged as the outer error rather than guessed at.
///
/// A hit in `memo` skips only the derivation. The screen still runs first,
/// so a corrupt copy is classified as before. Failed unwraps are never
/// remembered.
fn unwrap_copy(
    bytes: &[u8],
    passphrase: &str,
    memo: Option<&KeyMemo>,
) -> Result<std::result::Result<MasterKey, CopyFault>> {
    let encrypted = match vykar_crypto::key::inspect_key_blob(bytes) {
        Ok(encrypted) => encrypted,
        Err(defect) => return Ok(Err(CopyFault::Corrupt(defect))),
    };
    if let Some(key) = memo.and_then(|m| m.lookup(bytes, passphrase)) {
        tracing::debug!("repository key reused from an earlier open in this run");
        return Ok(Ok(key));
    }
    #[cfg(test)]
    KEY_DERIVATIONS.with(|c| c.set(c.get() + 1));
    match MasterKey::from_encrypted(&encrypted, passphrase) {
        Ok(key) => {
            if let Some(memo) = memo {
                memo.remember(bytes, passphrase, &key);
            }
            Ok(Ok(key))
        }
        Err(VykarError::DecryptionFailed) => Ok(Err(CopyFault::Ambiguous)),
        Err(other) => Err(other),
    }
}

/// What a single key object looks like on storage right now.
enum CopyRead {
    Present(Vec<u8>),
    Absent,
    /// The object could not be read — EIO, a permission failure, a transient
    /// backend error. **Not the same as absent**: something may well be there,
    /// so it must never be treated as missing and never silently overwritten.
    Unreadable(VykarError),
}

impl CopyRead {
    fn from_get(got: Result<Option<Vec<u8>>>) -> Self {
        match got {
            Ok(Some(bytes)) => Self::Present(bytes),
            Ok(None) => Self::Absent,
            Err(e) => Self::Unreadable(e),
        }
    }
}

/// Both key copies as GET returned them, fetched by a caller that overlaps
/// the reads with others (`Repo::open` reads them beside `config`).
pub(super) struct KeyCopies {
    primary: CopyRead,
    secondary: CopyRead,
}

impl KeyCopies {
    /// From the results of GET [`KEY_PRIMARY`] and GET [`KEY_SECONDARY`].
    pub(super) fn from_gets(
        primary: Result<Option<Vec<u8>>>,
        secondary: Result<Option<Vec<u8>>>,
    ) -> Self {
        Self {
            primary: CopyRead::from_get(primary),
            secondary: CopyRead::from_get(secondary),
        }
    }
}

fn require_passphrase(passphrase: Option<&str>) -> Result<&str> {
    passphrase
        .ok_or_else(|| VykarError::Config("passphrase required for encrypted repository".into()))
}

/// Select and unwrap the repository key from **raw storage**, without opening
/// the repository.
///
/// Exactly the selection `Repo::open` performs — divergence resolution,
/// the proof requirement, the corruption diagnosis — so a caller working on raw
/// storage cannot end up holding a copy the open path would have rejected.
/// `vykar key export` uses this: picking "the first copy that unwraps" would
/// happily export a planted foreign key while the genuine one sat in the other
/// copy, producing a recovery backup that cannot restore anything.
///
/// Never writes: no backfill, no repair. Identity verification against the
/// local pin is the caller's to run, the same way the open path runs it.
///
/// # Errors
///
/// A missing passphrase, no usable copy, a copy that does not unwrap, or a
/// divergence that cannot be resolved — the same failures `Repo::open`
/// reports.
pub fn select_repository_key(
    storage: &dyn StorageBackend,
    passphrase: Option<&str>,
    repo_config: &RepoConfig,
    format: RepoFormat,
    url: Option<&str>,
    cache_dir: Option<&Path>,
) -> Result<LoadedKey> {
    let ctx = KeyProofCtx {
        repo_config,
        format,
        url,
        cache_dir,
        key_memo: None,
    };
    load_master_key(storage, passphrase, &ctx, false)
}

/// Fetch, corroborate and unwrap the repository key.
///
/// Both objects are read and classified **independently**. Propagating the
/// first read error would let an I/O failure on one object defeat the very
/// redundancy the second copy exists to provide.
///
/// `backfill` allows writing a copy that is genuinely *absent* back from the
/// present one. Best effort and never fatal. It runs before the caller's
/// identity check, which is acceptable because it only ever copies a blob
/// that is already present into an empty slot — a substituted repository
/// gains nothing it did not already hold.
pub(super) fn load_master_key(
    storage: &dyn StorageBackend,
    passphrase: Option<&str>,
    ctx: &KeyProofCtx,
    backfill: bool,
) -> Result<LoadedKey> {
    let copies = KeyCopies::from_gets(storage.get(KEY_PRIMARY), storage.get(KEY_SECONDARY));
    load_master_key_with(storage, passphrase, ctx, backfill, copies)
}

/// [`load_master_key`] on copies the caller already fetched. `storage` is
/// still used for the proof reads and the backfill.
pub(super) fn load_master_key_with(
    storage: &dyn StorageBackend,
    passphrase: Option<&str>,
    ctx: &KeyProofCtx,
    backfill: bool,
    copies: KeyCopies,
) -> Result<LoadedKey> {
    match (copies.primary, copies.secondary) {
        (CopyRead::Present(a), CopyRead::Present(b)) => {
            let pass = require_passphrase(passphrase)?;
            if a != b {
                return resolve_divergent(storage, ctx, pass, a, b);
            }
            // The copies corroborate each other.
            match unwrap_copy(&a, pass, ctx.key_memo)? {
                Ok(master_key) => Ok(LoadedKey {
                    master_key,
                    blob: a,
                    copies: KeyCopyState::Matched,
                }),
                Err(fault) => Err(matched_copies_error(&fault)),
            }
        }

        // One copy present, the other genuinely absent: a legacy repository,
        // or a backfill that never landed. Writing it back overwrites nothing.
        (CopyRead::Present(bytes), CopyRead::Absent) => load_single_copy(
            storage,
            passphrase,
            bytes,
            KEY_PRIMARY,
            OtherCopy::Absent,
            backfill,
            ctx.key_memo,
        ),
        (CopyRead::Absent, CopyRead::Present(bytes)) => {
            tracing::warn!(
                "{KEY_PRIMARY} is missing; opening from the redundant copy {KEY_SECONDARY}"
            );
            load_single_copy(
                storage,
                passphrase,
                bytes,
                KEY_SECONDARY,
                OtherCopy::Absent,
                backfill,
                ctx.key_memo,
            )
        }

        // One copy present, the other unreadable. Open off the survivor, but
        // never write over the unreadable object: it may be perfectly intact
        // and merely unreachable right now.
        (CopyRead::Present(bytes), CopyRead::Unreadable(e)) => {
            tracing::warn!("{KEY_SECONDARY} could not be read ({e}); opening from {KEY_PRIMARY}");
            load_single_copy(
                storage,
                passphrase,
                bytes,
                KEY_PRIMARY,
                OtherCopy::Unreadable,
                backfill,
                ctx.key_memo,
            )
        }
        (CopyRead::Unreadable(e), CopyRead::Present(bytes)) => {
            tracing::warn!("{KEY_PRIMARY} could not be read ({e}); opening from {KEY_SECONDARY}");
            load_single_copy(
                storage,
                passphrase,
                bytes,
                KEY_SECONDARY,
                OtherCopy::Unreadable,
                backfill,
                ctx.key_memo,
            )
        }

        (CopyRead::Absent, CopyRead::Absent) => Err(missing_key_error()),

        // Nothing usable, and at least one read failed: say so rather than
        // claiming the key is gone.
        (CopyRead::Unreadable(e), _) | (_, CopyRead::Unreadable(e)) => {
            Err(VykarError::Other(format!(
                "could not read the repository key: {e}. Neither {KEY_PRIMARY} nor \
                 {KEY_SECONDARY} could be fetched; fix access to the repository and retry."
            )))
        }
    }
}

/// Why the other copy could not be used. Decides both whether a backfill is
/// permitted and how a failure of the present copy is described: an absent
/// copy is gone, an unreadable one may come back once access is fixed.
#[derive(Clone, Copy)]
enum OtherCopy {
    Absent,
    Unreadable,
}

/// Open from the only usable copy.
///
/// No `prove_key` here, deliberately: there is no rival candidate to weigh
/// this one against, and the caller's identity check covers the rest — the
/// same as the matched two-copy case.
fn load_single_copy(
    storage: &dyn StorageBackend,
    passphrase: Option<&str>,
    bytes: Vec<u8>,
    present: &'static str,
    other: OtherCopy,
    backfill: bool,
    memo: Option<&KeyMemo>,
) -> Result<LoadedKey> {
    let missing = if present == KEY_PRIMARY {
        KEY_SECONDARY
    } else {
        KEY_PRIMARY
    };
    let pass = require_passphrase(passphrase)?;
    let master_key = match unwrap_copy(&bytes, pass, memo)? {
        Ok(key) => key,
        Err(fault) => return Err(single_copy_error(present, missing, other, &fault)),
    };
    // Only an *absent* copy is ever written: an unreadable object may be
    // perfectly intact.
    if backfill && matches!(other, OtherCopy::Absent) {
        // No compare-and-swap needed: any racing opener writes byte-identical
        // content, so last-write-wins is a no-op.
        match storage.put(missing, &bytes) {
            Ok(()) => tracing::debug!("wrote missing repository key copy {missing}"),
            Err(e) => tracing::warn!(
                "{missing} is missing and could not be written back ({e}); \
                 run `vykar check --repair` once the repository is writable"
            ),
        }
    }
    Ok(LoadedKey {
        master_key,
        blob: bytes,
        copies: KeyCopyState::OneMissing { missing },
    })
}

/// Resolve two key copies that differ byte-for-byte.
///
/// Both are unwrapped before anything is decided: "first success wins" is
/// wrong, because two divergent blobs can each unwrap under the same
/// passphrase — independent wraps of the same key, or a foreign key that
/// happens to share the passphrase.
///
/// A divergent candidate is accepted only on **positive** proof. The copies
/// disagree, so accepting an uncorroborated one would let a planted key win
/// purely by being the one that happened to unwrap — and `check --repair`
/// would then rewrite the genuine copy from it, which cannot be undone.
/// Absence of evidence is only tolerable where there is no rival candidate.
fn resolve_divergent(
    storage: &dyn StorageBackend,
    ctx: &KeyProofCtx,
    pass: &str,
    a: Vec<u8>,
    b: Vec<u8>,
) -> Result<LoadedKey> {
    let key_a = unwrap_copy(&a, pass, ctx.key_memo)?;
    let key_b = unwrap_copy(&b, pass, ctx.key_memo)?;

    let pick = |master_key: MasterKey, blob: Vec<u8>, good: &'static str, bad: &'static str| {
        tracing::warn!("{bad} disagrees with {good}; run `vykar check --repair` to rewrite it");
        LoadedKey {
            master_key,
            blob,
            copies: KeyCopyState::Divergent { good, bad },
        }
    };

    match (key_a, key_b) {
        (Err(fault_a), Err(fault_b)) => Err(both_copies_failed_error(&fault_a, &fault_b)),

        (Ok(key), Err(_)) => {
            require_proof(storage, ctx, &key, KEY_PRIMARY, KEY_SECONDARY)?;
            Ok(pick(key, a, KEY_PRIMARY, KEY_SECONDARY))
        }
        (Err(_), Ok(key)) => {
            require_proof(storage, ctx, &key, KEY_SECONDARY, KEY_PRIMARY)?;
            Ok(pick(key, b, KEY_SECONDARY, KEY_PRIMARY))
        }

        (Ok(key_a), Ok(key_b)) => {
            // Independent wraps of one key: different salt and nonce, same
            // material. There is no rival candidate, so no proof is required;
            // canonicalize on the primary.
            if key_a.ct_eq(&key_b) {
                return Ok(pick(key_a, a, KEY_PRIMARY, KEY_SECONDARY));
            }

            // Different key material: at most one is genuine.
            let proof_a = prove(storage, ctx, &key_a)?;
            let proof_b = prove(storage, ctx, &key_b)?;
            match (proof_a.is_established(), proof_b.is_established()) {
                (true, false) => Ok(pick(key_a, a, KEY_PRIMARY, KEY_SECONDARY)),
                (false, true) => Ok(pick(key_b, b, KEY_SECONDARY, KEY_PRIMARY)),
                // A pin exists and contradicts both: a stale pin, not an
                // unresolvable repository. `--trust-repo` is the remedy.
                (false, false)
                    if proof_a == KeyProof::Mismatch || proof_b == KeyProof::Mismatch =>
                {
                    Err(pin_mismatch_error(
                        &format!("neither {KEY_PRIMARY} nor {KEY_SECONDARY} belongs to"),
                        ctx.url,
                    ))
                }
                // Neither established, or both — no basis to choose.
                _ => Err(VykarError::Other(format!(
                    "{KEY_PRIMARY} and {KEY_SECONDARY} hold different repository keys and \
                     neither can be established as this repository's. Refusing to guess; \
                     restore the correct key with `vykar key import <file>`."
                ))),
            }
        }
    }
}

fn prove(
    storage: &dyn StorageBackend,
    ctx: &KeyProofCtx,
    candidate: &MasterKey,
) -> Result<KeyProof> {
    identity::prove_key(
        storage,
        ctx.repo_config,
        ctx.format,
        ctx.url,
        ctx.cache_dir,
        candidate,
    )
}

/// Accept the sole unwrapping divergent candidate only on positive proof.
fn require_proof(
    storage: &dyn StorageBackend,
    ctx: &KeyProofCtx,
    candidate: &MasterKey,
    good: &str,
    other: &str,
) -> Result<()> {
    match prove(storage, ctx, candidate)? {
        KeyProof::AuthenticatedData | KeyProof::PinMatch => Ok(()),
        KeyProof::Mismatch => Err(pin_mismatch_error(
            &format!("the key in {good} does not belong to"),
            ctx.url,
        )),
        KeyProof::Unproven => Err(VykarError::Other(format!(
            "{good} and {other} disagree, and {good} cannot be established as this \
             repository's key: no repository object could be decrypted with it and no \
             identity pin resolves it. Refusing to guess; restore the correct key with \
             `vykar key import <file>`."
        ))),
    }
}

// ---------------------------------------------------------------------------
// Error constructors
// ---------------------------------------------------------------------------

/// `clause` is the subject and verb, e.g. "the key in keys/repokey does not
/// belong to"; the constructor supplies the object and the remedy.
fn pin_mismatch_error(clause: &str, url: Option<&str>) -> VykarError {
    VykarError::RepositoryMismatch(format!(
        "{clause} the repository this client pinned for '{}'. If this is expected \
         (after a re-init or a deliberate key import), re-run with --trust-repo.",
        url.unwrap_or("this repository"),
    ))
}

fn missing_key_error() -> VykarError {
    VykarError::Other(format!(
        "the repository key is missing: neither {KEY_PRIMARY} nor {KEY_SECONDARY} exists, \
         and the master key cannot be derived from the passphrase. Restore it with \
         `vykar key import <file>` from a `vykar key export` backup."
    ))
}

/// The only readable copy failed. Absence and unreadability of the other copy
/// get different remedies: a gone copy points at `key import`, an unreadable
/// one at fixing access first, since it may hold the key intact.
fn single_copy_error(
    present: &str,
    missing: &str,
    other: OtherCopy,
    fault: &CopyFault,
) -> VykarError {
    match (fault, other) {
        (CopyFault::Corrupt(defect), OtherCopy::Absent) => VykarError::Other(format!(
            "{present} is corrupt ({defect}) and no other copy exists. Restore the key \
             with `vykar key import <file>` from a `vykar key export` backup."
        )),
        (CopyFault::Corrupt(defect), OtherCopy::Unreadable) => VykarError::Other(format!(
            "{present} is corrupt ({defect}) and the other copy, {missing}, could not be \
             read. Fix access to {missing} first; if it is damaged too, restore the key \
             with `vykar key import <file>`."
        )),
        (CopyFault::Ambiguous, OtherCopy::Absent) => {
            VykarError::RepositoryKeyUnwrapFailed(format!(
                "could not unwrap the repository key from {present}: wrong passphrase, or \
                 the stored key is damaged. It is the only copy, so there is nothing to \
                 weigh it against."
            ))
        }
        (CopyFault::Ambiguous, OtherCopy::Unreadable) => {
            VykarError::RepositoryKeyUnwrapFailed(format!(
                "could not unwrap the repository key from {present}: wrong passphrase, or \
                 the stored key is damaged. The other copy, {missing}, could not be read, so \
                 there is nothing to weigh it against; fixing access to it may settle this."
            ))
        }
    }
}

/// The headline case: two byte-identical, well-formed copies that still fail
/// to unwrap.
///
/// **Deliberately hedged.** Two matching copies are strong evidence, not
/// proof: on a CoW or deduplicating filesystem, or after `cp --reflink`, the
/// two objects can share physical extents, so one bad block corrupts both
/// identically. Do not strengthen this wording into a claim that the bytes
/// are intact.
fn matched_copies_error(fault: &CopyFault) -> VykarError {
    match fault {
        CopyFault::Corrupt(defect) => VykarError::Other(format!(
            "both repository key copies are corrupt in the same way ({defect}); \
             {KEY_PRIMARY} and {KEY_SECONDARY} are byte-identical. Restore the key with \
             `vykar key import <file>`."
        )),
        CopyFault::Ambiguous => VykarError::RepositoryKeyUnwrapFailed(format!(
            "could not unwrap the repository key: likely incorrect passphrase; both key \
             copies match ({KEY_PRIMARY} and {KEY_SECONDARY} are byte-identical and \
             well-formed). Two matching copies are strong evidence, not certainty: a shared \
             extent on a copy-on-write filesystem can corrupt both identically."
        )),
    }
}

/// Neither divergent copy unwrapped.
///
/// Typed as a passphrase failure **only** when a wrong passphrase is still a
/// live explanation. Two proven structural defects cannot be, and calling
/// them one would send the GUI round a retry loop that cannot succeed.
fn both_copies_failed_error(fault_a: &CopyFault, fault_b: &CopyFault) -> VykarError {
    let detail = format!("{KEY_PRIMARY} ({fault_a}); {KEY_SECONDARY} ({fault_b})");
    if matches!(fault_a, CopyFault::Corrupt(_)) && matches!(fault_b, CopyFault::Corrupt(_)) {
        return VykarError::Other(format!(
            "both repository key copies are corrupt, in different ways: {detail}. Restore \
             the key with `vykar key import <file>`."
        ));
    }
    VykarError::RepositoryKeyUnwrapFailed(format!(
        "could not unwrap the repository key from either copy, and the two disagree: \
         {detail}. The passphrase may be wrong, or both copies damaged; restore the key \
         with `vykar key import <file>` if it is the latter."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::{ChunkerParams, OpenOptions, Repo};
    use crate::testing::TEST_PASSPHRASE;
    use crate::testutil::MemoryBackend;
    use vykar_crypto::key::EncryptedKey;

    fn new_repo() -> Arc<dyn StorageBackend> {
        crate::testutil::init_test_environment();
        let inner: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        Repo::init(
            Box::new(Arc::clone(&inner)),
            EncryptionMode::Aes256Gcm,
            ChunkerParams::default(),
            Some(TEST_PASSPHRASE),
            None,
            None,
        )
        .unwrap();
        inner
    }

    fn open(inner: &Arc<dyn StorageBackend>, pass: &str, memo: Option<&KeyMemo>) -> Result<Repo> {
        let opts = match memo {
            Some(memo) => OpenOptions::new().key_memo(memo.clone()),
            None => OpenOptions::new(),
        };
        Repo::open(Box::new(Arc::clone(inner)), Some(pass), None, opts)
    }

    /// Open and return the result with the number of derivations it cost.
    fn counted(
        inner: &Arc<dyn StorageBackend>,
        pass: &str,
        memo: Option<&KeyMemo>,
    ) -> (Result<Repo>, usize) {
        let before = key_derivations();
        let result = open(inner, pass, memo);
        (result, key_derivations() - before)
    }

    /// The stored key, wrapped again under `new_pass` (fresh salt, so
    /// different bytes).
    fn rewrap(inner: &Arc<dyn StorageBackend>, old_pass: &str, new_pass: &str) -> Vec<u8> {
        let blob = inner.get(KEY_PRIMARY).unwrap().unwrap();
        let encrypted: EncryptedKey = rmp_serde::from_slice(&blob).unwrap();
        let key = MasterKey::from_encrypted(&encrypted, old_pass).unwrap();
        let rewrapped = key.to_encrypted_with_kdf(new_pass, 1, 8, 1).unwrap();
        let bytes = rmp_serde::to_vec(&rewrapped).unwrap();
        assert_ne!(bytes, blob);
        bytes
    }

    fn put_both(inner: &Arc<dyn StorageBackend>, bytes: &[u8]) {
        inner.put(KEY_PRIMARY, bytes).unwrap();
        inner.put(KEY_SECONDARY, bytes).unwrap();
    }

    fn assert_unwrap_failed(result: Result<Repo>) {
        match result {
            Err(VykarError::RepositoryKeyUnwrapFailed(_)) => {}
            Err(other) => panic!("expected RepositoryKeyUnwrapFailed, got {other:?}"),
            Ok(_) => panic!("expected RepositoryKeyUnwrapFailed, the open succeeded"),
        }
    }

    #[test]
    fn memo_derives_once_for_repeated_opens() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        let before = key_derivations();
        let ids: Vec<_> = (0..3)
            .map(|_| {
                open(&inner, TEST_PASSPHRASE, Some(&memo))
                    .unwrap()
                    .config()
                    .id
                    .clone()
            })
            .collect();
        assert_eq!(key_derivations() - before, 1);
        assert_eq!(memo.len(), 1);
        assert!(ids.iter().all(|id| *id == ids[0]));
    }

    #[test]
    fn without_memo_every_open_derives() {
        let inner = new_repo();
        let before = key_derivations();
        open(&inner, TEST_PASSPHRASE, None).unwrap();
        open(&inner, TEST_PASSPHRASE, None).unwrap();
        assert_eq!(key_derivations() - before, 2);
    }

    /// Nothing in the opened `Repo` keeps the memo: it lives only as long
    /// as the run that created it.
    #[test]
    fn opened_repo_does_not_retain_memo() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        let repo = open(&inner, TEST_PASSPHRASE, Some(&memo)).unwrap();
        assert_eq!(Arc::strong_count(&memo.entries), 1);
        drop(repo);
    }

    #[test]
    fn changed_key_blob_derives_again() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);

        put_both(&inner, &rewrap(&inner, TEST_PASSPHRASE, TEST_PASSPHRASE));
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn changed_passphrase_derives_again() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);

        put_both(&inner, &rewrap(&inner, TEST_PASSPHRASE, "other"));
        let (r, n) = counted(&inner, "other", Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);
        // The entry for the old passphrase is for the old blob: no hit.
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        assert_unwrap_failed(r);
        assert_eq!(n, 1);
    }

    #[test]
    fn same_blob_other_passphrase_misses() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        open(&inner, TEST_PASSPHRASE, Some(&memo)).unwrap();
        let (r, n) = counted(&inner, "wrong", Some(&memo));
        assert_unwrap_failed(r);
        assert_eq!(n, 1);
    }

    #[test]
    fn wrong_passphrase_is_not_remembered() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        for _ in 0..2 {
            let (r, n) = counted(&inner, "wrong", Some(&memo));
            assert_unwrap_failed(r);
            assert_eq!(n, 1);
        }
        assert_eq!(memo.len(), 0);
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 0);
    }

    /// A hit skips only the derivation: the missing copy is still written
    /// back.
    #[test]
    fn memo_hit_still_backfills_missing_copy() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        open(&inner, TEST_PASSPHRASE, Some(&memo)).unwrap();
        inner.delete(KEY_SECONDARY).unwrap();
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 0);
        assert_eq!(
            inner.get(KEY_SECONDARY).unwrap(),
            inner.get(KEY_PRIMARY).unwrap()
        );
    }

    /// Divergent copies: the primary hits, the secondary is derived, and the
    /// two keys are still compared.
    #[test]
    fn memo_hit_in_divergent_copies() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        open(&inner, TEST_PASSPHRASE, Some(&memo)).unwrap();
        let rewrapped = rewrap(&inner, TEST_PASSPHRASE, TEST_PASSPHRASE);
        inner.put(KEY_SECONDARY, &rewrapped).unwrap();
        let (r, n) = counted(&inner, TEST_PASSPHRASE, Some(&memo));
        r.unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn key_memo_debug_has_no_secrets() {
        let inner = new_repo();
        let memo = KeyMemo::new();
        open(&inner, TEST_PASSPHRASE, Some(&memo)).unwrap();
        assert_eq!(memo.len(), 1);
        assert_eq!(format!("{memo:?}"), "KeyMemo { .. }");
        let opts = format!("{:?}", OpenOptions::new().key_memo(memo));
        assert!(opts.contains("key_memo: Some(KeyMemo { .. })"), "{opts}");
        assert!(!opts.contains(TEST_PASSPHRASE), "{opts}");
    }
}
