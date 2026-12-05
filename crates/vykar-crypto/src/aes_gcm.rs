use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, Tag, UnboundKey};
use vykar_types::chunk_id::ChunkHasher;
use vykar_types::error::{Result, VykarError};

const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;

/// AES-GCM authenticated encryption engine.
///
/// AES-256-GCM through ring: one fused CTR+GHASH pass, about twice the
/// throughput of RustCrypto's separate passes. The wire format is that of the
/// other AEAD engines: `[12-byte random nonce][ciphertext][16-byte tag]`.
///
/// `LessSafeKey` because every message gets a fresh random 96-bit nonce from
/// the caller (ring's `NonceSequence` keys cannot take one); the name refers
/// to that, not to the cipher.
///
/// ring picks its implementation from the CPU when the key is built. Its
/// software AES and GHASH fallbacks (for CPUs without AES-NI/PCLMUL or the
/// ARMv8 crypto extensions) are constant-time, but only ring's own test suite
/// exercises them: every CI runner vykar tests on has hardware AES.
///
/// Key wiping: ring neither wipes its key schedule on drop nor exposes it, so
/// [`Drop`] overwrites the engine's own copy with the schedule of an all-zero
/// key. That is best effort. Copies ring or the compiler made elsewhere (stack
/// temporaries while the key was built or used) are not covered, as they were
/// not with RustCrypto. The engine is deliberately not `Clone`, so the drop
/// covers the only copy it holds.
pub struct Aes256GcmEngine {
    key: LessSafeKey,
    chunk_hasher: ChunkHasher,
}

impl Aes256GcmEngine {
    pub fn new(encryption_key: &[u8; 32], chunk_hasher: ChunkHasher) -> Self {
        let key =
            UnboundKey::new(&AES_256_GCM, encryption_key).expect("valid 32-byte key for AES-GCM");
        Self {
            key: LessSafeKey::new(key),
            chunk_hasher,
        }
    }

    /// Seal `buffer` in place under `nonce`; returns the tag.
    /// `what` names the caller in the error text ("encrypt" / "encrypt_in_place").
    fn seal(
        &self,
        nonce: [u8; NONCE_LEN],
        aad: &[u8],
        buffer: &mut [u8],
        what: &str,
    ) -> Result<[u8; TAG_LEN]> {
        let tag = self
            .key
            .seal_in_place_separate_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), buffer)
            .map_err(|e| VykarError::Other(format!("AES-GCM {what}: {e}")))?;
        let mut out = [0u8; TAG_LEN];
        out.copy_from_slice(tag.as_ref());
        Ok(out)
    }
}

impl Drop for Aes256GcmEngine {
    fn drop(&mut self) {
        // ring neither wipes its key schedule on drop nor exposes it. Replace
        // it with the schedule of an all-zero key so the repository key does
        // not stay in freed memory. Best effort: black_box only discourages
        // the compiler from dropping the store.
        if let Ok(k) = UnboundKey::new(&AES_256_GCM, &[0u8; 32]) {
            self.key = LessSafeKey::new(k);
            std::hint::black_box(&self.key);
        }
    }
}

fn random_nonce() -> [u8; NONCE_LEN] {
    use rand::Rng;
    let mut nonce = [0u8; NONCE_LEN];
    rand::rng().fill_bytes(&mut nonce);
    nonce
}

/// `[nonce][ct][tag]` -> (nonce, ct||tag); `DecryptionFailed` below 28 bytes.
fn split_sealed(data: &[u8]) -> Result<(&[u8; NONCE_LEN], &[u8])> {
    if data.len() < NONCE_LEN + TAG_LEN {
        return Err(VykarError::DecryptionFailed);
    }
    data.split_first_chunk::<NONCE_LEN>()
        .ok_or(VykarError::DecryptionFailed)
}

impl crate::CryptoEngine for Aes256GcmEngine {
    fn encrypt(&self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        let nonce = random_nonce();
        // Wire format: [12-byte nonce][ciphertext][16-byte tag]
        let mut out = Vec::with_capacity(NONCE_LEN + plaintext.len() + TAG_LEN);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(plaintext);
        let (_, body) = out.split_at_mut(NONCE_LEN);
        let tag = self.seal(nonce, aad, body, "encrypt")?;
        out.extend_from_slice(&tag);
        Ok(out)
    }

    fn decrypt(&self, data: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        let (nonce, sealed) = split_sealed(data)?;
        let mut out = sealed.to_vec();
        let n = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(*nonce),
                Aad::from(aad),
                &mut out,
            )
            .map_err(|_| VykarError::DecryptionFailed)?
            .len();
        out.truncate(n);
        Ok(out)
    }

    fn decrypt_into(&self, data: &[u8], aad: &[u8], output: &mut Vec<u8>) -> Result<()> {
        let (nonce, sealed) = split_sealed(data)?;
        let (ciphertext, tag) = sealed
            .split_last_chunk::<TAG_LEN>()
            .ok_or(VykarError::DecryptionFailed)?;
        // Ciphertext and plaintext are equal length; reuses existing capacity.
        output.clear();
        output.extend_from_slice(ciphertext);
        self.key
            .open_in_place_separate_tag(
                Nonce::assume_unique_for_key(*nonce),
                Aad::from(aad),
                Tag::from(*tag),
                output.as_mut_slice(),
                0..,
            )
            .map_err(|_| VykarError::DecryptionFailed)?;
        Ok(())
    }

    fn decrypt_in_place<'a>(&self, data: &'a mut [u8], aad: &[u8]) -> Result<&'a mut [u8]> {
        if data.len() < NONCE_LEN + TAG_LEN {
            return Err(VykarError::DecryptionFailed);
        }
        let (nonce, sealed) = data.split_at_mut(NONCE_LEN);
        let nonce =
            Nonce::try_assume_unique_for_key(nonce).map_err(|_| VykarError::DecryptionFailed)?;
        // `sealed` is ct||tag; ring returns the plaintext as data[12..len-16].
        self.key
            .open_in_place(nonce, Aad::from(aad), sealed)
            .map_err(|_| VykarError::DecryptionFailed)
    }

    fn encrypt_in_place_detached(
        &self,
        buffer: &mut [u8],
        aad: &[u8],
    ) -> Result<([u8; NONCE_LEN], [u8; TAG_LEN])> {
        let nonce = random_nonce();
        let tag = self.seal(nonce, aad, buffer, "encrypt_in_place")?;
        Ok((nonce, tag))
    }

    fn chunk_hasher(&self) -> &ChunkHasher {
        &self.chunk_hasher
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CryptoEngine;
    use vykar_types::chunk_id::ChunkHasher;
    use vykar_types::error::VykarError;
    use vykar_types::hash::HashAlgorithm;

    fn test_aes_engine() -> Aes256GcmEngine {
        let enc_key = [0x11; 32];
        Aes256GcmEngine::new(
            &enc_key,
            ChunkHasher::new(HashAlgorithm::Blake2b, [0x22; 32]),
        )
    }

    #[test]
    fn encrypt_decrypt_roundtrip() {
        let engine = test_aes_engine();
        let data = b"secret message";
        let aad = b"type_tag";
        let encrypted = engine.encrypt(data, aad).unwrap();
        let decrypted = engine.decrypt(&encrypted, aad).unwrap();
        assert_eq!(decrypted, data);
    }

    #[test]
    fn ciphertext_different_from_plaintext() {
        let engine = test_aes_engine();
        let data = b"secret message";
        let encrypted = engine.encrypt(data, b"aad").unwrap();
        // Encrypted output includes 12-byte nonce + ciphertext + 16-byte tag
        assert_ne!(&encrypted[12..], data.as_slice());
    }

    #[test]
    fn wrong_aad_fails_decrypt() {
        let engine = test_aes_engine();
        let data = b"secret message";
        let encrypted = engine.encrypt(data, b"correct_aad").unwrap();
        let result = engine.decrypt(&encrypted, b"wrong_aad");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), VykarError::DecryptionFailed));
    }

    #[test]
    fn corrupted_ciphertext_fails_decrypt() {
        let engine = test_aes_engine();
        let data = b"secret message";
        let mut encrypted = engine.encrypt(data, b"aad").unwrap();
        // Corrupt a byte in the ciphertext portion (after the 12-byte nonce)
        if encrypted.len() > 14 {
            encrypted[14] ^= 0xFF;
        }
        let result = engine.decrypt(&encrypted, b"aad");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), VykarError::DecryptionFailed));
    }

    #[test]
    fn truncated_ciphertext_fails_decrypt() {
        let engine = test_aes_engine();
        // Less than 12 (nonce) + 16 (tag) = 28 bytes
        let short_data = vec![0u8; 20];
        let result = engine.decrypt(&short_data, b"aad");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), VykarError::DecryptionFailed));
    }

    #[test]
    fn encrypt_produces_different_ciphertext_each_time() {
        let engine = test_aes_engine();
        let data = b"same plaintext";
        let aad = b"aad";
        let enc1 = engine.encrypt(data, aad).unwrap();
        let enc2 = engine.encrypt(data, aad).unwrap();
        // Different nonces → different ciphertext
        assert_ne!(enc1, enc2);
        // But both decrypt to the same plaintext
        assert_eq!(engine.decrypt(&enc1, aad).unwrap(), data);
        assert_eq!(engine.decrypt(&enc2, aad).unwrap(), data);
    }

    #[test]
    fn chunk_hasher_returns_correct_value() {
        let enc_key = [0x11; 32];
        let cid_key = [0x22; 32];
        let engine =
            Aes256GcmEngine::new(&enc_key, ChunkHasher::new(HashAlgorithm::Blake2b, cid_key));
        assert_eq!(engine.chunk_hasher().key(), &cid_key);
        assert_eq!(engine.chunk_hasher().algorithm(), HashAlgorithm::Blake2b);
    }

    #[test]
    fn empty_plaintext_roundtrip() {
        let engine = test_aes_engine();
        let aad = b"tag";
        let encrypted = engine.encrypt(b"", aad).unwrap();
        let decrypted = engine.decrypt(&encrypted, aad).unwrap();
        assert_eq!(decrypted, b"");
    }

    #[test]
    fn decrypt_in_place_matches_decrypt() {
        let engine = test_aes_engine();
        let big = vec![0x5A; 70_000];
        for data in [&b""[..], b"secret message", &big] {
            let aad = b"type_tag";
            let mut encrypted = engine.encrypt(data, aad).unwrap();
            let plaintext = engine.decrypt_in_place(&mut encrypted, aad).unwrap();
            assert_eq!(plaintext, data);
        }
    }

    #[test]
    fn decrypt_in_place_rejects_bad_input() {
        let engine = test_aes_engine();
        let encrypted = engine.encrypt(b"secret message", b"aad").unwrap();
        let mut wrong_aad = encrypted.clone();
        assert!(matches!(
            engine.decrypt_in_place(&mut wrong_aad, b"other"),
            Err(VykarError::DecryptionFailed)
        ));
        let mut corrupted = encrypted.clone();
        corrupted[14] ^= 0xFF;
        assert!(matches!(
            engine.decrypt_in_place(&mut corrupted, b"aad"),
            Err(VykarError::DecryptionFailed)
        ));
        let mut tag_flipped = encrypted;
        *tag_flipped.last_mut().unwrap() ^= 0x01;
        assert!(matches!(
            engine.decrypt_in_place(&mut tag_flipped, b"aad"),
            Err(VykarError::DecryptionFailed)
        ));
        assert!(matches!(
            engine.decrypt_in_place(&mut [0u8; 27], b"aad"),
            Err(VykarError::DecryptionFailed)
        ));
    }

    /// NIST GCM test cases 13, 14 and 16 (AES-256, 96-bit IV):
    /// (key, iv, plaintext, aad, ciphertext, tag), hex.
    const NIST_VECTORS: [[&str; 6]; 3] = [
        [
            "0000000000000000000000000000000000000000000000000000000000000000",
            "000000000000000000000000",
            "",
            "",
            "",
            "530f8afbc74536b9a963b4f1c4cb738b",
        ],
        [
            "0000000000000000000000000000000000000000000000000000000000000000",
            "000000000000000000000000",
            "00000000000000000000000000000000",
            "",
            "cea7403d4d606b6e074ec5d3baf39d18",
            "d0d1c8a799996bf0265b98b5d48ab919",
        ],
        [
            "feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308",
            "cafebabefacedbaddecaf888",
            "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a721c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
            "feedfacedeadbeeffeedfacedeadbeefabaddad2",
            "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662",
            "76fc6ece0f4e1768cddf8853bb2d551b",
        ],
    ];

    struct Vector {
        engine: Aes256GcmEngine,
        iv: [u8; 12],
        plaintext: Vec<u8>,
        aad: Vec<u8>,
        ciphertext: Vec<u8>,
        tag: Vec<u8>,
    }

    fn nist_vectors() -> Vec<Vector> {
        NIST_VECTORS
            .iter()
            .map(|[k, iv, p, a, c, t]| {
                let key: [u8; 32] = hex::decode(k).unwrap().try_into().unwrap();
                Vector {
                    engine: Aes256GcmEngine::new(
                        &key,
                        ChunkHasher::new(HashAlgorithm::Blake2b, [0x22; 32]),
                    ),
                    iv: hex::decode(iv).unwrap().try_into().unwrap(),
                    plaintext: hex::decode(p).unwrap(),
                    aad: hex::decode(a).unwrap(),
                    ciphertext: hex::decode(c).unwrap(),
                    tag: hex::decode(t).unwrap(),
                }
            })
            .collect()
    }

    #[test]
    fn known_answer_vectors_seal() {
        for v in nist_vectors() {
            let mut buffer = v.plaintext.clone();
            let tag = v.engine.seal(v.iv, &v.aad, &mut buffer, "encrypt").unwrap();
            assert_eq!(buffer, v.ciphertext);
            assert_eq!(tag.as_slice(), v.tag.as_slice());
        }
    }

    #[test]
    fn known_answer_vectors_open() {
        for v in nist_vectors() {
            let sealed = [v.iv.as_slice(), &v.ciphertext, &v.tag].concat();
            assert_eq!(v.engine.decrypt(&sealed, &v.aad).unwrap(), v.plaintext);
            let mut output = Vec::new();
            v.engine.decrypt_into(&sealed, &v.aad, &mut output).unwrap();
            assert_eq!(output, v.plaintext);
            let mut in_place = sealed.clone();
            assert_eq!(
                v.engine.decrypt_in_place(&mut in_place, &v.aad).unwrap(),
                v.plaintext.as_slice()
            );

            let mut bad = sealed;
            *bad.last_mut().unwrap() ^= 0x01;
            assert!(matches!(
                v.engine.decrypt(&bad, &v.aad),
                Err(VykarError::DecryptionFailed)
            ));
            assert!(matches!(
                v.engine.decrypt_into(&bad, &v.aad, &mut output),
                Err(VykarError::DecryptionFailed)
            ));
            assert!(matches!(
                v.engine.decrypt_in_place(&mut bad, &v.aad),
                Err(VykarError::DecryptionFailed)
            ));
        }
    }

    /// Payload sizes around ring's internal boundaries: 64 and 256 bytes
    /// cover its wide-block paths, 3072 bytes is its stride (CHUNK_BLOCKS).
    const CROSS_SIZES: [usize; 19] = [
        0,
        1,
        15,
        16,
        17,
        63,
        64,
        65,
        255,
        256,
        3071,
        3072,
        3073,
        4095,
        4096,
        4097,
        6145,
        70_000,
        (1 << 20) + 5,
    ];

    /// Empty, one byte, and a 40-byte AAD shaped like vykar-core's
    /// contextual AAD (tag byte + prefix + 32-byte id).
    fn cross_aads() -> Vec<Vec<u8>> {
        let mut contextual = vec![0x01];
        contextual.extend_from_slice(b"chunk\0\0");
        contextual.extend_from_slice(&[0xAB; 32]);
        assert_eq!(contextual.len(), 40);
        vec![Vec::new(), vec![0x01], contextual]
    }

    fn cross_payload(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i * 31 % 251) as u8).collect()
    }

    fn rustcrypto() -> ::aes_gcm::Aes256Gcm {
        use ::aes_gcm::aead::KeyInit;
        ::aes_gcm::Aes256Gcm::new((&[0x11u8; 32]).into())
    }

    #[test]
    fn engine_output_opens_with_rustcrypto() {
        use ::aes_gcm::aead::{Aead, Payload};
        let engine = test_aes_engine();
        let oracle = rustcrypto();
        for size in CROSS_SIZES {
            let plaintext = cross_payload(size);
            for aad in cross_aads() {
                let open = |sealed: &[u8]| {
                    let (nonce, ct_tag) = sealed.split_first_chunk::<12>().unwrap();
                    oracle
                        .decrypt(
                            nonce.into(),
                            Payload {
                                msg: ct_tag,
                                aad: &aad,
                            },
                        )
                        .unwrap()
                };

                let sealed = engine.encrypt(&plaintext, &aad).unwrap();
                assert_eq!(sealed.len(), 12 + size + 16);
                assert_eq!(open(&sealed), plaintext, "encrypt, size {size}");

                let mut buffer = plaintext.clone();
                let (nonce, tag) = engine.encrypt_in_place_detached(&mut buffer, &aad).unwrap();
                let sealed = [nonce.as_slice(), &buffer, &tag].concat();
                assert_eq!(open(&sealed), plaintext, "in place, size {size}");
            }
        }
    }

    #[test]
    fn rustcrypto_output_opens_with_engine() {
        use ::aes_gcm::aead::{Aead, Payload};
        use rand::Rng;
        let engine = test_aes_engine();
        let oracle = rustcrypto();
        for size in CROSS_SIZES {
            let plaintext = cross_payload(size);
            for aad in cross_aads() {
                let mut nonce = [0u8; 12];
                rand::rng().fill_bytes(&mut nonce);
                let ct_tag = oracle
                    .encrypt(
                        (&nonce).into(),
                        Payload {
                            msg: &plaintext,
                            aad: &aad,
                        },
                    )
                    .unwrap();
                let sealed = [nonce.as_slice(), &ct_tag].concat();

                assert_eq!(engine.decrypt(&sealed, &aad).unwrap(), plaintext);
                // Pre-filled with the wrong length: decrypt_into clears it.
                let mut output = vec![0xEE; size + 7];
                engine.decrypt_into(&sealed, &aad, &mut output).unwrap();
                assert_eq!(output, plaintext, "decrypt_into, size {size}");
                let mut in_place = sealed;
                assert_eq!(
                    engine.decrypt_in_place(&mut in_place, &aad).unwrap(),
                    plaintext.as_slice(),
                    "in place, size {size}"
                );
            }
        }
    }
}
