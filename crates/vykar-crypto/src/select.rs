use std::time::Instant;

use super::CryptoEngine;
use super::aes_gcm::Aes256GcmEngine;
use super::chacha20_poly1305::ChaCha20Poly1305Engine;
use vykar_types::chunk_id::ChunkHasher;
use vykar_types::hash::HashAlgorithm;

const SMALL_SIZE: usize = 4 * 1024;
const LARGE_SIZE: usize = 1024 * 1024;
const SMALL_TOTAL_BYTES: usize = 4 * 1024 * 1024;
const LARGE_TOTAL_BYTES: usize = 32 * 1024 * 1024;
const SMALL_WEIGHT: f64 = 0.7;
const LARGE_WEIGHT: f64 = 0.3;
const TIE_BIAS_THRESHOLD: f64 = 0.05;

/// Bytes each candidate encrypts and decrypts, per message size.
#[derive(Clone, Copy)]
struct Budget {
    small_total: usize,
    large_total: usize,
}

/// The production benchmark: 4 MiB of 4 KiB messages, 32 MiB of 1 MiB ones.
const FULL_BUDGET: Budget = Budget {
    small_total: SMALL_TOTAL_BYTES,
    large_total: LARGE_TOTAL_BYTES,
};

/// [`select_best_aead_quick`]: 256 KiB of small messages, one large one.
#[cfg(any(test, feature = "testing"))]
const QUICK_BUDGET: Budget = Budget {
    small_total: 256 * 1024,
    large_total: LARGE_SIZE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoAeadMode {
    Aes256Gcm,
    Chacha20Poly1305,
}

struct CandidateScore {
    small_mibps: f64,
    large_mibps: f64,
    weighted: f64,
}

pub fn select_best_aead() -> AutoAeadMode {
    select_with(FULL_BUDGET)
}

/// [`select_best_aead`] on a budget of about 1.25 MiB per candidate
/// instead of 36 MiB: the same benchmark and chooser, for tests of
/// `encryption.mode: auto`. Test support, not API (feature testing).
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn select_best_aead_quick() -> AutoAeadMode {
    select_with(QUICK_BUDGET)
}

fn select_with(budget: Budget) -> AutoAeadMode {
    let gcm = benchmark_candidate(AutoAeadMode::Aes256Gcm, budget);
    let chacha = benchmark_candidate(AutoAeadMode::Chacha20Poly1305, budget);

    tracing::debug!(
        "AES-256-GCM:        small {:.0} MiB/s, large {:.0} MiB/s, weighted {:.0}",
        gcm.small_mibps,
        gcm.large_mibps,
        gcm.weighted
    );
    tracing::debug!(
        "ChaCha20-Poly1305:  small {:.0} MiB/s, large {:.0} MiB/s, weighted {:.0}",
        chacha.small_mibps,
        chacha.large_mibps,
        chacha.weighted
    );

    let chosen = choose_from_scores(gcm.weighted, chacha.weighted);
    tracing::info!("auto-selected cipher: {:?}", chosen);
    chosen
}

/// The engine `candidate` names, under a fixed benchmark key.
fn engine_for(candidate: AutoAeadMode) -> Box<dyn CryptoEngine> {
    let encryption_key = [0x3Au8; 32];
    // Throwaway hasher: this benchmark only exercises the AEAD, never chunk IDs.
    let chunk_hasher = ChunkHasher::new(HashAlgorithm::Blake2b, [0xC5u8; 32]);

    match candidate {
        AutoAeadMode::Aes256Gcm => Box::new(Aes256GcmEngine::new(&encryption_key, chunk_hasher)),
        AutoAeadMode::Chacha20Poly1305 => {
            Box::new(ChaCha20Poly1305Engine::new(&encryption_key, chunk_hasher))
        }
    }
}

/// Times `candidate` on the paths backup and restore run
/// (`encrypt_in_place_detached`, then `decrypt_in_place` on a reused
/// buffer), so the score reflects the cipher, not allocation.
fn benchmark_candidate(candidate: AutoAeadMode, budget: Budget) -> CandidateScore {
    let engine = engine_for(candidate);

    let aad = b"\x01";
    let small = benchmark_input(SMALL_SIZE);
    let large = benchmark_input(LARGE_SIZE);

    // Warm up both message sizes before timing.
    let _ = run_once(engine.as_ref(), &small, aad);
    let _ = run_once(engine.as_ref(), &large, aad);

    let small_iterations = budget.small_total / SMALL_SIZE;
    let large_iterations = budget.large_total / LARGE_SIZE;

    let small_mibps = measure_mib_per_sec(engine.as_ref(), &small, aad, small_iterations);
    let large_mibps = measure_mib_per_sec(engine.as_ref(), &large, aad, large_iterations);
    let weighted = weighted_score(small_mibps, large_mibps);

    CandidateScore {
        small_mibps,
        large_mibps,
        weighted,
    }
}

fn measure_mib_per_sec(
    engine: &dyn CryptoEngine,
    payload: &[u8],
    aad: &[u8],
    iterations: usize,
) -> f64 {
    let mut sealed = vec![0u8; 12 + payload.len() + 16];
    let start = Instant::now();
    for _ in 0..iterations {
        if !round_trip_in_place(engine, payload, aad, &mut sealed) {
            return 0.0;
        }
    }

    let elapsed = start.elapsed().as_secs_f64();
    if elapsed <= 0.0 {
        return 0.0;
    }

    #[allow(clippy::cast_precision_loss)]
    let total_mib = (payload.len() * iterations) as f64 / (1024.0 * 1024.0);
    total_mib / elapsed
}

fn run_once(engine: &dyn CryptoEngine, payload: &[u8], aad: &[u8]) -> bool {
    let mut sealed = vec![0u8; 12 + payload.len() + 16];
    round_trip_in_place(engine, payload, aad, &mut sealed)
}

/// One backup-and-restore round trip of `payload` through `engine`'s hot
/// paths (`encrypt_in_place_detached`, then `decrypt_in_place`) in `sealed`,
/// a reused `[nonce][payload][tag]` buffer; false on any failure or mismatch.
fn round_trip_in_place(
    engine: &dyn CryptoEngine,
    payload: &[u8],
    aad: &[u8],
    sealed: &mut [u8],
) -> bool {
    let Some((nonce_slot, rest)) = sealed.split_first_chunk_mut::<12>() else {
        return false;
    };
    let Some((body, tag_slot)) = rest.split_last_chunk_mut::<16>() else {
        return false;
    };
    if body.len() != payload.len() {
        return false;
    }
    body.copy_from_slice(payload);
    let Ok((nonce, tag)) = engine.encrypt_in_place_detached(body, aad) else {
        return false;
    };
    *nonce_slot = nonce;
    *tag_slot = tag;
    matches!(engine.decrypt_in_place(sealed, aad), Ok(plain) if plain == payload)
}

fn benchmark_input(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| u8::try_from(i % 251).expect("modulo keeps value below u8::MAX"))
        .collect()
}

fn weighted_score(small_mibps: f64, large_mibps: f64) -> f64 {
    (small_mibps * SMALL_WEIGHT) + (large_mibps * LARGE_WEIGHT)
}

fn choose_from_scores(gcm: f64, chacha: f64) -> AutoAeadMode {
    if chacha > gcm * (1.0 + TIE_BIAS_THRESHOLD) {
        AutoAeadMode::Chacha20Poly1305
    } else {
        AutoAeadMode::Aes256Gcm
    }
}

#[cfg(test)]
mod tests {
    use super::{AutoAeadMode, choose_from_scores, weighted_score};

    #[test]
    fn chooser_prefers_chacha_on_clear_win() {
        let picked = choose_from_scores(1000.0, 1200.0);
        assert_eq!(picked, AutoAeadMode::Chacha20Poly1305);
    }

    #[test]
    fn chooser_prefers_gcm_on_near_tie() {
        let picked = choose_from_scores(1000.0, 1030.0);
        assert_eq!(picked, AutoAeadMode::Aes256Gcm);
    }

    #[test]
    fn weighted_score_favors_small_payloads() {
        let score = weighted_score(500.0, 100.0);
        assert!((score - 380.0).abs() < f64::EPSILON);
    }

    /// The quick budget runs the real benchmark and chooser and picks one
    /// of the two candidates.
    #[test]
    fn quick_selection_picks_a_candidate() {
        let picked = super::select_best_aead_quick();
        assert!(matches!(
            picked,
            AutoAeadMode::Aes256Gcm | AutoAeadMode::Chacha20Poly1305
        ));
    }

    #[test]
    fn round_trip_in_place_works_for_both_engines() {
        for candidate in [AutoAeadMode::Aes256Gcm, AutoAeadMode::Chacha20Poly1305] {
            let engine = super::engine_for(candidate);
            for size in [0, 4096, super::LARGE_SIZE] {
                let payload = super::benchmark_input(size);
                let mut sealed = vec![0u8; 12 + size + 16];
                assert!(
                    super::round_trip_in_place(engine.as_ref(), &payload, b"\x01", &mut sealed),
                    "{candidate:?}, size {size}"
                );
                let mut wrong = vec![0u8; 12 + size + 15];
                assert!(!super::round_trip_in_place(
                    engine.as_ref(),
                    &payload,
                    b"\x01",
                    &mut wrong
                ));
            }
        }
    }

    #[test]
    fn full_budget_is_the_production_benchmark() {
        assert_eq!(super::FULL_BUDGET.small_total / super::SMALL_SIZE, 1024);
        assert_eq!(super::FULL_BUDGET.large_total / super::LARGE_SIZE, 32);
    }
}
