//! Deciding which packs named in a recovered `pending_index` journal are safe
//! to adopt.
//!
//! A journal lists a pack only after its atomic upload returned `Ok`, so the
//! object at P's key is a complete upload of P. The length check here guards
//! against a rename lost to a server power failure and anything foreign at
//! the key.
//!
//! A version-2 entry claims "pack P holds these chunks at these offsets". A
//! pack is the end of its last chunk long (written before pack trailers), or
//! that plus exactly the trailer frame listing the entry's chunks; the
//! trailer's length is known from the chunk count, so no content is read.
//!
//! A version-3 entry claims "pack P is this long and holds this many blobs".
//! A pack is adopted when its stored length is exactly the journaled one and
//! its trailer, read with one range read of exactly the frame for that blob
//! count, opens under the repository key and lists that many blobs of a data
//! or tree pack; the chunk lists come from the trailer.
//!
//! Sizes come from `pack_lookup` (batch, else the cost model); every failure
//! rejects the pack, none aborts.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use tracing::{debug, warn};

use crate::index::{JournalPack, PendingChunkEntry, PendingPackEntry};
use crate::repo::pack_trailer::{
    MAX_TRAILER_ENTRIES, TrailerPackType, TrailerRead, read_pack_trailer_frame, trailer_blob_len,
    trailer_frame_len, trailer_frame_size,
};
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::VykarError;
use vykar_types::pack_id::PackId;

use super::bounded;
use super::control::CancelToken;
use super::pack_lookup::{self, OnFailure, Strategy};

/// End of the last blob of a pack: `header | (u32 len | blob)*`, which is
/// the pack's length without a trailer and the start of its trailer frame
/// with one. `None` on overflow or no chunks.
pub(crate) fn expected_pack_len(entry: &PendingPackEntry) -> Option<u64> {
    let mut max = None;
    for c in &entry.chunks {
        let end = c.pack_offset.checked_add(u64::from(c.stored_size))?;
        max = Some(max.map_or(end, |m: u64| m.max(end)));
    }
    max
}

/// The lengths a pack of `entry` may have: without a trailer, and with the
/// trailer frame listing exactly its chunks.
fn accepted_pack_lens(entry: &PendingPackEntry) -> Option<[u64; 2]> {
    let end = expected_pack_len(entry)?;
    let frame = vykar_protocol::BLOB_LEN_PREFIX_SIZE + trailer_blob_len(entry.chunks.len()) as u64;
    Some([end, end.checked_add(frame)?])
}

/// Return the subset of `entries` whose packs are safe to adopt: a pack's
/// stored length must be the end of its last chunk, or that plus exactly one
/// trailer frame for the entry's chunk count. Every rejected pack is logged
/// here. `persisted_packs` (packs in the loaded index) only steers the
/// request pattern. Up to `width` lookups run at once.
#[cfg(test)]
pub(crate) fn verify_journal_packs(
    storage: &dyn StorageBackend,
    entries: &[PendingPackEntry],
    persisted_packs: usize,
    width: usize,
) -> HashSet<PackId> {
    verify_journal_packs_with(storage, entries, persisted_packs, width, None)
        .into_keys()
        .collect()
}

/// [`verify_journal_packs`], with each accepted pack's trailer frame length
/// (0 when its length is the one without a trailer): the `trailer_len` the
/// index records for it.
pub(crate) fn verify_journal_packs_trailers(
    storage: &dyn StorageBackend,
    entries: &[PendingPackEntry],
    persisted_packs: usize,
    width: usize,
) -> HashMap<PackId, u32> {
    verify_journal_packs_with(storage, entries, persisted_packs, width, None)
}

/// [`verify_journal_packs`] with an optional forced strategy (tests).
fn verify_journal_packs_with(
    storage: &dyn StorageBackend,
    entries: &[PendingPackEntry],
    persisted_packs: usize,
    width: usize,
    force: Option<Strategy>,
) -> HashMap<PackId, u32> {
    let mut sized: Vec<(&PendingPackEntry, [u64; 2])> = Vec::with_capacity(entries.len());
    for entry in entries {
        match accepted_pack_lens(entry) {
            Some(len) => sized.push((entry, len)),
            None => warn!(
                pack_id = %entry.pack_id,
                "pending_index: pack has no chunks or offsets overflow, skipping"
            ),
        }
    }

    let ids: Vec<PackId> = sized.iter().map(|(e, _)| e.pack_id).collect();
    let actual = pack_lookup::lookup(
        storage,
        &ids,
        persisted_packs.saturating_add(ids.len()),
        width,
        force,
        OnFailure::Continue,
    );
    let mut accepted = HashMap::with_capacity(sized.len());
    for (entry, expected) in sized {
        // `get`, not `remove`: duplicate entries for a pack see the same answer.
        match actual.get(&entry.pack_id) {
            Some(Ok(Some(size))) if expected.contains(size) => {
                let trailer_len = if *size == expected[0] {
                    0
                } else {
                    (expected[1] - expected[0]) as u32
                };
                accepted.insert(entry.pack_id, trailer_len);
            }
            Some(Ok(Some(size))) => warn!(
                pack_id = %entry.pack_id,
                without_trailer = expected[0],
                with_trailer = expected[1],
                actual = *size,
                "pending_index: pack length mismatch, skipping"
            ),
            Some(Err(e)) => warn!(
                pack_id = %entry.pack_id,
                error = %e,
                "pending_index: pack size lookup failed, skipping"
            ),
            // Absent, or (unreachable under `Continue`) not looked up.
            Some(Ok(None)) | None => warn!(
                pack_id = %entry.pack_id,
                "pending_index: pack missing from storage, skipping"
            ),
        }
    }
    accepted
}

/// The `JournalPack` a version-3 journal records for `entry`: its ID, the
/// length of a pack sealed by this binary with exactly these chunks (the end
/// of the last chunk plus the trailer frame for their count), and the count.
/// `None` for an empty list or an overflow.
pub(crate) fn journal_pack(entry: &PendingPackEntry) -> Option<JournalPack> {
    let pack_len =
        expected_pack_len(entry)?.checked_add(u64::from(trailer_frame_len(entry.chunks.len())))?;
    Some(JournalPack {
        pack_id: entry.pack_id,
        pack_len,
        blobs: u32::try_from(entry.chunks.len()).ok()?,
    })
}

/// Smallest pack that can end in the trailer frame for `blobs` blobs: the
/// pack header, one blob's length prefix, and the frame.
fn min_pack_len(blobs: usize) -> u64 {
    vykar_protocol::FIRST_BLOB_OFFSET + trailer_frame_size(blobs) as u64
}

/// The entries of a version-3 journal whose stored length is exactly the
/// journaled one, in journal order (shape-checked first: no request for a
/// pack whose frame cannot fit). Rejections are logged here;
/// `persisted_packs` only steers the request pattern.
///
/// A pack listed more than once is judged by its first entry alone: later
/// entries for its ID are ignored, even when the first is rejected, so a
/// pack is only adopted with the length and blob count of that entry.
/// Callers use the returned entries, never the journal's list, so this is
/// the one place the rule is applied.
pub(crate) fn verify_journal_pack_lens(
    storage: &dyn StorageBackend,
    packs: &[JournalPack],
    persisted_packs: usize,
    width: usize,
) -> Vec<JournalPack> {
    verify_journal_pack_lens_with(storage, packs, persisted_packs, width, None)
}

/// [`verify_journal_pack_lens`] with an optional forced strategy (tests).
fn verify_journal_pack_lens_with(
    storage: &dyn StorageBackend,
    packs: &[JournalPack],
    persisted_packs: usize,
    width: usize,
    force: Option<Strategy>,
) -> Vec<JournalPack> {
    let mut seen = HashSet::with_capacity(packs.len());
    let mut sized: Vec<&JournalPack> = Vec::with_capacity(packs.len());
    for p in packs {
        if !seen.insert(p.pack_id) {
            debug!(pack_id = %p.pack_id, "pending_index: pack listed twice, judging the first entry only");
            continue;
        }
        let blobs = p.blobs as usize;
        if blobs == 0 || blobs > MAX_TRAILER_ENTRIES || p.pack_len < min_pack_len(blobs) {
            warn!(
                pack_id = %p.pack_id,
                blobs = p.blobs,
                journaled = p.pack_len,
                "pending_index: pack length or blob count cannot hold a trailer, skipping"
            );
            continue;
        }
        sized.push(p);
    }

    let ids: Vec<PackId> = sized.iter().map(|p| p.pack_id).collect();
    let actual = pack_lookup::lookup(
        storage,
        &ids,
        persisted_packs.saturating_add(ids.len()),
        width,
        force,
        OnFailure::Continue,
    );
    let mut accepted = Vec::with_capacity(sized.len());
    for p in sized {
        match actual.get(&p.pack_id) {
            Some(Ok(Some(size))) if *size == p.pack_len => accepted.push(*p),
            Some(Ok(Some(size))) => warn!(
                pack_id = %p.pack_id,
                journaled = p.pack_len,
                actual = *size,
                "pending_index: pack length mismatch, skipping"
            ),
            Some(Err(e)) => warn!(
                pack_id = %p.pack_id,
                journaled = p.pack_len,
                error = %e,
                "pending_index: pack size lookup failed, skipping"
            ),
            // Absent, or (unreachable under `Continue`) not looked up.
            Some(Ok(None)) | None => warn!(
                pack_id = %p.pack_id,
                journaled = p.pack_len,
                "pending_index: pack missing from storage, skipping"
            ),
        }
    }
    accepted
}

/// The chunk lists of `packs` read from their trailers (one range read
/// each, up to `width` at once, none started after `cancel`). A pack is in
/// the result only when its trailer opens under the repository key, lists
/// exactly `blobs` chunks and says `Data` or `Tree`; every other outcome,
/// request errors included, rejects it with a warning and never aborts.
pub(crate) fn read_journal_trailers(
    storage: &dyn StorageBackend,
    crypto: &dyn CryptoEngine,
    packs: &[JournalPack],
    width: usize,
    cancel: &CancelToken,
) -> HashMap<PackId, Vec<PendingChunkEntry>> {
    let out = Mutex::new(HashMap::with_capacity(packs.len()));
    bounded::for_each_bounded(width.max(1), packs, cancel, |p| {
        let read = read_pack_trailer_frame(
            storage,
            &p.pack_id.storage_key(),
            p.pack_len,
            p.blobs as usize,
            crypto,
        );
        let trailer = match read {
            Ok(TrailerRead::Found(t)) => t,
            Ok(TrailerRead::Absent) => {
                warn!(pack_id = %p.pack_id, "pending_index: pack has no trailer, skipping");
                return;
            }
            Ok(TrailerRead::PackMissing) => {
                warn!(pack_id = %p.pack_id, "pending_index: pack missing from storage, skipping");
                return;
            }
            Ok(TrailerRead::Damaged(VykarError::UnsupportedVersion(v))) => {
                warn!(
                    pack_id = %p.pack_id,
                    version = v,
                    "pending_index: pack trailer written by a newer vykar, skipping"
                );
                return;
            }
            Ok(TrailerRead::Damaged(e)) => {
                warn!(pack_id = %p.pack_id, error = %e, "pending_index: pack trailer damaged, skipping");
                return;
            }
            Err(e) => {
                warn!(pack_id = %p.pack_id, error = %e, "pending_index: pack trailer read failed, skipping");
                return;
            }
        };
        if !matches!(
            trailer.pack_type,
            TrailerPackType::Data | TrailerPackType::Tree
        ) {
            warn!(pack_id = %p.pack_id, "pending_index: trailer of a repacked pack, skipping");
            return;
        }
        // `read_pack_trailer_frame` checked the count; held as 48 B per chunk.
        let chunks: Vec<PendingChunkEntry> = trailer
            .entries
            .iter()
            .map(|e| PendingChunkEntry {
                chunk_id: e.chunk_id,
                stored_size: e.stored_size,
                pack_offset: u64::from(e.offset),
            })
            .collect();
        drop(trailer);
        out.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(p.pack_id, chunks);
    });
    out.into_inner().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::pack_lookup::tests::{Probe, pack};
    use vykar_types::chunk_id::ChunkId;

    fn entry(i: u32, len: u32) -> PendingPackEntry {
        PendingPackEntry {
            pack_id: pack(i),
            chunks: vec![PendingChunkEntry {
                chunk_id: ChunkId::from_bytes([i as u8; 32]),
                stored_size: len,
                pack_offset: 0,
            }],
        }
    }

    fn len_of(i: u32) -> u32 {
        10 + i % 7
    }

    /// 100 sized entries over 40 shards plus one with no chunks. Packs 3/4
    /// are stored one byte short/long, pack 5 is not stored, and a foreign
    /// pack sits in storage. Returns the entries and the exact-length set.
    fn fixture(storage: &Probe) -> (Vec<PendingPackEntry>, HashSet<PackId>) {
        let mut entries = Vec::new();
        let mut exact = HashSet::new();
        for i in 0..100 {
            let len = len_of(i);
            entries.push(entry(i, len));
            let stored = match i {
                3 => Some(len - 1),
                4 => Some(len + 1),
                5 => None,
                _ => {
                    exact.insert(pack(i));
                    Some(len)
                }
            };
            if let Some(n) = stored {
                storage
                    .inner
                    .put(&pack(i).storage_key(), &vec![0u8; n as usize])
                    .unwrap();
            }
        }
        entries.push(PendingPackEntry {
            pack_id: pack(200),
            chunks: Vec::new(),
        });
        storage
            .inner
            .put(&pack(500).storage_key(), b"foreign")
            .unwrap();
        (entries, exact)
    }

    type MakeProbe = fn() -> Probe;

    fn configs() -> Vec<(&'static str, MakeProbe)> {
        vec![
            ("batch", Probe::with_batch),
            ("fail_batch", || Probe {
                fail_batch: true,
                ..Probe::with_batch()
            }),
            ("short_batch", || Probe {
                short_batch: true,
                ..Probe::with_batch()
            }),
            ("sized_listing", || Probe {
                sized_listing: true,
                ..Probe::new()
            }),
            ("unsized_listing", Probe::new),
            ("fail_list", || Probe {
                fail_list: true,
                ..Probe::new()
            }),
        ]
    }

    #[test]
    fn every_path_accepts_exactly_the_exact_length_packs() {
        let forces = [None, Some(Strategy::PerPack), Some(Strategy::ShardLists)];
        for (name, make) in configs() {
            for force in forces {
                for width in [1, 6] {
                    let storage = make();
                    let (entries, exact) = fixture(&storage);
                    assert_eq!(
                        verify_journal_packs_with(&storage, &entries, 0, width, force)
                            .into_keys()
                            .collect::<HashSet<_>>(),
                        exact,
                        "{name}/{force:?}/{width}"
                    );
                }
            }
        }
    }

    /// Few packs in a large repository: one `size()` each, no listing.
    #[test]
    fn few_packs_in_a_large_repo_are_sized_per_pack() {
        let storage = Probe::new();
        let entries = vec![entry(0, 10), entry(1, 11)];
        for e in &entries {
            let len = expected_pack_len(e).unwrap() as usize;
            storage
                .inner
                .put(&e.pack_id.storage_key(), &vec![0u8; len])
                .unwrap();
        }
        let accepted = verify_journal_packs(&storage, &entries, 10_000, 6);
        assert_eq!(accepted, entries.iter().map(|e| e.pack_id).collect());
        assert_eq!(Probe::count(&storage.lists), 0);
        assert_eq!(Probe::count(&storage.sizes), 2);
    }

    /// `persisted_packs` alone flips the fixture between the two strategies;
    /// the accepted set does not change.
    #[test]
    fn persisted_packs_steer_the_strategy() {
        let storage = Probe::new();
        let (entries, exact) = fixture(&storage);
        let looked_up: HashSet<PackId> = entries
            .iter()
            .filter(|e| expected_pack_len(e).is_some())
            .map(|e| e.pack_id)
            .collect();
        assert_eq!(
            verify_journal_packs(&storage, &entries, 1_000_000, 6),
            exact
        );
        assert_eq!(Probe::count(&storage.lists), 0);
        assert_eq!(Probe::count(&storage.sizes), looked_up.len());

        let storage = Probe::new();
        let (entries, exact) = fixture(&storage);
        assert_eq!(verify_journal_packs(&storage, &entries, 0, 6), exact);
        assert_eq!(Probe::count(&storage.lists), 40);
    }

    /// The batch's answer is final: the absent pack is not re-checked.
    #[test]
    fn batch_answers_every_pack_in_one_request() {
        let storage = Probe::with_batch();
        let (entries, exact) = fixture(&storage);
        assert_eq!(verify_journal_packs(&storage, &entries, 0, 6), exact);
        assert_eq!(Probe::count(&storage.batches), 1);
        assert_eq!(Probe::count(&storage.lists), 0);
        assert_eq!(Probe::count(&storage.sizes), 0);
    }

    #[test]
    fn unsupported_batch_lists_each_touched_shard_once() {
        let storage = Probe {
            sized_listing: true,
            ..Probe::new()
        };
        let (entries, exact) = fixture(&storage);
        assert_eq!(verify_journal_packs(&storage, &entries, 0, 6), exact);
        assert_eq!(Probe::count(&storage.batches), 0);
        assert_eq!(Probe::count(&storage.lists), 40);
        assert_eq!(Probe::count(&storage.sizes), 0);
    }

    #[test]
    fn failed_or_short_batch_falls_back_to_shard_lists() {
        for (name, storage) in [
            (
                "fail_batch",
                Probe {
                    fail_batch: true,
                    ..Probe::with_batch()
                },
            ),
            (
                "short_batch",
                Probe {
                    short_batch: true,
                    ..Probe::with_batch()
                },
            ),
        ] {
            let (entries, exact) = fixture(&storage);
            assert_eq!(
                verify_journal_packs(&storage, &entries, 0, 6),
                exact,
                "{name}"
            );
            assert_eq!(Probe::count(&storage.batches), 1, "{name}");
            assert_eq!(Probe::count(&storage.lists), 40, "{name}");
        }
    }

    /// Unlisted packs are missing without a `size()`; listed ones get one.
    #[test]
    fn unsized_listing_sizes_each_listed_pack() {
        let storage = Probe::new();
        let (entries, exact) = fixture(&storage);
        assert_eq!(verify_journal_packs(&storage, &entries, 0, 6), exact);
        assert_eq!(Probe::count(&storage.sizes), 99);
    }

    #[test]
    fn failed_listing_falls_back_to_size_per_pack() {
        let storage = Probe {
            fail_list: true,
            ..Probe::new()
        };
        let (entries, exact) = fixture(&storage);
        assert_eq!(verify_journal_packs(&storage, &entries, 0, 6), exact);
        assert_eq!(Probe::count(&storage.lists), 40);
        assert_eq!(Probe::count(&storage.sizes), 100);
    }

    /// Every shard is still processed when lookups fail: run-all, not
    /// fail-fast.
    #[test]
    fn size_errors_reject_without_aborting() {
        let storage = Probe {
            fail_list: true,
            fail_size: true,
            ..Probe::new()
        };
        let (entries, _) = fixture(&storage);
        assert!(verify_journal_packs(&storage, &entries, 0, 6).is_empty());
        assert_eq!(Probe::count(&storage.sizes), 100);
    }

    #[test]
    fn no_sized_entries_issue_no_requests() {
        let storage = Probe::with_batch();
        let entries = vec![PendingPackEntry {
            pack_id: pack(1),
            chunks: Vec::new(),
        }];
        assert!(verify_journal_packs(&storage, &entries, 0, 6).is_empty());
        assert_eq!(Probe::count(&storage.batches), 0);
        assert_eq!(Probe::count(&storage.lists), 0);
        assert_eq!(Probe::count(&storage.sizes), 0);
    }

    /// The entry and bytes of a pack sealed by `PackWriter` with three blobs.
    fn sealed_pack(crypto: &dyn vykar_crypto::CryptoEngine) -> (PendingPackEntry, Vec<u8>) {
        use crate::repo::pack::{PackType, PackWriter};
        let mut writer = PackWriter::new(
            PackType::Data,
            1 << 20,
            vykar_types::hash::HashAlgorithm::Blake2b,
        );
        for i in 0..3u8 {
            writer
                .add_blob(ChunkId::from_bytes([i; 32]), vec![i; 20 + usize::from(i)])
                .unwrap();
        }
        let sealed = writer.seal(crypto).unwrap();
        let entry = PendingPackEntry {
            pack_id: sealed.pack_id,
            chunks: sealed
                .entries
                .iter()
                .map(|&(chunk_id, stored_size, pack_offset)| PendingChunkEntry {
                    chunk_id,
                    stored_size,
                    pack_offset,
                })
                .collect(),
        };
        (entry, sealed.data.as_bytes().unwrap().to_vec())
    }

    /// A pack ending in the trailer frame for its chunk count is adopted;
    /// one byte more or less is not.
    #[test]
    fn trailer_pack_is_adopted_by_exact_length() {
        let aes = vykar_crypto::aes_gcm::Aes256GcmEngine::new(
            &[0x11; 32],
            crate::testutil::chunk_hasher_for([0x22; 32]),
        );
        let (entry, data) = sealed_pack(&aes);
        let full = data.len();
        for (len, accepted) in [(full, true), (full - 1, false), (full + 1, false)] {
            let storage = Probe::new();
            let mut bytes = data.clone();
            bytes.resize(len, 0);
            storage
                .inner
                .put(&entry.pack_id.storage_key(), &bytes)
                .unwrap();
            let entries = std::slice::from_ref(&entry);
            let got = verify_journal_packs(&storage, entries, 0, 1);
            assert_eq!(got.contains(&entry.pack_id), accepted, "{len}");
        }
        // The same entry without its trailer (a pack from before trailers).
        let storage = Probe::new();
        let end = expected_pack_len(&entry).unwrap() as usize;
        storage
            .inner
            .put(&entry.pack_id.storage_key(), &data[..end])
            .unwrap();
        let got = verify_journal_packs(&storage, std::slice::from_ref(&entry), 0, 1);
        assert!(got.contains(&entry.pack_id), "no trailer");
    }

    #[test]
    fn expected_len_is_last_blob_end() {
        let e = PendingPackEntry {
            pack_id: PackId::from_bytes([0; 32]),
            chunks: vec![
                PendingChunkEntry {
                    chunk_id: ChunkId::from_bytes([1; 32]),
                    stored_size: 10,
                    pack_offset: 13,
                },
                PendingChunkEntry {
                    chunk_id: ChunkId::from_bytes([2; 32]),
                    stored_size: 5,
                    pack_offset: 27,
                },
            ],
        };
        assert_eq!(expected_pack_len(&e), Some(32));
        let empty = PendingPackEntry {
            pack_id: e.pack_id,
            chunks: Vec::new(),
        };
        assert_eq!(expected_pack_len(&empty), None);
    }

    /// A pack sealed by `PackWriter` with `n` blobs of `pack_type` under
    /// `writer`, its entry and bytes.
    fn sealed_n(
        mut writer: crate::repo::pack::PackWriter,
        seed: u8,
        n: usize,
        crypto: &dyn vykar_crypto::CryptoEngine,
    ) -> (PendingPackEntry, Vec<u8>) {
        for i in 0..n {
            let mut id = [seed; 32];
            id[..4].copy_from_slice(&(i as u32).to_le_bytes());
            writer
                .add_blob(ChunkId::from_bytes(id), vec![seed; 15 + i % 9])
                .unwrap();
        }
        let sealed = writer.seal(crypto).unwrap();
        let entry = PendingPackEntry {
            pack_id: sealed.pack_id,
            chunks: sealed
                .entries
                .iter()
                .map(|&(chunk_id, stored_size, pack_offset)| PendingChunkEntry {
                    chunk_id,
                    stored_size,
                    pack_offset,
                })
                .collect(),
        };
        (entry, sealed.data.as_bytes().unwrap().to_vec())
    }

    fn writer(pack_type: crate::repo::pack::PackType) -> crate::repo::pack::PackWriter {
        crate::repo::pack::PackWriter::new(
            pack_type,
            usize::MAX,
            vykar_types::hash::HashAlgorithm::Blake2b,
        )
    }

    fn det() -> vykar_crypto::testing::DeterministicEngine {
        vykar_crypto::testing::DeterministicEngine::new(crate::testutil::chunk_hasher_for(
            [0xAA; 32],
        ))
    }

    fn chunk_tuples(chunks: &[PendingChunkEntry]) -> Vec<(ChunkId, u32, u64)> {
        chunks
            .iter()
            .map(|c| (c.chunk_id, c.stored_size, c.pack_offset))
            .collect()
    }

    #[test]
    fn journal_pack_matches_the_sealed_length() {
        let crypto = det();
        for n in [1, 3, 1_000] {
            let (entry, data) = sealed_n(writer(crate::repo::pack::PackType::Data), 1, n, &crypto);
            let p = journal_pack(&entry).unwrap();
            assert_eq!(p.pack_id, entry.pack_id);
            assert_eq!(p.pack_len, data.len() as u64, "{n}");
            assert_eq!(p.blobs as usize, n);
        }
        let empty = PendingPackEntry {
            pack_id: pack(1),
            chunks: Vec::new(),
        };
        assert_eq!(journal_pack(&empty), None);
    }

    /// The v3 counterpart of [`fixture`]: 100 packs stored at their
    /// journaled length except 3/4 (one byte short/long) and 5 (missing),
    /// a pack listed twice, one of 0 blobs and a foreign object in storage.
    fn v3_fixture(storage: &Probe) -> (Vec<JournalPack>, HashSet<PackId>) {
        let mut packs = Vec::new();
        let mut exact = HashSet::new();
        for i in 0..100 {
            let len = u64::from(1_000 + i);
            packs.push(JournalPack {
                pack_id: pack(i),
                pack_len: len,
                blobs: 1,
            });
            let stored = match i {
                3 => Some(len - 1),
                4 => Some(len + 1),
                5 => None,
                _ => {
                    exact.insert(pack(i));
                    Some(len)
                }
            };
            if let Some(n) = stored {
                storage
                    .inner
                    .put(&pack(i).storage_key(), &vec![0u8; n as usize])
                    .unwrap();
            }
        }
        // A later duplicate with another length does not override the first.
        packs.push(JournalPack {
            pack_id: pack(0),
            pack_len: 7_000,
            blobs: 1,
        });
        packs.push(JournalPack {
            pack_id: pack(200),
            pack_len: 1_000,
            blobs: 0,
        });
        storage
            .inner
            .put(&pack(500).storage_key(), b"foreign")
            .unwrap();
        (packs, exact)
    }

    #[test]
    fn v3_lengths_accept_exactly_the_journaled_length() {
        let forces = [None, Some(Strategy::PerPack), Some(Strategy::ShardLists)];
        for (name, make) in configs() {
            for force in forces {
                for width in [1, 6] {
                    let storage = make();
                    let (packs, exact) = v3_fixture(&storage);
                    let accepted = verify_journal_pack_lens_with(&storage, &packs, 0, width, force);
                    let ids: HashSet<PackId> = accepted.iter().map(|p| p.pack_id).collect();
                    assert_eq!(accepted.len(), ids.len(), "{name}/{force:?}/{width}");
                    assert_eq!(ids, exact, "{name}/{force:?}/{width}");
                }
            }
        }
    }

    /// A pack listed twice is judged by its first entry alone: a later
    /// entry never rescues a rejected first one, nor replaces an accepted
    /// one's length or blob count.
    #[test]
    fn v3_duplicate_pack_is_judged_by_its_first_entry() {
        let storage = Probe::with_batch();
        for i in 1..=3 {
            storage
                .inner
                .put(&pack(i).storage_key(), &vec![0u8; 1_000])
                .unwrap();
        }
        let good = |i: u32, blobs: u32| JournalPack {
            pack_id: pack(i),
            pack_len: 1_000,
            blobs,
        };
        let packs = [
            // Bad shape, then a good one: rejected.
            JournalPack {
                blobs: 0,
                ..good(1, 1)
            },
            good(1, 1),
            // Good, then good with another count: the first, unchanged.
            good(2, 1),
            good(2, 2),
            // Wrong length, then the right one: rejected.
            JournalPack {
                pack_len: 999,
                ..good(3, 1)
            },
            good(3, 1),
        ];
        for width in [1, 6] {
            assert_eq!(
                verify_journal_pack_lens(&storage, &packs, 0, width),
                vec![good(2, 1)],
                "{width}"
            );
        }
    }

    #[test]
    fn v3_shapes_that_cannot_hold_a_trailer_issue_no_requests() {
        let storage = Probe::with_batch();
        let packs = [
            JournalPack {
                pack_id: pack(1),
                pack_len: 1 << 20,
                blobs: 0,
            },
            JournalPack {
                pack_id: pack(2),
                pack_len: u64::MAX,
                blobs: MAX_TRAILER_ENTRIES as u32 + 1,
            },
            JournalPack {
                pack_id: pack(3),
                pack_len: min_pack_len(2) - 1,
                blobs: 2,
            },
        ];
        assert!(verify_journal_pack_lens(&storage, &packs, 0, 6).is_empty());
        assert_eq!(Probe::count(&storage.batches), 0);
        assert_eq!(Probe::count(&storage.lists), 0);
        assert_eq!(Probe::count(&storage.sizes), 0);
    }

    #[test]
    fn read_journal_trailers_adopts_only_valid_trailers() {
        use crate::repo::pack::PackType;
        let crypto = det();
        for width in [1, 6] {
            let storage = crate::testutil::MemoryBackend::new();
            let mut packs = Vec::new();
            let mut store = |id: PackId, data: &[u8], p: JournalPack| {
                storage.put(&id.storage_key(), data).unwrap();
                packs.push(JournalPack { pack_id: id, ..p });
            };
            let (data_pack, bytes) = sealed_n(writer(PackType::Data), 1, 4, &crypto);
            store(data_pack.pack_id, &bytes, journal_pack(&data_pack).unwrap());
            let (tree_pack, bytes) = sealed_n(writer(PackType::Tree), 2, 3, &crypto);
            store(tree_pack.pack_id, &bytes, journal_pack(&tree_pack).unwrap());

            let repack = crate::repo::pack::PackWriter::new_repack(
                usize::MAX,
                vykar_types::hash::HashAlgorithm::Blake2b,
            );
            let (e, bytes) = sealed_n(repack, 3, 3, &crypto);
            store(e.pack_id, &bytes, journal_pack(&e).unwrap());

            let (e, bytes) = sealed_n(writer(PackType::Data), 4, 12, &crypto);
            let end = expected_pack_len(&e).unwrap();
            store(
                pack(4),
                &bytes[..end as usize],
                JournalPack {
                    pack_id: pack(4),
                    pack_len: end,
                    blobs: 3,
                },
            );

            let (e, mut bytes) = sealed_n(writer(PackType::Data), 5, 3, &crypto);
            let n = bytes.len();
            bytes[n - 30] ^= 1;
            store(pack(5), &bytes, journal_pack(&e).unwrap());

            let (e, mut bytes) = sealed_n(writer(PackType::Data), 6, 3, &crypto);
            crate::repo::pack_trailer::reseal_trailer_body(&mut bytes, &crypto, |b| b[0] = 9);
            store(pack(6), &bytes, journal_pack(&e).unwrap());

            let (e, bytes) = sealed_n(writer(PackType::Data), 8, 3, &crypto);
            store(
                e.pack_id,
                &bytes,
                JournalPack {
                    blobs: 2,
                    ..journal_pack(&e).unwrap()
                },
            );

            // Missing from storage.
            let (e, _) = sealed_n(writer(PackType::Data), 7, 3, &crypto);
            packs.push(journal_pack(&e).unwrap());

            let got = read_journal_trailers(&storage, &crypto, &packs, width, &CancelToken::new());
            assert_eq!(got.len(), 2, "{width}");
            assert_eq!(
                chunk_tuples(&got[&data_pack.pack_id]),
                chunk_tuples(&data_pack.chunks)
            );
            assert_eq!(
                chunk_tuples(&got[&tree_pack.pack_id]),
                chunk_tuples(&tree_pack.chunks)
            );
        }
    }

    #[test]
    fn read_journal_trailers_stops_on_cancel() {
        let crypto = det();
        let (backend, log) = crate::testutil::RecordingBackend::new();
        let (e, bytes) = sealed_n(writer(crate::repo::pack::PackType::Data), 1, 3, &crypto);
        backend.put(&e.pack_id.storage_key(), &bytes).unwrap();
        let cancel = CancelToken::new();
        cancel.cancel();
        let packs = [journal_pack(&e).unwrap()];
        for width in [1, 6] {
            assert!(read_journal_trailers(&backend, &crypto, &packs, width, &cancel).is_empty());
        }
        assert_eq!(log.get_range_count(), 0);
    }
}
