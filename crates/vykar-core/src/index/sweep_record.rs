//! The sweep record: what one mark-and-sweep found. Stored under
//! `index.d/<64 hex>` (tag `SweepRecord`, context `b"index.d/sweep"`, a
//! zstd-compressed msgpack map), named by the head's `sweep.record`.
//! Informational: nothing that decides liveness reads it. A body that is not
//! a map is damage; a map of another `version` is refused by version.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use vykar_types::error::{Result, VykarError};

/// The only sweep record version this binary reads and writes.
pub const SWEEP_RECORD_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepRecord {
    pub version: u32,
    /// Generation of the head that names it (wire key `gen`).
    #[serde(rename = "gen")]
    pub generation: u64,
    /// The client's clock; informational.
    pub time: DateTime<Utc>,
    /// Snapshot IDs marked, sorted by bytes; each a 32-byte bin.
    pub snapshots: Vec<serde_bytes::ByteBuf>,
    /// Tree chunks the mark walked.
    pub tree_chunks: u64,
    /// Entries kept (marked) and their stored bytes.
    pub entries_live: u64,
    pub bytes_live: u64,
    /// Entries this sweep removed and their stored bytes. Unmarked entries
    /// it kept because a young backup segment added them (the young-segment
    /// rule) are in neither count.
    pub entries_removed: u64,
    pub bytes_removed: u64,
    /// Chunk references decoded.
    pub references: u64,
    /// Sum of stored size times references, counted with snapshot
    /// multiplicity (what `info` shows as "Referenced").
    pub referenced_bytes: u64,
}

impl SweepRecord {
    /// Serialize as a msgpack map with the field names as keys.
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(rmp_serde::to_vec_named(self)?)
    }

    /// Deserialize. The record is a msgpack map (what [`encode`](Self::encode)
    /// writes); any other shape, a positional array included, is
    /// `InvalidFormat` (damage, like any other decode failure). A map of
    /// another version is `UnsupportedVersion(version)`, read from `version`
    /// alone first so a newer record whose other fields changed is refused by
    /// version rather than with a parse error; other failures are decode
    /// errors.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct VersionOnly {
            version: u32,
        }
        // fixmap, map16, map32
        if !matches!(bytes.first(), Some(0x80..=0x8f | 0xde | 0xdf)) {
            return Err(VykarError::InvalidFormat(
                "sweep record is not a msgpack map".into(),
            ));
        }
        if let Ok(v) = rmp_serde::from_slice::<VersionOnly>(bytes)
            && v.version != SWEEP_RECORD_VERSION
        {
            return Err(VykarError::UnsupportedVersion(v.version));
        }
        let record: Self = rmp_serde::from_slice(bytes)?;
        if record.version != SWEEP_RECORD_VERSION {
            return Err(VykarError::UnsupportedVersion(record.version));
        }
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> SweepRecord {
        SweepRecord {
            version: SWEEP_RECORD_VERSION,
            generation: 4,
            time: DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
            snapshots: vec![
                serde_bytes::ByteBuf::from(vec![1; 32]),
                serde_bytes::ByteBuf::from(vec![2; 32]),
            ],
            tree_chunks: 3,
            entries_live: 10,
            bytes_live: 1000,
            entries_removed: 2,
            bytes_removed: 200,
            references: 12,
            referenced_bytes: 1500,
        }
    }

    /// REC-1.
    #[test]
    fn round_trips_and_refuses_other_versions() {
        let rec = sample();
        let bytes = rec.encode().unwrap();
        assert!((0x80..=0x8f).contains(&bytes[0]) || bytes[0] == 0xde);
        assert_eq!(SweepRecord::decode(&bytes).unwrap(), rec);

        let mut newer = sample();
        newer.version = 2;
        assert!(matches!(
            SweepRecord::decode(&newer.encode().unwrap()),
            Err(VykarError::UnsupportedVersion(2))
        ));
        assert!(SweepRecord::decode(&[0xc0]).is_err());

        let mut older = sample();
        older.version = 0;
        assert!(matches!(
            SweepRecord::decode(&older.encode().unwrap()),
            Err(VykarError::UnsupportedVersion(0))
        ));
        assert!(SweepRecord::decode(&[]).is_err());
    }

    /// fuzz_sweep_record findings (2026-12-05): positional arrays of
    /// version 0 that decoded (any version passed as an array) and then
    /// failed to decode once re-encoded as a map. Every non-map body is
    /// damage, whatever its version, including a positional encoding of a
    /// current record.
    #[test]
    fn refuses_records_that_are_not_maps() {
        const FUZZ_CRASHES: [&[u8]; 3] = [
            // crash-15083d2adbbb1604a52e1e89418890faaa5ccf42 (57 bytes)
            &[
                0xdd, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0xb4, 0x38, 0x39, 0x31, 0x36, 0x2d, 0x30,
                0x33, 0x2d, 0x30, 0x32, 0x54, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x5a,
                0xdc, 0x00, 0x00, 0xce, 0x30, 0xce, 0xce, 0xce, 0x00, 0xce, 0x30, 0xce, 0xce, 0xce,
                0xce, 0xd1, 0x26, 0xce, 0xce, 0xce, 0x32, 0x31, 0x31, 0xdc, 0x1f, 0x6e, 0x1f, 0x6e,
                0x1f,
            ],
            // crash-299d96eb79e193bf3c8739223eb7c39f9036dad6 (68 bytes)
            &[
                0xdd, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0xb4, 0x38, 0x39, 0x31, 0x36, 0x2d, 0x30,
                0x33, 0x2d, 0x30, 0x32, 0x54, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x5a,
                0xdc, 0x00, 0x00, 0xce, 0xce, 0xce, 0xce, 0xce, 0x72, 0x65, 0x66, 0x65, 0x72, 0x65,
                0x6e, 0x63, 0x65, 0x64, 0x5f, 0x62, 0x79, 0x74, 0x65, 0x73, 0xce, 0xce, 0xce, 0xce,
                0x32, 0x31, 0x31, 0x28, 0xe7, 0x65, 0xca, 0x5f, 0x87, 0x8b, 0x00, 0x00,
            ],
            // crash-e8e2049ec699c35d27247f34129ea52bf106dde1 (50 bytes)
            &[
                0xdd, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0xb4, 0x38, 0x39, 0x31, 0x37, 0x2d, 0x30,
                0x33, 0x2d, 0x30, 0x32, 0x54, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x7a,
                0xdc, 0x00, 0x00, 0xce, 0x10, 0xce, 0xce, 0xce, 0xce, 0xce, 0xce, 0xce, 0x32, 0x31,
                0x31, 0x0c, 0x65, 0x66, 0x65, 0x72, 0x65, 0x6e,
            ],
        ];
        let current_positional = rmp_serde::to_vec(&sample()).unwrap();
        let mut older = sample();
        older.version = 0;
        let older_positional = rmp_serde::to_vec(&older).unwrap();
        for bytes in FUZZ_CRASHES
            .iter()
            .copied()
            .chain([current_positional.as_slice(), older_positional.as_slice()])
        {
            let err = SweepRecord::decode(bytes).unwrap_err();
            // InvalidFormat is object damage: pinned by `object_damage_classification`
            // in `repo/index_store/tests.rs`.
            assert!(matches!(err, VykarError::InvalidFormat(_)), "{err:?}");
        }
    }
}
