#![no_main]
//! `sessions/<id>.index`: written by other clients, read during crash
//! recovery. Covers the version-3, version-2 and legacy shapes.

use std::collections::HashSet;

use libfuzzer_sys::fuzz_target;
use vykar_core::index::{
    DecodedJournal, PENDING_JOURNAL_V2, PENDING_JOURNAL_VERSION, PendingIndexJournal,
    decode_pending_journal, encode_pending_journal, encode_pending_journal_v2,
};

fuzz_target!(|data: &[u8]| {
    let entries = match decode_pending_journal(data) {
        Ok(DecodedJournal::V2(entries)) => entries,
        Ok(DecodedJournal::V3(packs)) => {
            // Re-encoding is a fixed point.
            let encoded = encode_pending_journal(&packs).unwrap();
            let Ok(DecodedJournal::V3(again)) = decode_pending_journal(&encoded) else {
                panic!("re-encoded journal does not decode as v3");
            };
            assert_eq!(again, packs);
            assert_eq!(encode_pending_journal(&again).unwrap(), encoded);
            return;
        }
        Ok(DecodedJournal::Unknown(version)) => {
            assert!(version != PENDING_JOURNAL_V2 && version != PENDING_JOURNAL_VERSION);
            return;
        }
        Ok(DecodedJournal::Legacy) | Err(_) => return,
    };

    // Re-encoding is a fixed point.
    let encoded = encode_pending_journal_v2(&entries).unwrap();
    let Ok(DecodedJournal::V2(again)) = decode_pending_journal(&encoded) else {
        panic!("re-encoded journal does not decode as v2");
    };
    assert_eq!(encode_pending_journal_v2(&again).unwrap(), encoded);

    // Recovery seeds the session's journal pack by pack; a later entry for
    // the same pack replaces the earlier one.
    let distinct: HashSet<_> = entries.iter().map(|e| e.pack_id).collect();
    let mut journal = PendingIndexJournal::new();
    for entry in entries {
        journal.record_pack(entry.pack_id, entry.chunks);
    }
    assert_eq!(journal.len(), distinct.len());
    let wire = journal.to_wire();
    let encoded = encode_pending_journal_v2(&wire).unwrap();
    let Ok(DecodedJournal::V2(round)) = decode_pending_journal(&encoded) else {
        panic!("journal written after recovery does not decode as v2");
    };
    assert_eq!(round.len(), distinct.len());
});
