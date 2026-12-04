//! Per-source sections of the file cache and their on-disk encoding.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::dense::{self, DenseTable, EntryMeta};
use super::entry::{CachedChunks, FileCacheEntry, PathHash};
use crate::compress;
use vykar_types::snapshot_id::SnapshotId;

/// A per-source section of the file cache, keyed by source paths.
///
/// Entries decoded from disk live in `base`, a dense table sorted by path
/// hash; entries this process inserts live in `overlay`. The two never share
/// a key: an insert of a key in `base` overwrites it there (`put`),
/// `insert_reread` writes the read cache's copy wherever it is, and
/// `merge_retained` drops the base copy of a key the run inserted. The
/// section is written sorted by path hash with each entry encoded as the
/// derived `Serialize` of earlier binaries did, which read it unchanged.
#[derive(Debug, Clone)]
pub struct CacheSection {
    /// The snapshot ID that anchors this section's validity.
    pub anchor_snapshot_id: SnapshotId,
    /// Loaded entries (decoded from disk; after `absorb_read_sections` the
    /// kept loaded entries), dense and sorted.
    pub(super) base: DenseTable,
    /// Entries inserted in memory by this process; never shares a key with
    /// `base`.
    pub(super) overlay: HashMap<PathHash, FileCacheEntry>,
}

/// Where a section holds an entry.
pub(super) enum Slot<'a> {
    Overlay(&'a FileCacheEntry),
    Base(usize),
}

impl CacheSection {
    pub(super) fn new_empty(anchor_snapshot_id: SnapshotId) -> Self {
        Self {
            anchor_snapshot_id,
            base: DenseTable::default(),
            overlay: HashMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.base.len() + self.overlay.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.base.is_empty() && self.overlay.is_empty()
    }

    pub(super) fn slot(&self, key: &PathHash) -> Option<Slot<'_>> {
        if !self.overlay.is_empty()
            && let Some(entry) = self.overlay.get(key)
        {
            return Some(Slot::Overlay(entry));
        }
        self.base.find(key).map(Slot::Base)
    }

    pub(super) fn meta_of(&self, slot: &Slot<'_>) -> EntryMeta {
        match slot {
            Slot::Overlay(entry) => EntryMeta::of(entry),
            Slot::Base(i) => self.base.meta(*i),
        }
    }

    pub(super) fn chunks_of(&self, slot: &Slot<'_>) -> CachedChunks {
        match slot {
            Slot::Overlay(entry) => entry.chunk_refs.clone(),
            Slot::Base(i) => self.base.chunks(*i),
        }
    }

    /// Insert or overwrite: in `base` when the key is there, else in
    /// `overlay`.
    pub(super) fn put(&mut self, key: PathHash, entry: FileCacheEntry) {
        match self.base.find(&key) {
            Some(i) => self.base.set(i, entry),
            None => {
                self.overlay.insert(key, entry);
            }
        }
    }

    /// Every entry, in key order (tests).
    #[cfg(test)]
    pub(super) fn iter_entries(&self) -> Vec<(PathHash, FileCacheEntry)> {
        let mut all: Vec<(PathHash, FileCacheEntry)> = self.base.iter().collect();
        all.extend(self.overlay.iter().map(|(k, e)| (*k, e.clone())));
        all.sort_unstable_by_key(|(k, _)| *k);
        all
    }
}

impl Serialize for CacheSection {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("CacheSection", 2)?;
        st.serialize_field("anchor_snapshot_id", &self.anchor_snapshot_id)?;
        st.serialize_field(
            "entries",
            &SortedEntries {
                base: &self.base,
                overlay: &self.overlay,
            },
        )?;
        st.end()
    }
}

/// A section's entries as one msgpack map sorted by key: the encoding of
/// the derived `HashMap` field of earlier binaries, entry by entry, in
/// key order instead of hash-map order.
struct SortedEntries<'a> {
    base: &'a DenseTable,
    overlay: &'a HashMap<PathHash, FileCacheEntry>,
}

/// One entry of a merge walk over [`SortedEntries`].
enum SortedItem<'a> {
    Base(usize),
    Overlay(&'a FileCacheEntry),
}

/// Visit the entries of `base` and of the sorted `overlay` in key order. A
/// key in both (which the disjointness of a section rules out) is visited
/// once, with the overlay's value.
fn walk_sorted<'a, E>(
    base: &DenseTable,
    overlay: &[(PathHash, &'a FileCacheEntry)],
    mut f: impl FnMut(PathHash, SortedItem<'a>) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let mut i = 0;
    let mut overlay = overlay.iter().peekable();
    loop {
        let base_key = (i < base.len()).then(|| base.key(i));
        match (base_key, overlay.peek()) {
            (None, None) => return Ok(()),
            (Some(bk), None) => {
                f(bk, SortedItem::Base(i))?;
                i += 1;
            }
            (None, Some(&&(ok, entry))) => {
                f(ok, SortedItem::Overlay(entry))?;
                overlay.next();
            }
            (Some(bk), Some(&&(ok, entry))) => match bk.cmp(&ok) {
                std::cmp::Ordering::Less => {
                    f(bk, SortedItem::Base(i))?;
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    f(ok, SortedItem::Overlay(entry))?;
                    overlay.next();
                }
                std::cmp::Ordering::Equal => {
                    debug_assert_ne!(bk, ok, "file cache section: key in base and overlay");
                    f(ok, SortedItem::Overlay(entry))?;
                    i += 1;
                    overlay.next();
                }
            },
        }
    }
}

impl Serialize for SortedEntries<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        // Keys copied inline, so the sort compares contiguous bytes.
        let mut overlay: Vec<(PathHash, &FileCacheEntry)> =
            self.overlay.iter().map(|(k, e)| (*k, e)).collect();
        overlay.sort_unstable_by_key(|(k, _)| *k);
        // Count with the same walk that writes, so the length prefix always
        // matches the entries written.
        let mut count = 0usize;
        walk_sorted::<std::convert::Infallible>(self.base, &overlay, |_, _| {
            count += 1;
            Ok(())
        })
        .unwrap_or_else(|never| match never {});
        let mut map = s.serialize_map(Some(count))?;
        walk_sorted(self.base, &overlay, |key, item| match item {
            SortedItem::Base(i) => map.serialize_entry(&key, &self.base.entry(i)),
            SortedItem::Overlay(entry) => map.serialize_entry(&key, entry),
        })?;
        map.end()
    }
}

/// The wire shape of a [`CacheSection`] (array or map form, as the derive
/// of earlier binaries read and wrote it).
#[derive(Deserialize)]
#[serde(rename = "CacheSection")]
struct CacheSectionWire {
    anchor_snapshot_id: SnapshotId,
    #[serde(deserialize_with = "deserialize_dense_entries")]
    entries: DenseTable,
}

impl<'de> Deserialize<'de> for CacheSection {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let wire = CacheSectionWire::deserialize(d)?;
        Ok(CacheSection {
            anchor_snapshot_id: wire.anchor_snapshot_id,
            base: wire.entries,
            overlay: HashMap::new(),
        })
    }
}

/// Decode a section's entry map into a [`DenseTable`], pre-sized from the
/// msgpack length prefix so the records are allocated once. Keys are
/// distinct 16-byte path hashes (incompressible), so a genuine section
/// costs at least 16 input bytes per entry; see [`compress::presize`] for
/// the bound. A file in an older binary's hash-map order is sorted once
/// here; a repeated key fails the decode.
///
/// The chunk lists of the section's entries claim from the same budget (32
/// bytes per ref of a list of two or more, see
/// `cached_chunks_serde::many_capacity`), after this table's claim. A
/// genuine input pays for both: each entry carries its 16-byte path hash and
/// each listed ref its 32-byte chunk id, all random, so honest data whose
/// ids are distinct cannot exhaust the budget. Repeated chunk ids (duplicate
/// files, long runs of identical chunks) can compress below that under zstd;
/// claims past the budget then fall back to growing by doubling, never to a
/// decode error. A chunk list that grew is shrunk to its length, so its
/// resident size stays exact; only a later section's table can still end up
/// grown by doubling.
fn deserialize_dense_entries<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<DenseTable, D::Error> {
    struct EntriesVisitor;

    impl<'de> serde::de::Visitor<'de> for EntriesVisitor {
        type Value = DenseTable;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of file cache entries")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut access: A,
        ) -> std::result::Result<DenseTable, A::Error> {
            let cap = compress::presize::claim_vec_capacity::<dense::DenseRecord>(
                access.size_hint(),
                std::mem::size_of::<PathHash>(),
            );
            let mut records = Vec::with_capacity(cap);
            let mut side = Vec::new();
            while let Some((key, entry)) = access.next_entry::<PathHash, FileCacheEntry>()? {
                if records.len() >= dense::MAX_DENSE_ENTRIES {
                    return Err(serde::de::Error::custom(
                        "file cache section exceeds the dense table limit",
                    ));
                }
                DenseTable::push_decoded(&mut records, &mut side, key, entry);
            }
            DenseTable::from_decoded(records, side).map_err(serde::de::Error::custom)
        }
    }

    deserializer.deserialize_map(EntriesVisitor)
}
