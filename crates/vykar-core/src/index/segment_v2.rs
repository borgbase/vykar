//! Keyed index segment, body version 2: what one index write changed, by
//! chunk ID. Segments name no predecessor; a head applies them over its base
//! in its order.
//!
//! Layout (before compression; all integers little-endian):
//!
//! ```text
//! version       u8 = 2
//! kind          u8 (0 backup, 1 maintenance)
//! reserved      [u8; 2] = 0
//! pack_count    u32
//! additions     u32
//! removals      u32
//! relocations   u32
//! packs         pack_count  × { pack_id [32], trailer_len u32 }
//! additions     additions   × { chunk_id [32], pack_slot u32, pack_offset u32, stored_size u32 }
//! removals      removals    × { chunk_id [32] }
//! relocations   relocations × { chunk_id [32], pack_slot u32, pack_offset u32, stored_size u32 }
//! ```
//!
//! Canonical: each section strictly increasing by chunk ID, a chunk ID in
//! at most one section, packs strictly increasing and each referenced by an
//! addition or a relocation, the length exact, and not empty (no writer
//! writes an empty segment). A backup segment only adds. Violations are
//! `InvalidFormat`; a version other than 2 is `UnsupportedVersion`.
//!
//! No section is reserved for later use: a new section (a two-phase
//! sweep's condemned entries, a list of reused chunks) is a new body
//! version, which this binary refuses by version, and is named by a head
//! feature so that older binaries refuse the index before they read or
//! write it (architecture.md, Segmented Index: the sweep is single-phase).

// Every slice is taken at an offset computed from counts checked against the
// body's length first.
#![allow(clippy::indexing_slicing)]

use vykar_types::chunk_id::ChunkId;
use vykar_types::error::{Result, VykarError};
use vykar_types::pack_id::PackId;

use super::base_v2::offset_u32;
use super::head::SegmentKind;

pub(crate) const SEGMENT_V2_VERSION: u8 = 2;
const HEADER_LEN: usize = 20;
const PACK_LEN: usize = 36;
const LOCATED_LEN: usize = 44;
const REMOVAL_LEN: usize = 32;

fn invalid(msg: impl Into<String>) -> VykarError {
    VykarError::InvalidFormat(format!("index segment: {}", msg.into()))
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

fn id_at(b: &[u8], at: usize) -> [u8; 32] {
    b[at..at + 32].try_into().expect("32 bytes")
}

/// Where a chunk is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Location {
    pub pack_id: PackId,
    pub pack_offset: u64,
    pub stored_size: u32,
}

/// A decoded keyed segment, pack slots resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentBody {
    pub kind: SegmentKind,
    /// Sorted by chunk ID.
    pub additions: Vec<(ChunkId, Location)>,
    /// Sorted.
    pub removals: Vec<ChunkId>,
    /// Sorted by chunk ID.
    pub relocations: Vec<(ChunkId, Location)>,
    /// The trailer length of every pack an addition or relocation names,
    /// sorted by pack ID.
    pub pack_trailers: Vec<(PackId, u32)>,
}

fn strictly_increasing(mut ids: impl Iterator<Item = ChunkId>) -> bool {
    let Some(mut prev) = ids.next() else {
        return true;
    };
    for id in ids {
        if prev.as_bytes() >= id.as_bytes() {
            return false;
        }
        prev = id;
    }
    true
}

/// The first ID of `b` that `a` holds; both strictly increasing.
fn first_common(
    a: impl Iterator<Item = ChunkId>,
    b: impl Iterator<Item = ChunkId>,
) -> Option<ChunkId> {
    let mut a = a.peekable();
    for id in b {
        while a.next_if(|x| x.as_bytes() < id.as_bytes()).is_some() {}
        match a.peek() {
            None => return None,
            Some(x) if *x == id => return Some(id),
            Some(_) => {}
        }
    }
    None
}

/// The canonical-form rules of the module docs up to the pack table's
/// order, over the sections' chunk IDs and the table's pack IDs; each
/// section is read once per rule, nothing is collected. A chunk in two
/// sections is reported as the first one in additions, removals,
/// relocations order whose ID an earlier section holds.
fn check_sections<A, R, L>(
    kind: SegmentKind,
    additions: impl Fn() -> A,
    removals: impl Fn() -> R,
    relocations: impl Fn() -> L,
    packs: impl Iterator<Item = PackId>,
) -> Result<()>
where
    A: Iterator<Item = ChunkId>,
    R: Iterator<Item = ChunkId>,
    L: Iterator<Item = ChunkId>,
{
    if additions().next().is_none() && removals().next().is_none() && relocations().next().is_none()
    {
        return Err(invalid("no changes"));
    }
    if kind == SegmentKind::Backup
        && (removals().next().is_some() || relocations().next().is_some())
    {
        return Err(invalid("a backup segment changes existing entries"));
    }
    if !strictly_increasing(additions())
        || !strictly_increasing(removals())
        || !strictly_increasing(relocations())
    {
        return Err(invalid("a section is not strictly increasing"));
    }
    // Sorted sections: a relocation in both earlier sections is found
    // twice, and the smaller ID is the earlier relocation.
    let shared = first_common(additions(), removals()).or_else(|| {
        [
            first_common(additions(), relocations()),
            first_common(removals(), relocations()),
        ]
        .into_iter()
        .flatten()
        .min_by(|a, b| a.as_bytes().cmp(b.as_bytes()))
    });
    if let Some(id) = shared {
        return Err(invalid(format!("chunk {id} in more than one section")));
    }
    let mut packs = packs.peekable();
    while let Some(p) = packs.next() {
        if packs.peek().is_some_and(|q| p.as_bytes() >= q.as_bytes()) {
            return Err(invalid("pack table not strictly increasing"));
        }
    }
    Ok(())
}

impl SegmentBody {
    /// A segment of `kind` with no changes.
    pub fn empty(kind: SegmentKind) -> Self {
        Self {
            kind,
            additions: Vec::new(),
            removals: Vec::new(),
            relocations: Vec::new(),
            pack_trailers: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.additions.is_empty() && self.removals.is_empty() && self.relocations.is_empty()
    }

    /// Additions + removals + relocations (what `SegmentRef::entries` says).
    pub fn entries(&self) -> u64 {
        (self.additions.len() + self.removals.len() + self.relocations.len()) as u64
    }

    /// The canonical-form rules of the module docs.
    pub fn validate(&self) -> Result<()> {
        check_sections(
            self.kind,
            || self.additions.iter().map(|(id, _)| *id),
            || self.removals.iter().copied(),
            || self.relocations.iter().map(|(id, _)| *id),
            self.pack_trailers.iter().map(|(p, _)| *p),
        )?;
        let mut referenced = vec![false; self.pack_trailers.len()];
        for (id, loc) in self.additions.iter().chain(self.relocations.iter()) {
            offset_u32(id, loc.pack_offset)?;
            let slot = self
                .slot_of(&loc.pack_id)
                .ok_or_else(|| invalid(format!("pack {} not in the pack table", loc.pack_id)))?;
            referenced[slot] = true;
        }
        if referenced.iter().any(|r| !r) {
            return Err(invalid("a pack of the table is not referenced"));
        }
        Ok(())
    }

    fn slot_of(&self, pack: &PackId) -> Option<usize> {
        self.pack_trailers
            .binary_search_by(|(p, _)| p.as_bytes().cmp(pack.as_bytes()))
            .ok()
    }

    /// The length of the canonical body.
    pub(crate) fn encoded_len(&self) -> usize {
        HEADER_LEN
            + PACK_LEN * self.pack_trailers.len()
            + LOCATED_LEN * (self.additions.len() + self.relocations.len())
            + REMOVAL_LEN * self.removals.len()
    }

    /// The canonical body; [`Self::validate`] first.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_to(&mut out)?;
        Ok(out)
    }

    /// [`Self::encode`] into `w`, so a writer that compresses as it goes
    /// needs no copy of the whole body.
    pub(crate) fn encode_to(&self, w: &mut impl std::io::Write) -> Result<()> {
        self.validate()?;
        let count = |n: usize| u32::try_from(n).map_err(|_| invalid("section too large"));
        let mut header = [0u8; HEADER_LEN];
        header[0] = SEGMENT_V2_VERSION;
        header[1] = u8::from(self.kind);
        for (i, n) in [
            self.pack_trailers.len(),
            self.additions.len(),
            self.removals.len(),
            self.relocations.len(),
        ]
        .into_iter()
        .enumerate()
        {
            header[4 + 4 * i..8 + 4 * i].copy_from_slice(&count(n)?.to_le_bytes());
        }
        w.write_all(&header)?;
        for (pack, trailer_len) in &self.pack_trailers {
            let mut rec = [0u8; PACK_LEN];
            rec[..32].copy_from_slice(pack.as_bytes());
            rec[32..].copy_from_slice(&trailer_len.to_le_bytes());
            w.write_all(&rec)?;
        }
        let located = |w: &mut dyn std::io::Write, id: &ChunkId, loc: &Location| -> Result<()> {
            let slot = self.slot_of(&loc.pack_id).expect("validated") as u32;
            let mut rec = [0u8; LOCATED_LEN];
            rec[..32].copy_from_slice(id.as_bytes());
            rec[32..36].copy_from_slice(&slot.to_le_bytes());
            rec[36..40].copy_from_slice(&offset_u32(id, loc.pack_offset)?.to_le_bytes());
            rec[40..].copy_from_slice(&loc.stored_size.to_le_bytes());
            w.write_all(&rec)?;
            Ok(())
        };
        for (id, loc) in &self.additions {
            located(w, id, loc)?;
        }
        for id in &self.removals {
            w.write_all(id.as_bytes())?;
        }
        for (id, loc) in &self.relocations {
            located(w, id, loc)?;
        }
        Ok(())
    }

    /// Decode and validate a body. `max_entries` (the head's
    /// `SegmentRef::entries`) bounds the header counts before anything is
    /// allocated.
    pub fn decode(body: &[u8], max_entries: u64) -> Result<Self> {
        Ok(SegmentBytes::parse(body, max_entries)?.to_body())
    }
}

/// The sections of a canonical segment, each in its order and every entry
/// with its pack resolved: what applying a segment reads, from a decoded
/// [`SegmentBody`] or in place from checked [`SegmentBytes`].
pub(crate) trait SegmentSections {
    fn addition_count(&self) -> usize;
    fn iter_additions(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_;
    fn iter_removals(&self) -> impl Iterator<Item = ChunkId> + '_;
    fn iter_relocations(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_;
    fn iter_pack_trailers(&self) -> impl Iterator<Item = (PackId, u32)> + '_;
}

impl SegmentSections for SegmentBody {
    fn addition_count(&self) -> usize {
        self.additions.len()
    }

    fn iter_additions(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        self.additions.iter().copied()
    }

    fn iter_removals(&self) -> impl Iterator<Item = ChunkId> + '_ {
        self.removals.iter().copied()
    }

    fn iter_relocations(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        self.relocations.iter().copied()
    }

    fn iter_pack_trailers(&self) -> impl Iterator<Item = (PackId, u32)> + '_ {
        self.pack_trailers.iter().copied()
    }
}

/// A body that passed every check of [`SegmentBody::decode`], read in
/// place: 44 bytes per located entry where the decoded form takes 80, and
/// no second copy of the segment while it is applied.
pub struct SegmentBytes<B = Vec<u8>> {
    body: B,
    kind: SegmentKind,
    packs: usize,
    additions: usize,
    removals: usize,
    relocations: usize,
}

impl<B: AsRef<[u8]>> SegmentBytes<B> {
    /// Check a body by the rules of [`SegmentBody::decode`], in its order
    /// and with its errors. `max_entries` (the head's
    /// `SegmentRef::entries`) bounds the header counts before the body is
    /// read further.
    pub fn parse(body: B, max_entries: u64) -> Result<Self> {
        let b = body.as_ref();
        if let Some(&v) = b.first()
            && v != SEGMENT_V2_VERSION
        {
            return Err(VykarError::UnsupportedVersion(u32::from(v)));
        }
        if b.len() < HEADER_LEN {
            return Err(invalid("truncated header"));
        }
        let kind = SegmentKind::try_from(b[1]).map_err(invalid)?;
        if b[2..4] != [0, 0] {
            return Err(invalid("reserved bytes are not zero"));
        }
        let packs = u64::from(u32_at(b, 4));
        let adds = u64::from(u32_at(b, 8));
        let rems = u64::from(u32_at(b, 12));
        let rels = u64::from(u32_at(b, 16));
        if adds + rems + rels > max_entries {
            return Err(invalid(format!(
                "{} entries, more than the head's {max_entries}",
                adds + rems + rels
            )));
        }
        if packs > adds + rels {
            return Err(invalid("more packs than located entries"));
        }
        let expected = HEADER_LEN as u64
            + PACK_LEN as u64 * packs
            + LOCATED_LEN as u64 * (adds + rels)
            + REMOVAL_LEN as u64 * rems;
        if expected != b.len() as u64 {
            return Err(invalid(format!(
                "length {} does not match its counts",
                b.len()
            )));
        }
        // Every count fits the body's length, so in usize.
        let seg = Self {
            kind,
            packs: packs as usize,
            additions: adds as usize,
            removals: rems as usize,
            relocations: rels as usize,
            body,
        };
        for slot in seg.slots() {
            if slot >= seg.packs {
                return Err(invalid(format!("pack slot {slot} out of range")));
            }
        }
        check_sections(
            seg.kind,
            || seg.located_ids(seg.additions_at(), seg.additions),
            || seg.removal_ids(),
            || seg.located_ids(seg.relocations_at(), seg.relocations),
            seg.iter_pack_trailers().map(|(p, _)| p),
        )?;
        let mut referenced = vec![false; seg.packs];
        for slot in seg.slots() {
            referenced[slot] = true;
        }
        if referenced.iter().any(|r| !r) {
            return Err(invalid("a pack of the table is not referenced"));
        }
        Ok(seg)
    }

    pub fn kind(&self) -> SegmentKind {
        self.kind
    }

    /// Additions + removals + relocations (what `SegmentRef::entries` says).
    pub fn entries(&self) -> u64 {
        (self.additions + self.removals + self.relocations) as u64
    }

    /// The decoded body.
    pub(crate) fn to_body(&self) -> SegmentBody {
        SegmentBody {
            kind: self.kind,
            additions: self.iter_additions().collect(),
            removals: self.iter_removals().collect(),
            relocations: self.iter_relocations().collect(),
            pack_trailers: self.iter_pack_trailers().collect(),
        }
    }

    fn additions_at(&self) -> usize {
        HEADER_LEN + PACK_LEN * self.packs
    }

    fn removals_at(&self) -> usize {
        self.additions_at() + LOCATED_LEN * self.additions
    }

    fn relocations_at(&self) -> usize {
        self.removals_at() + REMOVAL_LEN * self.removals
    }

    /// The pack slot of every addition, then of every relocation.
    fn slots(&self) -> impl Iterator<Item = usize> + '_ {
        let b = self.body.as_ref();
        let located = |at: usize, n: usize| (0..n).map(move |i| at + LOCATED_LEN * i);
        located(self.additions_at(), self.additions)
            .chain(located(self.relocations_at(), self.relocations))
            .map(move |at| u32_at(b, at + 32) as usize)
    }

    fn located_ids(&self, at: usize, n: usize) -> impl Iterator<Item = ChunkId> + '_ {
        let b = self.body.as_ref();
        (0..n).map(move |i| ChunkId::from_bytes(id_at(b, at + LOCATED_LEN * i)))
    }

    fn removal_ids(&self) -> impl Iterator<Item = ChunkId> + '_ {
        let b = self.body.as_ref();
        let at = self.removals_at();
        (0..self.removals).map(move |i| ChunkId::from_bytes(id_at(b, at + REMOVAL_LEN * i)))
    }

    /// The located entries of `n` records from `at`; every slot was
    /// checked by [`Self::parse`].
    fn located(&self, at: usize, n: usize) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        let b = self.body.as_ref();
        (0..n).map(move |i| {
            let at = at + LOCATED_LEN * i;
            let slot = u32_at(b, at + 32) as usize;
            let loc = Location {
                pack_id: PackId::from_bytes(id_at(b, HEADER_LEN + PACK_LEN * slot)),
                pack_offset: u64::from(u32_at(b, at + 36)),
                stored_size: u32_at(b, at + 40),
            };
            (ChunkId::from_bytes(id_at(b, at)), loc)
        })
    }
}

impl<B: AsRef<[u8]>> SegmentSections for SegmentBytes<B> {
    fn addition_count(&self) -> usize {
        self.additions
    }

    fn iter_additions(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        self.located(self.additions_at(), self.additions)
    }

    fn iter_removals(&self) -> impl Iterator<Item = ChunkId> + '_ {
        self.removal_ids()
    }

    fn iter_relocations(&self) -> impl Iterator<Item = (ChunkId, Location)> + '_ {
        self.located(self.relocations_at(), self.relocations)
    }

    fn iter_pack_trailers(&self) -> impl Iterator<Item = (PackId, u32)> + '_ {
        let b = self.body.as_ref();
        (0..self.packs).map(move |i| {
            let at = HEADER_LEN + PACK_LEN * i;
            (PackId::from_bytes(id_at(b, at)), u32_at(b, at + 32))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn cid(b: u8) -> ChunkId {
        ChunkId::from_bytes([b; 32])
    }

    fn loc(p: u8, off: u64, size: u32) -> Location {
        Location {
            pack_id: PackId::from_bytes([p; 32]),
            pack_offset: off,
            stored_size: size,
        }
    }

    fn backup() -> SegmentBody {
        SegmentBody {
            kind: SegmentKind::Backup,
            additions: vec![(cid(1), loc(9, 10, 100)), (cid(2), loc(9, 20, 200))],
            removals: Vec::new(),
            relocations: Vec::new(),
            pack_trailers: vec![(PackId::from_bytes([9; 32]), 123)],
        }
    }

    fn maintenance() -> SegmentBody {
        SegmentBody {
            kind: SegmentKind::Maintenance,
            additions: vec![(cid(1), loc(8, 10, 100))],
            removals: vec![cid(2), cid(3)],
            relocations: vec![(cid(4), loc(9, 0, 7))],
            pack_trailers: vec![
                (PackId::from_bytes([8; 32]), 0),
                (PackId::from_bytes([9; 32]), 55),
            ],
        }
    }

    /// SEG-1.
    #[test]
    fn round_trips() {
        for seg in [backup(), maintenance()] {
            let body = seg.encode().unwrap();
            assert_eq!(body[0], SEGMENT_V2_VERSION);
            let decoded = SegmentBody::decode(&body, seg.entries()).unwrap();
            assert_eq!(decoded, seg);
            assert_eq!(decoded.encode().unwrap(), body);
        }
        assert_eq!(maintenance().entries(), 4);
    }

    /// SEG-2.
    #[test]
    fn invalid_segments_are_refused() {
        let invalid = |s: SegmentBody| matches!(s.encode(), Err(VykarError::InvalidFormat(_)));
        let mut s = backup();
        s.removals.push(cid(5));
        assert!(invalid(s), "backup with a removal");
        let mut s = backup();
        s.relocations.push((cid(5), loc(9, 0, 1)));
        assert!(invalid(s), "backup with a relocation");
        let mut s = maintenance();
        s.removals = vec![cid(1)];
        assert!(invalid(s), "chunk in two sections");
        assert!(invalid(SegmentBody::empty(SegmentKind::Maintenance)));
        let mut s = backup();
        s.additions.reverse();
        assert!(invalid(s), "unsorted");
        let mut s = backup();
        s.pack_trailers.push((PackId::from_bytes([10; 32]), 0));
        assert!(invalid(s), "unreferenced pack");
        let mut s = backup();
        s.pack_trailers.clear();
        assert!(invalid(s), "pack missing from the table");

        let mut body = backup().encode().unwrap();
        body[1] = 2;
        assert!(matches!(
            SegmentBody::decode(&body, 10),
            Err(VykarError::InvalidFormat(_))
        ));
        let mut body = backup().encode().unwrap();
        body[0] = 1;
        assert!(matches!(
            SegmentBody::decode(&body, 10),
            Err(VykarError::UnsupportedVersion(1))
        ));
        let mut body = backup().encode().unwrap();
        body.push(0);
        assert!(SegmentBody::decode(&body, 10).is_err());
        let mut body = backup().encode().unwrap();
        body[3] = 1;
        assert!(SegmentBody::decode(&body, 10).is_err());
    }

    /// A chunk in two sections is refused naming the first one met in
    /// section order (additions, removals, relocations).
    #[test]
    fn a_chunk_in_two_sections_is_named() {
        let named = |s: SegmentBody| s.encode().unwrap_err().to_string();
        let mut s = maintenance();
        s.relocations = vec![(cid(1), loc(9, 0, 7)), (cid(3), loc(9, 0, 7))];
        let err = named(s);
        assert!(err.contains(&cid(1).to_string()), "{err}");
        let mut s = maintenance();
        s.removals = vec![cid(1), cid(2)];
        s.relocations = vec![(cid(2), loc(9, 0, 7))];
        let err = named(s);
        assert!(err.contains(&cid(1).to_string()), "{err}");
        let mut s = maintenance();
        s.relocations = vec![(cid(3), loc(9, 0, 7))];
        let err = named(s);
        assert!(err.contains(&cid(3).to_string()), "{err}");
    }

    /// SEG-3: the head's entry count bounds the header before any allocation.
    #[test]
    fn header_counts_are_bounded_before_allocation() {
        let mut body = vec![SEGMENT_V2_VERSION, 0, 0, 0];
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&(1u32 << 31).to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&[0; 20]);
        let err = SegmentBody::decode(&body, 1000).unwrap_err().to_string();
        assert!(err.contains("more than the head"), "{err}");
        // Even with an unbounded limit the length check refuses it.
        assert!(SegmentBody::decode(&body, u64::MAX).is_err());
        let ok = backup().encode().unwrap();
        assert!(SegmentBody::decode(&ok, 1).is_err());
    }

    fn arb_segment() -> impl Strategy<Value = SegmentBody> {
        (
            any::<bool>(),
            proptest::collection::btree_map(
                any::<[u8; 32]>(),
                (0u8..3, 0u8..4, any::<u32>(), any::<u32>()),
                1..40,
            ),
            any::<[u32; 4]>(),
        )
            .prop_map(|(backup, entries, trailers)| {
                let kind = if backup {
                    SegmentKind::Backup
                } else {
                    SegmentKind::Maintenance
                };
                let mut seg = SegmentBody::empty(kind);
                let mut packs = std::collections::BTreeMap::new();
                for (id, (section, p, off, size)) in entries {
                    let id = ChunkId::from_bytes(id);
                    let section = if backup { 0 } else { section };
                    let l = loc(p, u64::from(off), size);
                    match section {
                        0 => seg.additions.push((id, l)),
                        1 => seg.removals.push(id),
                        _ => seg.relocations.push((id, l)),
                    }
                    if section != 1 {
                        packs.insert([p; 32], trailers[p as usize]);
                    }
                }
                seg.pack_trailers = packs
                    .into_iter()
                    .map(|(p, t)| (PackId::from_bytes(p), t))
                    .collect();
                seg
            })
    }

    /// The decoder before `SegmentBytes`: decode into a `SegmentBody`,
    /// then validate with a `HashSet` of every chunk ID. The oracle of
    /// SEG-5.
    fn reference_decode(body: &[u8], max_entries: u64) -> Result<SegmentBody> {
        if let Some(&v) = body.first()
            && v != SEGMENT_V2_VERSION
        {
            return Err(VykarError::UnsupportedVersion(u32::from(v)));
        }
        if body.len() < HEADER_LEN {
            return Err(invalid("truncated header"));
        }
        let kind = SegmentKind::try_from(body[1]).map_err(invalid)?;
        if body[2..4] != [0, 0] {
            return Err(invalid("reserved bytes are not zero"));
        }
        let packs = u64::from(u32_at(body, 4));
        let adds = u64::from(u32_at(body, 8));
        let rems = u64::from(u32_at(body, 12));
        let rels = u64::from(u32_at(body, 16));
        if adds + rems + rels > max_entries {
            return Err(invalid(format!(
                "{} entries, more than the head's {max_entries}",
                adds + rems + rels
            )));
        }
        if packs > adds + rels {
            return Err(invalid("more packs than located entries"));
        }
        let expected = HEADER_LEN as u64
            + PACK_LEN as u64 * packs
            + LOCATED_LEN as u64 * (adds + rels)
            + REMOVAL_LEN as u64 * rems;
        if expected != body.len() as u64 {
            return Err(invalid(format!(
                "length {} does not match its counts",
                body.len()
            )));
        }
        let mut at = HEADER_LEN;
        let mut pack_trailers = Vec::new();
        for _ in 0..packs {
            pack_trailers.push((PackId::from_bytes(id_at(body, at)), u32_at(body, at + 32)));
            at += PACK_LEN;
        }
        let located = |at: &mut usize| -> Result<(ChunkId, Location)> {
            let id = ChunkId::from_bytes(id_at(body, *at));
            let slot = u32_at(body, *at + 32) as usize;
            let (pack_id, _) = *pack_trailers
                .get(slot)
                .ok_or_else(|| invalid(format!("pack slot {slot} out of range")))?;
            let loc = Location {
                pack_id,
                pack_offset: u64::from(u32_at(body, *at + 36)),
                stored_size: u32_at(body, *at + 40),
            };
            *at += LOCATED_LEN;
            Ok((id, loc))
        };
        let mut additions = Vec::new();
        for _ in 0..adds {
            additions.push(located(&mut at)?);
        }
        let mut removals = Vec::new();
        for _ in 0..rems {
            removals.push(ChunkId::from_bytes(id_at(body, at)));
            at += REMOVAL_LEN;
        }
        let mut relocations = Vec::new();
        for _ in 0..rels {
            relocations.push(located(&mut at)?);
        }
        let seg = SegmentBody {
            kind,
            additions,
            removals,
            relocations,
            pack_trailers,
        };
        reference_validate(&seg)?;
        Ok(seg)
    }

    fn reference_validate(seg: &SegmentBody) -> Result<()> {
        if seg.is_empty() {
            return Err(invalid("no changes"));
        }
        if seg.kind == SegmentKind::Backup
            && (!seg.removals.is_empty() || !seg.relocations.is_empty())
        {
            return Err(invalid("a backup segment changes existing entries"));
        }
        if !strictly_increasing(seg.additions.iter().map(|(id, _)| *id))
            || !strictly_increasing(seg.removals.iter().copied())
            || !strictly_increasing(seg.relocations.iter().map(|(id, _)| *id))
        {
            return Err(invalid("a section is not strictly increasing"));
        }
        let mut seen = std::collections::HashSet::new();
        for id in seg
            .additions
            .iter()
            .map(|(id, _)| id)
            .chain(seg.removals.iter())
            .chain(seg.relocations.iter().map(|(id, _)| id))
        {
            if !seen.insert(*id) {
                return Err(invalid(format!("chunk {id} in more than one section")));
            }
        }
        if seg
            .pack_trailers
            .windows(2)
            .any(|p| p[0].0.as_bytes() >= p[1].0.as_bytes())
        {
            return Err(invalid("pack table not strictly increasing"));
        }
        let mut referenced = vec![false; seg.pack_trailers.len()];
        for (id, loc) in seg.additions.iter().chain(seg.relocations.iter()) {
            offset_u32(id, loc.pack_offset)?;
            let slot = seg
                .slot_of(&loc.pack_id)
                .ok_or_else(|| invalid(format!("pack {} not in the pack table", loc.pack_id)))?;
            referenced[slot] = true;
        }
        if referenced.iter().any(|r| !r) {
            return Err(invalid("a pack of the table is not referenced"));
        }
        Ok(())
    }

    /// A body as written, canonical or not: few distinct IDs, so that
    /// sections overlap; each part (pack table order, section order, pack
    /// slots) mostly in canonical form and sometimes not; and header damage.
    fn arb_raw_body() -> impl Strategy<Value = (Vec<u8>, u64)> {
        let located =
            || proptest::collection::vec((0u8..6, 0u32..4, any::<u32>(), any::<u32>()), 0..5);
        (
            (
                prop_oneof![8 => Just(SEGMENT_V2_VERSION), 1 => any::<u8>()],
                prop_oneof![2 => Just(0u8), 6 => Just(1u8), 1 => any::<u8>()],
                prop_oneof![8 => Just(0u8), 1 => any::<u8>()],
                prop_oneof![8 => Just(0i8), 1 => -2i8..3],
                prop_oneof![4 => Just(u64::MAX), 1 => 0u64..12],
            ),
            proptest::collection::vec((0u8..4, any::<u32>()), 0..4),
            located(),
            proptest::collection::vec(0u8..6, 0..5),
            located(),
            proptest::array::uniform3(proptest::bool::weighted(0.85)),
        )
            .prop_map(
                |(
                    (version, kind, reserved, damage, max),
                    mut packs,
                    mut adds,
                    mut rems,
                    mut rels,
                    fix,
                )| {
                    if fix[0] {
                        packs.sort_by_key(|p| p.0);
                        packs.dedup_by_key(|p| p.0);
                    }
                    if fix[1] {
                        adds.sort_by_key(|e| e.0);
                        adds.dedup_by_key(|e| e.0);
                        rems.sort();
                        rems.dedup();
                        rels.sort_by_key(|e| e.0);
                        rels.dedup_by_key(|e| e.0);
                    }
                    if fix[2] {
                        let n = packs.len().max(1) as u32;
                        for e in adds.iter_mut().chain(rels.iter_mut()) {
                            e.1 %= n;
                        }
                    }
                    let mut b = vec![version, kind, 0, reserved];
                    for n in [packs.len(), adds.len(), rems.len(), rels.len()] {
                        b.extend_from_slice(&(n as u32).to_le_bytes());
                    }
                    for (p, t) in &packs {
                        b.extend_from_slice(&[*p; 32]);
                        b.extend_from_slice(&t.to_le_bytes());
                    }
                    let push_located =
                        |b: &mut Vec<u8>, (id, slot, off, size): &(u8, u32, u32, u32)| {
                            b.extend_from_slice(&[*id; 32]);
                            for v in [slot, off, size] {
                                b.extend_from_slice(&v.to_le_bytes());
                            }
                        };
                    for e in &adds {
                        push_located(&mut b, e);
                    }
                    for id in &rems {
                        b.extend_from_slice(&[*id; 32]);
                    }
                    for e in &rels {
                        push_located(&mut b, e);
                    }
                    match damage {
                        d if d < 0 => b.truncate(b.len().saturating_sub(d.unsigned_abs() as usize)),
                        d => b.extend(std::iter::repeat_n(0, d as usize)),
                    }
                    (b, max)
                },
            )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// SEG-4.
        #[test]
        fn decode_of_encode_is_identity(seg in arb_segment()) {
            let body = seg.encode().unwrap();
            let decoded = SegmentBody::decode(&body, seg.entries()).unwrap();
            prop_assert_eq!(&decoded, &seg);
            prop_assert_eq!(decoded.encode().unwrap(), body);
        }

        /// SEG-5: checking a body in place accepts and refuses exactly
        /// what decoding it into a `SegmentBody` and validating that did,
        /// with the same error, and reads the same sections.
        #[test]
        fn in_place_check_matches_decode_then_validate((body, max) in arb_raw_body()) {
            let want = reference_decode(&body, max).map_err(|e| format!("{e:?}"));
            let got = SegmentBytes::parse(body.as_slice(), max)
                .map(|s| s.to_body())
                .map_err(|e| format!("{e:?}"));
            prop_assert_eq!(&got, &want);
            prop_assert_eq!(
                SegmentBody::decode(&body, max).map_err(|e| format!("{e:?}")),
                want.clone()
            );
            if let Ok(seg) = want {
                prop_assert_eq!(seg.encode().unwrap(), body);
                prop_assert!(reference_validate(&seg).is_ok());
            }
        }

        /// SEG-6: `SegmentBody::validate` (what `encode` runs) agrees
        /// with the `HashSet` validation it replaced, on bodies that break
        /// any rule.
        #[test]
        fn validate_matches_reference(seg in arb_segment(), shuffle in any::<[u8; 4]>()) {
            let mut seg = seg;
            // Break rules on purpose: move an ID into another section,
            // reorder, drop a pack.
            if shuffle[0] % 3 == 0 && let Some(&(id, _)) = seg.additions.first() {
                seg.removals.insert(0, id);
            }
            if shuffle[1] % 3 == 0 && let Some(&id) = seg.removals.last() {
                seg.relocations.push((id, loc(0, 0, 1)));
            }
            if shuffle[2] % 4 == 0 {
                seg.additions.reverse();
            }
            if shuffle[3] % 4 == 0 {
                seg.pack_trailers.pop();
            }
            prop_assert_eq!(
                seg.validate().map_err(|e| format!("{e:?}")),
                reference_validate(&seg).map_err(|e| format!("{e:?}"))
            );
        }
    }

    /// SEG-7: a body checked in place reads as its decoded sections, for
    /// the applying code (`SegmentSections`).
    #[test]
    fn in_place_sections_match_decoded() {
        for seg in [backup(), maintenance()] {
            let body = seg.encode().unwrap();
            let bytes = SegmentBytes::parse(body, seg.entries()).unwrap();
            assert_eq!((bytes.kind(), bytes.entries()), (seg.kind, seg.entries()));
            assert_eq!(bytes.addition_count(), seg.addition_count());
            assert!(bytes.iter_additions().eq(seg.iter_additions()));
            assert!(bytes.iter_removals().eq(seg.iter_removals()));
            assert!(bytes.iter_relocations().eq(seg.iter_relocations()));
            assert!(bytes.iter_pack_trailers().eq(seg.iter_pack_trailers()));
            assert_eq!(bytes.to_body(), seg);
        }
    }
}
