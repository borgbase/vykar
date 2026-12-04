//! What a case's damage looks like: the [`Signature`]s and the classification that claims a report's violations for them.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::repo::WriterMode;
use crate::sim::checker::{Invariant, Report, Violation, ViolationKind, run_subject};
use crate::sim::fault::{ClientId, OpKind};
use crate::sim::history::{ClientOp, RunOutcome, RunRecord};
use crate::sim::log::{OpOutcome, OpRecord};
use crate::sim::runner::Sim;

/// Session staleness of today's protocol (`SESSION_STALE_SECS`), on the
/// store's clock.
const STALE_SESSION_SECS: i64 = 45 * 60;

/// What a case's damage looks like. Every variant but `Unknown` is a known
/// property of today's protocol, named here with the plan that removes it.
///
/// Each signature claims the violations it explains, and is inserted only
/// when it claims one; a violation no signature claims, or a skipped
/// evaluation without a cascading signature, adds `Unknown` next to the
/// named ones. Most signatures claim narrowly: the violations of one run
/// and its snapshot, or the ones their evidence names. `LateHeadWrite`,
/// `LateHeadThenCompact` and `LateHeadSegmentCollected` cascade: they
/// leave real damage that later commands fail on, so each claims every
/// violation not known to come before its hazard event (the released head
/// write), and every skipped evaluation, but never an invariant-13 one
/// (`ExclusiveSessionReaped` alone claims those). Violations of
/// invariants 10, 11, 12 and 13 carry a store step; a cascading signature
/// claims those at or after its hazard step and every step-less one, so "no
/// `Unknown`" is a weak guard for such cases. Ages on the store's clock
/// with young orphan packs kept narrowed `AgedSessionReaped` and
/// `LateHeadThenCompact`; young backup segments (they keep their entries
/// from a sweep and stay out of folds; packs a sweep empties are kept while
/// young) narrowed `AgedSessionReaped` and `LateSnapshotWrite`; heads
/// created with put-if-absent close `LateHeadWrite`,
/// `LateHeadThenCompact` and `LateHeadSegmentCollected` on multi-writer
/// repositories, and the compact orphan fence closes
/// `LateHeadThenCompact`'s skipped-sweep route there; single-writer ones
/// (`StoreKind::Plain`) keep them. The lock's signatures went with the
/// lock; the re-recorded seed format named the single-writer residual
/// (`SingleWriterHeadRace`) and the reaped exclusive session
/// (`ExclusiveSessionReaped`).
///
/// The driver's time jumps move the store and every client clock together,
/// so a jump is a genuine stall of every client, and ages on the store's
/// clock see it like the clients' clocks did; a case's `skews` move only
/// client wall clocks, which no protocol decision reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Signature {
    /// H1-session: a live backup's session marker deleted by another client
    /// (same hostname, other boot ID) while younger than the session
    /// staleness; compact then deletes the backup's uploads and its commit
    /// fails. Claims the victim run's `DisallowedError` and the violations
    /// of its snapshot; a victim that fails with an allowed error leaves a
    /// clean case and no signature. A young reap of a live marker by
    /// another client: H1 before same-host reaping knew the installation
    /// ID; since then only [`HostPlan::LateClone`](super::HostPlan::LateClone) produces it
    /// (H1-late-clone), so a case on another host plan that shows it is a
    /// regression.
    ///
    /// Since markers rotate their keys, a victim whose pack check fails
    /// while its marker is gone fails with `StaleChunksDuringCommit`
    /// (allowed), so such a case is clean and carries no signature; the
    /// signature claims a victim's disallowed error or its snapshot's
    /// violations when one remains: a reap after the pack check, or a late
    /// copy of the victim's marker PUT (delayed or duplicated by the
    /// transport) that lands after the reap and recreates the key, so the
    /// commit finds the marker present and keeps the untyped pack-missing
    /// error (seed `aged-session-reaped-late-marker-write`). Every marker
    /// key is written once by the client, so "young" is judged by the write
    /// time of the key that was deleted.
    ///
    /// Compact runs beside live sessions and keeps their orphan uploads
    /// inside their marker's horizon as well as by age; a reaped marker
    /// leaves only the age guard, and a victim whose marker record is
    /// broken commits only while its packs are younger than T_pack − M −
    /// 30 min (I8). Packs the compact's own sweep empties obey the age
    /// guard too, and the sweep leaves the additions of backup segments
    /// younger than T_pack.
    SessionReaped,
    /// A live backup's session marker deleted as stale by another client
    /// after a jump of virtual time past the session staleness (a suspended
    /// machine: the heartbeat counts polls, so one long jump is one poll);
    /// compact then deletes the backup's uploads and its commit fails. Claims
    /// like `SessionReaped`; a victim whose pack check fails with its marker
    /// gone fails typed and leaves no signature, so what remains are the
    /// routes `SessionReaped` names (the late marker copy is the one
    /// campaigns found). The documented limit of today's heartbeat. With ages
    /// on the store's clock the reap is left (46 min without a marker write
    /// is stale on any clock) but its damage narrows: compact keeps the
    /// victim's orphan uploads younger than T_pack. Packs the compact's own
    /// sweep emptied still go at once: a victim that published its head but
    /// not yet its snapshot loses them (seed
    /// `aged-session-reaped-swept-packs`). Compact runs beside live sessions
    /// and keeps their orphan uploads inside their marker's horizon as well
    /// as by age; a reaped marker leaves only the age guard, and a victim
    /// whose marker record is broken commits only while its packs are younger
    /// than T_pack − M − 30 min (I8). A commit probes its marker before its
    /// snapshot PUT, so a reap before that probe ends it
    /// `MarkerLostDuringCommit`. With young segments a victim's own segment
    /// stays a segment until T_pack old and the sweep leaves its additions,
    /// and packs a sweep empties are kept while young: the swept-packs route
    /// needs a stall of T_pack in all between the victim's head PUT and the
    /// compact (seed `aged-session-reaped-swept-packs-old-segment`). Left by
    /// put-if-absent heads: the sweep cannot mark a snapshot not yet written;
    /// no fix is planned (a reap by age of a stalled run's marker is the
    /// marker's documented limit, H-committing-reaped). Also a compact's
    /// residual: it checks its marker before every head create and batch of
    /// deletes, so what remains is a reap by age while a head create is in
    /// flight after that check. The signature claims the compact's repack
    /// outputs another client deleted after the reap (`IndexNamesAbsentPack`)
    /// and the restores that need them; nothing else. That claim cannot tell
    /// a reap after the compact's marker check from a compact that never
    /// checked: with the fence in place the two look alike, so the scripted
    /// tests in which the compact stops at its marker check guard the fence,
    /// not campaigns. Also a backup whose session a compact found stale by
    /// age at its listing, judged as production judges it (the newest key
    /// against the compact's own "now"), whichever run deleted the stale
    /// keys: the victim then wrote its next key (its commit mark) and the
    /// compact deleted its old uploads as orphans while that key was present
    /// (invariant 10; seed
    /// `aged-session-reaped-mark-after-listing-lockfree`). The victim's
    /// record has a gap and its packs are past `PACK_AGE_LIMIT`, so its
    /// commit refuses before a head. Claims those pack deletes, of packs past
    /// `PACK_AGE_LIMIT` at the compact's "now", by the listing run, while
    /// the victim wrote no snapshot and every key of it present was written
    /// after the listing; nothing else. Or, of those present, a late copy of
    /// the victim's registration write that landed before the listing (a
    /// release held more than the session staleness, dated by its body for
    /// the age judgment), landed within the staleness of the compact's
    /// "now", and whose horizon as the compact read it (landing − M: a
    /// registration body's elapsed time is 0) lies after the pack's upload
    /// (seed `aged-session-reaped-late-marker-copy-lockfree`).
    AgedSessionReaped,
    /// H3: a released write of `index.h/` (a head PUT that timed out and
    /// landed after the next commit), and a committed snapshot lost
    /// its index coverage: one whose backup returned Ok, whose
    /// `snapshots/` PUT applied before the release, or whose backup's own
    /// head the release overwrote before its (not delayed) snapshot PUT.
    /// Closed on conditional stores by put-if-absent heads: a released create
    /// finds its generation taken; the fallback (`Plain`)
    /// keeps it. Also the racy store's route (`StoreKind::RacyRelease`, known
    /// hazard H-racy): a released put-if-absent create lands late and
    /// overwrites whatever head is there.
    LateHeadWrite,
    /// H3-compact: a released write of `index.h/`, and the index names an
    /// absent pack. Compact deletes only orphan packs older than T_pack (12 h).
    /// A jump after the failed commit ages its segment past the object grace
    /// too (T_idx in development builds, T_pack now:
    /// `index_store::INDEX_OBJECT_GRACE`), so the compact's index GC takes it
    /// and the case shows `LateHeadSegmentCollected` instead; the packs must
    /// age before the
    /// segment is written (jumps between the uploads and the commit protection,
    /// seed `late-head-then-compact-old-packs`). I8 narrows it further: a
    /// backup whose marker went unrefreshed commits only while its packs are
    /// younger than T_pack − M − 30 min at its fence, so the packs must age 40
    /// to 60 min after the fence while the segment stays younger than the
    /// object grace, which the driver's jumps could not make while that grace
    /// was T_idx (that seed shows its commit refusing; with T_pack now the
    /// window is open again in principle, not re-searched by a seed). A backup
    /// whose marker is refreshed throughout passes I8 at any age, so production
    /// still reaches it; the driver never refreshes markers (its clock moves
    /// only by jumps), and the scripted test
    /// `a_late_head_of_a_refreshed_backup_names_packs_compact_deleted`
    /// (tests/sim.rs) covers it. Closed on conditional stores by put-if-absent
    /// heads: the late create cannot replace compact's head; and
    /// a compact that skipped its sweep creates its orphan fence before it
    /// deletes an orphan (`H3-compact-conditional-sweep-skipped`, seed
    /// `late-head-then-compact-sweep-skipped-lockfree`); the fallback
    /// (`Plain`) keeps it.
    LateHeadThenCompact,
    /// H3 meeting index GC: a head PUT that timed out names a segment of
    /// its failed commit; before the late write lands, a later publisher's
    /// `collect_index_garbage` (any publisher, not only compact) deletes
    /// that segment, which no head named and which was older than the
    /// object grace (`INDEX_OBJECT_GRACE`, 12 h) after jumps of time. The
    /// released head then names an absent segment. Requires a released
    /// `index.h/` write at step h and a `HeadObjectAbsent` whose object had
    /// an applied delete before h and after that head PUT was issued (while
    /// it was in flight), or, when the delete came after h (the deleter's
    /// GC judged by its own head at the generation the release then
    /// overwrote), an object written by the released head's own run;
    /// cascades from h like `LateHeadWrite`. Closed on conditional stores
    /// by put-if-absent heads: a collector runs only right after it created
    /// the latest head, so the late create finds its generation taken; the
    /// fallback (`Plain`) keeps it.
    LateHeadSegmentCollected,
    /// A delayed `snapshots/` write released after a compact swept its
    /// chunks: invariant 1 fails with no invariant-13 violation in the case.
    /// Claims the violations of the snapshot whose PUT was the released
    /// write. Narrowed by young segments: the late snapshot's own new chunks
    /// survive while its backup segment is younger than T_pack; what remains
    /// needs a stall of T_pack between its head and the compact (seed
    /// `late-snapshot-write-old-segment`), or a chunk it reused from a
    /// snapshot whose segment is old and that nothing else visible
    /// references. Left by put-if-absent heads: a head visible before its
    /// snapshot; no fix is planned (a snapshot PUT released after its writer
    /// ended).
    LateSnapshotWrite,
    /// The single-writer residual (the defeated single-writer check): a run's
    /// plain PUT of `index.h/<g>`, issued and applied at once (a released
    /// late write is `LateHeadWrite`'s mechanism), after its own EXISTS of
    /// that key found it absent, while another run wrote the key between the
    /// EXISTS and the PUT: two writers of one generation, the second
    /// replacing the first. Requires the stall and reap that make it the
    /// residual: between the EXISTS and the PUT, another client's applied
    /// delete of a marker key the PUT's run wrote, over the session staleness
    /// after that run's last marker write. Routes: a stall over the session
    /// staleness between the EXISTS and the PUT whose marker another writer
    /// reaped (a compact; a backup; a multi-writer backup after
    /// `upgrade --commit-mode multi`): known hazard H-late-head-single. Not
    /// planned to close; closed where a plain PUT cannot replace a head
    /// (vykar-server answers 409, read as Taken). Claims the replacement
    /// (`HeadOverwritten` at the PUT), the replaced head's snapshot's lost
    /// index coverage, the absent packs the replaced head's run deleted
    /// before the PUT, and a compact's refusal to mark that snapshot; never
    /// cascades.
    SingleWriterHeadRace,
    /// An exclusive run writes after another client deleted its live
    /// exclusive marker: young (a late clone misjudging the holder, known
    /// hazard H1-late-clone) or aged (a stall over 45 min past its write
    /// check). Claims that run's invariant-13 violations after the delete.
    ExclusiveSessionReaped,
    /// A violation no signature above claims, or anything not evaluated
    /// with no cascading signature.
    Unknown,
}

impl Signature {
    /// Signatures whose damage cascades (see [`Signature`]).
    pub fn cascades(self) -> bool {
        matches!(
            self,
            Signature::LateHeadWrite
                | Signature::LateHeadThenCompact
                | Signature::LateHeadSegmentCollected
        )
    }
}

/// Which violations a case's signatures explain. A signature is inserted
/// only with at least one violation it claims; a violation, or a skipped
/// evaluation, that no signature claims inserts `Unknown`.
struct Claims<'r> {
    report: &'r Report,
    claimed: Vec<bool>,
    sigs: BTreeSet<Signature>,
    /// A non-cascading signature explains the skipped evaluations.
    skipped: bool,
}

impl<'r> Claims<'r> {
    fn new(report: &'r Report) -> Self {
        Self {
            report,
            claimed: vec![false; report.violations.len()],
            sigs: BTreeSet::new(),
            skipped: false,
        }
    }

    /// Claim for `sig` every violation `pred` accepts; insert `sig` when
    /// there is one.
    fn claim(&mut self, sig: Signature, pred: impl Fn(&Violation) -> bool) -> bool {
        let mut any = false;
        for (i, v) in self.report.violations.iter().enumerate() {
            if pred(v) {
                self.claimed[i] = true;
                any = true;
            }
        }
        if any {
            self.sigs.insert(sig);
        }
        any
    }

    fn claim_index(&mut self, sig: Signature, i: usize) {
        self.claimed[i] = true;
        self.sigs.insert(sig);
    }

    /// A cascading signature (see [`Signature`]) found at store step
    /// `hazard` claims every violation not known to come before it, but no
    /// invariant-13 violation (`ExclusiveSessionReaped` alone claims those).
    fn cascade(&mut self, sig: Signature, hazard: u64) {
        self.claim(sig, |v| {
            v.invariant != Invariant::ExclusiveSessions && v.step.is_none_or(|s| s >= hazard)
        });
    }

    fn finish(mut self) -> BTreeSet<Signature> {
        let cascading = self.sigs.iter().any(|s| s.cascades());
        if self.claimed.iter().any(|c| !c)
            || (!cascading && !self.skipped && !self.report.not_evaluated.is_empty())
        {
            self.sigs.insert(Signature::Unknown);
        }
        self.sigs
    }
}

/// What [`classify_evidence`] reads of a simulation: its store log and its
/// runs.
#[derive(Clone, Debug)]
pub(crate) struct Evidence {
    pub log: Vec<OpRecord>,
    pub runs: Vec<RunRecord>,
}

impl Evidence {
    pub(crate) fn of(sim: &Sim) -> Self {
        Self {
            log: sim.store().log(),
            runs: sim.history().runs.clone(),
        }
    }
}

/// What the case's damage looks like: the hazard signatures that claim its
/// violations, and `Unknown` when any violation (or skipped evaluation) is
/// left unclaimed.
pub(crate) fn classify(sim: &Sim, report: &Report) -> BTreeSet<Signature> {
    classify_evidence(&Evidence::of(sim), report)
}

/// The end state judged as the driver judges a case (`Invariant::judged`
/// by the repository's recorded mode) and classified: what a known
/// hazard's `Reproduced` carries.
pub(crate) fn classify_end_state(sim: &Sim) -> (Report, BTreeSet<Signature>) {
    let multi = sim.store().writer_mode() == Some(WriterMode::Multi);
    let report = sim.check_invariants(&Invariant::judged(multi));
    let signatures = classify(sim, &report);
    (report, signatures)
}

/// The run's snapshot, when it is a backup.
fn snapshot_of(runs: &[RunRecord], run: Option<usize>) -> Option<&str> {
    match run
        .and_then(|i| runs.iter().find(|x| x.index == i))
        .map(|x| &x.op)
    {
        Some(ClientOp::Backup { snapshot }) => Some(snapshot.as_str()),
        _ => None,
    }
}

/// A late landing of a parked write.
fn released(r: &OpRecord) -> bool {
    matches!(r.outcome, OpOutcome::Released(_))
}

/// A session marker key (`sessions/*.json`).
fn is_marker(k: &str) -> bool {
    k.starts_with("sessions/") && k.ends_with(".json")
}

/// [`classify`] on evidence a test may have edited (to show that a
/// signature's claim needs each of its conditions). Every age is read from
/// the records' store clock (`OpRecord::at`), which a scripted run has as
/// a driver run does.
pub(crate) fn classify_evidence(ev: &Evidence, report: &Report) -> BTreeSet<Signature> {
    let log = ev.log.as_slice();
    let runs = &ev.runs;
    let mut claims = Claims::new(report);
    claim_compact_marker_reap(&mut claims, log, runs);
    claim_reaped_markers(&mut claims, log, runs);
    claim_stale_at_listing(&mut claims, log, runs);
    claim_single_writer_head_race(&mut claims, log, runs);
    claim_late_heads(&mut claims, log, runs, report);
    claim_late_head_segment_collected(&mut claims, log, report);
    claim_late_snapshot_write(&mut claims, log, runs, report);
    claim_exclusive_session_reaped(&mut claims, log, runs, report);
    claims.finish()
}

/// `AgedSessionReaped`: a compact's head create after its marker was
/// reaped by age.
fn claim_compact_marker_reap(claims: &mut Claims<'_>, log: &[OpRecord], runs: &[RunRecord]) {
    // A compact's residual: it checks its marker before each head create and
    // each batch of deletes, so what is left is a stall over the session
    // staleness between that check and the head create it guards, the marker
    // reaped meanwhile. The late create lands and names the compact's own
    // repack outputs another client deleted as old orphans after the reap.
    // Claimed: absent outputs and the restores that need them; nothing else.
    // On a multi-writer repository the deleting compact now creates its
    // orphan fence first, which refuses the late create
    // (`a_compact_stalled_after_its_marker_check_is_fenced_out`), so no
    // scripted test reaches this claim there any more; it is kept, and a
    // regression of the fence would be filed under it instead of `Unknown`.
    // Ages on the store's clock of each record (`OpRecord::at`), which the
    // trace clock equals in a driver run and which a scripted run has too.
    let mut aged_marker_reaps: Vec<(u64, ClientId, Option<usize>)> = Vec::new();
    {
        let mut written: BTreeMap<&str, (ClientId, Option<usize>, DateTime<Utc>)> = BTreeMap::new();
        for r in log {
            if r.op.is_write()
                && r.applied()
                && r.key.starts_with("sessions/")
                && r.key.ends_with(".json")
            {
                written.insert(&r.key, (r.client, r.run, r.at));
            }
            for k in r.deleted_keys() {
                if let Some(&(w, run, at)) = written.get(k)
                    && w != r.client
                    && (r.at - at).num_seconds() > STALE_SESSION_SECS
                {
                    aged_marker_reaps.push((r.step, w, run));
                }
            }
        }
    }
    for &(reap_step, w, run) in &aged_marker_reaps {
        let Some(victim) = run
            .and_then(|i| runs.iter().find(|x| x.index == i))
            .filter(|x| x.shared && matches!(x.op, ClientOp::Compact))
        else {
            continue;
        };
        let mine = |r: &OpRecord| r.client == w && r.run == Some(victim.index);
        let Some(h) = log
            .iter()
            .find(|r| {
                r.step > reap_step
                    && mine(r)
                    && r.op == OpKind::PutIfAbsent
                    && r.applied()
                    && r.key.starts_with("index.h/")
            })
            .map(|r| r.step)
        else {
            continue;
        };
        let outputs: BTreeSet<&str> = log
            .iter()
            .filter(|r| mine(r) && r.op.is_write() && r.applied() && r.key.starts_with("packs/"))
            .map(|r| r.key.as_str())
            .collect();
        let deleted: BTreeSet<&str> = log
            .iter()
            .filter(|r| r.step > reap_step && r.step < h && r.client != w)
            .flat_map(|r| r.deleted_keys())
            .filter(|k| outputs.contains(k))
            .collect();
        claims.claim(Signature::AgedSessionReaped, |v| match v.kind {
            ViolationKind::IndexNamesAbsentPack => deleted.contains(v.subject.as_str()),
            _ if v.invariant == Invariant::CommittedSnapshotsRestore => {
                deleted.iter().any(|p| v.detail.contains(p))
            }
            _ => false,
        });
    }
}

/// `SessionReaped` / `AgedSessionReaped`: a run's marker deleted by
/// another client while the run was in progress.
fn claim_reaped_markers(claims: &mut Claims<'_>, log: &[OpRecord], runs: &[RunRecord]) {
    // Session markers deleted by another client while their writer's run
    // was still in progress: the victim run's disallowed error and the
    // violations of its snapshot.
    // Young or aged by the store clock of each record (`OpRecord::at`).
    let mut marker_writes: BTreeMap<&str, (ClientId, Option<usize>, DateTime<Utc>)> =
        BTreeMap::new();
    for r in log {
        if r.op.is_write()
            && r.applied()
            && r.key.starts_with("sessions/")
            && r.key.ends_with(".json")
        {
            marker_writes.insert(&r.key, (r.client, r.run, r.at));
        }
        for k in r.deleted_keys() {
            let Some((writer, run, written)) = marker_writes.get(k).copied() else {
                continue;
            };
            let Some(victim) = run
                .and_then(|i| runs.iter().find(|x| x.index == i))
                .filter(|x| x.last_step > r.step)
            else {
                continue;
            };
            if writer == r.client {
                continue;
            }
            let young = (r.at - written).num_seconds() <= STALE_SESSION_SECS;
            let sig = if young {
                Signature::SessionReaped
            } else {
                Signature::AgedSessionReaped
            };
            let run_subject = run_subject(victim);
            let snapshot = match &victim.op {
                ClientOp::Backup { snapshot } => Some(snapshot.as_str()),
                _ => None,
            };
            claims.claim(sig, |v| {
                (v.kind == ViolationKind::DisallowedError && v.subject == run_subject)
                    || snapshot == Some(v.subject.as_str())
            });
        }
    }
}

/// `AgedSessionReaped`: a backup's packs deleted by a run that found
/// its session stale by age at its listing.
fn claim_stale_at_listing(claims: &mut Claims<'_>, log: &[OpRecord], runs: &[RunRecord]) {
    // A backup's pack deleted by a run that found the backup's session stale
    // by age. The deleting run R judged sessions as production does: at its
    // last `sessions/` listing with mtimes L before the delete (a plain
    // listing, such as the sweep's look for committing sessions, judges no
    // age), the victim's newest marker key was older than the session
    // staleness at R's "now" (`sessions::reap_sessions` judges a session by
    // its newest key, against the mtime of R's own newest marker key,
    // written before L), so no horizon held the victim's packs, and they
    // were orphans past `PACK_AGE_LIMIT`. Who deleted the victim's stale
    // keys does not matter: R itself (seed
    // `aged-session-reaped-mark-after-listing-lockfree`), or an earlier run.
    // The victim then wrote a key after L (its commit mark, or a refresh
    // after a stall), present at the delete: invariant 10's
    // `LiveSessionPackDeleted`. Its record has a gap over `MARKER_GAP_LIMIT`
    // and its elapsed time is past `PACK_AGE_LIMIT`, so every commit check
    // refuses it (I8) before a head. Claimed: those deletes, by any run, of
    // a backup run that wrote no snapshot, while every marker key of the
    // victim present at the delete was written after L; nothing else. Also
    // when the victim's key present at L was a late copy of an earlier PUT
    // (delayed or duplicated by the transport): L judged the session live by
    // the copy's mtime, and its horizon (landing - elapsed - M) did not
    // cover the victim's old uploads; claimed for a copy of the registration
    // write only (elapsed 0). A late copy's write is dated by when its body
    // was built (its parked original's `at`), so the same gap and I8 refusal
    // hold (seed `aged-session-reaped-late-marker-copy-lockfree`).
    let pack_age_limit = chrono::Duration::from_std(crate::repo::ages::PACK_AGE_LIMIT)
        .expect("PACK_AGE_LIMIT fits a chrono duration");
    let margin = chrono::Duration::from_std(crate::repo::ages::MARGIN)
        .expect("MARGIN fits a chrono duration");
    // When a write's body was built, as far as the age judgment goes: a late
    // copy (a release that landed more than the session staleness after its
    // parked original was logged) by that original's record; any other
    // write, a release held less long included, by its own `at` (a
    // release's is its landing), so a copy held within the staleness does
    // not make a session that production judged live look stale.
    let built_at = |r: &OpRecord| -> DateTime<Utc> {
        match r.outcome {
            OpOutcome::Released(id) => log
                .iter()
                .find(|p| matches!(p.outcome, OpOutcome::Parked(pid, _) if pid == id))
                .map(|p| p.at)
                .filter(|&built| (r.at - built).num_seconds() > STALE_SESSION_SECS)
                .unwrap_or(r.at),
            _ => r.at,
        }
    };
    let stale_at_listing = |v: &Violation| -> bool {
        if v.kind != ViolationKind::LiveSessionPackDeleted {
            return false;
        }
        let mut words = v.subject.splitn(3, ' ');
        let (Some("run"), Some(victim), Some(pack)) = (words.next(), words.next(), words.next())
        else {
            return false;
        };
        let Ok(victim) = victim.parse::<usize>() else {
            return false;
        };
        let Some(at) = v.step else { return false };
        let Some(deleter) = log
            .iter()
            .find(|r| r.step == at && r.deleted_keys().contains(&pack))
            .and_then(|r| r.run)
        else {
            return false;
        };
        if !runs
            .iter()
            .any(|x| x.index == victim && matches!(x.op, ClientOp::Backup { .. }))
        {
            return false;
        }
        let mine = |r: &&OpRecord, run: usize| r.run == Some(run) && r.op.is_write() && r.applied();
        if log
            .iter()
            .any(|r| mine(&r, victim) && r.key.starts_with("snapshots/"))
        {
            return false;
        }
        let Some(listing) = log.iter().rfind(|r| {
            r.step < at
                && r.run == Some(deleter)
                && r.op == OpKind::ListMeta
                && r.key == "sessions/"
                && r.outcome == OpOutcome::Ok
        }) else {
            return false;
        };
        let before = |r: &&OpRecord| r.step < listing.step;
        // The deleter's "now": its newest marker key.
        let now = log
            .iter()
            .filter(before)
            .rfind(|r| mine(r, deleter) && is_marker(&r.key))
            .map(|r| r.at);
        let Some(now) = now else { return false };
        // The victim's newest marker write before the listing, by when its
        // body was built (`built_at`: a late copy's by its parked original),
        // stale there.
        let Some(newest) = log
            .iter()
            .filter(before)
            .filter(|r| mine(r, victim) && is_marker(&r.key))
            .map(built_at)
            .max()
        else {
            return false;
        };
        if (now - newest).num_seconds() <= STALE_SESSION_SECS {
            return false;
        }
        // The pack was past the pack-age limit at that "now".
        let Some(put) = log
            .iter()
            .rfind(|r| r.step < at && r.op.is_write() && r.applied() && r.key == pack)
        else {
            return false;
        };
        if now - put.at < pack_age_limit {
            return false;
        }
        // Every marker key of the victim present at the delete was written
        // after the listing, or is a late copy whose horizon did not hold
        // the pack. Production at the listing (`sessions::reap_sessions`,
        // `LiveSession::horizon`, compact's `before_horizons`) judged the
        // session live by that key's mtime (its landing, `w.at`) only if it
        // landed within the staleness of "now", and then let an orphan go
        // only if its mtime (`put.at`) is strictly before
        // landing - elapsed_secs - M. Only a copy of the session's
        // registration write (the earliest the victim built) is admitted:
        // its body carries elapsed_secs 0 exactly, so the horizon is
        // landing - M. A later body's elapsed_secs is rounded up and may
        // include a journal or existing-pack pull-back the log does not
        // show, which put production's horizon before any replay of it; a
        // copy of such a key stays unclaimed. A key written before the
        // listing that passes this is a late copy: any other is dated by
        // its landing, which the check of the newest key above found stale
        // at "now".
        let victim_start = log
            .iter()
            .filter(|r| r.step < at && mine(r, victim) && is_marker(&r.key))
            .map(built_at)
            .min();
        let Some(victim_start) = victim_start else {
            return false;
        };
        let mut present: BTreeMap<&str, &OpRecord> = BTreeMap::new();
        for r in log.iter().filter(|r| r.step < at && r.applied()) {
            if mine(&r, victim) && is_marker(&r.key) {
                present.insert(&r.key, r);
            }
            for k in r.deleted_keys() {
                present.remove(k);
            }
        }
        present.values().all(|w| {
            if w.step > listing.step {
                return true;
            }
            let registration = built_at(w) == victim_start;
            let live_at_listing = now - w.at <= chrono::Duration::seconds(STALE_SESSION_SECS);
            let horizon = w.at - margin;
            matches!(w.outcome, OpOutcome::Released(_))
                && registration
                && live_at_listing
                && put.at < horizon
        })
    };
    claims.claim(Signature::AgedSessionReaped, stale_at_listing);
}

/// `SingleWriterHeadRace`.
fn claim_single_writer_head_race(claims: &mut Claims<'_>, log: &[OpRecord], runs: &[RunRecord]) {
    // The single-writer residual: run r's plain head PUT p, issued and
    // applied at once, after r's own EXISTS e of that key found it absent,
    // while another run wrote the key between e and p. Only with the stall
    // and reap that make it the residual: between e and p another client
    // deleted a marker key r wrote, over the session staleness after r's
    // last marker write before that delete. Claims p's `HeadOverwritten`,
    // the replaced head's snapshot's lost coverage, the absent packs the
    // replaced head's run deleted before p, and a compact's refusal to mark
    // that snapshot.
    for p in log.iter().filter(|p| {
        p.op == OpKind::Put && p.key.starts_with("index.h/") && p.outcome == OpOutcome::Ok
    }) {
        let Some(r) = p.run else { continue };
        let Some(e) = log.iter().rfind(|x| {
            x.step < p.step
                && x.run == Some(r)
                && x.op == OpKind::Exists
                && x.key == p.key
                && x.outcome == OpOutcome::NotFound
        }) else {
            continue;
        };
        let Some(w) = log.iter().rfind(|x| {
            x.step > e.step
                && x.step < p.step
                && x.op.is_write()
                && x.applied()
                && x.key == p.key
                && x.run != p.run
        }) else {
            continue;
        };
        let reaped = log
            .iter()
            .filter(|d| d.step > e.step && d.step < p.step && d.client != p.client)
            .any(|d| {
                d.deleted_keys().iter().any(|k| {
                    let own = log.iter().any(|m| {
                        m.step < d.step
                            && m.run == Some(r)
                            && m.op.is_write()
                            && m.applied()
                            && m.key == *k
                    });
                    let last = log
                        .iter()
                        .filter(|m| {
                            m.step < d.step
                                && m.run == Some(r)
                                && m.op.is_write()
                                && m.applied()
                                && is_marker(&m.key)
                        })
                        .map(|m| m.at)
                        .max();
                    is_marker(k)
                        && own
                        && last.is_some_and(|l| (d.at - l).num_seconds() > STALE_SESSION_SECS)
                })
            });
        if !reaped {
            continue;
        }
        let snapshot = snapshot_of(runs, w.run);
        let deleted: BTreeSet<&str> = log
            .iter()
            .filter(|d| d.step < p.step && w.run.is_some() && d.run == w.run)
            .flat_map(|d| d.deleted_keys())
            .filter(|k| k.starts_with("packs/"))
            .collect();
        claims.claim(Signature::SingleWriterHeadRace, |v| match v.kind {
            ViolationKind::HeadOverwritten => v.step == Some(p.step),
            ViolationKind::TreeChunkNotInIndex | ViolationKind::FileChunkNotInIndex => {
                snapshot == Some(v.subject.as_str())
            }
            ViolationKind::IndexNamesAbsentPack => deleted.contains(v.subject.as_str()),
            ViolationKind::WedgedCompact => {
                snapshot.is_some_and(|s| v.detail.contains(&format!("snapshot '{s} (")))
            }
            _ => false,
        });
    }
}

/// `LateHeadWrite` and `LateHeadThenCompact`, cascading from the
/// first released head write.
fn claim_late_heads(
    claims: &mut Claims<'_>,
    log: &[OpRecord],
    runs: &[RunRecord],
    report: &Report,
) {
    let first_released_write = |prefix: &str| {
        log.iter()
            .filter(|r| r.op.is_write() && released(r) && r.key.starts_with(prefix))
            .map(|r| r.step)
            .min()
    };
    // A released head write cascades from its step when it left a
    // committed snapshot without index coverage, or the index naming an
    // absent pack. Committed: its backup returned Ok, or its `snapshots/`
    // PUT applied and either came before the release, or was not itself a
    // release and the late head overwrote the backup's own head (a backup
    // that crashed or failed after its snapshot PUT).
    let late_head = first_released_write("index.h/");
    if let Some(hazard) = late_head {
        let late_key = log
            .iter()
            .find(|r| r.step == hazard)
            .map_or("", |r| r.key.as_str());
        // The run's own head, at the key the release then overwrote.
        let head_before = |run: Option<usize>| {
            log.iter().any(|r| {
                r.step < hazard
                    && r.run == run
                    && r.op.is_write()
                    && r.applied()
                    && r.key == late_key
            })
        };
        let acknowledged: BTreeSet<&str> = runs
            .iter()
            .filter_map(|r| match (&r.op, &r.outcome) {
                (ClientOp::Backup { snapshot }, RunOutcome::Ok { .. }) => Some(snapshot.as_str()),
                _ => None,
            })
            .chain(
                log.iter()
                    .filter(|r| {
                        r.op.is_write()
                            && r.applied()
                            && r.key.starts_with("snapshots/")
                            && (r.step < hazard || (!released(r) && head_before(r.run)))
                    })
                    .filter_map(|r| snapshot_of(runs, r.run)),
            )
            .collect();
        let after = |v: &Violation| v.step.is_none_or(|s| s >= hazard);
        if report.violations.iter().any(|v| {
            after(v)
                && matches!(
                    v.kind,
                    ViolationKind::TreeChunkNotInIndex | ViolationKind::FileChunkNotInIndex
                )
                && acknowledged.contains(v.subject.as_str())
        }) {
            claims.cascade(Signature::LateHeadWrite, hazard);
        }
        if report
            .violations
            .iter()
            .any(|v| after(v) && v.kind == ViolationKind::IndexNamesAbsentPack)
        {
            claims.cascade(Signature::LateHeadThenCompact, hazard);
        }
    }
}

/// `LateHeadSegmentCollected`.
fn claim_late_head_segment_collected(claims: &mut Claims<'_>, log: &[OpRecord], report: &Report) {
    // A released head write over a collected segment: cascades from the
    // first released head after a delete of an object a head names absent,
    // or, when the delete came after it, from a released head whose own
    // run wrote that object (the deleter's GC judged by the head it had
    // just written at the generation the release then overwrote).
    // (first delete, writer's run) of each object a head names absent.
    let absent_deleted: Vec<(u64, Option<usize>)> = report
        .violations
        .iter()
        .filter(|v| v.kind == ViolationKind::HeadObjectAbsent)
        .filter_map(|v| {
            let deleted = log
                .iter()
                .filter(|r| r.deleted_keys().contains(&v.subject.as_str()))
                .map(|r| r.step)
                .min()?;
            let writer = log
                .iter()
                .find(|r| r.op.is_write() && r.applied() && r.key == v.subject)
                .and_then(|r| r.run);
            Some((deleted, writer))
        })
        .collect();
    // The step a released write was issued (parked) at: the delete must
    // fall while the head was in flight, or any earlier loss of a named
    // object would be excused by an unrelated late head.
    let parked_at = |r: &OpRecord| match r.outcome {
        OpOutcome::Released(id) => log
            .iter()
            .find(|p| matches!(p.outcome, OpOutcome::Parked(pid, _) if pid == id))
            .map(|p| p.step),
        _ => None,
    };
    if let Some(hazard) = log
        .iter()
        .filter(|r| r.op.is_write() && released(r) && r.key.starts_with("index.h/"))
        .filter(|r| {
            let issued = parked_at(r);
            absent_deleted.iter().any(|(d, w)| {
                (*d < r.step && issued.is_some_and(|p| p < *d)) || (w.is_some() && *w == r.run)
            })
        })
        .map(|r| r.step)
        .min()
    {
        claims.cascade(Signature::LateHeadSegmentCollected, hazard);
    }
}

/// `LateSnapshotWrite`.
fn claim_late_snapshot_write(
    claims: &mut Claims<'_>,
    log: &[OpRecord],
    runs: &[RunRecord],
    report: &Report,
) {
    // A released snapshot PUT of run `late`: the violations of the snapshot
    // it wrote, when the case has no invariant-13 violation.
    let no_exclusive_violation = !report.violated(Invariant::ExclusiveSessions);
    for r in log
        .iter()
        .filter(|r| r.op.is_write() && released(r) && r.key.starts_with("snapshots/"))
    {
        let Some(snapshot) = snapshot_of(runs, r.run) else {
            continue;
        };
        if no_exclusive_violation
            && report.violated_for(Invariant::CommittedSnapshotsRestore, snapshot)
        {
            claims.claim(Signature::LateSnapshotWrite, |v| v.subject == *snapshot);
        }
    }
}

/// `ExclusiveSessionReaped`.
fn claim_exclusive_session_reaped(
    claims: &mut Claims<'_>,
    log: &[OpRecord],
    runs: &[RunRecord],
    report: &Report,
) {
    // An exclusive run's write after another client deleted its live
    // exclusive marker: the run's invariant-13 violations, when the delete
    // precedes the first of them.
    let exclusive_violation = |v: &Violation| {
        let run = v
            .subject
            .strip_prefix("run ")
            .and_then(|n| n.parse::<usize>().ok());
        match (v.kind, v.step, run) {
            (
                ViolationKind::ExclusiveWriteWithoutHold
                | ViolationKind::ExclusiveWriteUnderOtherHold
                | ViolationKind::ExclusiveWriteUnderSeveralHolds,
                Some(s),
                Some(run),
            ) => Some((s, run)),
            _ => None,
        }
    };
    let mut first_violation: BTreeMap<usize, u64> = BTreeMap::new();
    for (s, run) in report.violations.iter().filter_map(exclusive_violation) {
        first_violation
            .entry(run)
            .and_modify(|f| *f = (*f).min(s))
            .or_insert(s);
    }
    for (i, v) in report.violations.iter().enumerate() {
        let Some((_, run)) = exclusive_violation(v) else {
            continue;
        };
        let s = first_violation[&run];
        let in_progress = |at: u64| {
            runs.iter()
                .find(|x| x.index == run)
                .is_none_or(|x| x.last_step > at)
        };
        let reaped = log.iter().filter(|d| d.step < s).any(|d| {
            d.deleted_keys().iter().any(|k| {
                is_exclusive_marker(k)
                    && log.iter().any(|w| {
                        w.step < d.step
                            && w.run == Some(run)
                            && w.client != d.client
                            && w.op.is_write()
                            && w.applied()
                            && w.key == *k
                    })
            }) && in_progress(d.step)
        });
        if reaped {
            claims.claim_index(Signature::ExclusiveSessionReaped, i);
        }
    }
}

/// An exclusive session's marker key (`sessions/x-*.json`).
fn is_exclusive_marker(key: &str) -> bool {
    crate::repo::sessions::parse_session_marker_key(key)
        .is_some_and(|(id, _)| crate::repo::sessions::is_exclusive_session(id))
}
