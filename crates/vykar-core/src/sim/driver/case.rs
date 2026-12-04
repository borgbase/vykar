//! The case model of the driver: what a case is (hosts, scripts, faults, choices), the actions a decision offers, the template a case forks, and the trace a run leaves.

use std::collections::BTreeSet;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::run::run_case;
use super::signature::Signature;
use crate::sim::checker::Report;
use crate::sim::fault::{FaultAction, OpKind};
use crate::sim::runner::{Sim, SourceTree, seeded_bytes};
use crate::sim::store::StoreKind;

/// Contended attempts of a backup's commit protection (a single-writer
/// listing that found another head writer, a pre-head listing that found a
/// live exclusive session) before it gives up with `Locked` (production
/// waits up to 2 hours of real time instead).
pub const PROTECTION_ATTEMPTS: u32 = 3;

/// More decisions than this in one case is a harness bug.
pub const MAX_DECISIONS: usize = 400;

/// Jumps of virtual time a decision can offer (1 min, 16 min, 46 min,
/// 6 h 1 min): past the heartbeat poll, the session refresh, the marker-gap
/// limit and the session staleness, and (two of them) T_pack,
/// INDEX_OBJECT_GRACE, PACK_AGE_LIMIT and INDEX_WRITE_LIMIT; nothing shorter
/// reaches 12 h within [`MAX_ADVANCES`]. Between 46 min and 6 h 1 min lie
/// HEAD_FRESHNESS_LIMIT (50 min), T_IDX (1 h), CLOCK_PROBE_DEBRIS_AGE (1 h)
/// and COMMIT_MAX_WAIT (2 h): crossing 50 min or 1 h without crossing 6 h
/// costs two jumps, and a case past T_IDX, under 6 h and past T_pack is out
/// of one case's reach (scripted tests cover those thresholds). The
/// 3 h 1 min jump of the lock's refresh went with the lock.
pub const ADVANCES: [u64; 4] = [61, 960, 2760, 21660];

/// At most this many jumps of time per case.
pub const MAX_ADVANCES: usize = 3;

/// Size of each file of a backup's tree.
const FILE_SIZE: usize = 8 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostPlan {
    /// Every client on its own host (`sim-<name>`).
    Distinct,
    /// Every client on hostname "ubuntu" with its own boot ID
    /// (`boot-<name>`) and one installation: cloned machines, H1's
    /// condition before same-host reaping knew the installation ID.
    SameHostname,
    /// As `SameHostname`, but every client after the first boots
    /// [`LATE_BOOT_SECS`] after it is placed. The driver's time moves only
    /// by jumps of at least a minute, so after one such a client's uptime
    /// is shorter than the age of the first client's entries and it takes
    /// them for its own earlier boot's: the known hazard H1-late-clone.
    LateClone,
    /// Every client on one machine (hostname `sim-host`, one boot ID and
    /// installation) sharing one cache directory: each later client is the
    /// next run of the same machine's backup job, a new process, offered
    /// only once every earlier client has finished or crashed. After a
    /// crash, the next run finds the crashed run's session on its own
    /// machine, its PID dead, and late writes of the crashed run may still
    /// land during it.
    SameMachine,
}

/// How long after placement a later client of [`HostPlan::LateClone`]
/// boots.
pub const LATE_BOOT_SECS: i64 = 30;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    /// One small tree: one file of 8 KiB seeded by the snapshot name, and
    /// with `shared` the file every shared tree (and the control snapshot
    /// `c0`) has. `fold`: request a fold before the commit (the hard
    /// limit's stand-in, which takes the same code path): the commit folds
    /// the foldable prefix (c0's segment, maintenance segments, case
    /// segments older than T_pack) and keeps its own segment and every
    /// younger one.
    Backup {
        shared: bool,
        fold: bool,
    },
    Compact,
    /// Delete the template's control snapshot `c0`. At most one per case.
    DeleteControl,
}

/// The keys a fault matches: `index.h/`, `index.d/`, `snapshots/`,
/// `sessions/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyClass {
    IndexHead,
    IndexObject,
    Snapshot,
    Session,
}

impl KeyClass {
    pub fn prefix(self) -> &'static str {
        match self {
            KeyClass::IndexHead => "index.h/",
            KeyClass::IndexObject => "index.d/",
            KeyClass::Snapshot => "snapshots/",
            KeyClass::Session => "sessions/",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultKind {
    Fail,
    FailApplied,
    Delay,
    Duplicate,
}

impl FaultKind {
    pub(super) fn action(self) -> FaultAction {
        match self {
            FaultKind::Fail => FaultAction::Fail,
            FaultKind::FailApplied => FaultAction::FailApplied,
            FaultKind::Delay => FaultAction::Delay,
            FaultKind::Duplicate => FaultAction::Duplicate,
        }
    }
}

/// A fault on the `nth` write (1-based) of `class` by client `client`
/// (an index into [`Case::clients`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultSpec {
    pub client: u8,
    pub class: KeyClass,
    pub nth: u8,
    pub kind: FaultKind,
}

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub hosts: HostPlan,
    /// One script per client (1..=3 clients, named a, b, c), run in order.
    pub clients: Vec<Vec<Command>>,
    pub faults: Vec<FaultSpec>,
    /// Offer one `Crash` action.
    pub crash: bool,
    /// Offer `Advance` actions.
    #[serde(default = "yes")]
    pub advances: bool,
    /// Consumed one per decision; past the end, as `policy` says.
    pub choices: Vec<u16>,
    /// What the driver does past the end of `choices`.
    #[serde(default)]
    pub policy: Policy,
    /// Wall-clock skew in seconds of each client, by index into `clients`
    /// (missing: 0). No protocol decision reads a client's wall clock, so a
    /// case must behave the same under any skews.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skews: Vec<i64>,
    /// How Compact runs; DeleteControl is always one decision.
    #[serde(default, skip_serializing_if = "Maintenance::is_whole")]
    pub maintenance: Maintenance,
    /// The store's kind: `Plain` (the fallback, every seed recorded before
    /// put-if-absent heads) or one with put-if-absent. On `Conditional`
    /// the checker also judges invariant 12 and every retained head.
    #[serde(default, skip_serializing_if = "StoreKind::is_plain")]
    pub storage: StoreKind,
    /// The template a case forks. Required: a seed or trace without it, or
    /// with "Plain", does not parse.
    pub template: TemplateKind,
}

/// The repository a [`Template`] holds. `Plain` (the label of cases
/// recorded before every repository was encrypted, which ran encrypted
/// since) went when the seed format was re-recorded.
///
/// It has one variant and stays because committed seeds and traces carry
/// `"template":"Encrypted"` and [`Case::template`] is required.
/// [`Templates`] ignores the kind: a second variant would need
/// `Templates::get` to take it again, and the compiler would not ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TemplateKind {
    /// AES-256-GCM with a cheap KDF: object names are random per run
    /// (nonces), so nothing the driver decides may depend on them.
    Encrypted,
}

/// How the driver runs a Compact command.
///
/// `Stepped` is drawn in cases with time jumps and with crashes. A stepped
/// compact runs in a session (as every driver compact does), so jumps are
/// offered inside it; its marker's heartbeat keeps it live across them, and
/// a jump inside it only makes its "now" (its marker key's mtime, read at
/// its session listing) older, which errs young. A crash of the compact's
/// client is offered too (`crash_inside_a_stepped_compact`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Maintenance {
    /// One decision for the whole command (every seed recorded before
    /// compact ran in a session).
    #[default]
    Whole,
    /// One decision per step operation ([`is_maintenance_step`]), the
    /// command on its own thread, held at a gate between decisions.
    Stepped,
}

impl Maintenance {
    // serde's `skip_serializing_if` passes a reference.
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn is_whole(&self) -> bool {
        *self == Maintenance::Whole
    }
}

/// Most step operations one stepped compact makes; one more is a harness
/// bug (at least twice the largest count the determinism test measures: 47
/// for a lock-free compact, which registers, lists sessions twice and
/// deregisters; each of its re-marks, at most two more, adds a session
/// listing with its GETs, a snapshot listing with its GETs and a head read,
/// so the bound leaves room for both).
pub const MAX_MAINTENANCE_STEPS: usize = 192;

/// The shard listing `list_packs` issues first on a backend without a
/// tree listing (the simulator's store): the step "before compact lists
/// packs".
const FIRST_PACK_SHARD: &str = "packs/00/";

/// Whether `op` on `key` is a step boundary of a stepped compact: every
/// operation under `sessions/`, `index.h/`, `index.d/`, `snapshots/` and
/// `packmaps/`, every delete under `packs/`, and the listing of the first
/// pack shard. Pack PUTs (repack outputs) and pack reads are not steps:
/// they are not where clients interact, and the listing of the other shards
/// runs inside the decision of the first.
///
/// A probe (`crate::repo::ages::is_probe_key`: the put-if-absent check's
/// `sessions/vykar-probe-*`, the clock probes) is never a step: the check
/// runs inside the step that needs it.
pub fn is_maintenance_step(op: OpKind, key: &str) -> bool {
    if crate::repo::ages::is_probe_key(key) {
        return false;
    }
    const PROTOCOL: [&str; 5] = [
        "sessions/",
        "index.h/",
        "index.d/",
        "snapshots/",
        "packmaps/",
    ];
    if PROTOCOL.iter().any(|p| key.starts_with(p)) {
        return true;
    }
    if key.starts_with("packs/") {
        return matches!(op, OpKind::Delete | OpKind::BatchDelete)
            || (op == OpKind::ListMeta && key == FIRST_PACK_SHARD);
    }
    false
}

/// What the driver does past the end of a case's choices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Policy {
    /// Action 0: the first client's next step.
    #[default]
    First,
    /// The first action [`free_actions`] marks free: the client that stepped
    /// last continues; when it has no step, or its last step found
    /// contention ([`LABEL_CONTENDED`]) or ended its command, the lowest client
    /// with a step; when no client has work, `Stop`. The bounded search
    /// (`sim::explore`) runs cases with it.
    Continue,
}

/// The label of a backup's protection step that found contention: a
/// single-writer listing that found another head writer (the backup
/// waits, unmarked), or a pre-head listing of `sessions/` that found a live
/// exclusive session. "lock (locked)" before the lock was removed; recorded
/// seeds carry the value, so it stays.
pub const LABEL_CONTENDED: &str = "wait (locked)";

/// The label of a backup's commit mark (both modes).
pub const LABEL_MARK_COMMITTING: &str = "mark-committing";

/// The label of a single-writer backup's listing of `sessions/` before or
/// after its mark (the single-writer check) that found no other head writer
/// (one that did is [`LABEL_CONTENDED`]).
pub const LABEL_LIST_WRITERS: &str = "list-writers";

/// The label of a backup's pre-head listing of `sessions/` that found no
/// live exclusive session (one that did is [`LABEL_CONTENDED`]); the suspend
/// rule runs in the same decision. "probe-locks" before the lock was
/// removed.
pub const LABEL_LIST_EXCLUSIVE: &str = "list-exclusive";

/// Which of `actions` are free under preemption bounding, given the
/// decisions before it (`previous`): the pick-0 step of the client that
/// stepped last, if it has one and its last step neither was labelled
/// [`LABEL_CONTENDED`] (it yields) nor ended its command (a switch at a
/// command's end is no preemption); otherwise every client's pick-0 step;
/// and `Stop`. Releases, time jumps, crashes, picks other than 0, and steps
/// of another client while the last one can continue are not free.
pub fn free_actions(actions: &[Action], previous: &[TraceEntry]) -> Vec<bool> {
    let last = previous.iter().rev().find_map(|e| match e.action {
        Action::Step { client, .. } => Some((client, e)),
        _ => None,
    });
    let continuing = last.and_then(|(client, e)| {
        let yielded = e.label == LABEL_CONTENDED || e.ended;
        let can_step = actions.contains(&Action::Step { client, pick: 0 });
        (!yielded && can_step).then_some(client)
    });
    actions
        .iter()
        .map(|a| match a {
            Action::Stop => true,
            Action::Step { client, pick: 0 } => continuing.is_none_or(|c| c == *client),
            _ => false,
        })
        .collect()
}

impl Case {
    /// Choices that are not the default.
    pub fn non_default_choices(&self) -> usize {
        self.choices.iter().filter(|c| **c != 0).count()
    }
}

/// A store with init and the control backup `c0` (client "ctl", with the
/// shared file), forked per case: an encrypted repository on the fallback
/// store (`StoreKind::Plain`), whatever `runner::with_store_kind` says.
pub struct Template {
    sim: Sim,
}

impl Default for Template {
    fn default() -> Self {
        Self::new()
    }
}

impl Template {
    pub fn new() -> Self {
        Self::build(true)
    }

    /// The template without the jump after c0's backup: c0's segment is
    /// young in every case, so a sweep keeps its entries and a commit's fold
    /// keeps it as a segment (the young-segment rule under search,
    /// `tests::sim_exhaustive`).
    pub fn young() -> Self {
        Self::build(false)
    }

    fn build(aged: bool) -> Self {
        let mut sim = Sim::with_config(crate::sim::store::SimConfig::default());
        let ctl = sim.client("ctl");
        sim.backup(ctl, "c0", &backup_tree("c0", true)).expect_ok();
        if aged {
            // c0 predates every case by more than T_pack, as a real
            // repository's older snapshots do: its segment is foldable and
            // its entries sweepable, so the fold path and the reuse of a
            // swept chunk stay reachable without jumps.
            sim.advance(crate::repo::ages::T_PACK + std::time::Duration::from_secs(60));
        }
        Self { sim }
    }

    /// A fork of the template, as each case starts from.
    pub fn fork(&self) -> Sim {
        self.sim.fork_for_case()
    }

    /// A fork of the template on a store of `kind` (the template itself is
    /// built on `Plain`).
    pub fn fork_as(&self, kind: StoreKind) -> Sim {
        self.sim.fork_for_case_as(kind)
    }
}

/// The aged template, built on first use: what a caller that runs cases
/// holds (the campaign, the seed runner, replays).
#[derive(Default)]
pub struct Templates {
    template: std::cell::OnceCell<Template>,
}

impl Templates {
    pub fn new() -> Self {
        Self::default()
    }

    /// The template, built on first use (every `TemplateKind` names it).
    pub fn get(&self) -> &Template {
        self.template.get_or_init(Template::new)
    }

    /// [`run_case`] on the template.
    pub fn run(&self, case: &Case) -> Outcome {
        run_case(self.get(), case)
    }
}

/// The tree the driver backs up as snapshot `name` (client `a`'s first
/// backup is `a1`).
pub fn backup_tree(name: &str, shared: bool) -> SourceTree {
    let t = SourceTree::new().file("own.bin", seeded_bytes(name, FILE_SIZE));
    if shared {
        t.file("shared.bin", seeded_bytes("shared", FILE_SIZE))
    } else {
        t
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    /// The next step of client `client`; `pick` chooses among a commit's
    /// start reads.
    Step {
        client: u8,
        pick: u8,
    },
    /// Apply parked effect `parked`.
    Release {
        parked: u64,
    },
    Advance {
        secs: u64,
    },
    Crash {
        client: u8,
    },
    /// End the case (every client done); unreleased effects never land.
    Stop,
}

/// One decision of a trace.
#[derive(Clone, Debug)]
pub struct TraceEntry {
    pub n: usize,
    pub choice: u16,
    pub options: usize,
    pub action: Action,
    /// What ran: the step's name, "upload", a protection step's label,
    /// "finish", "whole", or the action's name; steps run at once after it
    /// follow with `+`.
    pub label: String,
    /// Each op as "client op key-class outcome", in issue order.
    pub ops: Vec<String>,
    /// Store steps of the decision: `(first, last]`.
    pub steps: (u64, u64),
    /// The actions offered at this decision, in the driver's order.
    pub actions: Vec<Action>,
    /// A `Step` that ended its client's command (a finish, a whole
    /// command, a failed upload, a protection that gave up).
    pub ended: bool,
    /// The store clock after the decision.
    pub clock: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct Trace {
    pub case: Case,
    pub entries: Vec<TraceEntry>,
    pub signatures: Vec<Signature>,
    pub report: String,
}

impl Trace {
    /// Entries without random names or times: the action, the label, and
    /// the ops sorted within the entry. A client's reads of `packs/` (not a
    /// protocol key) count once per entry, without their outcome: whether a
    /// presence check SIZEs each pack or LISTs their shards depends on how
    /// the random pack IDs fall into shards.
    pub fn canonical(&self) -> Vec<String> {
        self.entries
            .iter()
            .map(|e| {
                let mut ops: Vec<String> = e
                    .ops
                    .iter()
                    .map(|line| {
                        let parts: Vec<&str> = line.split(' ').collect();
                        match parts.as_slice() {
                            [client, op, "packs/", _]
                                if !matches!(*op, "PutPack" | "Put" | "Delete" | "BatchDelete") =>
                            {
                                format!("{client} reads packs/")
                            }
                            _ => line.clone(),
                        }
                    })
                    .collect();
                ops.sort();
                ops.dedup_by(|a, b| a == b && a.ends_with(" reads packs/"));
                format!("{:?} {} [{}]", e.action, e.label, ops.join(", "))
            })
            .collect()
    }

    /// Human-readable: a first line `case: <json>`, one line per entry
    /// (non-default choices marked `*`), the signatures and the report.
    pub fn render(&self) -> String {
        let mut out = format!(
            "case: {}\n",
            serde_json::to_string(&self.case).expect("case serializes")
        );
        for e in &self.entries {
            let mark = if e.choice == 0 { ' ' } else { '*' };
            out.push_str(&format!(
                "{mark}{:>3} {}/{} {:?} {}\n",
                e.n, e.choice, e.options, e.action, e.label
            ));
            for op in &e.ops {
                out.push_str(&format!("        {op}\n"));
            }
        }
        out.push_str(&format!("signatures: {:?}\n", self.signatures));
        out.push_str(&self.report);
        out
    }

    /// Write [`Self::render`] to `$VYKAR_SIM_TRACE_DIR/<name>.trace`, or
    /// under `<temp>/vykar-sim`.
    pub fn write(&self, name: &str) -> std::io::Result<PathBuf> {
        let dir = std::env::var_os("VYKAR_SIM_TRACE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("vykar-sim"));
        self.write_in(&dir, name)
    }

    /// Write [`Self::render`] to `<dir>/<name>.trace`, creating `dir`.
    pub fn write_in(&self, dir: &std::path::Path, name: &str) -> std::io::Result<PathBuf> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(format!("{name}.trace"));
        std::fs::write(&path, self.render())?;
        Ok(path)
    }
}

/// Parse a written trace's first line back into its case.
pub fn case_from_trace(text: &str) -> Result<Case, String> {
    let line = text.lines().next().ok_or("empty trace")?;
    let json = line
        .strip_prefix("case: ")
        .ok_or("the first line does not start with `case: `")?;
    serde_json::from_str(json).map_err(|e| format!("bad case: {e}"))
}

pub struct Outcome {
    pub report: Report,
    pub signatures: BTreeSet<Signature>,
    pub trace: Trace,
    /// The simulation the case ran in, for tests that read its log.
    pub sim: Sim,
}
