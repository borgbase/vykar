//! Execution: the driver that runs a case one decision at a time ([`run_case`]).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use super::case::{
    ADVANCES, Action, Case, Command, HostPlan, KeyClass, LABEL_CONTENDED, LABEL_LIST_EXCLUSIVE,
    LABEL_LIST_WRITERS, LABEL_MARK_COMMITTING, LATE_BOOT_SECS, MAX_ADVANCES, MAX_DECISIONS,
    MAX_MAINTENANCE_STEPS, Maintenance, Outcome, PROTECTION_ATTEMPTS, Policy, Template, Trace,
    TraceEntry, backup_tree, free_actions, is_maintenance_step,
};
use super::signature::{Signature, classify};
use crate::commands::backup::{self, BackupRequest, CommitInProgress, PendingCommit};
use crate::compress::Compression;
use crate::repo::control::{CancelToken, CommitEvent};
use crate::repo::machine::StepKind;
use crate::repo::{Committed, WriterMode};
use crate::sim::checker::{Invariant, Report, exclusive_key_prefix, is_exclusive_marker_key};
use crate::sim::env::SimMachine;
use crate::sim::fault::{
    ClientId, FaultRule, INJECTED_MARKER, KeyMatch, OpKind, OpMatch, ParkedId,
};
use crate::sim::gate::{GateId, GateRule};
use crate::sim::history::ClientOp;
use crate::sim::log::{OpRecord, key_class};
use crate::sim::runner::{Call, GATE_TIMEOUT, RunResult, Sim, Spawned};
use vykar_storage::StorageBackend;
use vykar_types::error::VykarError;

/// Real time to wait for the heartbeats to settle after a step.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

/// The name of a session's heartbeat thread: a stepped compact's heartbeat
/// runs beside its gated main thread, its operations are not steps.
const HEARTBEAT_THREAD: &str = crate::repo::sessions::HEARTBEAT_THREAD_NAME;

/// Run `case` on a fork of `template`'s store and judge the end state.
pub fn run_case(template: &Template, case: &Case) -> Outcome {
    let mut d = Driver::new(template, case);
    d.run();
    d.verdict()
}

/// A run the driver started.
struct RunCtx {
    index: usize,
    first_step: u64,
    op: ClientOp,
}

enum Phase {
    /// Between commands.
    Idle,
    /// Uploaded: the commit protection (the single-writer listings, the
    /// mark, the pre-head listing of `sessions/`, the suspend rule).
    Probe(Box<ProbeWait>),
    /// The commit machine runs.
    Commit(Box<Running>),
    /// The machine ended with this result; the finish is next.
    Finish(Box<Running>, Box<vykar_types::error::Result<Committed>>),
    /// A stepped compact, held at `gates[next]`.
    Maint(Box<MaintRun>),
}

/// A gate-stepped maintenance run: its thread, one gate per step
/// operation (the `n`th matches the `n`th step op) and the gate it is
/// held at.
struct MaintRun {
    spawned: Spawned,
    gates: Vec<GateId>,
    next: usize,
    /// The compact's session, from its registration key's PUT (its first
    /// step op).
    session: Option<String>,
    /// Its heartbeat thread runs: registered and adopted, not yet ended.
    /// Adopted is known from the first step op after the registration's
    /// listing of `sessions/` (the exclusive sessions' check: the first one
    /// held after the registration key's PUT; a retry of it, made only
    /// while an exclusive session's key is listed, is one too) that is not
    /// a delete of its own key: any other step op after the registration
    /// (the single-writer check's listing of `sessions/`, sessions #1, or
    /// the listing of the first pack shard) follows the adoption. Any
    /// delete of its own key (a failed registration, or the deregistration,
    /// which stops the heartbeat before its first delete) ends it.
    heartbeat: bool,
    /// A delete of its own marker key was held: no heartbeat from here on.
    ended: bool,
    /// The registration's listing of `sessions/` was held.
    listed: bool,
    /// The registration probe passed and the session was adopted.
    adopted: bool,
}

impl MaintRun {
    /// Track the run's session from the step op it is held at;
    /// `exclusive_listed`: `sessions/` holds an exclusive session's key (the
    /// registration may retry its listing).
    fn observe(&mut self, held: &crate::sim::gate::Paused, exclusive_listed: bool) {
        let own_key = |id: &str| {
            held.key
                .strip_prefix("sessions/")
                .is_some_and(|rest| rest.starts_with(id))
        };
        let registration = self.session.is_none()
            && held.op.is_write()
            && held.key.starts_with("sessions/")
            && held.key.ends_with(".json");
        if registration {
            self.session = crate::repo::sessions::parse_session_marker_key(&held.key)
                .map(|(id, _)| id.to_string());
            self.heartbeat = false;
            return;
        }
        if let Some(id) = self.session.as_deref()
            && held.op.is_delete()
            && own_key(id)
        {
            self.ended = true;
        }
        let listing = held.op == OpKind::ListMeta && held.key == "sessions/";
        if self.session.is_some() && !self.ended {
            if listing && !self.adopted && (!self.listed || exclusive_listed) {
                self.listed = true;
            } else if self.listed {
                self.adopted = true;
            }
        }
        self.heartbeat = self.adopted && !self.ended;
    }
}

/// A backup between its upload and its commit machine: the steps of
/// `PendingCommit::protect_commit`, one decision each, with up to
/// [`PROTECTION_ATTEMPTS`] contended ones. Single-writer: the listing
/// before the mark, the mark, the listing after it, the pre-head listing;
/// multi-writer: the mark, the pre-head listing. The suspend rule runs in
/// the pre-head listing's decision.
struct ProbeWait {
    run: RunCtx,
    pending: PendingCommit,
    /// The listing before the mark passed (single-writer).
    listed_before: bool,
    /// The listing after the mark passed (single-writer).
    listed_after: bool,
    attempts: u32,
    fold: bool,
}

struct Running {
    run: RunCtx,
    commit: CommitInProgress,
}

struct Actor {
    name: &'static str,
    client: ClientId,
    script: VecDeque<Command>,
    backups: usize,
    phase: Phase,
}

impl Actor {
    fn has_work(&self) -> bool {
        !matches!(self.phase, Phase::Idle) || !self.script.is_empty()
    }

    /// Its session is registered and its heartbeat runs: a stepped compact's
    /// once adopted (`MaintRun::heartbeat`).
    fn heartbeat(&self) -> bool {
        match &self.phase {
            Phase::Idle => false,
            Phase::Maint(m) => m.heartbeat,
            _ => true,
        }
    }
}

const NAMES: [&str; 3] = ["a", "b", "c"];

struct Driver<'c> {
    sim: Sim,
    case: &'c Case,
    actors: Vec<Actor>,
    advances: usize,
    crashed: bool,
    entries: Vec<TraceEntry>,
}

/// The commit's progress events; the driver has no use for them.
fn no_events(_: CommitEvent) {}

impl<'c> Driver<'c> {
    fn new(template: &Template, case: &'c Case) -> Self {
        assert!(
            (1..=NAMES.len()).contains(&case.clients.len()),
            "a case has 1 to 3 clients"
        );
        assert!(
            case.clients
                .iter()
                .flatten()
                .filter(|c| **c == Command::DeleteControl)
                .count()
                <= 1,
            "at most one DeleteControl per case"
        );
        let mut sim = template.fork_as(case.storage);
        let mut first_client: Option<ClientId> = None;
        let actors: Vec<Actor> = case
            .clients
            .iter()
            .zip(NAMES)
            .map(|(script, name)| {
                let client = match case.hosts {
                    HostPlan::SameMachine => {
                        let machine = SimMachine::new("sim-host", Some("boot-host"));
                        match first_client {
                            None => sim.client_at(name, machine),
                            Some(first) => sim.client_sharing(name, machine, first),
                        }
                    }
                    HostPlan::Distinct => sim.client(name),
                    HostPlan::SameHostname => {
                        sim.client_on(name, "ubuntu", Some(&format!("boot-{name}")))
                    }
                    HostPlan::LateClone => {
                        let mut machine = SimMachine::new("ubuntu", Some(&format!("boot-{name}")));
                        if name != NAMES[0] {
                            let placed = chrono::Duration::from_std(sim.time().elapsed())
                                .expect("sim time in range");
                            machine = machine
                                .booted_at(placed + chrono::Duration::seconds(LATE_BOOT_SECS));
                        }
                        sim.client_at(name, machine)
                    }
                };
                first_client.get_or_insert(client);
                Actor {
                    name,
                    client,
                    script: script.iter().cloned().collect(),
                    backups: 0,
                    phase: Phase::Idle,
                }
            })
            .collect();
        for (actor, &skew) in actors.iter().zip(&case.skews) {
            if skew != 0 {
                sim.set_skew(actor.client, chrono::Duration::seconds(skew));
            }
        }
        for f in &case.faults {
            let Some(actor) = actors.get(usize::from(f.client)) else {
                continue;
            };
            // Session faults never land on a probe (`sessions/vykar-probe-*`,
            // `sessions/vykar-clock-*`), so a seed's nth session write is
            // the same marker write as before the probes moved there.
            let key = match f.class {
                KeyClass::Session => KeyMatch::SessionKey,
                class => KeyMatch::Prefix(class.prefix().into()),
            };
            sim.fault(
                FaultRule::new(OpMatch::AnyWrite, key, f.kind.action())
                    .client(actor.client)
                    .nth(u32::from(f.nth.max(1))),
            );
        }
        Self {
            sim,
            case,
            actors,
            advances: 0,
            crashed: false,
            entries: Vec::new(),
        }
    }

    /// Whether actor `i` is offered a step (or a crash): it has work and,
    /// on [`HostPlan::SameMachine`], every earlier actor is done.
    fn may_step(&self, i: usize) -> bool {
        self.actors[i].has_work()
            && (self.case.hosts != HostPlan::SameMachine
                || self.actors[..i].iter().all(|a| !a.has_work()))
    }

    /// The actions of the next decision, in the fixed order.
    fn actions(&self) -> Vec<Action> {
        let parked: Vec<Action> = self
            .sim
            .store()
            .parked()
            .iter()
            .map(|p| Action::Release { parked: p.id.0 })
            .collect();
        if !self.actors.iter().any(Actor::has_work) {
            let mut out = vec![Action::Stop];
            out.extend(parked);
            return out;
        }
        let mut out = Vec::new();
        for (i, a) in self.actors.iter().enumerate() {
            if !self.may_step(i) {
                continue;
            }
            let client = i as u8;
            let picks = match &a.phase {
                Phase::Commit(r) => r.commit.enabled().len().max(1),
                _ => 1,
            };
            for pick in 0..picks {
                out.push(Action::Step {
                    client,
                    pick: pick as u8,
                });
            }
        }
        out.extend(parked);
        if self.case.advances && self.advances < MAX_ADVANCES {
            out.extend(ADVANCES.iter().map(|&secs| Action::Advance { secs }));
        }
        if self.case.crash && !self.crashed {
            for i in 0..self.actors.len() {
                if self.may_step(i) {
                    out.push(Action::Crash { client: i as u8 });
                }
            }
        }
        out
    }

    fn run(&mut self) {
        for n in 0.. {
            assert!(
                n < MAX_DECISIONS,
                "case not done after {MAX_DECISIONS} decisions:\n{}",
                self.trace_text()
            );
            let actions = self.actions();
            let index = match (self.case.choices.get(n), self.case.policy) {
                (Some(c), _) => usize::from(*c) % actions.len(),
                (None, Policy::First) => 0,
                (None, Policy::Continue) => free_actions(&actions, &self.entries)
                    .iter()
                    .position(|f| *f)
                    .unwrap_or_else(|| {
                        panic!("no free action among {actions:?}:\n{}", self.trace_text())
                    }),
            };
            // Under `First` the raw choice, as given; under `Continue` the
            // index taken.
            let choice = match self.case.policy {
                Policy::First => self.case.choices.get(n).copied().unwrap_or(0),
                Policy::Continue => u16::try_from(index).expect("fewer than 2^16 actions"),
            };
            let action = actions[index].clone();
            let first = self.sim.store().step();
            let mut ended = false;
            let label = match &action {
                Action::Stop => {
                    self.push_entry(n, choice, actions, action, "stop".into(), first, false);
                    return;
                }
                Action::Step { client, pick } => {
                    let i = usize::from(*client);
                    let label = self.step_actor(i, usize::from(*pick));
                    ended = matches!(self.actors[i].phase, Phase::Idle);
                    label
                }
                Action::Release { parked } => {
                    self.sim.release(ParkedId(*parked));
                    "release".into()
                }
                Action::Advance { secs } => {
                    self.advances += 1;
                    self.sim.advance(Duration::from_secs(*secs));
                    "advance".into()
                }
                Action::Crash { client } => {
                    self.crashed = true;
                    self.crash(usize::from(*client));
                    "crash".into()
                }
            };
            self.settle();
            self.push_entry(n, choice, actions, action, label, first, ended);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_entry(
        &mut self,
        n: usize,
        choice: u16,
        actions: Vec<Action>,
        action: Action,
        label: String,
        first: u64,
        ended: bool,
    ) {
        let store = self.sim.store();
        self.entries.push(TraceEntry {
            n,
            choice,
            options: actions.len(),
            action,
            label,
            ops: Vec::new(),
            steps: (first, store.step()),
            clock: store.now(),
            actions,
            ended,
        });
    }

    /// Wait until every live heartbeat is blocked on virtual time again.
    fn settle(&self) {
        let alive = self.actors.iter().filter(|a| a.heartbeat()).count();
        assert!(
            self.sim.time().wait_for_waiters(alive, SETTLE_TIMEOUT),
            "heartbeats did not settle to {alive} waiters within {SETTLE_TIMEOUT:?} \
                 (waiters: {:?}):\n{}",
            self.sim.time().waiters(),
            self.trace_text()
        );
    }

    fn label(&self, i: usize, label: &'static str) {
        self.sim
            .store()
            .set_label(self.actors[i].client, Some(label));
    }

    fn unlabel(&self, i: usize) {
        self.sim.store().set_label(self.actors[i].client, None);
    }

    /// Run actor `i`'s next step; returns its label.
    fn step_actor(&mut self, i: usize, pick: usize) -> String {
        let phase = std::mem::replace(&mut self.actors[i].phase, Phase::Idle);
        let label = match phase {
            Phase::Idle => self.start_command(i),
            Phase::Probe(w) => self.probe_step(i, w),
            Phase::Commit(r) => self.commit_step(i, r, pick),
            Phase::Finish(r, result) => self.finish(i, r, *result),
            Phase::Maint(m) => self.maint_step(i, m),
        };
        self.unlabel(i);
        label
    }

    /// Start a stepped compact on its own thread and wait until it is held
    /// at its first step operation.
    fn start_stepped_compact(&mut self, i: usize) -> String {
        let c = self.actors[i].client;
        let gates: Vec<GateId> = (1..=MAX_MAINTENANCE_STEPS as u32)
            .map(|n| {
                self.sim.gate(
                    GateRule::new(c, OpMatch::Any, KeyMatch::Any)
                        .filter(is_maintenance_step)
                        .not_on_thread(HEARTBEAT_THREAD)
                        .nth(n),
                )
            })
            .collect();
        self.label(i, "compact");
        let spawned = self.sim.spawn(c, Call::Compact);
        let m = Box::new(MaintRun {
            spawned,
            gates,
            next: 0,
            session: None,
            heartbeat: false,
            ended: false,
            listed: false,
            adopted: false,
        });
        self.await_maint(i, m);
        "compact start".into()
    }

    /// Let the operation a stepped compact is held at run, then wait until
    /// it is held at the next one or has ended.
    fn maint_step(&mut self, i: usize, mut m: Box<MaintRun>) -> String {
        let gate = m.gates[m.next];
        let held = self.sim.store().gate_paused(gate).unwrap_or_else(|| {
            panic!(
                "harness: stepped compact not held at its gate:
{}",
                self.trace_text()
            )
        });
        let label = format!("compact {:?} {}", held.op, key_class(&held.key));
        self.label(i, "compact");
        self.sim.resume(gate);
        m.next += 1;
        self.await_maint(i, m);
        label
    }

    /// Wait for `m` to be held at `gates[next]` (phase `Maint`) or to
    /// end (joined and recorded; phase `Idle`). Asserts that every held op
    /// comes from the run's own thread and that no gate was missed.
    fn await_maint(&mut self, i: usize, mut m: Box<MaintRun>) {
        assert!(
            m.next < m.gates.len(),
            "harness: a stepped compact made more than {MAX_MAINTENANCE_STEPS} step ops:
{}",
            self.trace_text()
        );
        let held = self
            .sim
            .poll_paused(m.gates[m.next], GATE_TIMEOUT)
            .unwrap_or_else(|e| {
                panic!(
                    "harness: {e}:
{}",
                    self.trace_text()
                )
            });
        match held {
            Some(p) => {
                let thread = format!(
                    "sim-{}-{}",
                    self.sim.store().client_name(self.actors[i].client),
                    m.spawned.index()
                );
                assert_eq!(
                    p.thread,
                    thread,
                    "harness: a stepped compact held off its main thread:
{}",
                    self.trace_text()
                );
                let exclusive_listed = self
                    .sim
                    .store()
                    .keys(&exclusive_key_prefix())
                    .iter()
                    .any(|k| is_exclusive_marker_key(k));
                m.observe(&p, exclusive_listed);
                self.actors[i].phase = Phase::Maint(m);
            }
            None => self.end_maint(*m),
        }
    }

    /// Open every gate of `m` not passed yet (each must still be armed or
    /// held: one that is neither was missed) and join the run.
    fn end_maint(&mut self, m: MaintRun) {
        let MaintRun {
            spawned,
            gates,
            next,
            ..
        } = m;
        for g in &gates[next..] {
            if let Err(e) = self.sim.store().resume_gate(*g) {
                panic!(
                    "harness: stepped compact gate {g:?}: {e}:
{}",
                    self.trace_text()
                );
            }
        }
        self.sim.join(spawned);
    }

    fn start_command(&mut self, i: usize) -> String {
        let Some(cmd) = self.actors[i].script.pop_front() else {
            return "idle".into();
        };
        let c = self.actors[i].client;
        match cmd {
            Command::Backup { shared, fold } => {
                self.label(i, "upload");
                self.actors[i].backups += 1;
                let snapshot = format!("{}{}", self.actors[i].name, self.actors[i].backups);
                let src = self
                    .sim
                    .prepare_backup_source(&snapshot, backup_tree(&snapshot, shared));
                let started = self.sim.begin_run(c);
                let first_step = self.sim.store().step();
                let run = RunCtx {
                    index: started.index,
                    first_step,
                    op: ClientOp::Backup {
                        snapshot: snapshot.clone(),
                    },
                };
                let mut cfg = started.cfg;
                cfg.limits.threads = 1;
                let handle = self.sim.store().handle(c);
                let wrap = move |_: Box<dyn StorageBackend>| -> Box<dyn StorageBackend> {
                    Box::new(handle.clone())
                };
                let source_paths = vec![src.to_string_lossy().into_owned()];
                let req = BackupRequest {
                    snapshot_name: &snapshot,
                    passphrase: cfg.encryption.passphrase.as_deref(),
                    source_paths: &source_paths,
                    source_label: "sim",
                    exclude_patterns: &[],
                    exclude_if_present: &[],
                    one_file_system: true,
                    git_ignore: false,
                    xattrs_enabled: false,
                    compression: Compression::None,
                    command_dumps: &[],
                    verbose: false,
                };
                match backup::upload(
                    &cfg,
                    &req,
                    None,
                    &CancelToken::new(),
                    Some(&wrap),
                    started.env,
                ) {
                    Ok(mut pending) => {
                        pending.join_background_writes();
                        // The mode was decided right after open (its
                        // put-if-absent check wrote probes under sessions/
                        // before the upload); this hits the cache.
                        match pending.decide_mode() {
                            Ok(_) => {
                                self.actors[i].phase = Phase::Probe(Box::new(ProbeWait {
                                    run,
                                    pending,
                                    listed_before: false,
                                    listed_after: false,
                                    attempts: 0,
                                    fold,
                                }));
                            }
                            Err(e) => {
                                pending.abandon();
                                self.end_run(i, run, Err(e));
                            }
                        }
                    }
                    Err((_, e)) => self.end_run(i, run, Err(e)),
                }
                "upload".into()
            }
            Command::Compact if self.case.maintenance == Maintenance::Stepped => {
                self.start_stepped_compact(i)
            }
            Command::Compact => {
                self.label(i, "whole");
                self.sim.call(c, Call::Compact);
                "whole compact".into()
            }
            Command::DeleteControl => {
                self.label(i, "whole");
                self.sim.call(
                    c,
                    Call::Delete {
                        names: vec!["c0".into()],
                    },
                );
                "whole delete".into()
            }
        }
    }

    /// One step of a backup's commit protection, mirroring
    /// `PendingCommit::protect_commit`: the listing before the mark
    /// (single-writer), the mark, the listing after it (single-writer), or
    /// the pre-head listing of `sessions/` with the suspend rule; a listing
    /// that finds no live exclusive session and a rule that proceeds start
    /// the commit machine in the same decision.
    fn probe_step(&mut self, i: usize, mut w: Box<ProbeWait>) -> String {
        let single = w.pending.protection_mode() == Some(WriterMode::Single);
        let marked = w.pending.is_marked();
        if single && !marked && !w.listed_before {
            self.label(i, LABEL_LIST_WRITERS);
            return match w.pending.list_before_mark() {
                Ok(()) => {
                    w.listed_before = true;
                    self.actors[i].phase = Phase::Probe(w);
                    LABEL_LIST_WRITERS.into()
                }
                Err(e) => self.contended(i, w, e, LABEL_LIST_WRITERS),
            };
        }
        if !marked {
            self.label(i, LABEL_MARK_COMMITTING);
            return match w.pending.mark_committing() {
                Ok(()) => {
                    w.listed_before = false;
                    self.actors[i].phase = Phase::Probe(w);
                    LABEL_MARK_COMMITTING.into()
                }
                Err(e) => {
                    let ProbeWait { run, pending, .. } = *w;
                    pending.abandon();
                    self.end_run(i, run, Err(e));
                    format!("{LABEL_MARK_COMMITTING} (failed)")
                }
            };
        }
        if single && !w.listed_after {
            self.label(i, LABEL_LIST_WRITERS);
            return match w.pending.list_after_mark() {
                Ok(()) => {
                    w.listed_after = true;
                    self.actors[i].phase = Phase::Probe(w);
                    LABEL_LIST_WRITERS.into()
                }
                // Unmarked by the listing: the next attempt lists before
                // the mark again.
                Err(e) => self.contended(i, w, e, LABEL_LIST_WRITERS),
            };
        }
        self.label(i, LABEL_LIST_EXCLUSIVE);
        let probed = w
            .pending
            .list_before_head()
            .and_then(|()| w.pending.suspend_rule());
        match probed {
            Ok(backup::Protection::Proceed) => {
                let ProbeWait {
                    run,
                    mut pending,
                    fold,
                    ..
                } = *w;
                if fold {
                    pending.repo_mut().request_index_fold();
                }
                let commit = pending.begin_commit();
                let mut label = String::from(LABEL_LIST_EXCLUSIVE);
                self.run_locals(i, Box::new(Running { run, commit }), Ok(()), &mut label);
                label
            }
            Ok(backup::Protection::Restart) => {
                // Unmarked; the protection runs again in the new mode.
                w.listed_before = false;
                w.listed_after = false;
                self.actors[i].phase = Phase::Probe(w);
                format!("{LABEL_LIST_EXCLUSIVE} (mode changed)")
            }
            Err(e) => self.contended(i, w, e, LABEL_LIST_EXCLUSIVE),
        }
    }

    /// A protection step of actor `i` that failed with `e` (`label`: the
    /// step's): `Locked` with attempts left waits (the next attempt starts
    /// at the top of the protection: a single-writer backup the listing
    /// unmarked lists before the mark again, a marked one after it); any
    /// other error, or the last attempt, abandons the commit.
    fn contended(&mut self, i: usize, mut w: Box<ProbeWait>, e: VykarError, label: &str) -> String {
        match e {
            VykarError::Locked(_) if w.attempts + 1 < PROTECTION_ATTEMPTS => {
                w.attempts += 1;
                w.listed_before = false;
                w.listed_after = false;
                self.actors[i].phase = Phase::Probe(w);
                LABEL_CONTENDED.into()
            }
            e => {
                let ProbeWait { run, pending, .. } = *w;
                pending.abandon();
                self.end_run(i, run, Err(e));
                format!("{label} (gave up)")
            }
        }
    }

    fn commit_step(&mut self, i: usize, mut r: Box<Running>, pick: usize) -> String {
        let kind = r
            .commit
            .enabled()
            .get(pick)
            .copied()
            .unwrap_or(StepKind::Local);
        let mut label = kind.name().to_string();
        self.label(i, kind.name());
        let result = r.commit.step(pick, &no_events);
        self.run_locals(i, r, result, &mut label);
        label
    }

    /// After a step: run the `Local` steps that follow at once, then set
    /// the phase from where the machine stands.
    fn run_locals(
        &mut self,
        i: usize,
        mut r: Box<Running>,
        mut result: vykar_types::error::Result<()>,
        label: &mut String,
    ) {
        while result.is_ok() && r.commit.enabled() == [StepKind::Local] {
            self.label(i, StepKind::Local.name());
            label.push_str(" +local");
            result = r.commit.step(0, &no_events);
        }
        self.actors[i].phase = match result {
            Err(e) => Phase::Finish(r, Box::new(Err(e))),
            Ok(()) if r.commit.enabled().is_empty() => {
                let out = r.commit.take_output().ok_or_else(|| {
                    VykarError::Other("BUG: the commit machine ended without an output".into())
                });
                Phase::Finish(r, Box::new(out))
            }
            Ok(()) => Phase::Commit(r),
        };
    }

    fn finish(
        &mut self,
        i: usize,
        r: Box<Running>,
        result: vykar_types::error::Result<Committed>,
    ) -> String {
        self.label(i, "finish");
        let Running { run, commit } = *r;
        let outcome = commit
            .finish(result, None, &crate::repo::control::CancelToken::new())
            .map(|o| (Vec::new(), format!("partial: {}", o.is_partial)));
        self.end_run(i, run, outcome);
        "finish".into()
    }

    fn end_run(&mut self, i: usize, run: RunCtx, result: RunResult) {
        let c = self.actors[i].client;
        self.sim
            .finish_driven_run(c, run.index, run.op, run.first_step, result);
    }

    /// Crash actor `i`: every later op of it fails; its session and
    /// repository are dropped without cleanup (the deregistration fails),
    /// a run in progress ends with an injected error, and the rest of its
    /// script is dropped.
    fn crash(&mut self, i: usize) {
        let c = self.actors[i].client;
        self.label(i, "crash");
        self.sim.crash(c);
        self.actors[i].script.clear();
        let phase = std::mem::replace(&mut self.actors[i].phase, Phase::Idle);
        let run = match phase {
            Phase::Idle => None,
            Phase::Probe(w) => {
                let ProbeWait { run, pending, .. } = *w;
                drop(pending);
                Some(run)
            }
            Phase::Commit(r) | Phase::Finish(r, _) => {
                let Running { run, commit } = *r;
                drop(commit);
                Some(run)
            }
            // The crashed client's ops fail from here on; let the thread
            // run to its end and record it as `Sim::crash` leaves it.
            Phase::Maint(m) => {
                self.end_maint(*m);
                None
            }
        };
        if let Some(run) = run {
            let err = VykarError::Other(format!("{INJECTED_MARKER}: client crashed"));
            self.end_run(i, run, Err(err));
        }
        self.unlabel(i);
    }

    fn trace(&self, report: &Report, signatures: &BTreeSet<Signature>) -> Trace {
        let log = self.sim.store().log();
        let names: BTreeMap<ClientId, String> = log
            .iter()
            .map(|r| (r.client, self.sim.store().client_name(r.client)))
            .collect();
        let entries = self
            .entries
            .iter()
            .map(|e| {
                let mut e = e.clone();
                e.ops = log
                    .iter()
                    .filter(|r| r.step > e.steps.0 && r.step <= e.steps.1)
                    .map(|r| op_line(r, &names))
                    .collect();
                e
            })
            .collect();
        Trace {
            case: self.case.clone(),
            entries,
            signatures: signatures.iter().copied().collect(),
            report: report.to_string(),
        }
    }

    fn trace_text(&self) -> String {
        self.trace(&Report::default(), &BTreeSet::new()).render()
    }

    fn verdict(self) -> Outcome {
        // Invariant 12 is asked for by the repository's mode: heads are
        // put-if-absent on a multi-writer repository.
        let set = Invariant::judged(self.case.storage.records_multi_writer());
        let report = self.sim.check_invariants(&set);
        let signatures = classify(&self.sim, &report);
        let trace = self.trace(&report, &signatures);
        Outcome {
            report,
            signatures,
            trace,
            sim: self.sim,
        }
    }
}

/// "client op key-class outcome".
fn op_line(r: &OpRecord, names: &BTreeMap<ClientId, String>) -> String {
    format!(
        "{} {:?} {} {}",
        names.get(&r.client).map_or("?", String::as_str),
        r.op,
        key_class(&r.key),
        r.outcome.name()
    )
}
