//! The deterministic driver over the steppable commit machines.
//!
//! A [`Case`] is a scenario (hosts, one script of commands per client), a
//! fault plan and a choice sequence. The driver runs it single-threaded in
//! the sense that exactly one step runs at a time and nothing runs between
//! steps: at every decision it lists the actions that can run next in a
//! fixed order (a client's next step, the release of a parked effect, a jump
//! of virtual time, a crash), takes the next choice modulo their number
//! (past the end of the choices, 0), and runs that action to its end. Client
//! code still uses its own threads inside a step (the upload pipeline, pack
//! verification, the cleanup thread at the commit point), and each backup
//! keeps its heartbeat thread; after every step the driver waits until each
//! live heartbeat is blocked on virtual time again, so the store sees
//! nothing between decisions.
//!
//! A backup is upload (registration, open, phase 1 and the commit mode's
//! decision), then its commit protection one step per decision, with up to
//! [`PROTECTION_ATTEMPTS`] contended steps: on a single-writer repository
//! the listing of `sessions/` before the mark, the commit mark, the listing
//! after it and the pre-head listing of `sessions/` for a live exclusive
//! session; on a multi-writer one the mark and the pre-head listing; the
//! suspend rule runs in the pre-head listing's decision. Then one decision
//! per step of its `BackupCommit` machine (`Local` steps run right after the
//! step before them), then its finish.
//! Compact is one decision (`Maintenance::Whole`, every seed recorded
//! before compact ran in a session) or one decision per protocol-key
//! operation (`Stepped`: gate-stepped on its own thread; the commit machines
//! are steppable, compact is not a machine; see [`is_maintenance_step`]). A
//! stepped compact runs in a session (it registers a session marker, its
//! heartbeat running beside its gated main thread), so jumps of time are
//! offered inside it as well as before and after it; crashes are offered
//! too.
//! Delete is one decision. Both run their index writes through the same
//! publish machine, driven to the end inside the command.
//!
//! [`run_case`] judges the end state with the checker and classifies what
//! it found by [`Signature`]. The [`Trace`] names no random key or time,
//! so its canonical form is the same on every run of a case.

mod case;
mod run;
mod signature;

pub use super::store::StoreKind;
pub use case::{
    ADVANCES, Action, Case, Command, FaultKind, FaultSpec, HostPlan, KeyClass, LABEL_CONTENDED,
    LABEL_LIST_EXCLUSIVE, LABEL_LIST_WRITERS, LABEL_MARK_COMMITTING, LATE_BOOT_SECS, MAX_ADVANCES,
    MAX_DECISIONS, MAX_MAINTENANCE_STEPS, Maintenance, Outcome, PROTECTION_ATTEMPTS, Policy,
    Template, TemplateKind, Templates, Trace, TraceEntry, backup_tree, case_from_trace,
    free_actions, is_maintenance_step,
};
pub use run::run_case;
pub use signature::Signature;
pub(crate) use signature::{Evidence, classify, classify_end_state, classify_evidence};
