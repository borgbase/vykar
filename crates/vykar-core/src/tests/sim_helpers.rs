//! The preamble the simulator tests share: their small source tree, a
//! backup call over it, the default sim and the op-log filters.

use crate::sim::{Call, ClientId, OpKind, OpRecord, Sim, SimConfig, SourceTree, StoreKind};

/// The size of each file in [`tree`].
pub(crate) const FILE_SIZE: usize = 16 * 1024;

/// Two seeded files of [`FILE_SIZE`].
pub(crate) fn tree(name: &str) -> SourceTree {
    SourceTree::seeded(name, 2, FILE_SIZE)
}

/// A backup of [`tree`]`(name)` as snapshot `name`.
pub(crate) fn backup_call(name: &str) -> Call {
    Call::Backup {
        snapshot: name.into(),
        tree: tree(name),
    }
}

/// An encrypted repository on a store of `kind`: multi-writer where the
/// client's handle offers put-if-absent.
pub(crate) fn encrypted(kind: StoreKind) -> Sim {
    Sim::with_config(SimConfig {
        kind,
        ..SimConfig::default()
    })
}

/// The records of `client`'s run `run`.
pub(crate) fn records(sim: &Sim, client: ClientId, run: usize) -> Vec<OpRecord> {
    sim.store()
        .log()
        .into_iter()
        .filter(|r| r.client == client && r.run == Some(run))
        .collect()
}

/// Head creates (put-if-absent of `index.h/`) among `recs`.
pub(crate) fn head_creates(recs: &[OpRecord]) -> Vec<&OpRecord> {
    recs.iter()
        .filter(|r| r.op == OpKind::PutIfAbsent && r.key.starts_with("index.h/"))
        .collect()
}
