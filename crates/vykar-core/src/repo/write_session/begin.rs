//! How a write session runs ([`WriteSessionOptions`]) and how one begins over a
//! repository's index ([`Repo::begin_write_session`]).

use super::{DEFAULT_SESSION_ID, SessionView, WriteSession};
use crate::index::IndexDelta;
use crate::repo::Repo;
use crate::repo::memory_budget::PackPolicy;
use crate::repo::pack::{compute_data_pack_target, compute_tree_pack_target};
use vykar_storage::BackendProfile;

/// `max_in_flight_uploads` of `WriteSessionOptions::default()`.
const DEFAULT_MAX_IN_FLIGHT_UPLOADS: usize = 2;

/// How a write session runs. `Default` is what non-backup writers (repair,
/// tests) use.
#[derive(Debug, Clone)]
pub struct WriteSessionOptions {
    /// Names the session's `pending_index` journal.
    pub session_id: String,
    /// Bound on in-flight background pack uploads; a backup takes it from
    /// [`BackendProfile::transfer_width`]. The queue admits
    /// `UPLOAD_QUEUE_HEADROOM` more sealed packs before the producer blocks
    /// (see `UploadQueue::wait_for_slot`).
    pub max_in_flight_uploads: usize,
    /// How sealed-but-unwritten packs share memory with the backup
    /// pipeline (see [`PackPolicy`]).
    pub pack_policy: PackPolicy,
    /// Stream data packs to the backend while they fill
    /// (see `WriteSession::stream_data_packs`).
    pub stream_data_packs: bool,
}

impl Default for WriteSessionOptions {
    fn default() -> Self {
        Self {
            session_id: DEFAULT_SESSION_ID.to_string(),
            max_in_flight_uploads: DEFAULT_MAX_IN_FLIGHT_UPLOADS,
            // Inert without a pipeline.
            pack_policy: PackPolicy::LendHalf,
            stream_data_packs: false,
        }
    }
}

impl WriteSessionOptions {
    /// Options for a backup against a backend with `profile`.
    pub fn for_backup(session_id: String, profile: BackendProfile) -> Self {
        Self {
            session_id,
            max_in_flight_uploads: profile.transfer_width,
            pack_policy: if profile.local {
                PackPolicy::CapAtTarget
            } else {
                PackPolicy::LendHalf
            },
            // Data packs go straight to a temp file in the repository where the
            // backend can do that (local), instead of holding up to two pack
            // buffers (filling + sealed) on the heap.
            stream_data_packs: profile.staged_put,
        }
    }
}

impl Repo {
    /// Begin a write session over this repository's index as it is now.
    ///
    /// Creates a fresh [`WriteSession`] with pack targets computed from the
    /// current chunk index and repo config. The chunk-store and flush
    /// methods are on the session; a save
    /// (`RepoWriter::save_session`) or a backup commit consumes it, and
    /// [`WriteSession::flush_on_abort`] ends it on failure. A failed upload
    /// fails the session: stores, flushes and saves then return its error.
    ///
    /// Over an unedited index the session resolves existing chunks against
    /// the repository's index view as it is now (the table and the head's
    /// segments applied over it), and records reuse of table chunks by table
    /// position and of segment additions by their position among the view's
    /// additions (see `ReusedChunks`); backup workers get a prefilter over
    /// the same view. Over an index with unsaved edits (repair) every lookup
    /// and every reuse goes through the live index by key, and there is no
    /// prefilter.
    ///
    /// Applies every field of `opts`. No I/O.
    pub fn begin_write_session(&self, opts: &WriteSessionOptions) -> WriteSession {
        let num_packs = self.chunk_index.count_distinct_packs();
        let data_target = compute_data_pack_target(
            num_packs,
            self.config.min_pack_size,
            self.config.max_pack_size,
            !opts.stream_data_packs,
        );
        let tree_target = compute_tree_pack_target(self.config.min_pack_size);
        let mut ws = WriteSession::new(
            data_target,
            tree_target,
            opts.max_in_flight_uploads.max(1),
            self.content_hash(),
        );
        ws.persisted_pack_count = num_packs;
        ws.session_id.clone_from(&opts.session_id);
        ws.stream_data_packs = opts.stream_data_packs;
        ws.memory
            .configure(opts.pack_policy, !opts.stream_data_packs);
        ws.existing_packs = Some(std::sync::Arc::new(
            crate::repo::existing_pack::ExistingPacks::new(self.host_env.clone()),
        ));
        ws.view = self.chunk_index.view().map(|view| SessionView {
            view,
            state: self.chunk_index.state().clone(),
            sweep_gen: self.index_head.as_ref().map_or(0, |h| h.sweep.generation),
        });
        // Without a head the view cannot be compared with the latest head
        // at commit: the commit re-checks every reused chunk.
        if self.index_head.is_none() {
            ws.view = None;
        }
        ws.index_delta = Some(match &ws.view {
            Some(v) => IndexDelta::for_view(&v.view),
            None => IndexDelta::new(),
        });
        ws
    }

    /// Make `index` the repository's table and restart `ws`'s lookups and
    /// delta over it, as if the session had begun with it loaded (for
    /// testing).
    #[cfg(test)]
    pub(crate) fn set_session_table_for_test(
        &mut self,
        ws: &mut WriteSession,
        index: &crate::index::ChunkIndex,
    ) {
        use std::sync::Arc;
        let table = crate::testutil::base_table_of(index);
        self.chunk_index = crate::index::LiveIndex::from_table(Arc::clone(&table));
        let view = SessionView {
            view: self
                .chunk_index
                .view()
                .expect("an unedited index has a view"),
            state: self.chunk_index.state().clone(),
            sweep_gen: self.index_head.as_ref().map_or(0, |h| h.sweep.generation),
        };
        ws.index_delta = Some(IndexDelta::for_view(&view.view));
        ws.view = Some(view);
    }
}

#[cfg(test)]
mod tests;
