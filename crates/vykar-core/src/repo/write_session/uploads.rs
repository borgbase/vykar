//! A write session's pack uploads and journal writes: queueing sealed packs,
//! joining them, and recording each confirmed pack.

use std::collections::HashMap as StdHashMap;
use std::sync::Arc;

use crate::index::PendingIndexJournal;
use crate::repo::memory_budget::HeldBytes;
use crate::repo::pack::PackedChunkEntry;
use crate::repo::session_chunks::SessionChunks;
use crate::repo::upload_queue::{ConfirmedPack, PendingUpload, UploadQueue};
use vykar_crypto::CryptoEngine;
use vykar_storage::StorageBackend;
use vykar_types::error::Result;
use vykar_types::pack_id::PackId;

use super::WriteSession;

impl WriteSession {
    /// Queue `upload` for an upload thread; it returns the ID of the pack
    /// it stored, whose `entries` and `trailer_len` are recorded once it is
    /// confirmed. `held` is the pack's charge to `memory`, released when
    /// the upload drops it or returns. Err only when an upload thread cannot
    /// be started.
    pub(crate) fn submit_upload<F>(
        &mut self,
        entries: Vec<PackedChunkEntry>,
        trailer_len: u32,
        held: HeldBytes,
        upload: F,
    ) -> Result<()>
    where
        F: FnOnce(HeldBytes) -> Result<PackId> + Send + 'static,
    {
        // The queue's slot count is the source (tests change it after
        // `new`); lending uses the same one.
        self.memory.set_slots(self.uploads.max_in_flight_uploads);
        self.uploads.submit(entries, trailer_len, held, upload)
    }

    /// Join one upload and record its pack if it succeeded. A failed
    /// upload is never journaled.
    pub(crate) fn finish_upload(&mut self, upload: PendingUpload) -> Result<()> {
        let confirmed = UploadQueue::finish(upload).map_err(|e| self.uploads.record_failure(e))?;
        record_confirmed(
            &mut self.journal.entries,
            &mut self.chunks,
            &mut self.pack_trailers,
            confirmed,
        );
        Ok(())
    }

    /// Join all finished uploads, propagating the first error.
    pub(crate) fn drain_finished_uploads(
        &mut self,
        storage: &Arc<dyn StorageBackend>,
        crypto: &Arc<dyn CryptoEngine>,
    ) -> Result<()> {
        let (journal, chunks, trailers) = (
            &mut self.journal.entries,
            &mut self.chunks,
            &mut self.pack_trailers,
        );
        self.uploads
            .drain_finished(|c| record_confirmed(journal, chunks, trailers, c))?;
        self.maybe_write_pending_index(storage, crypto);
        Ok(())
    }

    /// Wait for all background pack uploads to finish.
    pub(crate) fn wait_pending_uploads(
        &mut self,
        storage: &dyn StorageBackend,
        crypto: &dyn CryptoEngine,
    ) -> Result<()> {
        let result = self.join_all_uploads();
        // Final flush of journal before returning (best-effort). Skipped when
        // unchanged since the last successful write, so a repeated flush
        // (Phase 1 drain, then commit) does not PUT the journal twice.
        if self.journal.needs_write() {
            self.write_pending_index_best_effort(storage, crypto);
        }
        result
    }

    /// [`Self::wait_pending_uploads`], but the final journal write runs in
    /// the background like the debounced ones, so the caller can go on
    /// (backup: protect its commit) during its round trip.
    ///
    /// The next `wait_pending_uploads` (the commit's own flush) joins it and
    /// rewrites the journal synchronously if it failed; dropping the session
    /// joins it too. So it can never land after the journal was deleted.
    pub(crate) fn wait_pending_uploads_journal_in_background(
        &mut self,
        storage: &Arc<dyn StorageBackend>,
        crypto: &Arc<dyn CryptoEngine>,
    ) -> Result<()> {
        let result = self.join_all_uploads();
        if self.journal.needs_write() {
            self.journal.start_write(&self.session_id, storage, crypto);
        }
        result
    }

    /// Join every queued upload (journaling the successful ones) and any
    /// background journal write; the first upload error, if any.
    fn join_all_uploads(&mut self) -> Result<()> {
        let (journal, chunks, trailers) = (
            &mut self.journal.entries,
            &mut self.chunks,
            &mut self.pack_trailers,
        );
        let result = self
            .uploads
            .join_all(|c| record_confirmed(journal, chunks, trailers, c));
        self.join_journal_write();
        result
    }

    /// Before closing a pack of `incoming` heap bytes: join finished uploads
    /// (journaling them), wait for an upload slot, then, as the memory
    /// budget's policy asks (`MemoryBudget::sealed_room`; local
    /// repositories), join uploads until the sealed packs plus `incoming`
    /// fit the data-pack target or none is pending. An empty queue never
    /// blocks, so one upload is always in flight. Never fails because the
    /// pipeline was poisoned: an aborted backup still closes its packs.
    /// Session-marker refreshes run in a dedicated heartbeat thread owned by
    /// `SessionGuard`, so this path does not touch the marker.
    pub(crate) fn wait_for_pack_room(
        &mut self,
        storage: &Arc<dyn StorageBackend>,
        crypto: &Arc<dyn CryptoEngine>,
        incoming: usize,
    ) -> Result<()> {
        self.drain_finished_uploads(storage, crypto)?;
        let (journal, chunks, trailers) = (
            &mut self.journal.entries,
            &mut self.chunks,
            &mut self.pack_trailers,
        );
        if self
            .uploads
            .wait_for_slot(|c| record_confirmed(journal, chunks, trailers, c))?
        {
            self.maybe_write_pending_index(storage, crypto);
        }
        // Without it, the slot bound alone allows W + H sealed packs of up
        // to the 192 MiB target each; when the disk falls behind, they pile
        // up and peak RSS jumps by one pack per straggler.
        let mut joined = false;
        while !self.memory.sealed_room(incoming) {
            let (journal, chunks, trailers) = (
                &mut self.journal.entries,
                &mut self.chunks,
                &mut self.pack_trailers,
            );
            if !self
                .uploads
                .join_one(|c| record_confirmed(journal, chunks, trailers, c))?
            {
                break;
            }
            joined = true;
        }
        if joined {
            self.maybe_write_pending_index(storage, crypto);
        }
        Ok(())
    }

    /// Start a background journal write once enough new packs are
    /// confirmed; see `SessionJournal::maybe_write`.
    pub(crate) fn maybe_write_pending_index(
        &mut self,
        storage: &Arc<dyn StorageBackend>,
        crypto: &Arc<dyn CryptoEngine>,
    ) {
        self.journal.maybe_write(&self.session_id, storage, crypto);
    }

    /// Wait for the background journal write, if any, and record its
    /// outcome. Best-effort like every journal write: failures are logged.
    pub(crate) fn join_journal_write(&mut self) {
        self.journal.join_write();
    }

    /// Serialize and write the pending index journal to storage.
    /// Best-effort: logs a warning on failure, never propagates errors.
    pub(crate) fn write_pending_index_best_effort(
        &mut self,
        storage: &dyn StorageBackend,
        crypto: &dyn CryptoEngine,
    ) {
        self.journal
            .write_best_effort(&self.session_id, storage, crypto);
    }
}

/// A confirmed upload: its pack enters the journal, its chunks the
/// session's new entries and its trailer length `pack_trailers`. A free
/// function over the three fields, so a caller can hold `&mut self.uploads`
/// at the same time.
fn record_confirmed(
    journal: &mut PendingIndexJournal,
    chunks: &mut SessionChunks,
    pack_trailers: &mut StdHashMap<PackId, u32>,
    confirmed: ConfirmedPack,
) {
    let ConfirmedPack {
        pack_id,
        entries,
        trailer_len,
    } = confirmed;
    chunks.record_confirmed(journal, pack_id, &entries);
    pack_trailers.insert(pack_id, trailer_len);
}
