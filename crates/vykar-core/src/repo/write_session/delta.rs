//! Taking a write session's index delta and view out for a commit or a save.

use super::{SessionView, WriteSession};
use crate::index::IndexDelta;
use crate::repo::Repo;
use crate::repo::commit::check_saved_chunks;
use vykar_types::error::{Result, VykarError};

impl WriteSession {
    /// Flush pending packs and wait for uploads, then take the session's
    /// `IndexDelta` (with the trailer lengths of the session's packs) and
    /// its view out for processing, and drop its lookup state. The delta's
    /// positional reuse record keeps the session's table mapped until it is
    /// checked.
    ///
    /// On the concurrent backup path Phase 1 has normally drained uploads
    /// already, so the flush here is a no-op safety net; for
    /// `RepoWriter::save_session` it is the real flush. On failure the
    /// caller can still run [`Self::flush_on_abort`], which does not need
    /// the structures taken here.
    pub(in crate::repo) fn flush_and_take_delta(
        &mut self,
        repo: &Repo,
    ) -> Result<(Option<IndexDelta>, Option<SessionView>)> {
        self.flush_packs(repo)?;
        Ok(self.take_delta())
    }

    /// `RepoWriter::save_session`'s flush: [`Self::flush_and_take_delta`],
    /// refusing first when a chunk the session stored or reused has no
    /// index entry ([`check_saved_chunks`]). Not on the backup commit's path.
    pub(in crate::repo) fn flush_and_take_saved_delta(
        &mut self,
        repo: &Repo,
    ) -> Result<Option<IndexDelta>> {
        self.flush_packs(repo)?;
        // Reuse of segment additions is bits over the view's state: keys
        // now, while the view still exists.
        if let Some(delta) = self.index_delta.as_mut()
            && delta.reused.has_unresolved_added()
            && !self
                .view
                .as_ref()
                .is_some_and(|v| delta.reused.resolve_added(v.view.added()))
        {
            return Err(VykarError::Other(
                "BUG: a session's reuse record does not match its view".into(),
            ));
        }
        if let Some(delta) = self.index_delta.as_ref() {
            let journal = &self.journal.entries;
            check_saved_chunks(
                self.chunks.stored_ids(journal),
                self.chunks.new_entry_ids(journal),
                &delta.reused,
                &repo.chunk_index,
            )?;
        }
        Ok(self.take_delta().0)
    }

    /// Take the delta (with the session's new entries, built from its
    /// journal, and the trailer lengths of its packs) and the view, and drop
    /// the lookup state.
    fn take_delta(&mut self) -> (Option<IndexDelta>, Option<SessionView>) {
        let mut delta = self.index_delta.take();
        self.chunks
            .take_new_entries(&self.journal.entries, delta.as_mut());
        if let Some(delta) = delta.as_mut() {
            delta.pack_trailers = std::mem::take(&mut self.pack_trailers);
        }
        let view = self.view.take();
        (delta, view)
    }
}
