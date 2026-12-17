use std::sync::{Arc, Mutex, PoisonError};

use crossbeam_channel::Sender;
use vykar_core::repo::control::CancelToken;

use crate::messages::UiEvent;
use crate::repo_helpers::send_log;

/// The cancel token of the worker's current operation. The UI cancels the
/// current token; each operation starts on a fresh one (`renew`).
#[derive(Clone, Default)]
pub(crate) struct CancelSlot(Arc<Mutex<CancelToken>>);

impl CancelSlot {
    /// Install a fresh token. Called once at operation start.
    pub(crate) fn renew(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = CancelToken::new();
    }

    /// The current operation's token.
    pub(crate) fn current(&self) -> CancelToken {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Cancel the current operation.
    pub(crate) fn cancel(&self) {
        self.current().cancel();
    }

    /// The user's Cancel (window button or tray item): cancel and log it.
    pub(crate) fn request(&self, ui_tx: &Sender<UiEvent>) {
        self.cancel();
        send_log(
            ui_tx,
            "Cancel requested; Vykar will stop when the current file, upload, or storage operation returns.",
        );
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.current().is_cancelled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renew_installs_an_uncancelled_token() {
        let slot = CancelSlot::default();
        slot.cancel();
        assert!(slot.is_cancelled());
        slot.renew();
        assert!(!slot.is_cancelled());
    }

    #[test]
    fn cancel_reaches_the_current_token_only() {
        let slot = CancelSlot::default();
        slot.renew();
        let first = slot.current();
        slot.cancel();
        assert!(first.is_cancelled());
        slot.renew();
        let second = slot.current();
        assert!(!second.is_cancelled());
        assert!(first.is_cancelled());
        assert!(!slot.is_cancelled());
    }
}
