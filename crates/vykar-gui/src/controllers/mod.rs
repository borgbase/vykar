use std::cell::RefCell;

use slint::ComponentHandle;

pub(crate) mod diff;
pub(crate) mod main_window;
pub(crate) mod navigation;
pub(crate) mod password_dialog;
pub(crate) mod restore;

/// A secondary window created on first use. The strong reference keeps it
/// alive while hidden, so results that arrive then still reach it.
pub(crate) struct LazyWindow<W>(RefCell<Option<W>>);

impl<W: ComponentHandle> LazyWindow<W> {
    pub(crate) const fn new() -> Self {
        Self(RefCell::new(None))
    }

    /// The window, created by `create` on first use.
    pub(crate) fn ensure(&self, create: impl FnOnce() -> Option<W>) -> Option<W> {
        let mut slot = self.0.borrow_mut();
        if slot.is_none() {
            *slot = Some(create()?);
        }
        slot.as_ref().map(ComponentHandle::clone_strong)
    }

    /// Run `f` on the window if it was created.
    pub(crate) fn with(&self, f: impl FnOnce(&W)) {
        if let Some(window) = &*self.0.borrow() {
            f(window);
        }
    }
}

/// Open the blocking folder dialog at the home folder and run `done` on the
/// event loop with the pick. The dialog runs off the UI thread: on Windows it
/// pumps its own message loop, which deadlocks with Slint's (borgbase/vykar#98).
pub(crate) fn pick_folder<W: ComponentHandle + 'static>(
    window: &W,
    title: &'static str,
    done: impl FnOnce(&W, Option<String>) + Send + 'static,
) {
    let weak = window.as_weak();
    std::thread::spawn(move || {
        let start = vykar_common::paths::home_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        let picked = tinyfiledialogs::select_folder_dialog(title, &start);
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(window) = weak.upgrade() {
                done(&window, picked);
            }
        });
    });
}
