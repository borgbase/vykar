use std::cell::RefCell;

use slint::{ComponentHandle, ModelRc, StandardListViewItem, VecModel};
use vykar_common::display::{format_optional_size, format_size_delta};
use vykar_core::commands::diff::DiffChangeKind;

use super::LazyWindow;
use crate::DiffWindow;
use crate::messages::{DiffResultRow, DiffResults};
use crate::view_models::{cmp_column, to_table_model};

thread_local! {
    static DIFF_HANDLE: LazyWindow<DiffWindow> = const { LazyWindow::new() };
    static DIFF_ROWS: RefCell<Vec<DiffResultRow>> = const { RefCell::new(Vec::new()) };
    /// The snapshot pair the window is waiting for, as requested.
    static DIFF_REQUEST: RefCell<(String, String)> = const { RefCell::new((String::new(), String::new())) };
}

pub(crate) fn ensure_window() -> Option<DiffWindow> {
    DIFF_HANDLE.with(|handle| {
        handle.ensure(|| {
            let dw = DiffWindow::new().ok()?;
            wire_callbacks(&dw);
            Some(dw)
        })
    })
}

pub(crate) fn with_window(f: impl FnOnce(&DiffWindow)) {
    DIFF_HANDLE.with(|handle| handle.with(f));
}

fn clear_rows(dw: &DiffWindow) {
    dw.set_diff_rows(ModelRc::new(
        VecModel::<ModelRc<StandardListViewItem>>::default(),
    ));
    DIFF_ROWS.with(|cell| cell.borrow_mut().clear());
}

pub(crate) fn prepare_loading(
    dw: &DiffWindow,
    repo_name: &str,
    snapshot_a: &str,
    snapshot_b: &str,
) {
    dw.set_repo_name(repo_name.into());
    dw.set_base_snapshot(snapshot_a.into());
    dw.set_target_snapshot(snapshot_b.into());
    DIFF_REQUEST.with(|cell| *cell.borrow_mut() = (snapshot_a.to_string(), snapshot_b.to_string()));
    dw.set_status_text("Comparing snapshots…".into());
    clear_rows(dw);
}

pub(crate) fn handle_diff_results(dw: &DiffWindow, result: DiffResults) {
    let requested = DIFF_REQUEST.with(|cell| {
        let (a, b) = &*cell.borrow();
        *a == result.snapshot_a && *b == result.snapshot_b
    });
    if dw.get_repo_name() != result.repo_name || !requested {
        return;
    }

    // Empty when the comparison failed before resolving them.
    if !result.base_snapshot.is_empty() && !result.target_snapshot.is_empty() {
        dw.set_base_snapshot(result.base_snapshot.into());
        dw.set_target_snapshot(result.target_snapshot.into());
    }

    if let Some(error) = result.error {
        clear_rows(dw);
        dw.set_status_text(format!("Comparison failed: {error}").into());
        return;
    }

    let count = result.rows.len();
    set_rows(dw, result.rows);
    if count == 0 {
        dw.set_status_text("No file changes found.".into());
    } else {
        dw.set_status_text(format!("{count} file changes.").into());
    }
}

fn change_label(change: DiffChangeKind) -> &'static str {
    match change {
        DiffChangeKind::Added => "Added",
        DiffChangeKind::Removed => "Removed",
        DiffChangeKind::Modified => "Modified",
    }
}

fn row_cells(row: &DiffResultRow) -> Vec<String> {
    vec![
        change_label(row.change).to_string(),
        row.path.clone(),
        format_optional_size(row.old_size_bytes),
        format_optional_size(row.new_size_bytes),
        format_size_delta(row.delta_bytes),
    ]
}

fn publish_rows(dw: &DiffWindow, rows: &[DiffResultRow]) {
    let table_rows = rows.iter().map(row_cells).collect();
    dw.set_diff_rows(to_table_model(table_rows));
}

fn set_rows(dw: &DiffWindow, rows: Vec<DiffResultRow>) {
    publish_rows(dw, &rows);
    DIFF_ROWS.with(|cell| {
        *cell.borrow_mut() = rows;
    });
}

fn sort_rows(dw: &DiffWindow, col_idx: i32, ascending: bool) {
    DIFF_ROWS.with(|cell| {
        let mut rows = cell.borrow_mut();
        let asc = ascending;
        match col_idx {
            0 => rows.sort_by(|a, b| cmp_column(Some(a.change as u8), Some(b.change as u8), asc)),
            1 => rows.sort_by(|a, b| cmp_column(Some(&a.path), Some(&b.path), asc)),
            2 => rows.sort_by(|a, b| cmp_column(a.old_size_bytes, b.old_size_bytes, asc)),
            3 => rows.sort_by(|a, b| cmp_column(a.new_size_bytes, b.new_size_bytes, asc)),
            4 => rows.sort_by(|a, b| cmp_column(Some(a.delta_bytes), Some(b.delta_bytes), asc)),
            _ => return,
        }
        publish_rows(dw, &rows);
    });
}

fn wire_callbacks(diff_win: &DiffWindow) {
    {
        let dw_weak = diff_win.as_weak();
        diff_win.on_close_clicked(move || {
            if let Some(dw) = dw_weak.upgrade() {
                clear_rows(&dw);
                let _ = dw.hide();
            }
        });
    }

    {
        let dw_weak = diff_win.as_weak();
        diff_win.on_sort_ascending(move |col_idx| {
            if let Some(dw) = dw_weak.upgrade() {
                sort_rows(&dw, col_idx, true);
            }
        });
    }

    {
        let dw_weak = diff_win.as_weak();
        diff_win.on_sort_descending(move |col_idx| {
            if let Some(dw) = dw_weak.upgrade() {
                sort_rows(&dw, col_idx, false);
            }
        });
    }

    let dw_weak = diff_win.as_weak();
    diff_win.window().on_close_requested(move || {
        if let Some(dw) = dw_weak.upgrade() {
            clear_rows(&dw);
        }
        slint::CloseRequestResponse::HideWindow
    });
}
