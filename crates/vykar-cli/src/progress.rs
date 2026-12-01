// libc/Win32 ioctl for terminal width detection; SAFETY documented per block.
#![allow(unsafe_code)]

use std::io::{self, IsTerminal, Stderr, Write};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tracing_subscriber::fmt::MakeWriter;
use vykar_core::commands;

use crate::format::format_bytes;

const PROGRESS_REDRAW_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_PROGRESS_COLUMNS: usize = 120;

// ---------------------------------------------------------------------------
// Shared state between the progress renderer and the tracing writer
// ---------------------------------------------------------------------------

/// True while a progress line is being displayed on stderr.
static PROGRESS_ACTIVE: AtomicBool = AtomicBool::new(false);

/// Serializes all stderr writes between the progress renderer and tracing.
static STDERR_LOCK: Mutex<()> = Mutex::new(());

fn acquire_stderr_lock() -> MutexGuard<'static, ()> {
    STDERR_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

// ---------------------------------------------------------------------------
// Progress-aware tracing writer
// ---------------------------------------------------------------------------

/// A [`MakeWriter`] that clears the progress line before each tracing event,
/// preventing log messages from corrupting the `\r`-based progress display.
pub(crate) struct ProgressAwareStderr;

/// Holds the `STDERR_LOCK` guard for the entire lifetime of a single tracing
/// write, so the lock spans from the line-clear through the full log message.
pub(crate) struct ProgressWriter {
    _guard: MutexGuard<'static, ()>,
    inner: Stderr,
}

impl Write for ProgressWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<'a> MakeWriter<'a> for ProgressAwareStderr {
    type Writer = ProgressWriter;

    fn make_writer(&'a self) -> Self::Writer {
        let guard = acquire_stderr_lock();
        let mut stderr = io::stderr();

        if PROGRESS_ACTIVE.load(Relaxed) && stderr.is_terminal() {
            // Clear the current progress line so the log message starts clean.
            let _ = stderr.write_all(b"\r\x1b[2K");
        }

        ProgressWriter {
            _guard: guard,
            inner: stderr,
        }
    }
}

// ---------------------------------------------------------------------------
// Backup progress renderer
// ---------------------------------------------------------------------------

pub(crate) struct BackupProgressRenderer {
    current_file: Option<String>,
    nfiles: u64,
    original_size: u64,
    compressed_size: u64,
    deduplicated_size: u64,
    errors: u64,
    last_draw: Instant,
    last_line_len: usize,
    rendered_any: bool,
    verbose: u8,
    is_tty: bool,
}

impl BackupProgressRenderer {
    /// Sets `PROGRESS_ACTIVE` on a terminal, so tracing lines clear the
    /// progress line.
    pub(crate) fn new(verbose: u8, is_tty: bool) -> Self {
        if is_tty {
            PROGRESS_ACTIVE.store(true, Relaxed);
        }
        Self::blank(verbose, is_tty)
    }

    fn blank(verbose: u8, is_tty: bool) -> Self {
        Self {
            current_file: None,
            nfiles: 0,
            original_size: 0,
            compressed_size: 0,
            deduplicated_size: 0,
            errors: 0,
            last_draw: Instant::now(),
            last_line_len: 0,
            rendered_any: false,
            verbose,
            is_tty,
        }
    }

    pub(crate) fn on_event(&mut self, event: commands::backup::BackupProgressEvent) {
        match event {
            commands::backup::BackupProgressEvent::FileProcessed {
                path,
                status,
                added_bytes,
            } => {
                if self.verbose >= 1 {
                    if status == commands::backup::FileStatus::Unchanged && self.verbose < 2 {
                        return;
                    }
                    let status_str = match status {
                        commands::backup::FileStatus::New => "new      ",
                        commands::backup::FileStatus::Modified => "modified ",
                        commands::backup::FileStatus::Unchanged => "unchanged",
                    };
                    let size_suffix = if status == commands::backup::FileStatus::Unchanged {
                        String::new()
                    } else {
                        format!(" ({} added)", format_bytes(added_bytes))
                    };
                    let _guard = acquire_stderr_lock();
                    if self.is_tty {
                        eprint!("\r\x1b[2K");
                        self.last_line_len = 0;
                    }
                    eprintln!("{status_str} {path}{size_suffix}");
                }
                return;
            }
            event @ (commands::backup::BackupProgressEvent::FileStarted { .. }
            | commands::backup::BackupProgressEvent::StatsUpdated { .. }) => {
                if self.is_tty {
                    self.track(event);
                }
            }
            commands::backup::BackupProgressEvent::CommitStage { stage } => {
                // No file is read any more: no later redraw may name one.
                self.current_file = None;
                if self.is_tty {
                    let _guard = acquire_stderr_lock();
                    eprint!("\r\x1b[2K");
                    self.last_line_len = 0;
                    eprint!("Committing: {stage}...");
                    let _ = io::stderr().flush();
                    self.rendered_any = true;
                }
                return;
            }
            commands::backup::BackupProgressEvent::Warning { message } => {
                // Defensive duplicate of tracing::warn! — guarantees the
                // warning reaches stderr even without the tracing subscriber.
                self.print_line(&format!("warning: {message}"));
                return;
            }
            commands::backup::BackupProgressEvent::SourceStarted { .. } => return,
            commands::backup::BackupProgressEvent::SourceFinished { .. } => {
                self.current_file = None;
                return;
            }
        }

        if self.is_tty {
            self.render(false);
        }
    }

    /// Take a `FileStarted` or `StatsUpdated` into the line's fields. Only a
    /// file whose content is read is named: a file-cache hit leaves the last
    /// read file on the line.
    fn track(&mut self, event: commands::backup::BackupProgressEvent) {
        match event {
            commands::backup::BackupProgressEvent::FileStarted { path, reused } => {
                if !reused {
                    self.current_file = Some(path);
                }
            }
            commands::backup::BackupProgressEvent::StatsUpdated {
                nfiles,
                original_size,
                compressed_size,
                deduplicated_size,
                errors,
                current_file,
            } => {
                self.nfiles = nfiles;
                self.original_size = original_size;
                self.compressed_size = compressed_size;
                self.deduplicated_size = deduplicated_size;
                self.errors = errors;
                if let Some(path) = current_file {
                    self.current_file = Some(path);
                }
            }
            _ => {}
        }
    }

    /// Print a whole line to stderr, clearing the progress line first.
    pub(crate) fn print_line(&mut self, line: &str) {
        let _guard = acquire_stderr_lock();
        if self.is_tty {
            eprint!("\r\x1b[2K");
            self.last_line_len = 0;
        }
        eprintln!("{line}");
    }

    /// Clears the progress line and resets `PROGRESS_ACTIVE`. No final line:
    /// the summary that follows has the final counts, and a leftover
    /// `Reading: <path>` reads as if that file were the only one changed.
    pub(crate) fn finish(&mut self) {
        if self.is_tty && self.rendered_any {
            let _guard = acquire_stderr_lock();
            eprint!("\r\x1b[2K");
            let _ = io::stderr().flush();
        }
        PROGRESS_ACTIVE.store(false, Relaxed);
        self.current_file = None;
        self.rendered_any = false;
        self.last_line_len = 0;
    }

    fn render(&mut self, force: bool) {
        if !force && self.rendered_any && self.last_draw.elapsed() < PROGRESS_REDRAW_INTERVAL {
            return;
        }
        self.last_draw = Instant::now();

        let columns = terminal_columns().saturating_sub(5);
        let line = backup_progress_line(self, columns);
        let line_len = str_display_width(&line);
        let pad_len = self.last_line_len.saturating_sub(line_len);

        {
            let _guard = acquire_stderr_lock();
            eprint!("\r{line}{}", " ".repeat(pad_len));
            let _ = io::stderr().flush();
        }

        self.last_line_len = line_len;
        self.rendered_any = true;
    }
}

/// The backup progress line, without terminal control codes; the path is
/// middle-truncated to fit `columns`.
fn backup_progress_line(r: &BackupProgressRenderer, columns: usize) -> String {
    let errors_suffix = if r.errors > 0 {
        format!(", Errors: {}", r.errors)
    } else {
        String::new()
    };
    let stats = format!(
        "Files: {}, Original: {}, Compressed: {}, Deduplicated: {}{errors_suffix}",
        r.nfiles,
        format_bytes(r.original_size),
        format_bytes(r.compressed_size),
        format_bytes(r.deduplicated_size),
    );
    match r.current_file.as_deref() {
        Some(file) => {
            let prefix = format!("{stats}, Reading: ");
            let available = columns.saturating_sub(str_display_width(&prefix));
            format!("{prefix}{}", truncate_middle(file, available))
        }
        None => stats,
    }
}

// ---------------------------------------------------------------------------
// Restore progress renderer
// ---------------------------------------------------------------------------

/// The live restore line on a terminal's stderr. Only built when stderr is a
/// terminal; without one restore passes no sink at all.
pub(crate) struct RestoreProgressRenderer {
    planned_files: u64,
    planned_bytes: u64,
    more: bool,
    files: u64,
    bytes: u64,
    finishing: bool,
    last_draw: Instant,
    last_line_len: usize,
    rendered_any: bool,
}

impl RestoreProgressRenderer {
    /// Sets `PROGRESS_ACTIVE`, so tracing lines clear the progress line.
    pub(crate) fn new() -> Self {
        PROGRESS_ACTIVE.store(true, Relaxed);
        Self::blank()
    }

    fn blank() -> Self {
        Self {
            planned_files: 0,
            planned_bytes: 0,
            more: false,
            files: 0,
            bytes: 0,
            finishing: false,
            last_draw: Instant::now(),
            last_line_len: 0,
            rendered_any: false,
        }
    }

    pub(crate) fn on_event(&mut self, event: commands::restore::RestoreEvent) {
        // Fields first, so a `Written` the rate limit drops still shows at
        // the next forced redraw.
        let force = self.apply(event);
        self.render(force);
    }

    /// Take `event` into the counts; true when it forces a redraw.
    fn apply(&mut self, event: commands::restore::RestoreEvent) -> bool {
        use commands::restore::RestoreEvent;
        match event {
            RestoreEvent::Planned { files, bytes, more } => {
                self.planned_files = files;
                self.planned_bytes = bytes;
                self.more = more;
                true
            }
            RestoreEvent::Written { files, bytes } => {
                self.files = files;
                self.bytes = bytes;
                false
            }
            RestoreEvent::Finishing => {
                self.finishing = true;
                true
            }
        }
    }

    /// Clears the progress line (no final line: the summary follows on
    /// stdout) and resets `PROGRESS_ACTIVE`.
    pub(crate) fn finish(&mut self) {
        if self.rendered_any {
            let _guard = acquire_stderr_lock();
            eprint!("\r\x1b[2K");
            let _ = io::stderr().flush();
        }
        PROGRESS_ACTIVE.store(false, Relaxed);
        self.rendered_any = false;
        self.last_line_len = 0;
    }

    fn render(&mut self, force: bool) {
        if !force && self.rendered_any && self.last_draw.elapsed() < PROGRESS_REDRAW_INTERVAL {
            return;
        }
        self.last_draw = Instant::now();

        let columns = terminal_columns().saturating_sub(5);
        let line = truncate_middle(&restore_progress_line(self), columns);
        let line_len = str_display_width(&line);
        let pad_len = self.last_line_len.saturating_sub(line_len);

        {
            let _guard = acquire_stderr_lock();
            eprint!("\r{line}{}", " ".repeat(pad_len));
            let _ = io::stderr().flush();
        }

        self.last_line_len = line_len;
        self.rendered_any = true;
    }
}

/// The restore progress line, without terminal control codes.
fn restore_progress_line(r: &RestoreProgressRenderer) -> String {
    if r.finishing {
        return format!(
            "Restoring: {} files, {} written; finishing (links, metadata)...",
            r.files,
            format_bytes(r.bytes)
        );
    }
    let plus = if r.more { "+" } else { "" };
    format!(
        "Restoring: {} / {}{plus} files, {} / {}{plus}",
        r.files,
        r.planned_files,
        format_bytes(r.bytes),
        format_bytes(r.planned_bytes),
    )
}

fn terminal_columns() -> usize {
    terminal_columns_os()
        .or_else(|| {
            std::env::var("COLUMNS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&v| v > 0)
        })
        .unwrap_or(DEFAULT_PROGRESS_COLUMNS)
}

/// Query the OS for the terminal width of stderr.
#[cfg(unix)]
fn terminal_columns_os() -> Option<usize> {
    use libc::{STDERR_FILENO, TIOCGWINSZ, ioctl, winsize};
    // SAFETY: `winsize` is a C POD; ioctl with TIOCGWINSZ writes the struct
    // through the `&mut ws` pointer, which is exclusive and properly aligned.
    unsafe {
        let mut ws: winsize = std::mem::zeroed();
        if ioctl(STDERR_FILENO, TIOCGWINSZ, &mut ws) == 0 && ws.ws_col > 0 {
            Some(ws.ws_col as usize)
        } else {
            None
        }
    }
}

#[cfg(windows)]
fn terminal_columns_os() -> Option<usize> {
    use windows_sys::Win32::System::Console::{
        CONSOLE_SCREEN_BUFFER_INFO, GetConsoleScreenBufferInfo, GetStdHandle, STD_ERROR_HANDLE,
    };
    // SAFETY: GetStdHandle is always sound; CONSOLE_SCREEN_BUFFER_INFO is a
    // C POD that the kernel populates through the exclusive `&mut info`
    // pointer.
    unsafe {
        let handle = GetStdHandle(STD_ERROR_HANDLE);
        let mut info: CONSOLE_SCREEN_BUFFER_INFO = std::mem::zeroed();
        if GetConsoleScreenBufferInfo(handle, &mut info) != 0 {
            let width = (info.srWindow.Right - info.srWindow.Left + 1) as usize;
            if width > 0 { Some(width) } else { None }
        } else {
            None
        }
    }
}

#[cfg(not(any(unix, windows)))]
fn terminal_columns_os() -> Option<usize> {
    None
}

use vykar_common::display::{str_display_width, truncate_middle};

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_core::commands::backup::BackupProgressEvent;
    use vykar_core::commands::restore::RestoreEvent;

    fn stats(nfiles: u64, current_file: Option<&str>) -> BackupProgressEvent {
        BackupProgressEvent::StatsUpdated {
            nfiles,
            original_size: 0,
            compressed_size: 0,
            deduplicated_size: 0,
            errors: 0,
            current_file: current_file.map(str::to_owned),
        }
    }

    fn started(path: &str, reused: bool) -> BackupProgressEvent {
        BackupProgressEvent::FileStarted {
            path: path.to_owned(),
            reused,
        }
    }

    #[test]
    fn backup_progress_line_names_only_read_files() {
        let mut r = BackupProgressRenderer::blank(0, false);
        let zero = format_bytes(0);
        let bare = format!("Files: 0, Original: {zero}, Compressed: {zero}, Deduplicated: {zero}");
        assert_eq!(backup_progress_line(&r, 200), bare);

        // A cache hit names nothing.
        r.track(started("same.txt", true));
        r.track(stats(1, None));
        assert!(!backup_progress_line(&r, 200).contains("Reading:"));

        r.track(started("big.iso", false));
        assert!(backup_progress_line(&r, 200).ends_with(", Reading: big.iso"));
        r.track(stats(2, Some("big.iso")));
        // A later cache hit leaves the last read file.
        r.track(started("other.txt", true));
        r.track(stats(3, None));
        let line = backup_progress_line(&r, 200);
        assert!(line.starts_with("Files: 3, "), "{line}");
        assert!(line.ends_with(", Reading: big.iso"), "{line}");
    }

    #[test]
    fn backup_commit_stage_and_finish_drop_the_file() {
        let mut r = BackupProgressRenderer::blank(0, false);
        r.track(started("big.iso", false));
        r.on_event(BackupProgressEvent::CommitStage {
            stage: "upload packs",
        });
        assert!(!backup_progress_line(&r, 200).contains("Reading:"));

        r.track(started("next-source.bin", false));
        r.on_event(BackupProgressEvent::SourceFinished {
            source_path: "/src".into(),
        });
        assert!(!backup_progress_line(&r, 200).contains("Reading:"));

        r.track(started("big.iso", false));
        r.finish();
        assert!(r.current_file.is_none());
        assert!(!r.rendered_any);
    }

    #[test]
    fn restore_progress_line_shows_planned_totals_and_finishing() {
        let mut r = RestoreProgressRenderer::blank();
        assert!(r.apply(RestoreEvent::Planned {
            files: 10,
            bytes: 2048,
            more: false,
        }));
        assert!(!r.apply(RestoreEvent::Written {
            files: 3,
            bytes: 1024,
        }));
        assert_eq!(
            restore_progress_line(&r),
            format!(
                "Restoring: 3 / 10 files, {} / {}",
                format_bytes(1024),
                format_bytes(2048)
            )
        );

        r.apply(RestoreEvent::Planned {
            files: 20,
            bytes: 4096,
            more: true,
        });
        assert_eq!(
            restore_progress_line(&r),
            format!(
                "Restoring: 3 / 20+ files, {} / {}+",
                format_bytes(1024),
                format_bytes(4096)
            )
        );

        assert!(r.apply(RestoreEvent::Finishing));
        assert_eq!(
            restore_progress_line(&r),
            format!(
                "Restoring: 3 files, {} written; finishing (links, metadata)...",
                format_bytes(1024)
            )
        );
    }
}
