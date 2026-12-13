use std::io;
use std::process::Child;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::Utc;
use tracing::{info, warn};

use crate::chunker;
use crate::compress::Compression;
use crate::config::CommandDump;
use crate::platform::shell;
use crate::repo::control::{CancelToken, EventSink};
use crate::repo::{ChunkInput, Repo, WriteSession};
use crate::snapshot::SnapshotStats;
use crate::snapshot::item::{ChunkRef, Item, ItemType};
use vykar_types::error::{Result, VykarError};

use super::commit::{FileKind, FileOutcome, commit_file_chunk, finish_file, start_file};
use super::{BackupProgressEvent, emit_stats_progress};
use crate::snapshot::listing_writer::ListingWriter;

/// Default timeout for command_dump execution (1 hour).
pub(super) const COMMAND_DUMP_TIMEOUT: Duration = Duration::from_secs(3600);

/// How often the watchdog looks at the backup's cancel token while a dump runs.
const CANCEL_POLL: Duration = Duration::from_millis(100);

/// Why the watchdog stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchdogOutcome {
    /// Woken by the guard: the child exited or the guard is dropping it.
    Released,
    /// The timeout passed; the process tree was terminated.
    TimedOut,
    /// The backup was cancelled; the process tree was terminated.
    Cancelled,
}

/// Maximum stderr we keep in memory (1 MiB).
const MAX_STDERR: usize = 1 << 20;

/// RAII guard for a dump child process, its watchdog thread, and stderr reader.
/// On drop, kills the child's process tree and joins all threads. Never panics.
struct DumpProcessGuard {
    release_tx: Option<mpsc::Sender<()>>,
    watchdog: Option<JoinHandle<WatchdogOutcome>>,
    tree: Arc<shell::ProcessTree>,
    child: Option<Child>,
    stderr_thread: Option<JoinHandle<io::Result<Vec<u8>>>>,
}

impl DumpProcessGuard {
    /// Happy-path completion: wait for child, release watchdog, collect stderr.
    fn finish(&mut self) -> Result<(std::process::ExitStatus, Vec<u8>, WatchdogOutcome)> {
        // Wait for child to exit (if the watchdog fires while we wait, it kills
        // the child, which unblocks wait()).
        let child = self.child.as_mut().ok_or_else(|| {
            VykarError::Other("internal: command_dump child already taken (logic bug)".into())
        })?;
        let status = child
            .wait()
            .map_err(|e| VykarError::Other(format!("failed to wait on child: {e}")))?;

        // Drop release_tx → watchdog wakes via Disconnected and returns Released.
        self.release_tx.take();

        let outcome = self.watchdog.take().map_or(WatchdogOutcome::Released, |h| {
            h.join().unwrap_or(WatchdogOutcome::Released)
        });

        let stderr = self
            .stderr_thread
            .take()
            .map_or(Ok(Vec::new()), |h| h.join().unwrap_or(Ok(Vec::new())))
            .unwrap_or_default();

        self.child.take();

        Ok((status, stderr, outcome))
    }
}

impl Drop for DumpProcessGuard {
    fn drop(&mut self) {
        // Drop release_tx → watchdog wakes via Disconnected and returns Released.
        self.release_tx.take();

        // Kill child if still alive.
        if let Some(ref mut child) = self.child {
            self.tree.terminate();
            let _ = child.wait();
        }
        self.child.take();

        // Join threads.
        if let Some(h) = self.watchdog.take() {
            let _ = h.join();
        }
        if let Some(h) = self.stderr_thread.take() {
            let _ = h.join();
        }
    }
}

/// Stream a single command dump through the chunker. A failed dump fails the
/// backup; its chunks stay in the session's packs and journal, where the next
/// run can recover them or compact reclaims them. A cancel terminates the
/// dump and every process it started (`shell::ProcessTree`) and returns
/// `Interrupted`.
#[allow(clippy::too_many_arguments)]
fn stream_dump_command(
    repo: &Repo,
    ws: &mut WriteSession,
    dump: &CommandDump,
    compression: Compression,
    stats: &mut SnapshotStats,
    timeout: Duration,
    cancel: &CancelToken,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
) -> Result<(Vec<ChunkRef>, u64)> {
    // Spawn child with piped stdout and stderr.
    let mut cmd = shell::command_for_script(&dump.command);
    let mut child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| {
            VykarError::Other(format!(
                "failed to spawn command_dump '{}': {}",
                dump.name, e
            ))
        })?;
    let tree = Arc::new(shell::ProcessTree::track(&child));

    let stdout = child.stdout.take();
    let stderr_handle = child.stderr.take();

    // Watchdog thread: wakes on release, timeout or cancel; the chunk loop
    // does not poll.
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let watchdog_cancel = cancel.clone();
    let watchdog_tree = Arc::clone(&tree);
    let watchdog =
        std::thread::spawn(move || watchdog(&watchdog_tree, timeout, release_rx, watchdog_cancel));

    // Stderr reader with hard cap.
    let stderr_thread = std::thread::spawn(move || -> io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        if let Some(mut r) = stderr_handle {
            io::Read::read_to_end(&mut io::Read::take(&mut r, MAX_STDERR as u64), &mut buf)?;
            io::copy(&mut r, &mut io::sink())?;
        }
        Ok(buf)
    });

    let mut guard = DumpProcessGuard {
        release_tx: Some(release_tx),
        watchdog: Some(watchdog),
        tree,
        child: Some(child),
        stderr_thread: Some(stderr_thread),
    };

    // Stream stdout through chunker.
    let stdout = stdout.ok_or_else(|| {
        VykarError::Other("internal: command_dump stdout not piped (config bug)".into())
    })?;
    // Unbounded: the window is the full `max_size`, so the cut points are
    // the same as for any other reader of this byte stream.
    let mut chunks = chunker::ChunkReader::new(
        io::Read::take(stdout, u64::MAX),
        &repo.config().chunker_params,
    );

    let mut chunk_refs = Vec::new();
    let mut total_size: u64 = 0;
    const PROGRESS_INTERVAL_BYTES: u64 = 4 * 1024 * 1024;
    let mut bytes_since_progress: u64 = 0;

    while let Some(chunk) = chunks.next_chunk().map_err(VykarError::Io)? {
        // The window bounds chunk size at chunker_params.max_size (≤ 16 MiB),
        // well below u32::MAX — the cast cannot overflow.
        debug_assert!(chunk.len() <= u32::MAX as usize);
        let size = chunk.len() as u32;
        total_size += size as u64;
        commit_file_chunk(
            repo,
            ws,
            ChunkInput::Plain {
                data: chunk,
                compression,
            },
            stats,
            &mut chunk_refs,
        )?;

        bytes_since_progress += size as u64;
        if bytes_since_progress >= PROGRESS_INTERVAL_BYTES {
            emit_stats_progress(progress, stats, None);
            bytes_since_progress = 0;
        }
    }

    let (status, stderr, outcome) = guard.finish()?;

    // Before the exit status: a child the watchdog killed exits non-zero.
    match outcome {
        WatchdogOutcome::Cancelled => return Err(VykarError::Interrupted),
        WatchdogOutcome::TimedOut => {
            return Err(VykarError::Other(format!(
                "command_dump '{}' timed out after {} seconds",
                dump.name,
                timeout.as_secs()
            )));
        }
        WatchdogOutcome::Released => {}
    }

    if !status.success() {
        let code = status
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let stderr_str = String::from_utf8_lossy(&stderr);
        return Err(VykarError::Other(format!(
            "command_dump '{}' failed (exit code {code}): {stderr_str}",
            dump.name
        )));
    }

    if chunk_refs.is_empty() {
        warn!(name = %dump.name, "command_dump produced empty output");
    }

    Ok((chunk_refs, total_size))
}

/// Waits until released, the timeout passes or `cancel` is raised; in the
/// last two cases terminates the dump's process tree.
fn watchdog(
    tree: &shell::ProcessTree,
    timeout: Duration,
    release_rx: mpsc::Receiver<()>,
    cancel: CancelToken,
) -> WatchdogOutcome {
    let deadline = Instant::now().checked_add(timeout);
    loop {
        let slice = match deadline {
            Some(deadline) => {
                let now = Instant::now();
                if now >= deadline {
                    tree.terminate();
                    return WatchdogOutcome::TimedOut;
                }
                (deadline - now).min(CANCEL_POLL)
            }
            None => CANCEL_POLL,
        };
        match release_rx.recv_timeout(slice) {
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            // Disconnected (the guard released us) or a spurious send.
            _ => return WatchdogOutcome::Released,
        }
        if cancel.is_cancelled() {
            tree.terminate();
            return WatchdogOutcome::Cancelled;
        }
    }
}

/// Listing segment root of the command dumps: the path of the `vykar-dumps`
/// directory item.
pub(crate) const DUMPS_ROOT: &[u8] = b"vykar-dumps";

#[allow(clippy::too_many_arguments)]
pub(super) fn process_command_dumps(
    repo: &Repo,
    ws: &mut WriteSession,
    command_dumps: &[CommandDump],
    compression: Compression,
    listing: &mut ListingWriter,
    stats: &mut SnapshotStats,
    progress: Option<&dyn EventSink<BackupProgressEvent>>,
    cancel: &CancelToken,
    time_start: chrono::DateTime<Utc>,
) -> Result<()> {
    if command_dumps.is_empty() {
        return Ok(());
    }

    let dumps_dir_item = Item {
        path: "vykar-dumps".to_string(),
        entry_type: ItemType::Directory,
        mode: 0o755,
        uid: 0,
        gid: 0,
        user: None,
        group: None,
        mtime: 0,
        atime: None,
        ctime: None,
        size: 0,
        chunks: Vec::new(),
        link_target: None,
        xattrs: None,
        raw_names: None,
        hardlink: None,
    };
    debug_assert_eq!(dumps_dir_item.path.as_bytes(), DUMPS_ROOT);
    listing.begin_segment(repo, ws, DUMPS_ROOT.to_vec())?;
    listing.push(repo, ws, &dumps_dir_item)?;

    let mut dump_items: Vec<Item> = Vec::with_capacity(command_dumps.len());
    for dump in command_dumps {
        cancel.check()?;
        info!(
            name = %dump.name,
            command = %dump.command,
            "executing command dump (streaming)"
        );

        let path = format!("vykar-dumps/{}", dump.name);
        let dedup_before = start_file(progress, stats, &path, false);

        let (chunk_refs, total_size) = stream_dump_command(
            repo,
            ws,
            dump,
            compression,
            stats,
            COMMAND_DUMP_TIMEOUT,
            cancel,
            progress,
        )?;

        let dump_item = Item {
            path,
            entry_type: ItemType::RegularFile,
            mode: 0o644,
            uid: 0,
            gid: 0,
            user: None,
            group: None,
            mtime: time_start.timestamp_nanos_opt().unwrap_or(0),
            atime: None,
            ctime: None,
            size: total_size,
            chunks: chunk_refs,
            link_target: None,
            xattrs: None,
            raw_names: None,
            hardlink: None,
        };
        // `verbose` is unused for a dump (no FileProcessed event).
        finish_file(
            repo,
            ws,
            stats,
            listing,
            progress,
            false,
            FileOutcome {
                item: dump_item,
                dedup_before,
                kind: FileKind::Dump {
                    items: &mut dump_items,
                },
            },
        )?;
    }

    // Name order within vykar-dumps/ (the listing's name order); dumps
    // still run in config order, since a later dump may depend on an
    // earlier one.
    dump_items.sort_unstable_by(|a, b| a.path_bytes().cmp(b.path_bytes()));
    for item in &dump_items {
        listing.push(repo, ws, item)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CommandDump;

    #[cfg(windows)]
    fn shell_echo_hello() -> &'static str {
        "Write-Output hello"
    }

    #[cfg(not(windows))]
    fn shell_echo_hello() -> &'static str {
        "echo hello"
    }

    #[cfg(windows)]
    fn shell_fail() -> &'static str {
        "exit 1"
    }

    #[cfg(not(windows))]
    fn shell_fail() -> &'static str {
        "false"
    }

    #[cfg(windows)]
    fn shell_success_no_output() -> &'static str {
        "$null = 1"
    }

    #[cfg(not(windows))]
    fn shell_success_no_output() -> &'static str {
        "true"
    }

    #[cfg(windows)]
    fn shell_hang() -> &'static str {
        "Start-Sleep -Seconds 60"
    }

    #[cfg(not(windows))]
    fn shell_hang() -> &'static str {
        "sleep 60"
    }

    /// A dump command that starts a background process appending a byte to `tick`
    /// every 200 ms, then sleeps for 60 s itself.
    #[cfg(not(windows))]
    fn ticking_descendant(tick: &std::path::Path) -> String {
        format!(
            "(while :; do echo x >> '{}'; sleep 0.2; done) & sleep 60",
            tick.display()
        )
    }

    /// Same on Windows: a powershell started through CreateProcess (UseShellExecute
    /// = false), so it is a plain child of the dump's powershell and joins its job.
    /// No double quotes: the grandchild's -Command words are joined back by powershell.
    #[cfg(windows)]
    fn ticking_descendant(tick: &std::path::Path) -> String {
        format!(
            "$a = '-NoProfile -NonInteractive -Command while ($true) {{ Add-Content -LiteralPath ''{}'' -Value x; Start-Sleep -Milliseconds 200 }}'; \
             $si = New-Object System.Diagnostics.ProcessStartInfo 'powershell.exe', $a; \
             $si.UseShellExecute = $false; $si.CreateNoWindow = $true; \
             [void][System.Diagnostics.Process]::Start($si); Start-Sleep -Seconds 60",
            tick.display()
        )
    }

    /// Runs `dump` on its own thread with a fresh repository and fails the test if
    /// it does not return within 60 s: a descendant that survives holds stdout open,
    /// and the read would otherwise block the test run.
    fn run_dump_bounded(
        dump: CommandDump,
        timeout: Duration,
        cancel: CancelToken,
    ) -> Result<(Vec<ChunkRef>, u64)> {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (repo, mut ws) = setup_test_repo();
            let mut stats = SnapshotStats::default();
            let _ = tx.send(stream_dump_command(
                &repo,
                &mut ws,
                &dump,
                Compression::None,
                &mut stats,
                timeout,
                &cancel,
                None,
            ));
        });
        rx.recv_timeout(Duration::from_secs(60))
            .expect("command dump did not return")
    }

    /// Asserts that `tick` exists (the descendant ran) and stops growing.
    fn assert_ticking_stopped(tick: &std::path::Path) {
        assert!(tick.exists(), "the descendant never started");
        // Kills are asynchronous: give the last write time to land.
        std::thread::sleep(Duration::from_millis(500));
        let before = std::fs::metadata(tick).unwrap().len();
        std::thread::sleep(Duration::from_secs(1));
        let after = std::fs::metadata(tick).unwrap().len();
        assert_eq!(before, after, "a process the dump started is still running");
    }

    /// Helper: set up a repo with a write session for streaming dump tests.
    fn setup_test_repo() -> (Repo, WriteSession) {
        crate::testutil::test_repo_with_session()
    }

    #[test]
    fn streaming_dump_captures_stdout() {
        let (repo, mut ws) = setup_test_repo();
        let dump = CommandDump {
            name: "test.txt".to_string(),
            command: shell_echo_hello().to_string(),
        };
        let mut stats = SnapshotStats::default();
        let (refs, total_size) = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_secs(10),
            &CancelToken::new(),
            None,
        )
        .unwrap();
        assert!(!refs.is_empty());
        assert!(total_size > 0);
    }

    #[test]
    fn streaming_dump_fails_on_nonzero_exit() {
        let (repo, mut ws) = setup_test_repo();
        let dump = CommandDump {
            name: "fail.txt".to_string(),
            command: shell_fail().to_string(),
        };
        let mut stats = SnapshotStats::default();
        let result = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_secs(10),
            &CancelToken::new(),
            None,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("command_dump 'fail.txt' failed"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn streaming_dump_empty_stdout_succeeds() {
        let (repo, mut ws) = setup_test_repo();
        let dump = CommandDump {
            name: "empty.txt".to_string(),
            command: shell_success_no_output().to_string(),
        };
        let mut stats = SnapshotStats::default();
        let (refs, total_size) = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_secs(10),
            &CancelToken::new(),
            None,
        )
        .unwrap();
        assert!(refs.is_empty());
        assert_eq!(total_size, 0);
    }

    #[test]
    fn streaming_dump_timeout_kills_child() {
        let (repo, mut ws) = setup_test_repo();
        let dump = CommandDump {
            name: "hang.txt".to_string(),
            command: shell_hang().to_string(),
        };
        let mut stats = SnapshotStats::default();
        let result = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_millis(500),
            &CancelToken::new(),
            None,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("timed out"),
            "expected timeout error, got: {err}"
        );
    }

    // On Windows the timeout covers two PowerShell start-ups on a CI runner.
    #[cfg_attr(windows, ignore = "slow: runs in CI")]
    #[test]
    fn streaming_dump_timeout_kills_descendants() {
        let dir = tempfile::tempdir().unwrap();
        let tick = dir.path().join("tick");
        let dump = CommandDump {
            name: "tree.txt".into(),
            command: ticking_descendant(&tick),
        };
        let timeout = if cfg!(windows) {
            Duration::from_secs(20)
        } else {
            Duration::from_secs(1)
        };
        let err = run_dump_bounded(dump, timeout, CancelToken::new())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("timed out"),
            "expected timeout error, got: {err}"
        );
        assert_ticking_stopped(&tick);
    }

    #[test]
    fn streaming_dump_cancel_kills_descendants() {
        let dir = tempfile::tempdir().unwrap();
        let tick = dir.path().join("tick");
        let dump = CommandDump {
            name: "tree.txt".into(),
            command: ticking_descendant(&tick),
        };
        let cancel = CancelToken::new();
        let canceller = {
            let cancel = cancel.clone();
            let tick = tick.clone();
            std::thread::spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(30);
                while !tick.exists() {
                    assert!(Instant::now() < deadline, "the descendant never started");
                    std::thread::sleep(Duration::from_millis(10));
                }
                cancel.cancel();
            })
        };
        let err = run_dump_bounded(dump, Duration::from_secs(60), cancel).unwrap_err();
        canceller.join().unwrap();
        assert!(matches!(err, VykarError::Interrupted), "{err}");
        assert_ticking_stopped(&tick);
    }

    #[cfg(unix)]
    #[test]
    fn streaming_dump_fail_after_large_output() {
        let (repo, mut ws) = setup_test_repo();
        let dump = CommandDump {
            name: "big_fail.txt".to_string(),
            command: "head -c 1000000 /dev/urandom; exit 1".to_string(),
        };
        let mut stats = SnapshotStats::default();
        let result = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_secs(30),
            &CancelToken::new(),
            None,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("command_dump 'big_fail.txt' failed"),
            "unexpected error: {err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn streaming_dump_stderr_capped() {
        let (repo, mut ws) = setup_test_repo();
        // Write 2 MiB to stderr, nothing to stdout
        let dump = CommandDump {
            name: "stderr_test.txt".to_string(),
            command: "head -c 2097152 /dev/urandom >&2; exit 1".to_string(),
        };
        let mut stats = SnapshotStats::default();
        let result = stream_dump_command(
            &repo,
            &mut ws,
            &dump,
            Compression::None,
            &mut stats,
            Duration::from_secs(30),
            &CancelToken::new(),
            None,
        );
        assert!(result.is_err());
        // The error message will contain stderr, verify we didn't OOM
        let err = result.unwrap_err().to_string();
        assert!(err.contains("command_dump 'stderr_test.txt' failed"));
    }
}
