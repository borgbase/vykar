// pre_exec setpgid for the shell child's process group (Unix) and job-object FFI (Windows); SAFETY documented per block.
#![allow(unsafe_code)]

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Output};
use std::time::Duration;

/// Set once by [`disable_thp_for_this_process`]: children built by
/// [`command_for_script`] switch transparent huge pages back on.
#[cfg(target_os = "linux")]
static RESTORE_THP_IN_CHILDREN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Turn transparent huge pages off for this process (`PR_SET_THP_DISABLE`),
/// and back on in every child spawned through [`command_for_script`]
/// (hooks, command dumps, `passcommand`), which would otherwise inherit the
/// flag across fork and exec. A process spawned any other way inherits it, so
/// a new spawn site must go through [`command_for_script`] or restore THP
/// itself.
///
/// On kernels 4.13 and later the opt-out also covers memory mapped before
/// this call.
///
/// Does nothing and returns `false` when THP is already off for this
/// process (inherited from the parent, or set by the allocator from
/// `MIMALLOC_ALLOW_THP=0`) or the kernel refuses; children then keep the
/// state vykar was started with. Call it from `main` before any thread or
/// child exists.
#[cfg(target_os = "linux")]
pub fn disable_thp_for_this_process() -> bool {
    if !matches!(nix::sys::prctl::get_thp_disable(), Ok(false)) {
        return false;
    }
    if nix::sys::prctl::set_thp_disable(true).is_err() {
        return false;
    }
    RESTORE_THP_IN_CHILDREN.store(true, std::sync::atomic::Ordering::Relaxed);
    true
}

/// Directories holding user-installed tools that a desktop-launched process
/// typically cannot see. A GUI started from Finder/launchd (or a `.desktop`
/// entry) inherits a minimal `PATH` — on macOS just `/usr/bin:/bin:/usr/sbin:/sbin`
/// — so an unqualified `passcommand`, hook, or `command_dumps` binary that
/// resolves fine in the user's terminal fails there. See issue #166.
#[cfg(target_os = "macos")]
const EXTRA_PATH_DIRS: &[&str] = &[
    "/opt/homebrew/bin",
    "/opt/homebrew/sbin",
    "/usr/local/bin",
    "/usr/local/sbin",
    "/opt/local/bin",
    "/opt/local/sbin",
];

#[cfg(all(unix, not(target_os = "macos")))]
const EXTRA_PATH_DIRS: &[&str] = &["/usr/local/bin", "/usr/local/sbin"];

/// Windows resolves interpreters and tooling through the registry-backed
/// machine/user `Path`, which a GUI process inherits intact — nothing to add.
#[cfg(windows)]
const EXTRA_PATH_DIRS: &[&str] = &[];

/// Prepend `candidates` to `current`, skipping any that are already present.
///
/// Returns `None` when nothing would change, so the caller can leave `PATH`
/// completely untouched. Entries already in `current` keep their relative
/// order — a terminal-launched process that already exports these directories
/// sees a byte-identical `PATH`.
fn build_augmented_path(current: &OsStr, candidates: &[PathBuf]) -> Option<OsString> {
    // An empty `PATH` splits into a single empty component, which means "the
    // current directory" to the shell — never synthesize one.
    let existing: Vec<PathBuf> = if current.is_empty() {
        Vec::new()
    } else {
        std::env::split_paths(current).collect()
    };
    let seen: HashSet<&PathBuf> = existing.iter().collect();

    let missing: Vec<&PathBuf> = candidates.iter().filter(|c| !seen.contains(c)).collect();
    if missing.is_empty() {
        return None;
    }

    let joined = missing.into_iter().chain(existing.iter());
    std::env::join_paths(joined).ok()
}

/// The [`EXTRA_PATH_DIRS`] that actually exist, plus `$HOME/.local/bin`.
fn extra_path_dirs() -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = EXTRA_PATH_DIRS.iter().map(PathBuf::from).collect();

    #[cfg(unix)]
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        dirs.push(PathBuf::from(home).join(".local").join("bin"));
    }

    dirs.retain(|d| d.is_dir());
    dirs
}

/// `PATH` with the missing user-tool directories prepended, or `None` when the
/// inherited `PATH` already covers them. Computed once — the `is_dir` probes
/// run at most once per process.
fn augmented_path() -> Option<&'static OsStr> {
    static CACHED: std::sync::OnceLock<Option<OsString>> = std::sync::OnceLock::new();
    CACHED
        .get_or_init(|| {
            let current = std::env::var_os("PATH").unwrap_or_default();
            build_augmented_path(&current, &extra_path_dirs())
        })
        .as_deref()
}

/// `CreateProcess` flag: run a console application without giving it a console
/// window of its own.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Whether this process owns a console.
///
/// A console-attached parent lends its console to the child, so no window is
/// created and stdio, Ctrl+C and console APIs all keep working. Without a
/// console — vykar-gui (`windows_subsystem = "windows"`), a scheduled task, a
/// service — Windows allocates a fresh one for the child, which is the window
/// that flashes on every hook or `passcommand`. See issue #149.
#[cfg(windows)]
fn parent_has_console() -> bool {
    // SAFETY: GetConsoleWindow takes no arguments and only reads process state.
    // The returned window handle is borrowed and never dereferenced or freed.
    let console = unsafe { windows_sys::Win32::System::Console::GetConsoleWindow() };
    !console.is_null()
}

/// Build a shell command for the current platform.
/// On Unix, the child is placed in its own process group so that
/// timeout termination can kill the entire tree.
pub fn command_for_script(script: &str) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        let mut cmd = Command::new("powershell");
        cmd.arg("-NoProfile")
            .arg("-NonInteractive")
            .arg("-Command")
            .arg(script);
        // Suppress the console window only where one would actually be created;
        // from a terminal the child inherits ours and behaves as before.
        if !parent_has_console() {
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        cmd
    };

    #[cfg(not(windows))]
    let mut cmd = {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(script);
        #[cfg(target_os = "linux")]
        let restore_thp = RESTORE_THP_IN_CHILDREN.load(std::sync::atomic::Ordering::Relaxed);
        // Place child in its own process group so we can kill the entire tree on timeout.
        // SAFETY: The pre_exec closure calls only setpgid and (Linux) prctl, both
        // async-signal-safe system calls (POSIX.1-2008 for setpgid). No heap
        // allocation, locks, or non-reentrant functions are used; the captured
        // bool is copied in.
        unsafe {
            cmd.pre_exec(move || {
                // setpgid(0, 0) sets the process group ID to the child's own PID.
                nix::unistd::setpgid(nix::unistd::Pid::from_raw(0), nix::unistd::Pid::from_raw(0))
                    .map_err(std::io::Error::other)?;
                // Best effort: a child that keeps THP off still runs correctly.
                #[cfg(target_os = "linux")]
                if restore_thp {
                    let _ = nix::sys::prctl::set_thp_disable(false);
                }
                Ok(())
            });
        }
        cmd
    };

    if let Some(path) = augmented_path() {
        cmd.env("PATH", path);
    }
    cmd
}

#[cfg(test)]
pub fn run_script(script: &str) -> std::io::Result<Output> {
    command_for_script(script).output()
}

/// Run a shell script with a timeout, capturing stdout/stderr.
/// Returns an error if the command does not complete within the given duration.
#[cfg(test)]
pub fn run_script_with_timeout(script: &str, timeout: Duration) -> std::io::Result<Output> {
    let mut cmd = command_for_script(script);
    run_command_with_timeout(&mut cmd, timeout)
}

/// Run an already-configured `Command` with a timeout. The command is spawned
/// with piped stdout/stderr and reader threads to avoid pipe-buffer deadlocks.
/// Returns an error if it does not complete in time.
pub fn run_command_with_timeout(cmd: &mut Command, timeout: Duration) -> std::io::Result<Output> {
    let mut child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;

    // Take stdout/stderr handles immediately and drain them in background threads
    // to prevent deadlock when the child fills the OS pipe buffer.
    let stdout_handle = child.stdout.take();
    let stderr_handle = child.stderr.take();

    let stdout_thread = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        if let Some(mut r) = stdout_handle {
            std::io::Read::read_to_end(&mut r, &mut buf)?;
        }
        Ok(buf)
    });

    let stderr_thread = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        if let Some(mut r) = stderr_handle {
            std::io::Read::read_to_end(&mut r, &mut buf)?;
        }
        Ok(buf)
    });

    let Some(status) = wait_until(&mut child, timeout)? else {
        // Join reader threads (they'll finish once pipes close)
        let _ = stdout_thread.join();
        let _ = stderr_thread.join();
        return Err(timed_out(timeout));
    };
    let stdout = stdout_thread
        .join()
        .map_err(|_| std::io::Error::other("stdout reader panicked"))??;
    let stderr = stderr_thread
        .join()
        .map_err(|_| std::io::Error::other("stderr reader panicked"))??;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

/// Run an already-configured `Command` with a timeout, inheriting stdout/stderr.
/// Unlike `run_command_with_timeout`, this does not capture output — the child
/// writes directly to the parent's terminal. Suitable for hooks.
pub fn run_command_status_with_timeout(
    cmd: &mut Command,
    timeout: Duration,
) -> std::io::Result<ExitStatus> {
    let mut child = cmd.spawn()?;
    wait_until(&mut child, timeout)?.ok_or_else(|| timed_out(timeout))
}

/// Poll `child` every 100 ms until it exits or `timeout` has passed.
///
/// Returns its exit status, or `None` when the timeout passed first: the
/// child and its process group have then been terminated
/// ([`terminate_child`]) and the child reaped. A `try_wait` error is
/// returned at once, leaving the child running.
fn wait_until(
    child: &mut std::process::Child,
    timeout: Duration,
) -> std::io::Result<Option<ExitStatus>> {
    let deadline = std::time::Instant::now() + timeout;
    let poll_interval = Duration::from_millis(100);

    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        if std::time::Instant::now() >= deadline {
            terminate_child(child);
            let _ = child.wait();
            return Ok(None);
        }
        std::thread::sleep(poll_interval);
    }
}

/// The error both timed runners return when the command outlives `timeout`.
fn timed_out(timeout: Duration) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("command timed out after {} seconds", timeout.as_secs()),
    )
}

/// Run a shell script with a timeout, inheriting stdout/stderr (no capture).
#[cfg(test)]
pub fn run_script_status_with_timeout(
    script: &str,
    timeout: Duration,
) -> std::io::Result<ExitStatus> {
    let mut cmd = command_for_script(script);
    run_command_status_with_timeout(&mut cmd, timeout)
}

/// Terminate a process group by PID: SIGTERM to the group, 200 ms, then SIGKILL.
#[cfg(unix)]
fn terminate_process_group(pid: u32) {
    use nix::sys::signal::{Signal, killpg};
    use nix::unistd::Pid;

    let Ok(pid) = i32::try_from(pid) else {
        return;
    };
    let pgid = Pid::from_raw(pid);
    // Try graceful termination of the entire process group first.
    let _ = killpg(pgid, Signal::SIGTERM);
    std::thread::sleep(Duration::from_millis(200));
    // Force kill the process group.
    let _ = killpg(pgid, Signal::SIGKILL);
}

/// Terminate a child process and its process group.
///
/// On Unix: delegates to `terminate_process_group` for SIGTERM→SIGKILL.
/// On Windows: just kills the direct child (grandchild limitation documented).
fn terminate_child(child: &mut std::process::Child) {
    #[cfg(unix)]
    {
        terminate_process_group(child.id());
    }

    #[cfg(windows)]
    {
        // On Windows we can only kill the direct child; grandchildren may survive.
        let _ = child.kill();
    }
}

/// Every process a spawned child starts, so that they can be stopped together.
///
/// On Unix this is the child's process group (`command_for_script` makes the
/// child a group leader), and `terminate` is SIGTERM, 200 ms, SIGKILL to that
/// group. On Windows the child is put in a new job object right after spawn;
/// processes it starts later join the job, and `terminate` kills the whole job
/// at once. If the job cannot be set up, `terminate` kills only the child.
///
/// Create it with [`ProcessTree::track`] straight after `spawn`, before the
/// child is waited on. It is `Send + Sync`, so it can be shared with a watchdog
/// thread through an `Arc`.
pub(crate) struct ProcessTree {
    #[cfg(unix)]
    pid: u32,
    #[cfg(windows)]
    target: WindowsTarget,
}

#[cfg(windows)]
enum WindowsTarget {
    /// A job holding the child and everything it starts.
    Job(std::os::windows::io::OwnedHandle),
    /// The job could not be set up: a duplicate of the child's process handle.
    Process(std::os::windows::io::OwnedHandle),
    /// Neither could be set up; `terminate` does nothing.
    Untracked,
}

impl ProcessTree {
    /// Track `child`, which has just been spawned through `command_for_script`.
    pub(crate) fn track(child: &std::process::Child) -> Self {
        #[cfg(unix)]
        {
            Self { pid: child.id() }
        }
        #[cfg(windows)]
        {
            Self {
                target: windows_target(child),
            }
        }
    }

    /// Stop the child and every process it started. Safe to call after they
    /// have exited, and more than once.
    pub(crate) fn terminate(&self) {
        #[cfg(unix)]
        terminate_process_group(self.pid);

        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            match &self.target {
                WindowsTarget::Job(job) => {
                    // SAFETY: `job` is an open job handle owned by `self` and
                    // created with full access; TerminateJobObject only reads it.
                    let _terminated = unsafe {
                        windows_sys::Win32::System::JobObjects::TerminateJobObject(
                            job.as_raw_handle(),
                            1,
                        )
                    };
                }
                WindowsTarget::Process(process) => {
                    // SAFETY: `process` is an open process handle owned by `self`
                    // (a same-access duplicate of the child's handle).
                    let _terminated = unsafe {
                        windows_sys::Win32::System::Threading::TerminateProcess(
                            process.as_raw_handle(),
                            1,
                        )
                    };
                }
                WindowsTarget::Untracked => {}
            }
        }
    }
}

/// Put `child` in a new job object; fall back to a duplicate of its process handle.
#[cfg(windows)]
fn windows_target(child: &std::process::Child) -> WindowsTarget {
    use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::JobObjects::{AssignProcessToJobObject, CreateJobObjectW};

    // SAFETY: both pointers are null: no security attributes (the handle is
    // not inheritable, so the child does not receive it) and no name (an
    // anonymous job). Returns a new handle or null.
    let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    let error = if raw.is_null() {
        std::io::Error::last_os_error()
    } else {
        // SAFETY: `raw` is a valid handle that nothing else owns; the
        // OwnedHandle closes it exactly once.
        let job = unsafe { OwnedHandle::from_raw_handle(raw) };
        // SAFETY: `job` is open, and `child` keeps its process handle open
        // for the duration of the call.
        let assigned =
            unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) };
        if assigned != 0 {
            return WindowsTarget::Job(job);
        }
        // First call after the failing one: nothing may overwrite the error.
        std::io::Error::last_os_error()
    };
    match child.as_handle().try_clone_to_owned() {
        Ok(process) => {
            tracing::warn!(
                %error,
                "cannot put the command in a job object (it may already have exited); \
                 stopping it will not stop the processes it started"
            );
            WindowsTarget::Process(process)
        }
        Err(dup_error) => {
            tracing::warn!(
                %error,
                %dup_error,
                "cannot track the command's process (it may already have exited); \
                 it cannot be stopped early"
            );
            WindowsTarget::Untracked
        }
    }
}

#[cfg(not(windows))]
use std::os::unix::process::CommandExt;

#[cfg(windows)]
use std::os::windows::process::CommandExt;

#[cfg(test)]
mod tests {
    use super::*;

    /// Split an augmented `PATH` back into components for assertions.
    fn split(path: &OsStr) -> Vec<PathBuf> {
        std::env::split_paths(path).collect()
    }

    fn dirs(paths: &[&str]) -> Vec<PathBuf> {
        paths.iter().map(PathBuf::from).collect()
    }

    #[test]
    fn augmented_path_prepends_missing_dirs_in_order() {
        let current = std::env::join_paths(dirs(&["/usr/bin", "/bin"])).unwrap();
        let candidates = dirs(&["/opt/homebrew/bin", "/usr/local/bin"]);
        let result = build_augmented_path(&current, &candidates).expect("PATH should change");
        assert_eq!(
            split(&result),
            dirs(&["/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"]),
        );
    }

    #[test]
    fn augmented_path_skips_dirs_already_present() {
        // /usr/local/bin is already on PATH: it must not be duplicated, and the
        // existing entries must keep their relative order.
        let current = std::env::join_paths(dirs(&["/usr/bin", "/usr/local/bin", "/bin"])).unwrap();
        let candidates = dirs(&["/opt/homebrew/bin", "/usr/local/bin"]);
        let result = build_augmented_path(&current, &candidates).expect("PATH should change");
        assert_eq!(
            split(&result),
            dirs(&["/opt/homebrew/bin", "/usr/bin", "/usr/local/bin", "/bin"]),
        );
    }

    #[test]
    fn augmented_path_is_none_when_nothing_to_add() {
        let current = std::env::join_paths(dirs(&["/opt/homebrew/bin", "/usr/bin"])).unwrap();
        // Every candidate is already present — a terminal-launched process must
        // see a byte-identical PATH, so the caller is told to leave it alone.
        assert!(build_augmented_path(&current, &dirs(&["/opt/homebrew/bin"])).is_none());
        // Likewise when there are no candidates at all (Windows).
        assert!(build_augmented_path(&current, &[]).is_none());
    }

    #[test]
    fn augmented_path_handles_empty_current_path() {
        let result =
            build_augmented_path(OsStr::new(""), &dirs(&["/opt/homebrew/bin"])).expect("some");
        assert_eq!(
            split(&result).first(),
            Some(&PathBuf::from("/opt/homebrew/bin"))
        );
    }

    #[test]
    fn extra_path_dirs_all_exist() {
        for dir in extra_path_dirs() {
            assert!(
                dir.is_dir(),
                "{} should have been filtered out",
                dir.display()
            );
        }
    }

    #[test]
    fn test_large_stdout_no_deadlock() {
        // Generate output larger than typical pipe buffer (64KB on most systems).
        // Use yes piped to head to produce ~200K of output portably.
        let script = if cfg!(windows) {
            "1..2000 | ForEach-Object { Write-Output ('x' * 100) }"
        } else {
            "yes | head -c 200000"
        };
        let result = run_script_with_timeout(script, Duration::from_secs(10));
        assert!(result.is_ok(), "should not deadlock on large output");
        let output = result.unwrap();
        // On Unix, head may cause SIGPIPE on yes, so just check we got data
        assert!(
            output.stdout.len() > 65536,
            "expected large output, got {} bytes",
            output.stdout.len()
        );
    }

    #[test]
    fn test_timeout_fires() {
        let script = if cfg!(windows) {
            "Start-Sleep -Seconds 60"
        } else {
            "sleep 60"
        };
        let result = run_script_with_timeout(script, Duration::from_millis(500));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn test_status_timeout_fires() {
        let script = if cfg!(windows) {
            "Start-Sleep -Seconds 60"
        } else {
            "sleep 60"
        };
        let result = run_script_status_with_timeout(script, Duration::from_millis(500));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn test_status_success() {
        let script = if cfg!(windows) {
            "$true | Out-Null"
        } else {
            "true"
        };
        let result = run_script_status_with_timeout(script, Duration::from_secs(5));
        assert!(result.is_ok());
        assert!(result.unwrap().success());
    }

    /// A child spawned with `CREATE_NO_WINDOW` has no console of its own, but
    /// still writes to the stdio handles it inherits — the property every hook,
    /// `passcommand` and `command_dumps` call site relies on. CI's own console
    /// state decides whether `command_for_script` sets the flag, so set it here
    /// explicitly to exercise the suppressed path either way.
    #[cfg(windows)]
    #[test]
    fn create_no_window_still_captures_output() {
        let mut cmd = command_for_script("Write-Output 'hello'");
        cmd.creation_flags(CREATE_NO_WINDOW);
        let output = run_command_with_timeout(&mut cmd, Duration::from_secs(10)).unwrap();
        assert!(String::from_utf8_lossy(&output.stdout).contains("hello"));
    }

    #[cfg(unix)]
    #[test]
    fn test_timeout_kills_process_group() {
        use std::path::Path;

        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("grandchild_alive");
        let marker_path = marker.display().to_string();

        // Script spawns a background grandchild that creates a marker file after 2s
        let script = format!("(sleep 2 && touch {marker_path}) & sleep 60");

        let result = run_script_with_timeout(&script, Duration::from_millis(500));
        assert!(result.is_err()); // should time out

        // Wait a bit to see if the grandchild survived
        std::thread::sleep(Duration::from_secs(3));
        assert!(
            !Path::new(&marker_path).exists(),
            "grandchild should have been killed by process group termination"
        );
    }

    /// The `THP_enabled:` value from a `/proc/<pid>/status` dump, if present.
    #[cfg(target_os = "linux")]
    fn thp_enabled(status: &str) -> Option<&str> {
        status
            .lines()
            .find_map(|line| line.strip_prefix("THP_enabled:"))
            .map(str::trim)
    }

    /// `disable_thp_for_this_process` turns THP off for this process only:
    /// a plain child inherits the opt-out, a child from `command_for_script`
    /// gets THP back, and the parent keeps it off. Runs in a child process
    /// because the flag is per process and cannot be undone for the runner.
    #[cfg(target_os = "linux")]
    #[test]
    fn children_get_thp_back() {
        const CHILD_ENV: &str = "VYKAR_TEST_THP_CHILD";
        const NAME: &str = "platform::shell::tests::children_get_thp_back";
        const GREP: &str = "grep '^THP_enabled' /proc/self/status";
        let own_status = || std::fs::read_to_string("/proc/self/status").unwrap();

        if std::env::var_os(CHILD_ENV).is_none() {
            if thp_enabled(&own_status()).is_none()
                || !matches!(nix::sys::prctl::get_thp_disable(), Ok(false))
            {
                // No THP_enabled line (older kernel) or THP already off:
                // nothing to prove.
                return;
            }
            let status = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME, "--nocapture", "--include-ignored"])
                .env(CHILD_ENV, "1")
                .status()
                .unwrap();
            assert!(status.success(), "THP child test failed: {status}");
            return;
        }

        assert!(disable_thp_for_this_process());
        assert_eq!(thp_enabled(&own_status()), Some("0"));

        let inherited = Command::new("sh").args(["-c", GREP]).output().unwrap();
        assert!(inherited.status.success());
        assert_eq!(
            thp_enabled(&String::from_utf8_lossy(&inherited.stdout)),
            Some("0"),
            "a plain child inherits the opt-out"
        );

        let restored = run_script(GREP).unwrap();
        assert!(restored.status.success());
        assert_eq!(
            thp_enabled(&String::from_utf8_lossy(&restored.stdout)),
            Some("1"),
            "a command_for_script child gets THP back"
        );

        assert_eq!(
            thp_enabled(&own_status()),
            Some("0"),
            "the restore must not leak into the parent"
        );
        assert!(!disable_thp_for_this_process(), "already off");
    }
}
