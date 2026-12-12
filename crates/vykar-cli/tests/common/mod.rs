//! Harness shared by the vykar CLI integration test binaries.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Output;

/// The passphrase of every repository these tests create through the library.
pub const TEST_PASS: &str = vykar_core::testing::TEST_PASSPHRASE;

/// Environment that keeps a vykar child inside a fixture's temp dirs. `HOME`
/// and the XDG vars cover Linux and macOS; Windows resolves the same
/// lookups through `USERPROFILE`/`LOCALAPPDATA`/`APPDATA` (see
/// `vykar_common::paths`), so both sets are always set — without them a
/// Windows run reads and writes the developer's real profile. The
/// installation ID lives in the config directory.
pub fn test_env<'a>(
    home_dir: &'a Path,
    cache_dir: &'a Path,
    config_home: &'a Path,
) -> [(&'static str, &'a OsStr); 7] {
    [
        ("HOME", home_dir.as_os_str()),
        ("USERPROFILE", home_dir.as_os_str()),
        ("XDG_CACHE_HOME", cache_dir.as_os_str()),
        ("LOCALAPPDATA", cache_dir.as_os_str()),
        ("XDG_CONFIG_HOME", config_home.as_os_str()),
        ("APPDATA", config_home.as_os_str()),
        ("NO_COLOR", OsStr::new("1")),
    ]
}

/// The vykar cache root of a child run with [`test_env`]:
/// `paths::cache_dir()` (`XDG_CACHE_HOME` and `LOCALAPPDATA` are
/// `cache_dir`; macOS uses `$HOME/Library/Caches`) joined with `vykar`.
pub fn child_cache_root(home_dir: &Path, cache_dir: &Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        home_dir.join("Library").join("Caches").join("vykar")
    } else {
        cache_dir.join("vykar")
    }
}

pub fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

pub fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

pub fn vykar_binary_path() -> PathBuf {
    if let Some(path) = std::env::var_os("CARGO_BIN_EXE_vykar") {
        return PathBuf::from(path);
    }

    let current_exe = std::env::current_exe().expect("failed to resolve current test binary path");
    let debug_dir = current_exe
        .parent()
        .and_then(|p| p.parent())
        .expect("unexpected test binary path layout");

    #[cfg(windows)]
    let candidate = debug_dir.join("vykar.exe");
    #[cfg(not(windows))]
    let candidate = debug_dir.join("vykar");

    assert!(
        candidate.exists(),
        "unable to locate vykar binary at {:?}",
        candidate
    );
    candidate
}

pub fn yaml_quote_path(path: &Path) -> String {
    let raw = path.to_string_lossy();
    format!("\"{}\"", raw.replace('\\', "\\\\").replace('"', "\\\""))
}

pub fn parse_snapshot_name(output: &str) -> String {
    output
        .lines()
        .find_map(|line| line.strip_prefix("Snapshot created: "))
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| panic!("missing snapshot name in output:\n{output}"))
}
