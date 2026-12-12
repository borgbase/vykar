//! Test support for vykar-core's unit tests and crates/vykar-core/tests/, and
//! for vykar-cli and vykar-gui tests. Not API; never enable the testing feature
//! in a product build.

use std::path::Path;
use std::time::Duration;

use crate::commands::backup::BackupRequest;
pub use crate::commands::init::with_quick_cipher_selection;
use crate::compress::Compression;
use crate::config::{
    EncryptionConfig, EncryptionModeConfig, RepositoryConfig, SourceEntry, SourceHooksConfig,
    VykarConfig,
};
pub use crate::repo::{count_repo_opens, with_cheap_kdf};

/// The passphrase of every repository the test helpers create.
pub const TEST_PASSPHRASE: &str = "vykar-test-passphrase";

/// The standard test backup request: `TEST_PASSPHRASE`, no excludes,
/// one file system, no git-ignore, no xattrs, no compression, no command
/// dumps, not verbose. Override fields with
/// `BackupRequest { verbose: true, ..backup_request(name, paths, label) }`.
pub fn backup_request<'a>(
    snapshot_name: &'a str,
    source_paths: &'a [String],
    source_label: &'a str,
) -> BackupRequest<'a> {
    BackupRequest {
        snapshot_name,
        passphrase: TEST_PASSPHRASE,
        source_paths,
        source_label,
        exclude_patterns: &[],
        exclude_if_present: &[],
        one_file_system: true,
        git_ignore: false,
        xattrs_enabled: false,
        compression: Compression::None,
        command_dumps: &[],
        verbose: false,
    }
}

/// Point the per-user home, config and cache directories (`HOME`,
/// `XDG_CONFIG_HOME`, `XDG_CACHE_HOME` and the Windows `USERPROFILE`,
/// `APPDATA`, `LOCALAPPDATA`) at a per-process temp directory, so tests never
/// touch the developer's real profile (installation ID, identity pins,
/// caches). Idempotent; call before the test's first repository open. Child
/// processes a test spawns inherit these values unless it sets its own.
#[allow(unsafe_code)]
pub fn isolate_process_env() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let base = std::env::temp_dir().join(format!("vykar-tests-{}", std::process::id()));
        let (home, config, cache) = (base.join("home"), base.join("config"), base.join("cache"));
        for dir in [&home, &config, &cache] {
            std::fs::create_dir_all(dir).expect("create the per-process test profile");
        }
        // SAFETY: Rust 2024 marks env mutation as unsafe due to
        // process-global races. This runs once behind Once, before the
        // first repository open of whichever test calls it first. Other
        // tests may run concurrently and read the environment, but only
        // through std::env and crates built on it, which take the same
        // lock as set_var: they see the old value or the new one.
        unsafe {
            std::env::set_var("HOME", &home);
            std::env::set_var("USERPROFILE", &home);
            std::env::set_var("XDG_CONFIG_HOME", &config);
            std::env::set_var("APPDATA", &config);
            std::env::set_var("XDG_CACHE_HOME", &cache);
            std::env::set_var("LOCALAPPDATA", &cache);
        }
    });
}

/// Hook command that creates (or touches) `path`.
pub fn cmd_touch(path: &Path) -> String {
    #[cfg(windows)]
    {
        let escaped = path.display().to_string().replace('\'', "''");
        format!("New-Item -Path '{escaped}' -ItemType File -Force | Out-Null")
    }

    #[cfg(not(windows))]
    {
        format!("touch '{}'", path.display())
    }
}

/// A shell word that expands to `prefix`, the value of environment variable
/// `var`, then `suffix`.
pub fn env_word(prefix: &str, var: &str, suffix: &str) -> String {
    #[cfg(windows)]
    {
        format!("\"{prefix}$($env:{var}){suffix}\"")
    }

    #[cfg(not(windows))]
    {
        format!("{prefix}\"${var}\"{suffix}")
    }
}

/// Hook command that appends `value` (a raw shell word, see `env_word`) as a
/// line to `path`.
pub fn cmd_append(path: &Path, value: &str) -> String {
    #[cfg(windows)]
    {
        let escaped = path.display().to_string().replace('\'', "''");
        format!("Add-Content -Path '{escaped}' -Value {value}")
    }

    #[cfg(not(windows))]
    {
        format!("echo {value} >> '{}'", path.display())
    }
}

/// Hook command that renames `from` to `to`, as a mount would make a
/// repository appear.
pub fn cmd_rename(from: &Path, to: &Path) -> String {
    #[cfg(windows)]
    {
        let q = |p: &Path| p.display().to_string().replace('\'', "''");
        format!(
            "Move-Item -LiteralPath '{}' -Destination '{}'",
            q(from),
            q(to)
        )
    }

    #[cfg(not(windows))]
    {
        format!("mv '{}' '{}'", from.display(), to.display())
    }
}

/// AES-256-GCM, local-backend config rooted at `repo_dir`, with the
/// passphrase `TEST_PASSPHRASE`. Calls `isolate_process_env`.
pub fn make_test_config(repo_dir: &Path) -> VykarConfig {
    isolate_process_env();

    VykarConfig {
        repository: RepositoryConfig {
            url: repo_dir.to_string_lossy().to_string(),
            min_pack_size: 32 * 1024 * 1024,
            max_pack_size: 512 * 1024 * 1024,
            ..Default::default()
        },
        encryption: EncryptionConfig {
            mode: EncryptionModeConfig::Aes256Gcm,
            passphrase: Some(TEST_PASSPHRASE.into()),
            passcommand: None,
        },
        one_file_system: true,
        ..Default::default()
    }
}

/// The passphrase the config's repository opens with: its inline
/// `encryption.passphrase`, which every test config built here carries.
///
/// # Panics
///
/// When the config has no inline passphrase (a test that cleared it to
/// exercise prompting or a passcommand must not call this).
pub fn pass(config: &VykarConfig) -> &str {
    config
        .encryption
        .passphrase
        .as_deref()
        .expect("test config carries an inline encryption.passphrase")
}

/// Single-path source entry with default hooks and no excludes.
pub fn source_entry(path: &Path, label: &str) -> SourceEntry {
    SourceEntry {
        paths: vec![path.to_string_lossy().to_string()],
        label: label.to_string(),
        exclude: Vec::new(),
        exclude_if_present: Vec::new(),
        one_file_system: true,
        git_ignore: false,
        xattrs_enabled: false,
        hooks: SourceHooksConfig::default(),
        retention: None,
        repos: Vec::new(),
        command_dumps: Vec::new(),
    }
}

/// 13 h: past T_pack (12 h), the age below which compact keeps a backup
/// segment's entries and orphan packs.
pub const PAST_T_PACK: Duration = Duration::from_secs(13 * 3600);

/// Move the mtime of every file under `<repo_dir>/<prefix>` back by `by`, so
/// ages on the store's clock see those objects as that much older: a backup
/// segment T_pack old is foldable and its additions sweepable, a pack T_pack
/// old a deletable orphan. For a LocalBackend repository or a vykar-server's
/// data dir. A missing prefix directory is skipped.
pub fn age_repo_objects(repo_dir: &Path, prefixes: &[&str], by: Duration) {
    fn walk(dir: &Path, by: Duration) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.expect("read a repository directory entry").path();
            if path.is_dir() {
                walk(&path, by);
            } else {
                let mtime = std::fs::metadata(&path)
                    .and_then(|m| m.modified())
                    .expect("read a repository object's mtime");
                std::fs::File::options()
                    .write(true)
                    .open(&path)
                    .and_then(|f| f.set_modified(mtime - by))
                    .expect("move a repository object's mtime back");
            }
        }
    }
    for prefix in prefixes {
        walk(&repo_dir.join(prefix), by);
    }
}

/// One configuration that every frontend's backup cycle runs, with the
/// outcome they must all report (the storage conformance suite's check):
/// `present`, an initialized local repository, and `missing`, a local
/// repository on a volume that is not there.
pub mod conformance {
    #![allow(clippy::expect_used)]

    use std::path::Path;

    use crate::app::operations::{CycleStep, StepOutcome};
    use crate::app::service::CycleReport;
    use crate::config::ResolvedRepo;

    use super::{TEST_PASSPHRASE, cmd_append, with_cheap_kdf};

    const HOOKS: [&str; 4] = [
        "before_backup",
        "after_backup",
        "failed_backup",
        "finally_backup",
    ];

    /// What every frontend's cycle over the fixture reports, per step.
    pub const EXPECTED_SUMMARY: &[&str] = &[
        "present backup ok",
        "present prune ok",
        "present compact ok",
        "present check skipped",
        "missing backup skipped",
        "missing prune skipped",
        "missing compact skipped",
        "missing check skipped",
        "missing unavailable",
    ];

    /// The hooks the fixture's cycle runs, per repository in order.
    pub const EXPECTED_HOOKS: &[&str] = &[
        "present:before_backup",
        "present:after_backup",
        "present:finally_backup",
        "missing:before_backup",
        "missing:finally_backup",
    ];

    /// YAML single-quoted scalar.
    fn quoted(value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    /// The fixture's configuration, its files under `tmp` (the source with
    /// one file is created here; the repositories are not).
    pub fn config_yaml(tmp: &Path) -> String {
        let source = tmp.join("source");
        std::fs::create_dir_all(&source).expect("create source");
        std::fs::write(source.join("a.txt"), b"conformance").expect("write source file");
        let repo = |label: &str, url: &Path, extra: &str| {
            let log = tmp.join(format!("{label}.log"));
            let hooks = HOOKS
                .iter()
                .map(|name| format!("      {name}: {}\n", quoted(&cmd_append(&log, name))))
                .collect::<Vec<_>>()
                .concat();
            format!(
                "  - label: {label}\n    url: {}\n{extra}    hooks:\n{hooks}",
                quoted(&url.display().to_string()),
            )
        };
        format!(
            "repositories:\n{}{}\
             encryption:\n  mode: aes256gcm\n  passphrase: {}\n\
             cache_dir: {}\n\
             sources:\n  - path: {}\n    label: src\n",
            repo(
                "present",
                &tmp.join("present"),
                "    retention:\n      keep_last: 1\n"
            ),
            repo("missing", &tmp.join("volume").join("repo"), ""),
            quoted(TEST_PASSPHRASE),
            quoted(&tmp.join("cache").display().to_string()),
            quoted(&source.display().to_string()),
        )
    }

    /// Initialize the fixture's `present` repository.
    pub fn init_present(repos: &[ResolvedRepo]) {
        let repo = repos
            .iter()
            .find(|r| r.label.as_deref() == Some("present"))
            .expect("the fixture has a 'present' repository");
        std::fs::create_dir_all(&repo.config.repository.url).expect("create repository dir");
        with_cheap_kdf(|| crate::commands::init::run(&repo.config, TEST_PASSPHRASE))
            .expect("init the present repository");
    }

    /// Write `<tmp>/config.yaml`, initialize `present` and return the
    /// resolved repositories.
    pub fn fixture(tmp: &Path) -> Vec<ResolvedRepo> {
        let path = tmp.join("config.yaml");
        std::fs::write(&path, config_yaml(tmp)).expect("write config");
        let repos = crate::config::load_and_resolve(&path).expect("load the fixture config");
        init_present(&repos);
        repos
    }

    /// One line per step, `"{label} {step} {ok|partial|skipped|failed:{kind:?}}"`,
    /// plus `"{label} unavailable"` for a repository skipped as unavailable.
    pub fn summary(report: &CycleReport, repos: &[ResolvedRepo]) -> Vec<String> {
        let mut lines = Vec::new();
        for r in &report.repos {
            let label = repos
                .get(r.index)
                .map_or("?", |repo| repo.label_or_url())
                .to_string();
            for (step, outcome) in &r.result.steps {
                let word = match outcome {
                    StepOutcome::Ok => "ok".to_string(),
                    StepOutcome::Partial => "partial".to_string(),
                    StepOutcome::Skipped(_) => "skipped".to_string(),
                    StepOutcome::Failed(e) => format!("failed:{:?}", e.kind),
                };
                lines.push(format!("{label} {} {word}", step_name(*step)));
            }
            if r.result.repo_unavailable() {
                lines.push(format!("{label} unavailable"));
            }
        }
        lines
    }

    fn step_name(step: CycleStep) -> &'static str {
        step.command_name()
    }

    /// The hooks that ran, as `"<label>:<hook>"`, `present` first.
    pub fn hook_logs(tmp: &Path) -> Vec<String> {
        ["present", "missing"]
            .iter()
            .flat_map(|label| {
                std::fs::read_to_string(tmp.join(format!("{label}.log")))
                    .unwrap_or_default()
                    .lines()
                    .map(|l| format!("{label}:{}", l.trim()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    /// The shared guard points all six profile variables into one
    /// per-process directory, and the directories exist.
    #[test]
    fn isolate_process_env_covers_every_profile_variable() {
        // config/resolve/discovery.rs tests set XDG_CONFIG_HOME for a while
        // through tests::helpers::EnvGuard while holding CWD_LOCK.
        let _cwd = crate::testutil::CWD_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        super::isolate_process_env();
        let base = std::env::temp_dir().join(format!("vykar-tests-{}", std::process::id()));
        for (var, dir) in [
            ("HOME", "home"),
            ("USERPROFILE", "home"),
            ("XDG_CONFIG_HOME", "config"),
            ("APPDATA", "config"),
            ("XDG_CACHE_HOME", "cache"),
            ("LOCALAPPDATA", "cache"),
        ] {
            assert_eq!(
                std::env::var_os(var),
                Some(base.join(dir).into_os_string()),
                "{var}"
            );
            assert!(base.join(dir).is_dir(), "{dir}");
        }
    }

    /// The shared request is the one the replaced test literals spelled out.
    #[test]
    fn backup_request_is_the_standard_test_request() {
        let paths = vec!["/src".to_string()];
        let req = super::backup_request("snap", &paths, "label");
        assert_eq!(req.snapshot_name, "snap");
        assert_eq!(req.passphrase, super::TEST_PASSPHRASE);
        assert_eq!(req.source_paths, paths.as_slice());
        assert_eq!(req.source_label, "label");
        assert!(req.exclude_patterns.is_empty());
        assert!(req.exclude_if_present.is_empty());
        assert!(req.one_file_system);
        assert!(!req.git_ignore);
        assert!(!req.xattrs_enabled);
        assert_eq!(req.compression, crate::compress::Compression::None);
        assert!(req.command_dumps.is_empty());
        assert!(!req.verbose);
    }
}
