use crossbeam_channel::Sender;
use vykar_core::app::passphrase::{
    INCORRECT_PASSPHRASE, PassphrasePrompt, PromptContext, PromptReply,
};
use vykar_core::app::{AppService, OpsError, SkipKind, operations};
use vykar_core::config::{self, ResolvedRepo};
use vykar_core::repo::control::CancelToken;
use vykar_core::repo::{OpenOptions, Repo};
use vykar_types::error::VykarError;

use crate::APP_TITLE;
use crate::messages::{UiEvent, log_entry_now};
use vykar_common::display::format_bytes;

/// The passphrase dialog: the title names the repository, a retry shows the
/// reason in red above the field.
pub(crate) struct DialogPrompt;

impl PassphrasePrompt for DialogPrompt {
    fn ask(
        &mut self,
        ctx: &PromptContext,
        retry_reason: Option<&str>,
    ) -> vykar_types::error::Result<PromptReply> {
        let repo_name = ctx
            .repository_label
            .as_deref()
            .unwrap_or(&ctx.repository_url);
        let title = format!("{APP_TITLE} - Passphrase ({repo_name})");
        let message = match ctx.repository_label.as_deref() {
            Some(label) if label != ctx.repository_url.as_str() => format!(
                "Enter passphrase for {label}\nRepository: {}",
                ctx.repository_url,
            ),
            _ => format!("Enter passphrase for {}", ctx.repository_url),
        };
        let value = crate::controllers::password_dialog::show_password_dialog_with_error(
            &title,
            &message,
            retry_reason.unwrap_or(""),
        );
        // The dialog returns `Some(_)` on submit (including an empty field) and
        // `None` on cancel/close. An empty string is a valid passphrase — a repo
        // can be created with one via the CLI — so it must pass through as
        // `Some("")`; only `None` (dismissed) signals "no passphrase entered".
        Ok(match value {
            Some(v) => PromptReply::Value(zeroize::Zeroizing::new(v)),
            None => PromptReply::Cancel,
        })
    }
}

/// Outcome of running an operation under [`run_with_passphrase`].
pub(crate) enum PassphraseRun<T> {
    /// The operation ran and returned a value.
    Ran(T),
    /// The user dismissed the passphrase prompt.
    Canceled,
}

/// `f` under the service's passphrase policy with the dialog: a cached value
/// is used directly, a wrong dialog entry re-prompts, a value is cached only
/// once `f` succeeded with it.
pub(crate) fn run_with_passphrase<T>(
    service: &mut AppService,
    repo: &ResolvedRepo,
    f: impl FnMut(Option<&str>) -> Result<T, VykarError>,
) -> Result<PassphraseRun<T>, VykarError> {
    run_with_prompt(service, repo, &mut DialogPrompt, f)
}

/// [`run_with_passphrase`] for a repository that just refused a value typed
/// at an earlier dialog: the first dialog here shows the incorrect-passphrase
/// reason, as a retry inside one run does.
pub(crate) fn run_with_passphrase_after_refusal<T>(
    service: &mut AppService,
    repo: &ResolvedRepo,
    f: impl FnMut(Option<&str>) -> Result<T, VykarError>,
) -> Result<PassphraseRun<T>, VykarError> {
    struct AfterRefusal {
        first: bool,
    }
    impl PassphrasePrompt for AfterRefusal {
        fn ask(
            &mut self,
            ctx: &PromptContext,
            retry_reason: Option<&str>,
        ) -> vykar_types::error::Result<PromptReply> {
            let first = std::mem::take(&mut self.first);
            DialogPrompt.ask(ctx, retry_reason.or(first.then_some(INCORRECT_PASSPHRASE)))
        }
    }
    run_with_prompt(service, repo, &mut AfterRefusal { first: true }, f)
}

/// Testable core of these: any prompt.
fn run_with_prompt<T>(
    service: &mut AppService,
    repo: &ResolvedRepo,
    prompt: &mut dyn PassphrasePrompt,
    mut f: impl FnMut(Option<&str>) -> Result<T, VykarError>,
) -> Result<PassphraseRun<T>, VykarError> {
    let mut pass = service.passphrase(&repo.config, repo.label.as_deref(), prompt);
    match pass.with(|p| f(p).map_err(OpsError::from)) {
        Ok(v) => Ok(PassphraseRun::Ran(v)),
        Err(OpsError::Skipped(r)) if r.kind == SkipKind::PassphrasePromptCanceled => {
            Ok(PassphraseRun::Canceled)
        }
        Err(OpsError::Engine(e)) => Err(e),
        // Unreachable without hooks; kept as an error rather than a panic.
        Err(e) => Err(VykarError::Other(e.to_string())),
    }
}

pub(crate) fn select_repos<'a>(
    repos: &'a [ResolvedRepo],
    selector: &str,
) -> Result<Vec<&'a ResolvedRepo>, VykarError> {
    let selector = selector.trim();
    if selector.is_empty() {
        return Ok(repos.iter().collect());
    }

    let repo = config::select_repo(repos, selector)
        .ok_or_else(|| VykarError::Config(format!("no repository matching '{selector}'")))?;
    Ok(vec![repo])
}

/// Open the repo holding `snapshot` (`latest` or an exact name) with
/// `opts`, observing `cancel`. The open runs under the service's passphrase
/// policy with the dialog ([`RepoPassphrase::open`]): a wrong dialog entry
/// re-prompts and only the open runs again, a refused cached value is evicted
/// and resolved again, and the value is cached once the repository accepted
/// it. The snapshot is checked on the open handle's manifest.
///
/// Returns [`PassphraseRun::Canceled`] if the user dismisses the prompt for a
/// candidate repo. A candidate whose manifest does not hold the snapshot is
/// skipped; other errors propagate.
///
/// [`RepoPassphrase::open`]: vykar_core::app::passphrase::RepoPassphrase::open
pub(crate) fn find_repo_for_snapshot<'a>(
    repos: &'a [ResolvedRepo],
    selector: &str,
    snapshot: &str,
    service: &mut AppService,
    opts: OpenOptions,
    cancel: &CancelToken,
) -> Result<PassphraseRun<(&'a ResolvedRepo, Repo)>, VykarError> {
    for repo in select_repos(repos, selector)? {
        let opened = service
            .passphrase(&repo.config, repo.label.as_deref(), &mut DialogPrompt)
            .open::<OpsError>(opts.clone(), cancel);
        let handle = match opened {
            Ok(handle) => handle,
            // Callers pass a concrete repo name, so multiple candidates are
            // rare; a canceled prompt aborts the lookup rather than falling
            // through to the next candidate.
            Err(OpsError::Skipped(r)) if r.kind == SkipKind::PassphrasePromptCanceled => {
                return Ok(PassphraseRun::Canceled);
            }
            Err(OpsError::Engine(e)) => return Err(e),
            // Unreachable without hooks; kept as an error rather than a panic.
            Err(e) => return Err(VykarError::Other(e.to_string())),
        };
        match handle.manifest().resolve_snapshot(snapshot) {
            Ok(_) => return Ok(PassphraseRun::Ran((repo, handle))),
            Err(VykarError::SnapshotNotFound(_)) => continue,
            Err(e) => return Err(e),
        }
    }

    Err(VykarError::SnapshotNotFound(snapshot.to_string()))
}

pub(crate) fn send_log(ui_tx: &Sender<UiEvent>, message: impl Into<String>) {
    let _ = ui_tx.send(log_entry_now(message));
}

/// Log a backup run's per-source results. Failed sources are not logged here:
/// the callers log each one live (`run_selection_with_progress` and the
/// cycle's `StepWarning` handler).
pub(crate) fn log_backup_report(
    ui_tx: &Sender<UiEvent>,
    repo_name: &str,
    report: &operations::BackupRunReport,
) {
    if report.created.is_empty()
        && report.skipped.is_empty()
        && report.failed.is_empty()
        && report.aborted.is_none()
    {
        send_log(ui_tx, format!("[{repo_name}] no snapshots created"));
        return;
    }
    for skipped in &report.skipped {
        send_log(
            ui_tx,
            format!(
                "[{repo_name}] source {} skipped: {}",
                skipped.label, skipped.reason
            ),
        );
    }
    if let Some(aborted) = &report.aborted {
        let what = if aborted.interrupted {
            "interrupted"
        } else {
            "stopped"
        };
        let mut line = format!(
            "[{repo_name}] backup {what} at source {}: {}",
            aborted.label, aborted.error
        );
        if !aborted.not_attempted.is_empty() {
            line.push_str(&format!(
                " (not attempted: {})",
                aborted.not_attempted.join(", ")
            ));
        }
        send_log(ui_tx, line);
    }
    for created in &report.created {
        let stats = &created.stats;
        let mut line = format!(
            "[{repo_name}] snapshot {} source={} files={}",
            created.snapshot_name, created.source_label, stats.nfiles
        );
        if stats.errors > 0 {
            line.push_str(&format!(" errors={}", stats.errors));
        }
        line.push_str(&format!(
            " original={} compressed={} deduplicated={}",
            format_bytes(stats.original_size),
            format_bytes(stats.compressed_size),
            format_bytes(stats.deduplicated_size),
        ));
        if created.dataless_files_skipped > 0 {
            line.push_str(&format!(
                " cloud_only_files_skipped={}",
                created.dataless_files_skipped
            ));
        }
        if created.dataless_dirs_skipped > 0 {
            line.push_str(&format!(
                " cloud_only_dirs_skipped={}",
                created.dataless_dirs_skipped
            ));
        }
        send_log(ui_tx, line);
    }
}

/// Whether a repo that reported `RepoNotFound` is a sensible target for an
/// init offer. Only local paths are inspected; remote backends report an
/// unreachable host as a connection error, never as `RepoNotFound`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InitTarget {
    Remote,
    Offerable,
    /// Root and its parent are missing — most likely an unplugged drive or an
    /// unmounted share.
    Unavailable,
    /// Root exists and holds files, but no vykar `config`.
    NotEmpty,
    Invalid(String),
}

/// OS-generated files that don't make a directory "non-empty" for init.
const IGNORED_DIR_ENTRIES: &[&str] = &[".DS_Store", "Thumbs.db", "desktop.ini"];

/// What an init that failed before writing `config` leaves behind: the
/// probe directory, empty or holding only put-if-absent probe or temp-file
/// debris. `Repo::init` refuses only an existing `config`, so it reuses it.
fn is_failed_init_debris(entry: &std::fs::DirEntry) -> bool {
    use vykar_core::storage::{PROBE_DIR, PUT_IF_ABSENT_PROBE_KEY_PREFIX, is_temp_file};

    if entry.file_name() != PROBE_DIR.trim_end_matches('/')
        || !entry.file_type().is_ok_and(|t| t.is_dir())
    {
        return false;
    }
    let Ok(children) = std::fs::read_dir(entry.path()) else {
        return false;
    };
    children.into_iter().all(|child| {
        let Ok(child) = child else { return false };
        let name = child.file_name();
        let Some(name) = name.to_str() else {
            return false;
        };
        child.file_type().is_ok_and(|t| t.is_file())
            && (format!("{PROBE_DIR}{name}").starts_with(PUT_IF_ABSENT_PROBE_KEY_PREFIX)
                || is_temp_file(name))
    })
}

pub(crate) fn classify_init_target(url: &str) -> InitTarget {
    let path = match vykar_core::storage::parse_repo_url(url) {
        Ok(vykar_core::storage::ParsedUrl::Local { path }) => path,
        _ => return InitTarget::Remote,
    };
    let root = std::path::Path::new(&path);

    match std::fs::metadata(root) {
        Ok(meta) if meta.is_dir() => match std::fs::read_dir(root) {
            Ok(entries) => {
                let has_content = entries.filter_map(Result::ok).any(|e| {
                    !IGNORED_DIR_ENTRIES
                        .iter()
                        .any(|ignored| e.file_name() == *ignored)
                        && !is_failed_init_debris(&e)
                });
                if has_content {
                    InitTarget::NotEmpty
                } else {
                    InitTarget::Offerable
                }
            }
            Err(e) => InitTarget::Invalid(format!("cannot read {path}: {e}")),
        },
        Ok(_) => InitTarget::Invalid(format!("{path} is not a directory")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // A bare relative name ("repo") has an empty parent — the cwd.
            let parent_exists = match root.parent() {
                Some(p) if p.as_os_str().is_empty() => true,
                Some(p) => p.is_dir(),
                None => true,
            };
            if parent_exists {
                InitTarget::Offerable
            } else {
                InitTarget::Unavailable
            }
        }
        Err(e) => InitTarget::Invalid(format!("cannot access {path}: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod init_target {
        use super::*;

        fn classify(path: &std::path::Path) -> InitTarget {
            classify_init_target(path.to_str().unwrap())
        }

        #[test]
        fn missing_root_and_parent_is_unavailable() {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("volume").join("repo");
            assert_eq!(classify(&root), InitTarget::Unavailable);
        }

        #[test]
        fn missing_root_with_existing_parent_is_offerable() {
            let tmp = tempfile::tempdir().unwrap();
            assert_eq!(classify(&tmp.path().join("repo")), InitTarget::Offerable);
        }

        #[test]
        fn empty_dir_is_offerable() {
            let tmp = tempfile::tempdir().unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::Offerable);
        }

        #[test]
        fn dir_with_only_os_metadata_is_offerable() {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::write(tmp.path().join(".DS_Store"), b"x").unwrap();
            std::fs::write(tmp.path().join("Thumbs.db"), b"x").unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::Offerable);
        }

        #[test]
        fn dir_with_unrelated_file_is_not_empty() {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::write(tmp.path().join("notes.txt"), b"x").unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::NotEmpty);
        }

        #[test]
        fn dir_with_only_failed_init_debris_is_offerable() {
            let tmp = tempfile::tempdir().unwrap();
            let sessions = tmp.path().join("sessions");
            std::fs::create_dir(&sessions).unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::Offerable);

            std::fs::write(sessions.join("vykar-probe-1-00ff"), b"x").unwrap();
            std::fs::write(sessions.join(".tmp.abc123"), b"x").unwrap();
            std::fs::write(tmp.path().join(".DS_Store"), b"x").unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::Offerable);
        }

        #[test]
        fn sessions_dir_with_other_content_is_not_empty() {
            let tmp = tempfile::tempdir().unwrap();
            let sessions = tmp.path().join("sessions");
            std::fs::create_dir(&sessions).unwrap();
            std::fs::write(sessions.join("abc.json"), b"x").unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::NotEmpty);
        }

        #[test]
        fn sessions_dir_with_probe_named_subdir_is_not_empty() {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(tmp.path().join("sessions").join("vykar-probe-x")).unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::NotEmpty);
        }

        #[test]
        fn sessions_file_or_extra_dir_is_not_empty() {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::write(tmp.path().join("sessions"), b"x").unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::NotEmpty);

            let tmp = tempfile::tempdir().unwrap();
            std::fs::create_dir(tmp.path().join("sessions")).unwrap();
            std::fs::create_dir(tmp.path().join("keys")).unwrap();
            assert_eq!(classify(tmp.path()), InitTarget::NotEmpty);
        }

        #[test]
        fn regular_file_root_is_invalid() {
            let tmp = tempfile::tempdir().unwrap();
            let file = tmp.path().join("repo");
            std::fs::write(&file, b"x").unwrap();
            assert!(matches!(classify(&file), InitTarget::Invalid(_)));
        }

        #[test]
        fn remote_urls_are_remote() {
            assert_eq!(
                classify_init_target("s3://s3.example.com/bucket/repo"),
                InitTarget::Remote
            );
            assert_eq!(
                classify_init_target("sftp://user@host/backups/repo"),
                InitTarget::Remote
            );
        }
    }
}
