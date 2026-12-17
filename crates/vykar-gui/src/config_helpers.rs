use std::io::{self, Write};
use std::path::{Path, PathBuf};

use vykar_core::app;
use vykar_core::config;

fn finish_secure_write(mut file: std::fs::File, contents: &[u8]) -> io::Result<()> {
    // fchmod before writing so contents never exist at a wider mode.
    // apply_mode_fd is a no-op on non-Unix.
    vykar_core::platform::fs::apply_mode_fd(&file, 0o600)?;
    file.write_all(contents)?;
    vykar_common::fs::fsync_file(&file)
}

/// Create a new config file with owner-only permissions (0o600 on Unix).
/// Fails with AlreadyExists if `path` already exists.
fn create_new_config_secure(path: &Path, contents: &[u8]) -> io::Result<()> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    finish_secure_write(file, contents)
}

/// Overwrite `path` with `contents`, applying owner-only permissions (0o600)
/// via fchmod on the open fd before writing. Tolerates a stale file already
/// present at `path` — intended for tmp files in an atomic-rename flow.
pub(crate) fn write_tmp_secure(path: &Path, contents: &[u8]) -> io::Result<()> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    finish_secure_write(file, contents)
}

/// `path` canonicalized, or as given when that fails.
pub(crate) fn canonical_path(path: &Path) -> PathBuf {
    dunce::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Load and fully validate a config file: parse YAML and validate the schedule.
/// An empty (repo-less) config is valid: the UI shows the Overview page, and
/// the setup wizard when it has no sources either.
/// Returns the parsed repos or a human-readable error string.
pub(crate) fn validate_config(
    config_path: &std::path::Path,
) -> Result<Vec<config::ResolvedRepo>, String> {
    let repos = config::load_and_resolve(config_path).map_err(|e| format!("{e}"))?;
    // Loading already refuses an `every` or `cron` that does not parse; this
    // catches a schedule whose next run still cannot be computed (a cron
    // expression with no upcoming match, such as `0 0 30 2 *`). Every repo can
    // carry its own schedule, so check them all (a repo-less config has no
    // schedule to check).
    for repo in &repos {
        vykar_core::app::scheduler::next_run_delay(&repo.config.schedule)
            .map_err(|e| format!("Invalid schedule for '{}': {e}", repo.label_or_url()))?;
    }
    Ok(repos)
}

/// Explain why Vykar is exiting when the user declines to pick/create a config,
/// then terminate. A silent exit here reads as a crash.
fn exit_no_config() -> ! {
    tinyfiledialogs::message_box_ok(
        crate::APP_TITLE,
        "No configuration file was selected.\n\nVykar needs a configuration file to run and will now exit.",
        tinyfiledialogs::MessageBoxIcon::Info,
    );
    std::process::exit(0)
}

/// The saved config path from the GUI state, checked.
#[derive(Debug)]
enum SavedConfig {
    /// No path saved: a first run.
    None,
    Loaded(PathBuf, Vec<config::ResolvedRepo>),
    /// A path was saved but is not a file or does not load (an unmounted
    /// volume, a hand-edit error, a missing variable).
    Unusable {
        path: PathBuf,
        error: Option<String>,
    },
}

fn check_saved_config(saved_config_path: Option<&str>) -> SavedConfig {
    let Some(saved) = saved_config_path else {
        return SavedConfig::None;
    };
    let path = PathBuf::from(saved);
    if !path.is_file() {
        return SavedConfig::Unusable { path, error: None };
    }
    match config::load_and_resolve(&path) {
        Ok(repos) => SavedConfig::Loaded(path, repos),
        Err(e) => SavedConfig::Unusable {
            path,
            error: Some(e.to_string()),
        },
    }
}

/// What startup does when the search paths found no config either.
#[derive(Debug, PartialEq, Eq)]
enum NoConfigAction {
    /// True first run: create the starter template here without asking.
    CreateStarter(PathBuf),
    /// The saved config cannot be used: ask before replacing it.
    Ask,
    /// No user-level path: pick an existing file.
    Pick,
}

fn no_config_action(saved: &SavedConfig, user_path: Option<PathBuf>) -> NoConfigAction {
    match (saved, user_path) {
        (SavedConfig::None, Some(path)) => NoConfigAction::CreateStarter(path),
        (SavedConfig::None, None) => NoConfigAction::Pick,
        (SavedConfig::Loaded(..) | SavedConfig::Unusable { .. }, _) => NoConfigAction::Ask,
    }
}

/// Create the starter template at `user_path` (parent directories too, file
/// 0600). Ok(None): no user-level path; the caller shows the picker.
fn create_starter_config(user_path: Option<PathBuf>) -> io::Result<Option<PathBuf>> {
    let Some(path) = user_path else {
        return Ok(None);
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    create_new_config_secure(&path, config::minimal_config_template().as_bytes())?;
    Ok(Some(path))
}

fn pick_config_or_exit() -> PathBuf {
    match tinyfiledialogs::open_file_dialog(
        "Open vykar config",
        "",
        Some((&["*.yaml", "*.yml"], "YAML files")),
    ) {
        Some(p) => PathBuf::from(p),
        None => exit_no_config(),
    }
}

/// The saved config could not be used and no other was found: ask whether to
/// create a starter config (when there is a user-level path) or pick a file.
fn ask_about_unusable_config(
    saved: &SavedConfig,
    user_path: Option<PathBuf>,
) -> io::Result<PathBuf> {
    let mut message = String::from("No usable vykar configuration file was found.");
    if let SavedConfig::Unusable { path, error } = saved {
        message = format!(
            "The configuration file Vykar used last could not be loaded:\n{}",
            path.display()
        );
        if let Some(error) = error {
            message.push_str(&format!("\n\n{error}"));
        }
    }
    match &user_path {
        Some(p) => message.push_str(&format!(
            "\n\nCreate a starter config at\n{}?\n\n\
             Select No to open an existing file instead.",
            p.display()
        )),
        None => message.push_str("\n\nSelect Yes to pick an existing config file."),
    }
    let choice = tinyfiledialogs::message_box_yes_no(
        "No configuration found",
        &crate::dialog::dialog_text(&message),
        tinyfiledialogs::MessageBoxIcon::Question,
        tinyfiledialogs::YesNo::Yes,
    );
    if choice == tinyfiledialogs::YesNo::Yes
        && let Some(path) = create_starter_config(user_path)?
    {
        return Ok(path);
    }
    Ok(pick_config_or_exit())
}

pub(crate) fn resolve_or_create_config(
    saved_config_path: Option<&str>,
) -> Result<app::RuntimeConfig, Box<dyn std::error::Error>> {
    use vykar_core::config::ConfigSource;

    // 0. The saved config path from GUI state, if it still loads.
    let saved = match check_saved_config(saved_config_path) {
        SavedConfig::Loaded(path, repos) => {
            let source = ConfigSource::SearchOrder {
                path,
                level: "user",
            };
            return Ok(app::RuntimeConfig { source, repos });
        }
        other => other,
    };

    // 1. Check standard search paths (env var, project, user, system)
    if let Some(source) = config::resolve_config_path(None) {
        let repos = config::load_and_resolve(source.path())?;
        return Ok(app::RuntimeConfig { source, repos });
    }

    // 2. No config found: a first run creates the starter template without
    // asking (the setup wizard opens on it); a saved config that no longer
    // loads is never replaced silently.
    let user_config_path = config::default_config_search_paths()
        .into_iter()
        .find(|(_, level)| *level == "user")
        .map(|(p, _)| p);
    let config_path = match no_config_action(&saved, user_config_path.clone()) {
        NoConfigAction::CreateStarter(path) => match create_starter_config(Some(path))? {
            Some(path) => path,
            None => pick_config_or_exit(),
        },
        NoConfigAction::Ask => ask_about_unusable_config(&saved, user_config_path)?,
        NoConfigAction::Pick => pick_config_or_exit(),
    };

    let repos = config::load_and_resolve(&config_path)?;
    let source = ConfigSource::SearchOrder {
        path: config_path,
        level: "user",
    };
    Ok(app::RuntimeConfig { source, repos })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode()
    }

    #[test]
    fn write_tmp_secure_overrides_stale_wide_mode() {
        let dir = tempfile::tempdir().unwrap();
        let tmp_path = dir.path().join("config.yaml.tmp");

        std::fs::write(&tmp_path, b"leaked-old").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }

        write_tmp_secure(&tmp_path, b"fresh").unwrap();

        #[cfg(unix)]
        assert_eq!(mode_of(&tmp_path) & 0o077, 0);
        assert_eq!(std::fs::read(&tmp_path).unwrap(), b"fresh");
    }

    #[test]
    fn create_new_config_secure_fresh_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");

        create_new_config_secure(&path, b"template").unwrap();

        #[cfg(unix)]
        assert_eq!(mode_of(&path) & 0o077, 0);
        assert_eq!(std::fs::read(&path).unwrap(), b"template");
    }

    #[test]
    fn validate_config_accepts_empty_repo_less_config() {
        // The starter template defines no repositories; it must validate to an
        // empty Vec so Reload/Save/Switch land on the Overview page instead of
        // erroring.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, config::minimal_config_template()).unwrap();

        let repos = validate_config(&path).expect("empty config validates");
        assert!(repos.is_empty());
    }

    #[test]
    fn create_new_config_secure_refuses_to_clobber() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, b"original").unwrap();

        let err = create_new_config_secure(&path, b"new").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&path).unwrap(), b"original");
    }

    #[test]
    fn create_starter_config_creates_parents_and_template() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub/dir/vykar.yaml");
        assert_eq!(
            create_starter_config(Some(path.clone())).unwrap(),
            Some(path.clone())
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            config::minimal_config_template()
        );
        #[cfg(unix)]
        assert_eq!(mode_of(&path) & 0o077, 0);
    }

    #[test]
    fn create_starter_config_without_user_path_creates_nothing() {
        assert_eq!(create_starter_config(None).unwrap(), None);
    }

    #[test]
    fn only_a_first_run_creates_the_starter_silently() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user/vykar.yaml");

        let first = check_saved_config(None);
        assert_eq!(
            no_config_action(&first, Some(user.clone())),
            NoConfigAction::CreateStarter(user.clone())
        );
        assert_eq!(no_config_action(&first, None), NoConfigAction::Pick);

        // A saved path to a file that is gone (an unmounted volume).
        let missing = dir.path().join("volume/vykar.yaml");
        let saved = check_saved_config(missing.to_str());
        assert!(
            matches!(&saved, SavedConfig::Unusable { path, error: None } if *path == missing),
            "{saved:?}"
        );
        assert_eq!(
            no_config_action(&saved, Some(user.clone())),
            NoConfigAction::Ask
        );

        // A saved path to a file that does not load.
        let invalid = dir.path().join("invalid.yaml");
        std::fs::write(&invalid, "repositories: [\n").unwrap();
        let saved = check_saved_config(invalid.to_str());
        assert!(
            matches!(&saved, SavedConfig::Unusable { error: Some(_), .. }),
            "{saved:?}"
        );
        assert_eq!(
            no_config_action(&saved, Some(user.clone())),
            NoConfigAction::Ask
        );
        assert_eq!(no_config_action(&saved, None), NoConfigAction::Ask);
        assert!(!user.exists());

        let valid = dir.path().join("valid.yaml");
        std::fs::write(&valid, config::minimal_config_template()).unwrap();
        assert!(matches!(
            check_saved_config(valid.to_str()),
            SavedConfig::Loaded(..)
        ));
    }
}
