use std::time::Duration;

use auto_launch::AutoLaunchBuilder;

/// Marks a launch by the Linux autostart entry, which can beat the tray host.
const LOGIN_LAUNCH_ARG: &str = "--autostart";

/// How long a login launch stays hidden while waiting for a tray host.
pub const TRAY_GRACE: Duration = Duration::from_secs(30);

/// Query whether the OS autostart entry for Vykar exists.
pub fn is_enabled() -> Result<bool, Box<dyn std::error::Error>> {
    Ok(build()?.is_enabled()?)
}

/// Register or remove the OS autostart entry.
pub fn set_enabled(enabled: bool) -> Result<(), Box<dyn std::error::Error>> {
    let auto = build()?;
    if enabled {
        auto.enable()?;
    } else {
        auto.disable()?;
    }
    Ok(())
}

/// Decide whether the main window should be hidden at startup.
pub fn should_start_hidden(start_in_background: Option<bool>, autostart_enabled: bool) -> bool {
    start_in_background.unwrap_or(false) || autostart_enabled
}

/// What to do with the main window at startup.
#[derive(Debug, PartialEq, Eq)]
pub enum InitialWindow {
    Show,
    Hide,
    /// Stay hidden, but show the window if no tray is up after [`TRAY_GRACE`].
    AwaitTray,
}

pub fn initial_window(start_hidden: bool, tray_ready: bool, login_launch: bool) -> InitialWindow {
    match (start_hidden, tray_ready, login_launch) {
        (false, _, _) | (true, false, false) => InitialWindow::Show,
        (true, true, _) => InitialWindow::Hide,
        (true, false, true) => InitialWindow::AwaitTray,
    }
}

pub fn is_login_launch() -> bool {
    std::env::args_os().skip(1).any(|a| a == LOGIN_LAUNCH_ARG)
}

fn resolve_exe_path() -> Result<String, Box<dyn std::error::Error>> {
    resolve_exe_path_with(|k| std::env::var(k))
}

fn resolve_exe_path_with<F>(env_get: F) -> Result<String, Box<dyn std::error::Error>>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    // AppImage: the FUSE mount path is transient; use the real .AppImage path.
    if let Ok(appimage) = env_get("APPIMAGE") {
        return Ok(appimage);
    }
    Ok(std::env::current_exe()?.display().to_string())
}

fn build() -> Result<auto_launch::AutoLaunch, Box<dyn std::error::Error>> {
    let path = resolve_exe_path()?;
    let mut builder = AutoLaunchBuilder::new();
    builder.set_app_name("Vykar Backup").set_app_path(&path);
    if cfg!(target_os = "linux") {
        builder.set_args(&[LOGIN_LAUNCH_ARG]);
    }
    Ok(builder.build()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_exe_path_appimage_env() {
        let get = |k: &str| {
            if k == "APPIMAGE" {
                Ok("/opt/Vykar-1.0.AppImage".to_string())
            } else {
                Err(std::env::VarError::NotPresent)
            }
        };
        assert_eq!(
            resolve_exe_path_with(get).unwrap(),
            "/opt/Vykar-1.0.AppImage"
        );
    }

    #[test]
    fn resolve_exe_path_fallback() {
        let get = |_: &str| Err(std::env::VarError::NotPresent);
        assert!(!resolve_exe_path_with(get).unwrap().is_empty());
    }

    #[test]
    fn should_start_hidden_matrix() {
        assert!(!should_start_hidden(None, false));
        assert!(!should_start_hidden(Some(false), false));
        assert!(should_start_hidden(Some(true), false));
        assert!(should_start_hidden(None, true));
        assert!(should_start_hidden(Some(false), true));
        assert!(should_start_hidden(Some(true), true));
    }

    #[test]
    fn initial_window_matrix() {
        use InitialWindow::{AwaitTray, Hide, Show};
        for (hidden, tray, login, expected) in [
            (false, false, false, Show),
            (false, false, true, Show),
            (false, true, false, Show),
            (false, true, true, Show),
            (true, true, false, Hide),
            (true, true, true, Hide),
            (true, false, false, Show),
            (true, false, true, AwaitTray),
        ] {
            assert_eq!(
                initial_window(hidden, tray, login),
                expected,
                "hidden={hidden} tray={tray} login={login}"
            );
        }
    }

    #[test]
    fn login_arg_only_in_linux_entry() {
        let expected: &[&str] = if cfg!(target_os = "linux") {
            &[LOGIN_LAUNCH_ARG]
        } else {
            &[]
        };
        assert_eq!(build().unwrap().get_args(), expected);
    }
}
