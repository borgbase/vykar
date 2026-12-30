use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GuiState {
    /// Last config file path (used when no config found via standard search).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
    /// Window width in logical pixels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_width: Option<f32>,
    /// Window height in logical pixels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_height: Option<f32>,
    /// Whether to start with the window hidden (tray only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_in_background: Option<bool>,
    /// Remember the preference even when the current configuration needs the full UI.
    #[serde(default)]
    pub simple_mode_requested: bool,
    /// Last selected repository name. Resolved to an index after the repo
    /// model arrives; survives reordering/renaming better than an index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_repo_name: Option<String>,
    /// Label of the selected source (the source page). Resolved against the
    /// sidebar's source list each time it changes; survives reordering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_source_label: Option<String>,
}

fn state_file_path() -> Option<PathBuf> {
    vykar_common::paths::config_dir().map(|d| d.join("vykar").join("gui_state.json"))
}

pub fn load() -> GuiState {
    state_file_path()
        .as_deref()
        .map(load_from)
        .unwrap_or_default()
}

fn load_from(path: &Path) -> GuiState {
    match std::fs::read_to_string(path) {
        Ok(json) => serde_json::from_str(&json).unwrap_or_default(),
        // Only a first launch opts in. Older state files keep the full interface.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => GuiState {
            simple_mode_requested: true,
            ..GuiState::default()
        },
        Err(_) => GuiState::default(),
    }
}

pub fn save(state: &GuiState) {
    let path = match state_file_path() {
        Some(p) => p,
        None => return,
    };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = serde_json::to_string_pretty(state)
        .ok()
        .map(|json| std::fs::write(&path, json));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_launch_prefers_simple_mode_and_respects_opt_out() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gui_state.json");
        let mut state = load_from(&path);
        assert!(state.simple_mode_requested);

        state.simple_mode_requested = false;
        std::fs::write(&path, serde_json::to_string(&state).unwrap()).unwrap();
        assert!(!load_from(&path).simple_mode_requested);
    }

    #[test]
    fn round_trip_with_start_in_background() {
        let state = GuiState {
            config_path: Some("/tmp/vykar.yaml".into()),
            window_width: Some(1100.0),
            window_height: Some(760.0),
            start_in_background: Some(true),
            simple_mode_requested: true,
            last_repo_name: Some("local-backup".into()),
            last_source_label: Some("docs".into()),
        };
        let json = serde_json::to_string(&state).unwrap();
        let restored: GuiState = serde_json::from_str(&json).unwrap();
        assert!(restored.simple_mode_requested);
        assert_eq!(restored.start_in_background, Some(true));
        assert_eq!(restored.last_repo_name.as_deref(), Some("local-backup"));
        assert_eq!(restored.last_source_label.as_deref(), Some("docs"));
    }

    /// State files written by versions that persisted the last page still load.
    #[test]
    fn ignores_retired_last_page() {
        let json = r#"{"window_width":1100.0,"last_page":2,"last_repo_name":"local-backup"}"#;
        let state: GuiState = serde_json::from_str(json).unwrap();
        assert_eq!(state.last_repo_name.as_deref(), Some("local-backup"));
    }

    #[test]
    fn backwards_compat_missing_field() {
        // Old gui_state.json without start_in_background.
        let json = r#"{"config_path":"/tmp/vykar.yaml","window_width":1100.0}"#;
        let state: GuiState = serde_json::from_str(json).unwrap();
        assert!(!state.simple_mode_requested);
        assert_eq!(state.start_in_background, None);
        assert_eq!(state.last_source_label, None);
    }
}
