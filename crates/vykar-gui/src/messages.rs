use chrono::Local;
use slint::SharedString;
use vykar_core::commands::diff::DiffChangeKind;
use vykar_core::config::edit::{ConfigEdit, EditableConfig, NewRepository, NewSource};
use vykar_core::snapshot::item::Item;
use zeroize::Zeroizing;

/// Current local time formatted as the canonical log-row stamp: `(date, time)`
/// where `date` is `"%b %d"` and `time` is `"%H:%M:%S"`. Shared by worker log
/// events (`log_entry_now`) and UI-thread log rows (`event_consumer`).
pub(crate) fn log_timestamp_now() -> (String, String) {
    let now = Local::now();
    (
        now.format("%b %d").to_string(),
        now.format("%H:%M:%S").to_string(),
    )
}

/// Build a `UiEvent::LogEntry` capturing the current local time for both date and timestamp.
pub(crate) fn log_entry_now(message: impl Into<String>) -> UiEvent {
    let (date, timestamp) = log_timestamp_now();
    UiEvent::LogEntry {
        date,
        timestamp,
        message: message.into(),
    }
}

// ── Commands (UI → worker) ──

#[derive(Debug)]
pub(crate) enum AppCommand {
    /// Full cycle over every repository (tray "Back up all & prune").
    RunBackupAll,
    /// Scheduled full cycle limited to the repositories whose slot came due.
    /// Distinct from `RunBackupRepo`, which is the manual per-repo button and
    /// runs only a backup, not the full cycle. `order` is the scheduler's id for
    /// it: the worker must end it through its `OpGuard`, or the scheduler
    /// counts it as running forever.
    RunBackupRepos {
        repo_names: Vec<String>,
        order: vykar_core::app::scheduler::CycleId,
    },
    RunBackupRepo {
        repo_name: String,
    },
    RunBackupSource {
        source_label: String,
    },
    /// Probe every repository. `after_backup`: sent after a multi-repo backup
    /// (cycle or source), so the snapshot table is reloaded even when the
    /// selected card has an error (`SnapshotRefresh::Always`); otherwise
    /// `SnapshotRefresh::IfHealthy`.
    FetchAllRepoInfo {
        after_backup: bool,
    },
    /// Re-probe a single repository (the Summary "Retry" button after a load
    /// failure). Re-offers a declined or failed upgrade. Re-emits a full
    /// `RepoModelData` from cached results.
    FetchRepoInfo {
        repo_name: String,
    },
    /// Re-probe the one repository a single-repo action (delete, prune,
    /// backup, clear sessions) just changed. Unlike `FetchRepoInfo` it does not
    /// re-offer a declined upgrade, and the UI reloads the snapshot table only
    /// when this is the selected repository.
    RefreshRepoAfterAction {
        repo_name: String,
    },
    RefreshSnapshots {
        repo_name: String,
    },
    FetchSnapshotContents {
        repo_name: String,
        snapshot_name: String,
    },
    RestoreSelected {
        repo_name: String,
        snapshot: String,
        dest: String,
        paths: Vec<String>,
    },
    DiffSnapshots {
        repo_name: String,
        snapshot_a: String,
        snapshot_b: String,
    },
    DeleteSnapshots {
        repo_name: String,
        snapshot_names: Vec<String>,
    },
    PruneRepo {
        repo_name: String,
    },
    VerifyData {
        repo_name: String,
    },
    FindFiles {
        generation: i32,
        repo_name: String,
        name_pattern: String,
    },
    OpenConfigFile,
    ReloadConfig,
    SwitchConfig,
    SaveAndApplyConfig {
        yaml_text: String,
    },
    /// Apply a typed edit to the config file (form pages). `revision` is the
    /// FormsData revision the form was seeded from.
    EditConfig {
        edit: ConfigEdit,
        form: FormId,
        revision: u64,
    },
    ClearRepoSessions {
        repo_name: String,
    },
    /// Check the location of the repository a setup flow adds.
    SetupProbe(SetupRequest),
    /// Write the repository (and the first-run sources), creating or
    /// verifying it first. expect_existing: the probe found a repository.
    SetupCommit {
        request: SetupRequest,
        access: SetupAccess,
        expect_existing: bool,
    },
    StartMount {
        repo_name: String,
        snapshot_name: String,
    },
    StopMount,
}

// ── Data transfer structs ──

/// The repository a setup flow adds. repo.passphrase and repo.passcommand
/// are always None here; they travel separately as a SetupAccess.
/// NewRepository's Debug redacts the S3 secret and the access token.
#[derive(Debug, Clone)]
pub(crate) struct SetupRequest {
    pub repo: NewRepository,
    /// The first run's source, committed with the repository; None otherwise.
    pub source: Option<NewSource>,
    /// FormsData revision the flow was started from.
    pub revision: u64,
}

/// A passphrase typed in the setup flow. Debug never prints it.
pub(crate) struct SetupSecret(pub Zeroizing<String>);

impl std::fmt::Debug for SetupSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SetupSecret(<redacted>)")
    }
}

/// How the repository a setup flow adds gets its passphrase.
pub(crate) enum SetupAccess {
    /// The saved default; no repository override is written.
    Inherit,
    /// Typed in the flow; written as the entry's passphrase.
    Typed(SetupSecret),
    /// Written as the entry's passcommand and run once to create or verify.
    Command(String),
}

impl SetupAccess {
    /// The entry's own (passphrase, passcommand); neither when inherited.
    pub(crate) fn entry_secret(&self) -> (Option<String>, Option<String>) {
        match self {
            Self::Inherit => (None, None),
            Self::Typed(p) => (Some(p.0.to_string()), None),
            Self::Command(c) => (None, Some(c.clone())),
        }
    }
}

impl std::fmt::Debug for SetupAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Inherit => f.write_str("Inherit"),
            Self::Typed(s) => f.debug_tuple("Typed").field(s).finish(),
            Self::Command(_) => f.write_str("Command(<redacted>)"),
        }
    }
}

/// What the location check found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SetupTarget {
    /// No repository there; one will be created.
    New,
    /// A vykar repository exists there.
    Existing,
    /// A local folder with other files and no vykar config.
    NotEmpty,
    /// A local folder whose parent is missing (drive not connected?).
    Unavailable,
    /// Refused or failed: the sentence to show (never a secret or the URL text).
    Refused(String),
}

#[derive(Debug, Clone)]
pub(crate) struct RepoInfoData {
    pub latest_by_source: std::collections::HashMap<String, chrono::DateTime<chrono::Utc>>,
    pub name: SharedString,
    pub url: SharedString,
    pub snapshots: SharedString,
    pub last_snapshot: SharedString,
    pub original: SharedString,
    pub compressed: SharedString,
    pub compression_change: SharedString,
    pub chunks: SharedString,
    pub size: SharedString,
    /// True when the repo could not be loaded (locked, unreachable, wrong
    /// passphrase, declined init). Metric fields hold placeholders in that case.
    pub has_error: bool,
    /// Human-readable failure reason shown in the Summary error banner /
    /// sidebar tooltip; empty when `has_error` is false.
    pub error: SharedString,
    /// Shown as a non-blocking banner above the metrics (a compact that
    /// keeps refusing); empty when there is nothing to say.
    pub warning: SharedString,
}

/// Multi-row selection state for the Snapshots table. Indices align with
/// `snapshot_data` (and thus the rows model). Reset whenever the rows model
/// is repopulated.
#[derive(Debug, Default)]
pub(crate) struct SnapshotSelection {
    pub selected: Vec<bool>,
    pub anchor: Option<usize>,
}

impl SnapshotSelection {
    pub fn reset(&mut self, len: usize) {
        self.selected = vec![false; len];
        self.anchor = None;
    }

    pub fn count(&self) -> i32 {
        self.selected.iter().filter(|s| **s).count() as i32
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SnapshotRowData {
    pub id: SharedString,
    pub hostname: SharedString,
    pub time_str: SharedString,
    pub label: SharedString,
    pub files: SharedString,
    pub size: SharedString,
    pub added: SharedString,
    pub nfiles: Option<u64>,
    pub size_bytes: Option<u64>,
    pub added_bytes: Option<u64>,
    pub time_epoch: i64,
    pub repo_name: SharedString,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct SourceInfoData {
    pub label: SharedString,
    pub paths: SharedString,
    pub folder_count: i32,
    /// The source targets every repository (no `repos` list).
    pub all_repos: bool,
    /// Resolved list of repo names the source targets. Empty means "all repos".
    pub target_repo_names: Vec<String>,
    pub detail_paths: SharedString,
    pub detail_excludes: SharedString,
    pub detail_exclude_if_present: SharedString,
    pub detail_flags: SharedString,
    pub detail_hooks: SharedString,
    pub detail_retention: SharedString,
    pub detail_command_dumps: SharedString,
}

impl SourceInfoData {
    /// A source with its folders and target repositories (empty: all); the
    /// other details empty.
    pub(crate) fn new<S: std::borrow::Borrow<str>>(
        label: impl Into<SharedString>,
        paths: &[S],
        repos: Vec<String>,
    ) -> Self {
        Self {
            label: label.into(),
            paths: paths.join(", ").into(),
            folder_count: paths.len() as i32,
            detail_paths: paths.join("\n").into(),
            all_repos: repos.is_empty(),
            target_repo_names: repos,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FindResultRow {
    pub path: String,
    pub mtime: String,
    pub size: String,
    pub status: String,
}

#[derive(Debug, Clone)]
pub(crate) struct FindSnapshotGroup {
    pub snapshot_id: String,
    pub snapshot_time: String,
    pub rows: Vec<FindResultRow>,
}

#[derive(Debug, Clone)]
pub(crate) struct DiffResultRow {
    pub change: DiffChangeKind,
    pub path: String,
    pub old_size_bytes: Option<u64>,
    pub new_size_bytes: Option<u64>,
    pub delta_bytes: i64,
}

/// The outcome of comparing `snapshot_a` with `snapshot_b` as requested.
#[derive(Debug, Clone)]
pub(crate) struct DiffResults {
    pub repo_name: String,
    pub snapshot_a: String,
    pub snapshot_b: String,
    /// The resolved snapshot names; empty when the comparison failed first.
    pub base_snapshot: String,
    pub target_snapshot: String,
    pub rows: Vec<DiffResultRow>,
    pub error: Option<String>,
}

/// Which form an edit came from; routes ConfigEditResult.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FormId {
    Defaults,
    Retention,
    Schedule,
    /// Save on the repository Settings page.
    Repository,
    /// "Remove from configuration" on the repository Settings page.
    RepositoryRemoval,
    /// Add source (setup shell sources step).
    Sources,
    /// Save on the source page (UpdateSource or ConvertPlainSources).
    Source,
    /// "Remove source" on the source page.
    SourceRemoval,
}

/// The raw view the form pages are seeded from. `revision` is echoed back in
/// EditConfig so an edit built from older forms is refused.
#[derive(Debug, Clone)]
pub(crate) struct FormsData {
    pub revision: u64,
    /// Display name (`label_or_url`) of each loaded repository, in
    /// `runtime.repos` order, which is raw `repositories[]` order. Maps the
    /// selected sidebar repository to its raw index.
    pub repo_names: Vec<String>,
    /// Err: the forms are unavailable; the message says why (no values).
    pub config: Result<EditableConfig, String>,
}

// ── Events (worker → UI) ──

/// What the UI does with the snapshot table when a `RepoModelData` arrives.
/// The table always shows the selected repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SnapshotRefresh {
    /// Reload the selected repo's snapshots unless its card has an error
    /// (startup, config apply, Retry): a failed card is not re-probed, which
    /// would show a second passphrase dialog.
    IfHealthy,
    /// Reload the selected repo's snapshots even when its card has an error:
    /// a multi-repo backup (cycle or source) may have added snapshots to it.
    Always,
    /// A single-repo action (delete, prune, backup, clear sessions) changed this
    /// repository (its `label_or_url`): reload only if it is the selected one,
    /// even when its card has an error.
    AfterActionOn(String),
}

#[derive(Debug, Clone)]
pub(crate) enum UiEvent {
    Status(String),
    /// Persistent, clickable error state for the status bar. Stays until the
    /// next `OperationStarted` or `Status`; clicking it navigates to the Log.
    ErrorStatus(String),
    LogEntry {
        date: String,
        timestamp: String,
        message: String,
    },
    ConfigInfo {
        path: String,
        schedule_brief: String,
        /// Resolved cadences by repository name, independent of probe order.
        repo_schedules: std::collections::HashMap<String, SharedString>,
    },
    /// Keep the displayed cards during a refresh of the same configuration.
    RepoModelLoading {
        config_switched: bool,
    },
    RepoModelData {
        items: Vec<RepoInfoData>,
        /// Whether and for which repository the UI reloads the snapshot table.
        snapshots: SnapshotRefresh,
    },
    SourceModelData {
        items: Vec<SourceInfoData>,
    },
    SnapshotTableData {
        repo_name: String,
        data: Vec<SnapshotRowData>,
    },
    SnapshotContentsData {
        repo_name: String,
        snapshot_name: String,
        items: Vec<Item>,
        source_paths: Vec<String>,
        /// Set when loading failed (lookup or listing error, or a cancelled
        /// passphrase prompt); `items` and `source_paths` are then empty.
        error: Option<String>,
    },
    RestoreFinished {
        success: bool,
        message: String,
    },
    DiffResultsData(DiffResults),
    FindResultsData {
        generation: i32,
        repo_name: String,
        groups: Vec<FindSnapshotGroup>,
    },
    ConfigText(String),
    /// Outcome of one SaveAndApplyConfig, after any refreshed forms.
    ConfigSaveResult(Result<(), String>),
    /// Sent right after every ConfigText (and alone when the file cannot be read).
    ConfigForms(Box<FormsData>),
    /// Outcome of one EditConfig; `error` is None on success.
    ConfigEditResult {
        form: FormId,
        error: Option<String>,
    },
    /// Outcome of one SetupProbe.
    SetupProbeResult(SetupTarget),
    /// Outcome of one SetupCommit; error is None on success.
    SetupCommitResult {
        error: Option<String>,
    },
    OperationStarted,
    OperationFinished,
    Quit,
    ShowWindow,
    MountStarted {
        url: String,
    },
    MountStopped,
    MountFailed {
        message: String,
    },
    UpdateAvailable {
        version: String,
        url: String,
    },
}
