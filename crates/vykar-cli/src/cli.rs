use std::net::SocketAddr;

use clap::{Parser, Subcommand};
use vykar_core::app::service::HookedCommand;

#[derive(Parser)]
#[command(
    name = "vykar",
    version,
    about = "Fast, encrypted, deduplicated backups",
    after_help = "\
Configuration file lookup order:
  1. --config <path>             (explicit flag)
  2. $VYKAR_CONFIG                (environment variable)
  3. ./vykar.yaml                (project)
  4. Platform user config dir + /vykar/config.yaml (e.g. ~/.config or %APPDATA%)
  5. Platform system config path (Unix: /etc/vykar/config.yaml, Windows: %PROGRAMDATA%/vykar/config.yaml)

Environment variables:
  VYKAR_CONFIG       Path to configuration file (overrides default search)
  VYKAR_PASSPHRASE   Repository passphrase (skips interactive prompt)

Bare command (full cycle: backup → prune → compact → check):
  vykar                          Run full cycle for all repositories
  vykar -R <repo>                Run full cycle for one repository
  vykar -R <repo> -S <source>    Run full cycle filtered to specific sources"
)]
pub(crate) struct Cli {
    /// Path to configuration file (overrides VYKAR_CONFIG and default search)
    #[arg(short, long)]
    pub config: Option<String>,

    /// Verbosity level (-v, -vv, -vvv)
    #[arg(short, long, action = clap::ArgAction::Count)]
    pub verbose: u8,

    /// Accept a changed repository identity and re-pin.
    /// Requires -R/--repo when multiple repositories are configured.
    #[arg(long, global = true)]
    pub trust_repo: bool,

    /// Print the result as one JSON document on stdout (list, info, backup,
    /// prune, compact, check); messages stay on stderr
    #[arg(long, global = true)]
    pub json: bool,

    /// Select repository by label or path (bare command only)
    #[arg(short = 'R', long = "repo")]
    pub repo: Option<String>,

    /// Filter sources for backup/prune (bare command only; requires --repo)
    #[arg(short = 'S', long = "source", requires = "repo")]
    pub source: Vec<String>,

    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    /// Initialize a new repository
    Init {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
    },

    /// Back up files to a new snapshot
    Backup {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Label for the snapshot (sets source_label for ad-hoc backups)
        #[arg(short = 'l', long)]
        label: Option<String>,

        /// Compression algorithm override (auto, lz4, zstd, none)
        #[arg(long)]
        compression: Option<String>,

        /// Filter which configured sources to back up (by label)
        #[arg(short = 'S', long = "source")]
        source: Vec<String>,

        /// Parallel backend connections (1-16, overrides config)
        #[arg(long, value_parser = clap::value_parser!(u16).range(1..=16))]
        connections: Option<u16>,

        /// CPU worker threads (0 = auto, 1-128 explicit; overrides config)
        #[arg(long, value_parser = clap::value_parser!(u16).range(
            vykar_core::config::THREADS_MIN as i64 ..= vykar_core::config::THREADS_MAX as i64
        ))]
        threads: Option<u16>,

        /// Ad-hoc paths to back up (grouped into a single snapshot)
        paths: Vec<String>,
    },

    /// List snapshots
    List {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Filter displayed snapshots by source label
        #[arg(short = 'S', long = "source")]
        source: Vec<String>,

        /// Show only the N most recent snapshots
        #[arg(long)]
        last: Option<usize>,
    },

    /// Inspect snapshot contents and metadata
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },

    /// Restore files from a snapshot
    Restore {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Snapshot to restore from (name or "latest")
        snapshot: String,

        /// Destination directory to restore into
        dest: String,

        /// Only restore paths matching this glob pattern
        ///
        /// Matched against snapshot-relative paths as shown by `vykar snapshot
        /// list`, which never begin with `/`. `*` spans `/`, so `reports*`
        /// selects `reports` and everything beneath it.
        #[arg(long)]
        pattern: Option<String>,

        /// Recompute each chunk's keyed ID after decoding and treat a
        /// mismatch with the snapshot's stored chunk_id as damaged data. AEAD
        /// already authenticates the data, so this only guards against
        /// writer-side bugs.
        #[arg(long)]
        verify: bool,

        /// Skip files whose data cannot be read or decoded instead of aborting
        ///
        /// Damaged files are left out of the destination entirely and listed
        /// on stderr; everything that is restored is fully verified. Exits
        /// with status 3 if any file was skipped.
        #[arg(long)]
        continue_on_error: bool,
    },

    /// Delete an entire repository permanently
    Delete {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Skip interactive confirmation (for scripting)
        #[arg(long)]
        yes_delete_this_repo: bool,
    },

    /// Prune snapshots according to retention policy
    Prune {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Only show what would be pruned, don't actually prune
        #[arg(short = 'n', long)]
        dry_run: bool,

        /// Show detailed list of kept/pruned snapshots with reasons
        #[arg(long)]
        list: bool,

        /// Apply retention only to snapshots matching these source labels
        #[arg(short = 'S', long = "source")]
        source: Vec<String>,

        /// Run compact after pruning to reclaim space from orphaned blobs
        #[arg(long)]
        compact: bool,
    },

    /// Verify repository integrity
    Check {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Read and verify all data chunks (slow but thorough)
        #[arg(long)]
        verify_data: bool,

        /// Force client-side download + crypto verification even when the
        /// server supports server-side pack verification. Use this if you
        /// don't trust the server to report honestly.
        /// Ignored in --repair mode (repair always verifies client-side).
        #[arg(long)]
        distrust_server: bool,

        /// Detect and fix integrity issues
        #[arg(long)]
        repair: bool,

        /// Dry-run: show repair plan without applying
        #[arg(short = 'n', long, requires = "repair")]
        dry_run: bool,

        /// Skip interactive confirmation (for scripting)
        #[arg(long, requires = "repair")]
        yes: bool,
    },

    /// Show repository statistics and snapshot totals
    Info {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
    },

    /// Export or restore the repository key
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },

    /// Generate a minimal configuration file
    Config {
        /// Destination path (skips interactive prompt)
        #[arg(short, long)]
        dest: Option<String>,
    },

    /// Browse snapshots via a local WebDAV server
    Mount {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Serve a single snapshot (name or "latest"; omit for all snapshots)
        #[arg(long)]
        snapshot: Option<String>,

        /// Expose only snapshots matching these source labels
        #[arg(short = 'S', long = "source")]
        source: Vec<String>,

        /// Listen address (default: 127.0.0.1:8080)
        #[arg(long, default_value = "127.0.0.1:8080")]
        address: String,

        /// LRU chunk cache size in entries (default: 256)
        #[arg(long, default_value = "256")]
        cache_size: usize,
    },

    /// Remove lock files left by vykar 0.24 or an interrupted upgrade (without
    /// asking), then list all session markers and remove them (asks first;
    /// --stale removes only stale ones, without asking)
    ClearSessions {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Remove only stale markers (45 minutes old on the storage's clock,
        /// or of a process gone on this machine), without asking; for
        /// unattended use. Lock files under locks/ are removed only on a v6
        /// repository; on a v2/v3 one, where they can be live, they are left
        #[arg(long)]
        stale: bool,
    },

    /// Run scheduled backups as a foreground daemon
    Daemon {
        /// Bind a read-only HTTP status page at this address (e.g. 127.0.0.1:7575)
        #[arg(long = "http-listen", value_name = "ADDR", env = "VYKAR_HTTP_LISTEN")]
        http_listen: Option<SocketAddr>,

        /// Permit binding --http-listen to a non-loopback address
        #[arg(long = "http-allow-public", env = "VYKAR_HTTP_ALLOW_PUBLIC")]
        http_allow_public: bool,
    },

    /// Free repository space by compacting pack files
    Compact {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Minimum percentage of unused space to trigger repack
        #[arg(long)]
        threshold: Option<f64>,

        /// Maximum total bytes to repack (e.g. 500M, 2G)
        #[arg(long)]
        max_repack_size: Option<String>,

        /// Only show what would be compacted, don't actually do it
        #[arg(short = 'n', long)]
        dry_run: bool,

        /// Report index entries no snapshot references, without changing anything
        #[arg(long, conflicts_with_all = ["threshold", "max_repack_size", "dry_run"])]
        report_unreferenced: bool,
    },

    /// Upgrade the repository to the current format (one-way)
    Upgrade {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,

        /// Skip interactive confirmation (for scripting)
        #[arg(long)]
        yes: bool,

        /// Switch the repository's commit mode (multi: backups commit side by side, needs put-if-absent; single: one writer at a time, best-effort check)
        #[arg(long, value_enum)]
        commit_mode: Option<CommitModeArg>,
    },
}

/// `vykar upgrade --commit-mode`.
#[derive(Clone, Copy, clap::ValueEnum)]
pub(crate) enum CommitModeArg {
    Single,
    Multi,
}

impl From<CommitModeArg> for vykar_core::repo::WriterMode {
    fn from(arg: CommitModeArg) -> Self {
        match arg {
            CommitModeArg::Single => Self::Single,
            CommitModeArg::Multi => Self::Multi,
        }
    }
}

#[derive(Clone, clap::ValueEnum)]
pub(crate) enum SortField {
    Name,
    Size,
    Mtime,
}

#[derive(Subcommand)]
pub(crate) enum KeyCommand {
    /// Print the repository key as an armored text block
    ///
    /// The key stays passphrase-protected — there is deliberately no way to
    /// export the unwrapped master key. Store the output in the same
    /// password-manager entry as the repository passphrase: both are required,
    /// and neither can be recovered from the other.
    Export {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Write to this file (mode 0600 on Unix) instead of stdout
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
    /// Restore the repository key from a `vykar key export`
    ///
    /// Works on a repository that can no longer be opened, which is exactly
    /// when it is needed.
    Import {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Path to the export, or `-` to read stdin
        file: String,
        /// Import a key that could not be verified, and replace a copy that
        /// holds a different key. Does **not** override a key the local
        /// identity pin contradicts — use --trust-repo for that.
        #[arg(long)]
        force: bool,
    },
}

impl KeyCommand {
    pub(crate) fn repo(&self) -> Option<&str> {
        match self {
            Self::Export { repo, .. } | Self::Import { repo, .. } => repo.as_deref(),
        }
    }
}

#[derive(Subcommand)]
pub(crate) enum SnapshotCommand {
    /// Show contents of a snapshot
    List {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Snapshot to inspect (name or "latest")
        snapshot: String,
        /// Show only files under this subtree
        #[arg(long)]
        path: Option<String>,
        /// Show permissions, size, mtime
        #[arg(long)]
        long: bool,
        /// Sort output (default: name)
        #[arg(long, value_enum, default_value_t = SortField::Name)]
        sort: SortField,
    },
    /// Show metadata of a snapshot
    Info {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Snapshot to inspect (name or "latest")
        snapshot: String,
    },
    /// Compare changed regular files between two snapshots
    ///
    /// Both snapshots must live in the same repository. Without -R the
    /// repositories are probed for one holding both; "latest" needs -R when
    /// several repositories are configured.
    Diff {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// First snapshot to compare (name or "latest")
        snapshot_a: String,
        /// Second snapshot to compare (name or "latest")
        snapshot_b: String,
    },
    /// Delete one or more snapshots
    Delete {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Snapshot name(s) to delete
        #[arg(required = true)]
        snapshots: Vec<String>,
        /// Only show what would be deleted, don't actually delete
        #[arg(short = 'n', long)]
        dry_run: bool,
    },
    /// Find files across snapshots
    Find {
        /// Select repository by label or path
        #[arg(short = 'R', long = "repo")]
        repo: Option<String>,
        /// Starting directory (default: root)
        path: Option<String>,
        /// Filter by source label
        #[arg(short = 'S', long = "source", help_heading = "Scope Options")]
        source: Option<String>,
        /// Search only the last N snapshots (must be >= 1)
        #[arg(
            long,
            value_parser = clap::value_parser!(u64).range(1..),
            help_heading = "Scope Options"
        )]
        last: Option<u64>,
        /// Match filename by glob pattern (case-sensitive)
        #[arg(long = "name", help_heading = "Filter Options")]
        name: Option<String>,
        /// Match filename by glob pattern (case-insensitive)
        #[arg(long = "iname", help_heading = "Filter Options")]
        iname: Option<String>,
        /// Filter by entry type: f (file), d (directory), l (symlink)
        #[arg(long = "type", value_name = "TYPE", help_heading = "Filter Options")]
        entry_type: Option<String>,
        /// Only include items modified within this time span (e.g. 24h, 7d, 2w, 6m, 1y)
        #[arg(long, help_heading = "Filter Options")]
        since: Option<String>,
        /// Only include items at least this size (e.g. 1M, 500K)
        #[arg(long, help_heading = "Filter Options")]
        larger: Option<String>,
        /// Only include items at most this size (e.g. 10M, 1G)
        #[arg(long, help_heading = "Filter Options")]
        smaller: Option<String>,
    },
}

impl SnapshotCommand {
    pub(crate) fn repo(&self) -> Option<&str> {
        match self {
            Self::List { repo, .. }
            | Self::Info { repo, .. }
            | Self::Diff { repo, .. }
            | Self::Delete { repo, .. }
            | Self::Find { repo, .. } => repo.as_deref(),
        }
    }
}

impl Commands {
    /// The hooked command this is, and whether it is a dry run (no hooks).
    /// `compact --report-unreferenced` conflicts with `--dry-run`, so it keeps
    /// its hooks; so does `prune --list` without `--dry-run`.
    pub(crate) fn hooked(&self) -> Option<(HookedCommand, bool)> {
        match self {
            Self::Prune { dry_run, .. } => Some((HookedCommand::Prune, *dry_run)),
            Self::Compact { dry_run, .. } => Some((HookedCommand::Compact, *dry_run)),
            Self::Check { dry_run, .. } => Some((HookedCommand::Check, *dry_run)),
            _ => None,
        }
    }

    pub(crate) fn repo(&self) -> Option<&str> {
        match self {
            Self::Init { repo, .. }
            | Self::Backup { repo, .. }
            | Self::List { repo, .. }
            | Self::Restore { repo, .. }
            | Self::Delete { repo, .. }
            | Self::Prune { repo, .. }
            | Self::Check { repo, .. }
            | Self::Info { repo, .. }
            | Self::Mount { repo, .. }
            | Self::ClearSessions { repo, .. }
            | Self::Compact { repo, .. }
            | Self::Upgrade { repo, .. } => repo.as_deref(),
            Self::Snapshot { command, .. } => command.repo(),
            Self::Key { command, .. } => command.repo(),
            Self::Config { .. } | Self::Daemon { .. } => None,
        }
    }

    /// Returns the targeted snapshot name, if the command references one.
    /// For bulk delete (multiple names), returns `None` to disable smart
    /// multi-repo probing — the caller must require `-R` instead.
    pub(crate) fn snapshot_name(&self) -> Option<&str> {
        match self {
            Self::Restore { snapshot, .. } => Some(snapshot),
            Self::Snapshot {
                command:
                    SnapshotCommand::List { snapshot, .. } | SnapshotCommand::Info { snapshot, .. },
            } => Some(snapshot),
            Self::Snapshot {
                command: SnapshotCommand::Delete { snapshots, .. },
            } => match snapshots.as_slice() {
                [only] => Some(only),
                _ => None,
            },
            Self::Mount { snapshot, .. } => snapshot.as_deref(),
            _ => None,
        }
    }
}
