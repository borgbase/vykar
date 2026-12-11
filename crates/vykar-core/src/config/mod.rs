mod defaults;
mod deserialize;
pub mod edit;
mod hooks;
mod limits;
mod resolve;
mod sources;
mod types;
mod util;
mod yaml;

// Re-export config schema types
pub use self::hooks::HOOK_COMMANDS;
pub use self::hooks::{HooksConfig, SourceHooksConfig};
pub use self::limits::{ResourceLimitsConfig, THREADS_MAX, THREADS_MIN};

// Re-export from submodules
pub use self::defaults::parse_interval;
pub use self::resolve::{
    ConfigSource, RepositoryEntry, ResolvedRepo, contains_placeholder, default_config_search_paths,
    load_and_resolve, minimal_config_template, resolve_config_path, select_repo, select_sources,
};
pub use self::sources::{CommandDump, SourceEntry, SourceInput, plain_group_label};
pub(crate) use self::types::parse_cron;
pub use self::types::*;
pub use self::util::{expand_tilde, label_from_path};
