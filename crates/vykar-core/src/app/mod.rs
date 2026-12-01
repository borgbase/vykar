use std::path::Path;

use crate::config::{self, ConfigSource, ResolvedRepo};
use vykar_types::error::Result;

pub mod error;
pub mod operations;
pub mod passphrase;
pub mod preflight;
pub mod scheduler;
pub mod service;
pub mod views;

pub use error::{
    HookError, OpsError, OpsResult, PassphraseFailure, SkipKind, SkipReason, StepError,
    StepErrorKind,
};
pub use service::AppService;

pub use crate::hooks::set_hook_stdout_to_stderr;

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub source: ConfigSource,
    pub repos: Vec<ResolvedRepo>,
}

pub fn load_runtime_config_from_path(path: &Path) -> Result<Vec<ResolvedRepo>> {
    config::load_and_resolve(path)
}
