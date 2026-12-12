//! Storage backends. A backend is built from a `StorageConfig`;
//! `RepositoryConfig::storage_config` makes one from the client's settings.

pub use vykar_protocol::is_temp_file;
pub use vykar_storage::{
    PROBE_DIR, PUT_IF_ABSENT_PROBE_KEY_PREFIX, ParsedUrl, StorageBackend, StorageConfig,
    backend_from_config, compose_repo_url, parse_repo_url,
};
