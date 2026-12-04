use std::path::PathBuf;

use crate::config::VykarConfig;
use crate::limits;
use crate::repo::control::CancelToken;
use crate::repo::{OpenOptions, OpenRequest, Repo, identity};
use crate::storage;
use vykar_storage::StorageBackend;
use vykar_types::error::{Result, VykarError};

pub use super::session_run::with_exclusive_session;

/// Extract the cache_dir override from config as a PathBuf.
pub(crate) fn cache_dir_from_config(config: &VykarConfig) -> Option<PathBuf> {
    config.cache_dir.as_deref().map(PathBuf::from)
}

/// Replace the inner detail of a `RepoNotFound` error with the actual repo URL.
pub(crate) fn enrich_repo_not_found(err: VykarError, url: &str) -> VykarError {
    match err {
        VykarError::RepoNotFound(_) => VykarError::RepoNotFound(url.to_string()),
        other => other,
    }
}

/// The open request `config` describes.
pub fn open_request(config: &VykarConfig) -> OpenRequest {
    OpenRequest {
        url: config.repository.url.clone(),
        cache_dir: cache_dir_from_config(config),
        trust_repo: config.trust_repo,
    }
}

/// Verify the repository identity against the locally pinned fingerprint.
pub(crate) fn verify_repo_identity(req: &OpenRequest, repo: &Repo) -> Result<()> {
    identity::verify_or_pin(
        &req.url,
        &repo.config().id,
        repo.crypto().chunk_hasher().key(),
        req.cache_dir.as_deref(),
        req.trust_repo,
    )
}

/// Attach the identity context `Repo::open` cannot derive on its own.
///
/// The URL is what lets the key loader consult the local identity pin, and
/// `trust_repo` is the deliberate waiver of it. Applied in one place so
/// every core open path gets both; caller-set flags such as
/// `skip_key_backfill` are preserved.
pub(crate) fn with_identity_context(opts: OpenOptions, req: &OpenRequest) -> OpenOptions {
    opts.with_repo_url(req.url.clone())
        .trust_repo(req.trust_repo)
}

/// Open a repository from config using the standard backend resolver.
///
/// The backend observes `cancel` in its retry waits.
pub fn open_repo(
    config: &VykarConfig,
    passphrase: Option<&str>,
    opts: OpenOptions,
    cancel: &CancelToken,
) -> Result<Repo> {
    let backend = storage::backend_from_config(
        &config
            .repository
            .storage_config(config.limits.connections)
            .with_cancel(cancel.clone()),
    )?;
    let backend = limits::wrap_storage_backend(backend, &config.limits);
    open_repo_on(backend, &open_request(config), passphrase, opts)
}

/// [`open_repo`] over a backend the caller built. Applies the same identity
/// context and pin check; no limits wrapper (the caller decides).
pub(crate) fn open_repo_on(
    backend: Box<dyn StorageBackend>,
    req: &OpenRequest,
    passphrase: Option<&str>,
    opts: OpenOptions,
) -> Result<Repo> {
    let opts = with_identity_context(opts, req);
    let repo = Repo::open(backend, passphrase, req.cache_dir.clone(), opts)
        .map_err(|e| enrich_repo_not_found(e, &req.url))?;
    verify_repo_identity(req, &repo)?;
    Ok(repo)
}

/// `Err(AppendOnlyServer { command })` when the repository's server
/// advertises append-only mode ([`vykar_storage::ServerOps::append_only`]).
/// Call before a command's first delete; it sends at most one `GET /health`.
pub(crate) fn refuse_on_append_only_server(
    storage: &dyn StorageBackend,
    command: &'static str,
) -> Result<()> {
    if storage.server_ops().is_some_and(|s| s.append_only()) {
        return Err(VykarError::AppendOnlyServer { command });
    }
    Ok(())
}
