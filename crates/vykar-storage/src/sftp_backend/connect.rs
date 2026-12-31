//! Establishing an SSH + SFTP connection: host-key checks (TOFU), ssh-agent
//! and key-file authentication, and the SFTP session settings.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use russh::client;
use russh::keys::PublicKeyOrCertificate;
use russh::keys::known_hosts::{known_host_keys_path, learn_known_hosts_path};
use russh::keys::ssh_key;
use russh::keys::{PrivateKey, PrivateKeyWithHashAlg, load_secret_key};
use russh_sftp::client::{Config as SftpConfig, SftpSession};
use vykar_common::paths;
use vykar_types::error::{Result, VykarError};

use super::ops::{sftp_retry_error, ssh_retry_error};
use super::{
    CONNECT_TIMEOUT, DEFAULT_KEEPALIVE_INTERVAL, INACTIVITY_TIMEOUT, RetryError, RetryResult,
    SFTP_MAX_CONCURRENT_WRITES, SFTP_MAX_WRITE_PACKET_LEN, SftpBackend,
};

/// Parameters needed to (re-)establish an SFTP connection.
#[derive(Clone)]
pub(super) struct SftpConnectParams {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) user: String,
    pub(super) key_path: Option<PathBuf>,
    /// Public key read from `key_path`: sign with the agent, using this key only.
    pub(super) agent_key: Option<ssh_key::PublicKey>,
    /// Agent socket; `SSH_AUTH_SOCK` when unset.
    pub(super) agent_socket: Option<PathBuf>,
    pub(super) root: String,
    pub(super) known_hosts_path: PathBuf,
    pub(super) sftp_timeout_secs: u64,
}

/// SSH client handler that enforces known-host checks (TOFU).
pub(super) struct SshHandler {
    host: String,
    port: u16,
    known_hosts_path: PathBuf,
}

impl client::Handler for SshHandler {
    type Error = russh::Error;

    /// russh 0.63 widened this to `PublicKeyOrCertificate`. Host certificates
    /// are rejected rather than flattened with `.public_key()`: flattening
    /// would pin the certified host key without ever validating the signing
    /// CA, and vykar's TOFU learning path writes plain keys, so the pin would
    /// not mean what the trust model says it means. Failing loudly is the
    /// honest outcome until certificate support is designed deliberately.
    fn check_server_key(
        &mut self,
        server_public_key: &PublicKeyOrCertificate,
    ) -> impl std::future::Future<Output = std::result::Result<bool, Self::Error>> + Send {
        let server_public_key = match server_public_key {
            PublicKeyOrCertificate::PublicKey { key, .. } => key,
            PublicKeyOrCertificate::Certificate(_) => {
                tracing::error!(
                    host = %self.host,
                    port = self.port,
                    "server offered an SSH host certificate, which vykar does not support; \
                     expected a plain host key"
                );
                return std::future::ready(Ok(false));
            }
        };
        let result = match verify_or_learn_host_key(
            &self.host,
            self.port,
            &self.known_hosts_path,
            server_public_key,
        ) {
            Ok(HostKeyState::Matched) => Ok(true),
            Ok(HostKeyState::Learned) => {
                tracing::warn!(
                    host = %self.host,
                    port = self.port,
                    known_hosts = %self.known_hosts_path.display(),
                    "learned new SSH host key via TOFU"
                );
                Ok(true)
            }
            Err(e) => {
                tracing::error!(
                    host = %self.host,
                    port = self.port,
                    known_hosts = %self.known_hosts_path.display(),
                    "SSH host key verification failed: {e}"
                );
                Err(e)
            }
        };
        std::future::ready(result)
    }
}

/// Outcome of host key verification.
enum HostKeyState {
    Matched,
    Learned,
}

/// An active SSH + SFTP connection.
pub(super) struct SftpConn {
    pub(super) sftp: SftpSession,
    // Keep handle alive so the session isn't dropped.
    pub(super) _session: client::Handle<SshHandler>,
}

impl SftpBackend {
    /// Establish a new SSH + SFTP connection.
    pub(super) async fn connect(params: &SftpConnectParams) -> RetryResult<SftpConn> {
        let mut config = client::Config::default();
        config.inactivity_timeout = Some(INACTIVITY_TIMEOUT);
        config.keepalive_interval = Some(DEFAULT_KEEPALIVE_INTERVAL);
        config.nodelay = true;
        // Receive-side window and packet size: they bound downloads only.
        // Uploads are bounded by the window the server grants (OpenSSH: 2 MiB).
        config.window_size = 16 * 1024 * 1024;
        config.maximum_packet_size = 65535; // russh warns above this
        let config = Arc::new(config);
        let handler = SshHandler {
            host: params.host.clone(),
            port: params.port,
            known_hosts_path: params.known_hosts_path.clone(),
        };

        let addr = (params.host.as_str(), params.port);
        let mut session =
            tokio::time::timeout(CONNECT_TIMEOUT, client::connect(config, addr, handler))
                .await
                .map_err(|_| {
                    RetryError::transient(VykarError::Other(format!(
                        "SSH connect to {}:{} timed out after {}s",
                        params.host,
                        params.port,
                        CONNECT_TIMEOUT.as_secs()
                    )))
                })?
                .map_err(|e| ssh_retry_error("connect", &params.host, params.port, e))?;

        let hash_alg = session
            .best_supported_rsa_hash()
            .await
            .map_err(|e| ssh_retry_error("negotiate hash algorithm", &params.host, params.port, e))?
            .flatten();

        // Without an explicit private key, try ssh-agent first, as OpenSSH does.
        let agent_ok = (params.key_path.is_none() || params.agent_key.is_some())
            && tokio::time::timeout(
                CONNECT_TIMEOUT,
                auth_with_agent(&mut session, params, hash_alg),
            )
            .await
            .map_err(|_| {
                ssh_retry_error(
                    "agent authentication",
                    &params.host,
                    params.port,
                    russh::Error::ConnectionTimeout,
                )
            })??;

        if !agent_ok {
            if params.agent_key.is_some() {
                return Err(RetryError::permanent(VykarError::Other(format!(
                    "SSH agent has no accepted key matching sftp_key for user '{}' on {}:{}",
                    params.user, params.host, params.port
                ))));
            }
            let key_pair = load_key(&params.key_path)?;
            let auth_ok = session
                .authenticate_publickey(
                    &params.user,
                    PrivateKeyWithHashAlg::new(Arc::new(key_pair), hash_alg),
                )
                .await
                .map_err(|e| ssh_retry_error("authenticate", &params.host, params.port, e))?;

            if !auth_ok.success() {
                return Err(RetryError::permanent(VykarError::Other(format!(
                    "SSH public-key authentication failed for user '{}' on {}:{}",
                    params.user, params.host, params.port
                ))));
            }
        }

        // Open SFTP subsystem.
        let channel = session
            .channel_open_session()
            .await
            .map_err(|e| ssh_retry_error("open channel", &params.host, params.port, e))?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| ssh_retry_error("request sftp subsystem", &params.host, params.port, e))?;
        let sftp_cfg = sftp_session_config(params.sftp_timeout_secs);
        let sftp = SftpSession::new_with_config(channel.into_stream(), sftp_cfg)
            .await
            .map_err(|e| {
                sftp_retry_error(
                    "session init",
                    &format!("{}:{}", params.host, params.port),
                    e,
                )
            })?;

        Ok(SftpConn {
            sftp,
            _session: session,
        })
    }
}

/// Client settings for one SFTP session.
pub(super) fn sftp_session_config(request_timeout_secs: u64) -> SftpConfig {
    SftpConfig {
        request_timeout_secs,
        max_concurrent_writes: SFTP_MAX_CONCURRENT_WRITES,
        max_write_packet_len: SFTP_MAX_WRITE_PACKET_LEN,
        ..SftpConfig::default()
    }
}

pub(super) fn resolve_known_hosts_path(explicit: Option<&str>) -> Result<PathBuf> {
    if let Some(path) = explicit {
        return Ok(expand_tilde_path(path));
    }

    let home = paths::home_dir()
        .ok_or_else(|| VykarError::Other("cannot determine home directory".into()))?;

    #[cfg(target_os = "windows")]
    {
        Ok(home.join("ssh").join("known_hosts"))
    }

    #[cfg(not(target_os = "windows"))]
    {
        Ok(home.join(".ssh").join("known_hosts"))
    }
}

pub(super) fn expand_tilde_path(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = paths::home_dir()
    {
        return home;
    }

    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\"))
        && let Some(home) = paths::home_dir()
    {
        return home.join(rest);
    }

    PathBuf::from(raw)
}

fn ensure_known_hosts_file(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    if path.exists() {
        return Ok(());
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        match std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
        {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e),
        }
    }

    #[cfg(not(unix))]
    {
        match std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
        {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e),
        }
    }
}

fn verify_or_learn_host_key(
    host: &str,
    port: u16,
    known_hosts_path: &Path,
    server_public_key: &ssh_key::PublicKey,
) -> std::result::Result<HostKeyState, russh::Error> {
    ensure_known_hosts_file(known_hosts_path).map_err(russh::Error::IO)?;

    let known = known_host_keys_path(host, port, known_hosts_path)?;
    if known
        .iter()
        .any(|(_, existing_key)| existing_key == server_public_key)
    {
        return Ok(HostKeyState::Matched);
    }

    if known.is_empty() {
        learn_known_hosts_path(host, port, server_public_key, known_hosts_path)?;
        return Ok(HostKeyState::Learned);
    }

    Err(russh::Error::KeyChanged {
        line: known.first().expect("known is non-empty (checked above)").0,
    })
}

/// Offer each agent key (or only `params.agent_key`) until one is accepted.
/// Returns false when an optional agent is absent or the server accepts none of its keys.
pub(super) async fn auth_with_agent(
    session: &mut client::Handle<SshHandler>,
    params: &SftpConnectParams,
    hash_alg: Option<ssh_key::HashAlg>,
) -> RetryResult<bool> {
    use russh::AgentAuthError;
    use russh::keys::agent::AgentIdentity;

    let agent_error = |e| ssh_retry_error("agent authentication", &params.host, params.port, e);
    let mut agent = match connect_agent(params.agent_socket.as_deref()).await {
        Ok(agent) => agent,
        Err(e) if params.agent_key.is_some() => {
            return Err(RetryError::transient(VykarError::Other(format!(
                "SSH agent connection: {e}"
            ))));
        }
        Err(e) => {
            // A configured socket that does not work is worth a warning; a missing SSH_AUTH_SOCK is not.
            if let Some(path) = &params.agent_socket {
                tracing::warn!("ssh-agent {}: {e}", path.display());
            }
            return Ok(false);
        }
    };
    // A Windows agent found by probing default locations was not asked for, so a broken one
    // falls back to key files, as OpenSSH does; a configured agent that fails is retried.
    let discovered = cfg!(windows)
        && params.agent_socket.is_none()
        && std::env::var_os("SSH_AUTH_SOCK").is_none();
    let identities = match agent.request_identities().await {
        Ok(identities) => identities,
        Err(russh::keys::Error::IO(e)) if discovered && params.agent_key.is_none() => {
            tracing::warn!("ssh-agent: {e}; trying key files");
            return Ok(false);
        }
        Err(russh::keys::Error::IO(e)) => return Err(agent_error(russh::Error::IO(e))),
        Err(_) => return Ok(false),
    };
    for identity in identities {
        // Certificates would need authenticate_certificate_with; not supported yet.
        let AgentIdentity::PublicKey { key, .. } = identity else {
            continue;
        };
        if params
            .agent_key
            .as_ref()
            .is_some_and(|only| only.key_data() != key.key_data())
        {
            continue;
        }
        match session
            .authenticate_publickey_with(&params.user, key, hash_alg, &mut agent)
            .await
        {
            Ok(res) if res.success() => return Ok(true),
            // Typically MaxAuthTries: a retry would offer the same keys and fail the same way.
            Ok(_) if session.is_closed() => {
                return Err(RetryError::permanent(VykarError::Other(format!(
                    "SSH server {}:{} disconnected after rejecting an ssh-agent key \
                     (too many authentication attempts?); set sftp_key to the key to use",
                    params.host, params.port
                ))));
            }
            Ok(_) => {}
            Err(AgentAuthError::Send(_)) => return Err(agent_error(russh::Error::SendError)),
            Err(AgentAuthError::Key(russh::keys::Error::IO(e))) => {
                return Err(agent_error(russh::Error::IO(e)));
            }
            Err(e) => tracing::debug!("ssh-agent: sign: {e}"),
        }
    }
    Ok(false)
}

type DynAgentClient = russh::keys::agent::client::AgentClient<
    Box<dyn russh::keys::agent::client::AgentStream + Send + Unpin>,
>;

/// Connect to the agent at `socket` (a Unix socket or Windows named pipe), or the platform default.
pub(super) async fn connect_agent(
    socket: Option<&Path>,
) -> std::result::Result<DynAgentClient, russh::keys::Error> {
    use russh::keys::agent::client::AgentClient;

    #[cfg(unix)]
    let agent = match socket {
        Some(path) => AgentClient::connect_uds(path).await?.dynamic(),
        None => AgentClient::connect_env().await?.dynamic(),
    };
    #[cfg(windows)]
    let agent = match socket
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("SSH_AUTH_SOCK").map(PathBuf::from))
    {
        Some(pipe) => AgentClient::connect_named_pipe(pipe).await?.dynamic(),
        // Windows OpenSSH's agent pipe (also served by 1Password and Bitwarden), then Pageant.
        None => match AgentClient::connect_named_pipe(r"\\.\pipe\openssh-ssh-agent").await {
            Ok(agent) => agent.dynamic(),
            // connect_pageant succeeds without Pageant and the first request then fails with
            // "early eof", so check first and report no agent, letting the key files be tried.
            Err(_) if pageant_running().await => AgentClient::connect_pageant().await?.dynamic(),
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "no Windows OpenSSH agent or Pageant running",
                )
                .into());
            }
        },
    };
    Ok(agent)
}

/// Pageant listens on a window, a named pipe, or both.
#[cfg(windows)]
pub(super) async fn pageant_running() -> bool {
    pageant::wmmessage::is_pageant_running()
        || pageant::namedpipes::PageantStream::new().await.is_ok()
}

/// Load SSH private key, trying explicit path first, then default locations.
fn load_key(explicit: &Option<PathBuf>) -> RetryResult<PrivateKey> {
    if let Some(path) = explicit {
        return load_secret_key(path, None).map_err(|e| {
            RetryError::permanent(VykarError::Other(format!(
                "load SSH key {}: {e}",
                path.display()
            )))
        });
    }

    // Try default key locations.
    let home = paths::home_dir().ok_or_else(|| {
        RetryError::permanent(VykarError::Other("cannot determine home directory".into()))
    })?;
    let candidates = ["id_ed25519", "id_rsa", "id_ecdsa"];
    for name in &candidates {
        let path = home.join(".ssh").join(name);
        if path.exists() {
            match load_secret_key(&path, None) {
                Ok(key) => return Ok(key),
                Err(e) => {
                    tracing::debug!("skipping {}: {e}", path.display());
                }
            }
        }
    }

    Err(RetryError::permanent(VykarError::Other(
        "no SSH private key found; set sftp_key in config, place a key in ~/.ssh/, or load one into ssh-agent".into(),
    )))
}
