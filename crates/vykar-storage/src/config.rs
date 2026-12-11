//! Repository URL parsing and the configuration a storage backend is built from.

use serde::{Deserialize, Serialize};
use url::Url;

use vykar_types::cancel::CancelToken;
use vykar_types::error::{Result, VykarError};

#[cfg(feature = "backend-sftp")]
use crate::sftp_backend;
use crate::{StorageBackend, local_backend, rest_backend, s3_backend};

/// Parsed repository URL.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedUrl {
    /// Local filesystem path.
    Local { path: String },
    /// S3 or S3-compatible storage.
    S3 {
        bucket: String,
        root: String,
        /// Explicit endpoint URL derived from the repository URL.
        endpoint: String,
    },
    /// SFTP remote storage.
    Sftp {
        user: Option<String>,
        host: String,
        port: Option<u16>,
        path: String,
    },
    /// REST backend (HTTP/HTTPS).
    Rest { url: String },
}

/// Parse a repository URL into its components.
///
/// Supported formats:
/// - Bare path (`/backups/repo`, `./relative`, `relative`) -> `Local`
/// - `file:///backups/repo` -> `Local`
/// - `s3://endpoint[:port]/bucket/prefix` -> `S3` over HTTPS
/// - `s3+http://endpoint[:port]/bucket/prefix` -> `S3` over HTTP (unsafe; blocked by default)
/// - `sftp://[user@]host[:port]/path` -> `Sftp`
/// - `http(s)://...` -> `Rest`
///
/// # Errors
///
/// Returns an error when the URL is empty, has an unsupported scheme, or is
/// missing required scheme-specific parts.
pub fn parse_repo_url(raw: &str) -> Result<ParsedUrl> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(VykarError::Config(
            "repository URL must not be empty".into(),
        ));
    }

    // Bare path: starts with `/`, `./`, or `../`
    if trimmed.starts_with('/')
        || trimmed.starts_with("./")
        || trimmed.starts_with("../")
        || trimmed == "."
        || trimmed == ".."
    {
        return Ok(ParsedUrl::Local {
            path: trimmed.to_string(),
        });
    }

    // Bare relative paths (without ./) are local too.
    if !trimmed.contains("://") {
        return Ok(ParsedUrl::Local {
            path: trimmed.to_string(),
        });
    }

    // Try to parse as URL
    let url = Url::parse(trimmed)
        .map_err(|e| VykarError::Config(format!("invalid repository URL '{trimmed}': {e}")))?;

    match url.scheme() {
        "file" => {
            let path = url.path().to_string();
            if path.is_empty() {
                return Err(VykarError::Config("file:// URL has empty path".into()));
            }
            Ok(ParsedUrl::Local { path })
        }
        "s3" | "s3+https" => parse_s3_url(&url, "https"),
        "s3+http" => parse_s3_url(&url, "http"),
        "sftp" => parse_sftp_url(&url),
        "http" | "https" => Ok(ParsedUrl::Rest {
            url: trimmed.to_string(),
        }),
        other => Err(VykarError::UnsupportedBackend(format!(
            "unsupported URL scheme: '{other}'"
        ))),
    }
}

/// The URL text that `parse_repo_url` reads back as `parsed`.
///
/// `S3` is written as `s3://host[:port]/bucket[/root]` for an `https://`
/// endpoint and `s3+http://...` for an `http://` one; `Local` and `Rest`
/// are returned as they are; `Sftp` as `sftp://[user@]host[:port]path`.
///
/// # Errors
///
/// Returns an error when the result would not parse back to `parsed`: an
/// endpoint without `https://`/`http://` or with a path, a bucket with `/`,
/// characters the URL parser re-encodes or case-folds, leading or trailing
/// whitespace, a local path containing `://`. The message never contains the
/// URL, which could carry a token.
pub fn compose_repo_url(parsed: &ParsedUrl) -> Result<String> {
    let (kind, candidate) = match parsed {
        ParsedUrl::Local { path } => ("local", Some(path.clone())),
        ParsedUrl::Rest { url } => ("REST", Some(url.clone())),
        ParsedUrl::S3 {
            bucket,
            root,
            endpoint,
        } => {
            let split = endpoint
                .strip_prefix("https://")
                .map(|rest| ("s3", rest))
                .or_else(|| {
                    endpoint
                        .strip_prefix("http://")
                        .map(|rest| ("s3+http", rest))
                });
            let candidate = split
                .filter(|(_, host)| !host.is_empty() && !host.contains('/'))
                .map(|(scheme, host)| {
                    if root.is_empty() {
                        format!("{scheme}://{host}/{bucket}")
                    } else {
                        format!("{scheme}://{host}/{bucket}/{root}")
                    }
                });
            ("S3", candidate)
        }
        ParsedUrl::Sftp {
            user,
            host,
            port,
            path,
        } => {
            let user = user.as_ref().map(|u| format!("{u}@")).unwrap_or_default();
            let port = port.map(|p| format!(":{p}")).unwrap_or_default();
            ("SFTP", Some(format!("sftp://{user}{host}{port}{path}")))
        }
    };
    candidate
        .filter(|c| parse_repo_url(c).ok().as_ref() == Some(parsed))
        .ok_or_else(|| {
            VykarError::Config(format!(
                "this {kind} location cannot be written as a repository URL"
            ))
        })
}

/// Parse an S3 URL (`s3://` or `s3+http://`).
///
/// S3 URLs must always include an endpoint host and bucket path:
/// `s3://endpoint[:port]/bucket[/prefix]`.
fn parse_s3_url(url: &Url, endpoint_scheme: &str) -> Result<ParsedUrl> {
    let host = url
        .host_str()
        .ok_or_else(|| VykarError::Config("s3 URL is missing an endpoint host".into()))?;

    let port_suffix = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    let endpoint = format!("{endpoint_scheme}://{host}{port_suffix}");

    let path = url.path().trim_start_matches('/');
    let (bucket, root) = path.split_once('/').unwrap_or((path, ""));
    if bucket.is_empty() {
        return Err(VykarError::Config(
            "s3 URL must include a bucket in the path (expected s3://endpoint/bucket[/prefix])"
                .into(),
        ));
    }
    Ok(ParsedUrl::S3 {
        bucket: bucket.to_string(),
        root: root.to_string(),
        endpoint,
    })
}

/// Parse an `sftp://` URL.
fn parse_sftp_url(url: &Url) -> Result<ParsedUrl> {
    let host = url
        .host_str()
        .ok_or_else(|| VykarError::Config("sftp:// URL is missing a host".into()))?;

    let user = if url.username().is_empty() {
        None
    } else {
        Some(url.username().to_string())
    };

    let path = url.path().to_string();

    Ok(ParsedUrl::Sftp {
        user,
        host: host.to_string(),
        port: url.port(),
        path,
    })
}

pub(crate) fn enforce_secure_http(url: &str, allow_insecure_http: bool) -> Result<()> {
    let lowered = url.to_ascii_lowercase();
    if lowered.starts_with("http://") {
        if allow_insecure_http {
            tracing::warn!(
                "repository.url uses plaintext HTTP; repository.allow_insecure_http=true enables this unsafe mode"
            );
            return Ok(());
        }
        return Err(VykarError::Config(
            "repository.url uses insecure HTTP and is blocked by default. \
Use HTTPS, or set repository.allow_insecure_http: true to permit plaintext HTTP (unsafe)."
                .into(),
        ));
    }
    Ok(())
}

/// Whether the S3 backend offers put-if-absent (`If-None-Match: *` on
/// PutObject), the `s3_conditional_writes` repository setting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S3ConditionalWrites {
    /// Only on hosts of a tested or documented service in [`S3_SERVICES`](crate::S3_SERVICES)
    /// (today AWS: host under `amazonaws.com` or `amazonaws.com.cn`), and
    /// only once the sequential check passes. Every other endpoint: off.
    #[default]
    Auto,
    /// The user asserts the service honours the condition atomically. The
    /// sequential check still runs and refuses a service that ignores it.
    /// On a host of a known-bad service (IDrive e2) put-if-absent is refused
    /// without a request.
    On,
    /// Never offered.
    Off,
}

/// Configuration for constructing a storage backend.
///
/// This is a decoupled subset of the full repository config, containing
/// only the fields needed by storage backends.
#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub url: String,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub sftp_key: Option<String>,
    pub sftp_agent: Option<String>,
    pub sftp_known_hosts: Option<String>,
    pub max_connections: Option<usize>,
    pub sftp_timeout: Option<u64>,
    pub access_token: Option<String>,
    pub allow_insecure_http: bool,
    pub retry: RetryConfig,
    /// Use soft-delete for S3 Object Lock compatibility.
    pub s3_soft_delete: bool,
    /// Whether S3 offers put-if-absent; see [`S3ConditionalWrites`].
    pub s3_conditional_writes: S3ConditionalWrites,
    /// Cancels retry waits and abandons SFTP reads in flight. Once it is
    /// cancelled, a remote backend starts no new attempt of an operation and
    /// returns Interrupted. The first attempt of an operation still runs, so
    /// cleanup after a cancel (session removal, the legacy lock key's release)
    /// is attempted.
    /// Requests that change storage are never abandoned in flight. Use
    /// CancelToken::new() for a backend that nothing cancels. The local
    /// backend ignores it.
    pub cancel: CancelToken,
}

impl StorageConfig {
    /// This config with [`StorageConfig::cancel`] replaced by `cancel`.
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }
}

/// Retry configuration for remote storage backends (S3, SFTP, REST).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// Maximum number of retry attempts (0 = no retries).
    #[serde(default = "RetryConfig::default_max_retries")]
    pub max_retries: usize,
    /// Initial delay between retries in milliseconds.
    #[serde(default = "RetryConfig::default_retry_delay_ms")]
    pub retry_delay_ms: u64,
    /// Maximum delay between retries in milliseconds.
    #[serde(default = "RetryConfig::default_retry_max_delay_ms")]
    pub retry_max_delay_ms: u64,
}

impl RetryConfig {
    fn default_max_retries() -> usize {
        5
    }
    fn default_retry_delay_ms() -> u64 {
        1500
    }
    fn default_retry_max_delay_ms() -> u64 {
        60_000
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: Self::default_max_retries(),
            retry_delay_ms: Self::default_retry_delay_ms(),
            retry_max_delay_ms: Self::default_retry_max_delay_ms(),
        }
    }
}

/// Build a storage backend from a `StorageConfig`.
///
/// # Errors
///
/// Returns an error when the repository URL is invalid, insecure HTTP is not
/// explicitly allowed, or backend initialization fails.
pub fn backend_from_config(cfg: &StorageConfig) -> Result<Box<dyn StorageBackend>> {
    let parsed = parse_repo_url(&cfg.url)?;

    if let ParsedUrl::Rest { url } = &parsed {
        enforce_secure_http(url, cfg.allow_insecure_http)?;
    }

    if let ParsedUrl::S3 { endpoint, .. } = &parsed {
        enforce_secure_http(endpoint, cfg.allow_insecure_http)?;
    }

    match parsed {
        ParsedUrl::Local { path } => Ok(Box::new(
            local_backend::LocalBackend::new(&path)?.with_max_connections(cfg.max_connections),
        )),
        ParsedUrl::S3 {
            bucket,
            root,
            endpoint,
        } => {
            let region = cfg.region.as_deref().unwrap_or("us-east-1");

            let access_key_id = cfg.access_key_id.as_deref().ok_or_else(|| {
                VykarError::Config("S3 requires access_key_id in repository config".into())
            })?;
            let secret_access_key = cfg.secret_access_key.as_deref().ok_or_else(|| {
                VykarError::Config("S3 requires secret_access_key in repository config".into())
            })?;

            Ok(Box::new(
                s3_backend::S3Backend::new(
                    &bucket,
                    region,
                    &root,
                    &endpoint,
                    access_key_id,
                    secret_access_key,
                    cfg.retry,
                    cfg.s3_soft_delete,
                    cfg.max_connections,
                )?
                .with_cancel(cfg.cancel.clone())
                .with_conditional_writes(cfg.s3_conditional_writes),
            ))
        }
        #[cfg(feature = "backend-sftp")]
        ParsedUrl::Sftp {
            user,
            host,
            port,
            path,
        } => Ok(Box::new(
            sftp_backend::SftpBackend::new(
                &host,
                user.as_deref(),
                port,
                &path,
                cfg.sftp_key.as_deref(),
                cfg.sftp_agent.as_deref(),
                cfg.sftp_known_hosts.as_deref(),
                cfg.max_connections,
                cfg.sftp_timeout,
                cfg.retry,
            )?
            .with_cancel(cfg.cancel.clone()),
        )),
        #[cfg(not(feature = "backend-sftp"))]
        ParsedUrl::Sftp { .. } => Err(VykarError::UnsupportedBackend(
            "sftp (compile with feature 'backend-sftp')".into(),
        )),
        ParsedUrl::Rest { url } => {
            let token = cfg.access_token.as_deref();
            Ok(Box::new(
                rest_backend::RestBackend::new(&url, token, cfg.retry, cfg.max_connections)?
                    .with_cancel(cfg.cancel.clone()),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BackendProfile;

    /// Remote request `(c * 3).min(24)`, restore `(c * 3).min(8).max(c)`; local
    /// request `c.min(8)`, restore `c`; transfer width `c` everywhere.
    #[test]
    fn profile_widths_by_backend() {
        let tmp = tempfile::tempdir().unwrap();
        let local_url = tmp.path().to_str().unwrap().to_string();
        for c in 1..=16usize {
            let mut local = test_config(&local_url);
            local.max_connections = Some(c);
            assert_eq!(
                backend_from_config(&local).unwrap().profile(),
                BackendProfile {
                    local: true,
                    staged_put: true,
                    request_width: c.min(8),
                    transfer_width: c,
                    restore_width: c,
                },
                "local c={c}"
            );

            let remote = BackendProfile {
                local: false,
                staged_put: false,
                request_width: (c * 3).min(24),
                transfer_width: c,
                restore_width: (c * 3).min(8).max(c),
            };
            let mut rest = test_config("https://backup.example.com/repo");
            rest.max_connections = Some(c);
            assert_eq!(
                backend_from_config(&rest).unwrap().profile(),
                remote,
                "rest c={c}"
            );
            if c == 2 {
                assert_eq!(remote.restore_width, 6, "default: six restore readers");
            }

            let mut s3 = test_config("s3://s3.example.com/my-bucket/vykar");
            s3.access_key_id = Some("test-key".into());
            s3.secret_access_key = Some("test-secret".into());
            s3.max_connections = Some(c);
            assert_eq!(
                backend_from_config(&s3).unwrap().profile(),
                remote,
                "s3 c={c}"
            );
        }
    }

    #[test]
    fn test_bare_absolute_path() {
        let parsed = parse_repo_url("/backups/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Local {
                path: "/backups/repo".into()
            }
        );
    }

    #[test]
    fn test_bare_relative_path() {
        let parsed = parse_repo_url("./my-repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Local {
                path: "./my-repo".into()
            }
        );
    }

    #[test]
    fn test_bare_relative_path_without_dot_prefix() {
        let parsed = parse_repo_url("my-repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Local {
                path: "my-repo".into()
            }
        );
    }

    #[test]
    fn test_file_url() {
        let parsed = parse_repo_url("file:///backups/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Local {
                path: "/backups/repo".into()
            }
        );
    }

    #[test]
    fn test_s3_bucket_only() {
        let err = parse_repo_url("s3://my-bucket").unwrap_err();
        assert!(err.to_string().contains("must include a bucket"));
    }

    #[test]
    fn test_s3_bucket_with_prefix() {
        let parsed = parse_repo_url("s3://s3.us-east-1.amazonaws.com/my-bucket/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::S3 {
                bucket: "my-bucket".into(),
                root: "vykar".into(),
                endpoint: "https://s3.us-east-1.amazonaws.com".into(),
            }
        );
    }

    #[test]
    fn test_s3_bucket_with_nested_prefix() {
        let parsed =
            parse_repo_url("s3://s3.us-east-1.amazonaws.com/my-bucket/backups/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::S3 {
                bucket: "my-bucket".into(),
                root: "backups/vykar".into(),
                endpoint: "https://s3.us-east-1.amazonaws.com".into(),
            }
        );
    }

    #[test]
    fn test_s3_custom_endpoint_with_port() {
        let parsed = parse_repo_url("s3://minio.local:9000/my-bucket/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::S3 {
                bucket: "my-bucket".into(),
                root: "vykar".into(),
                endpoint: "https://minio.local:9000".into(),
            }
        );
    }

    #[test]
    fn test_s3_custom_endpoint_with_dot() {
        let parsed = parse_repo_url("s3://s3.example.com/my-bucket/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::S3 {
                bucket: "my-bucket".into(),
                root: "vykar".into(),
                endpoint: "https://s3.example.com".into(),
            }
        );
    }

    #[test]
    fn test_s3_custom_endpoint_missing_bucket() {
        let err = parse_repo_url("s3://minio.local:9000").unwrap_err();
        assert!(err.to_string().contains("must include a bucket"));
    }

    #[test]
    fn test_s3_http_endpoint_scheme() {
        let parsed = parse_repo_url("s3+http://minio.local:9000/my-bucket/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::S3 {
                bucket: "my-bucket".into(),
                root: "vykar".into(),
                endpoint: "http://minio.local:9000".into(),
            }
        );
    }

    #[test]
    fn test_sftp_basic() {
        let parsed = parse_repo_url("sftp://nas.local/backups/vykar").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Sftp {
                user: None,
                host: "nas.local".into(),
                port: None,
                path: "/backups/vykar".into(),
            }
        );
    }

    #[test]
    fn test_sftp_with_user() {
        let parsed = parse_repo_url("sftp://backup@nas.local/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Sftp {
                user: Some("backup".into()),
                host: "nas.local".into(),
                port: None,
                path: "/repo".into(),
            }
        );
    }

    #[test]
    fn test_sftp_with_user_and_port() {
        let parsed = parse_repo_url("sftp://backup@nas.local:2222/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Sftp {
                user: Some("backup".into()),
                host: "nas.local".into(),
                port: Some(2222),
                path: "/repo".into(),
            }
        );
    }

    /// A URL cannot carry a path relative to the login directory: the dot
    /// segment is dropped (why the probe has `--relative-root`).
    #[test]
    fn test_sftp_dot_segment_becomes_absolute() {
        let parsed = parse_repo_url("sftp://backup@nas.local/./repo").unwrap();
        assert!(
            matches!(&parsed, ParsedUrl::Sftp { path, .. } if path == "/repo"),
            "{parsed:?}"
        );
    }

    #[test]
    fn test_https_rest() {
        let parsed = parse_repo_url("https://backup.example.com/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Rest {
                url: "https://backup.example.com/repo".into(),
            }
        );
    }

    #[test]
    fn test_http_rest() {
        let parsed = parse_repo_url("http://localhost:8080/repo").unwrap();
        assert_eq!(
            parsed,
            ParsedUrl::Rest {
                url: "http://localhost:8080/repo".into(),
            }
        );
    }

    #[test]
    fn test_unsupported_scheme() {
        let err = parse_repo_url("ftp://host/path").unwrap_err();
        assert!(err.to_string().contains("unsupported URL scheme"));
    }

    #[test]
    fn test_invalid_url() {
        let err = parse_repo_url("http://[::1").unwrap_err();
        assert!(err.to_string().contains("invalid repository URL"));
    }

    #[test]
    fn test_empty_url_rejected() {
        let err = parse_repo_url("   ").unwrap_err();
        assert!(err.to_string().contains("must not be empty"));
    }

    fn test_config(url: &str) -> StorageConfig {
        StorageConfig {
            url: url.to_string(),
            region: None,
            access_key_id: None,
            secret_access_key: None,
            sftp_key: None,
            sftp_agent: None,
            sftp_known_hosts: None,
            max_connections: None,
            sftp_timeout: None,
            access_token: None,
            allow_insecure_http: false,
            retry: RetryConfig::default(),
            s3_soft_delete: false,
            s3_conditional_writes: S3ConditionalWrites::Auto,
            cancel: CancelToken::new(),
        }
    }

    #[test]
    fn test_backend_rejects_http_rest_by_default() {
        let cfg = test_config("http://localhost:8080/repo");
        let err = match backend_from_config(&cfg) {
            Ok(_) => panic!("expected HTTP REST URL to be rejected"),
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(msg.contains("repository.url"));
        assert!(msg.contains("repository.allow_insecure_http: true"));
    }

    #[test]
    fn test_backend_rejects_http_s3_endpoint_by_default() {
        let mut cfg = test_config("s3+http://minio.local:9000/my-bucket/vykar");
        cfg.access_key_id = Some("test-key".into());
        cfg.secret_access_key = Some("test-secret".into());
        let err = match backend_from_config(&cfg) {
            Ok(_) => panic!("expected HTTP S3 endpoint to be rejected"),
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(msg.contains("repository.url"));
        assert!(msg.contains("repository.allow_insecure_http: true"));
    }

    #[test]
    fn test_backend_allows_http_rest_when_opted_in() {
        let mut cfg = test_config("http://localhost:8080/repo");
        cfg.allow_insecure_http = true;
        let backend = backend_from_config(&cfg);
        assert!(
            backend.is_ok(),
            "expected HTTP REST URL to be allowed when opted in"
        );
    }

    #[test]
    fn test_backend_allows_http_s3_endpoint_when_opted_in() {
        let mut cfg = test_config("s3+http://minio.local:9000/my-bucket/vykar");
        cfg.allow_insecure_http = true;
        cfg.access_key_id = Some("test-key".into());
        cfg.secret_access_key = Some("test-secret".into());
        let backend = backend_from_config(&cfg);
        assert!(
            backend.is_ok(),
            "expected HTTP S3 endpoint to be allowed when opted in"
        );
    }

    #[test]
    fn default_retry_reaches_one_minute_average_window() {
        let cfg = RetryConfig::default();
        assert_eq!(cfg.max_retries, 5);
        let mut delay = cfg.retry_delay_ms;
        let mut base: u64 = 0;
        let mut avg_x2: u64 = 0;
        for _ in 0..cfg.max_retries {
            base += delay;
            avg_x2 += delay * 3;
            delay = (delay * 2).min(cfg.retry_max_delay_ms);
        }
        let avg_ms = avg_x2 / 2;
        assert!(
            base >= 45_000,
            "default backoff base should span >=45s, got {base}ms"
        );
        assert!(
            (55_000..=85_000).contains(&avg_ms),
            "expected avg cumulative backoff near 1 minute, got {avg_ms}ms"
        );
    }

    fn s3(endpoint: &str, bucket: &str, root: &str) -> ParsedUrl {
        ParsedUrl::S3 {
            bucket: bucket.into(),
            root: root.into(),
            endpoint: endpoint.into(),
        }
    }

    #[test]
    fn compose_repo_url_round_trips() {
        let cases = vec![
            s3("https://s3.example.com", "b", "r"),
            s3("http://minio.local", "b", "r"),
            s3("https://minio.local:9000", "b", "nested/deeper/root"),
            s3("https://s3.example.com", "b", ""),
            s3("https://[::1]:9000", "b", "r"),
            s3("https://Example.COM:9000", "Bucket", "r"),
            ParsedUrl::Local {
                path: "/backups/repo".into(),
            },
            ParsedUrl::Local {
                path: "relative/repo".into(),
            },
            ParsedUrl::Local { path: "./x".into() },
            ParsedUrl::Local {
                path: r"C:\Users\me".into(),
            },
            ParsedUrl::Rest {
                url: "https://backup.example.com/repo".into(),
            },
            ParsedUrl::Rest {
                url: "http://localhost:8080/repo".into(),
            },
            ParsedUrl::Sftp {
                user: None,
                host: "nas.local".into(),
                port: None,
                path: "/backups/vykar".into(),
            },
            ParsedUrl::Sftp {
                user: Some("backup".into()),
                host: "nas.local".into(),
                port: Some(2222),
                path: "/repo".into(),
            },
        ];
        for parsed in cases {
            let url = compose_repo_url(&parsed).unwrap();
            assert_eq!(parse_repo_url(&url).unwrap(), parsed, "{url}");
        }
    }

    #[test]
    fn compose_repo_url_inverts_canonical_parse() {
        for url in [
            "/backups/repo",
            "./my-repo",
            "my-repo",
            "s3://s3.us-east-1.amazonaws.com/my-bucket/vykar",
            "s3://s3.us-east-1.amazonaws.com/my-bucket/backups/vykar",
            "s3://minio.local:9000/my-bucket/vykar",
            "s3://s3.example.com/my-bucket/vykar",
            "s3+http://minio.local:9000/my-bucket/vykar",
            "sftp://nas.local/backups/vykar",
            "sftp://backup@nas.local/repo",
            "sftp://backup@nas.local:2222/repo",
            "https://backup.example.com/repo",
            "http://localhost:8080/repo",
        ] {
            let parsed = parse_repo_url(url).unwrap();
            assert_eq!(compose_repo_url(&parsed).unwrap(), url);
        }
    }

    #[test]
    fn compose_repo_url_refuses_what_does_not_round_trip() {
        let cases = vec![
            s3("s3.example.com", "b", "r"),
            s3("https://s3.example.com/", "b", "r"),
            s3("https://s3.example.com", "a/b", "r"),
            s3("https://s3.example.com", "b", "has space"),
            ParsedUrl::Local { path: " x".into() },
            ParsedUrl::Local {
                path: "a://secret-token@b".into(),
            },
        ];
        for parsed in cases {
            let err = compose_repo_url(&parsed).unwrap_err().to_string();
            assert!(
                err.contains("cannot be written as a repository URL"),
                "{err}"
            );
            assert!(
                !err.contains("secret-token") && !err.contains("example.com"),
                "{err}"
            );
        }
    }
}
