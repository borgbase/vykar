use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Failures that prevent the server from starting.
///
/// Deliberately separate from `ServerError`, which models per-request HTTP
/// responses (status mapping, body redaction) and has no meaning at startup.
#[derive(Debug)]
pub enum StartupError {
    /// The tokio runtime could not be built.
    Runtime(std::io::Error),
    /// `VYKAR_TOKEN` was unset or empty.
    MissingToken,
    /// The data directory could not be created.
    DataDir {
        path: String,
        source: std::io::Error,
    },
    /// The data directory contains top-level entries that are not part of a
    /// repository layout (see `state::unexpected_entries`).
    UnexpectedEntries {
        path: std::path::PathBuf,
        entries: Vec<String>,
    },
    /// SIGINT/SIGTERM handlers could not be installed. Treated as fatal: a
    /// partially registered set would leave one signal swallowed for the life
    /// of the process, since tokio never uninstalls a handler.
    Signals(std::io::Error),
    /// The listen address could not be bound.
    Bind {
        addr: String,
        source: std::io::Error,
    },
    /// The server stopped with an error while accepting connections.
    Serve(std::io::Error),
}

impl std::fmt::Display for StartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(e) => write!(f, "failed to build tokio runtime: {e}"),
            Self::MissingToken => write!(f, "VYKAR_TOKEN environment variable must be set"),
            Self::DataDir { path, source } => {
                write!(f, "cannot create data directory '{path}': {source}")
            }
            Self::UnexpectedEntries { path, entries } => write!(
                f,
                "data directory '{}' contains unexpected entries: {}\n\
                 The data directory must contain only repository files. \
                 Remove unrelated files or choose a different --data-dir.",
                path.display(),
                entries.join(", ")
            ),
            Self::Signals(e) => write!(f, "failed to install signal handlers: {e}"),
            Self::Bind { addr, source } => write!(f, "cannot bind to {addr}: {source}"),
            Self::Serve(e) => write!(f, "server failed: {e}"),
        }
    }
}

impl std::error::Error for StartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(e)
            | Self::Signals(e)
            | Self::DataDir { source: e, .. }
            | Self::Bind { source: e, .. }
            | Self::Serve(e) => Some(e),
            Self::MissingToken | Self::UnexpectedEntries { .. } => None,
        }
    }
}

/// Server error type that maps to HTTP status codes.
#[derive(Debug)]
pub(crate) enum ServerError {
    NotFound(String),
    Forbidden(String),
    PayloadTooLarge(String),
    BadRequest(String),
    Conflict(String),
    RangeNotSatisfiable(String),
    /// Transient refusal (503); clients retry.
    ServiceUnavailable(String),
    /// A conditional request's precondition does not hold (412): a
    /// `PUT` with `If-None-Match: *` on a key that exists.
    PreconditionFailed(String),
    /// The request is valid but this server cannot perform it (501).
    NotImplemented(String),
    Internal(String),
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(msg) => write!(f, "not found: {msg}"),
            Self::Forbidden(msg) => write!(f, "forbidden: {msg}"),
            Self::PayloadTooLarge(msg) => write!(f, "payload too large: {msg}"),
            Self::BadRequest(msg) => write!(f, "bad request: {msg}"),
            Self::Conflict(msg) => write!(f, "conflict: {msg}"),
            Self::RangeNotSatisfiable(msg) => write!(f, "range not satisfiable: {msg}"),
            Self::ServiceUnavailable(msg) => write!(f, "service unavailable: {msg}"),
            Self::PreconditionFailed(msg) => write!(f, "precondition failed: {msg}"),
            Self::NotImplemented(msg) => write!(f, "not implemented: {msg}"),
            Self::Internal(msg) => write!(f, "internal error: {msg}"),
        }
    }
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, msg.clone()),
            Self::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.clone()),
            Self::PayloadTooLarge(msg) => (StatusCode::PAYLOAD_TOO_LARGE, msg.clone()),
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg.clone()),
            Self::Conflict(msg) => (StatusCode::CONFLICT, msg.clone()),
            Self::RangeNotSatisfiable(msg) => (StatusCode::RANGE_NOT_SATISFIABLE, msg.clone()),
            Self::ServiceUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg.clone()),
            Self::PreconditionFailed(msg) => (StatusCode::PRECONDITION_FAILED, msg.clone()),
            Self::NotImplemented(msg) => (StatusCode::NOT_IMPLEMENTED, msg.clone()),
            Self::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg.clone()),
        };
        // Log the full message server-side. A failed precondition is a normal
        // outcome of put-if-absent, not a server problem.
        if matches!(self, Self::PreconditionFailed(_)) {
            tracing::debug!(status = %status, error = %message);
        } else {
            tracing::error!(status = %status, error = %message);
        }
        // Internal errors can carry server paths / io detail (e.g.
        // `From<io::Error>` and repack's path-bearing `format!` strings).
        // Return a generic body so nothing leaks to clients. Other variants are
        // server-composed and path-free, so their bodies are safe to return.
        let body = if matches!(self, Self::Internal(_)) {
            "internal server error".to_string()
        } else {
            message
        };
        (status, body).into_response()
    }
}

impl ServerError {
    /// The 400 for a key or path that does not resolve inside the data directory.
    pub(crate) fn invalid_path() -> Self {
        Self::BadRequest("invalid path".into())
    }
}

/// A `spawn_blocking` task that panicked or was cancelled.
impl From<tokio::task::JoinError> for ServerError {
    fn from(e: tokio::task::JoinError) -> Self {
        Self::Internal(e.to_string())
    }
}

impl From<std::io::Error> for ServerError {
    fn from(e: std::io::Error) -> Self {
        match e.kind() {
            std::io::ErrorKind::NotFound => Self::NotFound(e.to_string()),
            _ => Self::Internal(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn internal_error_body_is_redacted() {
        let resp = ServerError::Internal("/var/lib/secret".into()).into_response();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"internal server error");
    }

    #[tokio::test]
    async fn non_internal_error_body_preserved() {
        let resp = ServerError::BadRequest("bad key foo".into()).into_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"bad key foo");
    }

    #[test]
    fn precondition_failed_and_not_implemented_map_to_412_and_501() {
        let resp = ServerError::PreconditionFailed("object exists".into()).into_response();
        assert_eq!(resp.status(), StatusCode::PRECONDITION_FAILED);
        let resp = ServerError::NotImplemented("no".into()).into_response();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
    }

    #[test]
    fn range_not_satisfiable_maps_to_416() {
        let resp = ServerError::RangeNotSatisfiable("out of range".into()).into_response();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    }
}
