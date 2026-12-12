//! S3 error responses: parsing the `<Error>` document, reading an error body,
//! and classifying a status and `<Code>` for the retry layer.

use std::borrow::Cow;

use serde::Deserialize;

use crate::retry::HttpRetryError;

/// Minimal view of an S3 `<Error>` document — only the `<Code>` is needed.
#[derive(Deserialize)]
struct S3ErrorDoc {
    #[serde(rename = "Code")]
    code: String,
}

/// Minimal view of a `CompleteMultipartUploadResult` — the merged object `<ETag>`
/// is the marker of a genuine success body.
#[derive(Deserialize)]
pub(super) struct CompleteResultDoc {
    #[serde(rename = "ETag")]
    pub(super) etag: Option<String>,
}

/// Extract the `<Code>` from an S3 error document (non-2xx or the 2xx-embedded
/// form). Returns an owned `String` so it does not borrow the consumed body.
pub(super) fn parse_s3_error_code(body: &str) -> Option<String> {
    quick_xml::de::from_str::<S3ErrorDoc>(body)
        .ok()
        .map(|e| e.code)
}

/// Read the body of an S3 error response and parse its `<Code>`.
///
/// The body is read like `Body::read_to_string` (ureq's 10 MB limit). A read
/// that fails with a transient I/O error (the connection cut mid-body) on a
/// 4xx other than 429 comes back as `BodyIo`, so the retry layer re-sends the
/// request: the cut body may have carried a retryable `<Code>` such as
/// `RequestTimeout` (HTTP 400), and an empty body would classify the 400 as
/// permanent. Any other read failure (and any failure on a status that is
/// retryable by itself, 429/5xx, or not an error) gives an empty body and no
/// code, so the status decides.
pub(super) fn read_error_body(
    resp: &mut http::Response<ureq::Body>,
    status: u16,
) -> std::result::Result<(String, Option<String>), HttpRetryError> {
    match resp.body_mut().read_to_string() {
        Ok(body) => {
            let code = parse_s3_error_code(&body);
            Ok((body, code))
        }
        Err(e) => {
            let e = e.into_io();
            if (400..500).contains(&status) && status != 429 && crate::retry::is_retryable_io(&e) {
                return Err(HttpRetryError::BodyIo(std::io::Error::new(
                    e.kind(),
                    format!("HTTP {status} error body cut off: {e}"),
                )));
            }
            tracing::debug!("S3 HTTP {status}: error body unreadable: {e}");
            Ok((String::new(), None))
        }
    }
}

/// S3 error `<Code>`s that should be retried (re-signed + re-sent) rather than
/// treated as permanent. Extensible. `RequestTimeout` is a *retryable* HTTP 400.
pub(super) fn is_retryable_s3_code(code: &str) -> bool {
    matches!(
        code,
        "InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout"
    )
}

/// Classify an S3 error response (status + parsed `<Code>`) for retry. Reads the
/// retryable-code allowlist first, then falls back to status. Produces a bare
/// detail message (no `S3 <op> <key>:` prefix — [`s3_error`](super::s3_error) adds that).
pub(super) fn classify_s3_error(status: u16, code: Option<&str>) -> HttpRetryError {
    let message = match code {
        Some(c) => format!("HTTP {status}: {c}"),
        None => format!("HTTP {status}"),
    };
    if code.is_some_and(is_retryable_s3_code) || status == 429 || status >= 500 {
        HttpRetryError::RetryableStatus { message }
    } else {
        HttpRetryError::Permanent(message)
    }
}

/// The longest error body a log line or error message shows, in bytes.
const SNIPPET_LEN: usize = 1024;

/// `body` cut to [`SNIPPET_LEN`] bytes at a char boundary, marked
/// `...(truncated)` when cut, for logs and error messages.
pub(super) fn body_snippet(body: &str) -> Cow<'_, str> {
    if body.len() > SNIPPET_LEN {
        Cow::Owned(format!(
            "{}...(truncated)",
            &body[..body.floor_char_boundary(SNIPPET_LEN)]
        ))
    } else {
        Cow::Borrowed(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_snippet_cuts_at_a_char_boundary() {
        let exact = "a".repeat(SNIPPET_LEN);
        assert!(matches!(body_snippet(&exact), Cow::Borrowed(s) if s == exact));

        let over = "a".repeat(SNIPPET_LEN + 1);
        assert_eq!(body_snippet(&over), format!("{exact}...(truncated)"));

        // A two-byte char straddling the limit is dropped whole.
        let head = "a".repeat(SNIPPET_LEN - 1);
        let straddling = format!("{head}\u{e9}!");
        assert_eq!(body_snippet(&straddling), format!("{head}...(truncated)"));
    }
}
