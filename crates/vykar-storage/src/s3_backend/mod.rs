use std::io::Read;
use std::time::Duration;

use percent_encoding::percent_decode_str;
use rusty_s3::actions::{ListObjectsV2, S3Action};
use rusty_s3::{Bucket, Credentials, UrlStyle};

use crate::RetryConfig;
use crate::retry::HttpRetryError;
use vykar_types::cancel::CancelToken;
use vykar_types::error::{Result, VykarError};

use crate::conditional::Verifier;
use crate::{
    BatchDelete, BatchDeleteScope, ConditionalWrite, ListedObject, S3ConditionalWrites,
    StorageBackend,
};
use conditional::{OCTET_STREAM, prepare_put};

mod batch_delete;
mod checksum;
pub(crate) mod conditional;
mod error;
mod multipart;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod probe;
pub mod services;

/// Duration for presigned URL validity.
const PRESIGN_DURATION: Duration = Duration::from_secs(3600);

pub struct S3Backend {
    bucket: Bucket,
    credentials: Credentials,
    agent: ureq::Agent,
    retry: RetryConfig,
    /// See [`crate::StorageConfig::cancel`].
    cancel: CancelToken,
    /// Prefix (root path) prepended to all keys.
    root: String,
    /// When true, `delete()` overwrites with a zero-byte tombstone instead of
    /// issuing a real DELETE. For S3 Object Lock compatibility.
    soft_delete: bool,
    /// Backend-wide bound on concurrent multipart part PUTs.
    part_slots: multipart::PartSlots,
    /// Set by the first completed multipart upload. Until then `put_pack`
    /// keeps a pack's buffer through its completion, so a store that accepts
    /// parts but refuses completions still gets the second attempt.
    multipart_proven: std::sync::atomic::AtomicBool,
    /// Multipart part checksum mode; see checksum.rs.
    part_checksum: checksum::ChecksumState,
    /// Set once the endpoint answers DeleteObjects with NotImplemented; from
    /// then on `batch_delete()` is None, and a `delete_keys` already in hand
    /// deletes key by key.
    batch_delete_unsupported: std::sync::atomic::AtomicBool,
    request_width: usize,
    transfer_width: usize,
    restore_width: usize,
    /// `s3_conditional_writes`; see [`Self::with_conditional_writes`].
    conditional_mode: S3ConditionalWrites,
    /// The known service the endpoint's host belongs to (what `auto`
    /// trusts, and what is refused whatever the mode).
    service: Option<&'static services::S3Service>,
    /// Cache of the put-if-absent check.
    cond: Verifier,
}

#[allow(clippy::result_large_err)]
impl S3Backend {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        bucket_name: &str,
        region: &str,
        root: &str,
        endpoint: &str,
        access_key_id: &str,
        secret_access_key: &str,
        retry: RetryConfig,
        soft_delete: bool,
        max_connections: Option<usize>,
    ) -> Result<Self> {
        let base_url = endpoint.parse().map_err(|e| {
            VykarError::Config(format!("invalid S3 endpoint URL '{endpoint}': {e}"))
        })?;

        // Endpoint is always explicit in repository URL; use path-style addressing.
        let url_style = UrlStyle::Path;

        let bucket = Bucket::new(
            base_url,
            url_style,
            bucket_name.to_string(),
            region.to_string(),
        )
        .map_err(|e| VykarError::Config(format!("failed to create S3 bucket handle: {e}")))?;

        let credentials = Credentials::new(access_key_id, secret_access_key);

        let part_concurrency =
            crate::http_util::part_concurrency(multipart::PART_CONCURRENCY_ENV, max_connections);
        // Keep every part stream pooled plus a few for control requests
        // (create/complete, locks, index), so a part never pays a fresh
        // connection (cold congestion window, TLS handshake).
        let pool = crate::http_util::http_idle_pool_size(max_connections).max(part_concurrency + 4);
        let agent = crate::http_util::build_agent(&crate::http_util::HttpTimeouts::default(), pool);

        // Normalize root: strip leading/trailing slashes, ensure trailing slash if non-empty.
        let root = root.trim_matches('/').to_string();

        Ok(Self {
            bucket,
            credentials,
            agent,
            retry,
            cancel: CancelToken::new(),
            root,
            soft_delete,
            part_slots: multipart::PartSlots::new(part_concurrency),
            multipart_proven: std::sync::atomic::AtomicBool::new(false),
            part_checksum: checksum::ChecksumState::new(checksum::forced_md5(
                std::env::var(checksum::PART_CHECKSUM_ENV).ok().as_deref(),
            )),
            batch_delete_unsupported: std::sync::atomic::AtomicBool::new(false),
            request_width: crate::remote_request_width(max_connections),
            transfer_width: crate::transfer_width(max_connections),
            restore_width: crate::remote_restore_width(max_connections),
            conditional_mode: S3ConditionalWrites::Auto,
            service: services::s3_service_of(endpoint),
            cond: Verifier::new(),
        })
    }

    /// Whether `conditional()` offers put-if-absent: `Auto` (the default)
    /// only on hosts of a tested or documented service in
    /// [`S3_SERVICES`](services::S3_SERVICES) (AWS S3, Cloudflare R2, Scaleway,
    /// OVHcloud), `On` on any endpoint
    /// except a known-bad one (its check answers `Unsupported` without a
    /// request), `Off` never. The check on first use still runs in every
    /// mode that offers it.
    #[must_use]
    pub fn with_conditional_writes(mut self, mode: S3ConditionalWrites) -> Self {
        self.conditional_mode = mode;
        self
    }

    /// Observe `cancel` in retry waits; see [`crate::StorageConfig::cancel`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// Prepend the root prefix to a key.
    fn full_key(&self, key: &str) -> String {
        if self.root.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.root, key)
        }
    }

    /// Unified retry wrapper for HTTP calls with response handling.
    fn retry_call<T>(
        &self,
        op_name: &str,
        f: impl Fn() -> std::result::Result<http::Response<ureq::Body>, ureq::Error>,
        handle_response: impl Fn(http::Response<ureq::Body>) -> std::result::Result<T, HttpRetryError>,
    ) -> std::result::Result<T, HttpRetryError> {
        crate::retry::retry_http(&self.retry, &self.cancel, op_name, "S3", f, handle_response)
    }
}

/// Check an HTTP response status for S3 operations, reading the error body for
/// diagnostics on 4xx/5xx responses.
///
/// Returns `Ok(())` for success status codes (< 400). For error statuses,
/// reads the S3 XML error body and classifies for retry: an S3 `<Code>` that
/// [`error::is_retryable_s3_code`] accepts is retryable whatever the
/// status (S3 answers a stalled upload with `400 RequestTimeout`); otherwise
/// the status decides ([`crate::retry::classify_status`]: 429 and 5xx retry).
/// A 4xx whose body read is cut off is retried as `BodyIo`
/// ([`error::read_error_body`]).
fn s3_check_status(
    resp: &mut http::Response<ureq::Body>,
    op: &str,
    key: &str,
) -> std::result::Result<(), HttpRetryError> {
    let status = resp.status().as_u16();
    if status < 400 {
        return Ok(());
    }
    // Read error body for diagnostics — S3 returns XML with error details.
    // A body cut mid-read on a 4xx is retried (see read_error_body).
    let (body, code) = error::read_error_body(resp, status)?;
    let display_body = error::body_snippet(&body);
    tracing::debug!("S3 {op} {key}: HTTP {status}: {display_body}");
    let message = format!("HTTP {status}: {display_body}");
    // Parsed from the full body: a display-truncated one is not valid XML.
    if code.is_some_and(|c| error::is_retryable_s3_code(&c)) {
        return Err(HttpRetryError::RetryableStatus { message });
    }
    crate::retry::classify_status(status, message)
}

/// Whether a HEAD response says the key is absent. A key whose current
/// version is a delete marker gets 404 with `x-amz-delete-marker: true` on
/// AWS; iDrive e2 sends 405 with that header instead. A 405 without it stays
/// an error.
fn head_says_absent(resp: &http::Response<ureq::Body>) -> bool {
    match resp.status().as_u16() {
        404 => true,
        405 => resp
            .headers()
            .get("x-amz-delete-marker")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
        _ => false,
    }
}

/// Convert an [`HttpRetryError`] into a `VykarError` for S3 operations.
///
/// When a PUT exhausts its retries with a connection-close transport error
/// (broken pipe / connection reset / aborted), append a cautiously-worded hint
/// listing candidate causes. ureq does not expose which request phase produced
/// the I/O error, so the wording does not claim it was the body write — only
/// that the connection closed during the PUT. The cause is genuinely
/// undetermined (write-scoped credentials, storage cap/account restriction,
/// provider per-connection limit, or network middleware), so the hint must not
/// assert that credentials or quota are fine — successful reads do not rule out
/// a write-scoped permission or quota cause.
fn s3_error(op: &str, key: &str, err: HttpRetryError) -> VykarError {
    if matches!(err, HttpRetryError::Interrupted) {
        return VykarError::Interrupted;
    }
    let mut msg = format!("S3 {op} {key}: {err}");
    if op == "PUT"
        && matches!(
            err.transport_io_kind(),
            Some(
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            )
        )
    {
        msg.push_str(
            " — The connection was closed during the PUT request. Possible causes: \
             bucket permissions or a read/write-scoped key; a storage cap or account \
             restriction; a provider per-connection/upload limit; or network middleware \
             (proxy/firewall/ISP/MTU) resetting the connection.",
        );
        // Pack uploads are the large, long-lived transfers most exposed to a
        // mid-transfer reset; other PUTs (locks, index, snapshots, sessions)
        // are small, so omit the upload-specific clause for them.
        if key.starts_with("packs/") {
            msg.push_str(" Large pack uploads are most exposed to mid-transfer resets.");
        }
    }
    VykarError::Other(msg)
}

#[allow(clippy::result_large_err)]
impl StorageBackend for S3Backend {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let full_key = self.full_key(key);
        let url = self
            .bucket
            .get_object(Some(&self.credentials), &full_key)
            .sign(PRESIGN_DURATION);

        let soft_delete = self.soft_delete;
        self.retry_call(
            &format!("GET {key}"),
            || self.agent.get(url.as_str()).call(),
            |mut resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(None);
                }
                s3_check_status(&mut resp, "GET", key)?;
                let mut buf = Vec::new();
                resp.body_mut()
                    .as_reader()
                    .read_to_end(&mut buf)
                    .map_err(HttpRetryError::BodyIo)?;
                // Treat zero-byte objects as tombstones (soft-deleted).
                if soft_delete && buf.is_empty() {
                    return Ok(None);
                }
                Ok(Some(buf))
            },
        )
        .map_err(|e| s3_error("GET", key, e))
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.put_bytes(key, data)
    }

    /// Like `put`, except that once a completion has succeeded on this
    /// backend, a multipart pack releases its buffer before the completion
    /// request (see `put_multipart_owned`). A key outside `packs/` takes the
    /// plain `put` path: only a content-addressed key reconciles by size.
    ///
    /// Acquire pairs with the Release store in `record_completion`: a CRC32-mode
    /// success records `crc32_proven` first, so a pack that sees the backend
    /// proven never makes the first CRC32-mode completion without its buffer.
    fn put_pack(&self, key: &str, data: crate::PackData) -> Result<()> {
        if key.starts_with("packs/")
            && data.len() > multipart::MULTIPART_THRESHOLD
            && self
                .multipart_proven
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return self.put_multipart_owned(&self.full_key(key), key, data);
        }
        self.put_bytes(key, data.as_slice())
    }

    fn delete(&self, key: &str) -> Result<()> {
        if self.soft_delete {
            // Overwrite with a zero-byte tombstone instead of deleting.
            // With S3 Object Lock + versioning, the previous version is
            // preserved for the configured retention period.
            return self.put_bytes(key, &[]);
        }
        let full_key = self.full_key(key);
        let url = self
            .bucket
            .delete_object(Some(&self.credentials), &full_key)
            .sign(PRESIGN_DURATION);

        self.retry_call(
            &format!("DELETE {key}"),
            || self.agent.delete(url.as_str()).call(),
            |mut resp| s3_check_status(&mut resp, "DELETE", key),
        )
        .map_err(|e| s3_error("DELETE", key, e))?;
        Ok(())
    }

    fn exists(&self, key: &str) -> Result<bool> {
        let full_key = self.full_key(key);
        let url = self
            .bucket
            .head_object(Some(&self.credentials), &full_key)
            .sign(PRESIGN_DURATION);

        let soft_delete = self.soft_delete;
        self.retry_call(
            &format!("HEAD {key}"),
            || self.agent.head(url.as_str()).call(),
            |mut resp| {
                if head_says_absent(&resp) {
                    return Ok(false);
                }
                s3_check_status(&mut resp, "HEAD", key)?;
                if soft_delete {
                    let len = crate::http_util::content_length(resp.headers())
                        .map_err(HttpRetryError::Permanent)?;
                    Ok(len > 0)
                } else {
                    Ok(true)
                }
            },
        )
        .map_err(|e| s3_error("HEAD", key, e))
    }

    fn size(&self, key: &str) -> Result<Option<u64>> {
        let full_key = self.full_key(key);
        let url = self
            .bucket
            .head_object(Some(&self.credentials), &full_key)
            .sign(PRESIGN_DURATION);

        let soft_delete = self.soft_delete;
        self.retry_call(
            &format!("HEAD {key}"),
            || self.agent.head(url.as_str()).call(),
            |mut resp| {
                if head_says_absent(&resp) {
                    return Ok(None);
                }
                s3_check_status(&mut resp, "HEAD", key)?;
                let len = crate::http_util::content_length(resp.headers())
                    .map_err(HttpRetryError::Permanent)?;
                // Treat zero-byte objects as tombstones (soft-deleted).
                if soft_delete && len == 0 {
                    return Ok(None);
                }
                Ok(Some(len))
            },
        )
        .map_err(|e| s3_error("HEAD", key, e))
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .list_sized(prefix)?
            .into_iter()
            .map(|o| o.key)
            .collect())
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        self.list_objects(prefix, false)
    }

    fn list_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        self.list_objects(prefix, true)
    }

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        if length == 0 {
            return Err(VykarError::Other(format!(
                "S3 GET_RANGE {key}: zero-length read requested"
            )));
        }
        // Tombstone check: a zero-byte object cannot satisfy a range read.
        if self.soft_delete && self.size(key)?.is_none() {
            return Ok(None);
        }
        let full_key = self.full_key(key);
        let range_header = crate::http_util::range_header("S3", key, offset, length)?;

        let mut action = self.bucket.get_object(Some(&self.credentials), &full_key);
        // SigV4 canonicalizes signed header names as lowercase.
        // Use lowercase here so the presigned SignedHeaders list is compliant.
        action.headers_mut().insert("range", &range_header);
        let url = action.sign(PRESIGN_DURATION);

        self.retry_call(
            &format!("GET_RANGE {key}"),
            || {
                self.agent
                    .get(url.as_str())
                    .header("range", &range_header)
                    .call()
            },
            |mut resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(None);
                }
                if status >= 400 {
                    s3_check_status(&mut resp, "GET_RANGE", key)?;
                }
                if status == 200 {
                    return Err(HttpRetryError::Permanent(
                        "server returned 200 instead of 206 (Range header ignored)".to_string(),
                    ));
                }
                if status != 206 {
                    return Err(HttpRetryError::Permanent(format!(
                        "unexpected status {status}"
                    )));
                }
                // Unlike REST, a 206 without Content-Range is accepted: some
                // S3-compatible endpoints omit it, and the body length is
                // still checked. A present header must name the requested
                // range; a mismatch is permanent, as in REST.
                if let Some(value) = resp.headers().get("Content-Range") {
                    let header = value.to_str().map_err(|_| {
                        HttpRetryError::Permanent("non-ASCII Content-Range header".to_string())
                    })?;
                    crate::http_util::check_content_range(header, offset, length)
                        .map_err(HttpRetryError::Permanent)?;
                }
                crate::http_util::read_range_body(&mut resp, "S3", key, offset, length).map(Some)
            },
        )
        .map_err(|e| s3_error("GET_RANGE", key, e))
    }

    fn create_dir(&self, key: &str) -> Result<()> {
        let dir_key = if key.ends_with('/') {
            self.full_key(key)
        } else {
            self.full_key(&format!("{key}/"))
        };
        let p = prepare_put(self, &dir_key, b"", false);
        self.retry_call(
            &format!("MKDIR {key}"),
            || {
                self.agent
                    .put(&p.url)
                    .header("content-type", OCTET_STREAM)
                    .header("content-md5", &p.content_md5)
                    .send(&[] as &[u8])
            },
            |mut resp| s3_check_status(&mut resp, "MKDIR", key),
        )
        .map_err(|e| s3_error("MKDIR", key, e))?;
        Ok(())
    }

    fn profile(&self) -> crate::BackendProfile {
        crate::BackendProfile {
            local: false,
            staged_put: false,
            request_width: self.request_width,
            transfer_width: self.transfer_width,
            restore_width: self.restore_width,
        }
    }

    fn conditional(&self) -> Option<&dyn ConditionalWrite> {
        (self.conditional_offered() && !self.cond.refused())
            .then_some(self as &dyn ConditionalWrite)
    }

    /// DeleteObjects, unless deletes are tombstone PUTs (`s3_soft_delete`) or
    /// the endpoint answered NotImplemented earlier on this instance.
    fn batch_delete(&self) -> Option<&dyn BatchDelete> {
        (!self.soft_delete
            && !self
                .batch_delete_unsupported
                .load(std::sync::atomic::Ordering::Relaxed))
        .then_some(self as &dyn BatchDelete)
    }

    crate::unsupported_server_ops!(except[conditional, batch_delete]);
}

impl BatchDelete for S3Backend {
    fn delete_keys(&self, keys: &[String], _scope: BatchDeleteScope) -> Result<()> {
        self.delete_objects(keys)
    }
}

#[allow(clippy::result_large_err)]
impl S3Backend {
    /// `list_sized` (`with_mtime` false) and `list_meta` (true).
    fn list_objects(&self, prefix: &str, with_mtime: bool) -> Result<Vec<ListedObject>> {
        let full_prefix = self.full_key(prefix);
        // Listed keys carry the root; relative keys are returned.
        let root_prefix = if self.root.is_empty() {
            String::new()
        } else {
            format!("{}/", self.root)
        };

        let mut keys = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut action = self.bucket.list_objects_v2(Some(&self.credentials));
            action.query_mut().insert("prefix", &full_prefix);
            if let Some(ref token) = continuation_token {
                action.query_mut().insert("continuation-token", token);
            }
            let url = action.sign(PRESIGN_DURATION);

            let parsed = self
                .retry_call(
                    &format!("LIST {prefix}"),
                    || self.agent.get(url.as_str()).call(),
                    |mut resp| {
                        s3_check_status(&mut resp, "LIST", prefix)?;
                        let mut body = Vec::new();
                        resp.body_mut()
                            .as_reader()
                            .read_to_end(&mut body)
                            .map_err(HttpRetryError::BodyIo)?;
                        // rusty-s3 (instant-xml) parses from &str.
                        let body = std::str::from_utf8(&body).map_err(|e| {
                            HttpRetryError::Permanent(format!("response was not valid UTF-8: {e}"))
                        })?;
                        ListObjectsV2::parse_response(body).map_err(|e| {
                            HttpRetryError::Permanent(format!("failed to parse response: {e}"))
                        })
                    },
                )
                .map_err(|e| s3_error("LIST", prefix, e))?;

            for obj in &parsed.contents {
                // rusty_s3 sends encoding-type=url and decodes the keys itself when
                // the response echoes EncodingType. This covers backends (e.g.
                // Garage) that encode keys without echoing it; vykar's own keys
                // contain no `%`, so it is a no-op for already-decoded ones.
                let key = percent_decode_str(&obj.key)
                    .decode_utf8()
                    .map_err(|e| VykarError::Other(format!("S3 LIST: invalid UTF-8 in key: {e}")))?
                    .into_owned();
                // Skip directory markers
                if key.ends_with('/') {
                    continue;
                }
                // Skip zero-byte tombstones (soft-deleted objects).
                // rusty-s3 reports Size as optional; only a known zero is a tombstone,
                // so a server omitting Size can never hide a live key.
                if self.soft_delete && obj.size == Some(0) {
                    continue;
                }
                // Strip the root prefix to return relative keys. The request asked
                // for keys under it, so a key outside it is a server fault: refuse
                // the listing rather than return a wrong key.
                let key = if root_prefix.is_empty() {
                    key
                } else {
                    match strip_root(&key, &root_prefix) {
                        Some(rel) => rel.to_string(),
                        None => {
                            return Err(VykarError::Other(format!(
                                "S3 LIST {prefix}: key {key:?} is outside the repository root {:?}",
                                self.root
                            )));
                        }
                    }
                };
                keys.push(ListedObject {
                    key,
                    size: obj.size,
                    mtime: if with_mtime {
                        obj.last_modified
                            .as_deref()
                            .and_then(conditional::parse_s3_time)
                    } else {
                        None
                    },
                });
            }

            match parsed.next_continuation_token {
                Some(token) => continuation_token = Some(token),
                None => break,
            }
        }

        Ok(keys)
    }

    fn put_bytes(&self, key: &str, data: &[u8]) -> Result<()> {
        let full_key = self.full_key(key);
        // Large objects (packs, or any object over the threshold — e.g. a big
        // index) are uploaded via the S3 multipart API so a mid-transfer reset
        // costs one part instead of the whole object.
        if data.len() > multipart::MULTIPART_THRESHOLD {
            return self.put_multipart(&full_key, key, data);
        }
        // Content-MD5 is required for S3 buckets with Object Lock enabled.
        let p = prepare_put(self, &full_key, data, false);
        self.retry_call(
            &format!("PUT {key}"),
            || {
                self.agent
                    .put(&p.url)
                    .header("content-type", OCTET_STREAM)
                    .header("content-md5", &p.content_md5)
                    .send(data)
            },
            |mut resp| s3_check_status(&mut resp, "PUT", key),
        )
        .map_err(|e| s3_error("PUT", key, e))?;
        Ok(())
    }
}

/// Shared backend/config constructors used by both the core and multipart test
/// modules (the multipart tests live in `multipart.rs`).
#[cfg(test)]
mod test_support;

/// `key` without the `root/` prefix, or `None` for a key outside the root.
/// A backend that form-encodes listed keys without echoing `EncodingType`
/// spells a space in the root as `+` (the same length), so that spelling of
/// the root is accepted too.
fn strip_root<'a>(key: &'a str, root_prefix: &str) -> Option<&'a str> {
    if let Some(rel) = key.strip_prefix(root_prefix) {
        return Some(rel);
    }
    let head = key.get(..root_prefix.len())?;
    head.bytes()
        .zip(root_prefix.bytes())
        .all(|(k, r)| k == r || (k == b'+' && r == b' '))
        .then(|| &key[root_prefix.len()..])
}

#[cfg(test)]
mod tests;
