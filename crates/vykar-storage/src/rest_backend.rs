mod parts;

use std::io::Read;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::RetryConfig;
use crate::http_util::HttpTimeouts;
use crate::retry::HttpRetryError;
use vykar_types::error::{Result, VykarError};

use crate::conditional::Verifier;
use crate::{
    BatchDelete, BatchDeleteScope, ConditionalSupport, ConditionalWrite, Created, ListedObject,
    RepackPlanRequest, RepackResultResponse, ServerCapabilities, ServerOp, ServerOps,
    StorageBackend, VerifyPacksPlanRequest, VerifyPacksResponse,
};
use vykar_types::cancel::CancelToken;
use vykar_types::hash::{HashAlgorithm, Hasher256};

/// VykarError for a failed REST call: Interrupted stays typed; everything else
/// becomes Other("REST <context>: <err>"). This is the single place the
/// "REST <context>: " prefix is added; inner messages carry none.
fn rest_error(context: impl std::fmt::Display, err: HttpRetryError) -> VykarError {
    match err {
        HttpRetryError::Interrupted => VykarError::Interrupted,
        err => VykarError::Other(format!("REST {context}: {err}")),
    }
}

/// Read a short prefix of a response body for use in an error message.
///
/// Bounded and lossy on purpose: this is diagnostic text appended to an HTTP
/// status, not data. Returns an empty string when the body is unreadable or
/// blank so the caller's message degrades to the bare status.
fn read_body_snippet(resp: &mut http::Response<ureq::Body>) -> String {
    const MAX: u64 = 512;
    let mut buf = Vec::new();
    if resp
        .body_mut()
        .as_reader()
        .take(MAX)
        .read_to_end(&mut buf)
        .is_err()
        || buf.is_empty()
    {
        return String::new();
    }
    // One line of plain text: control characters (line breaks, ESC and the
    // rest of C0) from a server or proxy page never reach a terminal or log.
    let text: String = String::from_utf8_lossy(&buf)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.is_empty() {
        String::new()
    } else {
        format!(": {flat}")
    }
}

/// Classify a REST response status: `Ok(())` below 400, else the
/// retry-classified error (see [`crate::retry::classify_status`]) with the
/// message "HTTP {status}" followed by a bounded snippet of the server's
/// explanation from the body (a 403 append-only refusal, a 413 quota, a 409
/// mismatch). The message carries no "REST ..." prefix: [`rest_error`] adds
/// the single one.
///
/// Never reads the body of a success, a 404 or a 412: those are outcomes
/// callers handle, or bodies with nothing to explain.
fn check_status(resp: &mut http::Response<ureq::Body>) -> std::result::Result<(), HttpRetryError> {
    let status = resp.status().as_u16();
    if status < 400 {
        return Ok(());
    }
    let detail = if matches!(status, 404 | 412) {
        String::new()
    } else {
        read_body_snippet(resp)
    };
    crate::retry::classify_status(status, format!("HTTP {status}{detail}"))
}

/// [`check_status`] for a response that has no body (HEAD).
fn check_status_no_body(status: u16) -> std::result::Result<(), HttpRetryError> {
    crate::retry::classify_status(status, format!("HTTP {status}"))
}

/// HTTP REST backend for remote repository access via vykar-server.
pub struct RestBackend {
    /// Base URL, e.g. `https://backup.example.com`
    base_url: String,
    agent: ureq::Agent,
    /// Pre-rendered `Authorization` header value (`Bearer <token>`), or `None`
    /// for an unauthenticated repository. Rendered once so the hot GET/PUT path
    /// does not allocate a header string per request.
    bearer: Option<String>,
    retry: RetryConfig,
    /// See [`crate::StorageConfig::cancel`].
    cancel: CancelToken,
    timeouts: HttpTimeouts,
    /// The repository's content-digest algorithm, bound once by
    /// `Repo::init`/`open` after the format is resolved.
    ///
    /// A `OnceLock` rather than a setter over a `Mutex`/atomic: backends are
    /// held as `Arc<dyn StorageBackend>`, and bind-once needs to be the
    /// natural implementation, not a convention. An atomic would prevent a
    /// data race without preventing uploads from disagreeing with the pack
    /// writer. Unset means BLAKE2b, which is what every repository used before
    /// format v3 and what a caller that never binds should get.
    content_hash: OnceLock<HashAlgorithm>,
    /// Set once the server has answered `?sizes` as an unknown request, so a
    /// process probes an old server at most once.
    sizes_unsupported: AtomicBool,
    /// What `/health` advertised. Probed on first need (a pack large enough
    /// to split, a non-pack PUT on a backend not bound to BLAKE3, or
    /// [`ServerOps::append_only`]), or
    /// recorded by an explicit [`ServerOps::capabilities`] call,
    /// so a backup that uploads nothing pays no extra round trip.
    probed: OnceLock<ProbedCaps>,
    /// Set when the part path failed permanently; later packs use whole PUTs.
    parts_disabled: AtomicBool,
    /// Set by the first completed part upload. Until then a part upload
    /// keeps its whole-PUT fallback through the completion (see
    /// [`StorageBackend::put_pack`]).
    parts_proven: AtomicBool,
    /// Backend-wide budget of concurrent part PUTs.
    part_slots: crate::http_util::PartSlots,
    /// Target part size; packs at or below it are sent whole.
    part_size: usize,
    request_width: usize,
    transfer_width: usize,
    restore_width: usize,
    /// Cache of the put-if-absent check.
    cond: Verifier,
}

/// The upload header carrying a content digest under `algo`.
fn digest_header(algo: HashAlgorithm) -> &'static str {
    match algo {
        HashAlgorithm::Blake2b => "X-Content-BLAKE2b",
        HashAlgorithm::Blake3 => "X-Content-BLAKE3",
    }
}

/// The parts of [`ServerCapabilities`] the client acts on.
#[derive(Clone, Copy, Default)]
struct ProbedCaps {
    pack_parts: bool,
    blake3: bool,
    conditional_put: bool,
    repack: bool,
    repack_trailer: bool,
    append_only: bool,
}

impl From<&ServerCapabilities> for ProbedCaps {
    fn from(caps: &ServerCapabilities) -> Self {
        Self {
            pack_parts: caps.pack_parts,
            blake3: caps.supports_hash(HashAlgorithm::Blake3),
            conditional_put: caps.conditional_put,
            repack: caps.repack,
            repack_trailer: caps.repack_trailer,
            append_only: caps.append_only,
        }
    }
}

impl RestBackend {
    pub fn new(
        base_url: &str,
        token: Option<&str>,
        retry: RetryConfig,
        max_connections: Option<usize>,
    ) -> Result<Self> {
        Self::with_timeouts(
            base_url,
            token,
            retry,
            max_connections,
            HttpTimeouts::default(),
        )
    }

    pub(crate) fn with_timeouts(
        base_url: &str,
        token: Option<&str>,
        retry: RetryConfig,
        max_connections: Option<usize>,
        timeouts: HttpTimeouts,
    ) -> Result<Self> {
        let part_concurrency =
            crate::http_util::part_concurrency(parts::PART_CONCURRENCY_ENV, max_connections);
        // Part streams plus a few control connections stay pooled: ureq hands
        // out the oldest idle connection, and a part sent on a fresh one pays
        // a handshake and slow start.
        let pool = crate::http_util::http_idle_pool_size(max_connections).max(part_concurrency + 4);
        let agent = crate::http_util::build_agent(&timeouts, pool);

        let base = base_url.trim_end_matches('/').to_string();

        Ok(Self {
            base_url: base,
            agent,
            bearer: token.map(|t| format!("Bearer {t}")),
            retry,
            cancel: CancelToken::new(),
            timeouts,
            content_hash: OnceLock::new(),
            sizes_unsupported: AtomicBool::new(false),
            probed: OnceLock::new(),
            parts_disabled: AtomicBool::new(false),
            parts_proven: AtomicBool::new(false),
            part_slots: crate::http_util::PartSlots::new(part_concurrency),
            part_size: parts::part_size(),
            request_width: crate::remote_request_width(max_connections),
            transfer_width: crate::transfer_width(max_connections),
            restore_width: crate::remote_restore_width(max_connections),
            cond: Verifier::new(),
        })
    }

    /// Observe `cancel` in retry waits; see [`crate::StorageConfig::cancel`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    fn url(&self, key: &str) -> String {
        let key = key.trim_start_matches('/');
        format!("{}/{}", self.base_url, key)
    }

    /// Attach the `Authorization` header when the repository is authenticated.
    fn authed<B>(&self, req: ureq::RequestBuilder<B>) -> ureq::RequestBuilder<B> {
        match self.bearer.as_deref() {
            Some(bearer) => req.header("Authorization", bearer),
            None => req,
        }
    }

    /// Override the response-header wait for a request whose server-side work
    /// runs before the headers are sent.
    fn recv_response_within<B>(
        req: ureq::RequestBuilder<B>,
        timeout: Duration,
    ) -> ureq::RequestBuilder<B> {
        req.config().timeout_recv_response(Some(timeout)).build()
    }

    /// Unified retry wrapper for HTTP calls with response handling.
    fn retry_call<T>(
        &self,
        op_name: &str,
        f: impl Fn() -> std::result::Result<http::Response<ureq::Body>, ureq::Error>,
        handle_response: impl Fn(http::Response<ureq::Body>) -> std::result::Result<T, HttpRetryError>,
    ) -> std::result::Result<T, HttpRetryError> {
        self.retry_call_with(&self.retry, op_name, f, handle_response)
    }

    fn retry_call_with<T>(
        &self,
        retry: &RetryConfig,
        op_name: &str,
        f: impl Fn() -> std::result::Result<http::Response<ureq::Body>, ureq::Error>,
        handle_response: impl Fn(http::Response<ureq::Body>) -> std::result::Result<T, HttpRetryError>,
    ) -> std::result::Result<T, HttpRetryError> {
        crate::retry::retry_http(retry, &self.cancel, op_name, "REST", f, handle_response)
    }

    /// POST `payload` as JSON and deserialize the JSON response body.
    ///
    /// Body reads go through a streaming reader rather than `read_json()`,
    /// whose 10 MB default limit a repack result can exceed.
    fn post_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        op_name: &str,
        url: &str,
        payload: &Req,
        recv_response: Duration,
        retry: &RetryConfig,
    ) -> Result<Resp> {
        let body = self
            .retry_call_with(
                retry,
                op_name,
                || {
                    let req = self.authed(self.agent.post(url));
                    Self::recv_response_within(req, recv_response).send_json(payload)
                },
                |mut resp| {
                    // Carries the server's own message: without it a 400
                    // (e.g. "protocol version 2 not supported") reaches the
                    // user as a bare "HTTP 400".
                    check_status(&mut resp)?;
                    let mut buf = Vec::new();
                    resp.body_mut()
                        .as_reader()
                        .read_to_end(&mut buf)
                        .map_err(HttpRetryError::BodyIo)?;
                    Ok(buf)
                },
            )
            .map_err(|e| rest_error(format_args!("{op_name}"), e))?;
        serde_json::from_slice(&body)
            .map_err(|e| VykarError::Other(format!("REST {op_name} parse: {e}")))
    }

    /// GET `/health` and parse the server's advertised capabilities.
    fn fetch_server_capabilities(&self) -> Result<ServerCapabilities> {
        let url = format!("{}/health", self.base_url);
        self.retry_call(
            "health",
            || self.authed(self.agent.get(&url)).call(),
            |mut resp| {
                check_status(&mut resp)?;
                let mut buf = Vec::new();
                resp.body_mut()
                    .as_reader()
                    .read_to_end(&mut buf)
                    .map_err(HttpRetryError::BodyIo)?;
                Ok(buf)
            },
        )
        .map_err(|e| rest_error(format_args!("health"), e))
        .and_then(|body| {
            serde_json::from_slice(&body)
                .map_err(|e| VykarError::Other(format!("REST health parse: {e}")))
        })
    }

    /// POST `payload` as JSON, ignoring the response body.
    fn post_no_content<Req: serde::Serialize>(
        &self,
        op_name: &str,
        url: &str,
        payload: &Req,
        recv_response: Duration,
    ) -> Result<()> {
        self.retry_call(
            op_name,
            || {
                let req = self.authed(self.agent.post(url));
                Self::recv_response_within(req, recv_response).send_json(payload)
            },
            |mut resp| check_status(&mut resp),
        )
        .map_err(|e| rest_error(format_args!("{op_name}"), e))
    }

    /// One `POST ?batch-delete` (with `cleanup-dirs` when asked) for `keys`.
    fn post_batch_delete(&self, keys: &[String], cleanup_dirs: bool) -> Result<()> {
        let url = if cleanup_dirs {
            format!("{}?batch-delete&cleanup-dirs", self.base_url)
        } else {
            format!("{}?batch-delete", self.base_url)
        };
        self.post_no_content("batch-delete", &url, &keys, self.timeouts.admin)
    }

    /// One `POST /<dir>?sizes` for keys that all lie below `dir`.
    ///
    /// `Ok(None)` when the server does not know the endpoint: a server that
    /// predates it answers 400 (its `POST` handler only knows `?mkdir`), and
    /// 404/405/501 cover a proxy that refuses the request.
    fn post_sizes(&self, dir: &str, keys: &[String]) -> Result<Option<Vec<Option<u64>>>> {
        let url = format!("{}?sizes", self.url(dir));
        let op_name = format!("SIZES {dir}/");
        let body = self
            .retry_call(
                &op_name,
                || {
                    let req = self.authed(self.agent.post(&url));
                    Self::recv_response_within(req, self.timeouts.admin).send_json(keys)
                },
                |mut resp| {
                    let status = resp.status().as_u16();
                    if matches!(status, 400 | 404 | 405 | 501) {
                        return Ok(None);
                    }
                    check_status(&mut resp)?;
                    let mut buf = Vec::new();
                    resp.body_mut()
                        .as_reader()
                        .read_to_end(&mut buf)
                        .map_err(HttpRetryError::BodyIo)?;
                    Ok(Some(buf))
                },
            )
            .map_err(|e| rest_error(format_args!("{op_name}"), e))?;
        let Some(body) = body else {
            return Ok(None);
        };
        let sizes: Vec<Option<u64>> = serde_json::from_slice(&body)
            .map_err(|e| VykarError::Other(format!("REST {op_name} parse: {e}")))?;
        if sizes.len() != keys.len() {
            return Err(VykarError::Other(format!(
                "REST {op_name}: server answered {} sizes for {} keys",
                sizes.len(),
                keys.len()
            )));
        }
        Ok(Some(sizes))
    }
}

impl RestBackend {
    /// Validate a `Content-Range: bytes {start}-{end}/{total}` header against
    /// the requested offset and length.
    fn validate_content_range(
        header: &str,
        expected_offset: u64,
        expected_length: u64,
        key: &str,
    ) -> Result<()> {
        // Expected format: "bytes {start}-{end}/{total}"
        let rest = header.strip_prefix("bytes ").ok_or_else(|| {
            VykarError::Other(format!(
                "REST GET_RANGE {key}: malformed Content-Range header: {header}"
            ))
        })?;
        let (range_part, _total) = rest.split_once('/').ok_or_else(|| {
            VykarError::Other(format!(
                "REST GET_RANGE {key}: malformed Content-Range header: {header}"
            ))
        })?;
        let (start_str, end_str) = range_part.split_once('-').ok_or_else(|| {
            VykarError::Other(format!(
                "REST GET_RANGE {key}: malformed Content-Range header: {header}"
            ))
        })?;
        let start: u64 = start_str.parse().map_err(|_| {
            VykarError::Other(format!(
                "REST GET_RANGE {key}: malformed Content-Range start: {header}"
            ))
        })?;
        let end: u64 = end_str.parse().map_err(|_| {
            VykarError::Other(format!(
                "REST GET_RANGE {key}: malformed Content-Range end: {header}"
            ))
        })?;
        let range_len = end
            .checked_sub(start)
            .and_then(|d| d.checked_add(1))
            .ok_or_else(|| {
                VykarError::Other(format!(
                    "REST GET_RANGE {key}: Content-Range overflow or end < start: {header}"
                ))
            })?;
        if start != expected_offset || range_len != expected_length {
            return Err(VykarError::Other(format!(
                "REST GET_RANGE {key}: Content-Range mismatch: got {header}, \
                 expected bytes {expected_offset}-{}/{}",
                expected_offset + expected_length - 1,
                _total
            )));
        }
        Ok(())
    }

    /// Extract the 64-char hex pack ID from a storage key like `packs/ab/<hex>`.
    /// Returns `None` for non-pack keys. Zero CPU cost — just a slice.
    fn try_extract_pack_hex(key: &str) -> Option<&str> {
        let rest = key.strip_prefix("packs/")?;
        // Skip the 2-char shard + '/'
        let hex = rest.get(3..)?;
        if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            Some(hex)
        } else {
            None
        }
    }

    /// Unkeyed digest of a non-pack object (manifest, index, snapshots,
    /// config) as `(header, 64-char hex)`.
    fn non_pack_digest(&self, data: &[u8]) -> (&'static str, String) {
        let algo = self.non_pack_hash();
        let mut hasher = Hasher256::new(algo);
        hasher.update(data);
        (digest_header(algo), hasher.finalize_hex())
    }

    /// BLAKE3 unless the server cannot verify it. A BLAKE3 binding proves it
    /// can, since packs go up under that header; otherwise `/health` decides.
    /// A failed probe falls back to BLAKE2b, which every server verifies.
    fn non_pack_hash(&self) -> HashAlgorithm {
        if self.content_hash() == HashAlgorithm::Blake3 || self.probed_caps().blake3 {
            HashAlgorithm::Blake3
        } else {
            HashAlgorithm::Blake2b
        }
    }

    /// `/health`, probed at most once. A failed probe counts as "nothing
    /// supported".
    fn probed_caps(&self) -> ProbedCaps {
        *self.probed.get_or_init(|| {
            self.fetch_server_capabilities()
                .map(|caps| ProbedCaps::from(&caps))
                .unwrap_or_else(|e| {
                    tracing::debug!("REST: capability probe failed, assuming an old server: {e}");
                    ProbedCaps::default()
                })
        })
    }

    /// Whether packs go up in parts: the server advertised `pack_parts` and
    /// the path has not failed permanently.
    fn pack_parts_enabled(&self) -> bool {
        !self.parts_disabled.load(Ordering::Relaxed) && self.probed_caps().pack_parts
    }

    /// The content-digest algorithm this backend was bound to, defaulting to
    /// BLAKE2b when nothing bound it.
    fn content_hash(&self) -> HashAlgorithm {
        self.content_hash.get().copied().unwrap_or_default()
    }

    /// The digest header naming a pack's content hash.
    fn pack_digest_header(&self) -> &'static str {
        digest_header(self.content_hash())
    }

    /// Whether a pack of `len` bytes goes up in parts.
    fn pack_parts_for(&self, len: usize) -> bool {
        len > self.part_size && self.pack_parts_enabled()
    }

    /// Whether a failed part upload must end as `Interrupted` instead of
    /// falling back to a whole PUT: the whole PUT would be a new attempt of
    /// an operation that was cancelled. `parts_disabled` is left untouched.
    fn parts_interrupted(&self, key: &str, failure: &parts::PartsFailure) -> bool {
        if failure.interrupted {
            return true;
        }
        if self.cancel.is_cancelled() {
            tracing::warn!(
                "REST PUT {key}: part upload failed ({}); cancelled, not sending it whole",
                failure.message
            );
            return true;
        }
        false
    }

    /// Log a part upload that will be retried as a whole PUT, and turn the
    /// part path off if the failure would recur.
    fn note_parts_failure(&self, key: &str, failure: &parts::PartsFailure) {
        if failure.permanent {
            self.parts_disabled.store(true, Ordering::Relaxed);
        }
        tracing::warn!(
            "REST PUT {key}: part upload failed ({}); sending the pack whole{}",
            failure.message,
            if failure.permanent {
                ", and every later one"
            } else {
                ""
            }
        );
    }

    /// Shared PUT implementation for borrowed data.
    ///
    /// Note what this does for pack keys: it never hashes them. A pack key
    /// *is* the pack ID, so the hex is lifted straight out of the key — which
    /// means that for packs only the header *name* changes with the
    /// algorithm, because the value is already the right digest. Non-pack
    /// objects are hashed here, see [`Self::non_pack_digest`].
    fn put_bytes(&self, key: &str, data: &[u8]) -> Result<()> {
        let (header, checksum) = match Self::try_extract_pack_hex(key) {
            Some(pack_hex) => {
                let header = self.pack_digest_header();
                if self.pack_parts_for(data.len()) {
                    match self.put_pack_in_parts(key, pack_hex, header, data) {
                        Ok(()) => return Ok(()),
                        Err(failure) if self.parts_interrupted(key, &failure) => {
                            return Err(VykarError::Interrupted);
                        }
                        Err(failure) => self.note_parts_failure(key, &failure),
                    }
                }
                (header, pack_hex.to_string())
            }
            None => self.non_pack_digest(data),
        };
        self.put_whole(key, header, &checksum, data)
    }

    /// One whole-object PUT carrying its content digest.
    fn put_whole(&self, key: &str, header: &str, checksum: &str, data: &[u8]) -> Result<()> {
        let url = self.url(key);
        self.retry_call(
            &format!("PUT {key}"),
            || {
                self.authed(self.agent.put(&url))
                    .header(header, checksum)
                    .send(data)
            },
            |mut resp| check_status(&mut resp),
        )
        .map_err(|e| rest_error(format_args!("PUT {key}"), e))?;
        Ok(())
    }
}

/// How the server answered a conditional PUT.
enum ConditionalAnswer {
    Created,
    Exists,
    NotImplemented,
    /// A success status other than 201: the server acted as if it overwrote.
    Replaced(u16),
}

impl RestBackend {
    /// The unverified put-if-absent primitive: one whole-object PUT with
    /// `If-None-Match: *` and the content digest, retried like `put`.
    /// Never the part path.
    fn put_if_absent_raw(&self, key: &str, data: &[u8]) -> Result<Created> {
        let (header, checksum) = match Self::try_extract_pack_hex(key) {
            Some(pack_hex) => (self.pack_digest_header(), pack_hex.to_string()),
            None => self.non_pack_digest(data),
        };
        let url = self.url(key);
        let answer = self
            .retry_call(
                &format!("PUT_IF_ABSENT {key}"),
                || {
                    self.authed(self.agent.put(&url))
                        .header(header, &checksum)
                        .header("If-None-Match", "*")
                        .send(data)
                },
                |mut resp| match resp.status().as_u16() {
                    201 => Ok(ConditionalAnswer::Created),
                    412 => Ok(ConditionalAnswer::Exists),
                    501 => Ok(ConditionalAnswer::NotImplemented),
                    status @ 200..=299 => Ok(ConditionalAnswer::Replaced(status)),
                    status => {
                        check_status(&mut resp)?;
                        Err(HttpRetryError::Permanent(format!("HTTP {status}")))
                    }
                },
            )
            .map_err(|e| rest_error(format_args!("PUT_IF_ABSENT {key}"), e))?;
        match answer {
            ConditionalAnswer::Created => Ok(Created::Yes),
            ConditionalAnswer::Exists => Ok(Created::AlreadyExists),
            ConditionalAnswer::NotImplemented => Err(VykarError::ConditionalWriteUnsupported(
                "vykar-server: conditional PUT not implemented on its storage".into(),
            )),
            ConditionalAnswer::Replaced(s) => {
                Err(VykarError::ConditionalWriteUnsupported(format!(
                    "vykar-server {}: answered {s} to a conditional PUT (overwrote?)",
                    crate::conditional::IGNORES_CONDITION
                )))
            }
        }
    }
}

impl ConditionalWrite for RestBackend {
    fn put_if_absent(&self, key: &str, data: &[u8]) -> Result<Created> {
        self.cond.put_if_absent(
            "vykar-server",
            self,
            &|k, d| self.put_if_absent_raw(k, d),
            key,
            data,
        )
    }

    fn verify(&self) -> Result<ConditionalSupport> {
        self.cond.verify(self, &|k, d| self.put_if_absent_raw(k, d))
    }

    fn verify_at_init(&self) -> Result<ConditionalSupport> {
        self.cond
            .verify_at_init(self, &|k, d| self.put_if_absent_raw(k, d))
    }
}

impl RestBackend {
    /// GET a listing; `query` is `list`, `list&sized` or `list&sized&mtime`
    /// (see [`vykar_protocol::SizedKey`]).
    fn fetch_listing(&self, prefix: &str, query: &str, retry: &RetryConfig) -> Result<Vec<u8>> {
        let prefix = prefix.trim_start_matches('/');
        let url = if prefix.is_empty() {
            format!("{}?{query}", self.base_url)
        } else {
            format!("{}?{query}", self.url(prefix))
        };
        self.retry_call_with(
            retry,
            &format!("LIST {prefix}"),
            || {
                let req = self.authed(self.agent.get(&url));
                Self::recv_response_within(req, self.timeouts.admin).call()
            },
            |mut resp| {
                check_status(&mut resp)?;
                let mut buf = Vec::new();
                resp.body_mut()
                    .as_reader()
                    .read_to_end(&mut buf)
                    .map_err(HttpRetryError::BodyIo)?;
                Ok(buf)
            },
        )
        .map_err(|e| rest_error(format_args!("LIST {prefix}"), e))
    }

    /// Parse a `?list&sized` body. A server that predates `sized` ignores it
    /// and returns bare keys; one that predates `&mtime` omits `mtime_ms`.
    fn parse_sized_listing(body: &[u8]) -> Result<Vec<ListedObject>> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Listing {
            Sized(Vec<vykar_protocol::SizedKey>),
            Plain(Vec<String>),
        }
        let listing: Listing = serde_json::from_slice(body)
            .map_err(|e| VykarError::Other(format!("REST LIST parse: {e}")))?;
        Ok(match listing {
            Listing::Sized(keys) => keys
                .into_iter()
                .map(|k| ListedObject {
                    key: k.key,
                    size: Some(k.size),
                    mtime: k
                        .mtime_ms
                        .map(|ms| std::time::UNIX_EPOCH + Duration::from_millis(ms)),
                })
                .collect(),
            Listing::Plain(keys) => keys
                .into_iter()
                .map(|key| ListedObject {
                    key,
                    size: None,
                    mtime: None,
                })
                .collect(),
        })
    }
}

impl StorageBackend for RestBackend {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let url = self.url(key);
        self.retry_call(
            &format!("GET {key}"),
            || self.authed(self.agent.get(&url)).call(),
            |mut resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(None);
                }
                check_status(&mut resp)?;
                let mut buf = Vec::new();
                resp.body_mut()
                    .as_reader()
                    .read_to_end(&mut buf)
                    .map_err(HttpRetryError::BodyIo)?;
                Ok(Some(buf))
            },
        )
        .map_err(|e| rest_error(format_args!("GET {key}"), e))
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.put_bytes(key, data)
    }

    /// Like `put`, except that a pack sent in parts releases its buffer once
    /// every part is acknowledged, before the completion request: the server
    /// then hashes, fsyncs and publishes the assembled file, which is the
    /// slow end of the upload, and nothing in it needs the bytes.
    ///
    /// The cost is the fallback: a completion that still fails after its
    /// in-place retries can no longer be retried as a whole PUT, so it is
    /// returned as the upload's error (the pack is not stored; the backup
    /// fails rather than claiming it). A failure during the part phase still
    /// falls back as `put` does, and until one completion has succeeded on
    /// this backend the buffer is kept through it, so a server or proxy that
    /// accepts parts but refuses completions still gets whole PUTs.
    fn put_pack(&self, key: &str, data: crate::PackData) -> Result<()> {
        let Some(pack_hex) = Self::try_extract_pack_hex(key) else {
            return self.put_bytes(key, data.as_slice());
        };
        if !self.parts_proven.load(Ordering::Relaxed) || !self.pack_parts_for(data.len()) {
            return self.put_bytes(key, data.as_slice());
        }
        let header = self.pack_digest_header();
        match self.send_pack_parts(key, data.as_slice()) {
            Ok(token) => {
                drop(data);
                self.complete_pack_parts(key, pack_hex, header, &token)
                    .map_err(|failure| {
                        if failure.interrupted {
                            return VykarError::Interrupted;
                        }
                        if failure.permanent {
                            self.parts_disabled.store(true, Ordering::Relaxed);
                        }
                        VykarError::Other(format!(
                            "REST PUT {key}: {} (the pack buffer was already \
                             released, so it cannot be resent whole)",
                            failure.message
                        ))
                    })
            }
            Err(failure) if self.parts_interrupted(key, &failure) => Err(VykarError::Interrupted),
            Err(failure) => {
                self.note_parts_failure(key, &failure);
                self.put_whole(key, header, pack_hex, data.as_slice())
            }
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        let url = self.url(key);
        self.retry_call(
            &format!("DELETE {key}"),
            || self.authed(self.agent.delete(&url)).call(),
            |mut resp| {
                if resp.status().as_u16() == 404 {
                    return Ok(());
                }
                check_status(&mut resp)
            },
        )
        .map_err(|e| rest_error(format_args!("DELETE {key}"), e))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        let url = self.url(key);
        self.retry_call(
            &format!("HEAD {key}"),
            || self.authed(self.agent.head(&url)).call(),
            |resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(false);
                }
                check_status_no_body(status)?;
                Ok(true)
            },
        )
        .map_err(|e| rest_error(format_args!("HEAD {key}"), e))
    }

    fn size(&self, key: &str) -> Result<Option<u64>> {
        let url = self.url(key);
        self.retry_call(
            &format!("HEAD {key}"),
            || self.authed(self.agent.head(&url)).call(),
            |resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(None);
                }
                check_status_no_body(status)?;
                let len = crate::http_util::extract_content_length(
                    resp.headers(),
                    &format!("REST HEAD {key}"),
                )
                .map_err(|e| HttpRetryError::Permanent(e.to_string()))?;
                Ok(Some(len))
            },
        )
        .map_err(|e| rest_error(format_args!("HEAD {key}"), e))
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        // Plain listing: sizes would roughly double large pack listings only
        // to be discarded.
        let body = self.fetch_listing(prefix, "list", &self.retry)?;
        serde_json::from_slice(&body)
            .map_err(|e| VykarError::Other(format!("REST LIST parse: {e}")))
    }

    fn list_sized(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let body = self.fetch_listing(prefix, "list&sized", &self.retry)?;
        Self::parse_sized_listing(&body)
    }

    fn list_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let body = self.fetch_listing(prefix, "list&sized&mtime", &self.retry)?;
        Self::parse_sized_listing(&body)
    }

    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>> {
        if length == 0 {
            return Err(VykarError::Other(format!(
                "REST GET_RANGE {key}: zero-length read requested"
            )));
        }
        let url = self.url(key);
        let range_header = crate::http_util::range_header("REST", key, offset, length)?;
        self.retry_call(
            &format!("GET_RANGE {key}"),
            || {
                self.authed(self.agent.get(&url))
                    .header("Range", &range_header)
                    .call()
            },
            |mut resp| {
                let status = resp.status().as_u16();
                if status == 404 {
                    return Ok(None);
                }
                check_status(&mut resp)?;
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

                // Validate Content-Range header
                let content_range = resp
                    .headers()
                    .get("Content-Range")
                    .ok_or_else(|| {
                        HttpRetryError::Permanent(
                            "server returned 206 without Content-Range header".to_string(),
                        )
                    })?
                    .to_str()
                    .map_err(|_| {
                        HttpRetryError::Permanent("non-ASCII Content-Range header".to_string())
                    })?
                    .to_string();

                if let Err(e) = Self::validate_content_range(&content_range, offset, length, key) {
                    return Err(HttpRetryError::Permanent(e.to_string()));
                }

                crate::http_util::read_range_body(&mut resp, "REST", key, offset, length).map(Some)
            },
        )
        .map_err(|e| rest_error(format_args!("GET_RANGE {key}"), e))
    }

    fn create_dir(&self, key: &str) -> Result<()> {
        let key = key.trim_start_matches('/');
        let url = format!("{}?mkdir", self.url(key));
        self.retry_call(
            &format!("MKDIR {key}"),
            || self.authed(self.agent.post(&url)).send(&[] as &[u8]),
            |mut resp| check_status(&mut resp),
        )
        .map_err(|e| rest_error(format_args!("MKDIR {key}"), e))?;
        Ok(())
    }

    fn remove_stale_temp_files(&self, _older_than: std::time::Duration) -> Result<usize> {
        // The server sweeps its own temp files.
        Ok(0)
    }

    fn bind_content_hash(&self, algo: HashAlgorithm) -> Result<()> {
        match self.content_hash.set(algo) {
            Ok(()) => Ok(()),
            // Already bound. The same value is a harmless re-bind (open then
            // reopen); a different one means two repositories are sharing one
            // backend, which would upload packs under the wrong header.
            Err(_) if self.content_hash.get() == Some(&algo) => Ok(()),
            Err(_) => Err(VykarError::Other(format!(
                "REST backend already bound to content hash {}, cannot rebind to {}",
                self.content_hash().as_str(),
                algo.as_str()
            ))),
        }
    }

    /// Offered when `/health` advertises `conditional_put` (probed on first
    /// need; see [`StorageBackend::conditional`] for a failed probe) and no
    /// check on this instance concluded `Unsupported`.
    fn conditional(&self) -> Option<&dyn ConditionalWrite> {
        (self.probed_caps().conditional_put && !self.cond.refused())
            .then_some(self as &dyn ConditionalWrite)
    }

    /// Always: every supported vykar-server has `?batch-delete`.
    fn batch_delete(&self) -> Option<&dyn BatchDelete> {
        Some(self)
    }

    /// Always: a vykar-server is behind every `RestBackend`. No I/O; which
    /// operations it serves is [`ServerOps::offers`].
    fn server_ops(&self) -> Option<&dyn ServerOps> {
        Some(self)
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
}

impl BatchDelete for RestBackend {
    fn delete_keys(&self, keys: &[String], scope: BatchDeleteScope) -> Result<()> {
        let cleanup = scope == BatchDeleteScope::WholeRepository;
        if keys.is_empty() && !cleanup {
            return Ok(());
        }
        // Chunk below the server's per-request key cap (200k). cleanup-dirs runs
        // only on the final chunk, so empty directories are pruned once, after
        // every key has been removed.
        const CHUNK: usize = 100_000;
        if keys.len() <= CHUNK {
            return self.post_batch_delete(keys, cleanup);
        }
        let mut chunks = keys.chunks(CHUNK).peekable();
        while let Some(chunk) = chunks.next() {
            let is_last = chunks.peek().is_none();
            self.post_batch_delete(chunk, cleanup && is_last)?;
        }
        Ok(())
    }
}

impl ServerOps for RestBackend {
    /// Only the two repack operations need `/health` (probed once; a failed
    /// probe offers neither). `?sizes` is offered until an old server has
    /// refused it on this instance.
    fn offers(&self, op: ServerOp) -> bool {
        match op {
            ServerOp::VerifyPacks | ServerOp::ListTree => true,
            ServerOp::ObjectSizes => !self.sizes_unsupported.load(Ordering::Relaxed),
            ServerOp::Repack => self.probed_caps().repack,
            ServerOp::RepackTrailer => self.probed_caps().repack_trailer,
        }
    }

    fn capabilities(&self) -> Result<ServerCapabilities> {
        let caps = self.fetch_server_capabilities()?;
        let _ = self.probed.set(ProbedCaps::from(&caps));
        Ok(caps)
    }

    /// Probed once; a failed probe reads as not append-only.
    fn append_only(&self) -> bool {
        self.probed_caps().append_only
    }

    fn init(&self) -> Result<()> {
        let url = format!("{}?init", self.base_url);
        self.retry_call(
            "INIT",
            || {
                let req = self.authed(self.agent.post(&url));
                Self::recv_response_within(req, self.timeouts.admin).send(&[] as &[u8])
            },
            |mut resp| check_status(&mut resp),
        )
        .map_err(|e| rest_error(format_args!("INIT"), e))?;
        Ok(())
    }

    fn verify_packs(&self, plan: &VerifyPacksPlanRequest) -> Result<VerifyPacksResponse> {
        let url = format!("{}?verify-packs", self.base_url);
        self.post_json("verify-packs", &url, plan, self.timeouts.admin, &self.retry)
    }

    /// Not retried: a retry after a timeout could stall the caller for hours.
    /// The next compact run retries instead.
    ///
    /// A plan carrying a pack trailer is sent only to a server that advertises
    /// `repack_trailer`; otherwise it is refused here, before any request, so a
    /// trailer is never handed to a server that would drop it.
    fn repack(&self, plan: &RepackPlanRequest) -> Result<RepackResultResponse> {
        if plan.has_trailer() {
            plan.validate_trailer_version()
                .map_err(|e| VykarError::Other(format!("REST repack: {e}")))?;
            if !self.probed_caps().repack_trailer {
                return Err(VykarError::Other(
                    "REST repack: the server does not advertise repack_trailer; \
                     refusing to send a pack trailer it would not append"
                        .into(),
                ));
            }
        }
        let url = format!("{}?repack", self.base_url);
        let retry = RetryConfig {
            max_retries: 0,
            ..self.retry
        };
        self.post_json("repack", &url, plan, self.timeouts.repack, &retry)
    }

    fn object_sizes(&self, keys: &[String]) -> Result<Vec<Option<u64>>> {
        let unsupported =
            || VykarError::Other("REST object sizes: the server predates POST ?sizes".into());
        if self.sizes_unsupported.load(Ordering::Relaxed) {
            return Err(unsupported());
        }
        // One request per run of keys sharing a top-level directory (packs
        // are all below `packs/`), split at the server's per-request cap.
        let mut sizes = Vec::with_capacity(keys.len());
        let mut rest = keys;
        while let Some(first) = rest.first() {
            let dir = first.split_once('/').map(|(dir, _)| dir).ok_or_else(|| {
                VykarError::Other(format!(
                    "REST object_sizes: key {first:?} is not inside a directory"
                ))
            })?;
            let prefix = format!("{dir}/");
            let run = rest
                .iter()
                .take(vykar_protocol::MAX_OBJECT_SIZES_KEYS)
                .take_while(|k| k.starts_with(&prefix))
                .count();
            let (batch_keys, tail) = rest.split_at(run);
            let Some(batch) = self.post_sizes(dir, batch_keys)? else {
                self.sizes_unsupported.store(true, Ordering::Relaxed);
                return Err(unsupported());
            };
            sizes.extend(batch);
            rest = tail;
        }
        Ok(sizes)
    }

    /// One `GET <prefix>?list&sized&mtime`: the server walks the whole tree.
    ///
    /// Not retried: the caller's per-directory fallback supplies the retries,
    /// and a retry after the admin timeout would keep the maintenance run
    /// waiting while the server is still walking the tree.
    fn list_tree_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let retry = RetryConfig {
            max_retries: 0,
            ..self.retry
        };
        let body = self.fetch_listing(prefix, "list&sized&mtime", &retry)?;
        Self::parse_sized_listing(&body)
    }
}

#[cfg(test)]
mod tests;
