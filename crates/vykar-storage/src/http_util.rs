use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use vykar_types::error::{Result, VykarError};

use crate::remote_request_width;
use crate::retry::HttpRetryError;

/// Build the `Range` header value for a `length`-byte read at `offset`.
///
/// `label` names the backend ("REST"/"S3") and only appears in the error.
///
/// # Errors
///
/// Returns an error when `offset + length` overflows `u64`.
pub fn range_header(label: &str, key: &str, offset: u64, length: u64) -> Result<String> {
    let end = offset
        .checked_add(length)
        .and_then(|n| n.checked_sub(1))
        .ok_or_else(|| {
            VykarError::Other(format!(
                "{label} GET_RANGE {key}: offset {offset} + length {length} overflows u64"
            ))
        })?;
    Ok(format!("bytes={offset}-{end}"))
}

/// Check a `Content-Range: bytes {start}-{end}/{total}` header against the
/// requested `offset` and `length`.
///
/// Returns the detail without a backend/op/key prefix; the caller adds its own.
pub(crate) fn check_content_range(
    header: &str,
    offset: u64,
    length: u64,
) -> std::result::Result<(), String> {
    let (start, range_len, total) =
        vykar_protocol::parse_content_range(header).map_err(|e| format!("{e}: {header}"))?;
    if start != offset || range_len != length {
        return Err(format!(
            "Content-Range mismatch: got {header}, expected bytes {offset}-{}/{total}",
            offset + length - 1,
        ));
    }
    Ok(())
}

/// Read the body of a range response, requiring exactly `length` bytes.
///
/// A short read is an error, not a silent truncation — it surfaces as
/// `BodyIo(UnexpectedEof)`, which the retry layer treats as transient, so a
/// connection dropped mid-body is retried rather than returning partial data.
///
/// After the range it reads once more, so ureq sees the body end and returns
/// the connection to the agent's pool; without that read every range request
/// opens a new connection. A body longer than the range still yields exactly
/// `length` bytes, but its connection is not reused. At most `length + 1`
/// body bytes are read.
///
/// # Errors
///
/// Returns `Permanent` when `length` exceeds the platform's `usize`, and
/// `BodyIo` on a read failure or a short body.
pub fn read_range_body(
    resp: &mut http::Response<ureq::Body>,
    label: &str,
    key: &str,
    offset: u64,
    length: u64,
) -> std::result::Result<Vec<u8>, HttpRetryError> {
    let cap = usize::try_from(length).map_err(|_| {
        HttpRetryError::Permanent(format!("length {length} exceeds platform usize"))
    })?;
    // Read before borrowing the body: ureq keeps Content-Length unless it
    // decompresses.
    let declared = declared_content_length(resp.headers());
    let mut buf = Vec::with_capacity(cap);
    let mut reader = resp.body_mut().as_reader();
    (&mut reader)
        .take(length)
        .read_to_end(&mut buf)
        .map_err(HttpRetryError::BodyIo)?;
    if buf.len() != cap {
        return Err(HttpRetryError::BodyIo(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!(
                "short read on {key} at offset {offset}: expected {length} bytes, got {}",
                buf.len()
            ),
        )));
    }
    // A body that declares more than the range cannot end here: return the
    // range without waiting for the rest, and let the connection close.
    if let Some(n) = declared.filter(|&n| n > length) {
        tracing::debug!(
            "{label} GET_RANGE {key}: body declares {n} bytes for a {length}-byte range; connection not reused"
        );
        return Ok(buf);
    }
    // The range is complete either way; a failure here only costs the
    // connection.
    match finish_body(&mut reader) {
        Ok(true) => {}
        Ok(false) => tracing::debug!(
            "{label} GET_RANGE {key}: body longer than {length} bytes; connection not reused"
        ),
        Err(e) => tracing::debug!(
            "{label} GET_RANGE {key}: reading the end of the body failed ({e}); connection not reused"
        ),
    }
    Ok(buf)
}

/// The response's `Content-Length`, when present and numeric. ureq has
/// already rejected malformed or conflicting values, and ignores the header
/// for a chunked body, which this does not distinguish: a chunked body with a
/// stray Content-Length larger than the range only loses pooling.
fn declared_content_length(headers: &http::HeaderMap) -> Option<u64> {
    headers
        .get(http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Make the one read past the end of a range body that lets ureq see the body
/// end and return the connection to the agent's pool (ureq pools only when a
/// read observes the end; `Take` stops before that read). Reads at most one
/// byte. `Ok(true)`: the body ended; `Ok(false)`: it had more bytes (the
/// connection is then dropped, not pooled).
fn finish_body(reader: &mut impl Read) -> std::io::Result<bool> {
    let mut probe = [0u8; 1];
    loop {
        match reader.read(&mut probe) {
            Ok(n) => return Ok(n == 0),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

/// Extract and parse the `Content-Length` header from HTTP response headers.
pub fn extract_content_length(headers: &http::HeaderMap, context: &str) -> Result<u64> {
    content_length(headers).map_err(|e| VykarError::Other(format!("{context}: {e}")))
}

/// [`extract_content_length`] without the context prefix: the error is the
/// bare detail, for a caller whose error wrapper adds its own prefix.
pub(crate) fn content_length(headers: &http::HeaderMap) -> std::result::Result<u64, String> {
    let header = headers
        .get(http::header::CONTENT_LENGTH)
        .ok_or_else(|| "response missing Content-Length header".to_string())?;
    let val = header
        .to_str()
        .map_err(|_| "non-ASCII Content-Length header".to_string())?;
    val.parse::<u64>()
        .map_err(|_| format!("invalid Content-Length header: {val}"))
}

/// Counting semaphore bounding the in-flight part uploads across every
/// multipart (S3) or part (REST) upload of one backend.
pub(crate) struct PartSlots {
    free: Mutex<usize>,
    cv: Condvar,
    capacity: usize,
}

impl PartSlots {
    pub(crate) fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            free: Mutex::new(capacity),
            cv: Condvar::new(),
            capacity,
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn acquire(&self) -> PartSlot<'_> {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while *free == 0 {
            free = self.cv.wait(free).unwrap_or_else(|e| e.into_inner());
        }
        *free -= 1;
        PartSlot(self)
    }
}

/// RAII permit from [`PartSlots::acquire`]; released on drop (including unwind).
pub(crate) struct PartSlot<'a>(&'a PartSlots);

impl Drop for PartSlot<'_> {
    fn drop(&mut self) {
        let mut free = self.0.free.lock().unwrap_or_else(|e| e.into_inner());
        *free += 1;
        drop(free);
        self.0.cv.notify_one();
    }
}

/// Run `send(i, prepare(i))` for every part index `0..count`, at most
/// `slots` sends at a time across the backend, on up to
/// `slots.capacity().min(count)` scoped threads (the caller is one of them).
///
/// Indices are claimed in ascending order. `prepare` runs after the claim and
/// before a slot is taken, so a slot (and its pooled connection) never idles
/// on local work such as hashing. The first failure stops new parts from
/// starting; parts already sending finish. Every worker is joined before this
/// returns, so the caller can complete or abort the upload knowing no part is
/// still in flight. Of several failures the lowest index wins, matching what
/// a sequential upload would have reported.
pub(crate) fn run_parts_prepared<P, E, Prep, Run>(
    slots: &PartSlots,
    count: usize,
    prepare: Prep,
    send: Run,
) -> std::result::Result<(), E>
where
    Prep: Fn(usize) -> P + Sync,
    Run: Fn(usize, P) -> std::result::Result<(), E> + Sync,
    E: Send,
{
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let failure: Mutex<Option<(usize, E)>> = Mutex::new(None);

    let worker = || loop {
        let i = next.fetch_add(1, Ordering::Relaxed);
        if i >= count {
            return;
        }
        let prepared = prepare(i);
        if failed.load(Ordering::Acquire) {
            return;
        }
        let _slot = slots.acquire();
        if failed.load(Ordering::Acquire) {
            return;
        }
        if let Err(e) = send(i, prepared) {
            failed.store(true, Ordering::Release);
            let mut first = failure.lock().unwrap_or_else(|e| e.into_inner());
            if first.as_ref().is_none_or(|(j, _)| i < *j) {
                *first = Some((i, e));
            }
            return;
        }
    };

    let workers = slots.capacity().min(count);
    std::thread::scope(|s| {
        for _ in 1..workers {
            s.spawn(worker);
        }
        worker();
    });
    match failure.into_inner().unwrap_or_else(|e| e.into_inner()) {
        Some((_, e)) => Err(e),
        None => Ok(()),
    }
}

/// [`run_parts_prepared`] with nothing to prepare outside the slot.
pub(crate) fn run_parts<E, Run>(
    slots: &PartSlots,
    count: usize,
    send: Run,
) -> std::result::Result<(), E>
where
    Run: Fn(usize) -> std::result::Result<(), E> + Sync,
    E: Send,
{
    run_parts_prepared(slots, count, |_| (), |i, ()| send(i))
}

/// Upper bound on a backend-wide part concurrency (also caps the env override).
const MAX_PART_CONCURRENCY: usize = 64;

/// A `usize` from environment variable `name`; `None` when unset or unparsable.
pub(crate) fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name).ok()?.trim().parse().ok()
}

/// Backend-wide number of concurrent part PUTs for the S3 multipart and REST
/// part uploads: 4 per configured connection (default 2), clamped to 4..=32.
/// `env_name` is a hidden benchmarking override, clamped to 1..=64.
///
/// One stream at 40 ms RTT is capped near 100 MiB/s by its send window, and
/// every part pays ~1 RTT of fixed turnaround, so throughput scales with the
/// number of concurrent streams rather than with the number of packs in
/// flight. A writer runs up to [`crate::BackendProfile::transfer_width`] +
/// [`crate::UPLOAD_HEADROOM`] pack uploads at once; parts of each pack
/// upload in parallel, bounded across all packs by this many slots.
pub(crate) fn part_concurrency(env_name: &str, max_connections: Option<usize>) -> usize {
    if let Some(n) = env_usize(env_name) {
        return n.clamp(1, MAX_PART_CONCURRENCY);
    }
    (max_connections.unwrap_or(2) * 4).clamp(4, 32)
}

/// Idle-connection pool size for the HTTP backends, derived from the
/// repository's `max_connections`.
///
/// ureq's defaults (3 idle per host, 10 total) are far below the number of
/// threads vykar points at a single host: listing and existence checks run at
/// [`remote_request_width`], so anything smaller throws away connections and
/// pays a fresh TLS handshake per request. Idle connections are a reuse cache
/// rather than a concurrency cap, so sizing to the worst-case consumer only
/// costs a few idle sockets. A repository is a single host, so the per-host
/// and total limits are the same number. Restore readers
/// ([`crate::remote_restore_width`]) never exceed it for 1-16 connections.
pub(crate) fn http_idle_pool_size(max_connections: Option<usize>) -> usize {
    remote_request_width(max_connections).max(4)
}

/// How long an idle connection may sit in the pool before being discarded.
/// ureq's 15s default expires connections between phases of a backup.
pub(crate) const HTTP_IDLE_AGE: std::time::Duration = std::time::Duration::from_secs(60);

/// TLS settings for the REST and S3 agents.
///
/// Repositories are often self-hosted behind an internal CA, so verify against
/// the OS trust store rather than ureq's bundled Mozilla roots. There is no
/// fallback to those roots: a Linux host with no CA bundle fails with a clear
/// error instead of quietly trusting a different set of authorities.
pub(crate) fn http_tls_config() -> ureq::tls::TlsConfig {
    ureq::tls::TlsConfig::builder()
        .root_certs(ureq::tls::RootCerts::PlatformVerifier)
        .build()
}

// HTTP phase timeouts for REST and S3. ureq leaves request-header writes and
// the wait for response headers unbounded by default, so a pooled connection
// whose peer silently vanished would block forever. These values aim for
// "never infinite", not fast failure.

/// DNS resolution of a new connection.
pub(crate) const HTTP_RESOLVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Writing request headers (the body has its own budget).
pub(crate) const HTTP_SEND_REQUEST_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);
/// Waiting for response headers on plain data operations.
pub(crate) const HTTP_RECV_RESPONSE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(5 * 60);
/// Waiting for response headers on vykar-server admin actions. Coupled to the
/// server's `ADMIN_ACTION_TIMEOUT` (600s) plus margin; raise both together.
pub(crate) const HTTP_ADMIN_RECV_RESPONSE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(11 * 60);
/// Waiting for a server-side repack result. A finite deadline is only safe
/// because compact deletes source packs itself after persisting the index; a
/// timed-out repack leaves orphan new packs, never dangling index entries.
pub(crate) const HTTP_REPACK_RECV_RESPONSE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(60 * 60);

/// Phase timeouts for the REST and S3 agents; S3 uses `Default`. `Default`
/// uses the crate constants; tests shrink them to exercise stalled servers.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HttpTimeouts {
    pub resolve: Duration,
    pub send_request: Duration,
    /// Response-header wait for data operations (agent default).
    pub recv_response: Duration,
    /// Response-header wait for admin actions that run server-side work.
    pub admin: Duration,
    /// Response-header wait for server-side repack.
    pub repack: Duration,
}

impl Default for HttpTimeouts {
    fn default() -> Self {
        Self {
            resolve: HTTP_RESOLVE_TIMEOUT,
            send_request: HTTP_SEND_REQUEST_TIMEOUT,
            recv_response: HTTP_RECV_RESPONSE_TIMEOUT,
            admin: HTTP_ADMIN_RECV_RESPONSE_TIMEOUT,
            repack: HTTP_REPACK_RECV_RESPONSE_TIMEOUT,
        }
    }
}

/// The ureq agent shared by the REST and S3 backends: statuses are returned,
/// not raised; every phase has a finite timeout (connect 30 s, request/response
/// bodies 5 min each, the rest from `timeouts`); `pool` idle connections are
/// kept per host and in total for `HTTP_IDLE_AGE`; TLS verifies against the
/// OS trust store.
pub(crate) fn build_agent(timeouts: &HttpTimeouts, pool: usize) -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_resolve(Some(timeouts.resolve))
        .timeout_connect(Some(Duration::from_secs(30)))
        .timeout_send_request(Some(timeouts.send_request))
        .timeout_recv_response(Some(timeouts.recv_response))
        .timeout_send_body(Some(Duration::from_secs(5 * 60)))
        .timeout_recv_body(Some(Duration::from_secs(5 * 60)))
        .max_idle_connections_per_host(pool)
        .max_idle_connections(pool)
        .max_idle_age(HTTP_IDLE_AGE)
        .tls_config(http_tls_config())
        .build()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers_with(name: &str, value: &str) -> http::HeaderMap {
        let mut map = http::HeaderMap::new();
        map.insert(
            http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            http::header::HeaderValue::from_str(value).unwrap(),
        );
        map
    }

    #[test]
    fn range_header_formats_inclusive_end() {
        assert_eq!(range_header("REST", "k", 0, 100).unwrap(), "bytes=0-99");
        assert_eq!(range_header("S3", "k", 10, 1).unwrap(), "bytes=10-10");
    }

    #[test]
    fn range_header_rejects_overflow() {
        let err = range_header("REST", "k", u64::MAX, 2)
            .unwrap_err()
            .to_string();
        assert!(err.contains("overflows u64"), "got: {err}");
    }

    #[test]
    fn valid_content_length() {
        let headers = headers_with("content-length", "42");
        assert_eq!(extract_content_length(&headers, "test").unwrap(), 42);
    }

    #[test]
    fn zero_content_length() {
        let headers = headers_with("content-length", "0");
        assert_eq!(extract_content_length(&headers, "test").unwrap(), 0);
    }

    #[test]
    fn missing_content_length() {
        let headers = http::HeaderMap::new();
        let err = extract_content_length(&headers, "test")
            .unwrap_err()
            .to_string();
        assert!(err.contains("missing Content-Length"), "got: {err}");
    }

    #[test]
    fn non_numeric_content_length() {
        let headers = headers_with("content-length", "garbage");
        let err = extract_content_length(&headers, "test")
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid Content-Length"), "got: {err}");
    }

    #[test]
    fn negative_content_length() {
        let headers = headers_with("content-length", "-1");
        let err = extract_content_length(&headers, "test")
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid Content-Length"), "got: {err}");
    }

    #[test]
    fn part_concurrency_follows_connections() {
        let env = "VYKAR_TEST_UNSET_PART_CONCURRENCY";
        assert_eq!(part_concurrency(env, None), 8);
        assert_eq!(part_concurrency(env, Some(1)), 4);
        assert_eq!(part_concurrency(env, Some(4)), 16);
        assert_eq!(part_concurrency(env, Some(64)), 32);
    }

    #[test]
    fn build_agent_config_matches_backends() {
        let agent = build_agent(&HttpTimeouts::default(), 7);
        let config = agent.config();
        let t = config.timeouts();
        assert_eq!(t.resolve, Some(HTTP_RESOLVE_TIMEOUT));
        assert_eq!(t.connect, Some(Duration::from_secs(30)));
        assert_eq!(t.send_request, Some(HTTP_SEND_REQUEST_TIMEOUT));
        assert_eq!(t.recv_response, Some(HTTP_RECV_RESPONSE_TIMEOUT));
        assert_eq!(t.send_body, Some(Duration::from_secs(300)));
        assert_eq!(t.recv_body, Some(Duration::from_secs(300)));
        assert_eq!(config.max_idle_connections(), 7);
        assert_eq!(config.max_idle_connections_per_host(), 7);
        assert_eq!(config.max_idle_age(), HTTP_IDLE_AGE);
        assert!(!config.http_status_as_error());
        assert!(matches!(
            config.tls_config().root_certs(),
            ureq::tls::RootCerts::PlatformVerifier
        ));
    }

    #[test]
    fn run_parts_runs_every_index_once() {
        let slots = PartSlots::new(4);
        let seen = Mutex::new(Vec::new());
        let result = run_parts(&slots, 37, |i| {
            seen.lock().unwrap().push(i);
            Ok::<_, ()>(())
        });
        assert_eq!(result, Ok(()));
        let mut seen = seen.into_inner().unwrap();
        seen.sort_unstable();
        assert_eq!(seen, (0..37).collect::<Vec<_>>());

        let slots = PartSlots::new(1);
        let result = run_parts(&slots, 0, |_| -> std::result::Result<(), ()> {
            panic!("no part to send")
        });
        assert_eq!(result, Ok(()));
    }

    #[test]
    fn run_parts_lowest_index_failure_wins() {
        let slots = PartSlots::new(8);
        let barrier = std::sync::Barrier::new(8);
        let result = run_parts(&slots, 8, |i| {
            barrier.wait();
            match i {
                5 => Err(5),
                2 => {
                    std::thread::sleep(Duration::from_millis(50));
                    Err(2)
                }
                _ => Ok(()),
            }
        });
        assert_eq!(result, Err(2));
    }

    #[test]
    fn run_parts_stops_claiming_after_failure() {
        let slots = PartSlots::new(1);
        let prepared = Mutex::new(Vec::new());
        let sent = Mutex::new(Vec::new());
        let result = run_parts_prepared(
            &slots,
            10,
            |i| prepared.lock().unwrap().push(i),
            |i, ()| {
                sent.lock().unwrap().push(i);
                if i == 3 { Err(i) } else { Ok(()) }
            },
        );
        assert_eq!(result, Err(3));
        assert_eq!(prepared.into_inner().unwrap(), [0, 1, 2, 3]);
        assert_eq!(sent.into_inner().unwrap(), [0, 1, 2, 3]);
    }

    #[test]
    fn run_parts_prepare_runs_without_a_slot() {
        let slots = std::sync::Arc::new(PartSlots::new(1));
        let held = slots.acquire();
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = {
            let slots = std::sync::Arc::clone(&slots);
            std::thread::spawn(move || {
                let tx = Mutex::new(tx);
                run_parts_prepared(
                    &slots,
                    1,
                    |i| tx.lock().unwrap().send(i).unwrap(),
                    |_, ()| Ok::<_, ()>(()),
                )
            })
        };
        let prepared = rx.recv_timeout(Duration::from_secs(5));
        drop(held);
        let joined = worker.join();
        assert_eq!(prepared, Ok(0));
        assert_eq!(joined.unwrap(), Ok(()));
    }

    #[test]
    fn run_parts_bounds_in_flight_sends() {
        let slots = PartSlots::new(3);
        let in_flight = AtomicUsize::new(0);
        let max = AtomicUsize::new(0);
        let result = run_parts(&slots, 30, |_| {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            max.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(2));
            in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok::<_, ()>(())
        });
        assert_eq!(result, Ok(()));
        let max = max.load(Ordering::SeqCst);
        assert!((1..=3).contains(&max), "max in flight {max}");
    }

    fn range_get(
        agent: &ureq::Agent,
        url: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Vec<u8>, HttpRetryError> {
        let range = range_header("TEST", "k", offset, length).unwrap();
        let mut resp = agent.get(url).header("Range", &range).call().unwrap();
        read_range_body(&mut resp, "TEST", "k", offset, length)
    }

    fn ok_or_panic(r: std::result::Result<Vec<u8>, HttpRetryError>) -> Vec<u8> {
        r.unwrap_or_else(|e| panic!("{e}"))
    }

    /// `req`'s requested `bytes=a-b` as `(start, end_exclusive)`.
    fn requested(req: &crate::test_http::Request) -> (usize, usize) {
        let (a, b) = req
            .header("range")
            .and_then(|r| r.strip_prefix("bytes="))
            .and_then(|r| r.split_once('-'))
            .unwrap();
        (a.parse().unwrap(), b.parse::<usize>().unwrap() + 1)
    }

    /// A chunked 206 (no Content-Length) carrying `body` in two chunks.
    fn chunked_206(body: &[u8]) -> Vec<u8> {
        let mut out =
            b"HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        let (first, second) = body.split_at(body.len() / 2);
        for chunk in [first, second] {
            if !chunk.is_empty() {
                out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
                out.extend_from_slice(chunk);
                out.extend_from_slice(b"\r\n");
            }
        }
        out.extend_from_slice(b"0\r\n\r\n");
        out
    }

    /// A 206 declaring `declared` bytes and sending `body`.
    fn raw_206(declared: usize, body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {declared}\r\n\r\n")
            .into_bytes();
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn read_range_body_reuses_the_connection() {
        use crate::test_http::{KeepAliveServer, pattern, range_response};
        let object = pattern(4096);
        let served = object.clone();
        let server = KeepAliveServer::start(move |req| range_response(req, &served));
        let agent = build_agent(&HttpTimeouts::default(), 4);
        let url = format!("{}/obj", server.url);
        for (offset, length) in [
            (0u64, 100u64),
            (100, 1000),
            (1100, 1),
            (1101, 2995),
            (0, 4096),
        ] {
            let got = ok_or_panic(range_get(&agent, &url, offset, length));
            let (a, b) = (offset as usize, (offset + length) as usize);
            assert_eq!(got, object[a..b], "range {offset}+{length}");
        }
        assert_eq!(server.connections(), 1);
    }

    #[test]
    fn read_range_body_reuses_a_chunked_connection() {
        use crate::test_http::{KeepAliveServer, pattern};
        let object = pattern(4096);
        let served = object.clone();
        let server = KeepAliveServer::start(move |req| {
            let (a, b) = requested(req);
            chunked_206(&served[a..b])
        });
        let agent = build_agent(&HttpTimeouts::default(), 4);
        let url = format!("{}/obj", server.url);
        for (offset, length) in [(0u64, 100u64), (100, 1000), (7, 1)] {
            let got = ok_or_panic(range_get(&agent, &url, offset, length));
            let (a, b) = (offset as usize, (offset + length) as usize);
            assert_eq!(got, object[a..b], "range {offset}+{length}");
        }
        assert_eq!(server.connections(), 1);
    }

    #[test]
    fn read_range_body_short_body_is_unexpected_eof() {
        use crate::test_http::{KeepAliveServer, pattern};
        let object = pattern(4096);
        let server = KeepAliveServer::start(move |req| {
            let (a, b) = requested(req);
            raw_206(b - a - 5, &object[a..b - 5])
        });
        let agent = build_agent(&HttpTimeouts::default(), 4);
        match range_get(&agent, &format!("{}/obj", server.url), 10, 100) {
            Err(HttpRetryError::BodyIo(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof);
                assert!(e.to_string().contains("short read"), "got: {e}");
            }
            Err(e) => panic!("expected BodyIo, got: {e}"),
            Ok(buf) => panic!("expected a short-read error, got {} bytes", buf.len()),
        }
    }

    #[test]
    fn read_range_body_over_long_body_returns_the_range_unpooled() {
        use crate::test_http::{KeepAliveServer, pattern, range_response};
        let object = pattern(4096);
        let served = object.clone();
        let server = KeepAliveServer::start(move |req| {
            if req.target == "/long" {
                let (a, b) = requested(req);
                raw_206(b - a + 8, &served[a..b + 8])
            } else {
                range_response(req, &served)
            }
        });
        let agent = build_agent(&HttpTimeouts::default(), 4);
        let got = ok_or_panic(range_get(&agent, &format!("{}/long", server.url), 10, 100));
        assert_eq!(got, object[10..110]);
        let got = ok_or_panic(range_get(&agent, &format!("{}/ok", server.url), 0, 50));
        assert_eq!(got, object[..50]);
        assert_eq!(server.connections(), 2);
    }

    #[test]
    fn read_range_body_over_long_chunked_body_returns_the_range_unpooled() {
        use crate::test_http::{KeepAliveServer, pattern, range_response};
        let object = pattern(4096);
        let served = object.clone();
        let server = KeepAliveServer::start(move |req| {
            if req.target == "/long" {
                let (a, b) = requested(req);
                chunked_206(&served[a..b + 8])
            } else {
                range_response(req, &served)
            }
        });
        let agent = build_agent(&HttpTimeouts::default(), 4);
        let got = ok_or_panic(range_get(&agent, &format!("{}/long", server.url), 10, 100));
        assert_eq!(got, object[10..110]);
        let got = ok_or_panic(range_get(&agent, &format!("{}/ok", server.url), 0, 50));
        assert_eq!(got, object[..50]);
        assert_eq!(server.connections(), 2);
    }

    #[test]
    fn read_range_body_reads_no_more_than_the_range_from_a_huge_body() {
        use crate::test_http::{KeepAliveServer, pattern};
        let object = pattern(4096);
        let served = object.clone();
        // Declares 1 GiB, sends exactly the range, then stalls with the socket
        // open: a read past the range would block for the body timeout.
        let server = KeepAliveServer::start(move |req| {
            let (a, b) = requested(req);
            raw_206(1 << 30, &served[a..b])
        });
        let url = format!("{}/obj", server.url);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let agent = build_agent(&HttpTimeouts::default(), 4);
            let _ = tx.send(range_get(&agent, &url, 10, 100).map_err(|e| e.to_string()));
        });
        let got = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("range read must not wait for the rest of the body");
        assert_eq!(got.unwrap(), object[10..110]);
    }

    #[test]
    fn http_tls_uses_platform_verifier() {
        assert!(matches!(
            http_tls_config().root_certs(),
            ureq::tls::RootCerts::PlatformVerifier
        ));
    }
}
