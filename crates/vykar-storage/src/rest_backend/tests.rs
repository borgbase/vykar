use super::*;
use crate::RetryConfig;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

#[test]
fn validate_content_range_accepts_valid_header() {
    RestBackend::validate_content_range("bytes 0-99/1000", 0, 100, "test").unwrap();
}

#[test]
fn validate_content_range_rejects_mismatched_start() {
    let err = RestBackend::validate_content_range("bytes 10-109/1000", 0, 100, "test")
        .unwrap_err()
        .to_string();
    assert!(err.contains("Content-Range mismatch"), "got: {err}");
}

#[test]
fn validate_content_range_rejects_mismatched_length() {
    let err = RestBackend::validate_content_range("bytes 0-49/1000", 0, 100, "test")
        .unwrap_err()
        .to_string();
    assert!(err.contains("Content-Range mismatch"), "got: {err}");
}

#[test]
fn validate_content_range_rejects_end_less_than_start() {
    let err = RestBackend::validate_content_range("bytes 10-5/1000", 10, 100, "test")
        .unwrap_err()
        .to_string();
    assert!(err.contains("overflow or end < start"), "got: {err}");
}

#[test]
fn validate_content_range_rejects_u64_max_end() {
    let header = format!("bytes 0-{}/99999", u64::MAX);
    let err = RestBackend::validate_content_range(&header, 0, 100, "test")
        .unwrap_err()
        .to_string();
    assert!(err.contains("overflow or end < start"), "got: {err}");
}

#[test]
fn validate_content_range_rejects_missing_bytes_prefix() {
    let err = RestBackend::validate_content_range("0-99/1000", 0, 100, "test")
        .unwrap_err()
        .to_string();
    assert!(err.contains("malformed Content-Range"), "got: {err}");
}

// ── Content-hash binding and capability probe ──────────────────────

fn json_response(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    )
}

#[test]
fn unbound_backend_defaults_to_blake2b() {
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    assert_eq!(backend.content_hash(), HashAlgorithm::Blake2b);
}

#[test]
fn binding_the_same_hash_twice_is_a_no_op() {
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    backend.bind_content_hash(HashAlgorithm::Blake3).unwrap();
    backend.bind_content_hash(HashAlgorithm::Blake3).unwrap();
    assert_eq!(backend.content_hash(), HashAlgorithm::Blake3);
}

/// A conflicting rebind means two repositories are sharing one backend,
/// which would upload packs under the wrong header. It must not be
/// silently accepted, and must not silently switch the algorithm either.
#[test]
fn conflicting_rebind_is_rejected_and_keeps_the_first_binding() {
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    backend.bind_content_hash(HashAlgorithm::Blake2b).unwrap();
    let err = backend
        .bind_content_hash(HashAlgorithm::Blake3)
        .unwrap_err()
        .to_string();
    assert!(err.contains("already bound"), "got: {err}");
    assert_eq!(backend.content_hash(), HashAlgorithm::Blake2b);
}

/// A pre-BLAKE3 server answers /health without `hashes`. The client must
/// read that as blake2b-only rather than failing to parse the response.
#[test]
fn legacy_health_response_advertises_blake2b_only() {
    let (url, handle) = mock_server(&json_response(r#"{"status":"ok","version":"0.19.1"}"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let caps = backend.capabilities().unwrap();
    assert_eq!(caps.version, "0.19.1");
    assert_eq!(caps.protocol_version, 0);
    assert!(caps.supports_hash(HashAlgorithm::Blake2b));
    assert!(
        !caps.supports_hash(HashAlgorithm::Blake3),
        "a server that advertises no hashes must not be assumed to do BLAKE3"
    );
    handle.join().unwrap();
}

#[test]
fn new_health_response_advertises_blake3() {
    let (url, handle) = mock_server(&json_response(
        r#"{"status":"ok","version":"0.20.0","protocol_version":2,"hashes":["blake2b","blake3"]}"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let caps = backend.capabilities().unwrap();
    assert_eq!(caps.protocol_version, 2);
    assert!(caps.supports_hash(HashAlgorithm::Blake3));
    handle.join().unwrap();
}

/// A *newer* server may advertise an algorithm this binary has never heard
/// of. That must not fail deserialization of the whole response.
#[test]
fn unknown_advertised_hash_does_not_break_parsing() {
    let (url, handle) = mock_server(&json_response(
        r#"{"status":"ok","version":"9.9.9","protocol_version":7,"hashes":["blake2b","blake3","future9"]}"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let caps = backend.capabilities().unwrap();
    assert!(caps.supports_hash(HashAlgorithm::Blake3));
    handle.join().unwrap();
}

/// Pack uploads carry the header matching the bound algorithm, and the
/// value is the pack key's own hex — `put_bytes` never rehashes a pack.
#[test]
fn pack_upload_header_follows_the_bound_hash() {
    for (algo, expected_header) in [
        (HashAlgorithm::Blake2b, "x-content-blake2b"),
        (HashAlgorithm::Blake3, "x-content-blake3"),
    ] {
        let hex = "ab".to_string() + &"cd".repeat(31);
        let key = format!("packs/ab/{hex}");
        let (url, request_line) =
            capture_request("HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        backend.bind_content_hash(algo).unwrap();

        backend.put(&key, b"pack bytes").unwrap();

        let request = request_line.join().unwrap().to_ascii_lowercase();
        assert!(
            request.contains(&format!("{expected_header}: {hex}")),
            "{algo}: expected `{expected_header}: {hex}` in request:\n{request}"
        );
        let other = match algo {
            HashAlgorithm::Blake2b => "x-content-blake3",
            HashAlgorithm::Blake3 => "x-content-blake2b",
        };
        assert!(
            !request.contains(other),
            "{algo}: both digest headers were sent, which the server rejects:\n{request}"
        );
    }
}

fn hex_digest(algo: HashAlgorithm, data: &[u8]) -> String {
    let mut hasher = Hasher256::new(algo);
    hasher.update(data);
    hasher.finalize_hex()
}

/// Under a BLAKE3 binding the server is known to verify BLAKE3, so a
/// non-pack object goes up under it without a probe.
#[test]
fn non_pack_upload_is_blake3_under_a_blake3_binding() {
    let (url, request_line) = capture_request("HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    backend.bind_content_hash(HashAlgorithm::Blake3).unwrap();

    let data = b"repository config bytes";
    backend.put("config", data).unwrap();

    let request = request_line.join().unwrap().to_ascii_lowercase();
    assert!(
        request.contains(&format!(
            "x-content-blake3: {}",
            hex_digest(HashAlgorithm::Blake3, data)
        )),
        "got:\n{request}"
    );
    assert!(!request.contains("x-content-blake2b"), "got:\n{request}");
}

/// Unbound (or v2-bound), the header follows `/health`: BLAKE3 when
/// advertised, BLAKE2b for a pre-0.20 server or a failed probe.
#[test]
fn non_pack_upload_header_follows_the_server_capabilities() {
    const LEGACY: &str = r#"{"status":"ok","version":"0.19.0"}"#;
    let data = b"repository index bytes";
    let b2 = hex_digest(HashAlgorithm::Blake2b, data);
    let b3 = hex_digest(HashAlgorithm::Blake3, data);
    for (health, bind, expected) in [
        (Some(HEALTH_PARTS), None, format!("x-content-blake3: {b3}")),
        (
            Some(HEALTH_PARTS),
            Some(HashAlgorithm::Blake2b),
            format!("x-content-blake3: {b3}"),
        ),
        (Some(LEGACY), None, format!("x-content-blake2b: {b2}")),
        (None, None, format!("x-content-blake2b: {b2}")),
    ] {
        let (url, seen) = routing_server(move |line| {
            if line.starts_with("GET /health") {
                health.map_or_else(|| empty("404 Not Found"), json_response)
            } else {
                empty("201 Created")
            }
        });
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        if let Some(algo) = bind {
            backend.bind_content_hash(algo).unwrap();
        }
        backend.put("index", data).unwrap();
        backend.put("index", data).unwrap();

        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            count(&seen, |s| s.line.starts_with("GET /health")),
            1,
            "{seen:#?}"
        );
        let puts: Vec<_> = seen.iter().filter(|s| is_whole(s)).collect();
        assert_eq!(puts.len(), 2, "{seen:#?}");
        for put in puts {
            let head = put.head.to_ascii_lowercase();
            assert!(head.contains(&expected), "{health:?}: got\n{head}");
        }
    }
}

/// A 400 must carry the server's own message. Without this the old-server
/// rejection reaches the user as a bare "HTTP 400".
#[test]
fn post_json_4xx_includes_the_server_message() {
    let body = "protocol version 2 not supported; server supports <= 1";
    let (url, handle) = mock_server(&format!(
        "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let err = backend
        .repack(&RepackPlanRequest::new(Vec::new(), HashAlgorithm::Blake3))
        .unwrap_err()
        .to_string();
    assert_eq!(err, format!("REST repack: HTTP 400: {body}"));
    handle.join().unwrap();
}

#[test]
fn plain_get_sends_no_if_none_match() {
    let (url, request) = capture_request("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(backend.get("index").unwrap(), Some(b"ok".to_vec()));
    let request = request.join().unwrap();
    assert!(
        !request.to_ascii_lowercase().contains("if-none-match"),
        "got:\n{request}"
    );
}

#[test]
fn list_requests_plain_listing() {
    let (url, request) = capture_request(&json_response(r#"["config"]"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(backend.list("").unwrap(), vec!["config".to_string()]);
    let request = request.join().unwrap();
    assert!(request.starts_with("GET /?list "), "got:\n{request}");
}

#[test]
fn list_sized_parses_sized_and_plain_listings() {
    let (url, request) = capture_request(&json_response(r#"[{"key":"packs/ab/x","size":42}]"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(
        backend.list_sized("packs").unwrap(),
        vec![ListedObject {
            key: "packs/ab/x".into(),
            size: Some(42),
            mtime: None,
        }]
    );
    let request = request.join().unwrap();
    assert!(
        request.starts_with("GET /packs?list&sized "),
        "got:\n{request}"
    );

    // An old server ignores `sized` and returns bare keys.
    let (url, request) = capture_request(&json_response(r#"["config","index"]"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(
        backend.list_sized("").unwrap(),
        vec![
            ListedObject {
                key: "config".into(),
                size: None,
                mtime: None,
            },
            ListedObject {
                key: "index".into(),
                size: None,
                mtime: None,
            },
        ]
    );
    let request = request.join().unwrap();
    assert!(request.starts_with("GET /?list&sized "), "got:\n{request}");
}

#[test]
fn list_tree_meta_requests_and_parses_mtime() {
    let (url, request) = capture_request(&json_response(
        r#"[{"key":"packs/00/a","size":1,"mtime_ms":1700000000123},{"key":"packs/ff/b","size":2}]"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(
        backend.list_tree_meta("packs/").unwrap(),
        vec![
            ListedObject {
                key: "packs/00/a".into(),
                size: Some(1),
                mtime: Some(std::time::UNIX_EPOCH + Duration::from_millis(1_700_000_000_123)),
            },
            // A server older than `&mtime` omits `mtime_ms`.
            ListedObject {
                key: "packs/ff/b".into(),
                size: Some(2),
                mtime: None,
            },
        ]
    );
    let request = request.join().unwrap();
    assert!(
        request.starts_with("GET /packs/?list&sized&mtime "),
        "got:\n{request}"
    );
}

/// The tree listing gets one attempt (compact falls back per shard);
/// `list_sized` keeps the configured retries.
#[test]
fn list_tree_meta_is_not_retried() {
    let (url, seen) = routing_server(|_| empty("500 Internal Server Error"));
    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();
    assert!(backend.list_tree_meta("packs/").is_err());
    assert_eq!(seen.lock().unwrap().len(), 1);

    let (url, seen) = routing_server(|_| empty("500 Internal Server Error"));
    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();
    assert!(backend.list_sized("packs/00/").is_err());
    assert!(seen.lock().unwrap().len() > 1);
}

#[test]
fn batch_delete_keys_only_never_sends_cleanup_dirs() {
    let (url, request) = capture_request(&empty("204 No Content"));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    backend
        .delete_keys(&["packs/ab/x".into()], BatchDeleteScope::KeysOnly)
        .unwrap();
    let request = request.join().unwrap();
    assert!(
        request.starts_with("POST /?batch-delete "),
        "got:\n{request}"
    );
}

#[test]
fn batch_delete_whole_repository_sends_cleanup_dirs() {
    let (url, request) = capture_request(&empty("204 No Content"));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    backend
        .delete_keys(&["packs/ab/x".into()], BatchDeleteScope::WholeRepository)
        .unwrap();
    let request = request.join().unwrap();
    assert!(
        request.starts_with("POST /?batch-delete&cleanup-dirs "),
        "got:\n{request}"
    );
}

#[test]
fn batch_delete_keys_only_with_no_keys_sends_nothing() {
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    backend
        .delete_keys(&[], BatchDeleteScope::KeysOnly)
        .unwrap();
}

#[test]
fn batch_delete_cleanup_dirs_only_on_the_final_chunk() {
    let keys: Vec<String> = (0..100_001).map(|i| format!("k{i}")).collect();
    let lines = |scope| {
        let (url, seen) = routing_server(|_| empty("204 No Content"));
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        backend.delete_keys(&keys, scope).unwrap();
        let lines: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.line.clone())
            .collect();
        lines
    };
    assert_eq!(
        lines(BatchDeleteScope::KeysOnly),
        vec!["POST /?batch-delete", "POST /?batch-delete"]
    );
    assert_eq!(
        lines(BatchDeleteScope::WholeRepository),
        vec!["POST /?batch-delete", "POST /?batch-delete&cleanup-dirs"]
    );
}

#[test]
fn object_sizes_posts_one_request_per_directory() {
    let (url, request) = capture_request(&json_response("[7,null]"));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let keys = vec!["packs/ab/x".to_string(), "packs/cd/y".to_string()];
    assert_eq!(backend.object_sizes(&keys).unwrap(), vec![Some(7), None]);
    let request = request.join().unwrap();
    assert!(request.starts_with("POST /packs?sizes "), "got:\n{request}");
}

/// An old server answers the unknown `?sizes` POST with 400. That fails
/// the call (the caller falls back) and is remembered: `offers` turns
/// false and a second call sends no request, so the probe costs one
/// request per backend.
#[test]
fn object_sizes_on_an_old_server_fails_once_and_stops_offering() {
    let (url, server) = mock_server("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let keys = vec!["packs/ab/x".to_string()];
    assert!(backend.offers(ServerOp::ObjectSizes));
    let err = backend.object_sizes(&keys).unwrap_err();
    assert!(!matches!(err, VykarError::UnsupportedBackend(_)), "{err}");
    assert!(!backend.offers(ServerOp::ObjectSizes));
    // The mock serves one response; a second request would fail
    // differently (connection refused) or hang the join below.
    let again = backend.object_sizes(&keys).unwrap_err().to_string();
    assert!(again.contains("predates"), "{again}");
    server.join().unwrap();
}

/// The accessors and the offers that need no `/health` do no I/O.
#[test]
fn server_ops_and_batch_delete_need_no_request() {
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    assert!(backend.batch_delete().is_some());
    let server = backend.server_ops().expect("a server is behind REST");
    assert!(server.offers(ServerOp::VerifyPacks));
    assert!(server.offers(ServerOp::ListTree));
    assert!(server.offers(ServerOp::ObjectSizes));
    assert!(backend.probed.get().is_none(), "no /health probe was made");
}

/// Server-side repack is offered only when `/health` advertises it: not
/// by a 0.24-style server, not after a failed probe.
#[test]
fn repack_is_offered_only_when_advertised() {
    let (url, server) = mock_server(&json_response(
        r#"{"status":"ok","version":"0.25.0","protocol_version":2,"repack":true}"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert!(backend.offers(ServerOp::Repack));
    assert!(!backend.offers(ServerOp::RepackTrailer));
    server.join().unwrap();

    let (url, server) = mock_server(&json_response(
        r#"{"status":"ok","version":"0.24.0","protocol_version":2,"hashes":["blake2b","blake3"]}"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert!(!backend.offers(ServerOp::Repack));
    server.join().unwrap();

    let (url, server) = mock_server(&empty("500 Internal Server Error"));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert!(!backend.offers(ServerOp::Repack));
    server.join().unwrap();
}

/// `append_only` follows `/health`: true when advertised, false when the
/// field is absent or the probe failed. Probed once for any number of calls.
#[test]
fn append_only_is_read_from_the_probe() {
    for (health, expected) in [
        (
            json_response(
                r#"{"status":"ok","version":"0.25.0","protocol_version":2,"append_only":true}"#,
            ),
            true,
        ),
        (
            json_response(r#"{"status":"ok","version":"0.24.0","protocol_version":2}"#),
            false,
        ),
        (empty("500 Internal Server Error"), false),
    ] {
        let (url, seen) = routing_server(move |_: &str| health.clone());
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        let server = backend.server_ops().expect("a server is behind REST");
        assert_eq!(server.append_only(), expected);
        assert_eq!(server.append_only(), expected);
        let seen = seen.lock().unwrap().clone();
        assert_eq!(count(&seen, |s| s.line.starts_with("GET /health")), 1);
        assert_eq!(seen.len(), 1);
    }
}

fn trailer_op(trailer: Option<Vec<u8>>) -> vykar_protocol::RepackOperationRequest {
    vykar_protocol::RepackOperationRequest {
        source_pack: format!("packs/ab/{}", "ab".repeat(32)),
        keep_blobs: vec![vykar_protocol::RepackBlobRef {
            offset: 13,
            length: 5,
        }],
        delete_after: false,
        trailer,
    }
}

fn trailer_plan() -> RepackPlanRequest {
    RepackPlanRequest::new(
        vec![trailer_op(Some(b"TRAILER".to_vec()))],
        HashAlgorithm::Blake3,
    )
}

/// A trailer plan goes only to a server that advertises `repack_trailer`:
/// otherwise it is refused locally after the `/health` probe, and the
/// POST is never sent. The error is not `UnsupportedBackend`: callers ask
/// `offers(ServerOp::RepackTrailer)` instead of reading errors.
#[test]
fn repack_with_a_trailer_needs_repack_trailer() {
    for health in [
        json_response(r#"{"status":"ok","version":"0.25.0","protocol_version":2,"repack":true}"#),
        json_response(
            r#"{"status":"ok","version":"0.24.0","protocol_version":2,"hashes":["blake2b","blake3"]}"#,
        ),
        empty("500 Internal Server Error"),
    ] {
        let (url, server) = capture_request(&health);
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        let err = backend.repack(&trailer_plan()).unwrap_err();
        assert!(!matches!(err, VykarError::UnsupportedBackend(_)), "{err:?}");
        assert!(err.to_string().contains("repack_trailer"), "got: {err}");
        let request = server.join().unwrap();
        assert!(request.starts_with("GET /health "), "got: {request}");
    }
}

/// A plan without a trailer needs no probe: today's plans cost no extra
/// round trip.
#[test]
fn repack_without_a_trailer_needs_no_probe() {
    let (url, server) = capture_request(&json_response(r#"{"completed":[]}"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let resp = backend
        .repack(&RepackPlanRequest::new(vec![], HashAlgorithm::Blake3))
        .unwrap();
    assert!(resp.completed.is_empty());
    let request = server.join().unwrap();
    assert!(request.starts_with("POST /?repack "), "got: {request}");
}

#[test]
fn repack_with_a_trailer_is_sent_when_advertised() {
    let (url, server) = mock_server_multi(vec![
        json_response(
            r#"{"status":"ok","version":"0.25.0","protocol_version":3,"repack":true,"repack_trailer":true}"#,
        ),
        json_response(r#"{"completed":[]}"#),
    ]);
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    backend.repack(&trailer_plan()).unwrap();
    server.join().unwrap();
}

/// A trailer added after `RepackPlanRequest::new` leaves the version at 2;
/// the client refuses before any connection (port 1 refuses them all).
#[test]
fn repack_refuses_a_trailer_below_protocol_3() {
    let mut plan = RepackPlanRequest::new(vec![trailer_op(None)], HashAlgorithm::Blake3);
    plan.operations.first_mut().unwrap().trailer = Some(b"T".to_vec());
    let backend = RestBackend::new("http://127.0.0.1:1", None, no_retry(), None).unwrap();
    let err = backend.repack(&plan).unwrap_err().to_string();
    assert!(err.contains("requires protocol version >= 3"), "got: {err}");
    assert!(backend.probed.get().is_none(), "no /health probe was made");
}

#[test]
fn object_sizes_rejects_a_short_answer() {
    let (url, server) = mock_server(&json_response("[7]"));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let keys = vec!["packs/ab/x".to_string(), "packs/ab/y".to_string()];
    let err = backend.object_sizes(&keys).unwrap_err().to_string();
    assert!(err.contains("1 sizes for 2 keys"), "{err}");
    server.join().unwrap();
}

// ── Pack part uploads ──────────────────────────────────────────────

/// One request as a [`routing_server`] saw it.
#[derive(Debug, Clone)]
struct Seen {
    /// `METHOD /path?query`
    line: String,
    head: String,
    body: Vec<u8>,
}

type Routes = dyn Fn(&str) -> String + Send + Sync;

/// A keep-alive HTTP server that answers each request with `route(line)`
/// (line = `METHOD /path?query`) on a thread per connection, recording
/// every request.
fn routing_server(
    route: impl Fn(&str) -> String + Send + Sync + 'static,
) -> (String, std::sync::Arc<std::sync::Mutex<Vec<Seen>>>) {
    use std::sync::{Arc, Mutex};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let route: Arc<Routes> = Arc::new(route);
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let log = log.clone();
            let route = route.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut head = String::new();
                    let mut content_length = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            content_length = v.trim().parse().unwrap_or(0);
                        }
                        let done = line.trim().is_empty();
                        head.push_str(&line);
                        if done {
                            break;
                        }
                    }
                    let mut body = vec![0u8; content_length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    let line = head
                        .lines()
                        .next()
                        .unwrap_or("")
                        .rsplit_once(' ')
                        .map_or("", |(l, _)| l)
                        .to_string();
                    let response = route(&line);
                    log.lock().unwrap().push(Seen { line, head, body });
                    if stream.write_all(response.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (url, seen)
}

fn empty(status: &str) -> String {
    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n")
}

fn with_body(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// A backend whose server answers `/health` like an old server and
/// everything else with `response`.
fn refusing_backend(
    response: String,
    retry: RetryConfig,
) -> (RestBackend, std::sync::Arc<std::sync::Mutex<Vec<Seen>>>) {
    let (url, seen) = routing_server(move |line: &str| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_OLD)
        } else {
            response.clone()
        }
    });
    (RestBackend::new(&url, None, retry, None).unwrap(), seen)
}

/// Every status site reports "HTTP {status}: <server text>" behind a
/// single "REST <op>: " prefix.
#[test]
fn error_status_body_reaches_the_message_once_prefixed() {
    const B: &str = "HTTP 403: append-only: cannot overwrite immutable object";
    type Call = fn(&RestBackend) -> VykarError;
    let rows: [(Call, &str); 9] = [
        (|b| b.put("config", b"x").unwrap_err(), "PUT config"),
        (|b| b.get("config").unwrap_err(), "GET config"),
        (|b| b.delete("config").unwrap_err(), "DELETE config"),
        (|b| b.list("snapshots").unwrap_err(), "LIST snapshots"),
        (
            |b| b.get_range("config", 0, 10).unwrap_err(),
            "GET_RANGE config",
        ),
        (|b| b.create_dir("packs/ab").unwrap_err(), "MKDIR packs/ab"),
        (|b| ServerOps::init(b).unwrap_err(), "INIT"),
        (
            |b| {
                BatchDelete::delete_keys(b, &["a/b".into()], BatchDeleteScope::KeysOnly)
                    .unwrap_err()
            },
            "batch-delete",
        ),
        (
            |b| b.put_if_absent_raw("k", b"x").unwrap_err(),
            "PUT_IF_ABSENT k",
        ),
    ];
    for (call, context) in rows {
        let (backend, _seen) = refusing_backend(
            with_body(
                "403 Forbidden",
                "append-only: cannot overwrite immutable object",
            ),
            no_retry(),
        );
        let err = call(&backend);
        assert!(matches!(err, VykarError::Other(_)), "{context}: {err:?}");
        assert_eq!(err.to_string(), format!("REST {context}: {B}"));
    }
}

/// The body changes only the message: a 409 stays permanent, a 503 is
/// still retried.
#[test]
fn error_status_keeps_retry_classification() {
    let body = "index head index.h/2 exists with other bytes; heads are write-once";
    let (backend, seen) = refusing_backend(with_body("409 Conflict", body), fast_retry());
    let err = backend.put("index.h/2", b"x").unwrap_err().to_string();
    assert_eq!(err, format!("REST PUT index.h/2: HTTP 409: {body}"));
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, |s| s.line.starts_with("PUT ")), 1, "{seen:#?}");

    let (backend, seen) = refusing_backend(
        with_body("503 Service Unavailable", "service busy"),
        fast_retry(),
    );
    let err = backend.put("config", b"x").unwrap_err().to_string();
    assert!(err.contains("HTTP 503: service busy"), "got: {err}");
    assert_eq!(err.matches("REST PUT").count(), 1, "got: {err}");
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, |s| s.line.starts_with("PUT ")), 3, "{seen:#?}");
}

/// A 404 body is never read, nor is a HEAD's (it has none).
#[test]
fn not_found_and_head_errors_read_no_body() {
    let (backend, _seen) = refusing_backend(with_body("404 Not Found", "SECRET-BODY"), no_retry());
    let err = backend.list("snapshots").unwrap_err().to_string();
    assert_eq!(err, "REST LIST snapshots: HTTP 404");

    let (backend, _seen) = refusing_backend(empty("403 Forbidden"), no_retry());
    let err = backend.exists("config").unwrap_err().to_string();
    assert_eq!(err, "REST HEAD config: HTTP 403");
    let err = backend.size("config").unwrap_err().to_string();
    assert_eq!(err, "REST HEAD config: HTTP 403");
}

/// Line breaks, ESC and other control characters in a body become
/// single spaces: the snippet is one line of plain text.
#[test]
fn body_snippet_is_one_line_without_control_characters() {
    let (backend, _seen) = refusing_backend(
        with_body(
            "400 Bad Request",
            "line one\n  line two\r\n\x1b[31mred\x1b[0m\t end\n",
        ),
        no_retry(),
    );
    let err = backend.put("config", b"x").unwrap_err().to_string();
    assert_eq!(
        err,
        "REST PUT config: HTTP 400: line one line two [31mred [0m end"
    );
}

/// A refused completion carries the server's text once, behind the
/// pack's single "REST PUT" prefix.
#[test]
fn failed_completion_reports_the_server_text() {
    let body = "checksum mismatch: expected aa, got bb";
    let (url, _seen) = routing_server(move |line: &str| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_PARTS)
        } else if line.starts_with("PUT ") && line.contains("upload=") {
            empty("204 No Content")
        } else if line.starts_with("POST ") && line.contains("?complete") {
            with_body("409 Conflict", body)
        } else {
            empty("201 Created")
        }
    });
    let backend = parts_backend(&url, no_retry());
    backend.parts_proven.store(true, Ordering::Relaxed);
    let (key, data) = test_pack(3000);
    let err = backend
        .put_pack(&key, crate::PackData::new(data))
        .unwrap_err()
        .to_string();
    assert_eq!(
        err,
        format!(
            "REST PUT {key}: complete: HTTP 409: {body} (the pack buffer was already \
             released, so it cannot be resent whole)"
        )
    );
}

const HEALTH_PARTS: &str = r#"{"status":"ok","version":"0.21.0","protocol_version":2,"hashes":["blake2b","blake3"],"pack_parts":true}"#;
const HEALTH_OLD: &str =
    r#"{"status":"ok","version":"0.20.0","protocol_version":2,"hashes":["blake2b","blake3"]}"#;

/// Route: `/health` answers `health`; part PUTs and completions get
/// `part` / `complete`; whole PUTs get `whole`.
fn pack_routes(
    health: &'static str,
    part: &'static str,
    complete: &'static str,
    whole: &'static str,
) -> impl Fn(&str) -> String + Send + Sync + 'static {
    move |line| {
        if line.starts_with("GET /health") {
            json_response(health)
        } else if line.starts_with("PUT ") && line.contains("upload=") {
            empty(part)
        } else if line.starts_with("POST ") && line.contains("?complete") {
            empty(complete)
        } else {
            empty(whole)
        }
    }
}

fn test_pack(len: usize) -> (String, Vec<u8>) {
    let data: Vec<u8> = (0..len).map(|i| (i % 253) as u8).collect();
    let hex = vykar_types::pack_id::PackId::compute(&data, HashAlgorithm::Blake3).to_hex();
    (format!("packs/{}/{hex}", &hex[..2]), data)
}

fn parts_backend(url: &str, retry: RetryConfig) -> RestBackend {
    let mut backend = RestBackend::new(url, None, retry, None).unwrap();
    backend.part_size = 1000;
    backend.bind_content_hash(HashAlgorithm::Blake3).unwrap();
    backend
}

fn count(seen: &[Seen], pred: impl Fn(&Seen) -> bool) -> usize {
    seen.iter().filter(|s| pred(s)).count()
}
fn is_part(s: &Seen) -> bool {
    s.line.starts_with("PUT ") && s.line.contains("upload=")
}
fn is_whole(s: &Seen) -> bool {
    s.line.starts_with("PUT ") && !s.line.contains('?')
}

#[test]
fn pack_goes_up_in_parts_when_the_server_advertises_them() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "201 Created",
        "500 Internal Server Error",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3500);
    backend.put(&key, &data).unwrap();

    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, |s| s.line.starts_with("GET /health")), 1);
    assert_eq!(count(&seen, is_whole), 0, "{seen:#?}");
    // 4 near-equal parts, each body the matching slice of the pack.
    let mut parts: Vec<(usize, Vec<u8>)> = seen
        .iter()
        .filter(|s| is_part(s))
        .map(|s| {
            assert!(s.line.contains("&total=3500"), "{}", s.line);
            let offset = s.line.split("offset=").nth(1).unwrap();
            let offset: usize = offset.split('&').next().unwrap().parse().unwrap();
            (offset, s.body.clone())
        })
        .collect();
    parts.sort();
    assert_eq!(parts.len(), 4);
    let mut assembled = Vec::new();
    for (offset, body) in &parts {
        assert_eq!(*offset, assembled.len());
        assembled.extend_from_slice(body);
    }
    assert_eq!(assembled, data);
    // One token for the whole upload, and the completion carries the
    // pack's digest under the repository's header.
    let token = |line: &str| line.split("upload=").nth(1).unwrap()[..32].to_string();
    let tokens: std::collections::HashSet<String> = seen
        .iter()
        .filter(|s| s.line.contains("upload="))
        .map(|s| token(&s.line))
        .collect();
    assert_eq!(tokens.len(), 1);
    let completion = seen.iter().find(|s| s.line.contains("?complete")).unwrap();
    let hex = key.rsplit('/').next().unwrap();
    assert!(
        completion
            .head
            .to_ascii_lowercase()
            .contains(&format!("x-content-blake3: {hex}")),
        "{}",
        completion.head
    );
    assert_eq!(
        seen.last().unwrap().line,
        completion.line,
        "completion comes after every part"
    );
}

#[test]
fn old_server_gets_whole_puts_and_is_probed_once() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_OLD,
        "500 Internal Server Error",
        "500 Internal Server Error",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    for len in [3000, 4000] {
        let (key, data) = test_pack(len);
        backend.put(&key, &data).unwrap();
    }
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, |s| s.line.starts_with("GET /health")), 1);
    assert_eq!(count(&seen, is_whole), 2);
    assert_eq!(count(&seen, |s| s.line.contains("upload=")), 0);
}

/// Small packs and non-pack objects never trigger the probe.
#[test]
fn small_objects_skip_the_probe() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "201 Created",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(1000);
    backend.put(&key, &data).unwrap();
    backend.put("index", &[0u8; 5000]).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "{seen:#?}");
    assert_eq!(count(&seen, is_whole), 2);
}

#[test]
fn explicit_capability_call_is_reused() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "201 Created",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    assert!(backend.capabilities().unwrap().pack_parts);
    let (key, data) = test_pack(3000);
    backend.put(&key, &data).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, |s| s.line.starts_with("GET /health")), 1);
    assert_eq!(count(&seen, is_part), 3);
}

/// A refused part (4xx) falls back to a whole PUT and turns the part
/// path off for the rest of the backend's life.
#[test]
fn refused_part_falls_back_and_disables_parts() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "400 Bad Request",
        "201 Created",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put(&key, &data).unwrap();
    let (key2, data2) = test_pack(4000);
    backend.put(&key2, &data2).unwrap();

    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 2);
    assert_eq!(count(&seen, |s| s.line.contains("?complete")), 0);
    let second_pack_parts = count(&seen, |s| is_part(s) && s.line.contains(&key2));
    assert_eq!(second_pack_parts, 0, "parts disabled after a refusal");
}

/// A transient failure (5xx after retries) falls back for that pack only.
#[test]
fn transient_part_failure_falls_back_for_that_pack_only() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "503 Service Unavailable",
        "201 Created",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put(&key, &data).unwrap();
    let (key2, data2) = test_pack(4000);
    backend.put(&key2, &data2).unwrap();

    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 2);
    assert!(count(&seen, |s| is_part(s) && s.line.contains(&key2)) > 0);
}

#[test]
fn failed_completion_falls_back_to_a_whole_put() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "404 Not Found",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put(&key, &data).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_part), 3);
    assert_eq!(count(&seen, is_whole), 1);
    assert!(is_whole(seen.last().unwrap()));
}

/// `put_pack` keeps the whole-PUT fallback through the completion until
/// one completion has succeeded on the backend.
#[test]
fn pack_put_keeps_the_fallback_until_a_completion_succeeded() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "404 Not Found",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put_pack(&key, crate::PackData::new(data)).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_part), 3);
    assert!(is_whole(seen.last().unwrap()), "{seen:#?}");
}

/// Once completions are known to work, `put_pack` releases the buffer
/// before completing, so a failed completion is the upload's error and
/// is never answered with a whole PUT.
#[test]
fn pack_put_after_a_completion_surfaces_a_failed_completion() {
    let complete_ok = std::sync::Arc::new(AtomicBool::new(true));
    let flag = std::sync::Arc::clone(&complete_ok);
    let (url, seen) = routing_server(move |line: &str| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_PARTS)
        } else if line.starts_with("PUT ") && line.contains("upload=") {
            empty("204 No Content")
        } else if line.starts_with("POST ") && line.contains("?complete") {
            if flag.load(Ordering::Relaxed) {
                empty("201 Created")
            } else {
                empty("404 Not Found")
            }
        } else {
            empty("201 Created")
        }
    });
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put_pack(&key, crate::PackData::new(data)).unwrap();

    let (key2, data2) = test_pack(3500);
    backend
        .put_pack(&key2, crate::PackData::new(data2))
        .unwrap();
    complete_ok.store(false, Ordering::Relaxed);
    let (key3, data3) = test_pack(4000);
    let err = backend
        .put_pack(&key3, crate::PackData::new(data3))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("404") && err.contains("released"),
        "got: {err}"
    );

    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 0, "{seen:#?}");
    assert_eq!(count(&seen, |s| s.line.contains("?complete")), 3);
    assert_eq!(count(&seen, |s| is_part(s) && s.line.contains(&key3)), 4);
}

/// A part failure still falls back to a whole PUT from `put_pack`,
/// with the buffer still held.
#[test]
fn pack_put_part_failure_falls_back() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "503 Service Unavailable",
        "201 Created",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    backend.parts_proven.store(true, Ordering::Relaxed);
    let (key, data) = test_pack(3500);
    backend.put_pack(&key, crate::PackData::new(data)).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 1, "{seen:#?}");
    assert_eq!(count(&seen, |s| s.line.contains("?complete")), 0);
}

/// Unproven, the buffer is held through the completion; once a
/// completion succeeded, it is released before the next one is sent.
#[test]
fn pack_put_releases_before_completion_once_proven() {
    use std::sync::{Arc, Mutex};
    let released = Arc::new(AtomicBool::new(false));
    let at_completion: Arc<Mutex<Vec<bool>>> = Arc::default();
    let (flag, log) = (Arc::clone(&released), Arc::clone(&at_completion));
    let (url, _seen) = routing_server(move |line: &str| {
        if line.starts_with("POST ") && line.contains("?complete") {
            log.lock().unwrap().push(flag.load(Ordering::SeqCst));
        }
        pack_routes(HEALTH_PARTS, "204 No Content", "201 Created", "201 Created")(line)
    });
    let backend = parts_backend(&url, no_retry());
    for len in [3000, 3500] {
        released.store(false, Ordering::SeqCst);
        let (key, data) = test_pack(len);
        let flag = Arc::clone(&released);
        let data = crate::PackData::with_release(data, move || {
            flag.store(true, Ordering::SeqCst);
        });
        backend.put_pack(&key, data).unwrap();
        assert!(released.load(Ordering::SeqCst));
    }
    assert_eq!(*at_completion.lock().unwrap(), [false, true]);
}

/// `put_owned` keeps the `put` contract on a proven backend: a failed
/// completion falls back to a whole PUT.
#[test]
fn put_owned_keeps_whole_fallback_when_proven() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "204 No Content",
        "404 Not Found",
        "201 Created",
    ));
    let backend = parts_backend(&url, no_retry());
    backend.parts_proven.store(true, Ordering::Relaxed);
    let (key, data) = test_pack(3000);
    backend.put_owned(&key, data).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_part), 3);
    assert!(is_whole(seen.last().unwrap()), "{seen:#?}");
}

/// When the fallback PUT fails too, its error is what the caller sees.
#[test]
fn fallback_failure_is_surfaced() {
    let (url, _seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "413 Payload Too Large",
        "201 Created",
        "413 Payload Too Large",
    ));
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    let err = backend.put(&key, &data).unwrap_err().to_string();
    assert!(err.contains("413"), "got: {err}");
}

/// A failed probe is "not supported", never an upload error.
#[test]
fn failed_probe_means_whole_puts() {
    let (url, seen) = routing_server(|line: &str| {
        if line.starts_with("GET /health") {
            empty("500 Internal Server Error")
        } else {
            empty("201 Created")
        }
    });
    let backend = parts_backend(&url, no_retry());
    let (key, data) = test_pack(3000);
    backend.put(&key, &data).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 1);
    assert_eq!(count(&seen, |s| s.line.contains("upload=")), 0);
}

/// Serve one canned response and hand back the full request text.
fn capture_request(response: &str) -> (String, std::thread::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let response = response.to_string();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let request = read_request(&mut reader);
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
        request
    });
    (url, handle)
}

/// Read the request head and drain the body by Content-Length, returning
/// the raw head. Draining matters: closing a socket with unread inbound
/// bytes sends RST, and Windows then discards any response the client has
/// not read yet (os errors 10053/10054).
fn read_request(reader: &mut BufReader<TcpStream>) -> String {
    let mut request = String::new();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
        let done = line.trim().is_empty();
        request.push_str(&line);
        if done {
            break;
        }
    }
    let mut body = vec![0u8; content_length];
    let _ = reader.read_exact(&mut body);
    request
}

/// Spin up a TCP listener that responds with a canned HTTP response to
/// the first request, then return the listener's URL and a join handle.
fn mock_server(response: &str) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let response = response.to_string();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        read_request(&mut reader);
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
    });
    (url, handle)
}

/// Spin up a TCP listener that serves multiple sequential requests.
/// Each entry in `responses` is served to one request in order.
fn mock_server_multi(responses: Vec<String>) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let handle = std::thread::spawn(move || {
        for response in &responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            read_request(&mut reader);
            stream.write_all(response.as_bytes()).unwrap();
            stream.flush().unwrap();
            // Drop stream to close connection (important for truncation tests)
            drop(stream);
        }
    });
    (url, handle)
}

/// A server that accepts connections and drains requests but never
/// responds. Sockets stay open until the returned stop flag is set; the
/// join handle yields the number of accepted connections.
fn stalled_server() -> (
    String,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    std::thread::JoinHandle<usize>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();
    let handle = std::thread::spawn(move || {
        let mut held = Vec::new();
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    read_request(&mut reader);
                    held.push(stream);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("accept failed: {e}"),
            }
        }
        held.len()
    });
    (url, stop, handle)
}

fn short_timeouts() -> HttpTimeouts {
    let t = Duration::from_millis(200);
    HttpTimeouts {
        resolve: t,
        send_request: t,
        recv_response: t,
        admin: t,
        repack: t,
    }
}

#[test]
fn recv_response_timeout_unblocks_stalled_server() {
    let (url, stop, handle) = stalled_server();
    let backend =
        RestBackend::with_timeouts(&url, None, no_retry(), None, short_timeouts()).unwrap();

    let start = std::time::Instant::now();
    let result = backend.get("testkey");
    let elapsed = start.elapsed();

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    handle.join().unwrap();
    assert!(result.is_err(), "stalled GET must fail, got {result:?}");
    assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
}

#[test]
fn repack_is_not_retried_on_timeout() {
    let (url, stop, handle) = stalled_server();
    let backend =
        RestBackend::with_timeouts(&url, None, fast_retry(), None, short_timeouts()).unwrap();

    let plan = RepackPlanRequest::new(vec![], HashAlgorithm::Blake3);
    let result = backend.repack(&plan);

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let accepted = handle.join().unwrap();
    assert!(result.is_err(), "stalled repack must fail");
    assert_eq!(accepted, 1, "repack must not be retried");
}

fn no_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 0,
        ..Default::default()
    }
}

fn fast_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 2,
        retry_delay_ms: 1,
        retry_max_delay_ms: 1,
    }
}

#[test]
fn range_request_rejects_200_ok() {
    let body = "full object content";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let (url, handle) = mock_server(&resp);
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let err = backend
        .get_range("testkey", 10, 50)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("200 instead of 206"),
        "expected 200-rejection error, got: {err}"
    );
    handle.join().unwrap();
}

#[test]
fn range_request_rejects_missing_content_range() {
    let body = [0u8; 50];
    let resp = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let (url, handle) = mock_server(&resp);
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let err = backend
        .get_range("testkey", 10, 50)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("without Content-Range header"),
        "expected missing Content-Range error, got: {err}"
    );
    handle.join().unwrap();
}

#[test]
fn extract_pack_hex_returns_hex_for_pack_key() {
    let hex = "ab".to_string() + &"cd".repeat(31);
    let key = format!("packs/ab/{hex}");
    assert_eq!(RestBackend::try_extract_pack_hex(&key), Some(hex.as_str()));
}

#[test]
fn extract_pack_hex_returns_none_for_non_pack_keys() {
    assert_eq!(RestBackend::try_extract_pack_hex("manifest"), None);
    assert_eq!(RestBackend::try_extract_pack_hex("index"), None);
    assert_eq!(RestBackend::try_extract_pack_hex("snapshots/abc123"), None);
    assert_eq!(RestBackend::try_extract_pack_hex("config"), None);
}

#[test]
fn extract_pack_hex_returns_none_for_short_hex() {
    assert_eq!(RestBackend::try_extract_pack_hex("packs/ab/tooshort"), None);
}

#[test]
fn range_request_rejects_mismatched_content_range() {
    let body = [0u8; 50];
    // Content-Range says bytes 0-49 but we requested offset=10
    let resp = format!(
        "HTTP/1.1 206 Partial Content\r\n\
         Content-Range: bytes 0-49/1000\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    let (url, handle) = mock_server(&resp);
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();

    let err = backend
        .get_range("testkey", 10, 50)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Content-Range mismatch"),
        "expected Content-Range mismatch error, got: {err}"
    );
    handle.join().unwrap();
}

#[test]
fn get_retries_on_truncated_body() {
    let full_body = b"hello world, this is the full response body";
    // First response: declare Content-Length but send truncated data, then close
    let truncated_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\ntruncated",
        full_body.len()
    );
    // Second response: complete
    let complete_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\n\r\n{body}",
        len = full_body.len(),
        body = std::str::from_utf8(full_body).unwrap(),
    );

    let (url, handle) = mock_server_multi(vec![truncated_resp, complete_resp]);
    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();

    let result = backend.get("testkey").unwrap().unwrap();
    assert_eq!(result, full_body);
    handle.join().unwrap();
}

#[test]
fn get_range_retries_on_truncated_body() {
    // Use a custom mock that sends raw bytes for binary body
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let handle = std::thread::spawn(move || {
        // Request 1: truncated body (declare 50 bytes, send 5, close)
        {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
            }
            let headers = "HTTP/1.1 206 Partial Content\r\n\
                 Content-Range: bytes 10-59/1000\r\n\
                 Content-Length: 50\r\n\r\n";
            stream.write_all(headers.as_bytes()).unwrap();
            stream.write_all(&[0xABu8; 5]).unwrap(); // only 5 of 50 bytes
            stream.flush().unwrap();
            drop(stream); // close → triggers I/O error on client
        }
        // Request 2: complete
        {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
            }
            let headers = "HTTP/1.1 206 Partial Content\r\n\
                 Content-Range: bytes 10-59/1000\r\n\
                 Content-Length: 50\r\n\r\n";
            stream.write_all(headers.as_bytes()).unwrap();
            stream.write_all(&[0xABu8; 50]).unwrap(); // full 50 bytes
            stream.flush().unwrap();
        }
    });

    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();
    let result = backend.get_range("testkey", 10, 50).unwrap().unwrap();
    assert_eq!(result.len(), 50);
    assert!(result.iter().all(|&b| b == 0xAB));
    handle.join().unwrap();
}

#[test]
fn get_range_permanent_errors_not_retried() {
    // 200-instead-of-206 is permanent — should fail immediately even with retries enabled
    let body = "full object content";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    // Only provide one response — if it retries it will hang/fail
    let (url, handle) = mock_server(&resp);
    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();

    let err = backend
        .get_range("testkey", 10, 50)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("200 instead of 206"),
        "expected permanent error, got: {err}"
    );
    handle.join().unwrap();
}

const LONG_RETRY: RetryConfig = RetryConfig {
    max_retries: 5,
    retry_delay_ms: 60_000,
    retry_max_delay_ms: 60_000,
};

/// Far below the 60 s retry wait, loose enough for a loaded CI host.
const CANCEL_BOUND: Duration = Duration::from_secs(5);

fn wait_for(cond: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + CANCEL_BOUND;
    while !cond() {
        assert!(
            std::time::Instant::now() < deadline,
            "condition not reached"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn cancel_during_retry_wait_returns_interrupted() {
    let (url, seen) = routing_server(|_| empty("503 Service Unavailable"));
    let token = CancelToken::new();
    let backend = RestBackend::new(&url, None, LONG_RETRY, None)
        .unwrap()
        .with_cancel(token.clone());
    std::thread::scope(|s| {
        let get = s.spawn(|| backend.get("config"));
        wait_for(|| seen.lock().unwrap().len() == 1);
        let cancelled_at = std::time::Instant::now();
        token.cancel();
        let err = get.join().unwrap().unwrap_err();
        let latency = cancelled_at.elapsed();
        assert!(matches!(err, VykarError::Interrupted), "{err}");
        assert!(latency < CANCEL_BOUND, "{latency:?}");
    });
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn interrupted_part_upload_is_not_resent_whole() {
    let (url, seen) = routing_server(pack_routes(
        HEALTH_PARTS,
        "503 Service Unavailable",
        "201 Created",
        "201 Created",
    ));
    let token = CancelToken::new();
    let backend = parts_backend(&url, LONG_RETRY).with_cancel(token.clone());
    let (key, data) = test_pack(3000);
    std::thread::scope(|s| {
        let put = s.spawn(|| backend.put(&key, &data));
        wait_for(|| count(&seen.lock().unwrap(), is_part) >= 1);
        let cancelled_at = std::time::Instant::now();
        token.cancel();
        let err = put.join().unwrap().unwrap_err();
        let latency = cancelled_at.elapsed();
        assert!(matches!(err, VykarError::Interrupted), "{err}");
        assert!(latency < CANCEL_BOUND, "{latency:?}");
    });
    let seen = seen.lock().unwrap().clone();
    assert_eq!(count(&seen, is_whole), 0, "{seen:#?}");
    assert!(!backend.parts_disabled.load(Ordering::Relaxed));
}
// ── Conditional PUT and list_meta ───────────────────────────────────────

const HEALTH_COND: &str = r#"{"status":"ok","version":"0.25.0","protocol_version":2,"hashes":["blake2b","blake3"],"pack_parts":true,"conditional_put":true}"#;

#[test]
fn conditional_is_none_without_the_capability() {
    let (url, seen) = routing_server(|line| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_PARTS)
        } else {
            empty("201 Created")
        }
    });
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert!(backend.conditional().is_none());
    assert!(backend.conditional().is_none());
    let seen = seen.lock().unwrap();
    assert_eq!(count(&seen, |s| s.line.starts_with("GET /health")), 1);
    assert_eq!(count(&seen, |s| s.line.starts_with("PUT ")), 0, "{seen:#?}");
}

#[test]
fn conditional_put_sends_if_none_match_and_maps_statuses() {
    for (status, expected) in [
        ("201 Created", Some(Created::Yes)),
        ("412 Precondition Failed", Some(Created::AlreadyExists)),
        ("204 No Content", None),
        ("200 OK", None),
        ("501 Not Implemented", None),
    ] {
        let (url, seen) = routing_server(move |line| {
            if line.starts_with("GET /health") {
                json_response(HEALTH_COND)
            } else {
                empty(status)
            }
        });
        let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
        assert!(backend.conditional().is_some());
        let got = backend.put_if_absent_raw("locks/k", b"data");
        match expected {
            Some(want) => assert_eq!(got.unwrap(), want, "{status}"),
            None => assert!(
                matches!(got, Err(VykarError::ConditionalWriteUnsupported(_))),
                "{status}: {got:?}"
            ),
        }
        let seen = seen.lock().unwrap();
        let puts: Vec<_> = seen.iter().filter(|s| s.line.starts_with("PUT ")).collect();
        assert_eq!(puts.len(), 1, "{seen:#?}");
        assert_eq!(puts[0].line, "PUT /locks/k");
        let head = puts[0].head.to_ascii_lowercase();
        assert!(head.contains("if-none-match: *"), "{head}");
        let b3 = hex_digest(HashAlgorithm::Blake3, b"data");
        assert!(head.contains(&format!("x-content-blake3: {b3}")), "{head}");
        assert_eq!(puts[0].body, b"data");
    }
}

#[test]
fn conditional_put_retries_a_503() {
    let n = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let (url, _seen) = routing_server(move |line| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_COND)
        } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            empty("503 Service Unavailable")
        } else {
            empty("201 Created")
        }
    });
    let backend = RestBackend::new(&url, None, fast_retry(), None).unwrap();
    assert_eq!(
        backend.put_if_absent_raw("locks/k", b"d").unwrap(),
        Created::Yes
    );
    assert_eq!(n.load(Ordering::SeqCst), 2);
}

#[test]
fn conditional_501_makes_verify_unsupported() {
    let (url, seen) = routing_server(|line| {
        if line.starts_with("GET /health") {
            json_response(HEALTH_COND)
        } else if line.starts_with("PUT ") {
            empty("501 Not Implemented")
        } else {
            empty("204 No Content")
        }
    });
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let cond = backend.conditional().expect("advertised");
    assert!(matches!(
        cond.verify().unwrap(),
        ConditionalSupport::Unsupported { .. }
    ));
    assert!(backend.conditional().is_none());
    assert!(matches!(
        backend.put_if_absent("locks/x", b"x"),
        Err(VykarError::ConditionalWriteUnsupported(_))
    ));
    let seen = seen.lock().unwrap();
    assert_eq!(count(&seen, |s| s.line.starts_with("PUT ")), 1, "cached");
}

#[test]
fn list_meta_requests_and_parses_mtime() {
    let (url, request) = capture_request(&json_response(
        r#"[{"key":"locks/a","size":3,"mtime_ms":1700000000123}]"#,
    ));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(
        backend.list_meta("locks").unwrap(),
        vec![ListedObject {
            key: "locks/a".into(),
            size: Some(3),
            mtime: Some(std::time::UNIX_EPOCH + Duration::from_millis(1_700_000_000_123)),
        }]
    );
    let request = request.join().unwrap();
    assert!(
        request.starts_with("GET /locks?list&sized&mtime "),
        "got:\n{request}"
    );

    // A server older than `&mtime` answers as for `?list&sized`.
    let (url, _r) = capture_request(&json_response(r#"[{"key":"locks/a","size":3}]"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    assert_eq!(backend.list_meta("locks").unwrap()[0].mtime, None);

    // And one older than `sized` with bare keys.
    let (url, _r) = capture_request(&json_response(r#"["locks/a"]"#));
    let backend = RestBackend::new(&url, None, no_retry(), None).unwrap();
    let listed = backend.list_meta("locks").unwrap();
    assert_eq!((listed[0].size, listed[0].mtime), (None, None));
}

#[test]
fn rest_get_range_reuses_the_connection() {
    use crate::test_http::{KeepAliveServer, pattern, range_response};
    let object = pattern(4096);
    let served = object.clone();
    let server = KeepAliveServer::start(move |req| range_response(req, &served));
    let backend = RestBackend::new(&server.url, None, no_retry(), None).unwrap();
    for (offset, length) in [
        (0u64, 100u64),
        (100, 1000),
        (1100, 1),
        (1101, 2995),
        (0, 4096),
    ] {
        let got = backend.get_range("packs/ab/obj", offset, length).unwrap();
        let (a, b) = (offset as usize, (offset + length) as usize);
        assert_eq!(
            got.as_deref(),
            Some(&object[a..b]),
            "range {offset}+{length}"
        );
    }
    assert_eq!(server.connections(), 1);
}

#[test]
fn rest_whole_get_head_and_list_reuse_the_connection() {
    use crate::test_http::{KeepAliveServer, ok_response, pattern};
    let object = pattern(1000);
    let served = object.clone();
    let server = KeepAliveServer::start(move |req| {
        if req.target.contains("?list") {
            ok_response(req, br#"["packs/a","packs/b"]"#)
        } else {
            ok_response(req, &served)
        }
    });
    let backend = RestBackend::new(&server.url, None, no_retry(), None).unwrap();
    assert_eq!(backend.get("obj").unwrap(), Some(object.clone()));
    assert_eq!(backend.size("obj").unwrap(), Some(1000));
    assert_eq!(backend.list("packs").unwrap(), ["packs/a", "packs/b"]);
    assert_eq!(backend.get("obj").unwrap(), Some(object));
    assert_eq!(server.connections(), 1);
}
