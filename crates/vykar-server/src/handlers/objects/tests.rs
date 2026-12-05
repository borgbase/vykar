use axum::body::Body;
use axum::http::StatusCode;

use super::super::test_helpers::*;

const CONFIG_PATH: &str = "/config";

/// PUT without Content-Length header (for concurrent test).
async fn authed_put_no_cl(
    router: axum::Router,
    path: &str,
    body: Vec<u8>,
) -> axum::response::Response {
    use tower::ServiceExt;
    let req = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        )
        .body(Body::from(body))
        .unwrap();
    router.oneshot(req).await.unwrap()
}

fn pack_key(byte: u8) -> String {
    format!("packs/{byte:02x}/{}", hex::encode([byte; 32]))
}

/// Store a pack file directly in the data dir (no checksum header needed).
fn store_pack(tmp: &tempfile::TempDir, byte: u8, len: usize) -> String {
    let key = pack_key(byte);
    let path = tmp.path().join(&key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, vec![0u8; len]).unwrap();
    key
}

async fn post_sizes(router: axum::Router, keys: &[String]) -> axum::response::Response {
    authed_post(router, "/packs?sizes", serde_json::to_vec(keys).unwrap()).await
}

#[tokio::test]
async fn sizes_reports_present_and_absent_in_order() {
    let (router, _state, tmp) = setup_app(0);
    let a = store_pack(&tmp, 0x0a, 10);
    let b = store_pack(&tmp, 0xb0, 7);
    let absent = pack_key(0xcc);
    let resp = post_sizes(router, &[b.clone(), absent, a.clone(), b]).await;
    assert_status(&resp, StatusCode::OK);
    let sizes: Vec<Option<u64>> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(sizes, vec![Some(7), None, Some(10), Some(7)]);
}

#[tokio::test]
async fn sizes_rejects_keys_outside_the_directory() {
    let (router, _state, _tmp) = setup_app(0);
    for bad in ["index", "snapshots/x", "packs/../config", "packsx/ab/cd"] {
        let resp = post_sizes(router.clone(), &[bad.to_string()]).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn sizes_rejects_oversized_and_malformed_requests() {
    let (router, _state, _tmp) = setup_app(0);
    let too_many = vec![pack_key(1); vykar_protocol::MAX_OBJECT_SIZES_KEYS + 1];
    let resp = post_sizes(router.clone(), &too_many).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let resp = authed_post(router, "/packs?sizes", b"{not json".to_vec()).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
}

fn authed_request(method: &str, uri: &str) -> axum::http::request::Builder {
    axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
}

/// An over-cap `?sizes` body is refused with 413 whether the client
/// declares its length or streams it, without buffering past the cap.
#[tokio::test]
async fn sizes_rejects_a_body_over_the_cap() {
    use futures_util::StreamExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tower::ServiceExt;
    let (router, _state, _tmp) = setup_app(0);
    let cap = super::sizes::MAX_SIZES_BODY_BYTES;

    // Declared too large: refused from the header. The body never ends,
    // so this would time out if the handler tried to read it.
    let req = authed_request("POST", "/packs?sizes")
        .header("Content-Length", (cap + 1).to_string())
        .body(Body::from_stream(futures_util::stream::pending::<
            Result<axum::body::Bytes, std::io::Error>,
        >()))
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(10), router.clone().oneshot(req))
        .await
        .expect("over-cap Content-Length must be refused without reading the body")
        .unwrap();
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);

    // No Content-Length: refused once the stream crosses the cap. The
    // body is twice the cap; reading stops one chunk past it.
    const CHUNK: usize = 1024 * 1024;
    let pulled = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&pulled);
    let chunk = axum::body::Bytes::from(vec![b' '; CHUNK]);
    let stream = futures_util::stream::repeat_with(move || {
        counter.fetch_add(CHUNK, Ordering::Relaxed);
        Ok::<_, std::io::Error>(chunk.clone())
    })
    .take(2 * cap / CHUNK);
    let req = authed_request("POST", "/packs?sizes")
        .body(Body::from_stream(stream))
        .unwrap();
    let resp = router.oneshot(req).await.unwrap();
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);
    let pulled = pulled.load(Ordering::Relaxed);
    assert!(pulled <= cap + CHUNK, "read {pulled} bytes, cap {cap}");
}

/// A `?sizes` body of exactly the cap is accepted, with its length
/// declared or streamed: `[]` padded with whitespace to the cap, sent in
/// 1 MiB chunks so the test itself holds only one chunk.
#[tokio::test]
async fn sizes_accepts_a_body_at_the_cap() {
    use tower::ServiceExt;
    let (router, _state, _tmp) = setup_app(0);
    let cap = super::sizes::MAX_SIZES_BODY_BYTES;
    const CHUNK: usize = 1024 * 1024;
    let spaces = axum::body::Bytes::from(vec![b' '; CHUNK]);
    let body = || {
        let mut first = vec![b' '; CHUNK];
        first[..2].copy_from_slice(b"[]");
        let rest = std::iter::repeat_n(spaces.clone(), cap / CHUNK - 1);
        let chunks = std::iter::once(axum::body::Bytes::from(first))
            .chain(rest)
            .map(Ok::<_, std::io::Error>);
        Body::from_stream(futures_util::stream::iter(chunks))
    };

    for declared in [true, false] {
        let mut req = authed_request("POST", "/packs?sizes");
        if declared {
            req = req.header("Content-Length", cap.to_string());
        }
        let resp = router
            .clone()
            .oneshot(req.body(body()).unwrap())
            .await
            .unwrap();
        assert_status(&resp, StatusCode::OK);
        assert_eq!(body_bytes(resp).await, b"[]", "declared: {declared}");
    }
}

#[test]
fn sizes_body_initial_capacity_is_bounded() {
    use super::sizes::{SIZES_BODY_INITIAL_CAPACITY, sizes_body_initial_capacity as cap_for};
    assert_eq!(cap_for(None), 0);
    assert_eq!(cap_for(Some(0)), 0);
    assert_eq!(cap_for(Some(20_000)), 20_000);
    let limit = SIZES_BODY_INITIAL_CAPACITY as u64;
    assert_eq!(cap_for(Some(limit)), SIZES_BODY_INITIAL_CAPACITY);
    assert_eq!(cap_for(Some(limit + 1)), SIZES_BODY_INITIAL_CAPACITY);
    let at_cap = super::sizes::MAX_SIZES_BODY_BYTES as u64;
    assert_eq!(cap_for(Some(at_cap)), SIZES_BODY_INITIAL_CAPACITY);
    assert_eq!(cap_for(Some(u64::MAX)), SIZES_BODY_INITIAL_CAPACITY);
}

/// `?mkdir` ignores a request body (clients send none, but one must not
/// be buffered or break the request).
#[tokio::test]
async fn mkdir_creates_directory_with_or_without_a_body() {
    let (router, _state, tmp) = setup_app(0);
    let resp = authed_post(router.clone(), "/snapshots/a?mkdir", Vec::new()).await;
    assert_status(&resp, StatusCode::CREATED);
    assert!(tmp.path().join("snapshots/a").is_dir());
    let resp = authed_post(router, "/snapshots/b?mkdir", vec![0x41; 4096]).await;
    assert_status(&resp, StatusCode::CREATED);
    assert!(tmp.path().join("snapshots/b").is_dir());
}

/// A directory under a pack key is not an object.
#[tokio::test]
async fn sizes_reports_directories_as_absent() {
    let (router, _state, tmp) = setup_app(0);
    let key = pack_key(0x42);
    std::fs::create_dir_all(tmp.path().join(&key)).unwrap();
    let resp = post_sizes(router, &[key]).await;
    assert_status(&resp, StatusCode::OK);
    let sizes: Vec<Option<u64>> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(sizes, vec![None]);
}

#[tokio::test]
async fn put_then_get_round_trip() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 4096];

    let resp = authed_put(router.clone(), CONFIG_PATH, data.clone()).await;
    assert_status(&resp, StatusCode::CREATED);

    let resp = authed_get(router, CONFIG_PATH).await;
    assert_status(&resp, StatusCode::OK);
    assert_eq!(body_bytes(resp).await, data);
}

#[tokio::test]
async fn put_overwrite_returns_no_content() {
    let (router, _state, _tmp) = setup_app(0);

    let resp = authed_put(router.clone(), CONFIG_PATH, vec![1; 100]).await;
    assert_status(&resp, StatusCode::CREATED);

    let resp = authed_put(router.clone(), CONFIG_PATH, vec![2; 200]).await;
    assert_status(&resp, StatusCode::NO_CONTENT);

    // Verify content was updated
    let resp = authed_get(router, CONFIG_PATH).await;
    assert_eq!(body_bytes(resp).await, vec![2u8; 200]);
}

#[tokio::test]
async fn put_quota_rejected() {
    let (router, _state, _tmp) = setup_app(1024); // 1 KiB quota
    let data = vec![0xFF; 2048]; // 2 KiB body

    let resp = authed_put(router, CONFIG_PATH, data).await;
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn put_overwrite_net_quota() {
    let (router, _state, _tmp) = setup_app(10 * 1024); // 10 KiB

    // Upload 8 KiB — should succeed
    let resp = authed_put(router.clone(), CONFIG_PATH, vec![0xAA; 8 * 1024]).await;
    assert_status(&resp, StatusCode::CREATED);

    // Overwrite with 4 KiB — should succeed, net usage drops to 4 KiB
    let resp = authed_put(router.clone(), CONFIG_PATH, vec![0xBB; 4 * 1024]).await;
    assert_status(&resp, StatusCode::NO_CONTENT);

    // Upload another 6 KiB to a different key — total would be 10 KiB, should succeed
    let resp = authed_put(router.clone(), "/index", vec![0xCC; 6 * 1024]).await;
    assert_status(&resp, StatusCode::CREATED);

    // Verify first file has new content
    let resp = authed_get(router, CONFIG_PATH).await;
    assert_eq!(body_bytes(resp).await.len(), 4 * 1024);
}

#[tokio::test]
async fn put_no_leftover_temp_files() {
    let (router, _state, tmp) = setup_app(0);

    let resp = authed_put(router, CONFIG_PATH, vec![0x42; 512]).await;
    assert_status(&resp, StatusCode::CREATED);

    // Check no .tmp.* files in the repo dir
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn put_quota_rejection_cleans_temp() {
    let (router, _state, tmp) = setup_app(256);

    // Upload that will be rejected by Content-Length pre-check
    let resp = authed_put(router, CONFIG_PATH, vec![0xFF; 512]).await;
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);

    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn put_concurrent_quota_race() {
    // Two concurrent 600-byte PUTs (distinct keys) against a 1000-byte
    // quota: exactly one succeeds, one is rejected, and committed usage
    // settles at 600 with no leftover reservation.
    let (router, state, _tmp) = setup_app(1000);

    let (ra, rb) = tokio::join!(
        authed_put(router.clone(), CONFIG_PATH, vec![0xAA; 600]),
        authed_put(router.clone(), "/index", vec![0xBB; 600]),
    );

    let statuses = [ra.status(), rb.status()];
    let created = statuses
        .iter()
        .filter(|s| **s == StatusCode::CREATED)
        .count();
    let rejected = statuses
        .iter()
        .filter(|s| **s == StatusCode::PAYLOAD_TOO_LARGE)
        .count();
    assert_eq!(created, 1, "exactly one PUT should succeed: {statuses:?}");
    assert_eq!(
        rejected, 1,
        "exactly one PUT should be rejected: {statuses:?}"
    );
    assert_eq!(state.quota_used(), 600);
    assert_eq!(state.quota_reserved(), 0);
}

#[tokio::test]
async fn put_cl_mismatch_releases_reservation() {
    let (router, state, tmp) = setup_app(1000);

    // Reserve 800 via Content-Length, then send only 50 bytes -> mismatch.
    let resp = authed_put_with_cl(router.clone(), CONFIG_PATH, vec![0xAA; 50], 800).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    assert_eq!(state.quota_reserved(), 0, "failed PUT releases reservation");
    assert_no_temp_files(tmp.path());

    // A subsequent full-quota PUT now succeeds.
    let resp = authed_put(router.clone(), "/index", vec![0xBB; 1000]).await;
    assert_status(&resp, StatusCode::CREATED);
    assert_eq!(state.quota_reserved(), 0);
    assert_eq!(state.quota_used(), 1000);
}

#[tokio::test]
async fn put_checksum_mismatch_releases_reservation() {
    let (router, state, tmp) = setup_app(1000);

    let data = vec![0xDE; 500];
    let wrong = "a".repeat(64);
    let real = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &real[..2], real);

    let resp = authed_put_with_blake2b(router.clone(), &pack_path, data, &wrong).await;
    assert_status(&resp, StatusCode::CONFLICT);
    assert_eq!(
        state.quota_reserved(),
        0,
        "checksum failure releases reservation"
    );
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn put_no_cl_over_quota_releases_reservation() {
    let (router, state, tmp) = setup_app(1000);

    // No Content-Length header; body exceeds quota, rejected mid-stream.
    let resp = authed_put_no_cl(router.clone(), CONFIG_PATH, vec![0xAA; 2000]).await;
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);
    assert_no_temp_files(tmp.path());
    assert_eq!(
        state.quota_reserved(),
        0,
        "mid-stream failure releases reservation"
    );
}

/// Start a PUT whose body never completes and drive it until the handler
/// has created its temp file. Returns the parked handler future.
///
/// Dropping the returned future is exactly what hyper does to a handler
/// when the client disconnects mid-upload; this exercises the handler's
/// cancellation safety, not the network path itself.
async fn start_stalled_put(
    router: axum::Router,
    path: &str,
    data_dir: &std::path::Path,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    use futures_util::StreamExt;
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    let stream = futures_util::stream::once(async {
        Ok::<_, std::io::Error>(axum::body::Bytes::from(vec![0x41; 4096]))
    })
    .chain(futures_util::stream::pending());
    let req = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        )
        .body(Body::from_stream(stream))
        .unwrap();
    let mut fut: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(async move {
            let _ = router.oneshot(req).await;
        });

    // Poll for the observable state rather than sleeping a fixed time.
    // This doubles as the positive control: it fails if the temp file
    // never appears.
    let deadline = Instant::now() + Duration::from_secs(5);
    while temp_file_count(data_dir) == 0 {
        assert!(
            Instant::now() < deadline,
            "handler never created its temp file"
        );
        let _ = tokio::time::timeout(Duration::from_millis(10), &mut fut).await;
    }
    fut
}

#[tokio::test]
async fn put_cancelled_midstream_leaves_no_temp_file() {
    let (router, _state, tmp) = setup_app(0);

    let fut = start_stalled_put(router, CONFIG_PATH, tmp.path()).await;
    assert_eq!(temp_file_count(tmp.path()), 1);

    drop(fut); // the cancellation

    // TempPath::drop is sync, so no wait is needed.
    assert_no_temp_files(tmp.path());
    assert!(!tmp.path().join("config").exists(), "nothing committed");
}

#[tokio::test]
async fn put_cancelled_midstream_releases_reservation() {
    let (router, state, tmp) = setup_app(1_000_000);

    let fut = start_stalled_put(router, CONFIG_PATH, tmp.path()).await;
    assert!(
        state.quota_reserved() > 0,
        "streaming upload has grown its reservation"
    );

    drop(fut);

    assert_eq!(
        state.quota_reserved(),
        0,
        "cancellation releases reservation"
    );
    assert_eq!(state.quota_used(), 0, "nothing committed");
}

#[tokio::test]
async fn put_concurrent_same_key() {
    let (router, _state, tmp) = setup_app(0);
    let data_a = vec![0xAA; 1024];
    let data_b = vec![0xBB; 1024];

    let router_a = router.clone();
    let router_b = router.clone();
    let da = data_a.clone();
    let db = data_b.clone();

    let (ra, rb) = tokio::join!(
        authed_put_no_cl(router_a, CONFIG_PATH, da),
        authed_put_no_cl(router_b, CONFIG_PATH, db),
    );

    // Both should succeed (one creates, one overwrites — or both create
    // depending on race). Accept CREATED or NO_CONTENT for either.
    assert!(
        ra.status() == StatusCode::CREATED || ra.status() == StatusCode::NO_CONTENT,
        "unexpected status A: {}",
        ra.status()
    );
    assert!(
        rb.status() == StatusCode::CREATED || rb.status() == StatusCode::NO_CONTENT,
        "unexpected status B: {}",
        rb.status()
    );

    // File content should match one of the two payloads
    let resp = authed_get(router, CONFIG_PATH).await;
    let body = body_bytes(resp).await;
    assert!(
        body == data_a || body == data_b,
        "file content doesn't match either payload"
    );

    // No orphan temp files
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn range_beyond_file_returns_416() {
    use tower::ServiceExt;
    let (router, _state, _tmp) = setup_app(0);
    authed_put(router.clone(), CONFIG_PATH, vec![0xAB; 100]).await;

    let req = axum::http::Request::builder()
        .method("GET")
        .uri(CONFIG_PATH)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        )
        .header("Range", "bytes=200-299")
        .body(Body::empty())
        .unwrap();
    let resp = router.oneshot(req).await.unwrap();
    assert_status(&resp, StatusCode::RANGE_NOT_SATISFIABLE);
}

/// Non-uniform object larger than two GET stream chunks, so a misplaced or
/// repeated chunk shows in the body.
fn multi_chunk_object() -> Vec<u8> {
    let n = 2 * super::get::GET_STREAM_CHUNK + 12345;
    (0..n).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

fn header_str<'a>(resp: &'a axum::response::Response, name: &str) -> &'a str {
    resp.headers().get(name).unwrap().to_str().unwrap()
}

#[tokio::test]
async fn get_streams_body_larger_than_one_chunk() {
    let (router, _state, _tmp) = setup_app(0);
    let data = multi_chunk_object();
    let resp = authed_put(router.clone(), CONFIG_PATH, data.clone()).await;
    assert_status(&resp, StatusCode::CREATED);

    let resp = authed_get(router, CONFIG_PATH).await;
    assert_status(&resp, StatusCode::OK);
    assert_eq!(header_str(&resp, "Content-Length"), data.len().to_string());
    assert_eq!(body_bytes(resp).await, data);
}

#[tokio::test]
async fn range_read_spanning_chunks_returns_exact_bytes() {
    let chunk = super::get::GET_STREAM_CHUNK;
    let (router, _state, _tmp) = setup_app(0);
    let data = multi_chunk_object();
    let n = data.len();
    let resp = authed_put(router.clone(), CONFIG_PATH, data.clone()).await;
    assert_status(&resp, StatusCode::CREATED);

    let start = chunk - 100;
    let end = start + chunk + 300 - 1;
    let range = format!("bytes={start}-{end}");
    let resp = authed_get_with_headers(router.clone(), CONFIG_PATH, &[("Range", &range)]).await;
    assert_status(&resp, StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header_str(&resp, "Content-Range"),
        format!("bytes {start}-{end}/{n}")
    );
    assert_eq!(
        header_str(&resp, "Content-Length"),
        (chunk + 300).to_string()
    );
    assert_eq!(body_bytes(resp).await, data[start..=end]);

    // A range running past EOF is clamped to the bytes that exist.
    let range = format!("bytes={}-{}", n - 10, n + 1000);
    let resp = authed_get_with_headers(router, CONFIG_PATH, &[("Range", &range)]).await;
    assert_status(&resp, StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header_str(&resp, "Content-Range"),
        format!("bytes {}-{}/{n}", n - 10, n - 1)
    );
    assert_eq!(header_str(&resp, "Content-Length"), "10");
    assert_eq!(body_bytes(resp).await, data[n - 10..]);
}

#[test]
fn stream_capacity_is_capped_by_body_length() {
    use super::get::{GET_STREAM_CHUNK, stream_capacity};
    assert_eq!(stream_capacity(0), 1);
    assert_eq!(stream_capacity(1), 1);
    assert_eq!(stream_capacity(100), 100);
    let chunk = GET_STREAM_CHUNK as u64;
    assert_eq!(stream_capacity(chunk), GET_STREAM_CHUNK);
    assert_eq!(stream_capacity(chunk + 1), GET_STREAM_CHUNK);
    assert_eq!(stream_capacity(u64::MAX), GET_STREAM_CHUNK);
}

#[tokio::test]
async fn list_omits_temp_files() {
    let (router, _state, tmp) = setup_app(0);
    std::fs::create_dir_all(tmp.path().join("packs/ab")).unwrap();
    std::fs::write(tmp.path().join("packs/ab/pack1"), b"p").unwrap();
    std::fs::write(tmp.path().join("packs/ab/.tmp.pack1.3"), b"x").unwrap();
    std::fs::write(tmp.path().join(".tmp.index.0"), b"x").unwrap();

    let resp = authed_get(router.clone(), "/packs?list").await;
    assert_status(&resp, StatusCode::OK);
    let keys: Vec<String> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(keys, vec!["packs/ab/pack1"]);

    let resp = authed_get(router, "/?list").await;
    assert_status(&resp, StatusCode::OK);
    let keys: Vec<String> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(keys, vec!["packs/ab/pack1"]);
}

/// One sized listing of `packs/` spans every shard (compact relies on it).
#[tokio::test]
async fn sized_listing_of_packs_spans_every_shard() {
    let (router, _state, tmp) = setup_app(0);
    let mut expected = Vec::new();
    for (shard, len) in [("00", 3u64), ("ab", 5), ("ff", 7)] {
        let key = format!("packs/{shard}/{}", shard.repeat(32));
        std::fs::write(tmp.path().join(&key), vec![0u8; len as usize]).unwrap();
        expected.push((key, len));
    }
    std::fs::write(tmp.path().join("packs/ab/.tmp.x.1"), b"x").unwrap();

    for uri in ["/packs/?list&sized", "/packs?list&sized"] {
        let resp = authed_get(router.clone(), uri).await;
        assert_status(&resp, StatusCode::OK);
        let listed: Vec<vykar_protocol::SizedKey> =
            serde_json::from_slice(&body_bytes(resp).await).unwrap();
        let mut listed: Vec<(String, u64)> = listed.into_iter().map(|k| (k.key, k.size)).collect();
        listed.sort();
        assert_eq!(listed, expected, "{uri}");
    }
}

/// A directory the server cannot read fails the listing instead of
/// listing short: compact reads `sessions/` to decide no backup runs.
#[cfg(unix)]
#[tokio::test]
async fn unreadable_directory_fails_the_listing() {
    use std::os::unix::fs::PermissionsExt;

    let (router, _state, tmp) = setup_app(0);
    let sessions = tmp.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    std::fs::write(sessions.join("abc123.json"), b"{}").unwrap();
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(&sessions).is_ok() {
        std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: directory permissions are not enforced for this user");
        return;
    }

    let mut responses = Vec::new();
    for uri in ["/sessions/?list", "/sessions/?list&sized&mtime", "/?list"] {
        let resp = authed_get(router.clone(), uri).await;
        let status = resp.status();
        responses.push((uri, status, body_bytes(resp).await));
    }
    // Restore before asserting, so the TempDir can be removed.
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o755)).unwrap();

    for (uri, status, body) in responses {
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{uri}");
        assert_eq!(body, b"internal server error", "{uri}");
    }
}

#[tokio::test]
async fn missing_or_non_directory_prefix_lists_empty() {
    let (router, _state, tmp) = setup_app(0);
    std::fs::write(tmp.path().join("config"), b"cfg").unwrap();

    for uri in ["/sessions/?list", "/sessions/?list&sized", "/config?list"] {
        let resp = authed_get(router.clone(), uri).await;
        assert_status(&resp, StatusCode::OK);
        let keys: Vec<serde_json::Value> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        assert!(keys.is_empty(), "{uri}: {keys:?}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn listing_skips_dangling_symlinks_but_fails_on_a_symlink_loop() {
    let (router, _state, tmp) = setup_app(0);
    let snapshots = tmp.path().join("snapshots");
    std::fs::write(snapshots.join("a"), b"a").unwrap();
    std::os::unix::fs::symlink(tmp.path().join("nowhere"), snapshots.join("dangling")).unwrap();

    let resp = authed_get(router.clone(), "/snapshots?list").await;
    assert_status(&resp, StatusCode::OK);
    let keys: Vec<String> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(keys, vec!["snapshots/a"]);

    std::os::unix::fs::symlink(snapshots.join("loop"), snapshots.join("loop")).unwrap();
    for uri in ["/snapshots?list", "/?list"] {
        let resp = authed_get(router.clone(), uri).await;
        assert_status(&resp, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

/// One sample key per class, mapped by hand rather than with `key_class`.
fn class_samples() -> Vec<(String, vykar_protocol::KeyClass)> {
    use vykar_protocol::KeyClass::*;
    let hex = "0123456789abcdef".repeat(4);
    vec![
        ("snapshots/abc".into(), WriteOnce),
        ("config".into(), WriteOnce),
        ("keys/k".into(), WriteOnce),
        ("pending_index/p".into(), WriteOnce),
        (pack_key(0x7e), WriteOnce),
        ("index.h/7".into(), WriteOnce),
        (format!("packmaps/{hex}"), WriteOnce),
        (format!("index.d/{}", blake3_hex(b"one")), ContentAddressed),
        ("index".into(), LegacyMutable),
        ("index.gen".into(), LegacyMutable),
        ("locks/l.json".into(), Ephemeral),
        ("sessions/s.json".into(), Ephemeral),
        ("sessions/s.7.json".into(), Ephemeral),
        ("snapshots/.tmp.x.1".into(), Temp),
    ]
}

async fn put_with_blake3(router: axum::Router, key: &str, body: &[u8]) -> axum::response::Response {
    let digest = blake3_hex(body);
    authed_put_with_digests(
        router,
        &format!("/{key}"),
        body.to_vec(),
        &[("X-Content-BLAKE3", &digest)],
    )
    .await
}

/// Create, overwrite, delete and batch-delete one sample key of every
/// class. The expected outcome comes from `KeyClass::append_only_allows`.
async fn run_class_matrix(append_only: bool) {
    use vykar_protocol::{KeyClass, Verb};
    for (key, class) in class_samples() {
        let (router, _state, tmp) = setup_app_with(0, append_only);
        let path = tmp.path().join(&key);
        let allows = |verb| !append_only || class.append_only_allows(verb);
        let write_direct = |bytes: &[u8]| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, bytes).unwrap();
        };
        let ctx = format!("{key} ({class:?}, append_only={append_only})");

        // Create. Temp names are never committable, in any mode.
        let resp = put_with_blake3(router.clone(), &key, b"one").await;
        if class == KeyClass::Temp {
            assert_status(&resp, StatusCode::BAD_REQUEST);
            write_direct(b"one");
        } else {
            assert!(allows(Verb::Create), "{ctx}");
            assert_eq!(resp.status(), StatusCode::CREATED, "{ctx}");
        }

        // Overwrite. Keys with a put rule are never replaced, in any mode:
        // an index object is re-sent with its own bytes (acknowledged
        // without a write), a head with other bytes (refused).
        let rule = vykar_protocol::put_rule(&key);
        let second: &[u8] = if rule == vykar_protocol::PutRule::NamedByBlake3 {
            b"one"
        } else {
            b"two"
        };
        let resp = put_with_blake3(router.clone(), &key, second).await;
        let expected = if class == KeyClass::Temp {
            StatusCode::BAD_REQUEST
        } else if rule == vykar_protocol::PutRule::WriteOnce {
            StatusCode::CONFLICT
        } else if allows(Verb::Overwrite) {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::FORBIDDEN
        };
        assert_eq!(resp.status(), expected, "overwrite {ctx}");
        let stored = std::fs::read(&path).unwrap();
        let want: &[u8] = if expected == StatusCode::NO_CONTENT {
            second
        } else {
            b"one"
        };
        assert_eq!(stored, want, "overwrite {ctx}");

        // Delete.
        let resp = authed_delete(router.clone(), &format!("/{key}")).await;
        if allows(Verb::Delete) {
            assert_eq!(resp.status(), StatusCode::NO_CONTENT, "delete {ctx}");
            assert!(!path.exists(), "delete {ctx}");
        } else {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "delete {ctx}");
            assert!(path.exists(), "delete {ctx}");
        }

        // Batch delete.
        if !path.exists() {
            write_direct(b"one");
        }
        let body = serde_json::to_vec(&[&key]).unwrap();
        let resp = authed_post(router, "/?batch-delete", body).await;
        if allows(Verb::Delete) {
            assert_eq!(resp.status(), StatusCode::NO_CONTENT, "batch {ctx}");
            assert!(!path.exists(), "batch {ctx}");
        } else {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "batch {ctx}");
            assert!(path.exists(), "batch {ctx}");
        }
    }
}

#[tokio::test]
async fn append_only_matrix_follows_the_key_class_table() {
    run_class_matrix(true).await;
}

#[tokio::test]
async fn without_append_only_every_class_is_mutable() {
    run_class_matrix(false).await;
}

async fn authed_head(router: axum::Router, path: &str) -> axum::response::Response {
    let req = axum::http::Request::builder()
        .method("HEAD")
        .uri(path)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    tower::ServiceExt::oneshot(router, req).await.unwrap()
}

/// A `manifest` left by vykar 0.11 and earlier does not stop the server
/// from starting, is answered like a key that was never valid, and is
/// left out of the root listing.
async fn run_legacy_manifest(append_only: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let manifest = tmp.path().join("manifest");
    std::fs::write(&manifest, b"old").unwrap();
    std::fs::write(tmp.path().join("config"), b"cfg").unwrap();
    // Building the state runs the startup check, which fails on an unexpected entry.
    let (router, _state, tmp) = setup_app_in(tmp, 0, append_only);
    let ctx = format!("append_only={append_only}");

    for key in ["manifest", "unknown"] {
        let ctx = format!("{key} {ctx}");
        let resp = authed_get(router.clone(), &format!("/{key}")).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "GET {ctx}");
        let resp = authed_head(router.clone(), &format!("/{key}")).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "HEAD {ctx}");
        let resp = authed_get(router.clone(), &format!("/{key}?list")).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "list {ctx}");
        let resp = put_with_blake3(router.clone(), key, b"new").await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "PUT {ctx}");
        let resp = authed_post(router.clone(), &format!("/{key}?mkdir"), Vec::new()).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "mkdir {ctx}");
        let resp = authed_delete(router.clone(), &format!("/{key}")).await;
        let want = if append_only {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::BAD_REQUEST
        };
        assert_eq!(resp.status(), want, "DELETE {ctx}");
    }
    assert!(!tmp.path().join("unknown").exists());

    for uri in ["/?list", "/?list&sized"] {
        let resp = authed_get(router.clone(), uri).await;
        assert_status(&resp, StatusCode::OK);
        let body = body_bytes(resp).await;
        let keys: Vec<String> = if uri.ends_with("sized") {
            serde_json::from_slice::<Vec<vykar_protocol::SizedKey>>(&body)
                .unwrap()
                .into_iter()
                .map(|k| k.key)
                .collect()
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        assert!(keys.iter().any(|k| k == "config"), "{uri}: {keys:?}");
        assert!(
            !keys.iter().any(|k| k.contains("manifest")),
            "{uri}: {keys:?}"
        );
    }
    // The wildcard route takes `//?list` as a listing of prefix "/".
    let resp = authed_get(router.clone(), "//?list").await;
    assert_status(&resp, StatusCode::OK);
    let keys: Vec<String> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert!(keys.iter().any(|k| k == "/config"), "//?list: {keys:?}");
    assert!(
        !keys.iter().any(|k| k.contains("manifest")),
        "//?list: {keys:?}"
    );

    assert_eq!(std::fs::read(&manifest).unwrap(), b"old", "{ctx}");

    // Batch delete resolves keys leniently: outside append-only it
    // removes any safe path, `manifest` included.
    let body = serde_json::to_vec(&["manifest"]).unwrap();
    let resp = authed_post(router, "/?batch-delete", body).await;
    if append_only {
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "batch {ctx}");
        assert!(manifest.exists(), "batch {ctx}");
    } else {
        assert_eq!(resp.status(), StatusCode::NO_CONTENT, "batch {ctx}");
        assert!(!manifest.exists(), "batch {ctx}");
    }
}

#[tokio::test]
async fn legacy_manifest_is_not_served_append_only() {
    run_legacy_manifest(true).await;
}

#[tokio::test]
async fn legacy_manifest_is_not_served() {
    run_legacy_manifest(false).await;
}

/// Slashes around a key resolve to the same file, so they must not change
/// its class.
#[tokio::test]
async fn append_only_ignores_a_trailing_slash() {
    let (router, _state, tmp) = setup_app_append_only(0);
    std::fs::write(tmp.path().join("snapshots/abc"), b"s").unwrap();
    let resp = authed_put(router.clone(), "/snapshots/abc/", b"x".to_vec()).await;
    assert_status(&resp, StatusCode::FORBIDDEN);
    let resp = authed_delete(router, "/snapshots/abc/").await;
    assert_status(&resp, StatusCode::FORBIDDEN);
    assert_eq!(
        std::fs::read(tmp.path().join("snapshots/abc")).unwrap(),
        b"s"
    );
}

#[tokio::test]
async fn v6_keys_round_trip() {
    let (router, _state, _tmp) = setup_app(0);
    let hex = "0123456789abcdef".repeat(4);
    let map = format!("packmaps/{hex}");
    for key in ["index.h/1", map.as_str()] {
        let resp = authed_put(router.clone(), &format!("/{key}"), key.as_bytes().to_vec()).await;
        assert_status(&resp, StatusCode::CREATED);
        let resp = authed_get(router.clone(), &format!("/{key}")).await;
        assert_status(&resp, StatusCode::OK);
        assert_eq!(body_bytes(resp).await, key.as_bytes());
    }
    for dir in ["index.h", "packmaps"] {
        let resp = authed_get(router.clone(), &format!("/{dir}?list")).await;
        assert_status(&resp, StatusCode::OK);
        let keys: Vec<String> = serde_json::from_slice(&body_bytes(resp).await).unwrap();
        assert_eq!(keys.len(), 1, "{dir}: {keys:?}");
        assert!(keys[0].starts_with(&format!("{dir}/")), "{dir}: {keys:?}");
    }
    let upper = format!("/packmaps/{}", hex.to_uppercase());
    for bad in ["/index.h/01", upper.as_str()] {
        let resp = authed_put(router.clone(), bad, b"x".to_vec()).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
    }
}

/// Index objects are content-named: a repeated PUT of the same bytes is
/// acknowledged in append-only mode, a DELETE is refused.
#[tokio::test]
async fn append_only_index_object_reput_is_acked_and_delete_refused() {
    let (router, _state, tmp) = setup_app_append_only(0);
    let key = format!("index.d/{}", blake3_hex(b"obj"));
    let uri = format!("/{key}");

    let resp = authed_put(router.clone(), &uri, b"obj".to_vec()).await;
    assert_status(&resp, StatusCode::CREATED);
    let resp = authed_put(router.clone(), &uri, b"obj".to_vec()).await;
    assert_status(&resp, StatusCode::NO_CONTENT);
    let resp = authed_delete(router.clone(), &uri).await;
    assert_status(&resp, StatusCode::FORBIDDEN);
    assert_eq!(std::fs::read(tmp.path().join(&key)).unwrap(), b"obj");

    for bad in ["/index.d/abc", "/index.d/x/y"] {
        let resp = authed_put(router.clone(), bad, b"obj".to_vec()).await;
        assert_status(&resp, StatusCode::BAD_REQUEST);
    }
    let upper = format!("/index.d/{}", "5A".repeat(32));
    let resp = authed_put(router, &upper, b"obj".to_vec()).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn append_only_delete_temp_file_succeeds() {
    let (router, _state, tmp) = setup_app_append_only(0);
    std::fs::write(tmp.path().join(".tmp.config.7"), b"partial").unwrap();

    let resp = authed_delete(router, "/.tmp.config.7").await;
    assert_status(&resp, StatusCode::NO_CONTENT);
    assert!(!tmp.path().join(".tmp.config.7").exists());
}

#[tokio::test]
async fn append_only_delete_committed_forbidden() {
    let (router, _state, tmp) = setup_app_append_only(0);
    std::fs::write(tmp.path().join("config"), b"cfg").unwrap();

    let resp = authed_delete(router, "/config").await;
    assert_status(&resp, StatusCode::FORBIDDEN);
    assert!(tmp.path().join("config").exists(), "config must survive");
}

#[tokio::test]
async fn put_temp_named_key_rejected() {
    // A temp-looking name must not be committable: append-only DELETE
    // treats temp names as uncommitted debris, so a PUT-able temp-named
    // object would be deletable committed data.
    let (router, _state, tmp) = setup_app(0);
    let resp = authed_put(router.clone(), "/snapshots/.tmp.evil.1", b"data".to_vec()).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    // A trailing slash resolves to the same file and must not bypass the
    // rejection.
    let resp = authed_put(router, "/snapshots/.tmp.evil.1/", b"data".to_vec()).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    assert!(!tmp.path().join("snapshots/.tmp.evil.1").exists());
}

#[tokio::test]
async fn append_only_delete_namespaced_temp_debris() {
    // Interrupted snapshot uploads leave `snapshots/.tmp.<id>.<n>` debris;
    // it must stay cleanable in append-only mode (PUT can never commit
    // such a name, so it is always uncommitted).
    let (router, _state, tmp) = setup_app_append_only(0);
    std::fs::write(tmp.path().join("snapshots").join(".tmp.abc123.5"), b"x").unwrap();

    let resp = authed_delete(router, "/snapshots/.tmp.abc123.5").await;
    assert_status(&resp, StatusCode::NO_CONTENT);
    assert!(!tmp.path().join("snapshots").join(".tmp.abc123.5").exists());
}

#[tokio::test]
async fn delete_temp_file_non_append_only() {
    // Latent-bug fix: DELETE of a `.tmp.*` file used to return 400 because
    // the strict key schema rejects temp names.
    let (router, _state, tmp) = setup_app(0);
    std::fs::write(tmp.path().join(".tmp.index.0"), b"partial").unwrap();

    let resp = authed_delete(router, "/.tmp.index.0").await;
    assert_status(&resp, StatusCode::NO_CONTENT);
    assert!(!tmp.path().join(".tmp.index.0").exists());
}

/// Send an authenticated PUT with a Content-Length that differs from the body.
async fn authed_put_with_cl(
    router: axum::Router,
    path: &str,
    body: Vec<u8>,
    content_length: u64,
) -> axum::response::Response {
    use tower::ServiceExt;
    let req = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        )
        .header("Content-Length", content_length.to_string())
        .body(Body::from(body))
        .unwrap();
    router.oneshot(req).await.unwrap()
}

#[tokio::test]
async fn put_object_rejects_content_length_mismatch() {
    let (router, _state, tmp) = setup_app(0);
    let body = vec![0xAB; 50];

    // Content-Length says 100, but body is only 50 bytes
    let resp = authed_put_with_cl(router.clone(), CONFIG_PATH, body, 100).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let body_raw = body_bytes(resp).await;
    let body_text = String::from_utf8_lossy(&body_raw);
    assert!(
        body_text.contains("upload size mismatch"),
        "expected upload size mismatch error, got: {body_text}"
    );

    // Verify no temp files left behind
    assert_no_temp_files(tmp.path());

    // Verify the final object was not created
    let resp = authed_get(router, CONFIG_PATH).await;
    assert_status(&resp, StatusCode::NOT_FOUND);
}

/// An authenticated PUT whose body arrives as `frame`-sized frames, with
/// `content_length` declared if given.
async fn authed_put_streamed(
    router: axum::Router,
    path: &str,
    body: &[u8],
    content_length: Option<usize>,
    frame: usize,
    headers: &[(&str, &str)],
) -> axum::response::Response {
    use tower::ServiceExt;
    let frames: Vec<Result<axum::body::Bytes, std::io::Error>> = body
        .chunks(frame)
        .map(|c| Ok(axum::body::Bytes::copy_from_slice(c)))
        .collect();
    let mut builder = authed_request("PUT", path);
    if let Some(len) = content_length {
        builder = builder.header("Content-Length", len.to_string());
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let req = builder
        .body(Body::from_stream(futures_util::stream::iter(frames)))
        .unwrap();
    router.oneshot(req).await.unwrap()
}

/// A body taking several batched writes, in odd-sized frames, is stored
/// exactly and passes its digest check.
#[tokio::test]
async fn put_streams_a_body_spanning_several_write_batches() {
    let (router, _state, tmp) = setup_app(0);
    let n = 2 * super::super::body_file::WRITE_BATCH_BYTES + 12_345;
    let data: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
    let id = blake3_hex(&data);
    let path = format!("/packs/{}/{id}", &id[..2]);
    let resp = authed_put_streamed(
        router.clone(),
        &path,
        &data,
        Some(n),
        7177,
        &[("X-Content-BLAKE3", &id)],
    )
    .await;
    assert_status(&resp, StatusCode::CREATED);
    let resp = authed_get(router, &path).await;
    assert!(body_bytes(resp).await == data, "stored bytes differ");
    assert_no_temp_files(tmp.path());
}

/// Running over quota after batches were written fails cleanly: the file
/// is closed and unlinked, nothing stays reserved or used.
#[tokio::test]
async fn put_over_quota_after_a_written_batch_cleans_up() {
    let batch = super::super::body_file::WRITE_BATCH_BYTES;
    let (router, state, tmp) = setup_app(2 * batch as u64 + 10);
    let data = vec![0x5A; 3 * batch];
    let resp = authed_put_streamed(router, CONFIG_PATH, &data, None, 64 * 1024, &[]).await;
    assert_status(&resp, StatusCode::PAYLOAD_TOO_LARGE);
    assert_no_temp_files(tmp.path());
    assert_eq!(state.quota_reserved(), 0);
    assert_eq!(state.quota_used(), 0);
}

/// A body ending short of its Content-Length after batches were written is
/// a size mismatch and leaves nothing behind.
#[tokio::test]
async fn put_cl_mismatch_after_written_batches_cleans_up() {
    let (router, state, tmp) = setup_app(100_000_000);
    let n = 2 * super::super::body_file::WRITE_BATCH_BYTES + 1;
    let data = vec![0xC3; n];
    let resp = authed_put_streamed(router, CONFIG_PATH, &data, Some(n + 100), 50_000, &[]).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let text = String::from_utf8(body_bytes(resp).await).unwrap();
    assert!(text.contains("upload size mismatch"), "got: {text}");
    assert_no_temp_files(tmp.path());
    assert_eq!(state.quota_reserved(), 0);
}

/// Compute BLAKE2b-256 hex of data (for test convenience).
fn blake2b_hex(data: &[u8]) -> String {
    use blake2::{Blake2b256, Digest};
    let mut hasher = Blake2b256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

/// The BLAKE3 pack ID a client would send for `data`.
///
/// Deliberately the *client's* `PackId::compute` rather than the server's
/// own hasher: that makes these tests assert client/server agreement
/// instead of restating the handler's implementation.
fn blake3_hex(data: &[u8]) -> String {
    vykar_types::pack_id::PackId::compute(data, vykar_types::hash::HashAlgorithm::Blake3).to_hex()
}

/// Send an authenticated PUT with an X-Content-BLAKE2b header.
async fn authed_put_with_blake2b(
    router: axum::Router,
    path: &str,
    body: Vec<u8>,
    checksum: &str,
) -> axum::response::Response {
    authed_put_with_digests(router, path, body, &[("X-Content-BLAKE2b", checksum)]).await
}

/// Send an authenticated PUT with an arbitrary set of digest headers, so
/// the "both present" and "BLAKE3 only" cases are expressible.
async fn authed_put_with_digests(
    router: axum::Router,
    path: &str,
    body: Vec<u8>,
    digests: &[(&str, &str)],
) -> axum::response::Response {
    use tower::ServiceExt;
    let mut builder = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        )
        .header("Content-Length", body.len().to_string());
    for (name, value) in digests {
        builder = builder.header(*name, *value);
    }
    let req = builder.body(Body::from(body)).unwrap();
    router.oneshot(req).await.unwrap()
}

// -----------------------------------------------------------------------
// BLAKE2b checksum verification tests
// -----------------------------------------------------------------------

#[tokio::test]
async fn put_pack_with_valid_checksum_succeeds() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let checksum = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &checksum[..2], checksum);

    let resp = authed_put_with_blake2b(router, &pack_path, data, &checksum).await;
    assert_status(&resp, StatusCode::CREATED);
}

#[tokio::test]
async fn put_pack_with_wrong_checksum_returns_409() {
    let (router, _state, tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let wrong_checksum = "a".repeat(64);
    let real_checksum = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &real_checksum[..2], real_checksum);

    let resp = authed_put_with_blake2b(router.clone(), &pack_path, data, &wrong_checksum).await;
    assert_status(&resp, StatusCode::CONFLICT);
    let body_raw = body_bytes(resp).await;
    let body_text = String::from_utf8_lossy(&body_raw);
    assert!(
        body_text.contains("BLAKE2b checksum mismatch"),
        "got: {body_text}"
    );

    // Object should not exist
    let resp = authed_get(router, &pack_path).await;
    assert_status(&resp, StatusCode::NOT_FOUND);

    // No temp files
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn put_pack_without_checksum_returns_400() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let hex = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &hex[..2], hex);

    // Use regular authed_put (no X-Content-BLAKE2b header)
    let resp = authed_put(router, &pack_path, data).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let body_raw = body_bytes(resp).await;
    let body_text = String::from_utf8_lossy(&body_raw);
    assert!(
        body_text.contains("X-Content-BLAKE2b or X-Content-BLAKE3 header required"),
        "got: {body_text}"
    );
}

#[tokio::test]
async fn put_non_pack_without_checksum_succeeds() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 128];

    // Regular PUT to config (no checksum header) should succeed
    let resp = authed_put(router, CONFIG_PATH, data).await;
    assert_status(&resp, StatusCode::CREATED);
}

#[tokio::test]
async fn put_with_malformed_checksum_returns_400() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 128];

    // Too short
    let resp = authed_put_with_blake2b(router.clone(), CONFIG_PATH, data.clone(), "abcd").await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let body_raw = body_bytes(resp).await;
    let body_text = String::from_utf8_lossy(&body_raw);
    assert!(body_text.contains("64 hex characters"), "got: {body_text}");

    // Right length but not hex
    let bad = "g".repeat(64);
    let resp = authed_put_with_blake2b(router, CONFIG_PATH, data, &bad).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn put_non_pack_with_valid_checksum_succeeds() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 128];
    let checksum = blake2b_hex(&data);

    let resp = authed_put_with_blake2b(router, CONFIG_PATH, data, &checksum).await;
    assert_status(&resp, StatusCode::CREATED);
}

#[tokio::test]
async fn put_non_pack_with_wrong_checksum_returns_409() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 128];
    let wrong = "b".repeat(64);

    let resp = authed_put_with_blake2b(router, CONFIG_PATH, data, &wrong).await;
    assert_status(&resp, StatusCode::CONFLICT);
}

// -----------------------------------------------------------------------
// BLAKE3 checksum verification tests (repository format v3)
// -----------------------------------------------------------------------

#[tokio::test]
async fn put_pack_with_valid_blake3_checksum_succeeds() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let checksum = blake3_hex(&data);
    let pack_path = format!("/packs/{}/{}", &checksum[..2], checksum);

    let resp =
        authed_put_with_digests(router, &pack_path, data, &[("X-Content-BLAKE3", &checksum)]).await;
    assert_status(&resp, StatusCode::CREATED);
}

#[tokio::test]
async fn put_pack_with_wrong_blake3_checksum_returns_409() {
    let (router, _state, tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let real = blake3_hex(&data);
    let wrong = "a".repeat(64);
    let pack_path = format!("/packs/{}/{}", &real[..2], real);

    let resp = authed_put_with_digests(
        router.clone(),
        &pack_path,
        data,
        &[("X-Content-BLAKE3", &wrong)],
    )
    .await;
    assert_status(&resp, StatusCode::CONFLICT);
    let body_text = String::from_utf8_lossy(&body_bytes(resp).await).into_owned();
    assert!(
        body_text.contains("BLAKE3 checksum mismatch"),
        "got: {body_text}"
    );

    let resp = authed_get(router, &pack_path).await;
    assert_status(&resp, StatusCode::NOT_FOUND);
    assert_no_temp_files(tmp.path());
}

/// A BLAKE2b digest must not be accepted under the BLAKE3 header name, and
/// vice versa — otherwise a client/server algorithm mismatch would pass
/// verification and store a pack under the wrong name.
#[tokio::test]
async fn digest_headers_are_not_interchangeable() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0x5A; 256];
    let b3 = blake3_hex(&data);
    let b2 = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &b3[..2], b3);

    // BLAKE2b digest sent under the BLAKE3 header.
    let resp = authed_put_with_digests(
        router.clone(),
        &pack_path,
        data.clone(),
        &[("X-Content-BLAKE3", &b2)],
    )
    .await;
    assert_status(&resp, StatusCode::CONFLICT);

    // BLAKE3 digest sent under the BLAKE2b header.
    let resp =
        authed_put_with_digests(router, &pack_path, data, &[("X-Content-BLAKE2b", &b3)]).await;
    assert_status(&resp, StatusCode::CONFLICT);
}

/// Both headers at once is ambiguous — which one is authoritative? — so it
/// is refused rather than resolved by precedence.
#[tokio::test]
async fn put_with_both_digest_headers_returns_400() {
    let (router, _state, tmp) = setup_app(0);
    let data = vec![0xDE; 512];
    let b2 = blake2b_hex(&data);
    let b3 = blake3_hex(&data);
    let pack_path = format!("/packs/{}/{}", &b3[..2], b3);

    let resp = authed_put_with_digests(
        router,
        &pack_path,
        data,
        &[("X-Content-BLAKE2b", &b2), ("X-Content-BLAKE3", &b3)],
    )
    .await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let body_text = String::from_utf8_lossy(&body_bytes(resp).await).into_owned();
    assert!(body_text.contains("mutually exclusive"), "got: {body_text}");
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn put_with_malformed_blake3_checksum_returns_400() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0xAB; 128];

    let resp =
        authed_put_with_digests(router, CONFIG_PATH, data, &[("X-Content-BLAKE3", "abcd")]).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    let body_text = String::from_utf8_lossy(&body_bytes(resp).await).into_owned();
    assert!(
        body_text.contains("X-Content-BLAKE3") && body_text.contains("64 hex characters"),
        "got: {body_text}"
    );
}

// -----------------------------------------------------------------------
// Conditional GET of `index`
// -----------------------------------------------------------------------

const INDEX_PATH: &str = "/index";

async fn authed_get_with_headers(
    router: axum::Router,
    path: &str,
    headers: &[(&str, &str)],
) -> axum::response::Response {
    use tower::ServiceExt;
    let mut builder = axum::http::Request::builder()
        .method("GET")
        .uri(path)
        .header(
            "Authorization",
            format!("Bearer {}", super::super::test_helpers::TEST_TOKEN),
        );
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    router
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn get_index_if_none_match(router: axum::Router, hex: &str) -> axum::response::Response {
    let inm = format!("\"{hex}\"");
    authed_get_with_headers(router, INDEX_PATH, &[("If-None-Match", &inm)]).await
}

async fn put_index(router: axum::Router, data: &[u8]) -> String {
    let hex = blake3_hex(data);
    let resp = authed_put_with_digests(
        router,
        INDEX_PATH,
        data.to_vec(),
        &[("X-Content-BLAKE3", &hex)],
    )
    .await;
    assert!(resp.status().is_success(), "PUT /index: {}", resp.status());
    hex
}

#[tokio::test]
async fn index_get_with_matching_validator_is_304() {
    let (router, _state, _tmp) = setup_app(0);
    let hex = put_index(router.clone(), &[0x11; 300]).await;

    let resp = get_index_if_none_match(router, &hex).await;
    assert_status(&resp, StatusCode::NOT_MODIFIED);
    let etag = resp.headers().get("ETag").unwrap().to_str().unwrap();
    assert_eq!(etag, format!("\"{hex}\""));
    assert!(body_bytes(resp).await.is_empty());
}

#[tokio::test]
async fn index_get_with_other_validator_is_200() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0x11; 300];
    put_index(router.clone(), &data).await;

    let resp = get_index_if_none_match(router, &"0".repeat(64)).await;
    assert_status(&resp, StatusCode::OK);
    assert_eq!(body_bytes(resp).await, data);
}

#[tokio::test]
async fn index_without_record_is_200() {
    // A PUT without a digest leaves nothing to compare against.
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0x22; 300];
    let resp = authed_put(router.clone(), INDEX_PATH, data.clone()).await;
    assert_status(&resp, StatusCode::CREATED);
    let resp = get_index_if_none_match(router, &blake3_hex(&data)).await;
    assert_status(&resp, StatusCode::OK);

    // A file the server did not write (the restart case).
    let (router, _state, tmp) = setup_app(0);
    std::fs::write(tmp.path().join("index"), &data).unwrap();
    let resp = get_index_if_none_match(router, &blake3_hex(&data)).await;
    assert_status(&resp, StatusCode::OK);
    assert_eq!(body_bytes(resp).await, data);
}

#[tokio::test]
async fn index_replaced_on_disk_is_200() {
    let (router, _state, tmp) = setup_app(0);
    let hex = put_index(router.clone(), &[0x33; 300]).await;

    let staged = tmp.path().join("staged-index");
    std::fs::write(&staged, vec![0x44; 300]).unwrap();
    // Same length, so off Unix only the mtime tells the files apart.
    std::fs::File::options()
        .write(true)
        .open(&staged)
        .unwrap()
        .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(2))
        .unwrap();
    std::fs::rename(&staged, tmp.path().join("index")).unwrap();

    let resp = get_index_if_none_match(router, &hex).await;
    assert_status(&resp, StatusCode::OK);
    assert_eq!(body_bytes(resp).await, vec![0x44; 300]);
}

#[tokio::test]
async fn index_put_with_blake2b_clears_record() {
    // An older client's PUT: verified, but not a validator newer
    // clients could ever send.
    let (router, _state, _tmp) = setup_app(0);
    let first = put_index(router.clone(), &[0x55; 300]).await;

    let data = vec![0x66; 300];
    let resp = authed_put_with_blake2b(
        router.clone(),
        INDEX_PATH,
        data.clone(),
        &blake2b_hex(&data),
    )
    .await;
    assert_status(&resp, StatusCode::NO_CONTENT);

    for hex in [first, blake2b_hex(&data), blake3_hex(&data)] {
        let resp = get_index_if_none_match(router.clone(), &hex).await;
        assert_status(&resp, StatusCode::OK);
    }
}

/// A rejected PUT leaves the previous file, and so its record, in place.
#[tokio::test]
async fn index_put_digest_mismatch_keeps_the_previous_record() {
    let (router, _state, _tmp) = setup_app(0);
    let hex = put_index(router.clone(), &[0x77; 300]).await;

    let resp =
        authed_put_with_blake2b(router.clone(), INDEX_PATH, vec![0x88; 300], &"a".repeat(64)).await;
    assert_status(&resp, StatusCode::CONFLICT);

    let resp = get_index_if_none_match(router, &hex).await;
    assert_status(&resp, StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn if_none_match_on_other_keys_is_ignored() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0x99; 100];
    let hex = blake2b_hex(&data);
    let resp = authed_put_with_blake2b(router.clone(), CONFIG_PATH, data, &hex).await;
    assert_status(&resp, StatusCode::CREATED);

    let inm = format!("\"{hex}\"");
    let resp = authed_get_with_headers(router, CONFIG_PATH, &[("If-None-Match", &inm)]).await;
    assert_status(&resp, StatusCode::OK);
}

#[tokio::test]
async fn range_read_of_index_ignores_if_none_match() {
    let (router, _state, _tmp) = setup_app(0);
    let hex = put_index(router.clone(), &[0xAA; 300]).await;

    let inm = format!("\"{hex}\"");
    let resp = authed_get_with_headers(
        router,
        INDEX_PATH,
        &[("If-None-Match", &inm), ("Range", "bytes=0-9")],
    )
    .await;
    assert_status(&resp, StatusCode::PARTIAL_CONTENT);
}

#[tokio::test]
async fn deleted_index_is_404_not_304() {
    let (router, _state, _tmp) = setup_app(0);
    let hex = put_index(router.clone(), &[0xBB; 300]).await;
    let resp = authed_delete(router.clone(), INDEX_PATH).await;
    assert_status(&resp, StatusCode::NO_CONTENT);

    let resp = get_index_if_none_match(router, &hex).await;
    assert_status(&resp, StatusCode::NOT_FOUND);
}

/// Consistency check, not a race test: after two overlapping PUTs the
/// record describes whichever file is left on disk, and only that one.
#[tokio::test]
async fn index_record_matches_the_file_left_on_disk() {
    let (router, _state, tmp) = setup_app(0);
    let a = vec![0xC1; 300];
    let b = vec![0xC2; 300];
    let (hex_a, hex_b) = tokio::join!(put_index(router.clone(), &a), put_index(router.clone(), &b));

    let on_disk = std::fs::read(tmp.path().join("index")).unwrap();
    let (kept, other) = if on_disk == a {
        (hex_a, hex_b)
    } else {
        assert_eq!(on_disk, b);
        (hex_b, hex_a)
    };
    let resp = get_index_if_none_match(router.clone(), &kept).await;
    assert_status(&resp, StatusCode::NOT_MODIFIED);
    let resp = get_index_if_none_match(router, &other).await;
    assert_status(&resp, StatusCode::OK);
}

/// The old-client path must keep working against a new server: this is the
/// `old client + v2 repo + new server` row of the compatibility matrix.
#[tokio::test]
async fn old_style_blake2b_pack_upload_still_succeeds() {
    let (router, _state, _tmp) = setup_app(0);
    let data = vec![0x77; 1024];
    let checksum = blake2b_hex(&data);
    let pack_path = format!("/packs/{}/{}", &checksum[..2], checksum);

    let resp = authed_put_with_blake2b(router, &pack_path, data, &checksum).await;
    assert_status(&resp, StatusCode::CREATED);
}
// ── Conditional PUT (`If-None-Match: *`) ──────────────────────────────

async fn put_if_none_match(
    router: axum::Router,
    path: &str,
    value: &str,
    body: Vec<u8>,
) -> axum::response::Response {
    use tower::ServiceExt;
    let req = authed_request("PUT", path)
        .header("Content-Length", body.len().to_string())
        .header("If-None-Match", value)
        .body(Body::from(body))
        .unwrap();
    router.oneshot(req).await.unwrap()
}

#[tokio::test]
async fn conditional_put_creates_then_refuses_with_412() {
    let (router, state, tmp) = setup_app(1_000_000);
    let resp = put_if_none_match(router.clone(), "/locks/a", "*", b"first".to_vec()).await;
    assert_status(&resp, StatusCode::CREATED);
    let used = state.quota_used();

    let resp = put_if_none_match(router.clone(), "/locks/a", "*", b"second".to_vec()).await;
    assert_status(&resp, StatusCode::PRECONDITION_FAILED);
    assert_eq!(std::fs::read(tmp.path().join("locks/a")).unwrap(), b"first");
    assert_eq!(state.quota_used(), used, "a 412 commits nothing");
    assert_eq!(state.quota_reserved(), 0);
    assert_no_temp_files(tmp.path());
}

#[tokio::test]
async fn conditional_put_rejects_other_if_none_match_values() {
    let (router, _state, tmp) = setup_app(0);
    let resp = put_if_none_match(router, "/locks/a", "\"abc\"", b"x".to_vec()).await;
    assert_status(&resp, StatusCode::BAD_REQUEST);
    assert!(!tmp.path().join("locks/a").exists());
}

/// Create-only answers "exists" before the append-only refusal.
#[tokio::test]
async fn conditional_put_on_existing_write_once_key_is_412_in_append_only() {
    let (router, _state, tmp) = setup_app_append_only(0);
    let resp = authed_put(router.clone(), CONFIG_PATH, b"cfg".to_vec()).await;
    assert_status(&resp, StatusCode::CREATED);
    let resp = put_if_none_match(router.clone(), CONFIG_PATH, "*", b"other".to_vec()).await;
    assert_status(&resp, StatusCode::PRECONDITION_FAILED);
    assert_eq!(std::fs::read(tmp.path().join("config")).unwrap(), b"cfg");
    // A plain overwrite is still refused as before.
    let resp = authed_put(router, CONFIG_PATH, b"other".to_vec()).await;
    assert_status(&resp, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn conditional_put_of_index_creates_then_refuses() {
    let (router, _state, tmp) = setup_app(0);
    let resp = put_if_none_match(router.clone(), "/index", "*", b"i1".to_vec()).await;
    assert_status(&resp, StatusCode::CREATED);
    let resp = put_if_none_match(router, "/index", "*", b"i2".to_vec()).await;
    assert_status(&resp, StatusCode::PRECONDITION_FAILED);
    assert_eq!(std::fs::read(tmp.path().join("index")).unwrap(), b"i1");
}

/// The race path: the target appears after the existence check, while the
/// body is still streaming. The no-clobber rename must decide it
/// (`expected`: 412 for a conditional PUT), leave the other writer's
/// bytes `winner`, and release the reservation.
async fn conditional_put_loses_race(key: &str) {
    put_races_a_creator(key, true, b"winner", StatusCode::PRECONDITION_FAILED).await;
}

async fn put_races_a_creator(key: &str, conditional: bool, winner: &[u8], expected: StatusCode) {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tower::ServiceExt;

    let (router, state, tmp) = setup_app(1_000_000);
    let target = tmp.path().join(key);
    let dir = target.parent().unwrap().to_path_buf();
    let used = state.quota_used();

    let release = Arc::new(AtomicBool::new(false));
    let gate = Arc::clone(&release);
    let body = b"loser".to_vec();
    let stream = futures_util::stream::unfold(Some(body.clone()), move |chunk| {
        let gate = Arc::clone(&gate);
        async move {
            let chunk = chunk?;
            while !gate.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Some((
                Ok::<_, std::io::Error>(axum::body::Bytes::from(chunk)),
                None,
            ))
        }
    });
    let mut req =
        authed_request("PUT", &format!("/{key}")).header("Content-Length", body.len().to_string());
    if conditional {
        req = req.header("If-None-Match", "*");
    }
    let req = req.body(Body::from_stream(stream)).unwrap();
    let handle = tokio::spawn(router.oneshot(req));

    // The temp file exists once the handler is past the existence check
    // and the quota reservation, and is waiting for the body.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while temp_file_count(&dir) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no temp file appeared"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    std::fs::write(&target, winner).unwrap();
    release.store(true, Ordering::SeqCst);

    let resp = handle.await.unwrap().unwrap();
    assert_status(&resp, expected);
    assert_eq!(std::fs::read(&target).unwrap(), winner);
    assert_eq!(state.quota_used(), used, "a lost race commits nothing");
    assert_eq!(state.quota_reserved(), 0, "the reservation is released");
    assert_eq!(temp_file_count(&dir), 0);
}

#[tokio::test]
async fn conditional_put_race_is_decided_by_the_rename() {
    conditional_put_loses_race("locks/raced").await;
}

#[tokio::test]
async fn conditional_put_race_is_decided_by_the_rename_for_index() {
    conditional_put_loses_race("index").await;
}

/// A plain PUT of a head that another writer creates while the body
/// streams: other bytes are refused (409), the same bytes acknowledged.
#[tokio::test]
async fn head_put_race_is_decided_by_the_rename() {
    put_races_a_creator("index.h/9", false, b"winner", StatusCode::CONFLICT).await;
    put_races_a_creator("index.h/9", false, b"loser", StatusCode::NO_CONTENT).await;
}

/// Move a file's mtime an hour back, so a rewrite would be visible.
fn age_file(path: &std::path::Path) -> std::time::SystemTime {
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(old)
        .unwrap();
    std::fs::metadata(path).unwrap().modified().unwrap()
}

/// The identity of the file at `path`: its mtime and (unix) inode.
fn file_identity(path: &std::path::Path) -> (std::time::SystemTime, u64) {
    let meta = std::fs::metadata(path).unwrap();
    #[cfg(unix)]
    let ino = std::os::unix::fs::MetadataExt::ino(&meta);
    #[cfg(not(unix))]
    let ino = 0;
    (meta.modified().unwrap(), ino)
}

/// Every PUT of `index.d/<id>` is refused unless `<id>` is the BLAKE3 of
/// the body, whatever digest header (if any) the PUT carries.
#[tokio::test]
async fn index_object_put_checks_the_name() {
    for append_only in [false, true] {
        for header in [Some("X-Content-BLAKE3"), Some("X-Content-BLAKE2b"), None] {
            let ctx = format!("append_only={append_only} header={header:?}");
            let (router, state, tmp) = setup_app_with(1_000_000, append_only);
            let put = |key: String, body: &'static [u8]| {
                let router = router.clone();
                async move {
                    let digest = match header {
                        Some("X-Content-BLAKE3") => blake3_hex(body),
                        _ => blake2b_hex(body),
                    };
                    let digests: Vec<(&str, &str)> =
                        header.map(|h| (h, digest.as_str())).into_iter().collect();
                    authed_put_with_digests(router, &format!("/{key}"), body.to_vec(), &digests)
                        .await
                }
            };

            let good = format!("index.d/{}", blake3_hex(b"named"));
            let resp = put(good.clone(), b"named").await;
            assert_eq!(resp.status(), StatusCode::CREATED, "{ctx}");
            assert_eq!(std::fs::read(tmp.path().join(&good)).unwrap(), b"named");
            let used = state.quota_used();

            let bad = format!("index.d/{}", blake3_hex(b"claimed"));
            let resp = put(bad.clone(), b"other").await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "{ctx}");
            assert!(!tmp.path().join(&bad).exists(), "{ctx}");
            assert_eq!(state.quota_used(), used, "{ctx}");
            assert_eq!(state.quota_reserved(), 0, "{ctx}");
            assert_no_temp_files(&tmp.path().join("index.d"));
        }
    }
}

/// A PUT onto an existing index object stores nothing: the same bytes are
/// acknowledged (204) without renewing the file, other bytes under its
/// name are refused (409) before the existing object is considered.
#[tokio::test]
async fn index_object_reput_keeps_the_file() {
    for append_only in [false, true] {
        let ctx = format!("append_only={append_only}");
        let (router, state, tmp) = setup_app_with(1_000_000, append_only);
        let key = format!("index.d/{}", blake3_hex(b"object"));
        let path = tmp.path().join(&key);
        let resp = put_with_blake3(router.clone(), &key, b"object").await;
        assert_eq!(resp.status(), StatusCode::CREATED, "{ctx}");
        age_file(&path);
        let before = file_identity(&path);
        let used = state.quota_used();

        let resp = put_with_blake3(router.clone(), &key, b"object").await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT, "{ctx}");
        assert_eq!(file_identity(&path), before, "{ctx}");
        assert_eq!(state.quota_used(), used, "{ctx}");
        assert_eq!(state.quota_reserved(), 0, "{ctx}");

        let resp = put_with_blake3(router.clone(), &key, b"impostor").await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{ctx}");
        assert_eq!(std::fs::read(&path).unwrap(), b"object", "{ctx}");
        assert_eq!(file_identity(&path), before, "{ctx}");
        assert_eq!(state.quota_used(), used, "{ctx}");
        assert_eq!(state.quota_reserved(), 0, "{ctx}");
        assert_no_temp_files(&tmp.path().join("index.d"));
    }
}

/// `index.h/<gen>` is write-once in every mode: the same bytes again are
/// acknowledged without a write, other bytes refused, and a create-only
/// PUT answers "exists" either way.
#[tokio::test]
async fn head_is_write_once_in_every_mode() {
    for append_only in [false, true] {
        let ctx = format!("append_only={append_only}");
        let (router, state, tmp) = setup_app_with(1_000_000, append_only);
        let path = tmp.path().join("index.h/3");
        let resp = authed_put(router.clone(), "/index.h/3", b"head".to_vec()).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "{ctx}");
        age_file(&path);
        let before = file_identity(&path);
        let used = state.quota_used();

        let resp = authed_put(router.clone(), "/index.h/3", b"head".to_vec()).await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT, "{ctx}");
        assert_eq!(file_identity(&path), before, "{ctx}");

        let resp = authed_put(router.clone(), "/index.h/3", b"other".to_vec()).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{ctx}");
        assert_eq!(std::fs::read(&path).unwrap(), b"head", "{ctx}");
        assert_eq!(file_identity(&path), before, "{ctx}");
        assert_eq!(state.quota_used(), used, "{ctx}");
        assert_eq!(state.quota_reserved(), 0, "{ctx}");

        let resp = put_if_none_match(router, "/index.h/3", "*", b"head".to_vec()).await;
        assert_eq!(resp.status(), StatusCode::PRECONDITION_FAILED, "{ctx}");
        assert_no_temp_files(&tmp.path().join("index.h"));
    }
}

/// Append-only refuses deletes of index heads, index objects and pack
/// maps, alone and in a batch; temp debris under `index.d/` stays
/// deletable.
#[tokio::test]
async fn append_only_refuses_index_deletes() {
    let (router, _state, tmp) = setup_app_append_only(0);
    let hex = "0123456789abcdef".repeat(4);
    let keys = [
        format!("index.d/{hex}"),
        "index.h/1".to_string(),
        format!("packmaps/{hex}"),
    ];
    for key in &keys {
        let path = tmp.path().join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"x").unwrap();
    }
    for key in &keys {
        let resp = authed_delete(router.clone(), &format!("/{key}")).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{key}");
        let body = serde_json::to_vec(&[key]).unwrap();
        let resp = authed_post(router.clone(), "/?batch-delete", body).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "batch {key}");
        assert!(tmp.path().join(key).exists(), "{key}");
    }
    std::fs::write(tmp.path().join("index.d/.tmp.x.1"), b"partial").unwrap();
    let resp = authed_delete(router, "/index.d/.tmp.x.1").await;
    assert_status(&resp, StatusCode::NO_CONTENT);
    assert!(!tmp.path().join("index.d/.tmp.x.1").exists());
}

#[tokio::test]
async fn list_mtime_is_added_only_on_request() {
    let (router, _state, _tmp) = setup_app(0);
    let resp = authed_put(router.clone(), "/locks/a", b"abc".to_vec()).await;
    assert_status(&resp, StatusCode::CREATED);

    let resp = authed_get(router.clone(), "/locks?list&sized").await;
    let raw = body_bytes(resp).await;
    let json: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(json, serde_json::json!([{"key": "locks/a", "size": 3}]));

    let resp = authed_get(router, "/locks?list&sized&mtime").await;
    let keys: Vec<vykar_protocol::SizedKey> =
        serde_json::from_slice(&body_bytes(resp).await).unwrap();
    let now_ms = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let [k] = keys.as_slice() else {
        panic!("one key expected: {keys:?}");
    };
    let mtime = k.mtime_ms.expect("mtime_ms requested");
    assert!(
        now_ms.abs_diff(mtime) < 60_000,
        "mtime {mtime}, now {now_ms}"
    );
}
