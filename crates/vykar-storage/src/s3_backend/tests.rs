use super::test_support::*;
use super::*;
use crate::{ConditionalSupport, Created};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

// ── Helpers ──────────────────────────────────────────────────────

/// Read request headers and drain any body indicated by Content-Length,
/// returning both the header lines and the captured body bytes.
///
/// Draining is load-bearing on Windows: closing a socket with unread
/// receive data triggers WSAECONNRESET (os error 10054) on the peer,
/// which ureq surfaces as a transport error. Linux tolerates it.
pub(super) fn read_request(reader: &mut BufReader<TcpStream>) -> (Vec<String>, Vec<u8>) {
    let mut lines = Vec::new();
    let mut content_len = 0usize;
    let mut line = String::new();
    loop {
        line.clear();
        reader.read_line(&mut line).unwrap();
        if line.trim().is_empty() {
            break;
        }
        if let Some(val) = line.to_lowercase().strip_prefix("content-length:") {
            content_len = val.trim().parse().unwrap_or(0);
        }
        lines.push(line.trim().to_string());
    }
    let mut body = vec![0u8; content_len];
    if content_len > 0 {
        reader.read_exact(&mut body).unwrap();
    }
    (lines, body)
}

/// Single-response TCP mock server.
fn mock_server(response: &str) -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let response = response.to_string();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        read_request(&mut reader);
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
    });
    (port, handle)
}

/// Multi-response TCP mock server.
fn mock_server_multi(responses: Vec<String>) -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        for response in &responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let _ = read_request(&mut reader);
            stream.write_all(response.as_bytes()).unwrap();
            stream.flush().unwrap();
            drop(stream);
        }
    });
    (port, handle)
}

/// Single-response mock that captures the full request (request line + headers).
pub(super) fn mock_server_capture(
    response: &str,
) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let response = response.to_string();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured);
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        *captured_clone.lock().unwrap() = read_request(&mut reader).0;
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
    });
    (port, captured, handle)
}

/// Multi-response mock that captures all requests.
#[allow(clippy::type_complexity)]
fn mock_server_capture_multi(
    responses: Vec<String>,
) -> (
    u16,
    Arc<Mutex<Vec<Vec<String>>>>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured);
    let handle = std::thread::spawn(move || {
        for response in &responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (lines, _) = read_request(&mut reader);
            captured_clone.lock().unwrap().push(lines);
            stream.write_all(response.as_bytes()).unwrap();
            stream.flush().unwrap();
            drop(stream);
        }
    });
    (port, captured, handle)
}

/// Multi-response mock that captures each request's header lines and body.
#[allow(clippy::type_complexity)]
pub(super) fn mock_server_capture_bodies(
    responses: Vec<String>,
) -> (
    u16,
    Arc<Mutex<Vec<(Vec<String>, Vec<u8>)>>>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured);
    let handle = std::thread::spawn(move || {
        for response in &responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let request = read_request(&mut reader);
            captured_clone.lock().unwrap().push(request);
            stream.write_all(response.as_bytes()).unwrap();
            stream.flush().unwrap();
            drop(stream);
        }
    });
    (port, captured, handle)
}

/// Generate ListBucketResult XML for rusty_s3 parser.
fn list_xml(keys: &[(&str, u64)], next_token: Option<&str>) -> String {
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <Prefix></Prefix>
  <KeyCount>"#,
    );
    xml.push_str(&keys.len().to_string());
    xml.push_str("</KeyCount>\n  <MaxKeys>1000</MaxKeys>\n  <IsTruncated>");
    xml.push_str(if next_token.is_some() {
        "true"
    } else {
        "false"
    });
    xml.push_str("</IsTruncated>\n");
    for (key, size) in keys {
        xml.push_str(&format!(
            "  <Contents>\n    <Key>{key}</Key>\n    \
             <LastModified>2024-01-01T00:00:00.000Z</LastModified>\n    \
             <ETag>\"abc\"</ETag>\n    \
             <Size>{size}</Size>\n    \
             <StorageClass>STANDARD</StorageClass>\n  </Contents>\n"
        ));
    }
    if let Some(token) = next_token {
        xml.push_str(&format!(
            "  <NextContinuationToken>{token}</NextContinuationToken>\n"
        ));
    }
    xml.push_str("  <EncodingType>url</EncodingType>\n</ListBucketResult>");
    xml
}

fn http_ok(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

// ── 1. s3_check_status via GET ──────────────────────────────────

#[test]
fn get_200_succeeds() {
    let body = "hello";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, Some(b"hello".to_vec()));
    handle.join().unwrap();
}

#[test]
fn get_404_returns_none() {
    let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, None);
    handle.join().unwrap();
}

#[test]
fn get_429_retries_then_succeeds() {
    let body = "data";
    let responses = vec![
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    ];
    let (port, handle) = mock_server_multi(responses);
    let backend = s3_backend(port, fast_retry(), false);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, Some(b"data".to_vec()));
    handle.join().unwrap();
}

#[test]
fn get_500_retries_then_succeeds() {
    let body = "ok";
    let responses = vec![
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    ];
    let (port, handle) = mock_server_multi(responses);
    let backend = s3_backend(port, fast_retry(), false);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, Some(b"ok".to_vec()));
    handle.join().unwrap();
}

// ── 2. XML error body diagnostics ───────────────────────────────

#[test]
fn get_error_body_preserved() {
    let xml = s3_error_xml("AccessDenied", "Access Denied");
    let resp = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.get("testkey").unwrap_err().to_string();
    assert!(err.contains("AccessDenied"), "got: {err}");
    handle.join().unwrap();
}

#[test]
fn get_error_body_truncated() {
    let big_body = "X".repeat(2000);
    let resp = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{big_body}",
        big_body.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.get("testkey").unwrap_err().to_string();
    assert!(err.contains("(truncated)"), "got: {err}");
    handle.join().unwrap();
}

// ── 3. GET_RANGE ────────────────────────────────────────────────

#[test]
fn get_range_404_returns_none() {
    let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    let result = backend.get_range("testkey", 0, 10).unwrap();
    assert_eq!(result, None);
    handle.join().unwrap();
}

#[test]
fn get_range_truncated_body_retries() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        // Request 1: truncated (declare 50 bytes, send 5, close)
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
                           Content-Length: 50\r\nConnection: close\r\n\r\n";
            stream.write_all(headers.as_bytes()).unwrap();
            stream.write_all(&[0xABu8; 5]).unwrap();
            stream.flush().unwrap();
            drop(stream);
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
                           Content-Length: 50\r\nConnection: close\r\n\r\n";
            stream.write_all(headers.as_bytes()).unwrap();
            stream.write_all(&[0xABu8; 50]).unwrap();
            stream.flush().unwrap();
        }
    });
    let backend = s3_backend(port, fast_retry(), false);
    let result = backend.get_range("testkey", 0, 50).unwrap().unwrap();
    assert_eq!(result.len(), 50);
    handle.join().unwrap();
}

#[test]
fn get_range_200_is_permanent_error() {
    let body = "full object";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.get_range("testkey", 0, 10).unwrap_err().to_string();
    assert!(err.contains("200 instead of 206"), "got: {err}");
    assert_eq!(
        err.matches("S3 GET_RANGE testkey: ").count(),
        1,
        "got: {err}"
    );
    handle.join().unwrap();
}

#[test]
fn get_range_soft_delete_tombstone_returns_none() {
    // HEAD returns Content-Length: 0 → size() returns None → get_range short-circuits.
    // Use capture mock to assert exactly one request (HEAD) is made — no range GET.
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, captured, handle) = mock_server_capture(resp);
    let backend = s3_backend(port, no_retry(), true);
    let result = backend.get_range("testkey", 0, 10).unwrap();
    assert_eq!(result, None);
    let lines = captured.lock().unwrap();
    let request_line = &lines[0];
    assert!(
        request_line.starts_with("HEAD "),
        "expected HEAD request, got: {request_line}"
    );
    handle.join().unwrap();
}

#[test]
fn get_range_zero_length_errors() {
    let backend = s3_backend(1, no_retry(), false);
    let err = backend.get_range("testkey", 0, 0).unwrap_err().to_string();
    assert!(err.contains("zero-length read requested"), "got: {err}");
}

#[test]
fn get_range_overflow_errors() {
    let backend = s3_backend(1, no_retry(), false);
    let err = backend
        .get_range("testkey", u64::MAX, 2)
        .unwrap_err()
        .to_string();
    assert!(err.contains("overflows u64"), "got: {err}");
}

/// A 206 whose body is `len` bytes, with `content_range` as its header when given.
fn partial_response(content_range: Option<&str>, len: usize) -> String {
    let range = content_range.map_or(String::new(), |r| format!("Content-Range: {r}\r\n"));
    format!(
        "HTTP/1.1 206 Partial Content\r\n{range}Content-Length: {len}\r\nConnection: close\r\n\r\n{}",
        "x".repeat(len)
    )
}

#[test]
fn get_range_rejects_mismatched_content_range() {
    // Requested bytes 10-59; the server answers for bytes 0-49.
    let (port, handle) = mock_server(&partial_response(Some("bytes 0-49/1000"), 50));
    // fast_retry: a permanent error is not retried, so one request suffices.
    let backend = s3_backend(port, fast_retry(), false);
    let err = backend
        .get_range("testkey", 10, 50)
        .unwrap_err()
        .to_string();
    assert!(err.contains("Content-Range mismatch"), "got: {err}");
    assert_eq!(
        err.matches("S3 GET_RANGE testkey: ").count(),
        1,
        "got: {err}"
    );
    handle.join().unwrap();
}

#[test]
fn get_range_rejects_malformed_content_range() {
    let (port, handle) = mock_server(&partial_response(Some("0-49/1000"), 50));
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.get_range("testkey", 0, 50).unwrap_err().to_string();
    assert!(err.contains("malformed Content-Range"), "got: {err}");
    handle.join().unwrap();
}

#[test]
fn get_range_accepts_matching_content_range() {
    let (port, handle) = mock_server(&partial_response(Some("bytes 10-59/1000"), 50));
    let backend = s3_backend(port, no_retry(), false);
    let got = backend.get_range("testkey", 10, 50).unwrap().unwrap();
    assert_eq!(got.len(), 50);
    handle.join().unwrap();
}

#[test]
fn get_range_accepts_absent_content_range() {
    let (port, handle) = mock_server(&partial_response(None, 50));
    let backend = s3_backend(port, no_retry(), false);
    let got = backend.get_range("testkey", 10, 50).unwrap().unwrap();
    assert_eq!(got.len(), 50);
    handle.join().unwrap();
}

// ── 4. HEAD: exists() and size() ────────────────────────────────

#[test]
fn exists_true_on_200() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 42\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    assert!(backend.exists("testkey").unwrap());
    handle.join().unwrap();
}

#[test]
fn exists_false_on_404() {
    let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    assert!(!backend.exists("testkey").unwrap());
    handle.join().unwrap();
}

#[test]
fn exists_soft_delete_tombstone_false() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), true);
    assert!(!backend.exists("testkey").unwrap());
    handle.join().unwrap();
}

/// iDrive e2 answers HEAD of a key whose current version is a delete marker
/// with 405 and `x-amz-delete-marker: true` (no `versionId` sent).
const DELETE_MARKER_405: &str = "HTTP/1.1 405 Method Not Allowed\r\nx-amz-delete-marker: true\r\nx-amz-version-id: v1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

#[test]
fn exists_false_on_delete_marker_405() {
    let (port, handle) = mock_server(DELETE_MARKER_405);
    let backend = s3_backend(port, no_retry(), false);
    assert!(!backend.exists("testkey").unwrap());
    handle.join().unwrap();
}

#[test]
fn size_none_on_delete_marker_405() {
    let (port, handle) = mock_server(DELETE_MARKER_405);
    let backend = s3_backend(port, no_retry(), false);
    assert_eq!(backend.size("testkey").unwrap(), None);
    handle.join().unwrap();
}

#[test]
fn exists_errors_on_405_without_delete_marker() {
    let resp = "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.exists("testkey").unwrap_err().to_string();
    assert!(err.contains("HTTP 405"), "got: {err}");
    handle.join().unwrap();
}

#[test]
fn size_missing_content_length() {
    let resp = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.size("testkey").unwrap_err().to_string();
    assert!(err.contains("missing Content-Length"), "got: {err}");
    handle.join().unwrap();
}

#[test]
fn size_rejects_invalid_content_length() {
    // ureq 3 rejects non-numeric Content-Length at the protocol level,
    // so this is a smoke test that the error surfaces through size().
    // Direct validation coverage lives in http_util::tests.
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: garbage\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    backend.size("testkey").unwrap_err();
    handle.join().unwrap();
}

#[test]
fn size_200_returns_some() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 42\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    assert_eq!(backend.size("testkey").unwrap(), Some(42));
    handle.join().unwrap();
}

#[test]
fn size_404_returns_none() {
    let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), false);
    assert_eq!(backend.size("testkey").unwrap(), None);
    handle.join().unwrap();
}

#[test]
fn size_soft_delete_zero_returns_none() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), true);
    let result = backend.size("testkey").unwrap();
    assert_eq!(result, None);
    handle.join().unwrap();
}

// ── 5. LIST with canned S3 XML ──────────────────────────────────

#[test]
fn list_single_page() {
    let xml = list_xml(&[("snapshots/abc", 100), ("snapshots/def", 200)], None);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc", "snapshots/def"]);
    handle.join().unwrap();
}

#[test]
fn list_sized_single_page_reports_sizes() {
    let xml = list_xml(&[("snapshots/abc", 100), ("snapshots/def", 200)], None);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let listed = backend.list_sized("snapshots/").unwrap();
    assert_eq!(
        listed,
        vec![
            ListedObject {
                key: "snapshots/abc".into(),
                size: Some(100),
                mtime: None,
            },
            ListedObject {
                key: "snapshots/def".into(),
                size: Some(200),
                mtime: None,
            },
        ]
    );
    handle.join().unwrap();
}

#[test]
fn list_paginated() {
    let xml1 = list_xml(&[("snapshots/abc", 100)], Some("tok1"));
    let xml2 = list_xml(&[("snapshots/def", 200)], None);
    let responses = vec![
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml1}",
            xml1.len()
        ),
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml2}",
            xml2.len()
        ),
    ];
    let (port, captured, handle) = mock_server_capture_multi(responses);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc", "snapshots/def"]);

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    // Request 1: must include list-type=2, encoding-type=url, and exact prefix value
    let req1_line = &reqs[0][0];
    assert!(req1_line.contains("list-type=2"), "req1: {req1_line}");
    assert!(req1_line.contains("encoding-type=url"), "req1: {req1_line}");
    assert!(
        req1_line.contains("prefix=snapshots%2F") || req1_line.contains("prefix=snapshots/"),
        "expected prefix=snapshots/, req1: {req1_line}"
    );
    // Request 2: must include exact continuation-token value from page 1
    let req2_line = &reqs[1][0];
    assert!(
        req2_line.contains("continuation-token=tok1"),
        "expected continuation-token=tok1, req2: {req2_line}"
    );
    handle.join().unwrap();
}

#[test]
fn list_url_encoded_keys() {
    let xml = list_xml(&[("snapshots%2Fabc", 100)], None);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc"]);
    handle.join().unwrap();
}

#[test]
fn list_skips_directory_markers() {
    let xml = list_xml(&[("snapshots/", 0), ("snapshots/abc", 100)], None);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc"]);
    handle.join().unwrap();
}

#[test]
fn list_soft_delete_skips_zero_byte() {
    let xml = list_xml(&[("snapshots/tomb", 0), ("snapshots/live", 100)], None);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), true);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/live"]);
    handle.join().unwrap();
}

/// A soft-delete tombstone is a *known* zero size. rusty-s3 0.11 made Size
/// optional, and a server omitting it must not hide a live key.
#[test]
fn list_soft_delete_keeps_key_with_missing_size() {
    let xml = list_xml(&[("snapshots/tomb", 0), ("snapshots/nosize", 100)], None)
        .replace("<Size>100</Size>", "");
    assert!(
        !xml.contains("<Size>100"),
        "fixture should drop Size: {xml}"
    );
    let resp = http_ok(&xml);
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), true);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/nosize"]);
    handle.join().unwrap();
}

/// AWS/MinIO form-encode: a literal `+` arrives as `%2B`, a space as `+`.
/// Our own decode runs after rusty-s3's, so check the two don't compound.
#[test]
fn list_decodes_form_encoded_keys_once() {
    let xml = list_xml(&[("snapshots/a%2Bb", 100), ("snapshots/c+d", 100)], None);
    let resp = http_ok(&xml);
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/a+b", "snapshots/c d"]);
    handle.join().unwrap();
}

/// A space in the root may come back as `+`; nothing else stands in for
/// a root byte, and a key shorter than the root is outside it.
#[test]
fn strip_root_accepts_a_form_encoded_space_only() {
    assert_eq!(strip_root("my root/packs/ab", "my root/"), Some("packs/ab"));
    assert_eq!(strip_root("my+root/packs/ab", "my root/"), Some("packs/ab"));
    assert_eq!(strip_root("my root/packs/ab", "my+root/"), None);
    assert_eq!(strip_root("backups/other/x", "backups/vykar/"), None);
    assert_eq!(strip_root("my", "my root/"), None);
    assert_eq!(strip_root("m\u{e9}+root/x", "my root/"), None);
}

/// A root containing `+` is compared after decoding, so the decoded key
/// still starts with the raw root.
#[test]
fn list_with_root_containing_plus_strips_prefix() {
    let xml = list_xml(&[("back%2Bups/snapshots/abc", 100)], None);
    let resp = http_ok(&xml);
    let (port, handle) = mock_server(&resp);
    let backend = S3Backend::new(
        "test-bucket",
        "us-east-1",
        "back+ups",
        &format!("http://127.0.0.1:{port}"),
        "AKID",
        "SECRET",
        no_retry(),
        false,
        None,
    )
    .unwrap();
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc"]);
    handle.join().unwrap();
}

/// A truncated page may be empty; only IsTruncated=false ends the listing.
#[test]
fn list_follows_token_through_empty_page() {
    let xml1 = list_xml(&[("snapshots/abc", 100)], Some("tok1"));
    let xml2 = list_xml(&[], Some("tok2"));
    let xml3 = list_xml(&[("snapshots/def", 200)], None);
    let (port, captured, handle) =
        mock_server_capture_multi(vec![http_ok(&xml1), http_ok(&xml2), http_ok(&xml3)]);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc", "snapshots/def"]);
    assert_eq!(captured.lock().unwrap().len(), 3);
    handle.join().unwrap();
}

/// Stopping here would silently under-report keys, which is how a backup
/// tool loses track of data. It has to be an error.
#[test]
fn list_truncated_without_token_is_an_error() {
    let xml = list_xml(&[("snapshots/abc", 100)], None).replace(
        "<IsTruncated>false</IsTruncated>",
        "<IsTruncated>true</IsTruncated>",
    );
    let resp = http_ok(&xml);
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.list("snapshots/").unwrap_err().to_string();
    assert!(err.contains("failed to parse response"), "got: {err}");
    handle.join().unwrap();
}

/// A token alongside IsTruncated=false must not start another request: the
/// mock accepts one connection, so a second page would fail the listing.
#[test]
fn list_complete_page_ignores_stray_token() {
    let xml = list_xml(&[("snapshots/abc", 100)], Some("stale")).replace(
        "<IsTruncated>true</IsTruncated>",
        "<IsTruncated>false</IsTruncated>",
    );
    let resp = http_ok(&xml);
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc"]);
    handle.join().unwrap();
}

/// Servers that omit IsTruncated still paginate on the token alone.
#[test]
fn list_follows_token_when_is_truncated_absent() {
    let xml1 = list_xml(&[("snapshots/abc", 100)], Some("tok1"))
        .replace("<IsTruncated>true</IsTruncated>\n", "");
    let xml2 =
        list_xml(&[("snapshots/def", 200)], None).replace("<IsTruncated>false</IsTruncated>\n", "");
    assert!(!xml1.contains("IsTruncated") && !xml2.contains("IsTruncated"));
    let (port, handle) = mock_server_multi(vec![http_ok(&xml1), http_ok(&xml2)]);
    let backend = s3_backend(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc", "snapshots/def"]);
    handle.join().unwrap();
}

/// The endpoint is always scheme://host[:port], so path-style URLs must stay
/// `/<bucket>/<key>`, and the signed `host` must include a non-default port.
#[test]
fn signed_url_is_path_style_with_host_signed() {
    let backend = s3_backend(9000, no_retry(), false);
    let url = backend
        .bucket
        .get_object(Some(&backend.credentials), "packs/ab/cd")
        .sign(PRESIGN_DURATION);
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(url.port(), Some(9000));
    assert_eq!(url.path(), "/test-bucket/packs/ab/cd");
    assert!(
        url.query()
            .unwrap_or_default()
            .contains("X-Amz-SignedHeaders=host"),
        "got: {url}"
    );
}

// ── 6. PUT / DELETE status ──────────────────────────────────────

#[test]
fn put_429_retries() {
    let responses = vec![
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
    ];
    let (port, handle) = mock_server_multi(responses);
    let backend = s3_backend(port, fast_retry(), false);
    backend.put("testkey", b"data").unwrap();
    handle.join().unwrap();
}

#[test]
fn put_403_fails_immediately() {
    let xml = s3_error_xml("AccessDenied", "Access Denied");
    let resp_str = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp_str);
    let backend = s3_backend(port, fast_retry(), false);
    let err = backend.put("testkey", b"data").unwrap_err().to_string();
    assert!(err.contains("AccessDenied"), "got: {err}");
    handle.join().unwrap();
}

#[test]
fn delete_503_retries() {
    let responses = vec![
        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_string(),
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
    ];
    let (port, handle) = mock_server_multi(responses);
    let backend = s3_backend(port, fast_retry(), false);
    backend.delete("testkey").unwrap();
    handle.join().unwrap();
}

#[test]
fn delete_error_body_in_diagnostics() {
    let xml = s3_error_xml("AccessDenied", "Access Denied");
    let resp = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, handle) = mock_server(&resp);
    let backend = s3_backend(port, no_retry(), false);
    let err = backend.delete("testkey").unwrap_err().to_string();
    assert!(err.contains("AccessDenied"), "got: {err}");
    handle.join().unwrap();
}

/// Body S3 sends with `400 RequestTimeout` when an upload stalls.
fn request_timeout_xml() -> String {
    s3_error_xml(
        "RequestTimeout",
        "Your socket connection to the server was not read from or written to within the timeout period.",
    )
}

#[test]
fn put_400_request_timeout_retries_then_succeeds() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            ("400 Bad Request", request_timeout_xml())
        } else {
            ("200 OK", String::new())
        }
    });
    let backend = s3_backend(port, fast_retry(), false);
    backend.put("testkey", b"data").unwrap();
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn put_400_non_retryable_code_fails_without_retry() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ("400 Bad Request", s3_error_xml("InvalidArgument", "bad"))
    });
    let backend = s3_backend(port, fast_retry(), false);
    let err = backend.put("testkey", b"data").unwrap_err().to_string();
    assert!(err.contains("HTTP 400"), "got: {err}");
    assert!(err.contains("InvalidArgument"), "got: {err}");
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn put_400_request_timeout_exhausts_retries_with_body_in_message() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ("400 Bad Request", request_timeout_xml())
    });
    let backend = s3_backend(port, fast_retry(), false);
    let err = backend.put("testkey", b"data").unwrap_err().to_string();
    assert!(err.contains("S3 PUT testkey: HTTP 400:"), "got: {err}");
    assert!(err.contains("RequestTimeout"), "got: {err}");
    // fast_retry(): the first attempt plus max_retries (2).
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[test]
fn get_400_request_timeout_retries_then_succeeds() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            ("400 Bad Request", request_timeout_xml())
        } else {
            ("200 OK", "ok".to_string())
        }
    });
    let backend = s3_backend(port, fast_retry(), false);
    assert_eq!(backend.get("testkey").unwrap(), Some(b"ok".to_vec()));
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// A 400 that declares more body than it sends, then closes: the client's
/// error-body read fails mid-way (UnexpectedEof).
fn truncated_400() -> String {
    "HTTP/1.1 400 Bad Request\r\nContent-Length: 500\r\nConnection: close\r\n\r\n<Error><Code>Req"
        .to_string()
}

const EMPTY_200: &str = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

#[test]
fn get_400_truncated_error_body_retries_then_succeeds() {
    let (port, handle) = mock_server_multi(vec![truncated_400(), http_ok("ok")]);
    let backend = s3_backend(port, fast_retry(), false);
    assert_eq!(backend.get("testkey").unwrap(), Some(b"ok".to_vec()));
    // Both replies consumed: exactly one retry.
    handle.join().unwrap();
}

#[test]
fn put_400_truncated_error_body_retries_then_succeeds() {
    let (port, handle) = mock_server_multi(vec![truncated_400(), EMPTY_200.to_string()]);
    let backend = s3_backend(port, fast_retry(), false);
    backend.put("testkey", b"data").unwrap();
    handle.join().unwrap();
}

#[test]
fn get_400_truncated_error_body_exhausts_retries_with_status() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    // Non-blocking accept with a stop flag, so a missing or extra retry
    // shows in the count instead of hanging the test.
    listener.set_nonblocking(true).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let (attempts, stop) = (attempts.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        attempts.fetch_add(1, Ordering::SeqCst);
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let _ = read_request(&mut reader);
                        stream.write_all(truncated_400().as_bytes()).unwrap();
                        stream.flush().unwrap();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    Err(e) => panic!("accept: {e}"),
                }
            }
        })
    };
    let backend = s3_backend(port, fast_retry(), false);
    let err = backend.get("testkey").unwrap_err().to_string();
    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
    assert!(err.contains("HTTP 400"), "got: {err}");
    assert!(err.contains("body read error"), "got: {err}");
    // fast_retry(): the first attempt plus max_retries (2).
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

// ── 7. Range header signing ─────────────────────────────────────

#[test]
fn get_range_signs_range_header() {
    let body = [0xABu8; 10];
    // Build raw response bytes since body is binary
    let header_bytes =
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 10\r\nConnection: close\r\n\r\n";
    let mut raw = Vec::from(&header_bytes[..]);
    raw.extend_from_slice(&body);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured);
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut lines = Vec::new();
        let mut line = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            if line.trim().is_empty() {
                break;
            }
            lines.push(line.trim().to_string());
        }
        *captured_clone.lock().unwrap() = lines;
        stream.write_all(&raw).unwrap();
        stream.flush().unwrap();
    });

    let backend = s3_backend(port, no_retry(), false);
    let _result = backend.get_range("testkey", 0, 10).unwrap();

    let lines = captured.lock().unwrap();
    // Check wire headers contain range header
    let has_range = lines.iter().any(|l| {
        let lower = l.to_lowercase();
        lower.starts_with("range:") && lower.contains("bytes=0-9")
    });
    assert!(has_range, "expected range header, got: {lines:?}");
    // Check URL query string contains range in the exact SignedHeaders value.
    // SigV4 lists signed headers semicolon-delimited, URL-encoded: host%3Brange
    let request_line = &lines[0];
    assert!(
        request_line.contains("X-Amz-SignedHeaders=host%3Brange"),
        "expected X-Amz-SignedHeaders=host%3Brange, got: {request_line}"
    );
    handle.join().unwrap();
}

// ── 8. Soft-delete behavior ─────────────────────────────────────

#[test]
fn get_soft_delete_zero_byte_returns_none() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, handle) = mock_server(resp);
    let backend = s3_backend(port, no_retry(), true);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, None);
    handle.join().unwrap();
}

#[test]
fn delete_soft_delete_sends_put() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, captured, handle) = mock_server_capture(resp);
    let backend = s3_backend(port, no_retry(), true);
    backend.delete("testkey").unwrap();
    let lines = captured.lock().unwrap();
    let request_line = &lines[0];
    assert!(
        request_line.starts_with("PUT "),
        "expected PUT, got: {request_line}"
    );
    handle.join().unwrap();
}

// ── 9. Root prefix ──────────────────────────────────────────────

#[test]
fn get_with_root_sends_prefixed_path() {
    let body = "hello";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (port, captured, handle) = mock_server_capture(&resp);
    let backend = s3_backend_rooted(port, no_retry(), false);
    let result = backend.get("testkey").unwrap();
    assert_eq!(result, Some(b"hello".to_vec()));
    let lines = captured.lock().unwrap();
    let request_line = &lines[0];
    assert!(
        request_line.contains("/test-bucket/backups/vykar/testkey"),
        "expected prefixed path, got: {request_line}"
    );
    handle.join().unwrap();
}

/// A listed key outside the root is a server fault: the listing fails
/// instead of returning a key cut at the root's length.
#[test]
fn list_with_root_refuses_key_outside_root() {
    let xml = list_xml(
        &[
            ("backups/vykar/snapshots/abc", 100),
            ("backups/other/snapshots/def", 200),
        ],
        None,
    );
    let (port, handle) = mock_server(&http_ok(&xml));
    let backend = s3_backend_rooted(port, no_retry(), false);
    let err = backend.list("snapshots/").unwrap_err().to_string();
    assert!(err.contains("outside the repository root"), "{err}");
    assert!(err.contains("backups/other/snapshots/def"), "{err}");
    handle.join().unwrap();
}

#[test]
fn list_with_root_strips_prefix() {
    let xml = list_xml(
        &[
            ("backups/vykar/snapshots/abc", 100),
            ("backups/vykar/snapshots/def", 200),
        ],
        None,
    );
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    let (port, captured, handle) = mock_server_capture(&resp);
    let backend = s3_backend_rooted(port, no_retry(), false);
    let keys = backend.list("snapshots/").unwrap();
    assert_eq!(keys, vec!["snapshots/abc", "snapshots/def"]);
    // Check that the request includes the exact prefixed prefix value
    let lines = captured.lock().unwrap();
    let request_line = &lines[0];
    assert!(
        request_line.contains("prefix=backups%2Fvykar%2Fsnapshots%2F")
            || request_line.contains("prefix=backups/vykar/snapshots/"),
        "expected prefix=backups/vykar/snapshots/, got: {request_line}"
    );
    handle.join().unwrap();
}

// ── 10. create_dir ──────────────────────────────────────────────

#[test]
fn create_dir_sends_put_with_trailing_slash_and_md5() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, captured, handle) = mock_server_capture(resp);
    let backend = s3_backend(port, no_retry(), false);
    backend.create_dir("data").unwrap();
    let lines = captured.lock().unwrap();
    // Request method is PUT
    let request_line = &lines[0];
    assert!(
        request_line.starts_with("PUT "),
        "expected PUT, got: {request_line}"
    );
    // Path contains trailing slash
    assert!(
        request_line.contains("/test-bucket/data/"),
        "expected trailing slash, got: {request_line}"
    );
    // Headers contain content-md5
    let has_md5 = lines.iter().any(|l| {
        let lower = l.to_lowercase();
        lower.starts_with("content-md5:") && lower.contains("1b2m2y8asgtpgamy7phcfg==")
    });
    assert!(has_md5, "expected content-md5 header, got: {lines:?}");
    handle.join().unwrap();
}

#[test]
fn put_bytes_signs_content_type_and_md5() {
    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (port, captured, handle) = mock_server_capture(resp);
    let backend = s3_backend(port, no_retry(), false);
    backend.put("k", b"hello").unwrap();
    handle.join().unwrap();
    let lines = captured.lock().unwrap();
    assert!(
        lines[0].starts_with("PUT "),
        "expected PUT, got: {}",
        lines[0]
    );
    let header = |name: &str| {
        lines
            .iter()
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim().to_string())
    };
    assert_eq!(
        header("content-md5").as_deref(),
        Some("XUFAKrxLKna5cZ2REBfFkg==")
    );
    assert_eq!(
        header("content-type").as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(header("if-none-match"), None);
    // The presigned URL covers both headers.
    assert!(
        lines[0].contains("content-md5") && lines[0].contains("content-type"),
        "signed headers missing: {}",
        lines[0]
    );
}

// ── 11. Connection-close hint on exhausted PUT retries ──────────

/// Build a transport error carrying the given I/O kind, as the retry layer
/// produces it after exhausting retries on a connection-close PUT.
fn transport(kind: std::io::ErrorKind) -> HttpRetryError {
    HttpRetryError::Transport(format!("io: {kind:?}"), Some(kind))
}

#[test]
fn put_broken_pipe_appends_hint() {
    let err = transport(std::io::ErrorKind::BrokenPipe);
    let msg = s3_error("PUT", "index", err).to_string();
    assert!(
        msg.contains("connection was closed during the PUT request"),
        "expected hint, got: {msg}"
    );
    assert!(
        msg.contains("network middleware"),
        "expected candidate causes, got: {msg}"
    );
}

#[test]
fn put_connection_reset_and_aborted_append_hint() {
    for kind in [
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::ConnectionAborted,
    ] {
        let msg = s3_error("PUT", "index", transport(kind)).to_string();
        assert!(
            msg.contains("connection was closed during the PUT request"),
            "{kind:?}: expected hint, got: {msg}"
        );
    }
}

#[test]
fn put_pack_key_gets_upload_specific_clause() {
    let err = transport(std::io::ErrorKind::BrokenPipe);
    let msg = s3_error("PUT", "packs/ab/abcdef", err).to_string();
    assert!(
        msg.contains("Large pack uploads are most exposed"),
        "expected upload-specific clause, got: {msg}"
    );
}

#[test]
fn put_non_pack_key_omits_upload_specific_clause() {
    let err = transport(std::io::ErrorKind::BrokenPipe);
    let msg = s3_error("PUT", "snapshots/abc", err).to_string();
    assert!(
        msg.contains("connection was closed during the PUT request"),
        "expected hint, got: {msg}"
    );
    assert!(
        !msg.contains("Large pack uploads"),
        "non-pack key should not get upload-specific clause, got: {msg}"
    );
}

#[test]
fn put_non_close_transport_kind_gets_no_hint() {
    // A transport error whose kind is not a connection close must not get
    // the hint — it does not describe the failure. UnexpectedEof is a real
    // retryable transport kind (unlike a non-retryable kind, which the retry
    // layer maps to Permanent and never carries in Transport).
    let err = transport(std::io::ErrorKind::UnexpectedEof);
    let msg = s3_error("PUT", "packs/ab/abcdef", err).to_string();
    assert!(
        !msg.contains("connection was closed"),
        "non-close kind should not get hint, got: {msg}"
    );
}

#[test]
fn non_put_op_gets_no_hint() {
    // The same broken-pipe transport error on a GET (or any non-PUT op)
    // must not get the PUT-specific hint.
    let err = transport(std::io::ErrorKind::BrokenPipe);
    let msg = s3_error("GET", "packs/ab/abcdef", err).to_string();
    assert!(
        !msg.contains("connection was closed"),
        "non-PUT op should not get hint, got: {msg}"
    );
}

#[test]
fn s3_error_keeps_interrupted_typed() {
    assert!(matches!(
        s3_error("GET", "k", HttpRetryError::Interrupted),
        VykarError::Interrupted
    ));
}

#[test]
fn s3_cancel_during_retry_wait_returns_interrupted() {
    let (port, handle) =
        mock_server("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
    let token = CancelToken::new();
    let backend = s3_backend(
        port,
        RetryConfig {
            max_retries: 5,
            retry_delay_ms: 60_000,
            retry_max_delay_ms: 60_000,
        },
        false,
    )
    .with_cancel(token.clone());
    let bound = Duration::from_secs(5);
    std::thread::scope(|s| {
        let get = s.spawn(|| backend.get("config"));
        let deadline = std::time::Instant::now() + bound;
        while !handle.is_finished() {
            assert!(std::time::Instant::now() < deadline, "request not answered");
            std::thread::sleep(Duration::from_millis(5));
        }
        let cancelled_at = std::time::Instant::now();
        token.cancel();
        let err = get.join().unwrap().unwrap_err();
        let latency = cancelled_at.elapsed();
        assert!(matches!(err, VykarError::Interrupted), "{err}");
        assert!(latency < bound, "{latency:?}");
    });
    handle.join().unwrap();
}
// ── Conditional writes and list_meta ─────────────────────────────

fn conditional_backend(port: u16, retry: RetryConfig) -> S3Backend {
    s3_backend(port, retry, false).with_conditional_writes(S3ConditionalWrites::On)
}

#[test]
fn conditional_put_signs_and_sends_if_none_match() {
    let (port, captured, handle) = mock_server_capture_bodies(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_string(),
    ]);
    let backend = conditional_backend(port, no_retry());
    assert_eq!(
        backend.put_if_absent_raw("locks/k", b"d").unwrap(),
        Created::Yes
    );
    handle.join().unwrap();
    let (lines, body) = captured.lock().unwrap()[0].clone();
    assert_eq!(body, b"d");
    assert!(
        lines
            .iter()
            .any(|l| l.to_lowercase().replace(' ', "") == "if-none-match:*"),
        "{lines:?}"
    );
    let request_line = &lines[0];
    let target = request_line.split_whitespace().nth(1).unwrap();
    let url = url::Url::parse(&format!("http://h{target}")).unwrap();
    let signed = url
        .query_pairs()
        .find(|(k, _)| k == "X-Amz-SignedHeaders")
        .map(|(_, v)| v.into_owned())
        .unwrap();
    assert!(signed.split(';').any(|h| h == "if-none-match"), "{signed}");
}

#[test]
fn conditional_put_412_is_already_exists() {
    let port = serve(|_| {
        (
            "412 Precondition Failed",
            s3_error_xml("PreconditionFailed", "m"),
        )
    });
    let backend = conditional_backend(port, no_retry());
    assert_eq!(
        backend.put_if_absent_raw("locks/k", b"d").unwrap(),
        Created::AlreadyExists
    );
}

#[test]
fn conditional_put_retries_409() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            (
                "409 Conflict",
                s3_error_xml("ConditionalRequestConflict", "m"),
            )
        } else {
            ("200 OK", String::new())
        }
    });
    let backend = conditional_backend(port, fast_retry());
    assert_eq!(
        backend.put_if_absent_raw("locks/k", b"d").unwrap(),
        Created::Yes
    );
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 2);

    let port = serve(|_| {
        (
            "409 Conflict",
            s3_error_xml("ConditionalRequestConflict", "m"),
        )
    });
    let backend = conditional_backend(port, no_retry());
    assert!(backend.put_if_absent_raw("locks/k", b"d").is_err());
}

#[test]
fn conditional_put_400_truncated_error_body_retries() {
    let (port, handle) = mock_server_multi(vec![truncated_400(), EMPTY_200.to_string()]);
    let backend = conditional_backend(port, fast_retry());
    assert_eq!(
        backend.put_if_absent_raw("locks/k", b"d").unwrap(),
        Created::Yes
    );
    handle.join().unwrap();
}

#[test]
fn conditional_put_501_truncated_body_is_refused() {
    // A cut body on a 501 is not retried: the status alone is a refusal.
    let (port, handle) = mock_server(
        "HTTP/1.1 501 Not Implemented\r\nContent-Length: 500\r\nConnection: close\r\n\r\n<Err",
    );
    let backend = conditional_backend(port, no_retry());
    match backend.put_if_absent_raw("locks/k", b"d") {
        Err(VykarError::ConditionalWriteUnsupported(m)) => {
            assert!(m.contains("refuses If-None-Match"), "{m}")
        }
        other => panic!("expected ConditionalWriteUnsupported, got {other:?}"),
    }
    handle.join().unwrap();
}

#[test]
fn conditional_refusals_make_verify_unsupported() {
    for (status, code) in [
        ("501 Not Implemented", "NotImplemented"),
        ("400 Bad Request", "InvalidRequest"),
    ] {
        let port = serve(move |req| {
            if req.method == "PUT" {
                (status, s3_error_xml(code, "m"))
            } else {
                ("204 No Content", String::new())
            }
        });
        let backend = conditional_backend(port, no_retry());
        let support = backend.conditional().unwrap().verify().unwrap();
        assert!(
            matches!(support, ConditionalSupport::Unsupported { .. }),
            "{status}: {support:?}"
        );
        assert!(backend.conditional().is_none());
    }
}

/// Garage 2.5.0: every PUT succeeds, the condition is ignored.
#[test]
fn a_store_that_ignores_the_condition_is_refused() {
    let stored = Arc::new(Mutex::new(Vec::new()));
    let s = stored.clone();
    let port = serve_bytes(move |req| match req.method.as_str() {
        "PUT" => {
            *s.lock().unwrap() = req.body.clone();
            ("200 OK", Vec::new())
        }
        "GET" => ("200 OK", s.lock().unwrap().clone()),
        _ => ("204 No Content", Vec::new()),
    });
    let backend = conditional_backend(port, no_retry());
    let ConditionalSupport::Unsupported { reason } =
        backend.conditional().unwrap().verify().unwrap()
    else {
        panic!("an ignored condition must be Unsupported");
    };
    assert!(reason.contains("ignores the condition"), "{reason}");
    assert!(backend.conditional().is_none());
    match backend.put_if_absent("locks/x", b"x") {
        Err(VykarError::ConditionalWriteUnsupported(m)) => {
            assert!(m.contains("s3_conditional_writes"), "{m}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn conditional_mode_gates_the_capability() {
    let local = |mode| s3_backend(1, no_retry(), false).with_conditional_writes(mode);
    assert!(local(S3ConditionalWrites::Off).conditional().is_none());
    assert!(local(S3ConditionalWrites::Auto).conditional().is_none());
    assert!(local(S3ConditionalWrites::On).conditional().is_some());
    let aws = S3Backend::new(
        "b",
        "eu-west-1",
        "",
        "https://s3.eu-west-1.amazonaws.com",
        "AKID",
        "SECRET",
        no_retry(),
        false,
        None,
    )
    .unwrap();
    assert!(aws.conditional().is_some(), "auto trusts AWS");
    assert!(
        aws.with_conditional_writes(S3ConditionalWrites::Off)
            .conditional()
            .is_none()
    );
}

/// A known-bad host (IDrive e2) refuses put-if-absent even with `on`,
/// without a request: the backend points at a loopback mock with the
/// service set by hand, and the mock must see nothing.
#[test]
fn known_bad_service_refuses_on_without_a_request() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ("200 OK", String::new())
    });
    let idrive = super::services::S3_SERVICES
        .iter()
        .find(|s| s.status == super::services::ServiceStatus::KnownBad)
        .expect("a known-bad entry");
    let bad = |mode| {
        let mut b = s3_backend(port, no_retry(), true).with_conditional_writes(mode);
        b.service = Some(idrive);
        b
    };
    assert!(bad(S3ConditionalWrites::Auto).conditional().is_none());

    let backend = bad(S3ConditionalWrites::On);
    let cond = backend.conditional().expect("on offers it until the check");
    let ConditionalSupport::Unsupported { reason } = cond.verify().unwrap() else {
        panic!("a known-bad host must be Unsupported");
    };
    assert!(reason.contains("IDrive e2"), "{reason}");
    assert!(reason.contains("s3_conditional_writes"), "{reason}");
    assert!(backend.conditional().is_none());
    assert!(matches!(
        backend.verify_at_init().unwrap(),
        ConditionalSupport::Unsupported { reason: r } if r == reason
    ));
    match backend.put_if_absent("index.h/1", b"x") {
        Err(VykarError::ConditionalWriteUnsupported(m)) => assert!(m.contains("IDrive e2"), "{m}"),
        other => panic!("{other:?}"),
    }

    // Each entry point refuses on a fresh instance too.
    let fresh = bad(S3ConditionalWrites::On);
    assert!(matches!(
        fresh.verify_at_init().unwrap(),
        ConditionalSupport::Unsupported { .. }
    ));
    let fresh = bad(S3ConditionalWrites::On);
    assert!(matches!(
        fresh.put_if_absent("index.h/1", b"x"),
        Err(VykarError::ConditionalWriteUnsupported(_))
    ));
    assert!(fresh.conditional().is_none());
    assert_eq!(
        n.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no request, so no soft-delete tombstone either"
    );
}

/// Bad arguments on a known-bad host fail on the arguments and do not
/// cache the host's refusal: the argument check runs first.
#[test]
fn known_bad_host_bad_args_do_not_cache_refusal() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ("200 OK", String::new())
    });
    let idrive = super::services::S3_SERVICES
        .iter()
        .find(|s| s.status == super::services::ServiceStatus::KnownBad)
        .expect("a known-bad entry");
    let mut backend =
        s3_backend(port, no_retry(), true).with_conditional_writes(S3ConditionalWrites::On);
    backend.service = Some(idrive);
    assert!(matches!(
        backend.put_if_absent("locks/.tmp.a.1", b"x"),
        Err(VykarError::InvalidFormat(_))
    ));
    let big = vec![0u8; crate::MAX_PUT_IF_ABSENT_BYTES + 1];
    assert!(matches!(
        backend.put_if_absent("locks/k", &big),
        Err(VykarError::InvalidFormat(_))
    ));
    assert!(backend.conditional().is_some(), "refusal not cached yet");
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn over_cap_put_if_absent_sends_nothing() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = n.clone();
    let port = serve(move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ("200 OK", String::new())
    });
    let backend = conditional_backend(port, no_retry());
    let big = vec![0u8; crate::MAX_PUT_IF_ABSENT_BYTES + 1];
    assert!(matches!(
        backend.put_if_absent("locks/k", &big),
        Err(VykarError::InvalidFormat(_))
    ));
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn list_meta_parses_last_modified() {
    let xml = |modified: &str| {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Name>test-bucket</Name><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>\
             <Contents><Key>locks/a</Key><Size>3</Size>\
             <LastModified>{modified}</LastModified></Contents></ListBucketResult>"
        )
    };
    let good = xml("2024-01-01T00:00:00.000Z");
    let port = serve(move |_| ("200 OK", good.clone()));
    let backend = s3_backend(port, no_retry(), false);
    let listed = backend.list_meta("locks/").unwrap();
    assert_eq!(
        listed,
        vec![ListedObject {
            key: "locks/a".into(),
            size: Some(3),
            mtime: Some(std::time::UNIX_EPOCH + Duration::from_secs(1_704_067_200)),
        }]
    );
    assert_eq!(backend.list_sized("locks/").unwrap()[0].mtime, None);

    let bad = xml("not a time");
    let port = serve(move |_| ("200 OK", bad.clone()));
    let backend = s3_backend(port, no_retry(), false);
    assert_eq!(backend.list_meta("locks/").unwrap()[0].mtime, None);
}

#[test]
fn conformance_against_the_stateful_mock() {
    let port = stateful_s3();
    let backend = conditional_backend(port, no_retry());
    // Own agent and connections; the mock's objects are shared.
    let second = conditional_backend(port, no_retry());
    crate::conformance::run(
        &backend,
        &second,
        &crate::conformance::ConformanceOptions::default(),
    )
    .unwrap();
}

/// Opt-in run against a real S3 service (MinIO, AWS). Returns at once when
/// `VYKAR_TEST_S3_URL` or the keys are unset. With
/// `VYKAR_TEST_S3_CONDITIONAL=auto` (AWS) it also asserts that `auto`
/// recognises the endpoint.
#[test]
#[ignore = "set VYKAR_TEST_S3_URL etc. to run against a real S3 service"]
fn conformance_real_s3() {
    let (Ok(url), Ok(key_id), Ok(secret)) = (
        std::env::var("VYKAR_TEST_S3_URL"),
        std::env::var("VYKAR_TEST_S3_ACCESS_KEY_ID"),
        std::env::var("VYKAR_TEST_S3_SECRET_ACCESS_KEY"),
    ) else {
        return;
    };
    let mode = match std::env::var("VYKAR_TEST_S3_CONDITIONAL").as_deref() {
        Ok("auto") => S3ConditionalWrites::Auto,
        _ => S3ConditionalWrites::On,
    };
    let cfg = crate::StorageConfig {
        allow_insecure_http: url.starts_with("s3+http://"),
        region: std::env::var("VYKAR_TEST_S3_REGION").ok(),
        access_key_id: Some(key_id),
        secret_access_key: Some(secret),
        sftp_key: None,
        sftp_agent: None,
        sftp_known_hosts: None,
        max_connections: None,
        sftp_timeout: None,
        access_token: None,
        retry: RetryConfig::default(),
        s3_soft_delete: false,
        s3_conditional_writes: mode,
        cancel: vykar_types::cancel::CancelToken::new(),
        url,
    };
    let backend = crate::backend_from_config(&cfg).unwrap();
    let second = crate::backend_from_config(&cfg).unwrap();
    assert!(
        backend.conditional().is_some(),
        "{mode:?} offers put-if-absent"
    );
    crate::conformance::run(
        &*backend,
        &*second,
        &crate::conformance::ConformanceOptions::default(),
    )
    .unwrap();
}

#[test]
fn s3_get_range_reuses_the_connection() {
    use crate::test_http::{KeepAliveServer, pattern, range_response};
    let object = pattern(4096);
    let served = object.clone();
    let server = KeepAliveServer::start(move |req| range_response(req, &served));
    let backend = s3_backend(server.port, no_retry(), false);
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
fn s3_whole_get_and_head_reuse_the_connection() {
    use crate::test_http::{KeepAliveServer, ok_response, pattern};
    let object = pattern(1000);
    let served = object.clone();
    let server = KeepAliveServer::start(move |req| ok_response(req, &served));
    let backend = s3_backend(server.port, no_retry(), false);
    assert_eq!(backend.get("obj").unwrap(), Some(object.clone()));
    assert_eq!(backend.size("obj").unwrap(), Some(1000));
    assert_eq!(backend.get("obj").unwrap(), Some(object));
    assert_eq!(server.connections(), 1);
}
