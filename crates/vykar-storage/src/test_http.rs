//! A keep-alive HTTP/1.1 test server that counts accepted connections, for
//! tests that pin connection reuse. Each connection runs on its own thread and
//! answers requests until the client closes it.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) struct Request {
    pub(crate) method: String,
    /// Request target as sent (path plus query).
    pub(crate) target: String,
    /// Header names lowercased, values trimmed.
    pub(crate) headers: Vec<(String, String)>,
}

impl Request {
    /// The first header named `name`, compared case-insensitively.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }
}

type Respond = dyn Fn(&Request) -> Vec<u8> + Send + Sync;

pub(crate) struct KeepAliveServer {
    pub(crate) port: u16,
    /// `http://127.0.0.1:{port}`
    pub(crate) url: String,
    connections: Arc<AtomicUsize>,
}

impl KeepAliveServer {
    /// `respond` returns the complete raw response (status line, headers, body)
    /// for one request. The server never adds `Connection: close`.
    pub(crate) fn start(respond: impl Fn(&Request) -> Vec<u8> + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let connections = Arc::new(AtomicUsize::new(0));
        let respond: Arc<Respond> = Arc::new(respond);
        let counter = Arc::clone(&connections);
        // Threads are leaked at test end, like `s3_backend::test_support::serve_bytes`.
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                // Count before serving: a client cannot see a response before
                // its connection was counted.
                counter.fetch_add(1, Ordering::SeqCst);
                let respond = Arc::clone(&respond);
                std::thread::spawn(move || serve_connection(&stream, &*respond));
            }
        });
        Self {
            port,
            url: format!("http://127.0.0.1:{port}"),
            connections,
        }
    }

    /// Connections accepted so far.
    pub(crate) fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

/// Answer requests on `stream` until the client closes it or a read or write
/// fails.
fn serve_connection(stream: &TcpStream, respond: &Respond) {
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_half);
    let mut writer = stream;
    while let Some(req) = read_request(&mut reader) {
        let response = respond(&req);
        if writer.write_all(&response).is_err() || writer.flush().is_err() {
            return;
        }
    }
}

/// Read one request head and drain its body (by Content-Length). `None` when
/// the connection ended or the request is malformed.
fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut headers = Vec::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        let (name, value) = trimmed.split_once(':')?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
    }
    let req = Request {
        method,
        target,
        headers,
    };
    // Draining matters on Windows: closing a socket with unread receive data
    // resets the peer.
    let body_len: usize = req
        .header("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if body_len > 0 {
        let mut body = vec![0u8; body_len];
        reader.read_exact(&mut body).ok()?;
    }
    Some(req)
}

/// A 206 for `req`'s `Range: bytes=a-b` header over `object`, with
/// Content-Range and Content-Length. Panics on a missing or malformed header.
pub(crate) fn range_response(req: &Request, object: &[u8]) -> Vec<u8> {
    let range = req.header("range").expect("range header");
    let (start, end) = range
        .strip_prefix("bytes=")
        .and_then(|r| r.split_once('-'))
        .expect("bytes=a-b range");
    let start: usize = start.parse().unwrap();
    let end: usize = end.parse().unwrap();
    let body = &object[start..=end];
    let mut out = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Range: {}\r\nContent-Length: {}\r\n\r\n",
        vykar_protocol::format_content_range(start as u64, end as u64, object.len() as u64),
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

/// A 200 with Content-Length and `body` (no body bytes for HEAD, Content-Length kept).
pub(crate) fn ok_response(req: &Request, body: &[u8]) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
    if req.method != "HEAD" {
        out.extend_from_slice(body);
    }
    out
}

/// Deterministic test object: byte i is (i * 31 + 7) as u8.
pub(crate) fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i.wrapping_mul(31) + 7) as u8).collect()
}
