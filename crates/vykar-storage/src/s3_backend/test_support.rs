use super::checksum::PartChecksum;
use super::*;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

pub(super) fn no_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 0,
        ..Default::default()
    }
}

pub(super) fn fast_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 2,
        retry_delay_ms: 1,
        retry_max_delay_ms: 1,
    }
}

/// Backend for the scripted (strictly sequential) mock servers: one part in
/// flight so requests arrive in a deterministic order.
pub(super) fn s3_backend(port: u16, retry: RetryConfig, soft_delete: bool) -> S3Backend {
    sequential_parts(s3_backend_concurrent(port, retry, soft_delete))
}

/// Backend with the default (parallel) part concurrency.
/// Backends from these builders are preset to Content-MD5 parts, so scripted
/// mocks see no part checksum check; see [`s3_backend_unchecked`].
pub(super) fn s3_backend_concurrent(port: u16, retry: RetryConfig, soft_delete: bool) -> S3Backend {
    preset_md5(unchecked(port, "", retry, soft_delete))
}

/// [`s3_backend`] without a preset part checksum mode: its first multipart
/// upload runs the part checksum check.
pub(super) fn s3_backend_unchecked(port: u16, retry: RetryConfig) -> S3Backend {
    sequential_parts(unchecked(port, "", retry, false))
}

/// [`s3_backend_unchecked`] under the root `backups/vykar`.
pub(super) fn s3_backend_rooted_unchecked(port: u16, retry: RetryConfig) -> S3Backend {
    sequential_parts(unchecked(port, "backups/vykar", retry, false))
}

pub(super) fn s3_backend_rooted(port: u16, retry: RetryConfig, soft_delete: bool) -> S3Backend {
    sequential_parts(preset_md5(unchecked(
        port,
        "backups/vykar",
        retry,
        soft_delete,
    )))
}

fn preset_md5(backend: S3Backend) -> S3Backend {
    backend.preset_part_checksum(PartChecksum::Md5);
    backend
}

fn unchecked(port: u16, root: &str, retry: RetryConfig, soft_delete: bool) -> S3Backend {
    S3Backend::new(
        "test-bucket",
        "us-east-1",
        root,
        &format!("http://127.0.0.1:{port}"),
        "AKID",
        "SECRET",
        retry,
        soft_delete,
        None,
    )
    .unwrap()
}

fn sequential_parts(mut backend: S3Backend) -> S3Backend {
    backend.part_slots = super::multipart::PartSlots::new(1);
    backend
}

pub(super) fn s3_error_xml(code: &str, message: &str) -> String {
    format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>")
}

pub(super) fn reply(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// One parsed request: method, path without the query, whole request line,
/// whether `if-none-match: *` was sent, and the body.
pub(super) struct Req {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) line: String,
    pub(super) if_none_match: bool,
    pub(super) body: Vec<u8>,
}

/// Serves requests until the test ends, answering each with `route`.
pub(super) fn serve(route: impl Fn(&Req) -> (&'static str, String) + Send + 'static) -> u16 {
    serve_bytes(move |req| {
        let (status, body) = route(req);
        (status, body.into_bytes())
    })
}

/// [`serve`] with binary reply bodies. A HEAD reply carries the body's
/// length as Content-Length and no body.
pub(super) fn serve_bytes(route: impl Fn(&Req) -> (&'static str, Vec<u8>) + Send + 'static) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            let mut content_len = 0usize;
            let mut if_none_match = false;
            let mut line = String::new();
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line.trim().is_empty() {
                    break;
                }
                if request_line.is_empty() {
                    request_line = line.clone();
                    continue;
                }
                let lower = line.to_lowercase();
                if let Some(v) = lower.strip_prefix("content-length:") {
                    content_len = v.trim().parse().unwrap_or(0);
                }
                if lower.replace(' ', "").trim_end() == "if-none-match:*" {
                    if_none_match = true;
                }
            }
            let mut body = vec![0u8; content_len];
            let _ = std::io::Read::read_exact(&mut reader, &mut body);
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let target = parts.next().unwrap_or_default();
            let path = target.split('?').next().unwrap_or_default().to_string();
            let req = Req {
                method,
                path,
                line: request_line.clone(),
                if_none_match,
                body,
            };
            let (status, reply_body) = route(&req);
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                reply_body.len()
            );
            let _ = stream.write_all(head.as_bytes());
            if req.method != "HEAD" {
                let _ = stream.write_all(&reply_body);
            }
            let _ = stream.flush();
        }
    });
    port
}

/// An in-memory S3 for the conformance suite: PutObject (honouring
/// `if-none-match: *` with 412), GetObject, HeadObject, DeleteObject and
/// ListObjectsV2 with `<Size>` and `<LastModified>`. Connections are served
/// one at a time, so concurrent creators are serialised (still one winner).
pub(super) fn stateful_s3() -> u16 {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    let objects: Mutex<BTreeMap<String, Vec<u8>>> = Mutex::new(BTreeMap::new());
    serve_bytes(move |req| {
        let path = percent_encoding::percent_decode_str(&req.path)
            .decode_utf8_lossy()
            .into_owned();
        let key = path
            .strip_prefix("/test-bucket/")
            .unwrap_or_default()
            .to_string();
        let mut objects = objects.lock().unwrap();
        match req.method.as_str() {
            "PUT" => {
                if req.if_none_match && objects.contains_key(&key) {
                    let xml = s3_error_xml("PreconditionFailed", "exists");
                    return ("412 Precondition Failed", xml.into_bytes());
                }
                objects.insert(key, req.body.clone());
                ("200 OK", Vec::new())
            }
            "GET" if req.line.contains("list-type=2") => {
                let target = req.line.split_whitespace().nth(1).unwrap_or_default();
                let url = url::Url::parse(&format!("http://h{target}")).unwrap();
                let prefix = url
                    .query_pairs()
                    .find(|(k, _)| k == "prefix")
                    .map(|(_, v)| v.into_owned())
                    .unwrap_or_default();
                let mut xml = String::from(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Name>test-bucket</Name><MaxKeys>1000</MaxKeys>\
                     <IsTruncated>false</IsTruncated>",
                );
                for (k, v) in objects.range(prefix.clone()..) {
                    if !k.starts_with(&prefix) {
                        break;
                    }
                    xml.push_str(&format!(
                        "<Contents><Key>{k}</Key><Size>{}</Size>\
                         <LastModified>2024-01-01T00:00:00.000Z</LastModified></Contents>",
                        v.len()
                    ));
                }
                xml.push_str("</ListBucketResult>");
                ("200 OK", xml.into_bytes())
            }
            "GET" | "HEAD" => match objects.get(&key) {
                Some(v) => ("200 OK", v.clone()),
                None => ("404 Not Found", Vec::new()),
            },
            "DELETE" => {
                objects.remove(&key);
                ("204 No Content", Vec::new())
            }
            _ => ("400 Bad Request", Vec::new()),
        }
    })
}
