//! Part checksums for S3 multipart uploads: CRC32 where the endpoint is
//! verified to check it, Content-MD5 otherwise (see backends.md).
//!
//! Content-MD5 on every part costs about a quarter of backup CPU at high
//! throughput; CRC32 is an order of magnitude cheaper. An endpoint that
//! ignores `x-amz-checksum-crc32` would silently lose the per-part
//! integrity check, so CRC32 is used only after a check against the real
//! bucket shows the endpoint refuses a part whose CRC32 does not match.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine;
use md5::{Digest, Md5};
use rusty_s3::actions::CreateMultipartUpload;

use super::S3Backend;
use super::multipart::{classify_s3_error, read_error_body};
use crate::retry::HttpRetryError;

/// How the parts of one multipart upload are checksummed. Fixed for the
/// whole upload: the algorithm declared at create must match every part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PartChecksum {
    /// Content-MD5 on each part; nothing declared at create, no part
    /// checksums in the completion. Today's request shapes, byte for byte.
    Md5,
    /// `x-amz-checksum-algorithm: CRC32` at create, `x-amz-checksum-crc32`
    /// on each part, `<ChecksumCRC32>` per part in the completion.
    Crc32,
}

impl PartChecksum {
    /// The headers `CreateMultipartUpload` carries in this mode (signed and
    /// sent). The check and the real upload both use this.
    pub(super) fn create_headers(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Md5 => &[],
            Self::Crc32 => &[("x-amz-checksum-algorithm", "CRC32")],
        }
    }

    /// The per-part header carrying the digest (signed and sent).
    pub(super) fn part_header(self) -> &'static str {
        match self {
            Self::Md5 => "content-md5",
            Self::Crc32 => "x-amz-checksum-crc32",
        }
    }

    /// The base64 digest of `chunk` for this mode.
    pub(super) fn digest(self, chunk: &[u8]) -> String {
        match self {
            Self::Md5 => md5_b64(chunk),
            Self::Crc32 => crc32_b64(chunk),
        }
    }
}

/// Hidden override: "md5" forces Content-MD5 and skips the check. Any other
/// value, or none, is automatic. Benchmarking knob and escape hatch, not a
/// supported configuration surface.
pub(super) const PART_CHECKSUM_ENV: &str = "VYKAR_S3_PART_CHECKSUM";

/// Whether the [`PART_CHECKSUM_ENV`] value forces MD5.
pub(super) fn forced_md5(value: Option<&str>) -> bool {
    value.is_some_and(|v| v.trim().eq_ignore_ascii_case("md5"))
}

/// base64 of the CRC-32 (IEEE) of `data`, big-endian, as
/// `x-amz-checksum-crc32` wants.
pub(super) fn crc32_b64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(crc32fast::hash(data).to_be_bytes())
}

/// base64 MD5, as Content-MD5 wants.
pub(super) fn md5_b64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(Md5::digest(data))
}

/// Error codes with which an endpoint refuses a part whose checksum does not
/// match its body: the only answer that proves it checks the CRC32.
pub(super) fn is_mismatch_code(code: &str) -> bool {
    matches!(
        code,
        "BadDigest" | "InvalidDigest" | "XAmzContentChecksumMismatch"
    )
}

/// The per-backend decision.
pub(super) struct ChecksumState {
    /// None: not yet checked. Once Some, it only ever changes to `Md5`.
    mode: Mutex<Option<PartChecksum>>,
    /// A CRC32-mode completion has succeeded on this backend. Until then a
    /// CRC32-mode completion refused with an S3 error code falls back to MD5.
    crc32_proven: AtomicBool,
}

impl ChecksumState {
    pub(super) fn new(forced_md5: bool) -> Self {
        Self {
            mode: Mutex::new(forced_md5.then_some(PartChecksum::Md5)),
            crc32_proven: AtomicBool::new(false),
        }
    }
}

/// One completed part for `CompleteMultipartUpload`.
#[derive(Debug)]
pub(super) struct CompletedPart {
    /// The part's `ETag` (quotes preserved).
    pub(super) etag: String,
    /// Some (the base64 CRC32) in CRC32 mode, None in MD5 mode; the same for
    /// every part of one upload.
    pub(super) crc32: Option<String>,
}

/// The `CompleteMultipartUpload` body with a `<ChecksumCRC32>` per part, for
/// CRC32 mode (rusty-s3's body has no checksum fields). Same element names
/// and ETag escaping as rusty-s3's body (`"` -> `&quot;`), plus the checksum.
pub(super) fn complete_body_crc32(parts: &[CompletedPart]) -> String {
    use quick_xml::escape::escape;
    let mut body = String::from("<CompleteMultipartUpload>");
    for (i, part) in parts.iter().enumerate() {
        body.push_str("<Part><ETag>");
        body.push_str(&escape(part.etag.as_str()));
        body.push_str("</ETag><PartNumber>");
        body.push_str(&(i + 1).to_string());
        body.push_str("</PartNumber><ChecksumCRC32>");
        body.push_str(&escape(part.crc32.as_deref().unwrap_or_default()));
        body.push_str("</ChecksumCRC32></Part>");
    }
    body.push_str("</CompleteMultipartUpload>");
    body
}

/// The body of both check parts. Never completed, so its size is free.
const PROBE_BODY: &[u8] = b"vykar part checksum check\n";

/// What the check concluded.
enum Verdict {
    /// The endpoint's answer settles the mode (the reason is for the log).
    Conclusive(PartChecksum, String),
    /// No answer (transport failure, retries exhausted, cancel).
    Undecided(String),
}

/// A check request's final answer, after `retry_call`'s retries.
enum ProbeAnswer<T> {
    Accepted(T),
    /// A non-retryable error status and its `<Code>`.
    Refused(u16, Option<String>),
}

fn describe(status: u16, code: Option<&str>) -> String {
    match code {
        Some(c) => format!("HTTP {status} {c}"),
        None => format!("HTTP {status}"),
    }
}

/// The error side of a check request's response: a retryable status goes
/// back to `retry_call`, anything else is the answer.
fn refusal<T>(
    resp: &mut http::Response<ureq::Body>,
    status: u16,
) -> std::result::Result<ProbeAnswer<T>, HttpRetryError> {
    let (_, code) = read_error_body(resp, status)?;
    match classify_s3_error(status, code.as_deref()) {
        e @ HttpRetryError::RetryableStatus { .. } => Err(e),
        _ => Ok(ProbeAnswer::Refused(status, code)),
    }
}

#[allow(clippy::result_large_err)]
impl S3Backend {
    /// The checksum mode for the next multipart upload attempt. Checks the
    /// endpoint once (see [`verify_part_checksums`](Self::verify_part_checksums))
    /// while holding the state lock, so concurrent first uploads wait for
    /// the one check. The answer is cached for the life of the backend; an
    /// undecided check (transport failure, retries exhausted, cancel) is
    /// cached as MD5, so the check runs at most once per backend.
    pub(super) fn part_checksum(&self) -> PartChecksum {
        let mut mode = self
            .part_checksum
            .mode
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(m) = *mode {
            return m;
        }
        let m = match self.verify_part_checksums() {
            Verdict::Conclusive(m, reason) => {
                tracing::debug!("S3 part checksums: {m:?} ({reason})");
                m
            }
            Verdict::Undecided(reason) => {
                tracing::debug!("S3 part checksums: check undecided, using Content-MD5 ({reason})");
                PartChecksum::Md5
            }
        };
        *mode = Some(m);
        m
    }

    /// Record a successful completion of an upload made in `mode`. A CRC32
    /// one sets `crc32_proven` even if the backend was demoted meanwhile.
    /// `multipart_proven` is set only while the backend's mode is still
    /// `mode`: a CRC32-mode success that lost the race against a demotion
    /// must not let the next pack skip holding its buffer through its first
    /// MD5-mode completion. Decided under the mode lock, against
    /// [`demote_part_checksum`](Self::demote_part_checksum).
    ///
    /// `crc32_proven` is stored before `multipart_proven` (Release), so a
    /// pack that sees the backend proven also sees `crc32_proven`.
    pub(super) fn record_completion(&self, mode: PartChecksum) {
        let current = self
            .part_checksum
            .mode
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if mode == PartChecksum::Crc32 {
            self.part_checksum
                .crc32_proven
                .store(true, Ordering::Release);
        }
        if *current == Some(mode) {
            self.multipart_proven.store(true, Ordering::Release);
        }
    }

    /// After a refused CRC32-mode completion: from now on MD5 for every new
    /// upload on this backend, and `multipart_proven` cleared, so the next
    /// pack holds its buffer through an MD5-mode completion. Both under the
    /// mode lock, so a racing [`record_completion`](Self::record_completion)
    /// cannot set `multipart_proven` again. Warns on the first demotion only.
    ///
    /// Returns false, changing nothing, once a CRC32-mode completion has
    /// succeeded on this backend: the refusal is then an error as in MD5
    /// mode, not a reason to fall back.
    #[must_use]
    pub(super) fn demote_part_checksum(&self, why: &str) -> bool {
        let mut mode = self
            .part_checksum
            .mode
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.part_checksum.crc32_proven.load(Ordering::Acquire) {
            return false;
        }
        let was = mode.replace(PartChecksum::Md5);
        self.multipart_proven.store(false, Ordering::Release);
        drop(mode);
        if was != Some(PartChecksum::Md5) {
            tracing::warn!("S3: {why}; using Content-MD5 for multipart parts from now on");
        }
        true
    }

    /// Set the mode without a check (tests only).
    #[cfg(test)]
    pub(super) fn preset_part_checksum(&self, mode: PartChecksum) {
        *self
            .part_checksum
            .mode
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(mode);
    }

    /// The mode decided so far (tests only).
    #[cfg(test)]
    pub(super) fn decided_part_checksum(&self) -> Option<PartChecksum> {
        *self
            .part_checksum
            .mode
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// The check: `CreateMultipartUpload` in CRC32 mode on a fresh key under
    /// `sessions/vykar-probe-…-checksum`; `UploadPart` 1 with a small body
    /// and its right CRC32; `UploadPart` 2 with the same body and a wrong
    /// (well-formed) CRC32; always `AbortMultipartUpload`. Never completes,
    /// so no object is written. Only a refusal of the wrong CRC32 with a
    /// digest-mismatch code answers CRC32.
    fn verify_part_checksums(&self) -> Verdict {
        let key = format!(
            "{}{}-checksum",
            crate::conditional::PROBE_DIR,
            crate::conditional::new_prefix()
        );
        let full_key = self.full_key(&key);
        let upload_id = match self.probe_create(&full_key, &key) {
            Ok(ProbeAnswer::Accepted(Some(id))) => id,
            Ok(ProbeAnswer::Accepted(None)) => {
                return Verdict::Conclusive(
                    PartChecksum::Md5,
                    "create answered without a readable upload id".to_string(),
                );
            }
            Ok(ProbeAnswer::Refused(status, code)) => {
                return Verdict::Conclusive(
                    PartChecksum::Md5,
                    format!("create refused: {}", describe(status, code.as_deref())),
                );
            }
            Err(e) => return Verdict::Undecided(format!("create: {e}")),
        };
        let verdict = self.probe_parts(&full_key, &key, &upload_id);
        // The check's own abort is quiet: keys without s3:AbortMultipartUpload
        // would otherwise warn on every run.
        if let Err(e) = self.try_abort_mpu(&full_key, &key, &upload_id) {
            tracing::debug!(
                "S3 part checksums: abort of the check upload {key} failed (it lingers until \
                 an AbortIncompleteMultipartUpload lifecycle rule cleans it up): {e}"
            );
        }
        verdict
    }

    /// The two check parts of [`verify_part_checksums`](Self::verify_part_checksums).
    fn probe_parts(&self, full_key: &str, key: &str, upload_id: &str) -> Verdict {
        let md5 = PartChecksum::Md5;
        let right = crc32_b64(PROBE_BODY);
        match self.probe_part(full_key, key, upload_id, 1, &right) {
            Ok(ProbeAnswer::Accepted(Ok(echoed))) => {
                if echoed.is_some_and(|e| e != right) {
                    return Verdict::Conclusive(md5, "endpoint echoed a different CRC32".into());
                }
            }
            Ok(ProbeAnswer::Accepted(Err(()))) => {
                return Verdict::Conclusive(
                    md5,
                    "part with right CRC32 answered without an ETag".into(),
                );
            }
            Ok(ProbeAnswer::Refused(status, code)) => {
                return Verdict::Conclusive(
                    md5,
                    format!(
                        "part with right CRC32 refused: {}",
                        describe(status, code.as_deref())
                    ),
                );
            }
            Err(e) => return Verdict::Undecided(format!("part 1: {e}")),
        }
        let wrong = base64::engine::general_purpose::STANDARD
            .encode((crc32fast::hash(PROBE_BODY) ^ 1).to_be_bytes());
        match self.probe_part(full_key, key, upload_id, 2, &wrong) {
            Ok(ProbeAnswer::Refused(400, Some(code))) if is_mismatch_code(&code) => {
                Verdict::Conclusive(
                    PartChecksum::Crc32,
                    format!("endpoint refused a mismatched CRC32 with {code}"),
                )
            }
            Ok(ProbeAnswer::Refused(status, code)) => Verdict::Conclusive(
                md5,
                format!(
                    "mismatched CRC32 answered {}",
                    describe(status, code.as_deref())
                ),
            ),
            Ok(ProbeAnswer::Accepted(_)) => {
                Verdict::Conclusive(md5, "endpoint ignores x-amz-checksum-crc32".into())
            }
            Err(e) => Verdict::Undecided(format!("part 2: {e}")),
        }
    }

    /// The check's create: the upload id, or None for a 2xx without one.
    fn probe_create(
        &self,
        full_key: &str,
        key: &str,
    ) -> std::result::Result<ProbeAnswer<Option<String>>, HttpRetryError> {
        let mode = PartChecksum::Crc32;
        let url = self.create_mpu_url(full_key, mode);
        self.retry_call(
            &format!("part checksum check: create {key}"),
            || self.send_create_mpu(&url, mode),
            |mut resp| {
                let status = resp.status().as_u16();
                if status >= 400 {
                    return refusal(&mut resp, status);
                }
                let body = resp
                    .body_mut()
                    .read_to_string()
                    .map_err(|e| HttpRetryError::BodyIo(e.into_io()))?;
                Ok(ProbeAnswer::Accepted(
                    CreateMultipartUpload::parse_response(&body)
                        .ok()
                        .map(|p| p.upload_id().to_owned()),
                ))
            },
        )
    }

    /// One check part with `digest` in CRC32 mode. Accepted: Ok with the
    /// echoed `x-amz-checksum-crc32` if any, Err(()) without an ETag.
    #[allow(clippy::type_complexity)]
    fn probe_part(
        &self,
        full_key: &str,
        key: &str,
        upload_id: &str,
        part_number: u16,
        digest: &str,
    ) -> std::result::Result<ProbeAnswer<std::result::Result<Option<String>, ()>>, HttpRetryError>
    {
        let mode = PartChecksum::Crc32;
        let url = self.upload_part_url(full_key, part_number, upload_id, mode, digest);
        self.retry_call(
            &format!("part checksum check: part {part_number} of {key}"),
            || self.send_upload_part(&url, mode, digest, PROBE_BODY),
            |mut resp| {
                let status = resp.status().as_u16();
                if status >= 400 {
                    return refusal(&mut resp, status);
                }
                let header = |name: &str| {
                    resp.headers()
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned)
                        .filter(|s| !s.is_empty())
                };
                Ok(ProbeAnswer::Accepted(match header("etag") {
                    Some(_) => Ok(header(mode.part_header())),
                    None => Err(()),
                }))
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[test]
    fn crc32_b64_known_vector() {
        // CRC-32/IEEE check value 0xCBF43926.
        assert_eq!(crc32_b64(b"123456789"), "y/Q5Jg==");
        assert_eq!(crc32_b64(b""), "AAAAAA==");
    }

    #[test]
    fn forced_md5_parses() {
        assert!(forced_md5(Some("md5")));
        assert!(forced_md5(Some(" MD5 ")));
        assert!(!forced_md5(None));
        assert!(!forced_md5(Some("")));
        assert!(!forced_md5(Some("crc32")));
        assert!(!forced_md5(Some("auto")));
    }

    #[derive(Deserialize)]
    struct Doc {
        #[serde(rename = "Part")]
        parts: Vec<DocPart>,
    }

    #[derive(Deserialize)]
    struct DocPart {
        #[serde(rename = "ETag")]
        etag: String,
        #[serde(rename = "PartNumber")]
        number: u16,
        #[serde(rename = "ChecksumCRC32")]
        crc32: String,
    }

    #[test]
    fn complete_body_crc32_shape() {
        let parts = [
            CompletedPart {
                etag: "\"e1\"".into(),
                crc32: Some(crc32_b64(b"a")),
            },
            CompletedPart {
                etag: "\"e2\"".into(),
                crc32: Some(crc32_b64(b"b")),
            },
        ];
        let body = complete_body_crc32(&parts);
        let p1 = body
            .find(&format!(
                "<Part><ETag>&quot;e1&quot;</ETag><PartNumber>1</PartNumber>\
                 <ChecksumCRC32>{}</ChecksumCRC32></Part>",
                crc32_b64(b"a")
            ))
            .expect("part 1 in body");
        let p2 = body.find("&quot;e2&quot;").expect("part 2 in body");
        assert!(p1 < p2, "{body}");
        assert!(
            body.starts_with("<CompleteMultipartUpload><Part>"),
            "{body}"
        );
        assert!(
            body.ends_with("</Part></CompleteMultipartUpload>"),
            "{body}"
        );
        let doc: Doc = quick_xml::de::from_str(&body).expect("well-formed");
        assert_eq!(doc.parts.len(), 2);
        assert_eq!(doc.parts[0].etag, "\"e1\"");
        assert_eq!(doc.parts[1].number, 2);
        assert_eq!(doc.parts[1].crc32, crc32_b64(b"b"));
    }
}
