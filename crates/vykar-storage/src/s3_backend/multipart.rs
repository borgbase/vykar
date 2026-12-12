//! S3 multipart upload.
//!
//! Objects larger than [`MULTIPART_THRESHOLD`] are uploaded with the S3 multipart
//! API (create → N parts → complete, abort on failure) so a mid-transfer reset
//! costs one 16 MiB part instead of restarting the whole object. This is layered
//! on the core [`S3Backend`](super::S3Backend) in the parent module, which it
//! reaches into for the shared `retry_call`, `s3_error`, `size`/`get`, and
//! `PRESIGN_DURATION`.

use std::io::Read;
use std::sync::OnceLock;

use rusty_s3::actions::{CreateMultipartUpload, S3Action};
use serde::Deserialize;

use super::checksum::{self, CompletedPart, PartChecksum};
use super::{PRESIGN_DURATION, S3Backend, s3_error};
use crate::StorageBackend;
use crate::retry::HttpRetryError;
use vykar_types::error::{Result, VykarError};

/// Baseline multipart part size (16 MiB). Grown only for objects that would
/// otherwise need more than [`S3_MAX_PARTS`] parts (see [`derive_part_size`]).
const MULTIPART_PART_SIZE: usize = 16 * 1024 * 1024;
/// Objects strictly larger than this are uploaded with the S3 multipart API;
/// everything `<=` stays a single PUT. Equal to the part size so the smallest
/// multipart object is always at least two parts.
pub(super) const MULTIPART_THRESHOLD: usize = 16 * 1024 * 1024;
/// Whole-MPU restarts. One iteration runs create → parts → complete; a second
/// gives a transient/ambiguous failure one fresh `upload_id` to recover with.
const MULTIPART_MAX_ATTEMPTS: usize = 2;
/// S3/B2 hard limit on the number of parts per multipart upload.
const S3_MAX_PARTS: usize = 10_000;
/// S3 per-part maximum (5 GiB). A derived part larger than this means the object
/// is not representable as a multipart upload.
const S3_MAX_PART_SIZE: usize = 5 * 1024 * 1024 * 1024;

/// Op labels for multipart actions (kept distinct from `PUT` so the
/// connection-close hint in [`s3_error`] applies only to the part data transfer).
const CREATE_MPU: &str = "CREATE_MPU";
const COMPLETE_MPU: &str = "COMPLETE_MPU";
const ABORT_MPU: &str = "ABORT_MPU";

/// Env override for the backend-wide part concurrency. Hidden tuning knob for
/// benchmarking; not a supported configuration surface.
pub(super) const PART_CONCURRENCY_ENV: &str = "VYKAR_S3_PART_CONCURRENCY";

pub(super) use crate::http_util::PartSlots;

#[allow(clippy::result_large_err)]
impl S3Backend {
    /// Upload `data` via the S3 multipart API with a bounded recovery loop.
    ///
    /// Each iteration runs one full multipart upload (create → parts → complete)
    /// that aborts its own `upload_id` on any internal failure. After a failed
    /// iteration it reconciles (if the outcome was ambiguous, the object may have
    /// committed anyway), then decides whether to restart with a fresh upload or
    /// give up — uniformly for content-addressed packs and mutable keys.
    pub(super) fn put_multipart(&self, full_key: &str, key: &str, data: &[u8]) -> Result<()> {
        let part_size = derive_part_size(data.len(), key)?;
        // Built once: part digests survive a whole-MPU restart.
        let parts = Parts::new(data, part_size);
        self.restart_multipart(key, |mode| {
            let failure = match self.try_one_multipart(full_key, key, &parts, mode) {
                Ok(()) => return Ok(()),
                Err(failure) => failure,
            };
            // An ambiguous failure means the completion outcome was lost —
            // the object may already be stored. Reconcile is INCONCLUSIVE,
            // never fatal: a HEAD/GET that itself errors must not mask the
            // upload error or skip the remaining attempt, so log and fall
            // through rather than propagating it.
            if failure.ambiguous {
                match self.reconcile(key, data) {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(e) => tracing::warn!(
                        "S3 multipart {key}: reconcile inconclusive after \
                         ambiguous completion: {e}"
                    ),
                }
            }
            Err(failure)
        })
    }

    /// The whole-MPU restart loop shared by [`put_multipart`](Self::put_multipart)
    /// and [`put_multipart_owned`](Self::put_multipart_owned). Each call of
    /// `attempt` runs one upload in the mode read for it (create, parts and
    /// completion of one upload must agree on the algorithm) and aborts its
    /// own `upload_id` on failure; a failure it returns has already been
    /// reconciled, if it needed that.
    ///
    /// Up to [`MULTIPART_MAX_ATTEMPTS`] attempts, plus one, once per call,
    /// after a failure that demoted the backend to MD5: the MD5 retry must
    /// not use up the restart budget. A permanent failure ends the loop at
    /// once, and a cancel ends it before a restart.
    fn restart_multipart<T>(
        &self,
        key: &str,
        mut attempt: impl FnMut(PartChecksum) -> std::result::Result<T, MultipartFailure>,
    ) -> Result<T> {
        let mut last_err: Option<VykarError> = None;
        let mut attempts_left = MULTIPART_MAX_ATTEMPTS;
        let mut extra_granted = false;
        while attempts_left > 0 {
            // A fresh upload after a cancel would be a new attempt.
            if let Some(e) = &last_err
                && self.cancel.is_cancelled()
            {
                tracing::warn!("S3 multipart {key}: cancelled, not restarting after: {e}");
                return Err(VykarError::Interrupted);
            }
            match attempt(self.part_checksum()) {
                Ok(value) => return Ok(value),
                Err(MultipartFailure {
                    kind, err, demoted, ..
                }) => {
                    // A clean permanent failure (403, AccessDenied, missing ETag)
                    // cannot be fixed by a fresh upload; don't waste an attempt.
                    if kind == MultipartFailureKind::Permanent {
                        return Err(err);
                    }
                    last_err = Some(err);
                    if demoted && !extra_granted {
                        extra_granted = true;
                    } else {
                        attempts_left -= 1;
                    }
                }
            }
        }
        Err(last_err.expect("multipart loop records an error on the last failed attempt"))
    }

    /// Proof-of-success primitive, called only when a completion outcome is
    /// ambiguous (the object may have committed). Takes the logical repo `key`,
    /// not `full_key` — [`size`](Self::size) and [`get`](Self::get) apply
    /// `full_key()` internally, so passing `full_key` would double-prefix in
    /// rooted repos.
    fn reconcile(&self, key: &str, data: &[u8]) -> Result<bool> {
        let expected = u64::try_from(data.len()).map_err(|e| {
            VykarError::Other(format!(
                "S3 multipart {key}: object size {} not representable as u64: {e}",
                data.len()
            ))
        })?;
        if key.starts_with("packs/") {
            self.reconcile_pack(key, expected)
        } else {
            // Mutable key: size alone can't prove the bytes are ours (a prior
            // same-size object could exist). Only an exact byte compare does.
            Ok(self
                .get(key)?
                .is_some_and(|stored| stored.as_slice() == data))
        }
    }

    /// [`reconcile`](Self::reconcile) for a content-addressed pack, which
    /// needs only its size: the key IS the content id, so an object of the
    /// right size at this key is necessarily this pack. HEAD suffices.
    fn reconcile_pack(&self, key: &str, expected: u64) -> Result<bool> {
        Ok(self.size(key)? == Some(expected))
    }

    /// [`put_multipart`](Self::put_multipart) for a [`crate::PackData`], which
    /// is released once every part is acknowledged, before the completion:
    /// that request (the store assembling and persisting the object) is the
    /// slow end of the upload and needs no object bytes.
    ///
    /// The price is the second whole-MPU attempt, which needs the bytes: it
    /// still covers create and part failures, but a completion that fails
    /// after its in-place retries (and is not reconciled as committed by its
    /// size, all a `packs/` key needs) is returned as the upload's error.
    pub(super) fn put_multipart_owned(
        &self,
        full_key: &str,
        key: &str,
        data: crate::PackData,
    ) -> Result<()> {
        debug_assert!(key.starts_with("packs/"), "size-only reconcile");
        let part_size = derive_part_size(data.len(), key)?;
        let expected = u64::try_from(data.len()).map_err(|e| {
            VykarError::Other(format!(
                "S3 multipart {key}: object size {} not representable as u64: {e}",
                data.len()
            ))
        })?;
        let (upload_id, completed, mode) = {
            // Built once: part digests survive a whole-MPU restart.
            let parts = Parts::new(data.as_slice(), part_size);
            self.restart_multipart(key, |mode| {
                // Create and part failures are never ambiguous: complete
                // has not run, so there is nothing to reconcile. Nor do they
                // demote: only a completion can, and none runs here.
                let (upload_id, completed) = self.send_multipart(full_key, key, &parts, mode)?;
                Ok((upload_id, completed, mode))
            })?
        };
        drop(data);
        // Reached only once multipart_proven is set, which in CRC32 mode
        // implies a CRC32-mode completion succeeded (record_completion), after
        // which demote_part_checksum refuses: this completion has no MD5
        // fallback to lose.
        let Err(MultipartFailure { err, ambiguous, .. }) =
            self.complete_mpu(full_key, key, &completed, &upload_id, mode)
        else {
            return Ok(());
        };
        self.abort_mpu(full_key, key, &upload_id);
        if ambiguous {
            match self.reconcile_pack(key, expected) {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => tracing::warn!(
                    "S3 multipart {key}: reconcile inconclusive after ambiguous completion: {e}"
                ),
            }
        }
        if matches!(err, VykarError::Interrupted) {
            return Err(err);
        }
        Err(VykarError::Other(format!(
            "{err} (the pack buffer was already released, so the upload cannot be restarted)"
        )))
    }

    /// Run one full multipart upload. Aborts its own `upload_id` (best-effort) on
    /// any failure after creation. Create failures have no `upload_id` to abort.
    fn try_one_multipart(
        &self,
        full_key: &str,
        key: &str,
        parts: &Parts<'_>,
        mode: PartChecksum,
    ) -> std::result::Result<(), MultipartFailure> {
        let (upload_id, completed) = self.send_multipart(full_key, key, parts, mode)?;
        match self.complete_mpu(full_key, key, &completed, &upload_id, mode) {
            Ok(()) => Ok(()),
            Err(failure) => {
                self.abort_mpu(full_key, key, &upload_id);
                Err(failure)
            }
        }
    }

    /// Create a multipart upload and send every part: its `upload_id` and the
    /// completed parts, ready to complete. Aborts its own `upload_id`
    /// (best-effort) on a part failure.
    ///
    /// Part digests are computed in order on a helper thread while
    /// `CreateMultipartUpload` is in flight, so the first parts start sending as
    /// soon as the upload id arrives; part workers hash any part the helper has
    /// not reached yet themselves.
    fn send_multipart(
        &self,
        full_key: &str,
        key: &str,
        parts: &Parts<'_>,
        mode: PartChecksum,
    ) -> std::result::Result<(String, Vec<CompletedPart>), MultipartFailure> {
        std::thread::scope(|s| {
            s.spawn(|| {
                for i in 0..parts.len() {
                    parts.get(i, mode);
                }
            });
            let upload_id = self.create_mpu(full_key, key, mode)?;
            match self.upload_parts(full_key, key, parts, &upload_id, mode) {
                Ok(completed) => Ok((upload_id, completed)),
                Err(failure) => {
                    self.abort_mpu(full_key, key, &upload_id);
                    Err(failure)
                }
            }
        })
    }

    /// Presigned `CreateMultipartUpload` URL with `mode`'s create headers
    /// signed. Shared with the part checksum check.
    pub(super) fn create_mpu_url(&self, full_key: &str, mode: PartChecksum) -> url::Url {
        let mut action = self
            .bucket
            .create_multipart_upload(Some(&self.credentials), full_key);
        for (name, value) in mode.create_headers() {
            action.headers_mut().insert(*name, *value);
        }
        action.sign(PRESIGN_DURATION)
    }

    /// Send a `CreateMultipartUpload` signed by
    /// [`create_mpu_url`](Self::create_mpu_url) with the same headers.
    pub(super) fn send_create_mpu(
        &self,
        url: &url::Url,
        mode: PartChecksum,
    ) -> std::result::Result<http::Response<ureq::Body>, ureq::Error> {
        let mut request = self.agent.post(url.as_str());
        for (name, value) in mode.create_headers() {
            request = request.header(*name, *value);
        }
        request.send(&[] as &[u8])
    }

    /// `CreateMultipartUpload` (POST). Returns the `upload_id` on success.
    fn create_mpu(
        &self,
        full_key: &str,
        key: &str,
        mode: PartChecksum,
    ) -> std::result::Result<String, MultipartFailure> {
        let url = self.create_mpu_url(full_key, mode);

        let result = self.retry_call(
            &format!("{CREATE_MPU} {key}"),
            || self.send_create_mpu(&url, mode),
            |mut resp| {
                let status = resp.status().as_u16();
                if status < 400 {
                    let mut body = String::new();
                    resp.body_mut()
                        .as_reader()
                        .read_to_string(&mut body)
                        .map_err(HttpRetryError::BodyIo)?;
                    match CreateMultipartUpload::parse_response(&body) {
                        Ok(parsed) => Ok(CreateOutcome::Created(parsed.upload_id().to_owned())),
                        // 2xx whose body we can't read an upload id from: re-POSTing
                        // would orphan another MPU, so stop here (typed Ok) and let
                        // the outer loop restart once. Recorded as a residual
                        // unknown MPU (see §3.5 lifecycle note).
                        Err(_) => Ok(CreateOutcome::Unparseable),
                    }
                } else {
                    // A cut error body on a 4xx comes back as BodyIo so the retry
                    // layer handles it: a cut RequestTimeout must not become
                    // permanent (read_error_body).
                    let (_, code) = read_error_body(&mut resp, status)?;
                    Err(classify_s3_error(status, code.as_deref()))
                }
            },
        );

        match result {
            Ok(CreateOutcome::Created(id)) => Ok(id),
            Ok(CreateOutcome::Unparseable) => Err(MultipartFailure {
                kind: MultipartFailureKind::Retryable,
                ambiguous: false,
                demoted: false,
                err: VykarError::Other(format!(
                    "S3 {CREATE_MPU} {key}: 2xx response with an unreadable upload id; \
                     a residual in-progress multipart upload may remain (set an \
                     AbortIncompleteMultipartUpload lifecycle rule to clean it up)"
                )),
            }),
            Err(e) => Err(MultipartFailure {
                kind: failure_kind(&e),
                ambiguous: false,
                demoted: false,
                err: s3_error(CREATE_MPU, key, e),
            }),
        }
    }

    /// Upload every part, up to [`PartSlots`] at a time across the backend;
    /// the completed parts in part order. Parts run through
    /// [`run_parts_prepared`](crate::http_util::run_parts_prepared), which
    /// claims indices in ascending order, stops new parts after the first
    /// failure and joins every worker before returning, so the caller's abort
    /// runs only after all in-flight parts have stopped. Any part failure
    /// means complete never ran → not ambiguous.
    fn upload_parts(
        &self,
        full_key: &str,
        key: &str,
        parts: &Parts<'_>,
        upload_id: &str,
        mode: PartChecksum,
    ) -> std::result::Result<Vec<CompletedPart>, MultipartFailure> {
        let completed: Vec<OnceLock<CompletedPart>> =
            (0..parts.len()).map(|_| OnceLock::new()).collect();
        crate::http_util::run_parts_prepared(
            &self.part_slots,
            parts.len(),
            // The digest is computed before taking a slot, so a slot (and its
            // pooled connection) never idles while a part is hashed.
            |i| parts.get(i, mode).expect("index below parts.len()"),
            |i, (chunk, digest)| {
                // part_size is derived to keep the count <= S3_MAX_PARTS (<= u16::MAX).
                let part_number = u16::try_from(i + 1).expect("part count bounded by S3_MAX_PARTS");
                match self.upload_part(full_key, key, part_number, upload_id, chunk, mode, digest) {
                    Ok(PartOutcome::Uploaded(etag)) => {
                        let part = CompletedPart {
                            etag,
                            crc32: (mode == PartChecksum::Crc32).then(|| digest.to_owned()),
                        };
                        completed
                            .get(i)
                            .expect("one slot per part")
                            .set(part)
                            .expect("each part index is claimed once");
                        Ok(())
                    }
                    // The MPU expired or was aborted out from under us. A fresh MPU
                    // can recover, so restart at the outer loop.
                    Ok(PartOutcome::NoSuchUpload) => Err(MultipartFailure {
                        kind: MultipartFailureKind::Retryable,
                        ambiguous: false,
                        demoted: false,
                        err: VykarError::Other(format!(
                            "S3 PUT {key}: NoSuchUpload uploading part {part_number}; \
                             the multipart upload no longer exists"
                        )),
                    }),
                    Err(f) => Err(f),
                }
            },
        )?;
        Ok(completed
            .into_iter()
            .map(|e| {
                e.into_inner()
                    .expect("every part uploaded when none failed")
            })
            .collect())
    }

    /// Presigned `UploadPart` URL with `mode`'s part header carrying
    /// `digest` signed. Shared with the part checksum check.
    pub(super) fn upload_part_url(
        &self,
        full_key: &str,
        part_number: u16,
        upload_id: &str,
        mode: PartChecksum,
        digest: &str,
    ) -> url::Url {
        let mut action =
            self.bucket
                .upload_part(Some(&self.credentials), full_key, part_number, upload_id);
        action.headers_mut().insert(mode.part_header(), digest);
        action.sign(PRESIGN_DURATION)
    }

    /// Send an `UploadPart` signed by [`upload_part_url`](Self::upload_part_url)
    /// with the same header.
    pub(super) fn send_upload_part(
        &self,
        url: &url::Url,
        mode: PartChecksum,
        digest: &str,
        chunk: &[u8],
    ) -> std::result::Result<http::Response<ureq::Body>, ureq::Error> {
        self.agent
            .put(url.as_str())
            .header(mode.part_header(), digest)
            .send(chunk)
    }

    /// `UploadPart` (PUT). Returns the part's `ETag` (quotes preserved) on success.
    #[allow(clippy::too_many_arguments)]
    fn upload_part(
        &self,
        full_key: &str,
        key: &str,
        part_number: u16,
        upload_id: &str,
        chunk: &[u8],
        mode: PartChecksum,
        digest: &str,
    ) -> std::result::Result<PartOutcome, MultipartFailure> {
        let url = self.upload_part_url(full_key, part_number, upload_id, mode, digest);

        let result = self.retry_call(
            &format!("PUT {key} part {part_number}"),
            || self.send_upload_part(&url, mode, digest, chunk),
            |mut resp| {
                let status = resp.status().as_u16();
                if status < 400 {
                    let etag = resp
                        .headers()
                        .get("etag")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned)
                        .filter(|s| !s.is_empty());
                    return match etag {
                        Some(tag) => Ok(PartOutcome::Uploaded(tag)),
                        None => Err(HttpRetryError::Permanent(format!(
                            "part {part_number} response missing ETag header"
                        ))),
                    };
                }
                // A cut error body comes back as BodyIo (see read_error_body).
                let (_, code) = read_error_body(&mut resp, status)?;
                if code.as_deref() == Some("NoSuchUpload") {
                    return Ok(PartOutcome::NoSuchUpload);
                }
                Err(classify_s3_error(status, code.as_deref()))
            },
        );

        // Surface part failures as "PUT" so the connection-close hint + packs/
        // clause apply to the actual data transfer (the #151 failure).
        result.map_err(|e| MultipartFailure {
            kind: failure_kind(&e),
            ambiguous: false,
            demoted: false,
            err: s3_error("PUT", key, e),
        })
    }

    /// `CompleteMultipartUpload` (POST). Parses the response structurally — the
    /// 200-with-`<Error>` footgun and a lost-response mid-body cut both have to be
    /// distinguished from a real `CompleteMultipartUploadResult`.
    ///
    /// In CRC32 mode, until a CRC32-mode completion has succeeded on this
    /// backend, a refusal with an S3 error code (other than `NoSuchUpload`
    /// and the retryable ones) demotes the backend to MD5 and comes back
    /// `Retryable` with `demoted` set: the endpoint may accept declared part
    /// checksums but not complete with them. Whether one has succeeded is
    /// decided when the refusal arrives (another upload may have proven CRC32
    /// while this one was in flight); if so, the refusal is `Permanent`, as
    /// in MD5 mode.
    fn complete_mpu(
        &self,
        full_key: &str,
        key: &str,
        parts: &[CompletedPart],
        upload_id: &str,
        mode: PartChecksum,
    ) -> std::result::Result<(), MultipartFailure> {
        let mut action = self.bucket.complete_multipart_upload(
            Some(&self.credentials),
            full_key,
            upload_id,
            parts.iter().map(|p| p.etag.as_str()),
        );
        action
            .headers_mut()
            .insert("content-type", "application/xml");
        let url = action.sign(PRESIGN_DURATION); // &self — sign FIRST
        // The body is not signed (UNSIGNED-PAYLOAD), so building our own in
        // CRC32 mode leaves the signature valid.
        let body = match mode {
            PartChecksum::Md5 => action.body(), // consumes self — body SECOND
            PartChecksum::Crc32 => checksum::complete_body_crc32(parts),
        };

        // Ambiguity must survive inner retries: an earlier attempt can commit then
        // lose its response, while a later attempt returns a clean 5xx that on its
        // own looks unambiguous. Set on any lost-response signature (a body-read
        // error or a truncated/malformed 2xx body).
        let ambiguous = std::cell::Cell::new(false);

        let result = self.retry_call(
            &format!("{COMPLETE_MPU} {key}"),
            || {
                let sent = self
                    .agent
                    .post(url.as_str())
                    .header("content-type", "application/xml")
                    .send(body.as_bytes());
                if sent.is_err() {
                    // `.send()` spans the request write *and* the response-header
                    // read; ureq does not expose which phase failed. A failure after
                    // the server received the request may mean it committed, so mark
                    // ambiguous — a write-phase failure that never committed only
                    // costs one reconcile probe. (handle_response is not invoked on a
                    // transport error, so this is the only place to catch it.)
                    ambiguous.set(true);
                }
                sent
            },
            |mut resp| {
                let status = resp.status().as_u16();
                let mut body = String::new();
                if let Err(e) = resp.body_mut().as_reader().read_to_string(&mut body) {
                    // Response cut after the server received the request → the
                    // upload may have committed.
                    ambiguous.set(true);
                    return Err(HttpRetryError::BodyIo(e));
                }
                // An <Error> document — handles both the 200-with-error form and
                // genuine non-2xx errors.
                if let Some(code) = parse_s3_error_code(&body) {
                    if code == "NoSuchUpload" {
                        // A prior complete in this same retry_call may have committed
                        // before its response was lost. Must be Retryable so that, if
                        // reconcile proves the object absent, the outer loop can
                        // restart a fresh MPU.
                        return Ok(CompleteOutcome::Failed {
                            kind: MultipartFailureKind::Retryable,
                            ambiguous: true,
                            message: code,
                            demoted: false,
                        });
                    }
                    if is_retryable_s3_code(&code) {
                        // Re-sign + re-POST the same body/upload_id (idempotent).
                        return Err(HttpRetryError::RetryableStatus { message: code });
                    }
                    if mode == PartChecksum::Crc32 {
                        // A demotion candidate: the Failed arm below demotes,
                        // or makes it Permanent if CRC32 is proven by then.
                        return Ok(CompleteOutcome::Failed {
                            kind: MultipartFailureKind::Retryable,
                            ambiguous: false,
                            message: code,
                            demoted: true,
                        });
                    }
                    return Ok(CompleteOutcome::Failed {
                        kind: MultipartFailureKind::Permanent,
                        ambiguous: false,
                        message: code,
                        demoted: false,
                    });
                }
                if status < 400 {
                    // Real S3 success always carries the merged object ETag; require
                    // it so a well-formed-but-wrong 2xx body is not read as success.
                    if quick_xml::de::from_str::<CompleteResultDoc>(&body)
                        .is_ok_and(|doc| doc.etag.is_some())
                    {
                        return Ok(CompleteOutcome::Success);
                    }
                    // 200 then a mid-body cut: the lost-response signature.
                    ambiguous.set(true);
                    return Err(HttpRetryError::RetryableStatus {
                        message: "malformed completion response body".to_string(),
                    });
                }
                // Non-2xx without a parseable <Code>: classify by status.
                let message = format!("HTTP {status}");
                Err(if status == 429 || status >= 500 {
                    HttpRetryError::RetryableStatus { message }
                } else {
                    HttpRetryError::Permanent(message)
                })
            },
        );

        match result {
            Ok(CompleteOutcome::Success) => {
                self.record_completion(mode);
                Ok(())
            }
            Ok(CompleteOutcome::Failed {
                kind,
                ambiguous: amb,
                message,
                demoted,
            }) => {
                // Retried in MD5 mode once (see the doc comment), unless a
                // CRC32-mode completion has succeeded meanwhile.
                let (kind, demoted) = if demoted
                    && !self.demote_part_checksum(&format!(
                        "CompleteMultipartUpload with CRC32 part checksums refused ({message})"
                    )) {
                    (MultipartFailureKind::Permanent, false)
                } else {
                    (kind, demoted)
                };
                Err(MultipartFailure {
                    kind,
                    ambiguous: amb || ambiguous.get(),
                    demoted,
                    err: VykarError::Other(format!("S3 {COMPLETE_MPU} {key}: {message}")),
                })
            }
            Err(e) => Err(MultipartFailure {
                kind: failure_kind(&e),
                ambiguous: ambiguous.get(),
                demoted: false,
                err: s3_error(COMPLETE_MPU, key, e),
            }),
        }
    }

    /// `AbortMultipartUpload` (DELETE), best-effort. A 404 / `NoSuchUpload` is
    /// expected success (already completed or never existed). Any other failure is
    /// swallowed with a warning and never replaces the original upload error.
    fn abort_mpu(&self, full_key: &str, key: &str, upload_id: &str) {
        if let Err(e) = self.try_abort_mpu(full_key, key, upload_id) {
            tracing::warn!(
                "S3 {ABORT_MPU} {key}: best-effort abort failed (upload may linger \
                 until an AbortIncompleteMultipartUpload lifecycle rule cleans it up): {e}"
            );
        }
    }

    /// `AbortMultipartUpload` (DELETE) after retries; a 404 / `NoSuchUpload`
    /// is success. The caller decides how to report a failure.
    pub(super) fn try_abort_mpu(
        &self,
        full_key: &str,
        key: &str,
        upload_id: &str,
    ) -> std::result::Result<(), HttpRetryError> {
        let action =
            self.bucket
                .abort_multipart_upload(Some(&self.credentials), full_key, upload_id);
        let url = action.sign(PRESIGN_DURATION);

        self.retry_call(
            &format!("{ABORT_MPU} {key}"),
            || self.agent.delete(url.as_str()).call(),
            |mut resp| {
                let status = resp.status().as_u16();
                if status == 404 || status < 400 {
                    return Ok(());
                }
                // A cut error body comes back as BodyIo (see read_error_body);
                // the abort is best-effort, so this just lets retry_call retry it.
                let (_, code) = read_error_body(&mut resp, status)?;
                if code.as_deref() == Some("NoSuchUpload") {
                    return Ok(());
                }
                Err(classify_s3_error(status, code.as_deref()))
            },
        )
    }
}

/// The parts of one multipart object and their lazily computed digests,
/// one set per [`PartChecksum`] mode.
struct Parts<'a> {
    chunks: Vec<&'a [u8]>,
    md5: Vec<OnceLock<String>>,
    crc32: Vec<OnceLock<String>>,
}

impl<'a> Parts<'a> {
    fn new(data: &'a [u8], part_size: usize) -> Self {
        let chunks: Vec<&[u8]> = data.chunks(part_size).collect();
        let md5 = chunks.iter().map(|_| OnceLock::new()).collect();
        let crc32 = chunks.iter().map(|_| OnceLock::new()).collect();
        Self { chunks, md5, crc32 }
    }

    fn len(&self) -> usize {
        self.chunks.len()
    }

    /// Part `i` (0-based) and its base64 digest for `mode` — integrity /
    /// Object-Lock parity with the single PUT. Hashes on first use; a
    /// concurrent caller for the same part and mode waits for that digest
    /// instead of hashing again.
    fn get(&self, i: usize, mode: PartChecksum) -> Option<(&'a [u8], &str)> {
        let chunk = *self.chunks.get(i)?;
        let digests = match mode {
            PartChecksum::Md5 => &self.md5,
            PartChecksum::Crc32 => &self.crc32,
        };
        let digest = digests.get(i)?.get_or_init(|| mode.digest(chunk));
        Some((chunk, digest))
    }
}

/// Disposition of a single multipart attempt's failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MultipartFailureKind {
    /// A fresh MPU may recover (transient, ambiguous, or `NoSuchUpload`).
    Retryable,
    /// A clean permanent failure (403, `AccessDenied`, missing ETag); a restart
    /// cannot help.
    Permanent,
}

/// Outcome of one full multipart upload attempt that did not succeed.
struct MultipartFailure {
    kind: MultipartFailureKind,
    err: VykarError,
    /// The object may nonetheless have committed (lost-response /
    /// `NoSuchUpload`-after-complete). Triggers reconciliation.
    ambiguous: bool,
    /// This failure switched the backend to MD5 (a CRC32-mode completion was
    /// refused before any had succeeded). The caller grants one extra
    /// whole-upload attempt.
    demoted: bool,
}

/// Value side of `create_mpu`'s `retry_call`.
enum CreateOutcome {
    /// `upload_id` from a parsed create response.
    Created(String),
    /// 2xx whose body could not be parsed for an upload id.
    Unparseable,
}

/// Value side of `upload_part`'s `retry_call`.
enum PartOutcome {
    /// The part's `ETag` (quotes preserved).
    Uploaded(String),
    /// The MPU no longer exists; restart at the outer loop.
    NoSuchUpload,
}

/// Value side of `complete_mpu`'s `retry_call`.
enum CompleteOutcome {
    Success,
    Failed {
        kind: MultipartFailureKind,
        ambiguous: bool,
        message: String,
        /// A CRC32-mode refusal that may demote: the caller decides (see
        /// [`MultipartFailure::demoted`]).
        demoted: bool,
    },
}

/// Minimal view of an S3 `<Error>` document — only the `<Code>` is needed.
#[derive(Deserialize)]
struct S3ErrorDoc {
    #[serde(rename = "Code")]
    code: String,
}

/// Minimal view of a `CompleteMultipartUploadResult` — the merged object `<ETag>`
/// is the marker of a genuine success body.
#[derive(Deserialize)]
struct CompleteResultDoc {
    #[serde(rename = "ETag")]
    etag: Option<String>,
}

/// Map an exhausted [`HttpRetryError`] to a restart disposition: a clean
/// `Permanent` cannot be helped by a fresh upload, and an `Interrupted` one
/// must not start another; everything else can.
fn failure_kind(err: &HttpRetryError) -> MultipartFailureKind {
    if matches!(
        err,
        HttpRetryError::Permanent(_) | HttpRetryError::Interrupted
    ) {
        MultipartFailureKind::Permanent
    } else {
        MultipartFailureKind::Retryable
    }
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
/// detail message (no `S3 <op> <key>:` prefix — [`s3_error`] adds that).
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

/// Derive the multipart part size for an object of `len` bytes.
///
/// Keeps the 16 MiB baseline for everything up to `16 MiB × S3_MAX_PARTS`
/// (156.25 GiB — all packs are well under this), grows it (rounded up to a MiB)
/// only when the object would otherwise need more than [`S3_MAX_PARTS`] parts,
/// and rejects objects whose derived part would exceed [`S3_MAX_PART_SIZE`]
/// (~48.8 TiB total) rather than emitting invalid oversized parts.
fn derive_part_size(len: usize, key: &str) -> Result<usize> {
    let rounded = len
        .div_ceil(S3_MAX_PARTS)
        .checked_next_multiple_of(1024 * 1024)
        .ok_or_else(|| {
            VykarError::Other(format!(
                "S3 multipart {key}: object size {len} too large for a multipart upload"
            ))
        })?;
    let part_size = MULTIPART_PART_SIZE.max(rounded);
    if part_size > S3_MAX_PART_SIZE {
        return Err(VykarError::Other(format!(
            "S3 multipart {key}: object size {len} exceeds the maximum representable \
             multipart upload ({S3_MAX_PARTS} parts × {S3_MAX_PART_SIZE} bytes)"
        )));
    }
    Ok(part_size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3_backend::test_support::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    // ── 12. S3 multipart upload ─────────────────────────────────────

    /// Smallest object that takes the multipart path: 16 MiB + 1 → exactly two
    /// parts (one full 16 MiB part + a 1-byte tail).
    const MULTIPART_DATA_LEN: usize = MULTIPART_THRESHOLD + 1;

    /// A scripted reply for one request in a multipart sequence.
    #[derive(Clone)]
    enum MpReply {
        /// Read the full request (headers + Content-Length body), then send this
        /// response.
        Full(String),
        /// Read headers + only `n` request-body bytes, then RST the socket.
        /// Reproduces a broken pipe *while uploading a part* (the #151 failure),
        /// which the truncated-*response* idiom cannot.
        ResetAfterBody(usize),
        /// Read the full request, then close without sending any response, so the
        /// client's `.send()` itself errors. Models a lost response *after* the
        /// server received (and possibly committed) the request.
        NoResponse,
    }

    /// Scripted multipart mock: one reply per request, capturing each request's
    /// header lines and body bytes (the body bytes read so far for a reset).
    #[allow(clippy::type_complexity)]
    fn mock_server_script(
        replies: Vec<MpReply>,
    ) -> (
        u16,
        Arc<Mutex<Vec<(Vec<String>, Vec<u8>)>>>,
        std::thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cc = Arc::clone(&captured);
        let handle = std::thread::spawn(move || {
            for reply in &replies {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                // Read headers manually so ResetAfterBody can stop mid-body.
                let mut lines = Vec::new();
                let mut content_len = 0usize;
                let mut line = String::new();
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = line.to_lowercase().strip_prefix("content-length:") {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                    lines.push(line.trim().to_string());
                }
                match reply {
                    MpReply::Full(response) => {
                        let mut body = vec![0u8; content_len];
                        if content_len > 0 {
                            reader.read_exact(&mut body).unwrap();
                        }
                        cc.lock().unwrap().push((lines, body));
                        stream.write_all(response.as_bytes()).unwrap();
                        stream.flush().unwrap();
                        drop(stream);
                    }
                    MpReply::ResetAfterBody(n) => {
                        let take = (*n).min(content_len);
                        let mut body = vec![0u8; take];
                        let _ = reader.read_exact(&mut body);
                        cc.lock().unwrap().push((lines, body));
                        // Close with the bulk of the request body still unread: the
                        // kernel sends RST, so the client's pending part-body write
                        // fails with a connection reset / broken pipe (the #151
                        // failure). Both fds (the original and the BufReader's clone)
                        // must drop for the socket to close.
                        drop(reader);
                        drop(stream);
                    }
                    MpReply::NoResponse => {
                        // Drain the full request, then close without responding → the
                        // client's `.send()` reads EOF instead of a status line and
                        // errors at the transport layer.
                        let mut body = vec![0u8; content_len];
                        if content_len > 0 {
                            reader.read_exact(&mut body).unwrap();
                        }
                        cc.lock().unwrap().push((lines, body));
                        drop(reader);
                        drop(stream);
                    }
                }
            }
        });
        (port, captured, handle)
    }

    fn mp_http_xml(status_line: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    /// 2xx `InitiateMultipartUploadResult` carrying `upload_id`. The
    /// `xmlns` namespace matches real S3 output; rusty-s3 0.10's instant-xml
    /// parser enforces it (quick-xml, used through 0.9, ignored namespaces).
    fn mp_create_ok(upload_id: &str) -> MpReply {
        MpReply::Full(mp_http_xml(
            "200 OK",
            &format!(
                "<?xml version=\"1.0\"?>\
                 <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <Bucket>test-bucket</Bucket><Key>k</Key>\
                 <UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
            ),
        ))
    }

    /// 2xx part response carrying an `ETag` header (quotes preserved).
    fn mp_part_ok(etag: &str) -> MpReply {
        MpReply::Full(format!(
            "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ))
    }

    /// 2xx `CompleteMultipartUploadResult` (genuine success: carries an ETag).
    fn mp_complete_ok() -> MpReply {
        MpReply::Full(mp_http_xml(
            "200 OK",
            "<?xml version=\"1.0\"?><CompleteMultipartUploadResult>\
             <Location>http://x/k</Location><Bucket>test-bucket</Bucket>\
             <Key>k</Key><ETag>\"merged-etag\"</ETag></CompleteMultipartUploadResult>",
        ))
    }

    /// An S3 `<Error>` document at the given status (works for non-2xx and, with a
    /// 2xx status line, the 200-with-error footgun).
    fn mp_err(status_line: &str, code: &str) -> MpReply {
        MpReply::Full(mp_http_xml(status_line, &s3_error_xml(code, code)))
    }

    /// A bodiless status response (e.g. 204 abort, 503, 404 HEAD).
    fn mp_status(status_line: &str) -> MpReply {
        MpReply::Full(format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ))
    }

    /// A 200 that declares more body than it sends → the client's body read fails
    /// (lost-response signature: ambiguous completion).
    fn mp_truncated_2xx() -> MpReply {
        MpReply::Full(
            "HTTP/1.1 200 OK\r\nContent-Length: 500\r\nConnection: close\r\n\r\n<short>"
                .to_string(),
        )
    }

    /// A 200 HEAD response advertising `len` bytes (object present at that size).
    fn mp_head_len(len: usize) -> MpReply {
        MpReply::Full(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
        ))
    }

    fn req_line(captured: &[(Vec<String>, Vec<u8>)], i: usize) -> &str {
        &captured[i].0[0]
    }

    /// Count `CreateMultipartUpload` requests (POST `?uploads=1`).
    fn mp_creates(captured: &[(Vec<String>, Vec<u8>)]) -> usize {
        captured
            .iter()
            .filter(|(lines, _)| lines[0].starts_with("POST ") && lines[0].contains("uploads=1"))
            .count()
    }

    #[test]
    fn multipart_threshold_exact_16mib_uses_single_put() {
        // Exactly the threshold stays a single PUT — no multipart create.
        let (port, captured, handle) = mock_server_script(vec![mp_status("200 OK")]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_THRESHOLD])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 1);
        assert!(
            req_line(&cap, 0).starts_with("PUT "),
            "got: {}",
            req_line(&cap, 0)
        );
        assert!(
            !req_line(&cap, 0).contains("uploads=1"),
            "should not be multipart: {}",
            req_line(&cap, 0)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_threshold_plus_one_uses_multipart() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 1);
        assert_eq!(cap.len(), 4, "create + 2 parts + complete");
        handle.join().unwrap();
    }

    #[test]
    fn derive_part_size_boundary_growth_and_rejection() {
        // 16 MiB × 10_000 = 156.25 GiB → still the 16 MiB baseline.
        let exact = MULTIPART_PART_SIZE * S3_MAX_PARTS;
        assert_eq!(derive_part_size(exact, "k").unwrap(), MULTIPART_PART_SIZE);
        // One byte above → grows so the count stays <= S3_MAX_PARTS, part >= 5 MiB.
        let ps = derive_part_size(exact + 1, "k").unwrap();
        assert!(
            ps > MULTIPART_PART_SIZE,
            "part must grow above the baseline"
        );
        assert!(
            (exact + 1).div_ceil(ps) <= S3_MAX_PARTS,
            "count must stay bounded"
        );
        assert!(
            ps >= 5 * 1024 * 1024,
            "each part must be >= the 5 MiB S3 minimum"
        );
        // Above S3_MAX_PARTS × S3_MAX_PART_SIZE (~48.8 TiB) → rejected, not oversized.
        let too_big = S3_MAX_PARTS
            .saturating_mul(S3_MAX_PART_SIZE)
            .saturating_add(1);
        let err = derive_part_size(too_big, "k").unwrap_err().to_string();
        assert!(
            err.contains("exceeds the maximum representable"),
            "got: {err}"
        );
    }

    #[test]
    fn multipart_happy_path_ordered_parts_and_etags() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"etag-1\""),
            mp_part_ok("\"etag-2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![7u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        // Order: create → part 1 → part 2 → complete.
        assert!(req_line(&cap, 0).starts_with("POST ") && req_line(&cap, 0).contains("uploads=1"));
        assert!(
            req_line(&cap, 1).starts_with("PUT ") && req_line(&cap, 1).contains("partNumber=1")
        );
        assert!(
            req_line(&cap, 2).starts_with("PUT ") && req_line(&cap, 2).contains("partNumber=2")
        );
        assert!(
            req_line(&cap, 3).starts_with("POST ")
                && req_line(&cap, 3).contains("uploadId=")
                && !req_line(&cap, 3).contains("uploads=1")
        );
        // Completion XML carries the ETags in part order, quotes preserved.
        // rusty-s3 0.10 (instant-xml) XML-escapes the ETag's quotes to `&quot;`
        // (equally valid; S3 decodes it). quick-xml, used through 0.9, emitted
        // raw `"`.
        let body = String::from_utf8_lossy(&cap[3].1);
        let p1 = body
            .find("&quot;etag-1&quot;")
            .expect("etag-1 in completion body");
        let p2 = body
            .find("&quot;etag-2&quot;")
            .expect("etag-2 in completion body");
        assert!(p1 < p2, "ETags must be in part order: {body}");
        assert!(body.contains("<PartNumber>1</PartNumber>"));
        assert!(body.contains("<PartNumber>2</PartNumber>"));
        // MD5 mode (the preset): Content-MD5 on parts, no checksum headers,
        // and rusty-s3's completion body without part checksums.
        assert_md5_upload(&cap, 0, &vec![7u8; MULTIPART_DATA_LEN]);
        assert!(!body.contains("Checksum"), "{body}");
        drop(cap);
        handle.join().unwrap();
    }

    // ── Part checksums (checksum.rs) ────────────────────────────────

    /// The value of header `name` in a captured request, if sent.
    fn header_value(lines: &[String], name: &str) -> Option<String> {
        lines.iter().skip(1).find_map(|l| {
            let (n, v) = l.split_once(':')?;
            n.trim()
                .eq_ignore_ascii_case(name)
                .then(|| v.trim().to_string())
        })
    }

    /// The `X-Amz-SignedHeaders` of a presigned request line, lower-cased.
    fn signed_headers(request_line: &str) -> String {
        let start = request_line
            .find("X-Amz-SignedHeaders=")
            .expect("presigned URL lists signed headers");
        let rest = &request_line[start + "X-Amz-SignedHeaders=".len()..];
        let end = rest.find(['&', ' ']).unwrap_or(rest.len());
        rest[..end].replace("%3B", ";").to_lowercase()
    }

    fn crc32_backend(port: u16, retry: crate::RetryConfig) -> S3Backend {
        let backend = s3_backend(port, retry, false);
        backend.preset_part_checksum(PartChecksum::Crc32);
        backend
    }

    /// create → 2 parts → complete, all succeeding.
    fn upload_ok(upload_id: &str) -> Vec<MpReply> {
        vec![
            mp_create_ok(upload_id),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]
    }

    /// The check's create, its right-CRC32 part, `part2` and the abort.
    fn probe_script(part2: MpReply) -> Vec<MpReply> {
        vec![
            mp_create_ok("p1"),
            mp_part_ok("\"pe1\""),
            part2,
            mp_status("204 No Content"),
        ]
    }

    /// The upload whose create is request `at` sent MD5-mode requests
    /// for `data`: no algorithm at create, Content-MD5 and no CRC32 on parts.
    fn assert_md5_upload(cap: &[(Vec<String>, Vec<u8>)], at: usize, data: &[u8]) {
        assert!(
            req_line(cap, at).contains("uploads=1"),
            "{}",
            req_line(cap, at)
        );
        assert_eq!(header_value(&cap[at].0, "x-amz-checksum-algorithm"), None);
        assert!(!signed_headers(req_line(cap, at)).contains("x-amz-checksum"));
        for (n, chunk) in data.chunks(MULTIPART_PART_SIZE).enumerate() {
            let lines = &cap[at + 1 + n].0;
            assert_eq!(
                header_value(lines, "content-md5"),
                Some(checksum::md5_b64(chunk))
            );
            assert_eq!(header_value(lines, "x-amz-checksum-crc32"), None);
            assert!(signed_headers(&lines[0]).contains("content-md5"));
        }
    }

    /// [`assert_md5_upload`] for CRC32 mode, including the completion body.
    fn assert_crc32_upload(cap: &[(Vec<String>, Vec<u8>)], at: usize, data: &[u8]) {
        assert!(
            req_line(cap, at).contains("uploads=1"),
            "{}",
            req_line(cap, at)
        );
        assert_eq!(
            header_value(&cap[at].0, "x-amz-checksum-algorithm").as_deref(),
            Some("CRC32")
        );
        assert!(signed_headers(req_line(cap, at)).contains("x-amz-checksum-algorithm"));
        let chunks: Vec<&[u8]> = data.chunks(MULTIPART_PART_SIZE).collect();
        let complete = String::from_utf8_lossy(&cap[at + 1 + chunks.len()].1).into_owned();
        let mut last = 0;
        for (n, chunk) in chunks.iter().enumerate() {
            let lines = &cap[at + 1 + n].0;
            let crc = checksum::crc32_b64(chunk);
            assert_eq!(
                header_value(lines, "x-amz-checksum-crc32"),
                Some(crc.clone())
            );
            assert_eq!(header_value(lines, "content-md5"), None);
            assert!(signed_headers(&lines[0]).contains("x-amz-checksum-crc32"));
            let element = format!(
                "<PartNumber>{}</PartNumber><ChecksumCRC32>{crc}</ChecksumCRC32>",
                n + 1
            );
            let pos = complete
                .find(&element)
                .expect("part checksum in completion");
            assert!(pos >= last, "parts in order: {complete}");
            last = pos;
        }
    }

    #[test]
    fn crc32_mode_request_shapes() {
        let (port, captured, handle) = mock_server_script(upload_ok("u1"));
        let backend = crc32_backend(port, no_retry());
        let data: Vec<u8> = (0..MULTIPART_DATA_LEN).map(|i| i as u8).collect();
        backend.put("packs/ab/obj", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 4);
        assert_crc32_upload(&cap, 0, &data);
        drop(cap);
        handle.join().unwrap();
    }

    fn check_verified_case(mismatch_code: &str) {
        let mut script = probe_script(mp_err("400 Bad Request", mismatch_code));
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Crc32));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 8, "probe create, 2 probe parts, abort, upload");
        // The probe: a CRC32-mode create on a probe key, then the right and
        // a wrong CRC32 for the same body, then the abort.
        let path = req_line(&cap, 0).split_whitespace().nth(1).unwrap();
        let path = path.split('?').next().unwrap();
        assert!(
            path.starts_with("/test-bucket/sessions/vykar-probe-") && path.ends_with("-checksum"),
            "{path}"
        );
        assert_eq!(
            header_value(&cap[0].0, "x-amz-checksum-algorithm").as_deref(),
            Some("CRC32")
        );
        assert!(req_line(&cap, 1).contains("partNumber=1"));
        assert!(req_line(&cap, 2).contains("partNumber=2"));
        assert_eq!(cap[1].1, cap[2].1, "same body for both probe parts");
        let right = checksum::crc32_b64(&cap[1].1);
        assert_eq!(
            header_value(&cap[1].0, "x-amz-checksum-crc32"),
            Some(right.clone())
        );
        let wrong = header_value(&cap[2].0, "x-amz-checksum-crc32").unwrap();
        assert_ne!(wrong, right);
        assert!(
            req_line(&cap, 3).starts_with("DELETE ") && req_line(&cap, 3).contains("uploadId=p1")
        );
        assert_crc32_upload(&cap, 4, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_verified_uses_crc32() {
        check_verified_case("BadDigest");
        check_verified_case("XAmzContentChecksumMismatch");
    }

    #[test]
    fn check_ignored_falls_back_to_md5() {
        let mut script = probe_script(mp_part_ok("\"pe2\""));
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert!(req_line(&cap, 3).starts_with("DELETE "), "abort sent");
        assert_md5_upload(&cap, 4, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_refused_at_create_falls_back() {
        let mut script = vec![mp_err("400 Bad Request", "InvalidArgument")];
        script.extend(upload_ok("u1"));
        script.extend(upload_ok("u2"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        backend.put("packs/ab/obj2", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 9, "no probe parts, no abort, no second check");
        assert_md5_upload(&cap, 1, &data);
        assert_md5_upload(&cap, 5, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_right_crc_refused_falls_back() {
        let mut script = vec![
            mp_create_ok("p1"),
            mp_err("400 Bad Request", "InvalidRequest"),
            mp_status("204 No Content"),
        ];
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert!(req_line(&cap, 2).starts_with("DELETE "), "abort sent");
        assert_md5_upload(&cap, 3, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_echo_mismatch_falls_back() {
        let mut script = vec![
            mp_create_ok("p1"),
            MpReply::Full(
                "HTTP/1.1 200 OK\r\nETag: \"pe1\"\r\nx-amz-checksum-crc32: AAAAAA==\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string(),
            ),
            mp_status("204 No Content"),
        ];
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert!(req_line(&cap, 2).starts_with("DELETE "), "abort sent");
        assert_md5_upload(&cap, 3, &data);
        drop(cap);
        handle.join().unwrap();
    }

    /// A check whose probe part 2 is refused with a code that is not a
    /// digest mismatch, or a probe part 1 accepted without an `ETag`,
    /// answers MD5; the check upload is aborted either way.
    fn check_falls_back_case(script: Vec<MpReply>, abort_at: usize) {
        let mut script = script;
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), abort_at + 5);
        assert!(
            req_line(&cap, abort_at).starts_with("DELETE ")
                && req_line(&cap, abort_at).contains("uploadId=p1"),
            "abort sent: {}",
            req_line(&cap, abort_at)
        );
        assert_md5_upload(&cap, abort_at + 1, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_wrong_crc_refused_without_mismatch_code_falls_back() {
        check_falls_back_case(probe_script(mp_err("400 Bad Request", "InvalidRequest")), 3);
        check_falls_back_case(probe_script(mp_err("403 Forbidden", "AccessDenied")), 3);
    }

    #[test]
    fn check_right_crc_without_etag_falls_back() {
        check_falls_back_case(
            vec![
                mp_create_ok("p1"),
                mp_status("200 OK"), // part 1: no ETag
                mp_status("204 No Content"),
            ],
            2,
        );
    }

    /// An undecided probe part 2 (retries exhausted) is cached as MD5, after
    /// the check upload is aborted.
    #[test]
    fn check_undecided_part_is_cached_as_md5() {
        let mut script = probe_script(mp_status("503 Service Unavailable"));
        script.extend(upload_ok("u1"));
        script.extend(upload_ok("u2"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        backend.put("packs/ab/obj2", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 12, "one check in total");
        assert!(
            req_line(&cap, 3).starts_with("DELETE ") && req_line(&cap, 3).contains("uploadId=p1"),
            "abort sent: {}",
            req_line(&cap, 3)
        );
        assert_md5_upload(&cap, 4, &data);
        assert_md5_upload(&cap, 8, &data);
        drop(cap);
        handle.join().unwrap();
    }

    /// An undecided check (here: retries exhausted) is cached as MD5, so a
    /// second upload sends no probe.
    #[test]
    fn check_undecided_is_cached_as_md5() {
        let mut script = vec![mp_status("503 Service Unavailable")];
        script.extend(upload_ok("u1"));
        script.extend(upload_ok("u2"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_unchecked(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        backend.put("packs/ab/obj2", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 9, "one probe request in total");
        assert_md5_upload(&cap, 1, &data);
        assert_md5_upload(&cap, 5, &data);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn check_probe_key_is_under_the_root() {
        let mut script = vec![mp_err("400 Bad Request", "InvalidArgument")];
        script.extend(upload_ok("u1"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend_rooted_unchecked(port, no_retry());
        backend
            .put("packs/ab/obj", &vec![7u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        let path = req_line(&cap, 0).split_whitespace().nth(1).unwrap();
        let path = path.split('?').next().unwrap();
        assert!(
            path.starts_with("/test-bucket/backups/vykar/sessions/vykar-probe-")
                && path.ends_with("-checksum"),
            "{path}"
        );
        drop(cap);
        handle.join().unwrap();
    }

    fn crc32_completion_refusal_case(code: &str) {
        let mut script = vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("400 Bad Request", code), // complete
            mp_status("204 No Content"),     // abort
        ];
        script.extend(upload_ok("u2"));
        script.extend(upload_ok("u3"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        assert!(backend.multipart_proven.load(Ordering::Relaxed));
        backend.put("packs/ab/obj2", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 13, "no check after the demotion");
        assert_crc32_upload(&cap, 0, &data);
        assert!(
            req_line(&cap, 4).starts_with("DELETE ") && req_line(&cap, 4).contains("uploadId=u1"),
            "{}",
            req_line(&cap, 4)
        );
        assert_md5_upload(&cap, 5, &data);
        assert_md5_upload(&cap, 9, &data);
        drop(cap);
        handle.join().unwrap();
    }

    /// A CRC32-mode completion refused before any has succeeded switches the
    /// backend to MD5 and retries the upload in MD5 mode.
    #[test]
    fn crc32_completion_refusal_demotes_and_retries_md5() {
        crc32_completion_refusal_case("BadDigest");
        crc32_completion_refusal_case("MalformedXML");
    }

    /// The demoted attempt does not count: two more attempts follow it, and
    /// no third.
    #[test]
    fn demotion_grants_one_extra_attempt() {
        let demoting = || {
            vec![
                mp_create_ok("u1"),
                mp_part_ok("\"e1\""),
                mp_part_ok("\"e2\""),
                mp_err("400 Bad Request", "BadDigest"), // complete
                mp_status("204 No Content"),            // abort
                mp_status("503 Service Unavailable"),   // MD5 create
            ]
        };
        let data = vec![7u8; MULTIPART_DATA_LEN];

        let mut script = demoting();
        script.extend(upload_ok("u3"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(mp_creates(&captured.lock().unwrap()), 3);
        handle.join().unwrap();

        let mut script = demoting();
        script.push(mp_status("503 Service Unavailable"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        let err = backend.put("packs/ab/obj", &data).unwrap_err().to_string();
        assert!(err.contains("503"), "got: {err}");
        assert_eq!(
            mp_creates(&captured.lock().unwrap()),
            3,
            "no fourth attempt"
        );
        handle.join().unwrap();
    }

    /// Once a CRC32-mode completion has succeeded, a refused one is an error
    /// as in MD5 mode: no MD5 retry, no demotion.
    #[test]
    fn crc32_completion_failure_after_proof_is_not_demoted() {
        let mut script = upload_ok("u1");
        script.extend([
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("400 Bad Request", "InvalidPart"), // complete
            mp_status("204 No Content"),              // abort
        ]);
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        let err = backend.put("packs/ab/obj2", &data).unwrap_err().to_string();
        assert!(err.contains("InvalidPart"), "got: {err}");
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Crc32));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 9);
        assert_eq!(mp_creates(&cap), 2);
        drop(cap);
        handle.join().unwrap();
    }

    /// The buffer-releasing path is reachable only after a CRC32-mode
    /// completion succeeded, so a completion failure there fails the pack
    /// and does not demote.
    #[test]
    fn owned_path_completion_failure_after_proof_does_not_demote() {
        let mut script = upload_ok("u1");
        script.extend([
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("400 Bad Request", "InvalidPart"), // complete
            mp_status("204 No Content"),              // abort
        ]);
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        let data = vec![7u8; MULTIPART_DATA_LEN];
        backend.put("packs/ab/obj", &data).unwrap();
        assert!(backend.multipart_proven.load(Ordering::Relaxed));
        let err = backend
            .put_pack("packs/ab/obj2", crate::PackData::new(data))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("InvalidPart") && err.contains("buffer was already released"),
            "got: {err}"
        );
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Crc32));
        assert!(backend.multipart_proven.load(Ordering::Relaxed));
        assert_eq!(mp_creates(&captured.lock().unwrap()), 2);
        handle.join().unwrap();
    }

    /// The first upload on a CRC32 backend may be a pack: unproven, it holds
    /// its buffer through the CRC32-mode completion, so a refused completion
    /// is retried in MD5 mode instead of failing the pack.
    #[test]
    fn pack_first_crc32_completion_refusal_retries_md5() {
        let mut script = vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("400 Bad Request", "BadDigest"), // complete
            mp_status("204 No Content"),            // abort
        ];
        script.extend(upload_ok("u2"));
        let (port, captured, handle) = mock_server_script(script);
        let backend = crc32_backend(port, no_retry());
        let data: Vec<u8> = (0..MULTIPART_DATA_LEN).map(|i| i as u8).collect();
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        let (cap, s) = (Arc::clone(&captured), Arc::clone(&seen));
        let pack = crate::PackData::with_release(data.clone(), move || {
            s.store(cap.lock().unwrap().len(), Ordering::SeqCst);
        });
        backend.put_pack("packs/ab/obj", pack).unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 9, "released on return");
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        let cap = captured.lock().unwrap();
        assert_eq!(
            mp_creates(&cap),
            2,
            "the refused CRC32 upload and the MD5 one"
        );
        assert_crc32_upload(&cap, 0, &data);
        assert_md5_upload(&cap, 5, &data);
        drop(cap);
        handle.join().unwrap();
    }

    /// A CRC32-mode completion that succeeds after another upload demoted
    /// the backend records the CRC32 proof but leaves `multipart_proven`
    /// clear: the next pack still holds its buffer through its first
    /// MD5-mode completion. The race reduces to this order (demotion, then
    /// the late success), which a single-connection mock can script by
    /// calling `complete_mpu` directly.
    #[test]
    fn crc32_success_after_demotion_leaves_multipart_unproven() {
        let (port, _captured, handle) = mock_server_script(vec![mp_complete_ok()]);
        let backend = crc32_backend(port, no_retry());
        assert!(backend.demote_part_checksum("test demotion"));
        let parts = [CompletedPart {
            etag: "\"e1\"".into(),
            crc32: Some(checksum::crc32_b64(b"x")),
        }];
        assert!(
            backend
                .complete_mpu(
                    "packs/ab/obj",
                    "packs/ab/obj",
                    &parts,
                    "u1",
                    PartChecksum::Crc32
                )
                .is_ok()
        );
        assert!(!backend.multipart_proven.load(Ordering::Relaxed));
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Md5));
        assert!(
            !backend.demote_part_checksum("test demotion"),
            "the success still proved CRC32"
        );
        handle.join().unwrap();
    }

    /// A part refused for its CRC32 after the check passed is real corruption
    /// or a provider bug: permanent, as with Content-MD5, and no demotion.
    #[test]
    fn crc32_part_bad_digest_stays_permanent() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("400 Bad Request", "BadDigest"),
            mp_status("204 No Content"),
        ]);
        let backend = crc32_backend(port, no_retry());
        let err = backend
            .put("packs/ab/obj", &vec![7u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(err.contains("BadDigest"), "got: {err}");
        assert_eq!(backend.decided_part_checksum(), Some(PartChecksum::Crc32));
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 3, "create + part + abort");
        assert_eq!(mp_creates(&cap), 1);
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn multipart_mid_part_reset_then_succeeds() {
        // The #151 failure: socket reset mid part-body → the part is retried.
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            MpReply::ResetAfterBody(4096),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn multipart_permanent_part_failure_aborts_no_restart() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("403 Forbidden", "AccessDenied"),
            mp_status("204 No Content"),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(err.contains("AccessDenied"), "got: {err}");
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 1, "no restart on a permanent failure");
        assert_eq!(cap.len(), 3, "create + part + abort");
        assert!(
            req_line(&cap, 2).starts_with("DELETE "),
            "abort: {}",
            req_line(&cap, 2)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_missing_part_etag_aborts() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_status("200 OK"), // part response with no ETag header
            mp_status("204 No Content"),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(err.contains("missing ETag"), "got: {err}");
        let cap = captured.lock().unwrap();
        assert!(req_line(&cap, cap.len() - 1).starts_with("DELETE "));
        handle.join().unwrap();
    }

    #[test]
    fn multipart_part_no_such_upload_restarts() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("404 Not Found", "NoSuchUpload"),
            mp_status("204 No Content"), // abort u1
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(
            mp_creates(&cap),
            2,
            "NoSuchUpload on a part must restart the MPU"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_request_timeout_on_create_is_retryable() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_err("400 Bad Request", "RequestTimeout"),
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(
            mp_creates(&cap),
            2,
            "RequestTimeout (HTTP 400) on create is retryable"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_request_timeout_on_part_is_retryable() {
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("400 Bad Request", "RequestTimeout"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn multipart_truncated_part_error_body_retries() {
        // A 4xx whose error body is cut mid-read must be retried as BodyIo, not
        // misclassified permanent from an empty <Code> (e.g. a cut RequestTimeout).
        let truncated_400 = MpReply::Full(
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 500\r\nConnection: close\r\n\r\n<cut>"
                .to_string(),
        );
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            truncated_400,
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn multipart_malformed_create_restarts_once_then_fails() {
        // 2xx whose body has no UploadId → unparseable → one outer restart, then
        // failure (recorded as a residual unknown MPU; never "nothing created").
        let malformed = || {
            MpReply::Full(mp_http_xml(
                "200 OK",
                "<InitiateMultipartUploadResult><Bucket>b</Bucket></InitiateMultipartUploadResult>",
            ))
        };
        let (port, captured, handle) = mock_server_script(vec![malformed(), malformed()]);
        let backend = s3_backend(port, no_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unreadable upload id"), "got: {err}");
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 2, "exactly one outer restart");
        assert_eq!(cap.len(), 2, "no parts or abort issued");
        handle.join().unwrap();
    }

    #[test]
    fn multipart_embedded_transient_completion_errors_retry() {
        for code in ["SlowDown", "ServiceUnavailable", "RequestTimeout"] {
            let (port, _cap, handle) = mock_server_script(vec![
                mp_create_ok("u1"),
                mp_part_ok("\"e1\""),
                mp_part_ok("\"e2\""),
                mp_err("200 OK", code), // 200-with-error footgun, transient
                mp_complete_ok(),
            ]);
            let backend = s3_backend(port, fast_retry(), false);
            backend
                .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
                .unwrap_or_else(|e| panic!("{code} should retry to success: {e}"));
            handle.join().unwrap();
        }
    }

    #[test]
    fn multipart_truncated_completion_body_retries_then_succeeds() {
        // 200 that parses as neither result nor <Error> → retried; later success.
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            MpReply::Full(mp_http_xml("200 OK", "<NotACompletionResult/>")),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        handle.join().unwrap();
    }

    // ── put_pack: buffer released before the completion ────────────────

    /// Until a completion has succeeded, `put_pack` keeps the buffer through
    /// it, so a completion failure still restarts with a fresh upload.
    #[test]
    fn pack_unproven_completion_failure_restarts() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("404 Not Found", "NoSuchUpload"), // complete
            mp_status("204 No Content"),             // abort
            mp_status("404 Not Found"),              // reconcile HEAD: absent
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put_pack(
                "packs/ab/obj",
                crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]),
            )
            .unwrap();
        assert!(backend.multipart_proven.load(Ordering::Relaxed));
        assert_eq!(mp_creates(&captured.lock().unwrap()), 2);
        handle.join().unwrap();
    }

    /// Once proven, a completion that fails (and is not reconciled) is the
    /// upload's error: the buffer is gone, so no second upload is created.
    #[test]
    fn pack_proven_completion_failure_is_an_error() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("404 Not Found", "NoSuchUpload"), // complete
            mp_status("204 No Content"),             // abort
            mp_status("404 Not Found"),              // reconcile HEAD: absent
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        let err = backend
            .put_pack(
                "packs/ab/obj",
                crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]),
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("NoSuchUpload") && err.contains("released"),
            "got: {err}"
        );
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 1);
        assert!(req_line(&cap, cap.len() - 1).starts_with("HEAD "));
        drop(cap);
        handle.join().unwrap();
    }

    /// An ambiguous completion after the release still reconciles by size.
    #[test]
    fn pack_proven_lost_completion_reconciles_via_head() {
        let (port, _captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),              // complete: body cut → ambiguous
            mp_status("204 No Content"),     // abort
            mp_head_len(MULTIPART_DATA_LEN), // reconcile HEAD: present, right size
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        backend
            .put_pack(
                "packs/ab/obj",
                crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]),
            )
            .unwrap();
        handle.join().unwrap();
    }

    /// A part failure happens while the buffer is still held, so the second
    /// attempt is still available.
    #[test]
    fn pack_proven_part_failure_restarts() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_status("503 Service Unavailable"), // part 2
            mp_status("204 No Content"),          // abort
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        backend
            .put_pack(
                "packs/ab/obj",
                crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]),
            )
            .unwrap();
        assert_eq!(mp_creates(&captured.lock().unwrap()), 2);
        handle.join().unwrap();
    }

    /// Without a demotion the pack path keeps its attempt count: a part
    /// failure on each of the two attempts fails the pack, with no third.
    #[test]
    fn pack_proven_part_failures_exhaust_the_attempts() {
        let failing = |upload_id| {
            [
                mp_create_ok(upload_id),
                mp_part_ok("\"e1\""),
                mp_status("503 Service Unavailable"), // part 2
                mp_status("204 No Content"),          // abort
            ]
        };
        let script: Vec<MpReply> = failing("u1").into_iter().chain(failing("u2")).collect();
        let (port, captured, handle) = mock_server_script(script);
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        let err = backend
            .put_pack(
                "packs/ab/obj",
                crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]),
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains("503"), "got: {err}");
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), MULTIPART_MAX_ATTEMPTS);
        assert_eq!(cap.len(), 8, "no third attempt");
        drop(cap);
        handle.join().unwrap();
    }

    fn retryable_failure(demoted: bool) -> MultipartFailure {
        MultipartFailure {
            kind: MultipartFailureKind::Retryable,
            err: VykarError::Other("attempt failed".into()),
            ambiguous: false,
            demoted,
        }
    }

    /// The restart loop both multipart paths share. A demoting failure
    /// cannot reach the pack path end to end (its restarts follow create
    /// and part failures, which never demote, and its completion runs only
    /// on a backend that can no longer demote), so the grant is pinned here.
    #[test]
    fn restart_loop_grants_one_extra_attempt_after_a_demotion() {
        let backend = s3_backend(1, no_retry(), false);
        let key = "packs/ab/obj";

        let mut calls = 0;
        let result = backend.restart_multipart(key, |_| {
            calls += 1;
            Err::<(), _>(retryable_failure(false))
        });
        assert!(result.is_err());
        assert_eq!(
            calls, MULTIPART_MAX_ATTEMPTS,
            "no demotion: no extra attempt"
        );

        // A demotion on the last regular attempt: one more, which succeeds.
        let mut calls = 0;
        backend
            .restart_multipart(key, |_| {
                calls += 1;
                if calls > MULTIPART_MAX_ATTEMPTS {
                    return Ok(());
                }
                Err(retryable_failure(calls == MULTIPART_MAX_ATTEMPTS))
            })
            .unwrap();
        assert_eq!(calls, MULTIPART_MAX_ATTEMPTS + 1);

        // Granted once per call, however many attempts demote.
        let mut calls = 0;
        let result = backend.restart_multipart(key, |_| {
            calls += 1;
            Err::<(), _>(retryable_failure(true))
        });
        assert!(result.is_err());
        assert_eq!(calls, MULTIPART_MAX_ATTEMPTS + 1);
    }

    /// A cancel during a failed attempt ends the shared loop before a
    /// restart: one call, and the result is `Interrupted`.
    #[test]
    fn restart_loop_does_not_restart_after_a_cancel() {
        let token = vykar_types::cancel::CancelToken::new();
        let backend = s3_backend(1, no_retry(), false).with_cancel(token.clone());
        let mut calls = 0;
        let result = backend.restart_multipart("packs/ab/obj", |_| {
            calls += 1;
            token.cancel();
            Err::<(), _>(retryable_failure(false))
        });
        assert!(matches!(result, Err(VykarError::Interrupted)), "{result:?}");
        assert_eq!(calls, 1);
    }

    /// Once proven, the buffer is released after the parts and before the
    /// completion: the mock records each request before replying, so the
    /// release sees create + 2 parts and no completion yet.
    #[test]
    fn pack_proven_releases_before_the_completion() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        let (cap, s) = (Arc::clone(&captured), Arc::clone(&seen));
        let data = crate::PackData::with_release(vec![0u8; MULTIPART_DATA_LEN], move || {
            s.store(cap.lock().unwrap().len(), Ordering::SeqCst);
        });
        backend.put_pack("packs/ab/obj", data).unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 3);
        assert_eq!(captured.lock().unwrap().len(), 4);
        handle.join().unwrap();
    }

    /// Unproven, the buffer is held through the completion and released on
    /// return.
    #[test]
    fn pack_unproven_releases_on_return() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        let (cap, s) = (Arc::clone(&captured), Arc::clone(&seen));
        let data = crate::PackData::with_release(vec![0u8; MULTIPART_DATA_LEN], move || {
            s.store(cap.lock().unwrap().len(), Ordering::SeqCst);
        });
        backend.put_pack("packs/ab/obj", data).unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 4);
        handle.join().unwrap();
    }

    /// Completion fails, the plain path reconciles (absent) and restarts.
    fn restart_after_failed_completion_script() -> Vec<MpReply> {
        vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("404 Not Found", "NoSuchUpload"), // complete
            mp_status("204 No Content"),             // abort
            mp_status("404 Not Found"),              // reconcile: absent
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]
    }

    /// `put_owned` keeps the `put` contract on a proven backend: the buffer
    /// is held, so a failed completion restarts.
    #[test]
    fn put_owned_keeps_the_put_contract_when_proven() {
        let (port, captured, handle) = mock_server_script(restart_after_failed_completion_script());
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        backend
            .put_owned("packs/ab/obj", vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        assert_eq!(mp_creates(&captured.lock().unwrap()), 2);
        handle.join().unwrap();
    }

    /// A key outside `packs/` cannot reconcile by size, so `put_pack` takes
    /// the plain path even when proven.
    #[test]
    fn pack_non_pack_key_takes_the_put_path() {
        let (port, captured, handle) = mock_server_script(restart_after_failed_completion_script());
        let backend = s3_backend(port, no_retry(), false);
        backend.multipart_proven.store(true, Ordering::Relaxed);
        backend
            .put_pack("index", crate::PackData::new(vec![0u8; MULTIPART_DATA_LEN]))
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 2);
        assert!(
            req_line(&cap, 5).starts_with("GET "),
            "byte-compare reconcile"
        );
        drop(cap);
        handle.join().unwrap();
    }

    #[test]
    fn multipart_lost_completion_packs_reconciles_via_head() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),              // complete: body cut → ambiguous
            mp_status("204 No Content"),     // abort
            mp_head_len(MULTIPART_DATA_LEN), // reconcile HEAD: present, right size
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert!(
            req_line(&cap, cap.len() - 1).starts_with("HEAD "),
            "reconcile via HEAD: {}",
            req_line(&cap, cap.len() - 1)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_lost_completion_transport_error_reconciles() {
        // `.send()` itself errors (server reads the request, then closes with no
        // response): a committed request whose response was lost at the transport
        // layer, before any response body. The handler never runs, so ambiguity
        // must be set on the send-error path — otherwise reconciliation is skipped.
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            MpReply::NoResponse,             // complete: no response at all
            mp_status("204 No Content"),     // abort
            mp_head_len(MULTIPART_DATA_LEN), // reconcile HEAD: present
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert!(
            req_line(&cap, cap.len() - 1).starts_with("HEAD "),
            "a lost completion response (transport error) must still reconcile: {}",
            req_line(&cap, cap.len() - 1)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_complete_no_such_upload_reconciles() {
        // Both the 404 and the 200-with-<Error> forms of NoSuchUpload.
        for status in ["404 Not Found", "200 OK"] {
            let (port, captured, handle) = mock_server_script(vec![
                mp_create_ok("u1"),
                mp_part_ok("\"e1\""),
                mp_part_ok("\"e2\""),
                mp_err(status, "NoSuchUpload"),
                mp_status("204 No Content"),
                mp_head_len(MULTIPART_DATA_LEN),
            ]);
            let backend = s3_backend(port, no_retry(), false);
            backend
                .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
                .unwrap_or_else(|e| panic!("{status} NoSuchUpload should reconcile: {e}"));
            let cap = captured.lock().unwrap();
            assert!(req_line(&cap, cap.len() - 1).starts_with("HEAD "));
            handle.join().unwrap();
        }
    }

    #[test]
    fn multipart_rooted_reconcile_targets_single_prefixed_path() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            mp_head_len(MULTIPART_DATA_LEN),
        ]);
        let backend = s3_backend_rooted(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        let head = req_line(&cap, cap.len() - 1);
        assert!(head.starts_with("HEAD "), "got: {head}");
        assert!(
            head.contains("/test-bucket/backups/vykar/packs/ab/obj"),
            "reconcile must hit the single-prefixed path: {head}"
        );
        assert!(
            !head.contains("backups/vykar/backups/vykar"),
            "double-prefix bug: {head}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_pack_absent_after_ambiguous_restarts() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            mp_status("404 Not Found"), // reconcile HEAD: absent
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 2, "absent object → full restart");
        handle.join().unwrap();
    }

    #[test]
    fn multipart_mutable_key_lost_completion_byte_compare_equal() {
        let data = vec![b'A'; MULTIPART_DATA_LEN];
        let body = String::from_utf8(data.clone()).unwrap();
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            MpReply::Full(mp_http_xml("200 OK", &body)), // reconcile GET: equal bytes
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.put("index", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert!(
            req_line(&cap, cap.len() - 1).starts_with("GET "),
            "mutable key reconciles via byte-compare GET: {}",
            req_line(&cap, cap.len() - 1)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_mutable_key_different_bytes_not_reconciled() {
        let data = vec![b'A'; MULTIPART_DATA_LEN];
        let other = String::from_utf8(vec![b'B'; MULTIPART_DATA_LEN]).unwrap();
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            MpReply::Full(mp_http_xml("200 OK", &other)), // reconcile GET: different bytes
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend.put("index", &data).unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(
            mp_creates(&cap),
            2,
            "different bytes must not reconcile; a size-only check would be wrong here"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_reconcile_error_does_not_abort_loop() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            mp_status("500 Internal Server Error"), // reconcile HEAD errors
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_complete_ok(),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(
            mp_creates(&cap),
            2,
            "an inconclusive reconcile must not abort the loop"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_embedded_permanent_completion_error_no_reconcile() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_err("200 OK", "AccessDenied"), // 200-with-error, permanent
            mp_status("204 No Content"),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(err.contains("AccessDenied"), "got: {err}");
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 5, "create + 2 parts + complete + abort");
        assert!(
            cap.iter()
                .all(|(l, _)| !l[0].starts_with("HEAD ") && !l[0].starts_with("GET ")),
            "ambiguous == false must not reconcile"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_inner_retry_ambiguity_survives_later_5xx() {
        // First complete attempt commits then its response is cut (cell set); later
        // attempts return 503 to exhaustion. The cell keeps ambiguity → reconcile.
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("503 Service Unavailable"),
            mp_status("503 Service Unavailable"),
            mp_status("204 No Content"),
            mp_head_len(MULTIPART_DATA_LEN),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap();
        let cap = captured.lock().unwrap();
        assert!(
            req_line(&cap, cap.len() - 1).starts_with("HEAD "),
            "ambiguity must survive a later clean 503: {}",
            req_line(&cap, cap.len() - 1)
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_reconcile_absent_exhausted_returns_original_error() {
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            mp_status("404 Not Found"),
            mp_create_ok("u2"),
            mp_part_ok("\"e1\""),
            mp_part_ok("\"e2\""),
            mp_truncated_2xx(),
            mp_status("204 No Content"),
            mp_status("404 Not Found"),
        ]);
        let backend = s3_backend(port, no_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("COMPLETE_MPU"),
            "must surface the original completion error, not the reconcile result: {err}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn multipart_abort_no_such_upload_is_quiet() {
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("403 Forbidden", "AccessDenied"),
            mp_status("404 Not Found"), // abort: NoSuchUpload → quiet success
        ]);
        let backend = s3_backend(port, no_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("AccessDenied"),
            "original error preserved: {err}"
        );
        let cap = captured.lock().unwrap();
        assert!(req_line(&cap, cap.len() - 1).starts_with("DELETE "));
        handle.join().unwrap();
    }

    #[test]
    fn multipart_abort_failure_does_not_mask_original_error() {
        let (port, _cap, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_err("403 Forbidden", "AccessDenied"),
            mp_status("500 Internal Server Error"), // abort retried (fast_retry)
            mp_status("500 Internal Server Error"),
            mp_status("500 Internal Server Error"),
        ]);
        let backend = s3_backend(port, fast_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; MULTIPART_DATA_LEN])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("AccessDenied"),
            "an abort failure must not replace the original upload error: {err}"
        );
        handle.join().unwrap();
    }

    // ── Parallel parts (concurrency-safe mock) ─────────────────────

    /// One request seen by [`ConcurrentMock`]: request line, body, and the
    /// times the server started reading it / finished replying.
    struct SeenRequest {
        line: String,
        body: Vec<u8>,
        start: std::time::Instant,
        end: std::time::Instant,
    }

    /// Mock S3 that serves every connection on its own thread and answers by
    /// request kind, so parts may arrive in any order and overlap. Each part
    /// handler holds its response until `rendezvous` parts are in flight (or a
    /// 2 s timeout), which makes overlap deterministic when it is possible.
    struct ConcurrentMock {
        port: u16,
        seen: Arc<Mutex<Vec<SeenRequest>>>,
        max_in_flight: Arc<Mutex<usize>>,
    }

    /// The raw response of a [`MpReply::Full`] reply.
    fn mp_full(reply: MpReply) -> String {
        match reply {
            MpReply::Full(r) => r,
            MpReply::ResetAfterBody(_) | MpReply::NoResponse => String::new(),
        }
    }

    fn concurrent_mock(rendezvous: usize, fail_part: Option<u16>) -> ConcurrentMock {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let max_in_flight = Arc::new(Mutex::new(0usize));
        let in_flight = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
        let (seen2, max2) = (Arc::clone(&seen), Arc::clone(&max_in_flight));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let (seen, max_in_flight, in_flight) = (
                    Arc::clone(&seen2),
                    Arc::clone(&max2),
                    Arc::clone(&in_flight),
                );
                std::thread::spawn(move || {
                    let start = std::time::Instant::now();
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut lines = Vec::new();
                    let mut content_len = 0usize;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = line.to_lowercase().strip_prefix("content-length:") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                        lines.push(line.trim().to_string());
                    }
                    let mut body = vec![0u8; content_len];
                    reader.read_exact(&mut body).unwrap();
                    let req = lines[0].clone();
                    let part: Option<u16> = req
                        .split(['?', '&', ' '])
                        .find_map(|kv| kv.strip_prefix("partNumber=").and_then(|n| n.parse().ok()));
                    let response = if let Some(n) = part {
                        let (count, cv) = &*in_flight;
                        let mut c = count.lock().unwrap();
                        *c += 1;
                        {
                            let mut m = max_in_flight.lock().unwrap();
                            *m = (*m).max(*c);
                        }
                        cv.notify_all();
                        let deadline = start + std::time::Duration::from_secs(2);
                        while *c < rendezvous {
                            let now = std::time::Instant::now();
                            if now >= deadline {
                                break;
                            }
                            c = cv.wait_timeout(c, deadline - now).unwrap().0;
                        }
                        drop(c);
                        // Give the other in-flight parts a moment before replying
                        // so a failing part overlaps them.
                        std::thread::sleep(std::time::Duration::from_millis(20));
                        *count.lock().unwrap() -= 1;
                        if Some(n) == fail_part {
                            mp_http_xml("403 Forbidden", &s3_error_xml("AccessDenied", "no"))
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nETag: \"etag-{n}\"\r\n\
                                 Content-Length: 0\r\nConnection: close\r\n\r\n"
                            )
                        }
                    } else if req.starts_with("POST ") && req.contains("uploads=1") {
                        mp_full(mp_create_ok("u1"))
                    } else if req.starts_with("POST ") {
                        mp_full(mp_complete_ok())
                    } else {
                        "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    };
                    // Record before replying: the client cannot act on this
                    // response (e.g. send the abort) before `end`.
                    seen.lock().unwrap().push(SeenRequest {
                        line: req,
                        body,
                        start,
                        end: std::time::Instant::now(),
                    });
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.flush();
                });
            }
        });
        ConcurrentMock {
            port,
            seen,
            max_in_flight,
        }
    }

    #[test]
    fn multipart_parallel_parts_overlap_and_complete_in_order() {
        let mock = concurrent_mock(4, None);
        let backend = s3_backend_concurrent(mock.port, no_retry(), false);
        assert!(backend.part_slots.capacity() >= 4);
        // 4 parts: three full 16 MiB parts + a 1-byte tail.
        let data = vec![3u8; 3 * MULTIPART_PART_SIZE + 1];
        backend.put("packs/ab/obj", &data).unwrap();
        assert_eq!(*mock.max_in_flight.lock().unwrap(), 4, "all parts overlap");
        let seen = mock.seen.lock().unwrap();
        let parts: Vec<&SeenRequest> = seen
            .iter()
            .filter(|r| r.line.contains("partNumber="))
            .collect();
        assert_eq!(parts.len(), 4);
        let complete = seen
            .iter()
            .find(|r| r.line.starts_with("POST ") && r.line.contains("uploadId="))
            .expect("complete sent");
        assert!(parts.iter().all(|p| p.end <= complete.start));
        let body = String::from_utf8_lossy(&complete.body);
        let pos: Vec<usize> = (1..=4)
            .map(|n| body.find(&format!("&quot;etag-{n}&quot;")).unwrap())
            .collect();
        assert!(pos.windows(2).all(|w| w[0] < w[1]), "ETag order: {body}");
        for n in 1..=4 {
            assert!(body.contains(&format!("<PartNumber>{n}</PartNumber>")));
        }
    }

    #[test]
    fn multipart_part_slots_bound_in_flight_parts() {
        let mock = concurrent_mock(2, None);
        let mut backend = s3_backend_concurrent(mock.port, no_retry(), false);
        backend.part_slots = PartSlots::new(2);
        backend
            .put("packs/ab/obj", &vec![1u8; 4 * MULTIPART_PART_SIZE])
            .unwrap();
        assert_eq!(*mock.max_in_flight.lock().unwrap(), 2);
    }

    #[test]
    fn multipart_parallel_part_failure_aborts_after_all_parts_stop() {
        let mock = concurrent_mock(3, Some(2));
        let backend = s3_backend_concurrent(mock.port, no_retry(), false);
        let err = backend
            .put("packs/ab/obj", &vec![0u8; 2 * MULTIPART_PART_SIZE + 1])
            .unwrap_err()
            .to_string();
        assert!(err.contains("AccessDenied"), "got: {err}");
        // The abort is sent by the client after the response it waits on, so
        // wait for the server threads to record it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline
            && !mock
                .seen
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.line.starts_with("DELETE "))
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let seen = mock.seen.lock().unwrap();
        assert!(
            !seen
                .iter()
                .any(|r| r.line.starts_with("POST ") && r.line.contains("uploadId=")),
            "no complete after a part failure"
        );
        let abort = seen
            .iter()
            .find(|r| r.line.starts_with("DELETE "))
            .expect("abort sent");
        for p in seen.iter().filter(|r| r.line.contains("partNumber=")) {
            assert!(p.end <= abort.start, "abort only after every part stopped");
        }
        assert_eq!(mp_creates_seen(&seen), 1, "permanent failure: no restart");
    }

    fn mp_creates_seen(seen: &[SeenRequest]) -> usize {
        seen.iter()
            .filter(|r| r.line.starts_with("POST ") && r.line.contains("uploads=1"))
            .count()
    }

    #[test]
    fn interrupted_multipart_failure_is_not_restarted() {
        assert_eq!(
            failure_kind(&HttpRetryError::Interrupted),
            MultipartFailureKind::Permanent
        );

        // A part answering 503 waits 60 s to retry; the cancel ends the
        // wait, the upload is aborted and no fresh one is created.
        let (port, captured, handle) = mock_server_script(vec![
            mp_create_ok("u1"),
            mp_status("503 Service Unavailable"),
            mp_status("204 No Content"),
        ]);
        let token = vykar_types::cancel::CancelToken::new();
        let backend = s3_backend(
            port,
            crate::RetryConfig {
                max_retries: 5,
                retry_delay_ms: 60_000,
                retry_max_delay_ms: 60_000,
            },
            false,
        )
        .with_cancel(token.clone());
        let data = vec![0u8; MULTIPART_DATA_LEN];
        std::thread::scope(|s| {
            let put = s.spawn(|| backend.put("packs/ab/obj", &data));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while captured.lock().unwrap().len() < 2 {
                assert!(std::time::Instant::now() < deadline, "part not sent");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            token.cancel();
            let err = put.join().unwrap().unwrap_err();
            assert!(matches!(err, VykarError::Interrupted), "{err}");
        });
        handle.join().unwrap();
        let cap = captured.lock().unwrap();
        assert_eq!(mp_creates(&cap), 1, "no restart after a cancel");
        assert_eq!(cap.len(), 3, "create + part + abort");
        assert!(
            req_line(&cap, 2).starts_with("DELETE "),
            "{}",
            req_line(&cap, 2)
        );
    }
}
