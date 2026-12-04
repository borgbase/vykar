use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::TryStreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio_util::io::StreamReader;
use vykar_types::hash::{HashAlgorithm, Hasher256};

use super::super::durable::{
    ack_committed, digest_mismatch, digest_of, ensure_parent_dir, fsync_dir_async,
    parse_expected_digest,
};
use super::ObjectQuery;
use crate::error::ServerError;
use crate::state::{AppState, QuotaReservation};

/// PUT /{*path} — write object. Enforces append-only and quota.
///
/// `If-None-Match: *` makes it a create-only PUT: 412 when the key exists,
/// decided atomically by a no-clobber rename, and checked before append-only
/// and quota (a create-only PUT never overwrites, so "exists" is the answer
/// in every mode). Any other `If-None-Match` value is a 400. 501 when the
/// data directory's filesystem cannot rename without replacing.
///
/// Two keys have rules of their own in every mode
/// ([`vykar_protocol::put_rule`]), checked after the body and any digest
/// header, and published with a no-clobber rename:
/// - `index.d/<id>`: 409 unless `<id>` is the BLAKE3 of the body. Onto an
///   existing object nothing is stored (the mtime is not renewed): 204.
/// - `index.h/<gen>`: write-once. Onto an existing head nothing is stored:
///   204 when the bytes are the stored ones, else 409.
///
/// Streams the request body to a temp file to avoid buffering large uploads
/// in memory. Atomic rename on completion.
///
/// Cancellation-safe: hyper drops this future when the client disconnects
/// mid-upload, so the temp file is owned by a `tempfile::TempPath` whose Drop
/// unlinks it. That is the *only* cleanup path — no per-site `remove_file`.
pub async fn put_object(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Query(query): Query<ObjectQuery>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Result<Response, ServerError> {
    if let Some(token) = query.upload.as_deref() {
        return super::super::parts::put_part(state, &key, token, &query, &headers, body).await;
    }
    let conditional = match headers.get(axum::http::header::IF_NONE_MATCH) {
        None => false,
        Some(v) if v.to_str().is_ok_and(|s| s.trim() == "*") => true,
        Some(_) => {
            return Err(ServerError::BadRequest(
                "If-None-Match on PUT supports only *".into(),
            ));
        }
    };

    let file_path = state
        .file_path(&key)
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;
    let is_index = crate::index_etag::is_index_key(&key);
    let rule = vykar_protocol::put_rule(&key);

    let existing_meta = match tokio::fs::metadata(&file_path).await {
        Ok(meta) => Some(meta),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(ServerError::from(e)),
    };

    // Before append-only, quota and the body: the fast path of create-only.
    // The no-clobber rename below decides a race with a concurrent creator.
    if conditional && existing_meta.is_some() {
        return Err(ServerError::PreconditionFailed("object exists".into()));
    }

    // Append-only: an existing object may be replaced only where the key-class
    // table allows it (`vykar_protocol::KeyClass`). Keys with a put rule are
    // never replaced in any mode; their outcome on an existing key is decided
    // after the body (identical bytes are acknowledged), so append-only adds
    // nothing for them.
    if state.inner.config.append_only
        && rule == vykar_protocol::PutRule::Plain
        && existing_meta.is_some()
        && !vykar_protocol::append_only_allows(&key, vykar_protocol::Verb::Overwrite)
    {
        return Err(ServerError::Forbidden(
            "append-only: cannot overwrite immutable object".into(),
        ));
    }

    // Track old file size for quota accounting. Keys with a put rule are never
    // replaced: the reservation covers the whole body and is committed only
    // when this request creates the object.
    let old_size = if rule == vykar_protocol::PutRule::Plain {
        existing_meta.as_ref().map_or(0, std::fs::Metadata::len)
    } else {
        0
    };

    // Parse Content-Length once (reused for the reservation and the
    // post-upload size check).
    let content_length = headers
        .get("Content-Length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());

    // Reserve quota headroom up-front. Net accounting: reserve only the growth
    // over the object being overwritten. A no-Content-Length streaming upload
    // reserves 0 here and grows per-chunk below. The reservation's Drop releases
    // on every failure path (write error, CL/checksum mismatch, rename failure,
    // panic) — no per-site cleanup needed.
    let mut reservation = state
        .try_reserve_quota(content_length.map_or(0, |cl| cl.saturating_sub(old_size)))
        .map_err(|(used, limit)| {
            ServerError::PayloadTooLarge(format!(
                "quota exceeded: used {used}, limit {limit}, request {}",
                content_length.unwrap_or(0)
            ))
        })?;

    let expected_digest = parse_expected_digest(&headers, key.starts_with("packs/"))?;
    // BLAKE3 of the body for the put rule, unless the header hasher already is one.
    let header_is_blake3 = matches!(expected_digest, Some((HashAlgorithm::Blake3, _)));
    let rule_hasher = (rule != vykar_protocol::PutRule::Plain && !header_is_blake3)
        .then(|| Hasher256::new(HashAlgorithm::Blake3));

    let parent = file_path
        .parent()
        .ok_or_else(|| ServerError::BadRequest("invalid path".into()))?;
    ensure_parent_dir(&state, parent).await?;

    // `temp_path` is the RAII owner. It stays here and is not passed to
    // `stream_body_to_temp`, so the file handle is closed before the path is
    // unlinked (Windows).
    let (temp_file, temp_path) =
        crate::cleanup::create_temp_in(parent).map_err(ServerError::from)?;

    // Stream body to temp file. Every handle to the temp file is closed when
    // `stream_body_to_temp` returns, before the rename below (required on
    // Windows).
    let hasher = expected_digest
        .as_ref()
        .map(|(algo, _)| Hasher256::new(*algo));
    let (data_len, hasher, rule_hasher) = stream_body_to_temp(
        body,
        temp_file,
        &mut reservation,
        old_size,
        hasher,
        rule_hasher,
    )
    .await?;

    // Validate Content-Length if it was present
    if let Some(content_length) = content_length
        && data_len != content_length
    {
        return Err(ServerError::BadRequest(format!(
            "upload size mismatch: Content-Length {content_length}, received {data_len}"
        )));
    }

    // Verify the content digest if a header was present.
    let mut header_hex = None;
    if let (Some((algo, expected)), Some(hasher)) = (&expected_digest, hasher) {
        let actual_hex = hasher.finalize_hex();
        if actual_hex != *expected {
            return Err(digest_mismatch(*algo, expected, &actual_hex));
        }
        header_hex = Some(actual_hex);
    }

    // The body's BLAKE3, for keys with a put rule.
    let body_blake3 = match rule {
        vykar_protocol::PutRule::Plain => None,
        _ if header_is_blake3 => header_hex,
        _ => rule_hasher.map(Hasher256::finalize_hex),
    };
    if rule == vykar_protocol::PutRule::NamedByBlake3 {
        let actual = body_blake3
            .as_deref()
            .expect("a BLAKE3 is computed for every key with a put rule");
        if vykar_protocol::index_object_name(&key) != Some(actual) {
            return Err(ServerError::Conflict(format!(
                "index object name mismatch: {key} is not the BLAKE3 of its body ({actual})"
            )));
        }
    }

    // Atomic rename temp → final path (file handle already closed). `persist`
    // consumes the owner, so nothing is unlinked afterwards; on failure the
    // temp is still dropped (and unlinked) with the error.
    if rule != vykar_protocol::PutRule::Plain {
        match publish_new(temp_path, &file_path, conditional)? {
            Published::Created => {}
            Published::Exists if conditional => {
                return Err(ServerError::PreconditionFailed("object exists".into()));
            }
            // Same name, so the same bytes: nothing to store. The reservation
            // is released by its Drop.
            Published::Exists if rule == vykar_protocol::PutRule::NamedByBlake3 => {
                return ack_committed(&file_path).await;
            }
            Published::Exists => {
                let stored = digest_of(&file_path, HashAlgorithm::Blake3).await?;
                if stored.is_some() && stored == body_blake3 {
                    return ack_committed(&file_path).await;
                }
                return Err(ServerError::Conflict(format!(
                    "index head {key} exists with other bytes; heads are write-once"
                )));
            }
        }
    } else if is_index {
        // Only a verified BLAKE3 can answer a conditional GET (it is the
        // digest clients cache the index under); any other PUT clears the
        // record. The lock keeps other `index` writes out
        // between the rename and the stat, so the fingerprint is this file's.
        let digest_hex = match &expected_digest {
            Some((HashAlgorithm::Blake3, hex)) => Some(hex.clone()),
            _ => None,
        };
        let mut slot = state.lock_index_validator();
        persist_temp(temp_path, &file_path, conditional)?;
        let fingerprint = std::fs::metadata(&file_path)
            .ok()
            .as_ref()
            .and_then(crate::index_etag::FileFingerprint::of);
        *slot = digest_hex
            .zip(fingerprint)
            .map(
                |(digest_hex, fingerprint)| crate::index_etag::IndexValidator {
                    digest_hex,
                    fingerprint,
                },
            );
    } else {
        persist_temp(temp_path, &file_path, conditional)?;
    }

    // Commit the reservation (moves reserved bytes into committed usage) right
    // after the rename, before the fsync below: the file is on disk either
    // way, and skipping the commit on fsync failure would undercount — a retry
    // of the same key sees old_size == data_len and commits nothing. When the
    // object shrank, drop the freed bytes from committed usage as well.
    reservation.commit();
    if data_len < old_size {
        state.sub_quota_usage(old_size - data_len);
    }

    // Fsync the parent directory so the rename survives power loss. The
    // snapshot blob is the client's commit point, so we must not ack until the
    // rename is durable — a 5xx here is correct; clients retry idempotent PUTs.
    fsync_dir_async(parent.to_path_buf())
        .await
        .map_err(ServerError::from)?;

    // Detect backup completion: a new `snapshots/<id>`.
    if key.starts_with("snapshots/") && old_size == 0 {
        state.record_backup();
    }

    let status = if old_size > 0 {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CREATED
    };
    Ok(status.into_response())
}

/// Stream the request body into the upload's temp file: grow `reservation`
/// to cover the net growth over `old_size` as bytes arrive, feed every chunk
/// to `hasher` and `rule_hasher`, start writeback every
/// `crate::writeback::WRITEBACK_INTERVAL` bytes, then flush and fdatasync.
/// Returns the body length and the two hashers.
///
/// Every handle to the temp file is closed when this returns, so the caller
/// can rename it. The caller keeps the `TempPath` that unlinks it on failure.
async fn stream_body_to_temp(
    body: axum::body::Body,
    temp_file: std::fs::File,
    reservation: &mut QuotaReservation,
    old_size: u64,
    mut hasher: Option<Hasher256>,
    mut rule_hasher: Option<Hasher256>,
) -> Result<(u64, Option<Hasher256>, Option<Hasher256>), ServerError> {
    let stream = body.into_data_stream();
    let stream = TryStreamExt::map_err(stream, std::io::Error::other);
    let mut reader = StreamReader::new(stream);

    // A second handle (same open file description) for the writeback
    // kicks below, which run on the blocking pool while the body streams.
    // Only where the kicks do something: elsewhere no extra handle to the
    // temp file is held (see `writeback::SUPPORTED`).
    let writeback_file = if crate::writeback::SUPPORTED {
        Some(std::sync::Arc::new(
            temp_file.try_clone().map_err(ServerError::from)?,
        ))
    } else {
        None
    };
    let mut since_writeback: u64 = 0;
    let mut writeback_task: Option<tokio::task::JoinHandle<()>> = None;

    let temp_file = tokio::fs::File::from_std(temp_file);
    let mut writer = BufWriter::with_capacity(256 * 1024, temp_file);

    let mut data_len: u64 = 0;
    let mut buf = vec![0u8; 256 * 1024]; // 256 KiB read buffer
    let write_result: Result<(), ServerError> = async {
        loop {
            let n = reader.read(&mut buf).await.map_err(ServerError::from)?;
            if n == 0 {
                break;
            }

            data_len += n as u64;

            // Grow the reservation to cover net growth as the body streams.
            // No-op once the up-front Content-Length reservation already
            // covers it (net accounting; overwrites shrink `needed`).
            let needed = data_len.saturating_sub(old_size);
            if needed > reservation.remaining() {
                let extra = needed - reservation.remaining();
                reservation.grow(extra).map_err(|(used, limit)| {
                    ServerError::PayloadTooLarge(format!(
                        "quota exceeded during upload: used {used}, limit {limit}, written {data_len}",
                    ))
                })?;
            }

            let chunk = buf.get(..n).expect("n <= buf.len() (just-read bytes)");
            if let Some(ref mut h) = hasher {
                h.update(chunk);
            }
            if let Some(ref mut h) = rule_hasher {
                h.update(chunk);
            }

            writer.write_all(chunk).await.map_err(ServerError::from)?;

            // Start writeback of what has been written so far, so the
            // final fdatasync does not have to flush the whole upload
            // while the client waits. At most one kick is in flight; a
            // skipped one is covered by the next, which spans the file.
            since_writeback += n as u64;
            if let Some(writeback_file) = &writeback_file
                && since_writeback >= crate::writeback::WRITEBACK_INTERVAL
                && writeback_task
                    .as_ref()
                    .is_none_or(tokio::task::JoinHandle::is_finished)
            {
                since_writeback = 0;
                let file = std::sync::Arc::clone(writeback_file);
                writeback_task = Some(tokio::task::spawn_blocking(move || {
                    crate::writeback::start_writeback(&file);
                }));
            }
        }
        // Wait for a still-running kick so no task outlives the upload
        // holding a handle to the temp file.
        if let Some(task) = writeback_task.take() {
            let _ = task.await;
        }
        writer.flush().await.map_err(ServerError::from)?;
        // fdatasync_file is blocking (and carries the Apple F_FULLFSYNC
        // fallback), so run it off the runtime the way fsync_dir_async does.
        let synced = writer.into_inner().into_std().await;
        tokio::task::spawn_blocking(move || vykar_common::fs::fdatasync_file(&synced))
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?
            .map_err(ServerError::from)?;
        Ok(())
    }
    .await;

    write_result?;

    Ok((data_len, hasher, rule_hasher))
}

/// Rename a finished upload into place: replacing, or for a create-only PUT
/// with a no-clobber rename. On error the temp file is dropped (unlinked) and
/// the caller's quota reservation released with it.
fn persist_temp(
    temp_path: tempfile::TempPath,
    file_path: &std::path::Path,
    conditional: bool,
) -> Result<(), ServerError> {
    if !conditional {
        return temp_path
            .persist(file_path)
            .map(drop)
            .map_err(|e| ServerError::from(e.error));
    }
    match temp_path.persist_noclobber(file_path) {
        Ok(()) => Ok(()),
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(ServerError::PreconditionFailed("object exists".into()))
        }
        Err(e) if vykar_common::fs::is_no_clobber_unsupported(&e.error) => {
            Err(ServerError::NotImplemented(
                "conditional PUT: the data directory's filesystem cannot create without \
                 replacing"
                    .into(),
            ))
        }
        Err(e) => Err(ServerError::from(e.error)),
    }
}

/// What publishing an upload under a never-replaced key did.
enum Published {
    /// This request created the object.
    Created,
    /// An object was already there; nothing was written.
    Exists,
}

/// Publish under a key that is never replaced (`PutRule::NamedByBlake3` or
/// `PutRule::WriteOnce`) with a no-clobber rename. On a filesystem that cannot
/// rename without replacing, a conditional PUT gets 501 as before; a plain PUT
/// falls back to "exists -> Exists, else a replacing rename", which a
/// concurrent creator of the same key can race: the later rename then replaces
/// the earlier object, and both requests are accounted as creations, so the
/// quota counts the key twice until usage is next recomputed. On every path
/// but `Created` the temp file is dropped (unlinked).
fn publish_new(
    temp_path: tempfile::TempPath,
    file_path: &std::path::Path,
    conditional: bool,
) -> Result<Published, ServerError> {
    match temp_path.persist_noclobber(file_path) {
        Ok(()) => Ok(Published::Created),
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(Published::Exists),
        Err(e) if vykar_common::fs::is_no_clobber_unsupported(&e.error) => {
            if conditional {
                return Err(ServerError::NotImplemented(
                    "conditional PUT: the data directory's filesystem cannot create without \
                     replacing"
                        .into(),
                ));
            }
            if file_path.exists() {
                return Ok(Published::Exists);
            }
            e.path
                .persist(file_path)
                .map_err(|e| ServerError::from(e.error))?;
            Ok(Published::Created)
        }
        Err(e) => Err(ServerError::from(e.error)),
    }
}
