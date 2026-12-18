#![forbid(unsafe_code)]
#![cfg_attr(
    test,
    allow(
        clippy::doc_markdown,
        clippy::expect_used,
        clippy::format_push_string,
        clippy::indexing_slicing,
        clippy::manual_let_else,
        clippy::panic,
        clippy::unwrap_used
    )
)]

pub mod local_backend;
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub mod probe;
pub mod rest_backend;
pub(crate) mod s3_backend;
#[cfg(feature = "backend-sftp")]
pub(crate) mod sftp_backend;

mod conditional;
mod config;
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub mod conformance;
mod delegate;
mod http_util;
mod retry;
#[cfg(test)]
mod test_http;

#[doc(hidden)]
pub use delegate::__macro_support;
pub use delegate::InnerBackend;

pub use conditional::{
    ConditionalSupport, ConditionalWrite, Created, IGNORES_CONDITION, INIT_RACE_ROUNDS,
    INIT_RACE_WRITERS, MAX_PUT_IF_ABSENT_BYTES, PROBE_DIR, PUT_IF_ABSENT_PROBE_KEY_PREFIX,
    Verifier, put_if_absent_unavailable,
};
pub use config::{
    ParsedUrl, RetryConfig, S3ConditionalWrites, StorageConfig, backend_from_config,
    compose_repo_url, parse_repo_url,
};

#[cfg(feature = "backend-sftp")]
pub(crate) mod runtime;

use std::sync::Arc;

use vykar_types::error::{Result, VykarError};

// Wire-format types used in the `StorageBackend` trait surface. Callers import
// them from `vykar_protocol` directly.
use vykar_protocol::{
    RepackPlanRequest, RepackResultResponse, ServerCapabilities, VerifyPacksPlanRequest,
    VerifyPacksResponse,
};
use vykar_types::hash::HashAlgorithm;

/// Abstract key-value storage for repository objects.
/// Keys are `/`-separated string paths (e.g. "packs/ab/ab01cd02...").
///
/// # Runtime invariant
///
/// The trait surface is synchronous, but implementors (notably the SFTP
/// backend) may drive async I/O internally via `tokio::runtime::Runtime::block_on`.
/// Callers must therefore **not** invoke these methods from inside a tokio
/// runtime context — doing so panics with "Cannot start a runtime from within a
/// runtime." If you need to call a `StorageBackend` from async code, dispatch
/// through `tokio::task::spawn_blocking`.
pub trait StorageBackend: Send + Sync {
    /// Read an object by key. Returns `None` if not found.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;

    /// Write an object, replacing any existing one.
    ///
    /// # Visibility (all backends)
    ///
    /// Publication is atomic: a reader observes either the complete previous
    /// object (or absence, if the key was absent) or the complete new one —
    /// never a prefix or a mix. After `Ok` the new object is visible.
    ///
    /// After `Err` the outcome is **unknown**: the key may hold the complete
    /// old object, the complete new one (e.g. a lost acknowledgement), or
    /// nothing only if it was absent before. Callers must not treat `Err` as
    /// "not published"; retrying the same `put` is the correct response.
    ///
    /// Backends that stage writes in temp files name them with
    /// [`vykar_protocol::TEMP_FILE_PREFIX`] so [`Self::list`] hides them and
    /// [`Self::remove_stale_temp_files`] can sweep them.
    ///
    /// # Durability (best effort, per backend)
    ///
    /// Survival of a server power loss is separate from visibility:
    /// - Local and the REST server fsync the file and its directory.
    /// - SFTP fsyncs the file via `fsync@openssh.com` when the server supports
    ///   it. Directories cannot be fsynced over SFTP, so a power loss right
    ///   after the rename may lose the rename.
    /// - S3 is durable once acknowledged.
    fn put(&self, key: &str, data: &[u8]) -> Result<()>;

    /// Delete an object.
    fn delete(&self, key: &str) -> Result<()>;

    /// Check if an object exists.
    fn exists(&self, key: &str) -> Result<bool>;

    /// List all keys under a prefix. Returns full key paths.
    ///
    /// Never returns temp files ([`vykar_protocol::is_temp_file`]).
    ///
    /// # Consistency
    ///
    /// A LIST must reflect every PUT and DELETE that completed before it
    /// started, **including those made by other clients**. Session
    /// coordination (PUT own marker, then LIST `sessions/` for others)
    /// depends on this. What provides it:
    /// - S3: AWS guarantees strong read-after-write and list consistency.
    ///   S3-compatible services must provide the same; not all are verified.
    /// - vykar-server: a single process over a local directory.
    /// - Local and SFTP: only as consistent as the filesystem underneath. A
    ///   repository on NFS/SMB with directory or attribute caching can serve a
    ///   stale listing (RFC 8881 §10.8.2), which breaks that coordination.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;

    /// Read a byte range from an object. Returns `None` if not found.
    ///
    /// When the key exists, the returned `Vec<u8>` **must** contain exactly
    /// `length` bytes. A short read is an error, not a silent truncation.
    /// `length` must be > 0 (callers must not request zero-length reads).
    fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Option<Vec<u8>>>;

    /// Read a byte range from an object into a caller-provided buffer.
    ///
    /// Returns `Ok(true)` when the key exists (buf filled), `Ok(false)` when
    /// not found (buf cleared). `LocalBackend` overrides this to read directly
    /// into `buf`, achieving true buffer reuse. Other backends fall through to
    /// `get_range()` + move.
    fn get_range_into(
        &self,
        key: &str,
        offset: u64,
        length: u64,
        buf: &mut Vec<u8>,
    ) -> Result<bool> {
        if let Some(data) = self.get_range(key, offset, length)? {
            *buf = data;
            Ok(true)
        } else {
            buf.clear();
            Ok(false)
        }
    }

    /// Open a byte range of an object for reading piece by piece with
    /// [`RangeReader::read_at`], as one logical range request.
    ///
    /// Returns `Ok(None)` when the key does not exist (`buf` cleared). `buf`
    /// is the caller's scratch buffer: the reader keeps the bytes it hands out
    /// there, so its capacity is reused across ranges.
    ///
    /// The default buffers the whole range with [`Self::get_range_into`]
    /// (see [`buffered_range`]), so backends that fetch a range in one request
    /// keep exactly their request pattern and error behaviour.
    /// `LocalBackend` overrides it to read each piece straight from the file,
    /// which bounds the buffer to the largest piece instead of the range.
    ///
    /// The short-read contract still holds: reading a piece that the object
    /// cannot fully supply is an error, never a truncated slice. Backends that
    /// know the object size should fail at open, before any piece is handed
    /// out, so a truncated object fails the same way it does on the buffered
    /// path.
    ///
    /// A wrapper that intercepts `get_range_into` (rate limiting, test
    /// recorders, fault injection) must also decide what to do here, or
    /// streamed reads bypass it; [`crate::delegate_storage_backend!`] refuses
    /// to compile a wrapper that overrides one without the other. Calling
    /// [`buffered_range`] with `self` routes every read through the wrapper's
    /// own `get_range_into`.
    fn open_range<'a>(
        &self,
        key: &str,
        offset: u64,
        length: u64,
        buf: &'a mut Vec<u8>,
    ) -> Result<Option<Box<dyn RangeReader + 'a>>> {
        buffered_range(self, key, offset, length, buf)
    }

    /// Prepare the directory `key` (a prefix ending in `/`) for writes below it.
    /// Local and vykar-server create it; S3 and SFTP send nothing, since their
    /// writes create whatever they need. Callers must not rely on the directory
    /// existing afterwards: every read, listing and delete treats a missing
    /// directory as absent or empty, and every write creates a missing parent.
    fn create_dir(&self, key: &str) -> Result<()>;

    /// Write an object from an owned buffer. Backends can override to avoid
    /// an extra copy when the caller already owns the data.
    ///
    /// Same contract as [`Self::put`]. Sealed packs go through [`Self::put_pack`],
    /// which may release the buffer early.
    fn put_owned(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.put(key, &data)
    }

    /// Upload a sealed pack. `key` is a content-addressed pack key
    /// (`packs/<shard>/<id>`, the id naming the bytes), which lets a backend
    /// prove an ambiguous upload committed from the object's size alone.
    ///
    /// Visibility and durability as [`Self::put`]. The difference: a backend may
    /// drop `data` before it returns, once it no longer needs the bytes (REST and
    /// S3: after every part is acknowledged, before the completion request, and
    /// only after an earlier completion succeeded on this backend instance).
    /// A completion that still fails after its in-place retries (and, on S3, is
    /// not reconciled as committed by size) is then returned as an error instead
    /// of being retried with the whole object.
    ///
    /// Dropping `data` fires its release signal (see [`PackData`]); callers use
    /// it to stop counting the bytes as held.
    ///
    /// The default uploads through [`Self::put_owned`] and releases on return.
    fn put_pack(&self, key: &str, data: PackData) -> Result<()> {
        let (bytes, _release) = data.into_parts();
        self.put_owned(key, bytes)
    }

    /// Start writing an object incrementally, for callers that only learn
    /// its key once every byte is written (a pack is named by the hash of
    /// its contents). The bytes are staged under the directory key `prefix`
    /// (e.g. `"packs"`), and [`StagedPut::commit`] must name a key below it.
    ///
    /// Returns `Ok(None)` when the backend cannot stage writes; the caller
    /// then buffers the object and uses [`Self::put_pack`]. That is the
    /// default, and the right answer for every backend whose upload needs the
    /// whole object up front (S3, SFTP, REST).
    ///
    /// A wrapper that intercepts `put`/`put_owned`/`put_pack` (rate limiting, test
    /// recorders) must also decide what to do here, or staged objects bypass
    /// it; [`crate::delegate_storage_backend!`] refuses to compile a wrapper
    /// that overrides one without the other. Returning `Ok(None)` keeps every
    /// object on the `put` path the wrapper already intercepts; such a wrapper
    /// also reports `staged_put: false` from [`Self::profile`], which
    /// `delegate_storage_backend!` enforces.
    fn begin_staged_put(&self, _prefix: &str) -> Result<Option<Box<dyn StagedPut>>> {
        Ok(None)
    }

    /// Return the size in bytes of an object. Returns `None` if not found.
    ///
    /// Backends should override this with a metadata-only operation (e.g.
    /// HTTP HEAD, `stat()`, `fs::metadata`) to avoid downloading the object.
    fn size(&self, key: &str) -> Result<Option<u64>> {
        self.get(key)?
            .map(|v| {
                u64::try_from(v.len())
                    .map_err(|_| VykarError::Other("object length does not fit u64".into()))
            })
            .transpose()
    }

    /// Like [`Self::list`], plus each object's size when the backend's listing
    /// reports it cheaply. `size: None` means "not reported", not "absent";
    /// callers that need it fall back to [`Self::size`].
    fn list_sized(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        Ok(self
            .list(prefix)?
            .into_iter()
            .map(|key| ListedObject {
                key,
                size: None,
                mtime: None,
            })
            .collect())
    }

    /// Like [`Self::list_sized`], plus each object's last-modified time by
    /// the storage's clock where the backend reports it (local: filesystem
    /// mtime; SFTP: readdir mtime, 1 s resolution; S3: `LastModified`;
    /// vykar-server: milliseconds). `mtime: None` means "not reported" (a
    /// vykar-server older than `?list&sized&mtime`, or a backend without it).
    /// `list_sized` itself always reports `mtime: None`.
    fn list_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        self.list_sized(prefix)
    }

    // ── Capability methods: no defaults, deliberately ──────────────────────
    //
    // The capability methods are the accessors `conditional`, `batch_delete`
    // and `server_ops`, plus `remove_stale_temp_files`, `bind_content_hash`
    // and `profile`. Callers never infer a capability from an error: they ask
    // the accessor, and `None` means "take the client-side path". A default
    // body here would make a *wrapper* that forgets to forward silently answer
    // "not offered" on behalf of a backend that does offer the operation —
    // exactly the bug that disabled server-side pack verification and server
    // init whenever a bandwidth cap was configured on a REST repo.
    //
    // Leaving them required means a new capability method breaks every impl,
    // including `delegate_storage_backend!`'s inventory, until it is handled.
    // Backends with no server-side APIs get the bodies from
    // `unsupported_server_ops!`, except `profile`, which every backend states
    // itself.
    //
    // The methods above may keep defaults: each routes back through this
    // impl's own `get`/`put`/`get_range`/`list`, so inheriting one is correct (at
    // worst less efficient), never a silent loss of capability; `put_pack`
    // routes through this impl's own `put_owned`, and `list_meta` through
    // its own `list_sized` (losing only the mtime, which then reads "not
    // reported"). The one exception, `begin_staged_put`, defaults to
    // `Ok(None)` ("buffer and `put` instead"), which is likewise only ever
    // less efficient.

    /// Delete temp files ([`vykar_protocol::is_repo_temp_file`]) last
    /// modified at least `older_than` ago (`Duration::ZERO` = all), in the
    /// repository's own namespace: the root and the
    /// [`vykar_protocol::KNOWN_ROOT_DIRS`] trees, never foreign
    /// subdirectories. Age is measured against the storage's clock, not the
    /// client's. A file the storage refuses to delete is logged and skipped;
    /// returns how many were removed.
    ///
    /// Callers run in a registered session (compact), except delete-repo
    /// with `Duration::ZERO`: it destroys the repository, so a concurrent
    /// backup fails regardless, and a marker write could block deleting a
    /// full or read-only repository.
    ///
    /// Required for the reason in the note above: a default `Ok(0)` would let
    /// a wrapper silently skip the sweep. Backends that never leave
    /// client-side temp files (S3) get `Ok(0)` from `unsupported_server_ops!`;
    /// `RestBackend` returns it explicitly, since the server sweeps its own
    /// (and purges every temp file when delete-repo sends
    /// `batch-delete&cleanup-dirs`).
    fn remove_stale_temp_files(&self, older_than: std::time::Duration) -> Result<usize>;

    /// Bind this backend to the repository's content-digest algorithm.
    ///
    /// The backend is built by `backend_from_config` before the repository
    /// `config` has been read, so it has to be told which upload-integrity
    /// header to send. Binding happens exactly once, immediately after the
    /// format is resolved.
    ///
    /// Idempotent for the same value; a second, *different* binding is a
    /// programming error and returns an error rather than silently switching
    /// algorithms mid-run.
    ///
    /// Required rather than defaulted for the reason in the note above: a
    /// default no-op would be inherited by every wrapper and could then
    /// silently never reach `RestBackend`. Backends with nothing to bind get
    /// the `Ok(())` body from `unsupported_server_ops!`.
    fn bind_content_hash(&self, algo: HashAlgorithm) -> Result<()>;

    /// Atomic create-if-absent, when this backend offers it. `None`: never
    /// (the backend has no mechanism, the server does not advertise
    /// `conditional_put`, `s3_conditional_writes` says off or auto on a
    /// non-AWS endpoint), or a `verify()` on this instance concluded
    /// `Unsupported`. `Some` does not mean verified: the first
    /// `verify()`/`put_if_absent()` checks by writing.
    ///
    /// Never writes. `RestBackend` may `GET /health` (read-only) on its
    /// first call, and a failed probe there caches "nothing supported" for
    /// the process: call [`ServerOps::capabilities`] first to see the error.
    /// Required for the reason in the note above: a wrapper inheriting a
    /// `None` default would silently disable the capability.
    fn conditional(&self) -> Option<&dyn ConditionalWrite>;

    /// The backend's native multi-key delete, when it has one. `None`: delete
    /// key by key with [`Self::delete`] (local, SFTP, S3 with `s3_soft_delete`,
    /// or an S3-compatible endpoint that answered DeleteObjects with
    /// NotImplemented earlier on this instance). Never does I/O. Required for
    /// the reason in the note above: a wrapper inheriting a `None` default
    /// would silently cost compact one request per pack.
    fn batch_delete(&self) -> Option<&dyn BatchDelete>;

    /// The operations a vykar-server runs on the repository's behalf. `Some`
    /// exactly when a vykar-server is behind this backend (only `RestBackend`);
    /// which optional operations it serves is [`ServerOps::offers`]. Never does
    /// I/O. Required for the reason in the note above: a wrapper inheriting a
    /// `None` default would silently disable server-side verify, init and
    /// repack, the bug the note describes.
    fn server_ops(&self) -> Option<&dyn ServerOps>;

    /// What kind of backend this is. Required for the reason in the note above:
    /// a wrapper inheriting a default would report a guess instead of the
    /// backend's answer. A wrapper that overrides `begin_staged_put` must
    /// report `staged_put` to match.
    fn profile(&self) -> BackendProfile;
}

/// An object being written incrementally; see
/// [`StorageBackend::begin_staged_put`].
///
/// Nothing is visible under any key until [`Self::commit`] returns `Ok`.
/// Dropping it uncommitted discards the staged bytes. A crash leaves at most a
/// [`vykar_protocol::TEMP_FILE_PREFIX`] file that
/// [`StorageBackend::remove_stale_temp_files`] sweeps.
///
/// `Sync` so a repository holding an open staged pack can be shared
/// (`Arc<Repo>`); the methods take `&mut self` or `self`, so
/// implementors need no locking.
pub trait StagedPut: Send + Sync {
    /// Append `data` to the object.
    fn append(&mut self, data: &[u8]) -> Result<()>;

    /// Publish everything appended under `key`, with the visibility and
    /// durability contract of [`StorageBackend::put`]: after `Ok` the object
    /// is complete and as durable as a `put` of the same bytes would be.
    fn commit(self: Box<Self>, key: &str) -> Result<()>;
}

/// Sequential access to a range opened by [`StorageBackend::open_range`].
pub trait RangeReader {
    /// Return the `len` bytes at absolute object offset `offset`.
    ///
    /// Pieces must lie inside the opened range and must not go backwards:
    /// `offset` is at or after the end of the previous piece. Bytes between
    /// two pieces are skipped. The slice stays valid until the next call; it
    /// is mutable so callers can decode in place.
    ///
    /// A piece that cannot be read in full is an error.
    fn read_at(&mut self, offset: u64, len: usize) -> Result<&mut [u8]>;
}

/// [`StorageBackend::open_range`] by buffering the whole range with one
/// [`StorageBackend::get_range_into`] call on `backend`, then serving pieces
/// out of `buf`. The trait default, and the implementation for wrappers that
/// intercept `get_range_into`.
///
/// # Errors
///
/// Whatever `get_range_into` returns.
pub fn buffered_range<'a, B: StorageBackend + ?Sized>(
    backend: &B,
    key: &str,
    offset: u64,
    length: u64,
    buf: &'a mut Vec<u8>,
) -> Result<Option<Box<dyn RangeReader + 'a>>> {
    if !backend.get_range_into(key, offset, length, buf)? {
        return Ok(None);
    }
    Ok(Some(Box::new(BufferedRange {
        buf,
        cursor: RangeCursor::new(offset, length)?,
    })))
}

/// Position of a [`RangeReader`] inside its opened range; enforces the
/// in-range, forward-only contract of [`RangeReader::read_at`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct RangeCursor {
    start: u64,
    end: u64,
    pos: u64,
}

impl RangeCursor {
    /// A cursor at the start of `[offset, offset + length)`.
    ///
    /// # Errors
    ///
    /// When the range end overflows `u64`.
    pub(crate) fn new(offset: u64, length: u64) -> Result<Self> {
        let end = offset
            .checked_add(length)
            .ok_or_else(|| VykarError::Other(format!("range overflows: {offset}+{length}")))?;
        Ok(Self {
            start: offset,
            end,
            pos: offset,
        })
    }

    /// Validate the next piece and advance past it. Returns the piece's
    /// offset relative to the start of the range.
    ///
    /// # Errors
    ///
    /// When the piece goes backwards or leaves the range.
    pub(crate) fn advance(&mut self, offset: u64, len: usize) -> Result<u64> {
        let piece_end = u64::try_from(len)
            .ok()
            .and_then(|l| offset.checked_add(l))
            .filter(|&e| offset >= self.pos && e <= self.end)
            .ok_or_else(|| {
                VykarError::Other(format!(
                    "range read {offset}+{len} outside [{}, {}) or before {}",
                    self.start, self.end, self.pos
                ))
            })?;
        self.pos = piece_end;
        Ok(offset - self.start)
    }
}

struct BufferedRange<'a> {
    buf: &'a mut Vec<u8>,
    cursor: RangeCursor,
}

impl RangeReader for BufferedRange<'_> {
    fn read_at(&mut self, offset: u64, len: usize) -> Result<&mut [u8]> {
        let rel = self.cursor.advance(offset, len)?;
        let rel = usize::try_from(rel)
            .map_err(|_| VykarError::Other(format!("range offset too large: {rel}")))?;
        // `get_range_into` filled exactly `length` bytes, and the cursor keeps
        // every piece inside that length.
        self.buf
            .get_mut(rel..rel + len)
            .ok_or_else(|| VykarError::Other("range piece beyond buffered bytes".into()))
    }
}

/// A sealed pack's bytes, handed to [`StorageBackend::put_pack`].
///
/// Dropping it frees the bytes and then fires the release signal given to
/// [`Self::with_release`], exactly once. A backend that is done with the bytes
/// before the upload is (an HTTP part upload waiting for its completion) drops
/// it early; otherwise it drops when `put_pack` returns, or on unwind.
pub struct PackData {
    // Declared before `release`: fields drop in declaration order, so the
    // bytes are freed before the signal fires.
    bytes: Vec<u8>,
    release: PackRelease,
}

/// The release half of a [`PackData`]; fires its signal when dropped.
pub struct PackRelease(Option<Box<dyn FnOnce() + Send>>);

impl PackData {
    /// Bytes with no release signal.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            release: PackRelease(None),
        }
    }

    /// Bytes whose release calls `on_release`.
    pub fn with_release(bytes: Vec<u8>, on_release: impl FnOnce() + Send + 'static) -> Self {
        Self {
            bytes,
            release: PackRelease(Some(Box::new(on_release))),
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Split into the bytes and the signal, for a backend that hands the
    /// bytes on by value. Keep the `PackRelease` alive until the bytes are
    /// gone: binding it to `_` fires the signal immediately.
    pub fn into_parts(self) -> (Vec<u8>, PackRelease) {
        (self.bytes, self.release)
    }
}

impl Drop for PackRelease {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

/// What a backend is, for callers that tune to it. See [`StorageBackend::profile`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackendProfile {
    /// Repository on a local filesystem.
    pub local: bool,
    /// [`StorageBackend::begin_staged_put`] can return a staged writer.
    pub staged_put: bool,
    /// Independent read-only requests worth issuing at once (listing,
    /// existence checks, pack verification, item-stream range reads). At
    /// least 1. May exceed what the backend serves at once: SFTP reports
    /// three per pooled connection, and the extra requests wait for a
    /// connection.
    pub request_width: usize,
    /// Whole-object transfers worth running at once: pack uploads during a
    /// backup (a writer may queue [`UPLOAD_HEADROOM`] more). An HTTP backend
    /// may split each transfer into parallel parts. At least 1.
    pub transfer_width: usize,
    /// Read groups a restore fetches at once: one reader thread each, every
    /// one holding a coalesced range (up to 16 MiB, buffered whole by the
    /// HTTP backends), its decode buffers and up to 16 open output files.
    /// At least 1.
    pub restore_width: usize,
}

/// One entry of [`StorageBackend::list_sized`] and
/// [`StorageBackend::list_meta`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: Option<u64>,
    /// Last modification by the storage's clock; `None` = not reported.
    /// Only [`StorageBackend::list_meta`] fills it.
    pub mtime: Option<std::time::SystemTime>,
}

/// A reading of the storage's clock: the mtime the storage gave an object
/// the caller has just written. Ages measured against it use the storage's
/// clock alone, so no client clock enters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreNow(std::time::SystemTime);

impl StoreNow {
    /// The mtime of `key` in `listing`; `None` when the key is not listed
    /// or was listed without an mtime.
    #[must_use]
    pub fn of_written(listing: &[ListedObject], key: &str) -> Option<Self> {
        listing
            .iter()
            .find(|o| o.key == key)
            .and_then(|o| o.mtime)
            .map(Self)
    }

    /// A reading at `t` (tests, and callers that hold an mtime already).
    #[must_use]
    pub fn at(t: std::time::SystemTime) -> Self {
        Self(t)
    }

    /// The storage time this reading stands for.
    #[must_use]
    pub fn time(self) -> std::time::SystemTime {
        self.0
    }

    /// How long before this reading `mtime` was; zero for a later mtime
    /// (a future mtime is the youngest possible, never "old").
    #[must_use]
    pub fn age_of(self, mtime: std::time::SystemTime) -> std::time::Duration {
        self.0.duration_since(mtime).unwrap_or_default()
    }
}

/// What [`BatchDelete::delete_keys`] removes besides the named keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchDeleteScope {
    /// Exactly the named keys. For a repository that stays live (compact).
    KeysOnly,
    /// The repository itself is going away (delete-repo): a vykar-server
    /// also prunes now-empty directories and purges every temp file,
    /// including those of a backup still in flight (`cleanup-dirs`).
    WholeRepository,
}

/// A backend-native multi-key delete. Obtained from
/// [`StorageBackend::batch_delete`].
pub trait BatchDelete: Send + Sync {
    /// Delete `keys`. An absent key is not an error. After `Err` an unknown
    /// subset may already be deleted; deleting a key again is harmless.
    ///
    /// `scope` says whether the repository survives. Only
    /// [`BatchDeleteScope::WholeRepository`] may touch anything not named in
    /// `keys`; a caller in a live repository (compact) must pass
    /// [`BatchDeleteScope::KeysOnly`].
    ///
    /// Never reports `UnsupportedBackend`: a backend that learns during the call
    /// that its batch API is missing deletes the remaining keys one by one
    /// before returning, and offers no `batch_delete()` from then on.
    ///
    /// # Errors
    ///
    /// The first failed request.
    fn delete_keys(&self, keys: &[String], scope: BatchDeleteScope) -> Result<()>;
}

/// An optional operation of a [`ServerOps`], asked with [`ServerOps::offers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerOp {
    /// [`ServerOps::verify_packs`].
    VerifyPacks,
    /// [`ServerOps::repack`].
    Repack,
    /// [`ServerOps::repack`] of a plan whose operations carry a
    /// [`vykar_protocol::RepackOperationRequest::trailer`]. Compact sends one
    /// with every repacked pack and repacks on the client without it.
    RepackTrailer,
    /// [`ServerOps::object_sizes`].
    ObjectSizes,
    /// [`ServerOps::list_tree_meta`].
    ListTree,
}

/// What a vykar-server does on the repository's behalf. Obtained from
/// [`StorageBackend::server_ops`]; only `RestBackend` (and test fakes)
/// implement it. Wrappers forward the accessor and never implement this
/// trait, so the defaults below cannot hide a forgotten forward.
pub trait ServerOps: Send + Sync {
    /// Whether this server serves `op`. Callers ask before calling the
    /// matching method and never infer it from an error. May `GET /health`
    /// (read-only) on its first call; a failed probe offers only what every
    /// supported vykar-server serves.
    fn offers(&self, op: ServerOp) -> bool;

    /// `GET /health`, fetched now. Every vykar-server answers it.
    ///
    /// # Errors
    ///
    /// Transport or parse failure.
    fn capabilities(&self) -> Result<ServerCapabilities>;

    /// Whether the server runs in append-only mode (`/health` `append_only`):
    /// it refuses deletes and overwrites the key-class table forbids, including
    /// deletes of `index.d/`, `index.h/` and `packmaps/` keys. Callers skip
    /// work the server would refuse, or refuse a command before changing
    /// anything. `false` when not advertised: a server that predates the
    /// field, a failed probe (cached for this backend instance, as for `offers`), a fake.
    /// Like `offers`, may `GET /health` (read-only) on its first call.
    fn append_only(&self) -> bool {
        false
    }

    /// Server-side repository directory scaffolding (keys/, snapshots/,
    /// locks/, packs/*). Every vykar-server answers it.
    ///
    /// # Errors
    ///
    /// The request failed.
    fn init(&self) -> Result<()>;

    /// Server-side pack verification: hash check + header + blob boundary
    /// scan. Only after `offers(ServerOp::VerifyPacks)`.
    ///
    /// # Errors
    ///
    /// The request failed; `Other` when not offered.
    fn verify_packs(&self, plan: &VerifyPacksPlanRequest) -> Result<VerifyPacksResponse> {
        let _ = plan;
        Err(not_offered("verify-packs"))
    }

    /// Execute a server-side repack plan. Only after `offers(ServerOp::Repack)`;
    /// a plan that carries a trailer only after `offers(ServerOp::RepackTrailer)`
    /// (`RestBackend` refuses it locally otherwise).
    ///
    /// # Errors
    ///
    /// The request failed; `Other` when not offered.
    fn repack(&self, plan: &RepackPlanRequest) -> Result<RepackResultResponse> {
        let _ = plan;
        Err(not_offered("repack"))
    }

    /// The size of each of `keys` (`None` = absent), in order, from as few
    /// requests as the server allows (one per top-level directory). Every key
    /// must lie inside a directory. Only after `offers(ServerOp::ObjectSizes)`.
    /// `RestBackend` against a server that predates `?sizes` returns `Err` once
    /// and stops offering it.
    ///
    /// # Errors
    ///
    /// The request failed, or the server answered the wrong count.
    fn object_sizes(&self, keys: &[String]) -> Result<Vec<Option<u64>>> {
        let _ = keys;
        Err(not_offered("object sizes"))
    }

    /// [`StorageBackend::list_meta`] of the whole tree under `prefix` in one
    /// request (compact's 256 pack shards). Same result contract, including
    /// `size: None` / `mtime: None` from a server older than `?list&sized` /
    /// `&mtime`. Only after `offers(ServerOp::ListTree)`.
    ///
    /// # Errors
    ///
    /// The request failed; `Other` when not offered.
    fn list_tree_meta(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let _ = prefix;
        Err(not_offered("tree listing"))
    }
}

/// The error of a [`ServerOps`] method called without its `offers()`: a
/// programming error, deliberately not `UnsupportedBackend`.
fn not_offered(op: &str) -> VykarError {
    VykarError::Other(format!("server operation not offered: {op}"))
}

// Lets a `Box<Arc<dyn StorageBackend>>` coerce to `Box<dyn StorageBackend>`
// (used by tests that share one backend between a repository and assertions).
impl InnerBackend for Arc<dyn StorageBackend> {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &**self
    }
}

delegate_storage_backend! {
    for Arc<dyn StorageBackend>;
    except [];
}

/// [`BackendProfile::request_width`] of a remote backend: three requests per
/// configured connection, capped at 24.
pub(crate) fn remote_request_width(max_connections: Option<usize>) -> usize {
    (max_connections.unwrap_or(2) * 3).clamp(1, 24)
}

/// [`BackendProfile::request_width`] of a local backend: one per configured
/// connection, capped at 8.
pub(crate) fn local_request_width(max_connections: Option<usize>) -> usize {
    max_connections.unwrap_or(2).clamp(1, 8)
}

/// [`BackendProfile::transfer_width`] of the local, REST and S3 backends:
/// one transfer per configured connection (default 2).
pub(crate) fn transfer_width(max_connections: Option<usize>) -> usize {
    max_connections.unwrap_or(2).max(1)
}

/// Cap on [`remote_restore_width`] below which three readers per connection
/// apply. Measured at 40 ms RTT: 2 -> 6 readers cut a restore by more than
/// half for about 17-18 MiB peak RSS per reader; 8 -> 24 gained 3-4 s for
/// +288 MiB.
const REMOTE_RESTORE_WIDTH_CAP: usize = 8;

/// [`BackendProfile::restore_width`] of the REST and S3 backends: three
/// readers per configured connection (default 2), capped at
/// [`REMOTE_RESTORE_WIDTH_CAP`], and never fewer than one per connection,
/// which is what every connection count got before this width existed.
pub(crate) fn remote_restore_width(max_connections: Option<usize>) -> usize {
    let c = transfer_width(max_connections);
    c.saturating_mul(3).min(REMOTE_RESTORE_WIDTH_CAP).max(c)
}

/// Sealed packs a writer may hold beyond [`BackendProfile::transfer_width`],
/// each already handed to an upload thread, so up to
/// `transfer_width + UPLOAD_HEADROOM` pack uploads run at once and a sealed
/// pack is ready the moment a transfer finishes. Consumed by the writer
/// only; the HTTP part-slot and pool sizes are independent formulas.
pub const UPLOAD_HEADROOM: usize = 2;

/// A temp file is stale once it is at least `older_than` old by the storage
/// server's clock. An mtime in the future is never stale.
pub(crate) fn is_stale(
    server_now: std::time::SystemTime,
    modified: std::time::SystemTime,
    older_than: std::time::Duration,
) -> bool {
    server_now
        .duration_since(modified)
        .is_ok_and(|age| age >= older_than)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_util::http_idle_pool_size;

    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn counting_release(bytes: Vec<u8>) -> (PackData, Arc<AtomicUsize>) {
        let fired = Arc::new(AtomicUsize::new(0));
        let f = Arc::clone(&fired);
        let data = PackData::with_release(bytes, move || {
            f.fetch_add(1, Ordering::SeqCst);
        });
        (data, fired)
    }

    #[test]
    fn pack_data_release_fires_once_on_drop() {
        let (data, fired) = counting_release(vec![1, 2, 3]);
        assert_eq!(fired.load(Ordering::SeqCst), 0);
        drop(data);
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn pack_data_into_parts_defers_release_to_the_guard() {
        let (data, fired) = counting_release(vec![1, 2, 3]);
        let (bytes, release) = data.into_parts();
        assert_eq!(fired.load(Ordering::SeqCst), 0);
        drop(bytes);
        assert_eq!(fired.load(Ordering::SeqCst), 0);
        drop(release);
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn pack_data_new_has_no_signal() {
        let data = PackData::new(vec![1, 2]);
        assert_eq!(data.len(), 2);
        assert!(!data.is_empty());
        drop(data);
    }

    /// A leaf that keeps the trait's `put_pack`, recording what `put_owned`
    /// saw and whether the release had fired by then.
    struct OwnedRecorder {
        fired: Arc<AtomicUsize>,
        seen: Mutex<Option<(Vec<u8>, usize)>>,
    }

    impl StorageBackend for OwnedRecorder {
        fn get(&self, _key: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn put(&self, _key: &str, _data: &[u8]) -> Result<()> {
            Err(VykarError::Other("put_pack must reach put_owned".into()))
        }
        fn delete(&self, _key: &str) -> Result<()> {
            Ok(())
        }
        fn exists(&self, _key: &str) -> Result<bool> {
            Ok(false)
        }
        fn list(&self, _prefix: &str) -> Result<Vec<String>> {
            Ok(Vec::new())
        }
        fn get_range(&self, _key: &str, _offset: u64, _length: u64) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn create_dir(&self, _key: &str) -> Result<()> {
            Ok(())
        }
        fn put_owned(&self, _key: &str, data: Vec<u8>) -> Result<()> {
            *self.seen.lock().unwrap() = Some((data, self.fired.load(Ordering::SeqCst)));
            Ok(())
        }
        fn profile(&self) -> BackendProfile {
            BackendProfile {
                local: false,
                staged_put: false,
                request_width: 1,
                transfer_width: 1,
                restore_width: 1,
            }
        }
        unsupported_server_ops!();
    }

    #[test]
    fn default_put_pack_goes_through_put_owned_and_releases_on_return() {
        let (data, fired) = counting_release(vec![7; 64]);
        let backend = OwnedRecorder {
            fired: Arc::clone(&fired),
            seen: Mutex::new(None),
        };
        backend.put_pack("packs/00/x", data).unwrap();
        let (bytes, fired_inside) = backend.seen.lock().unwrap().take().unwrap();
        assert_eq!(bytes, vec![7; 64]);
        assert_eq!(fired_inside, 0, "released only after put_owned returned");
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn request_width_and_idle_pool() {
        assert_eq!(http_idle_pool_size(None), 6);
        assert_eq!(http_idle_pool_size(Some(1)), 4); // floor, not 3
        assert_eq!(http_idle_pool_size(Some(4)), 12);
        assert_eq!(http_idle_pool_size(Some(8)), 24);
        assert_eq!(http_idle_pool_size(Some(64)), 24); // ceiling

        for (c, w) in [
            (None, 6),
            (Some(1), 3),
            (Some(2), 6),
            (Some(4), 12),
            (Some(8), 24),
            (Some(16), 24),
        ] {
            assert_eq!(remote_request_width(c), w, "remote {c:?}");
        }
        for (c, w) in [
            (None, 2),
            (Some(1), 1),
            (Some(2), 2),
            (Some(8), 8),
            (Some(16), 8),
        ] {
            assert_eq!(local_request_width(c), w, "local {c:?}");
        }
        for (c, w) in [
            (None, 2),
            (Some(0), 1),
            (Some(1), 1),
            (Some(8), 8),
            (Some(16), 16),
        ] {
            assert_eq!(transfer_width(c), w, "transfer {c:?}");
        }
    }

    #[test]
    fn restore_width_by_connections() {
        for (c, w) in [
            (None, 6),
            (Some(0), 3),
            (Some(1), 3),
            (Some(2), 6),
            (Some(3), 8),
            (Some(4), 8),
            (Some(8), 8),
            (Some(9), 9),
            (Some(16), 16),
        ] {
            assert_eq!(remote_restore_width(c), w, "remote restore {c:?}");
        }
        for c in std::iter::once(None).chain((1..=16).map(Some)) {
            // Never fewer readers than one per connection (the old width),
            // and every concurrent range GET fits in the idle pool.
            assert!(remote_restore_width(c) >= transfer_width(c), "{c:?}");
            assert!(http_idle_pool_size(c) >= remote_restore_width(c), "{c:?}");
        }
    }

    #[test]
    fn store_now_age_of_earlier_equal_and_later_mtimes() {
        let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        let now = StoreNow::at(t);
        assert_eq!(now.time(), t);
        let minute = std::time::Duration::from_secs(60);
        assert_eq!(now.age_of(t - minute), minute);
        assert_eq!(now.age_of(t), std::time::Duration::ZERO);
        // A future mtime is the youngest possible.
        assert_eq!(now.age_of(t + minute), std::time::Duration::ZERO);
    }

    #[test]
    fn store_now_of_written_needs_the_key_and_its_mtime() {
        let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(5);
        let listing = vec![
            ListedObject {
                key: "locks/a".into(),
                size: Some(1),
                mtime: None,
            },
            ListedObject {
                key: "locks/b".into(),
                size: Some(1),
                mtime: Some(t),
            },
        ];
        assert_eq!(StoreNow::of_written(&listing, "locks/c"), None);
        assert_eq!(StoreNow::of_written(&listing, "locks/a"), None);
        assert_eq!(
            StoreNow::of_written(&listing, "locks/b"),
            Some(StoreNow::at(t))
        );
    }
}
