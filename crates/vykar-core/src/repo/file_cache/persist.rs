//! On-disk file cache: format bytes, stamp, lock, decode and save.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use tracing::{debug, info, warn};

use super::{CacheSection, FileCache};
use crate::cache_paths::repo_cache_dir;
use crate::compress;
use crate::platform::fs::atomic_write;
use crate::repo::control::CancelToken;
use crate::repo::format::{
    ObjectType, pack_object_streaming_with_context, unpack_object_expect_with_context,
};
use crate::repo::host_env::Clock;
use vykar_crypto::CryptoEngine;
use vykar_types::error::Result;

/// Filecache on-disk plaintext format marker. The v2 layout is
/// `[FORMAT_VERSION_BYTE][compress_stream_zstd(msgpack)]`.
///
/// The value is chosen so it can never collide with either the three
/// compression codec tags (`TAG_NONE=0x00`, `TAG_LZ4=0x01`,
/// `TAG_ZSTD=0x02`) or with any msgpack array/map header byte (the
/// 0x80–0x8f / 0xdc / 0xdd / 0xde / 0xdf ranges). That makes the
/// dispatch unambiguous: a legacy v1 plaintext (raw msgpack starting
/// with a fix-array/fix-map header) can never be misread as v2, and a
/// v2 plaintext can never be misread as raw compressed data.
///
/// `0x11` keys entries by BLAKE3 path hashes; `0x10` used BLAKE2b-128 and is
/// rejected on load, costing one backup that re-reads every file.
pub(super) const FORMAT_VERSION_BYTE: u8 = 0x11;

/// The BLAKE2b-128-keyed predecessor of [`FORMAT_VERSION_BYTE`].
pub(super) const LEGACY_BLAKE2B_FORMAT_BYTE: u8 = 0x10;

/// zstd level of the file cache. It is local-only and rewritten after every
/// backup, so save CPU matters more than a few percent of size; the reader
/// does not depend on the level.
pub(super) const FILE_CACHE_ZSTD_LEVEL: i32 = 1;

/// Identity of the on-disk file cache as this process read or wrote it:
/// enough to tell whether another process replaced it since.
/// [`atomic_write`]'s rename gives every save a new inode on Unix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileCacheStamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    /// (dev, ino) on Unix; None elsewhere.
    inode: Option<(u64, u64)>,
}

impl FileCacheStamp {
    /// The stamp of the file at `path` now; None when it is absent or
    /// cannot be stat'ed.
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            Some((meta.dev(), meta.ino()))
        };
        #[cfg(not(unix))]
        let inode = None;
        Some(Self {
            len: meta.len(),
            modified: meta.modified().ok(),
            inode,
        })
    }
}

/// How long a file-cache save waits for another process's save on the same
/// cache directory before it saves without the lock. The save runs after the
/// commit point, inside the commit's post-commit work, so it must never
/// block for long.
pub(crate) const FILE_CACHE_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Interval of the polls of [`FileCacheLock::acquire`].
const FILE_CACHE_LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// The local advisory lock that serialises the file-cache saves of the
/// processes sharing one cache directory: an OS file lock on
/// `<cache dir>/filecache.lock`, released on drop (and by the OS when the
/// process dies). The lock file is never deleted: deleting a lock file
/// others may hold open defeats it.
#[derive(Debug)]
pub(crate) struct FileCacheLock {
    _file: std::fs::File,
}

/// Why [`FileCacheLock::acquire`] returned without the lock.
#[derive(Debug)]
pub(crate) enum FileCacheLockError {
    /// Another process held it for the whole wait.
    TimedOut,
    /// The caller's token was cancelled while waiting.
    Cancelled,
    /// The lock file cannot be opened or locked here (e.g. a filesystem
    /// without locks).
    Unavailable(std::io::Error),
}

impl FileCacheLock {
    /// Name of the lock file in the repository's cache directory.
    pub(crate) const FILE_NAME: &'static str = "filecache.lock";

    /// Take the lock in `dir`, polling a non-blocking attempt every 100 ms
    /// for at most `max_wait` on `clock`; stops early when `cancel` is
    /// cancelled.
    pub(crate) fn acquire(
        dir: &Path,
        clock: &dyn Clock,
        cancel: &CancelToken,
        max_wait: std::time::Duration,
    ) -> std::result::Result<Self, FileCacheLockError> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(dir.join(Self::FILE_NAME))
            .map_err(FileCacheLockError::Unavailable)?;
        let start = clock.monotonic();
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(e)) => {
                    return Err(FileCacheLockError::Unavailable(e));
                }
            }
            if cancel.is_cancelled() {
                return Err(FileCacheLockError::Cancelled);
            }
            let waited = clock.elapsed(start);
            if waited >= max_wait {
                return Err(FileCacheLockError::TimedOut);
            }
            clock.sleep(FILE_CACHE_LOCK_POLL.min(max_wait - waited));
        }
    }
}

/// Deserializes a [`FileCache`] like its derived `Deserialize`, but consumes
/// the value of every section whose key is in `skip` as
/// [`serde::de::IgnoredAny`], so those sections are never built (the merged
/// save of `Repo::save_file_cache_if_dirty`).
struct CacheExcept<'a> {
    skip: &'a BTreeSet<String>,
}

/// The `sections` map of [`CacheExcept`].
struct SectionsExcept<'a> {
    skip: &'a BTreeSet<String>,
}

impl<'de> serde::de::DeserializeSeed<'de> for CacheExcept<'_> {
    type Value = FileCache;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<FileCache, D::Error> {
        deserializer.deserialize_struct("FileCache", &["sections"], self)
    }
}

impl<'de> serde::de::Visitor<'de> for CacheExcept<'_> {
    type Value = FileCache;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("struct FileCache")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<FileCache, A::Error> {
        let sections = seq
            .next_element_seed(SectionsExcept { skip: self.skip })?
            .ok_or_else(|| serde::de::Error::invalid_length(0, &"struct FileCache"))?;
        Ok(FileCache {
            sections,
            ..FileCache::new()
        })
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<FileCache, A::Error> {
        let mut sections = None;
        while let Some(key) = map.next_key::<String>()? {
            if key == "sections" {
                if sections.is_some() {
                    return Err(serde::de::Error::duplicate_field("sections"));
                }
                sections = Some(map.next_value_seed(SectionsExcept { skip: self.skip })?);
            } else {
                map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        let sections = sections.ok_or_else(|| serde::de::Error::missing_field("sections"))?;
        Ok(FileCache {
            sections,
            ..FileCache::new()
        })
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for SectionsExcept<'_> {
    type Value = BTreeMap<String, CacheSection>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> serde::de::Visitor<'de> for SectionsExcept<'_> {
    type Value = BTreeMap<String, CacheSection>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a map of file cache sections")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut sections = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            if self.skip.contains(&key) {
                map.next_value::<serde::de::IgnoredAny>()?;
            } else {
                let section = map.next_value::<CacheSection>()?;
                sections.insert(key, section);
            }
        }
        Ok(sections)
    }
}

/// Structured outcome of decoding an on-disk cache blob. `load` matches on
/// this so a rejected-to-empty result does not masquerade as a legitimately
/// empty decode in the logs.
pub(super) enum CacheDecode {
    Loaded(FileCache),
    Rejected { reason: &'static str },
    Malformed { error: String },
}

impl FileCache {
    /// Minimum plaintext bytes per serialized entry. Used as a post-decode
    /// plausibility ratio (16-byte key + metadata ≥ ~40 bytes).
    const MIN_BYTES_PER_ENTRY: usize = 40;

    /// Decode from msgpack plaintext. Old format (flat HashMap) and bogus
    /// input collapse to an empty cache so the one-time migration path is
    /// non-fatal.
    ///
    /// Thin wrapper over the private `decode_from_plaintext_outcome` helper
    /// for callers that only need a `FileCache` and can treat rejected and
    /// malformed input alike as "start fresh".
    #[cfg(any(test, feature = "fuzzing"))]
    pub fn decode_from_plaintext(plaintext: &[u8]) -> Result<Self> {
        Ok(match Self::decode_from_plaintext_outcome(plaintext) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { .. } | CacheDecode::Malformed { .. } => Self::new(),
        })
    }

    /// [`Self::decode_from_plaintext`] without building the sections named in
    /// `skip` (the decode of a merged save); exposed for the fuzz target.
    #[cfg(feature = "fuzzing")]
    #[doc(hidden)]
    pub fn decode_from_plaintext_skipping(plaintext: &[u8], skip: &BTreeSet<String>) -> Self {
        match Self::decode_from_plaintext_outcome_except(plaintext, Some(skip)) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { .. } | CacheDecode::Malformed { .. } => Self::new(),
        }
    }

    /// Structured decode: lets callers distinguish "decoded fine" from
    /// "rejected to empty" from "malformed input", so log sites aren't
    /// forced to claim every empty cache was legitimately empty.
    ///
    /// The v2 plaintext layout is
    /// `[FORMAT_VERSION_BYTE][compress_stream_zstd(msgpack)]`. Legacy v1
    /// blobs, truncated plaintext, or any future version we don't recognise
    /// all route through `Malformed` and collapse to an empty cache — the
    /// same UX as cache corruption today.
    ///
    /// The ratio check below runs *after* decoding has already allocated,
    /// so it doesn't prevent allocation — it only
    /// catches msgpack containers whose inflated length headers rmp_serde
    /// happened to fill with garbage.
    pub(super) fn decode_from_plaintext_outcome(plaintext: &[u8]) -> CacheDecode {
        Self::decode_from_plaintext_outcome_except(plaintext, None)
    }

    /// [`Self::decode_from_plaintext_outcome`]; with `skip`, the sections
    /// named in it are consumed without being built (`CacheExcept`).
    pub(super) fn decode_from_plaintext_outcome_except(
        plaintext: &[u8],
        skip: Option<&BTreeSet<String>>,
    ) -> CacheDecode {
        let Some((&first, rest)) = plaintext.split_first() else {
            return CacheDecode::Malformed {
                error: "empty plaintext".into(),
            };
        };
        if first == LEGACY_BLAKE2B_FORMAT_BYTE {
            return CacheDecode::Rejected {
                reason: "pre-BLAKE3 path keys",
            };
        }
        if first != FORMAT_VERSION_BYTE {
            return CacheDecode::Malformed {
                error: format!("unrecognised filecache format byte 0x{first:02x}"),
            };
        }
        // Decode straight out of the zstd stream: the decompressed msgpack
        // (larger than the cache itself) is never materialized.
        let decoded = match skip {
            None => compress::decode_metadata_msgpack::<FileCache>(rest),
            Some(skip) => compress::decode_metadata_msgpack_seed(rest, CacheExcept { skip }),
        };
        match decoded {
            Ok((cache, raw_len)) => {
                let max_entries =
                    usize::try_from(raw_len).unwrap_or(usize::MAX) / Self::MIN_BYTES_PER_ENTRY;
                if cache.len() > max_entries {
                    return CacheDecode::Rejected {
                        reason: "entry count exceeds plausible ratio",
                    };
                }
                CacheDecode::Loaded(cache)
            }
            Err(e) => CacheDecode::Malformed {
                error: e.to_string(),
            },
        }
    }

    /// Return the local filesystem path for the cache file.
    pub(crate) fn cache_path(repo_id: &[u8], cache_dir_override: Option<&Path>) -> Option<PathBuf> {
        repo_cache_dir(repo_id, cache_dir_override).map(|d| d.join("filecache"))
    }

    /// Load the file cache from local disk. Returns an empty cache if the
    /// file doesn't exist or can't be read (backward-compatible).
    #[cfg(any(test, feature = "testing"))]
    pub fn load(
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> Self {
        Self::load_stamped(repo_id, crypto, cache_dir_override).0
    }

    /// The file cache from local disk (an empty cache if the file does not
    /// exist or cannot be read), with the stamp of the file as loaded (None:
    /// no file).
    /// The file is stat'ed **before** it is read: a replacement between the
    /// two makes the stamp older than the content, so the next save merges
    /// needlessly, never loses.
    pub(crate) fn load_stamped(
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> (Self, Option<FileCacheStamp>) {
        let Some(path) = Self::cache_path(repo_id, cache_dir_override) else {
            return (Self::new(), None);
        };
        let stamp = FileCacheStamp::of(&path);
        let Some(plaintext) = Self::read_plaintext(&path, crypto) else {
            return (Self::new(), stamp);
        };
        (Self::decode_logged(&path, &plaintext), stamp)
    }

    /// The plaintext of the cache at `path` as another process saved it
    /// (still compressed), when it reads, decrypts and carries this binary's
    /// format byte; None (logged) otherwise. A merged save checks this
    /// before it drops anything, so a file it cannot merge (another
    /// binary's format, garbage) leaves this process's copy whole.
    pub(crate) fn read_mergeable(path: &Path, crypto: &dyn CryptoEngine) -> Option<Vec<u8>> {
        let plaintext = Self::read_plaintext(path, crypto)?;
        match plaintext.first() {
            Some(&FORMAT_VERSION_BYTE) => Some(plaintext),
            first => {
                warn!(
                    path = %path.display(),
                    format_byte = ?first,
                    "file cache on disk has another format; not merged"
                );
                None
            }
        }
    }

    /// The plaintext [`Self::read_mergeable`] returned for `path`, decoded
    /// without the sections named in `skip` (never built: the caller is about
    /// to replace them). Empty when the decode fails.
    pub(crate) fn decode_except(path: &Path, plaintext: &[u8], skip: &BTreeSet<String>) -> Self {
        match Self::decode_from_plaintext_outcome_except(plaintext, Some(skip)) {
            CacheDecode::Loaded(cache) => cache,
            CacheDecode::Rejected { reason } => {
                info!(path = %path.display(), reason, "file cache on disk rejected; not merged");
                Self::new()
            }
            CacheDecode::Malformed { error } => {
                warn!(path = %path.display(), error, "file cache on disk cannot be decoded; not merged");
                Self::new()
            }
        }
    }

    /// The decrypted plaintext of the cache file; None (logged) when it is
    /// absent or does not decrypt.
    fn read_plaintext(path: &Path, crypto: &dyn CryptoEngine) -> Option<Vec<u8>> {
        let data = match std::fs::read(path) {
            Ok(d) => d,
            Err(_) => {
                debug!(path = %path.display(), "file cache: no cache file on disk, starting fresh");
                return None;
            }
        };
        match unpack_object_expect_with_context(&data, ObjectType::FileCache, b"filecache", crypto)
        {
            Ok(pt) => Some(pt),
            Err(e) => {
                warn!(path = %path.display(), error = %e, "file cache: failed to decrypt (stale or corrupt cache file?), starting fresh");
                None
            }
        }
    }

    /// Decode `plaintext` read from `path`, logging the outcome as
    /// [`Self::load_stamped`] does.
    fn decode_logged(path: &Path, plaintext: &[u8]) -> Self {
        match Self::decode_from_plaintext_outcome(plaintext) {
            CacheDecode::Loaded(cache) => {
                let total_entries = cache.len();
                info!(
                    sections = cache.sections.len(),
                    entries = total_entries,
                    "file cache loaded from disk"
                );
                for (key, section) in &cache.sections {
                    info!(
                        key,
                        anchor = %hex::encode(&section.anchor_snapshot_id.as_bytes()[..8]),
                        entries = section.len(),
                        "file cache section"
                    );
                }
                cache
            }
            CacheDecode::Rejected { reason } => {
                info!(
                    path = %path.display(),
                    plaintext_bytes = plaintext.len(),
                    reason,
                    "file cache rejected, starting fresh"
                );
                Self::new()
            }
            CacheDecode::Malformed { error } => {
                warn!(
                    path = %path.display(),
                    plaintext_bytes = plaintext.len(),
                    error,
                    "file cache: failed to deserialize (corrupt or legacy format?), starting fresh"
                );
                Self::new()
            }
        }
    }

    /// Save the file cache to local disk.
    pub fn save(
        &self,
        repo_id: &[u8],
        crypto: &dyn CryptoEngine,
        cache_dir_override: Option<&Path>,
    ) -> Result<()> {
        let Some(path) = Self::cache_path(repo_id, cache_dir_override) else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let estimated = self.len().saturating_mul(120);
        let packed = pack_object_streaming_with_context(
            ObjectType::FileCache,
            b"filecache",
            estimated,
            crypto,
            |buf| {
                buf.push(FORMAT_VERSION_BYTE);
                compress::compress_stream_zstd(buf, FILE_CACHE_ZSTD_LEVEL, |encoder| {
                    rmp_serde::encode::write(encoder, self)?;
                    Ok(())
                })
            },
        )?;
        debug!(
            entries = self.len(),
            sections = self.sections.len(),
            estimated_bytes = estimated,
            actual_bytes = packed.len(),
            "file cache serialized"
        );
        atomic_write(&path, &packed)?;
        Ok(())
    }
}
