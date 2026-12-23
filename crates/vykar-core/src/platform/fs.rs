// libc fchmod/fchown/chown/lchown/geteuid for file mode and ownership writes;
// SAFETY documented per block.
#![allow(unsafe_code)]

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::{File, FileType, Metadata, OpenOptions};
use std::io;
use std::path::Path;

#[derive(Debug, Clone, Copy)]
pub struct MetadataSummary {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub device: u64,
    pub inode: u64,
    /// Hard-link count. `1` on Windows and the non-unix fallback (where vykar
    /// treats every file as unlinked). Used by the backup walker to decide
    /// whether a regular file participates in a hard-link group.
    pub nlink: u64,
    pub size: u64,
    /// macOS-only: file is a FileProvider dataless placeholder (iCloud Drive,
    /// Dropbox, OneDrive, etc.). `read()` would trigger asynchronous hydration
    /// and metadata churn, so the backup walker skips or reuses-from-parent
    /// instead. Always `false` on non-macOS platforms.
    pub is_dataless: bool,
}

/// The raw OS bytes of a path when it is **not** valid UTF-8 (Unix only), else
/// `None`. The single home for the "non-UTF8 `Path` → byte shadow" extraction
/// shared by the backup walker (relative paths and symlink targets); the
/// `cfg(unix)` split lives here once rather than being copied per call site.
#[cfg(unix)]
pub(crate) fn non_utf8_bytes(path: &Path) -> Option<Vec<u8>> {
    use std::os::unix::ffi::OsStrExt;
    if path.to_str().is_some() {
        return None;
    }
    Some(path.as_os_str().as_bytes().to_vec())
}

#[cfg(not(unix))]
pub(crate) fn non_utf8_bytes(_path: &Path) -> Option<Vec<u8>> {
    None
}

/// `Path::starts_with` with a byte-level fast path on Unix.
///
/// The backup walk asks this once or more per file with the same few source
/// roots, and the component-wise comparison (both paths re-parsed into
/// `Components` each time) is measurable there. When `path`'s bytes start
/// with `base`'s bytes and the match ends on a separator boundary, every
/// component of `base` is also a component of `path` in the same position,
/// so the answer is `true`; anything else (including `/a/b` vs `/a/bc`, or a
/// `base` with a trailing separator that `path` lacks) is decided by the std
/// comparison. Non-Unix platforms always use the std comparison, keeping
/// their prefix/verbatim-path semantics untouched.
#[inline]
pub(crate) fn path_starts_with(path: &Path, base: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let (p, b) = (path.as_os_str().as_bytes(), base.as_os_str().as_bytes());
        if let Some(rest) = p.strip_prefix(b)
            && (rest.is_empty() || rest.first() == Some(&b'/') || b.last() == Some(&b'/'))
        {
            return true;
        }
    }
    path.starts_with(base)
}

/// `Path::strip_prefix` with a byte-level fast path on Unix.
///
/// Same idea as [`path_starts_with`]. The fast path only answers when the
/// result is unambiguous: the remainder after the separator boundary is
/// returned verbatim, which equals std's result unless it starts with a `.`
/// component or ends in a separator / `.` component (std trims those); those
/// rare shapes, and every non-match, go to `Path::strip_prefix`.
///
/// Unlike std, the remainder under a non-empty `base` is never rooted: std
/// yields `\dir` for `\\?\UNC\server\share\dir` under the share root, which is
/// what a mapped network drive canonicalizes to (rust-lang/rust#155183).
#[inline]
pub(crate) fn strip_path_prefix<'a>(path: &'a Path, base: &Path) -> Option<&'a Path> {
    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let (p, b) = (path.as_os_str().as_bytes(), base.as_os_str().as_bytes());
        // An empty `base` keeps a leading root (`"/a"` minus `""` is `"/a"`),
        // so it is left to std.
        if let (false, Some(mut rest)) = (b.is_empty(), p.strip_prefix(b))
            && (rest.is_empty() || rest.first() == Some(&b'/') || b.last() == Some(&b'/'))
        {
            while let Some(r) = rest.strip_prefix(b"/") {
                rest = r;
            }
            let ambiguous = rest == b"."
                || rest.starts_with(b"./")
                || rest.ends_with(b"/")
                || rest.ends_with(b"/.");
            if !ambiguous {
                return Some(Path::new(OsStr::from_bytes(rest)));
            }
        }
    }
    let rel = path.strip_prefix(base).ok()?;
    if rel.has_root() && !base.as_os_str().is_empty() {
        return Some(
            rel.strip_prefix(std::path::MAIN_SEPARATOR_STR)
                .unwrap_or(rel),
        );
    }
    Some(rel)
}

/// Stat an open file descriptor and build a `MetadataSummary`.
pub fn fstat_summary(file: &std::fs::File) -> std::io::Result<MetadataSummary> {
    let meta = file.metadata()?;
    let ft = meta.file_type();
    Ok(summarize_metadata(&meta, &ft))
}

/// True iff both summaries identify the same file content & identity.
///
/// Used for walk-vs-open and pre-vs-post drift checks during backup.
/// Compares `size`, `mtime_ns`, `ctime_ns`, `device`, and `inode`. On
/// Windows `device`/`inode` are always `0` (see [`summarize_metadata`]),
/// so the rename-atop guard is effectively Unix-only.
///
/// `is_dataless` is intentionally **not** part of this check — drift
/// detection is orthogonal to the dataless classification, which is
/// resolved separately at walk time.
pub fn metadata_matches(a: &MetadataSummary, b: &MetadataSummary) -> bool {
    a.size == b.size
        && a.mtime_ns == b.mtime_ns
        && a.ctime_ns == b.ctime_ns
        && a.device == b.device
        && a.inode == b.inode
}

/// Combine a Unix `(seconds, nanoseconds)` timestamp into i64 nanoseconds
/// since the epoch, saturating at `i64::MIN` / `i64::MAX`.
///
/// i64 nanoseconds cover roughly 1677-09-21..2262-04-11. Filesystems such as
/// ext4, btrfs and XFS (bigtime) accept dates outside that range, and plain
/// i64 arithmetic would panic in builds with overflow checks and wrap in release.
#[cfg(unix)]
fn unix_timestamp_to_ns(secs: i64, nsec: i64) -> i64 {
    let nanos = i128::from(secs) * 1_000_000_000 + i128::from(nsec);
    nanos.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

pub fn summarize_metadata(metadata: &Metadata, file_type: &FileType) -> MetadataSummary {
    #[cfg(unix)]
    {
        let _ = file_type;
        use std::os::unix::fs::MetadataExt;

        let is_dataless = {
            #[cfg(target_os = "macos")]
            {
                use std::os::macos::fs::MetadataExt as MacExt;
                // SF_DATALESS (BSD): inode is a FileProvider placeholder
                // (iCloud Drive, Dropbox, OneDrive, etc.). Reading the file
                // would trigger asynchronous hydration via `fileproviderd`.
                const SF_DATALESS: u32 = 0x4000_0000;
                (MacExt::st_flags(metadata) & SF_DATALESS) != 0
            }
            #[cfg(not(target_os = "macos"))]
            {
                false
            }
        };

        MetadataSummary {
            mode: metadata.mode(),
            uid: metadata.uid(),
            gid: metadata.gid(),
            mtime_ns: unix_timestamp_to_ns(metadata.mtime(), metadata.mtime_nsec()),
            ctime_ns: unix_timestamp_to_ns(metadata.ctime(), metadata.ctime_nsec()),
            device: metadata.dev(),
            inode: metadata.ino(),
            nlink: metadata.nlink(),
            size: metadata.len(),
            is_dataless,
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;

        let readonly = metadata.permissions().readonly();
        let mode = if file_type.is_dir() {
            if readonly { 0o555 } else { 0o755 }
        } else if readonly {
            0o444
        } else {
            0o644
        };

        MetadataSummary {
            mode,
            uid: 0,
            gid: 0,
            mtime_ns: windows_filetime_to_unix_ns(metadata.last_write_time()),
            ctime_ns: windows_filetime_to_unix_ns(metadata.creation_time()),
            device: 0,
            inode: 0,
            nlink: 1,
            size: metadata.file_size(),
            is_dataless: false,
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        MetadataSummary {
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            device: 0,
            inode: 0,
            nlink: 1,
            size: metadata.len(),
            is_dataless: false,
        }
    }
}

pub fn apply_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
    }

    #[cfg(windows)]
    {
        let mut perms = std::fs::metadata(path)?.permissions();
        perms.set_readonly((mode & 0o200) == 0);
        std::fs::set_permissions(path, perms)
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        let _ = mode;
        Ok(())
    }
}

/// Apply file permissions via an open file descriptor (avoids path lookup).
pub fn apply_mode_fd(file: &std::fs::File, mode: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: fd is borrowed from the open `file` and remains valid for
        // this call; mode is a plain integer with no pointer dereference.
        let ret = unsafe { libc::fchmod(file.as_raw_fd(), mode as libc::mode_t) };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (file, mode);
        Ok(())
    }
}

/// Set file mtime via an open file descriptor (avoids path lookup). Atime is
/// left untouched.
#[cfg(any(unix, test))]
fn set_file_mtime_fd(file: &std::fs::File, secs: i64, nanos: u32) -> std::io::Result<()> {
    file.set_times(mtime_only(secs, nanos)?)
}

/// `FileTimes` carrying only the given mtime; std passes `UTIME_OMIT` (or a
/// null pointer on Windows) for the unset atime.
fn mtime_only(secs: i64, nanos: u32) -> std::io::Result<std::fs::FileTimes> {
    use std::time::{Duration, SystemTime};

    let base = if secs >= 0 {
        SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(secs as u64))
    } else {
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_secs(secs.unsigned_abs()))
    };
    let time = base
        .and_then(|t| t.checked_add(Duration::from_nanos(nanos.into())))
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "mtime out of range")
        })?;
    Ok(std::fs::FileTimes::new().set_modified(time))
}

pub fn create_symlink(link_target: &Path, target: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(link_target, target)
    }

    #[cfg(windows)]
    {
        let file_err = std::os::windows::fs::symlink_file(link_target, target).err();
        if file_err.is_none() {
            return Ok(());
        }

        match std::os::windows::fs::symlink_dir(link_target, target) {
            Ok(()) => Ok(()),
            Err(dir_err) => Err(std::io::Error::new(
                dir_err.kind(),
                format!(
                    "failed to create symlink as file ({}) and directory ({})",
                    file_err.expect("symlink_file failed before symlink_dir fallback"),
                    dir_err
                ),
            )),
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = link_target;
        let _ = target;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "symlink creation is not supported on this platform",
        ))
    }
}

/// Create a hard link at `link` pointing to the same inode as `original`.
/// Both paths must live on the same filesystem (the restore caller guarantees
/// this by linking inside its temp root). Returns `Unsupported` on platforms
/// without a hard-link API.
pub fn hard_link(original: &Path, link: &Path) -> std::io::Result<()> {
    #[cfg(any(unix, windows))]
    {
        std::fs::hard_link(original, link)
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = (original, link);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "hard links are not supported on this platform",
        ))
    }
}

/// Set a path's mtime, following symlinks. Atime is left untouched.
pub fn set_file_mtime(path: &Path, secs: i64, nanos: u32) -> std::io::Result<()> {
    std::fs::set_times(path, mtime_only(secs, nanos)?)
}

/// Set a symlink's own mtime without following it (`AT_SYMLINK_NOFOLLOW`).
/// No-op on non-Unix platforms.
pub fn set_symlink_mtime(path: &Path, secs: i64, nanos: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::set_times_nofollow(path, mtime_only(secs, nanos)?)
    }

    #[cfg(not(unix))]
    {
        let _ = (path, secs, nanos);
        Ok(())
    }
}

/// True iff the process's effective uid is 0 (root). The tar/restic-style gate
/// for whether restore should attempt to reassign ownership. Always `false` on
/// non-Unix platforms.
pub fn is_effective_root() -> bool {
    #[cfg(unix)]
    {
        // SAFETY: geteuid is always safe — it takes no arguments, reads no
        // memory, and cannot fail.
        unsafe { libc::geteuid() == 0 }
    }

    #[cfg(not(unix))]
    {
        false
    }
}

/// Reassign ownership of an open file via `fchown` (no path lookup, no symlink
/// follow concern). No-op on non-Unix.
pub fn chown_fd(file: &std::fs::File, uid: u32, gid: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: fd is borrowed from the open `file` and valid for the call;
        // uid/gid are plain integers.
        let ret = unsafe { libc::fchown(file.as_raw_fd(), uid as libc::uid_t, gid as libc::gid_t) };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (file, uid, gid);
        Ok(())
    }
}

/// Reassign ownership of a path via `chown` (follows symlinks). Used for
/// directories, where no fd is held. No-op on non-Unix.
pub fn chown_path(path: &Path, uid: u32, gid: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains null")
        })?;
        // SAFETY: `c_path` is a valid NUL-terminated CString owned in this
        // scope; uid/gid are plain integers.
        let ret = unsafe { libc::chown(c_path.as_ptr(), uid as libc::uid_t, gid as libc::gid_t) };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (path, uid, gid);
        Ok(())
    }
}

/// Reassign ownership of a symlink itself via `lchown` (no follow). No-op on
/// non-Unix.
pub fn lchown_path(path: &Path, uid: u32, gid: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains null")
        })?;
        // SAFETY: `c_path` is a valid NUL-terminated CString owned in this
        // scope; uid/gid are plain integers.
        let ret = unsafe { libc::lchown(c_path.as_ptr(), uid as libc::uid_t, gid as libc::gid_t) };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (path, uid, gid);
        Ok(())
    }
}

pub fn xattrs_supported() -> bool {
    cfg!(unix)
}

// ---- Byte paths and separators -------------------------------------------

/// The bytes of an OS string where paths are byte strings (Unix); `None`
/// elsewhere, where vykar records no raw (byte-faithful) names.
#[inline]
pub(crate) fn os_str_bytes(s: &OsStr) -> Option<&[u8]> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Some(s.as_bytes())
    }
    #[cfg(not(unix))]
    {
        let _ = s;
        None
    }
}

/// A path from raw name bytes (Unix); `None` elsewhere.
#[inline]
pub(crate) fn path_from_bytes(b: &[u8]) -> Option<&Path> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Some(Path::new(OsStr::from_bytes(b)))
    }
    #[cfg(not(unix))]
    {
        let _ = b;
        None
    }
}

/// Whether snapshots can carry, and restore can write, byte-faithful
/// non-UTF-8 names (`ItemRawNames`). Unix only.
pub(crate) fn raw_names_supported() -> bool {
    cfg!(unix)
}

/// Whether `\` is an ordinary byte in a path component (Unix). Elsewhere it
/// is a separator, and globset normalizes it in candidate paths.
pub(crate) fn backslash_is_literal() -> bool {
    cfg!(unix)
}

/// Normalize a relative path to always use `/` as the separator.
///
/// On Windows, `Path::to_string_lossy()` produces backslash-separated paths,
/// but the repository format uses `/` exclusively. This function is a no-op
/// on Unix (the compiler elides it), but always compiled so it can be tested
/// on any platform.
#[inline]
pub(crate) fn normalize_rel_path(path: String) -> String {
    if cfg!(windows) {
        path.replace('\\', "/")
    } else {
        path
    }
}

/// An absolute, lexically clean path as a rootless `/`-separated string with
/// no leading or trailing `/`: Unix drops the root `/`; Windows strips a
/// verbatim `\\?\` prefix (dunce), turns `\` into `/`, drops the drive
/// colon and a UNC `//`. May be empty (the caller falls back to a basename).
pub(crate) fn rootless_slash_path(abs_clean: &Path) -> String {
    #[cfg(unix)]
    {
        let s = abs_clean.to_string_lossy();
        s.trim_prefix('/').trim_end_matches('/').to_string()
    }
    #[cfg(windows)]
    {
        // dunce::simplified strips the \\?\ verbatim prefix if present.
        let simplified = dunce::simplified(abs_clean);
        let s = simplified.to_string_lossy().replace('\\', "/");
        // Drive letter: "C:/Users/..." → "C/Users/..."
        // UNC root:    "//server/share/..." → "server/share/..."
        let s = s.replacen(':', "", 1);
        s.trim_start_matches('/').trim_end_matches('/').to_string()
    }
}

// ---- Walk ---------------------------------------------------------------

/// Inode number of a directory entry from `readdir` (Unix); 0 elsewhere.
#[cfg(unix)]
#[inline]
pub(crate) fn dir_entry_inode(entry: &std::fs::DirEntry) -> u64 {
    use std::os::unix::fs::DirEntryExt;
    entry.ino()
}

#[cfg(not(unix))]
#[inline]
pub(crate) fn dir_entry_inode(_entry: &std::fs::DirEntry) -> u64 {
    0
}

/// Returns true if inode-sorted stat reduces disk seeks on this filesystem.
/// Only beneficial on Linux ext4/xfs/reiserfs; returns false on all other platforms.
#[cfg(target_os = "linux")]
pub(crate) fn inode_sort_beneficial(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    /// Filesystem magic numbers from linux/magic.h where inode order
    /// correlates with on-disk position.
    ///
    /// The type of `statfs.f_type` differs between glibc (`__fsword_t`, i64) and
    /// musl (`c_ulong`, u64). We compare via `as u64` to work on both.
    const EXT_SUPER_MAGIC: u64 = 0xEF53; // ext2/3/4
    const XFS_SUPER_MAGIC: u64 = 0x5846_5342; // "XFSB"
    const REISERFS_SUPER_MAGIC: u64 = 0x5265_4973;

    let c_path = match std::ffi::CString::new(path.as_os_str().as_bytes()) {
        Ok(p) => p,
        Err(_) => {
            tracing::debug!(path = %path.display(), "statfs skipped: path contains null byte");
            return false;
        }
    };
    // SAFETY: `libc::statfs` is a C plain-old-data struct of integer fields;
    // an all-zero bit pattern is a valid (if uninitialized) instance and
    // statfs(2) overwrites every field on success.
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated CString owned in this scope;
    // `&mut buf` is a unique exclusive reference to a properly-aligned statfs
    // for the kernel to populate.
    let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut buf) };
    if rc != 0 {
        tracing::debug!(path = %path.display(), "statfs failed, disabling inode sort");
        return false;
    }
    matches!(
        buf.f_type as u64,
        EXT_SUPER_MAGIC | XFS_SUPER_MAGIC | REISERFS_SUPER_MAGIC
    )
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn inode_sort_beneficial(_path: &Path) -> bool {
    false
}

/// Map a non-directory/file/symlink file type to a human-readable label for
/// the warn-only skip message. On unix, distinguishes socket / FIFO / block
/// device / character device via `FileTypeExt`; everything else (and all
/// non-unix entries, where this branch is effectively unreachable) falls back
/// to a generic label.
#[cfg(unix)]
pub(crate) fn unsupported_file_type_label(file_type: std::fs::FileType) -> &'static str {
    use std::os::unix::fs::FileTypeExt;
    if file_type.is_socket() {
        "socket"
    } else if file_type.is_fifo() {
        "FIFO"
    } else if file_type.is_block_device() {
        "block device"
    } else if file_type.is_char_device() {
        "character device"
    } else {
        "unsupported file type"
    }
}

#[cfg(not(unix))]
pub(crate) fn unsupported_file_type_label(_file_type: std::fs::FileType) -> &'static str {
    "unsupported file type"
}

/// Whether `MetadataSummary::device` carries real device IDs, which
/// `one_file_system` compares. Unix only (0 on Windows, see `summarize_metadata`).
pub(crate) fn device_ids_supported() -> bool {
    cfg!(unix)
}

// ---- Extended attributes (the `xattr` crate; none exist off Unix) --------

/// Names of `path`'s extended attributes (`xattr::list`). Off Unix: none.
fn xattr_list(path: &Path) -> io::Result<impl Iterator<Item = OsString>> {
    #[cfg(unix)]
    {
        ::xattr::list(path)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(std::iter::empty::<OsString>())
    }
}

/// One attribute's value (`xattr::get`). Off Unix: `Ok(None)`.
fn xattr_get(path: &Path, name: &OsStr) -> io::Result<Option<Vec<u8>>> {
    #[cfg(unix)]
    {
        ::xattr::get(path, name)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, name);
        Ok(None)
    }
}

/// A problem [`read_xattrs`] hit and stepped over; each caller reports it in
/// its own way.
pub(crate) enum XattrIssue<'a> {
    /// Listing the names failed; the read gives up and returns `None`.
    List(io::Error),
    /// A name that is not UTF-8; that attribute is skipped.
    NonUtf8Name(&'a OsStr),
    /// Reading one attribute's value failed; that attribute is skipped.
    Get { name: &'a str, error: io::Error },
}

/// All of `path`'s extended attributes whose names are UTF-8, as the map
/// `Item::xattrs` stores. Every failure goes to `on_issue` and is stepped
/// over: a list error ends the read, a non-UTF8 name or a failed value read
/// skips that attribute, and an attribute gone between list and get
/// (`Ok(None)`) is skipped silently. `None` when nothing was read, including
/// off Unix.
pub(crate) fn read_xattrs(
    path: &Path,
    mut on_issue: impl FnMut(XattrIssue<'_>),
) -> Option<HashMap<String, Vec<u8>>> {
    let names = match xattr_list(path) {
        Ok(names) => names,
        Err(e) => {
            on_issue(XattrIssue::List(e));
            return None;
        }
    };
    let mut attrs = HashMap::new();
    for name in names {
        let Some(key) = name.to_str() else {
            on_issue(XattrIssue::NonUtf8Name(&name));
            continue;
        };
        match xattr_get(path, &name) {
            Ok(Some(value)) => {
                attrs.insert(key.to_string(), value);
            }
            Ok(None) => {}
            Err(error) => on_issue(XattrIssue::Get { name: key, error }),
        }
    }
    (!attrs.is_empty()).then_some(attrs)
}

/// Set one attribute (`xattr::set`). Off Unix: a no-op `Ok(())`.
pub(crate) fn xattr_set(path: &Path, name: &str, value: &[u8]) -> io::Result<()> {
    #[cfg(unix)]
    {
        ::xattr::set(path, name, value)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, name, value);
        Ok(())
    }
}

/// Set one attribute on an open file (`xattr::FileExt::set_xattr`:
/// `fsetxattr` on Linux and macOS, `extattr_set_fd` on FreeBSD and NetBSD).
/// The fd's access mode does not matter, so a write-only fd works. Off Unix:
/// a no-op `Ok(())`.
pub(crate) fn xattr_set_fd(file: &File, name: &str, value: &[u8]) -> io::Result<()> {
    #[cfg(unix)]
    {
        ::xattr::FileExt::set_xattr(file, name, value)
    }
    #[cfg(not(unix))]
    {
        let _ = (file, name, value);
        Ok(())
    }
}

// ---- Backup reads -------------------------------------------------------

/// Open a backup source file for reading. On Linux, with `O_NOATIME` when
/// the kernel allows it (the caller owns the file or is root), so reading
/// the source does not turn into an inode write per file. Elsewhere, or when
/// the flag is refused (`EPERM`: root without `CAP_FOWNER`, an ownership
/// change since the walk), a plain open. `owner_uid` is the walk-time owner;
/// it only decides whether the flag is worth trying, saving a failed
/// `openat` per file the caller does not own.
pub(crate) fn open_backup_source(path: &Path, owner_uid: u32) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: geteuid takes no arguments, reads no memory and cannot fail.
        let euid = unsafe { libc::geteuid() };
        if euid == 0 || euid == owner_uid {
            use std::os::unix::fs::OpenOptionsExt;
            let first = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOATIME)
                .open(path);
            return retry_without_noatime(first, || File::open(path));
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = owner_uid;
    File::open(path)
}

/// Fall back to `plain` when the `O_NOATIME` attempt was refused with
/// `EPERM`; any other outcome stands.
#[cfg(target_os = "linux")]
fn retry_without_noatime(
    first: io::Result<File>,
    plain: impl FnOnce() -> io::Result<File>,
) -> io::Result<File> {
    match first {
        Err(e) if e.raw_os_error() == Some(libc::EPERM) => plain(),
        other => other,
    }
}

// ---- Restore writes -----------------------------------------------------

/// Refuse to follow a symlink at the final component when opening
/// (`O_NOFOLLOW`; the open fails `ELOOP`). No-op off Unix. Sets, not ORs,
/// the custom flags, as the callers did.
#[inline]
pub(crate) fn set_nofollow(opts: &mut OpenOptions) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(not(unix))]
    {
        let _ = opts;
    }
}

/// Write all of `buf` at `offset`: `pwrite` (`FileExt::write_all_at`) on
/// Unix; seek then `write_all` elsewhere (moves the file cursor).
#[inline]
pub(crate) fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = file;
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(buf)
    }
}

/// Apply `mode` to an open regular file: via its fd on Unix (no path lookup,
/// never follows the leaf), via `path` elsewhere (`apply_mode_fd` is a no-op there).
pub(crate) fn apply_mode_open(file: &File, path: &Path, mode: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        let _ = path;
        apply_mode_fd(file, mode)
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        apply_mode(path, mode)
    }
}

/// Set an open regular file's mtime: via its fd on Unix, via `path` elsewhere.
pub(crate) fn set_mtime_open(file: &File, path: &Path, secs: i64, nanos: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        let _ = path;
        set_file_mtime_fd(file, secs, nanos)
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        set_file_mtime(path, secs, nanos)
    }
}

/// Full `st_mode` (file-type bits included) of `path` without following a
/// symlink (Unix); `None` if the lstat fails, and always `None` elsewhere
/// (no syscall).
pub(crate) fn lstat_mode(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path).ok().map(|m| m.mode())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Grant the owner rwx on a directory about to be cleared (Unix
/// `chmod 0o700`). No-op elsewhere: a Windows `apply_mode` would clear the
/// read-only flag, which the old code never did.
pub(crate) fn grant_owner_rwx(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        apply_mode(dir, 0o700)
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// A directory symlink or junction (Windows `FileTypeExt::is_symlink_dir`),
/// which must be removed with `remove_dir`. Always `false` elsewhere, where a
/// symlink of any kind is removed with `remove_file`.
pub(crate) fn is_symlink_dir(file_type: FileType) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        file_type.is_symlink_dir()
    }
    #[cfg(not(windows))]
    {
        let _ = file_type;
        false
    }
}

/// Atomic write via temp file + fsync + rename. On error the temp file is
/// cleaned up automatically (NamedTempFile drops on panic/early return).
pub(crate) fn atomic_write(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let dir = path.parent().unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(data)?;
    vykar_common::fs::fdatasync_file(tmp.as_file())?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    #[test]
    fn open_backup_source_reads_owned_and_foreign_files() {
        use std::io::Read;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, b"payload").unwrap();
        let owner = summarize_metadata(
            &std::fs::metadata(&path).unwrap(),
            &std::fs::metadata(&path).unwrap().file_type(),
        )
        .uid;
        // The walk-time owner (flag tried) and some other uid (plain open
        // unless root).
        for uid in [owner, owner.wrapping_add(1)] {
            let mut buf = Vec::new();
            open_backup_source(&path, uid)
                .unwrap()
                .read_to_end(&mut buf)
                .unwrap();
            assert_eq!(buf, b"payload");
        }
        let err = open_backup_source(&dir.path().join("missing"), owner).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    /// The attribute lands on the open file, not on whatever the path names
    /// now: the file is renamed away after the open. Skipped where the
    /// filesystem refuses `user.*` attributes.
    #[cfg(unix)]
    #[test]
    fn xattr_set_fd_writes_to_the_open_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, b"x").unwrap();
        if ::xattr::set(&path, "user.vykar.probe", b"1").is_err() {
            return;
        }
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        let moved = dir.path().join("moved");
        std::fs::rename(&path, &moved).unwrap();
        std::fs::write(&path, b"decoy").unwrap();

        xattr_set_fd(&file, "user.vykar.test", b"v").unwrap();

        assert_eq!(
            ::xattr::get(&moved, "user.vykar.test").unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(::xattr::get(&path, "user.vykar.test").unwrap(), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retry_without_noatime_only_on_eperm() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, b"x").unwrap();

        // EPERM: falls back to the plain open.
        let r = retry_without_noatime(Err(io::Error::from_raw_os_error(libc::EPERM)), || {
            File::open(&path)
        });
        assert!(r.is_ok());

        // Any other error stands; the plain open is not tried.
        let r = retry_without_noatime(Err(io::Error::from_raw_os_error(libc::ENOENT)), || {
            panic!("must not retry")
        });
        assert_eq!(r.unwrap_err().raw_os_error(), Some(libc::ENOENT));

        // Success passes through.
        let r = retry_without_noatime(File::open(&path), || panic!("must not retry"));
        assert!(r.is_ok());
    }

    /// The fast paths must agree with std on every shape, including roots that
    /// are byte prefixes of each other, `/`, trailing separators, `.`/`..`
    /// components, doubled separators and relative paths.
    #[test]
    fn path_prefix_helpers_match_std() {
        let samples = [
            "",
            "/",
            "//",
            "/a",
            "/a/",
            "/a//",
            "/a/b",
            "/a/b/",
            "/a/bc",
            "/a/bc/d",
            "/a/b/c",
            "/a/b//c",
            "/a/b/c/",
            "/a/b/c/.",
            "/a/b/./c",
            "/a/b/.",
            "/a/b/..",
            "/a/b/../c",
            "/a/b/.c",
            "/a/b.",
            "/a/b./c",
            "/a/./b",
            "/a/./b/c",
            "/a//b/c",
            "/a/b/c/d/e.txt",
            ".",
            "./",
            "./a",
            "a",
            "a/",
            "a/b",
            "ab",
            "..",
            "../a",
            "/a/b/c//",
        ];
        for p in samples {
            for b in samples {
                let (pp, bp) = (Path::new(p), Path::new(b));
                assert_eq!(
                    path_starts_with(pp, bp),
                    pp.starts_with(bp),
                    "starts_with({p:?}, {b:?})"
                );
                assert_eq!(
                    strip_path_prefix(pp, bp),
                    pp.strip_prefix(bp).ok(),
                    "strip_prefix({p:?}, {b:?})"
                );
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn strip_path_prefix_is_relative_under_share_and_drive_roots() {
        for (path, base, want) in [
            (r"\\?\UNC\srv\share\f.txt", r"\\?\UNC\srv\share", "f.txt"),
            (
                r"\\?\UNC\srv\share\d\f.txt",
                r"\\?\UNC\srv\share",
                r"d\f.txt",
            ),
            (
                r"\\?\UNC\srv\share\d\f.txt",
                r"\\?\UNC\srv\share\",
                r"d\f.txt",
            ),
            (
                r"\\?\UNC\srv\share\d\f.txt",
                r"\\?\UNC\srv\share\d",
                "f.txt",
            ),
            (r"\\srv\share\d\f.txt", r"\\srv\share", r"d\f.txt"),
            (r"\\?\O:\d\f.txt", r"\\?\O:\", r"d\f.txt"),
            (r"O:\f.txt", r"O:\", "f.txt"),
        ] {
            let rel = strip_path_prefix(Path::new(path), Path::new(base)).unwrap();
            assert_eq!(rel.to_str(), Some(want), "{path} under {base}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn path_prefix_helpers_handle_non_utf8() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let base = Path::new(OsStr::from_bytes(b"/src/\x80dir"));
        let child = Path::new(OsStr::from_bytes(b"/src/\x80dir/f\xff.txt"));
        let sibling = Path::new(OsStr::from_bytes(b"/src/\x80dirx/f"));
        assert!(path_starts_with(child, base));
        assert!(!path_starts_with(sibling, base));
        assert_eq!(
            strip_path_prefix(child, base),
            Some(Path::new(OsStr::from_bytes(b"f\xff.txt")))
        );
        assert_eq!(strip_path_prefix(sibling, base), None);
    }

    #[test]
    fn set_file_mtime_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.txt");
        std::fs::write(&path, b"hello").unwrap();

        let target_secs: i64 = 1_700_000_000;
        set_file_mtime(&path, target_secs, 0).unwrap();

        let meta = std::fs::metadata(&path).unwrap();
        let mtime = meta.modified().unwrap();
        let since_epoch = mtime.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        let diff = (since_epoch.as_secs() as i64 - target_secs).unsigned_abs();
        assert!(diff <= 1, "mtime off by {diff} seconds");
    }

    #[test]
    fn set_file_mtime_on_readonly_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("readonly.txt");
        std::fs::write(&path, b"data").unwrap();

        // Make file read-only
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&path, perms).unwrap();

        let target_secs: i64 = 1_600_000_000;
        // Path-based on Unix; std opens with FILE_WRITE_ATTRIBUTES on Windows.
        // Both succeed on read-only files.
        set_file_mtime(&path, target_secs, 0).unwrap();

        let meta = std::fs::metadata(&path).unwrap();
        let mtime = meta.modified().unwrap();
        let since_epoch = mtime.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        let diff = (since_epoch.as_secs() as i64 - target_secs).unsigned_abs();
        assert!(diff <= 1, "mtime off by {diff} seconds");
    }

    #[test]
    fn apply_mode_fd_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode_fd.txt");
        std::fs::write(&path, b"data").unwrap();

        let file = std::fs::File::open(&path).unwrap();
        apply_mode_fd(&file, 0o755).unwrap();
        drop(file);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o755);
        }
    }

    #[test]
    fn apply_mode_fd_readonly_transition() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ro_fd.txt");
        std::fs::write(&path, b"data").unwrap();

        // Set read-only via path-based first
        apply_mode(&path, 0o444).unwrap();

        // Now use fd-based to set it back to read-write
        let file = std::fs::File::open(&path).unwrap();
        apply_mode_fd(&file, 0o644).unwrap();
        drop(file);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o644);
        }
    }

    #[test]
    fn set_file_mtime_fd_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mtime_fd.txt");
        std::fs::write(&path, b"data").unwrap();

        // Windows needs FILE_WRITE_ATTRIBUTES, so open with write access.
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let target_secs: i64 = 1_700_000_000;
        set_file_mtime_fd(&file, target_secs, 0).unwrap();
        drop(file);

        let meta = std::fs::metadata(&path).unwrap();
        let mtime = meta.modified().unwrap();
        let since_epoch = mtime.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        let diff = (since_epoch.as_secs() as i64 - target_secs).unsigned_abs();
        assert!(diff <= 1, "mtime off by {diff} seconds");
    }

    #[cfg(unix)]
    #[test]
    fn set_symlink_mtime_does_not_follow() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.txt");
        let link = dir.path().join("link");
        std::fs::write(&target, b"data").unwrap();
        set_file_mtime(&target, 1_600_000_000, 0).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        set_symlink_mtime(&link, 1_700_000_000, 0).unwrap();

        let secs = |m: std::fs::Metadata| {
            m.modified()
                .unwrap()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs()
        };
        assert_eq!(
            secs(std::fs::symlink_metadata(&link).unwrap()),
            1_700_000_000
        );
        assert_eq!(secs(std::fs::metadata(&target).unwrap()), 1_600_000_000);
    }

    /// `metadata_matches` must catch mutations in every guarded field.
    /// Mutating any one of size / mtime_ns / ctime_ns / device / inode
    /// should return false; the baseline should return true.
    #[test]
    fn metadata_matches_covers_all_fields() {
        let base = MetadataSummary {
            mode: 0o644,
            uid: 100,
            gid: 100,
            mtime_ns: 111,
            ctime_ns: 222,
            device: 333,
            inode: 444,
            nlink: 1,
            size: 555,
            is_dataless: false,
        };
        assert!(metadata_matches(&base, &base));

        let mut m = base;
        m.size = 1;
        assert!(!metadata_matches(&base, &m));

        let mut m = base;
        m.mtime_ns += 1;
        assert!(!metadata_matches(&base, &m));

        let mut m = base;
        m.ctime_ns += 1;
        assert!(!metadata_matches(&base, &m));

        let mut m = base;
        m.device = 0;
        assert!(!metadata_matches(&base, &m));

        let mut m = base;
        m.inode = 0;
        assert!(!metadata_matches(&base, &m));

        // Changing mode/uid/gid alone does NOT count as a content-identity
        // change — by design, only size/mtime/ctime/device/inode are
        // content-identity fields.
        let mut m = base;
        m.mode = 0o777;
        m.uid = 1;
        m.gid = 1;
        assert!(metadata_matches(&base, &m));

        // Flipping is_dataless does NOT break content identity — drift
        // detection is orthogonal to dataless classification.
        let mut m = base;
        m.is_dataless = true;
        assert!(metadata_matches(&base, &m));
    }

    /// Non-dataless metadata produces `is_dataless: false` on every platform.
    /// (Cannot fake `SF_DATALESS` cheaply in a unit test; manual macOS
    /// verification covers the positive case.)
    #[test]
    fn summarize_metadata_marks_normal_files_not_dataless() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plain.txt");
        std::fs::write(&path, b"hello").unwrap();
        let meta = std::fs::metadata(&path).unwrap();
        let ft = meta.file_type();
        let summary = summarize_metadata(&meta, &ft);
        assert!(!summary.is_dataless);
    }

    #[cfg(unix)]
    #[test]
    fn unix_timestamp_to_ns_saturates_out_of_range() {
        // Just past 2262-04-11: overflowed the old i64 expression.
        assert_eq!(
            unix_timestamp_to_ns(i64::MAX / 1_000_000_000 + 1, 0),
            i64::MAX
        );
        // 2300-01-01T00:00:00Z.
        assert_eq!(unix_timestamp_to_ns(10_413_792_000, 0), i64::MAX);
        // Exact upper boundary.
        assert_eq!(unix_timestamp_to_ns(9_223_372_036, 854_775_807), i64::MAX);
        assert_eq!(
            unix_timestamp_to_ns(9_223_372_036, 854_775_806),
            i64::MAX - 1
        );
        // Low side and extremes.
        assert_eq!(
            unix_timestamp_to_ns(i64::MIN / 1_000_000_000 - 1, 0),
            i64::MIN
        );
        assert_eq!(unix_timestamp_to_ns(i64::MAX, 999_999_999), i64::MAX);
        assert_eq!(unix_timestamp_to_ns(i64::MIN, 0), i64::MIN);
    }

    #[cfg(unix)]
    #[test]
    fn unix_timestamp_to_ns_in_range_is_exact() {
        assert_eq!(unix_timestamp_to_ns(-1, 500_000_000), -500_000_000);
        assert_eq!(unix_timestamp_to_ns(0, 0), 0);
        assert_eq!(
            unix_timestamp_to_ns(1_700_000_000, 123),
            1_700_000_000_000_000_123
        );
        assert_eq!(unix_timestamp_to_ns(-1, 0), -1_000_000_000);
    }

    #[test]
    fn set_file_mtime_negative_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.txt");
        std::fs::write(&path, b"ancient").unwrap();

        // 1969-12-31T23:59:59 UTC — one second before the Unix epoch.
        let target_secs: i64 = -1;
        // Should not panic on any platform.
        let result = set_file_mtime(&path, target_secs, 0);
        // Unix handles negative timestamps natively. Windows SystemTime can
        // represent pre-epoch times, so this should succeed on both.
        assert!(result.is_ok(), "pre-epoch mtime failed: {result:?}");
    }
    #[cfg(unix)]
    #[test]
    fn os_str_bytes_and_path_from_bytes_roundtrip() {
        let bytes: &[u8] = b"a\xffb";
        let path = path_from_bytes(bytes).unwrap();
        assert_eq!(os_str_bytes(path.as_os_str()), Some(bytes));
    }

    #[cfg(not(unix))]
    #[test]
    fn os_str_bytes_and_path_from_bytes_roundtrip() {
        assert!(path_from_bytes(b"ab").is_none());
        assert!(os_str_bytes(OsStr::new("ab")).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn set_nofollow_refuses_symlink_leaf() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        let link = dir.path().join("link");
        std::fs::write(&target, b"keep").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let mut opts = OpenOptions::new();
        opts.write(true);
        set_nofollow(&mut opts);
        let err = opts.open(&link).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ELOOP));
        assert_eq!(std::fs::read(&target).unwrap(), b"keep");
        opts.open(&target).unwrap();
    }

    #[test]
    fn write_all_at_writes_at_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, [0u8; 8]).unwrap();
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        write_all_at(&f, b"ab", 3).unwrap();
        write_all_at(&f, b"z", 0).unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            [b'z', 0, 0, b'a', b'b', 0, 0, 0]
        );
    }

    #[cfg(unix)]
    #[test]
    fn lstat_mode_reads_mode_and_not_symlink_target() {
        use std::os::unix::fs::PermissionsExt;
        // POSIX file-type bits; `libc::S_IF*` are `u16` on macOS, `u32` on Linux.
        const S_IFMT: u32 = 0o170_000;
        const S_IFREG: u32 = 0o100_000;
        const S_IFLNK: u32 = 0o120_000;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, b"x").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        let m = lstat_mode(&path).unwrap();
        assert_eq!(m & 0o7777, 0o640);
        assert_eq!(m & S_IFMT, S_IFREG);

        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        let m = lstat_mode(&link).unwrap();
        assert_eq!(m & S_IFMT, S_IFLNK);

        assert!(lstat_mode(&dir.path().join("missing")).is_none());
    }

    #[cfg(not(unix))]
    #[test]
    fn lstat_mode_reads_mode_and_not_symlink_target() {
        let dir = tempfile::tempdir().unwrap();
        assert!(lstat_mode(dir.path()).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn rootless_slash_path_unix() {
        assert_eq!(rootless_slash_path(Path::new("/a/b")), "a/b");
        assert_eq!(rootless_slash_path(Path::new("/")), "");
        assert_eq!(rootless_slash_path(Path::new("/a")), "a");
    }

    #[test]
    fn is_symlink_dir_false_for_plain_entries() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        let sub = dir.path().join("d");
        std::fs::write(&file, b"x").unwrap();
        std::fs::create_dir(&sub).unwrap();
        for p in [&file, &sub] {
            let ft = std::fs::symlink_metadata(p).unwrap().file_type();
            assert!(!is_symlink_dir(ft));
        }
    }
}

#[cfg(windows)]
fn windows_filetime_to_unix_ns(filetime_100ns: u64) -> i64 {
    // FILETIME epoch is 1601-01-01, Unix epoch is 1970-01-01.
    const EPOCH_OFFSET_100NS: i128 = 11644473600i128 * 10_000_000i128;
    let value_100ns = filetime_100ns as i128 - EPOCH_OFFSET_100NS;
    let nanos = value_100ns.saturating_mul(100);
    nanos.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}
