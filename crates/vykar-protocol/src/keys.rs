// ── Repository layout ─────────────────────────────────────────────────────

/// Key of the repository `config` object: unencrypted, at the root.
pub const CONFIG_KEY: &str = "config";

/// Top-level files that are keys of a vykar repository: the server serves
/// them and [`is_valid_storage_key`] accepts them.
pub const KNOWN_ROOT_FILES: &[&str] = &[CONFIG_KEY, "index", "index.gen"];

/// Top-level files that older vykar versions left in a repository root
/// and no supported version reads or writes: `manifest` (vykar 0.11 and
/// earlier). They are not keys: [`is_valid_storage_key`] refuses them and a
/// server does not serve or list them. A server still starts on a data
/// directory that holds one, and [`is_known_repo_key`] counts them as part
/// of the repository, so deleting a repository removes them.
pub const LEGACY_ROOT_FILES: &[&str] = &["manifest"];

/// Top-level directory entries that can appear in a vykar repository root.
pub const KNOWN_ROOT_DIRS: &[&str] = &[
    "keys",
    "snapshots",
    "packs",
    "locks",
    "sessions",
    "pending_index",
    INDEX_OBJECT_DIR,
    HEAD_DIR,
    PACK_MAP_DIR,
];

/// Directory of the segmented index's write-once objects (format v6).
pub const INDEX_OBJECT_DIR: &str = "index.d";

/// Directory of the numbered index heads (format v6): `index.h/<gen>`.
pub const HEAD_DIR: &str = "index.h";

/// Directory of the pack maps (format v6): `packmaps/<64 hex>`.
pub const PACK_MAP_DIR: &str = "packmaps";

/// The key directories a format-v6 repository needs beyond the older layouts.
pub const V6_KEY_DIRS: &[&str] = &[HEAD_DIR, PACK_MAP_DIR];

/// Whether `key` is `<dir>/<64 lowercase hex>`.
fn is_hex_name_in(dir: &str, key: &str) -> bool {
    key.strip_prefix(dir)
        .and_then(|rest| rest.strip_prefix('/'))
        .is_some_and(|name| {
            name.len() == 64
                && name
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

/// Whether `key` is exactly `index.d/<64 lowercase hex>`: an object of the
/// segmented index.
pub fn is_index_object_key(key: &str) -> bool {
    is_hex_name_in(INDEX_OBJECT_DIR, key)
}

/// Whether `key` is exactly `packmaps/<64 lowercase hex>`.
pub fn is_pack_map_key(key: &str) -> bool {
    is_hex_name_in(PACK_MAP_DIR, key)
}

/// The generation of a head key `index.h/<gen>`, where `<gen>` is a u64 in
/// canonical decimal (no sign, no leading zero), so one generation has exactly
/// one key. Raw key, no slash trimming, like [`is_index_object_key`].
pub fn head_generation(key: &str) -> Option<u64> {
    let name = key.strip_prefix(HEAD_DIR)?.strip_prefix('/')?;
    let generation: u64 = name.parse().ok()?;
    (generation.to_string() == name).then_some(generation)
}

/// The storage key of head generation `generation`.
pub fn head_key(generation: u64) -> String {
    format!("{HEAD_DIR}/{generation}")
}

/// Prefix of every temp file written next to its final destination for an
/// atomic rename (server PUT/repack, local backend). Shared with
/// [`is_temp_file`] so the writer and the matcher cannot drift.
pub const TEMP_FILE_PREFIX: &str = ".tmp.";

/// Returns true if `name` matches the temp-file naming convention
/// ([`TEMP_FILE_PREFIX`] followed by a random suffix), used for atomic writes.
///
/// Also matches the legacy `.repack_tmp.*` prefix so already-deployed repack
/// debris is still recognized after the prefix was unified to `.tmp.repack.*`.
///
/// Trailing slashes are trimmed before extracting the basename: callers use
/// this on raw request keys, and `snapshots/.tmp.x.1/` must classify the same
/// as `snapshots/.tmp.x.1` (path resolution trims the slashes too — a
/// mismatch would let a temp-named key slip through committed-key checks).
pub fn is_temp_file(name: &str) -> bool {
    let trimmed = name.trim_end_matches('/');
    let basename = trimmed.rsplit('/').next().unwrap_or(trimmed);
    basename.starts_with(TEMP_FILE_PREFIX) || basename.starts_with(".repack_tmp.")
}

/// Returns true if `key` is a temp file in the repository's own namespace: at
/// the root or under one of [`KNOWN_ROOT_DIRS`]. Sweeps use this so they never
/// touch files in foreign subdirectories, which delete-repo preserves.
pub fn is_repo_temp_file(key: &str) -> bool {
    is_temp_file(key)
        && match key.trim_start_matches('/').split_once('/') {
            None => true,
            Some((top, _)) => KNOWN_ROOT_DIRS.contains(&top),
        }
}

/// Returns true if `key` is a known vykar repository storage key.
///
/// Matches root files (including [`LEGACY_ROOT_FILES`]), directory-prefixed
/// paths, and `.tmp.*` temp files.
pub fn is_known_repo_key(key: &str) -> bool {
    KNOWN_ROOT_FILES.contains(&key)
        || LEGACY_ROOT_FILES.contains(&key)
        || KNOWN_ROOT_DIRS
            .iter()
            .any(|d| key.starts_with(d) && key.as_bytes().get(d.len()) == Some(&b'/'))
        || is_temp_file(key)
}

// ── Transport-level validation ─────────────────────────────────────────────

/// Validate a pack storage key: must be `packs/<2-hex-shard>/<64-hex-id>`.
pub fn is_valid_pack_key(key: &str) -> bool {
    let mut iter = key.trim_matches('/').split('/');
    let (Some(prefix), Some(shard), Some(id), None) =
        (iter.next(), iter.next(), iter.next(), iter.next())
    else {
        return false;
    };
    prefix == "packs" && is_pack_shard(shard) && is_pack_id(id)
}

/// Path-traversal safety check without schema enforcement, for deleting
/// leftover files. Rejects null bytes, backslashes, empty segments, `.` and
/// `..`, but allows any filename. The empty key (the root) is accepted.
pub fn is_safe_relative_path(key: &str) -> bool {
    if key.contains('\0') || key.contains('\\') {
        return false;
    }
    let trimmed = key.trim_matches('/');
    if trimmed.is_empty() {
        return true;
    }
    !trimmed
        .split('/')
        .any(|part| part.is_empty() || part == "." || part == "..")
}

/// Whether the server accepts `key` as a committed object key: path-safe as
/// [`is_safe_relative_path`], and inside the repository's key schema.
///
/// Temp-file names are never valid committed keys. Append-only mode allows
/// deleting temp-named files (uncommitted upload debris); if PUT could commit
/// an object under a temp-looking name (e.g. `snapshots/.tmp.x.1` — several
/// namespaces accept any basename), that object would be deletable in
/// append-only mode, breaking its guarantee.
pub fn is_valid_storage_key(key: &str) -> bool {
    classify_committed(key).is_some()
}

// ── Key classes ────────────────────────────────────────────────────────────

/// How an append-only server treats the objects under a key. One table for
/// PUT, DELETE and batch delete on the server and for the test doubles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyClass {
    /// `config`, `keys/*`, `snapshots/*`, `packs/<shard>/<id>`, `index.h/<gen>`,
    /// `packmaps/<hex>`, and the legacy `pending_index/*`. `index.h/<gen>` is
    /// write-once in every mode, not only append-only (see [`put_rule`]).
    WriteOnce,
    /// `index.d/<64 hex>`: named by the BLAKE3 of its bytes, which the server
    /// checks on every PUT. A PUT onto an existing object stores nothing. Not
    /// deletable in append-only mode.
    ContentAddressed,
    /// `index`, `index.gen`: overwritten in place by v2/v3 clients.
    LegacyMutable,
    /// `locks/*`, `sessions/*`: coordination state.
    Ephemeral,
    /// A temp-file name ([`is_temp_file`]) anywhere: upload debris, never a
    /// committed object. Says nothing about path safety.
    Temp,
}

/// What a request does to one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verb {
    /// PUT of a key that does not exist yet.
    Create,
    /// PUT of a key that exists.
    Overwrite,
    /// DELETE, alone or in a batch.
    Delete,
}

impl KeyClass {
    pub const ALL: [KeyClass; 5] = [
        KeyClass::WriteOnce,
        KeyClass::ContentAddressed,
        KeyClass::LegacyMutable,
        KeyClass::Ephemeral,
        KeyClass::Temp,
    ];

    /// Whether an append-only server allows `verb` on a key of this class.
    /// Without append-only, every verb on every committed key is allowed.
    pub const fn append_only_allows(self, verb: Verb) -> bool {
        match (self, verb) {
            (Self::Temp, Verb::Create | Verb::Overwrite) => false,
            (Self::Temp, Verb::Delete) => true,
            (_, Verb::Create) => true,
            (Self::WriteOnce, Verb::Overwrite | Verb::Delete) => false,
            // Named by its BLAKE3, which the server checks on every PUT, so an
            // accepted PUT onto an existing object stores nothing new.
            (Self::ContentAddressed, Verb::Overwrite) => true,
            (Self::ContentAddressed, Verb::Delete) => false,
            (Self::LegacyMutable, Verb::Overwrite) => true,
            (Self::LegacyMutable, Verb::Delete) => false,
            (Self::Ephemeral, Verb::Overwrite | Verb::Delete) => true,
        }
    }
}

/// The class of the object `key` names: `Temp` for a temp-file name, else
/// the class of a committed object key that [`is_valid_storage_key`] accepts.
/// `None` for the root, directories, and keys outside the schema.
/// Leading and trailing slashes are ignored, as in the server's path resolution.
pub fn key_class(key: &str) -> Option<KeyClass> {
    if is_temp_file(key) {
        return Some(KeyClass::Temp);
    }
    match classify_committed(key)? {
        Entry::Object(class) => Some(class),
        Entry::Dir => None,
    }
}

/// `key_class(key)` allows `verb` on an append-only server. A key without a
/// class (a directory, an unknown key) allows nothing.
pub fn append_only_allows(key: &str, verb: Verb) -> bool {
    key_class(key).is_some_and(|class| class.append_only_allows(verb))
}

/// What a server checks on a PUT of a key in every mode, beyond the
/// append-only table (server-internals.md, "Append-Only Enforcement").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutRule {
    /// No rule of its own: a PUT creates or replaces (subject to append-only).
    Plain,
    /// `index.d/<64 hex>`: the body's BLAKE3 must be the key's name, else 409.
    /// A PUT onto an existing object stores nothing and answers 204, without
    /// renewing its mtime.
    NamedByBlake3,
    /// `index.h/<gen>`: write-once in every mode. A PUT onto an existing head
    /// stores nothing: 204 when the bytes are the stored ones, else 409.
    WriteOnce,
}

/// The [`PutRule`] of `key`. Leading and trailing slashes are ignored, as in
/// [`key_class`]. Keys outside the schema are [`PutRule::Plain`] (the server
/// refuses them before this matters).
pub fn put_rule(key: &str) -> PutRule {
    match key_class(key) {
        Some(KeyClass::ContentAddressed) => PutRule::NamedByBlake3,
        Some(KeyClass::WriteOnce) if head_generation(key.trim_matches('/')).is_some() => {
            PutRule::WriteOnce
        }
        _ => PutRule::Plain,
    }
}

/// The name an `index.d/` key claims: its last path segment (64 lowercase
/// hex, as [`is_index_object_key`] requires). `None` for any other key.
/// Leading and trailing slashes are ignored.
pub fn index_object_name(key: &str) -> Option<&str> {
    let trimmed = key.trim_matches('/');
    if !is_index_object_key(trimmed) {
        return None;
    }
    trimmed.strip_prefix(INDEX_OBJECT_DIR)?.strip_prefix('/')
}

/// What a committed key names.
enum Entry {
    Dir,
    Object(KeyClass),
}

/// What a committed (non-temp) key names, or `None` outside the schema.
/// The one classifier behind [`is_valid_storage_key`] and [`key_class`].
fn classify_committed(key: &str) -> Option<Entry> {
    if key.contains('\0') || key.contains('\\') || is_temp_file(key) {
        return None;
    }
    let trimmed = key.trim_matches('/');
    if trimmed.is_empty() {
        return Some(Entry::Dir);
    }
    let parts: Vec<&str> = trimmed.split('/').collect();
    if parts
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return None;
    }
    let (first, rest) = parts.split_first()?;
    let entry = match (*first, rest) {
        (
            "keys" | "snapshots" | "pending_index" | "locks" | "sessions" | "packs"
            | INDEX_OBJECT_DIR | HEAD_DIR | PACK_MAP_DIR,
            [],
        ) => Entry::Dir,
        ("keys" | "snapshots" | "pending_index", [_]) => Entry::Object(KeyClass::WriteOnce),
        ("locks" | "sessions", [_]) => Entry::Object(KeyClass::Ephemeral),
        ("packs", [shard]) if is_pack_shard(shard) => Entry::Dir,
        ("packs", [shard, id]) if is_pack_shard(shard) && is_pack_id(id) => {
            Entry::Object(KeyClass::WriteOnce)
        }
        (INDEX_OBJECT_DIR, [_]) if is_index_object_key(trimmed) => {
            Entry::Object(KeyClass::ContentAddressed)
        }
        (HEAD_DIR, [_]) if head_generation(trimmed).is_some() => Entry::Object(KeyClass::WriteOnce),
        (PACK_MAP_DIR, [_]) if is_pack_map_key(trimmed) => Entry::Object(KeyClass::WriteOnce),
        ("config", []) => Entry::Object(KeyClass::WriteOnce),
        ("index" | "index.gen", []) => Entry::Object(KeyClass::LegacyMutable),
        _ => return None,
    };
    Some(entry)
}

/// A pack shard directory name: two hex digits, either case.
fn is_pack_shard(name: &str) -> bool {
    name.len() == 2 && name.chars().all(|c| c.is_ascii_hexdigit())
}

/// A pack ID in a pack key: 64 hex digits, either case.
fn is_pack_id(name: &str) -> bool {
    name.len() == 64 && name.chars().all(|c| c.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── is_valid_pack_key ──────────────────────────────────────────────

    #[test]
    fn valid_pack_key_accepted() {
        let key = format!("packs/ab/{}", "a1".repeat(32));
        assert!(is_valid_pack_key(&key));
    }

    #[test]
    fn pack_key_wrong_segments_rejected() {
        assert!(!is_valid_pack_key("packs/ab"));
        assert!(!is_valid_pack_key("packs/ab/cd/ef"));
        assert!(!is_valid_pack_key("notpacks/ab/abcd"));
    }

    #[test]
    fn pack_key_wrong_shard_length_rejected() {
        let key = format!("packs/abc/{}", "a1".repeat(32));
        assert!(!is_valid_pack_key(&key));
    }

    #[test]
    fn pack_key_non_hex_rejected() {
        let key = format!("packs/ab/{}", "zz".repeat(32));
        assert!(!is_valid_pack_key(&key));
    }

    /// `is_valid_pack_key` before it called `is_pack_shard`/`is_pack_id`.
    fn legacy_is_valid_pack_key(key: &str) -> bool {
        let mut iter = key.trim_matches('/').split('/');
        let (Some(prefix), Some(shard), Some(id), None) =
            (iter.next(), iter.next(), iter.next(), iter.next())
        else {
            return false;
        };
        prefix == "packs"
            && shard.len() == 2
            && shard.chars().all(|c| c.is_ascii_hexdigit())
            && id.len() == 64
            && id.chars().all(|c| c.is_ascii_hexdigit())
    }

    #[test]
    fn pack_key_edge_cases() {
        let id = "0123456789abcdef".repeat(4);
        let upper = id.to_uppercase();
        // `é` is two bytes, so these have the right byte lengths.
        let id_non_ascii = format!("é{}", &id[2..]);
        let id63 = &id[1..];
        let id65 = format!("{id}0");
        let table: &[(String, bool)] = &[
            (format!("packs/ab/{id}"), true),
            (format!("packs/AB/{upper}"), true),
            (format!("packs/aB/{id}"), true),
            (format!("/packs/ab/{id}"), true),
            (format!("packs/ab/{id}/"), true),
            (format!("//packs/ab/{id}//"), true),
            (format!("packs/ab/{id63}"), false),
            (format!("packs/ab/{id65}"), false),
            (format!("packs/a/{id}"), false),
            (format!("packs/abc/{id}"), false),
            (format!("packs//{id}"), false),
            (format!("packs/ab//{id}"), false),
            (format!("packs/ab/{id}/x"), false),
            (format!("x/packs/ab/{id}"), false),
            (format!("Packs/ab/{id}"), false),
            (format!("packs/gz/{id}"), false),
            (format!("packs/é/{id}"), false),
            (format!("packs/ab/{id_non_ascii}"), false),
            (format!("packs/ab/{}", "g".repeat(64)), false),
            (format!("packs/ab/.tmp.{}", &id[5..]), false),
            ("packs/ab/".to_string(), false),
            ("packs/ab".to_string(), false),
            ("packs".to_string(), false),
            (String::new(), false),
            ("/".to_string(), false),
        ];
        for (key, expected) in table {
            assert_eq!(is_valid_pack_key(key), *expected, "{key:?}");
            assert_eq!(legacy_is_valid_pack_key(key), *expected, "{key:?}");
        }
        for (key, variants) in key_corpus() {
            for k in std::iter::once(key).chain(variants) {
                assert_eq!(is_valid_pack_key(k), legacy_is_valid_pack_key(k), "{k:?}");
            }
        }
    }

    // ── is_known_repo_key ─────────────────────────────────────────────

    #[test]
    fn known_root_files_accepted() {
        for f in KNOWN_ROOT_FILES.iter().chain(LEGACY_ROOT_FILES) {
            assert!(is_known_repo_key(f), "{f} should be known");
        }
    }

    /// Files older versions left at the root are part of a repository but
    /// not keys: no class, refused for every verb.
    #[test]
    fn legacy_root_files_are_not_keys() {
        assert_eq!(key_class("manifest"), None);
        for f in LEGACY_ROOT_FILES {
            assert!(!KNOWN_ROOT_FILES.contains(f), "{f}");
            assert!(is_known_repo_key(f), "{f}");
            for k in [f.to_string(), format!("/{f}"), format!("{f}/")] {
                assert!(!is_valid_storage_key(&k), "{k:?}");
                assert_eq!(key_class(&k), None, "{k:?}");
                assert_eq!(put_rule(&k), PutRule::Plain, "{k:?}");
                for verb in [Verb::Create, Verb::Overwrite, Verb::Delete] {
                    assert!(!append_only_allows(&k, verb), "{k:?} {verb:?}");
                }
            }
        }
    }

    #[test]
    fn repo_temp_file_only_in_repo_namespace() {
        assert!(is_repo_temp_file(".tmp.index.0"));
        assert!(is_repo_temp_file("packs/ab/.tmp.x"));
        assert!(is_repo_temp_file("snapshots/.repack_tmp.y"));
        assert!(!is_repo_temp_file("other-app/.tmp.cache"));
        assert!(!is_repo_temp_file("other-app/packs/.tmp.cache"));
        assert!(!is_repo_temp_file("packs/ab/abcd"));
    }

    #[test]
    fn known_dir_prefixed_keys_accepted() {
        assert!(is_known_repo_key("keys/repokey"));
        assert!(is_known_repo_key("snapshots/abc123"));
        assert!(is_known_repo_key("packs/ab/deadbeef"));
        assert!(is_known_repo_key("locks/lock.json"));
        assert!(is_known_repo_key("sessions/abc123.json"));
        assert!(is_known_repo_key("pending_index/session123"));
        assert!(is_known_repo_key(&format!("index.d/{}", "ab".repeat(32))));
    }

    /// A rotated session marker (`sessions/<id>.<n>.json`) is an ephemeral
    /// key that an append-only server lets a client create, overwrite and
    /// delete.
    #[test]
    fn rotated_session_marker_is_ephemeral() {
        let key = format!("sessions/{}.7.json", "0123456789abcdef".repeat(2));
        assert!(is_valid_storage_key(&key));
        assert_eq!(key_class(&key), Some(KeyClass::Ephemeral));
        for verb in [Verb::Create, Verb::Overwrite, Verb::Delete] {
            assert!(append_only_allows(&key, verb), "{verb:?}");
        }
    }

    /// An exclusive session's marker, its refresh keys and its journal
    /// (`sessions/x-<32 hex>…`, vykar-core's exclusive sessions) are
    /// ephemeral keys an append-only server lets a client create, overwrite
    /// and delete; so does a server without append-only.
    #[test]
    fn exclusive_session_keys_are_ephemeral() {
        let id = format!("x-{}", "0123456789abcdef".repeat(2));
        for key in [
            format!("sessions/{id}.json"),
            format!("sessions/{id}.7.json"),
            format!("sessions/{id}.index"),
        ] {
            assert!(is_valid_storage_key(&key), "{key}");
            assert_eq!(key_class(&key), Some(KeyClass::Ephemeral), "{key}");
            for verb in [Verb::Create, Verb::Overwrite, Verb::Delete] {
                assert!(append_only_allows(&key, verb), "{key} {verb:?}");
            }
        }
    }

    #[test]
    fn index_object_keys() {
        let name = "0123456789abcdef".repeat(4);
        assert!(is_index_object_key(&format!("index.d/{name}")));
        for bad in [
            "index.d".to_string(),
            "index.d/".to_string(),
            format!("index.d/{}", name.to_uppercase()),
            format!("index.d/{}", &name[1..]),
            format!("index.d/{name}0"),
            format!("index.d/{name}/"),
            format!("index.d/x/{name}"),
            format!("index.dx/{name}"),
            format!("/index.d/{name}"),
            format!("index.d/.tmp.{}", &name[5..]),
        ] {
            assert!(!is_index_object_key(&bad), "{bad}");
        }
    }

    #[test]
    fn bare_dir_names_rejected() {
        for d in KNOWN_ROOT_DIRS {
            assert!(!is_known_repo_key(d), "bare dir '{d}' should not match");
        }
    }

    #[test]
    fn unknown_keys_rejected() {
        assert!(!is_known_repo_key("random_file"));
        assert!(!is_known_repo_key("data/something"));
    }

    // ── Key classes ───────────────────────────────────────────────────

    /// `is_valid_storage_key` before the key-class table, verbatim.
    fn legacy_is_valid_storage_key(key: &str) -> bool {
        if key.contains('\0') || key.contains('\\') {
            return false;
        }
        if is_temp_file(key) {
            return false;
        }
        let trimmed = key.trim_matches('/');
        if trimmed.is_empty() {
            return true;
        }
        let parts: Vec<&str> = trimmed.split('/').collect();
        if parts
            .iter()
            .any(|part| part.is_empty() || *part == "." || *part == "..")
        {
            return false;
        }
        let Some(first) = parts.first() else {
            return false;
        };
        match *first {
            "keys" | "snapshots" | "locks" | "sessions" | "pending_index" => {
                return (1..=2).contains(&parts.len());
            }
            "packs" => return legacy_is_valid_packs_key(&parts),
            INDEX_OBJECT_DIR => {
                return parts.len() == 1 || is_index_object_key(trimmed);
            }
            _ => {}
        }
        if ["config", "index", "index.gen", "manifest"].contains(first) {
            return parts.len() == 1;
        }
        false
    }

    fn legacy_is_valid_packs_key(parts: &[&str]) -> bool {
        let Some(first) = parts.first() else {
            return false;
        };
        if *first != "packs" {
            return false;
        }
        if parts.len() == 1 {
            return true;
        }
        let Some(shard) = parts.get(1) else {
            return false;
        };
        if shard.len() != 2 || !shard.chars().all(|c| c.is_ascii_hexdigit()) {
            return false;
        }
        if parts.len() == 2 {
            return true;
        }
        if parts.len() == 3 {
            let Some(pack) = parts.get(2) else {
                return false;
            };
            return pack.len() == 64 && pack.chars().all(|c| c.is_ascii_hexdigit());
        }
        false
    }

    /// The server's append-only PUT overwrite allowlist before the table.
    fn legacy_put_overwrite_allowed(key: &str) -> bool {
        key == "index"
            || key == "index.gen"
            || key == "manifest"
            || is_index_object_key(key)
            || key.starts_with("locks/")
            || key.starts_with("sessions/")
    }

    /// The server's append-only DELETE allowlist before the table.
    fn legacy_delete_allowed(key: &str) -> bool {
        is_temp_file(key)
            || is_index_object_key(key)
            || key.starts_with("locks/")
            || key.starts_with("sessions/")
    }

    /// The server's append-only batch-delete allowlist before the table.
    fn legacy_batch_delete_allowed(key: &str) -> bool {
        is_temp_file(key) || is_index_object_key(key)
    }

    /// Every sequence of up to four segments from a fixed alphabet, as
    /// `(key, slash_variants)`: the plain join, then with a leading and with a
    /// trailing slash.
    fn key_corpus() -> &'static [(String, [String; 2])] {
        static CORPUS: std::sync::OnceLock<Vec<(String, [String; 2])>> = std::sync::OnceLock::new();
        CORPUS.get_or_init(|| {
            let hex_lower = "a".repeat(64);
            let hex_upper = "A".repeat(64);
            let hex_short = "a".repeat(63);
            let segments: Vec<&str> = vec![
                "",
                ".",
                "..",
                "keys",
                "snapshots",
                "packs",
                "ab",
                "AB",
                "zz",
                &hex_lower,
                &hex_upper,
                &hex_short,
                "index.d",
                "index",
                "index.gen",
                "config",
                "manifest",
                "locks",
                "sessions",
                "pending_index",
                HEAD_DIR,
                PACK_MAP_DIR,
                "1",
                "01",
                ".tmp.x",
                ".repack_tmp.y",
                "x\\y",
                "nul\0",
            ];
            let mut seqs: Vec<Vec<&str>> = vec![vec![]];
            let mut frontier: Vec<Vec<&str>> = vec![vec![]];
            for _ in 0..4 {
                let mut next = Vec::new();
                for seq in &frontier {
                    for s in &segments {
                        let mut longer = seq.clone();
                        longer.push(s);
                        next.push(longer);
                    }
                }
                seqs.extend(next.iter().cloned());
                frontier = next;
            }
            seqs.into_iter()
                .map(|seq| {
                    let key = seq.join("/");
                    let variants = [format!("/{key}"), format!("{key}/")];
                    (key, variants)
                })
                .collect()
        })
    }

    fn first_segment(key: &str) -> &str {
        key.split('/').find(|s| !s.is_empty()).unwrap_or("")
    }

    /// Outside the v6 directories, the schema is the pre-table one, except
    /// for `LEGACY_ROOT_FILES`, which left it on purpose.
    #[test]
    fn is_valid_storage_key_is_unchanged_outside_v6_dirs() {
        for (key, variants) in key_corpus() {
            for k in std::iter::once(key).chain(variants) {
                if V6_KEY_DIRS.contains(&first_segment(k)) {
                    continue;
                }
                // `manifest` left the schema on purpose (0.30).
                if LEGACY_ROOT_FILES.contains(&k.trim_matches('/')) {
                    assert!(!is_valid_storage_key(k), "{k:?}");
                    continue;
                }
                assert_eq!(
                    is_valid_storage_key(k),
                    legacy_is_valid_storage_key(k),
                    "{k:?}"
                );
            }
        }
    }

    #[test]
    fn key_class_agrees_with_is_valid_storage_key() {
        let v6 = [head_key(1), format!("{PACK_MAP_DIR}/{}", "0".repeat(64))];
        let corpus = key_corpus()
            .iter()
            .flat_map(|(key, variants)| std::iter::once(key).chain(variants))
            .chain(v6.iter());
        for k in corpus {
            match key_class(k) {
                Some(KeyClass::Temp) => assert!(is_temp_file(k), "{k:?}"),
                Some(_) => assert!(is_valid_storage_key(k), "{k:?}"),
                None => {}
            }
            assert_eq!(
                key_class(k) == Some(KeyClass::Temp),
                is_temp_file(k),
                "{k:?}"
            );
        }
        for f in KNOWN_ROOT_FILES {
            assert!(key_class(f).is_some(), "{f}");
        }
        for d in KNOWN_ROOT_DIRS.iter().chain(&[""]) {
            assert!(is_valid_storage_key(d), "{d}");
            assert_eq!(key_class(d), None, "{d}");
        }
    }

    #[test]
    fn v6_keys() {
        for good in ["index.h/1", "index.h/0", "index.h/18446744073709551615"] {
            assert_eq!(key_class(good), Some(KeyClass::WriteOnce), "{good}");
        }
        let digits21 = format!("index.h/{}", "1".repeat(21));
        for bad in [
            "index.h/01",
            "index.h/+1",
            &digits21,
            "index.h/18446744073709551616",
            "index.h/1/x",
            "index.h/a",
            "index.hx/1",
        ] {
            assert!(!is_valid_storage_key(bad), "{bad}");
            assert_eq!(key_class(bad), None, "{bad}");
        }
        let name = "0123456789abcdef".repeat(4);
        assert_eq!(
            key_class(&format!("packmaps/{name}")),
            Some(KeyClass::WriteOnce)
        );
        for bad in [
            format!("packmaps/{}", name.to_uppercase()),
            format!("packmaps/{}", &name[1..]),
            format!("packmaps/{name}0"),
            format!("packmaps/x/{name}"),
            "packmaps/.tmp.x".to_string(),
        ] {
            assert!(!is_valid_storage_key(&bad), "{bad}");
        }
        assert_eq!(key_class("packmaps/.tmp.x"), Some(KeyClass::Temp));
        for g in [0, 1, u64::MAX] {
            assert_eq!(head_generation(&head_key(g)), Some(g));
        }
        assert!(is_known_repo_key("index.h/1"));
        assert!(is_repo_temp_file("packmaps/.tmp.x"));
    }

    #[test]
    fn append_only_matches_the_legacy_allowlists() {
        for (key, _) in key_corpus() {
            let k = key.as_str();
            // The old allowlists compared the raw key; see the slash test below.
            if k != k.trim_matches('/') {
                continue;
            }
            if is_valid_storage_key(k) {
                assert_eq!(
                    append_only_allows(k, Verb::Overwrite),
                    legacy_put_overwrite_allowed(k),
                    "{k:?}"
                );
            }
            if is_valid_storage_key(k) || is_temp_file(k) {
                // Index objects are not deletable in append-only mode,
                // which the old allowlists allowed.
                assert_eq!(
                    append_only_allows(k, Verb::Delete),
                    legacy_delete_allowed(k) && !is_index_object_key(k),
                    "{k:?}"
                );
                // Batch delete now follows single DELETE for locks and sessions.
                let expected = (legacy_batch_delete_allowed(k) && !is_index_object_key(k))
                    || key_class(k) == Some(KeyClass::Ephemeral);
                assert_eq!(append_only_allows(k, Verb::Delete), expected, "{k:?}");
            }
        }
    }

    #[test]
    fn append_only_ignores_surrounding_slashes() {
        for (key, variants) in key_corpus() {
            for k in std::iter::once(key).chain(variants) {
                for verb in [Verb::Create, Verb::Overwrite, Verb::Delete] {
                    assert_eq!(
                        append_only_allows(k, verb),
                        append_only_allows(k.trim_matches('/'), verb),
                        "{k:?} {verb:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn every_pack_key_is_write_once() {
        for (key, variants) in key_corpus() {
            for k in std::iter::once(key).chain(variants) {
                if is_valid_pack_key(k) {
                    assert_eq!(key_class(k), Some(KeyClass::WriteOnce), "{k:?}");
                }
            }
        }
    }

    #[test]
    fn policy_table() {
        use KeyClass::*;
        // (class, create, overwrite, delete) on an append-only server.
        let table = [
            (WriteOnce, true, false, false),
            (ContentAddressed, true, true, false),
            (LegacyMutable, true, true, false),
            (Ephemeral, true, true, true),
            (Temp, false, false, true),
        ];
        assert_eq!(table.map(|row| row.0), KeyClass::ALL);
        for (class, create, overwrite, delete) in table {
            assert_eq!(class.append_only_allows(Verb::Create), create, "{class:?}");
            assert_eq!(
                class.append_only_allows(Verb::Overwrite),
                overwrite,
                "{class:?}"
            );
            assert_eq!(class.append_only_allows(Verb::Delete), delete, "{class:?}");
        }
    }

    #[test]
    fn put_rules() {
        for (key, variants) in key_corpus() {
            for k in std::iter::once(key).chain(variants) {
                let trimmed = k.trim_matches('/');
                let rule = put_rule(k);
                assert_eq!(
                    rule == PutRule::NamedByBlake3,
                    key_class(k) == Some(KeyClass::ContentAddressed),
                    "{k:?}"
                );
                assert_eq!(
                    rule == PutRule::WriteOnce,
                    key_class(k) == Some(KeyClass::WriteOnce) && head_generation(trimmed).is_some(),
                    "{k:?}"
                );
                assert_eq!(rule, put_rule(trimmed), "{k:?}");
                match index_object_name(k) {
                    Some(name) => {
                        assert!(is_index_object_key(trimmed), "{k:?}");
                        assert_eq!(format!("{INDEX_OBJECT_DIR}/{name}"), trimmed, "{k:?}");
                    }
                    None => assert!(!is_index_object_key(trimmed), "{k:?}"),
                }
            }
        }
        let hex = "a".repeat(64);
        assert_eq!(put_rule(&format!("index.d/{hex}")), PutRule::NamedByBlake3);
        assert_eq!(
            index_object_name(&format!("/index.d/{hex}/")),
            Some(hex.as_str())
        );
        assert_eq!(put_rule("index.h/7"), PutRule::WriteOnce);
        assert_eq!(put_rule("index.h/07"), PutRule::Plain);
        assert_eq!(put_rule(&format!("packmaps/{hex}")), PutRule::Plain);
        assert_eq!(put_rule("config"), PutRule::Plain);
        assert_eq!(index_object_name("index.h/7"), None);
    }

    // ── is_temp_file ──────────────────────────────────────────────────

    #[test]
    fn temp_files_detected() {
        assert!(is_temp_file(".tmp.config.0"));
        assert!(is_temp_file("packs/ab/.tmp.deadbeef.0"));
        assert!(is_temp_file(".tmp.repack.0"));
    }

    #[test]
    fn legacy_repack_temp_files_detected() {
        // Debris from before the prefix was unified to `.tmp.repack.*`.
        assert!(is_temp_file(".repack_tmp.0"));
        assert!(is_temp_file("packs/ab/.repack_tmp.42"));
    }

    #[test]
    fn temp_files_detected_with_trailing_slash() {
        // Path resolution trims trailing slashes, so classification must too —
        // otherwise `snapshots/.tmp.x.1/` bypasses committed-key rejection.
        assert!(is_temp_file(".tmp.config.0/"));
        assert!(is_temp_file("snapshots/.tmp.evil.1/"));
        assert!(is_temp_file("packs/ab/.repack_tmp.42//"));
        assert!(!is_temp_file("config/"));
    }

    #[test]
    fn non_temp_files_not_detected() {
        assert!(!is_temp_file("config"));
        assert!(!is_temp_file("tmp.config"));
    }
}
