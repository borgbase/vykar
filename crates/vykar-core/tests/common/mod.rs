//! Fixtures shared by the `tests/*.rs` integration binaries.
//!
//! Each binary compiles this module independently and uses only part of it,
//! hence the blanket `dead_code` allow.

#![allow(dead_code)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::pedantic)]

use std::path::Path;

use vykar_core::commands;
use vykar_core::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use vykar_core::compress::Compression;
use vykar_core::config::VykarConfig;
use vykar_core::repo::control::CancelToken;
use vykar_core::repo::{ChunkerParams, EncryptionMode, OpenOptions, Repo};
use vykar_core::snapshot::SnapshotStats;
pub use vykar_core::testing::TEST_PASSPHRASE;
// Not every binary uses every item (`dead_code` does not cover imports).
#[allow(unused_imports)]
pub use vykar_core::testing::{
    PAST_T_PACK, age_repo_objects, isolate_process_env, make_test_config, pass, source_entry,
};
use vykar_storage::local_backend::LocalBackend;
use vykar_types::hash::HashAlgorithm;
use vykar_types::pack_id::PackId;

pub mod fixtures;

/// commands::init::run with the cheap test KDF and the config's passphrase.
pub fn init_repo(config: &VykarConfig) -> Repo {
    vykar_core::testing::with_cheap_kdf(|| commands::init::run(config, pass(config))).unwrap()
}

/// Repo::init on a local backend: AES-256-GCM, [`TEST_PASSPHRASE`], cheap
/// KDF.
pub fn init_local_repo(dir: &Path) -> Repo {
    isolate_process_env();
    let storage = Box::new(LocalBackend::new(dir.to_str().unwrap()).unwrap());
    vykar_core::testing::with_cheap_kdf(|| {
        Repo::init(
            storage,
            EncryptionMode::Aes256Gcm,
            ChunkerParams::default(),
            Some(TEST_PASSPHRASE),
            None,
            None,
        )
    })
    .unwrap()
}

/// Open the repository at `repo_dir` with the chunk index loaded.
pub fn open_local_repo(repo_dir: &Path, passphrase: Option<&str>) -> Repo {
    isolate_process_env();
    let storage = Box::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap());
    Repo::open(storage, passphrase, None, OpenOptions::new().with_index()).unwrap()
}

/// Like [`open_local_repo`], but also enables the local file cache. Tests that
/// exercise snapshot-cache behaviour must use the uncached variant.
pub fn open_local_repo_cached(repo_dir: &Path, passphrase: Option<&str>) -> Repo {
    isolate_process_env();
    let storage = Box::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap());
    Repo::open(
        storage,
        passphrase,
        None,
        OpenOptions::new().with_index().with_file_cache(),
    )
    .unwrap()
}

/// Back up `source_dir` under `snapshot_name` with the standard test request.
pub fn backup_source(
    config: &VykarConfig,
    source_dir: &Path,
    source_label: &str,
    snapshot_name: &str,
    passphrase: Option<&str>,
    xattrs_enabled: bool,
) -> SnapshotStats {
    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    commands::backup::run(
        config,
        commands::backup::BackupRequest {
            snapshot_name,
            passphrase,
            source_paths: &source_paths,
            source_label,
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats
}

/// Assert every `packs/<xx>/<id>` file in `repo_dir` is named by the `algo`
/// digest of its bytes and lives in the shard for its first byte.
///
/// Pack IDs follow the repository format (BLAKE2b for v2, BLAKE3 for v3);
/// nothing else in the suite checks the on-disk names, so a writer using the
/// wrong algorithm would otherwise pass unnoticed.
pub fn assert_pack_names(repo_dir: &Path, algo: HashAlgorithm) {
    let mut visited = 0usize;
    for shard in std::fs::read_dir(repo_dir.join("packs")).unwrap() {
        let shard = shard.unwrap().path();
        // Local backups stage packs as `packs/.tmp.*`; a finished operation
        // must have renamed or removed every one.
        assert!(
            shard.is_dir(),
            "unexpected file {} directly under packs/",
            shard.display()
        );
        let shard_name = shard.file_name().unwrap().to_string_lossy().into_owned();
        for pack in std::fs::read_dir(&shard).unwrap() {
            let pack = pack.unwrap().path();
            let name = pack.file_name().unwrap().to_string_lossy().into_owned();
            let expected = PackId::compute(&std::fs::read(&pack).unwrap(), algo).to_hex();
            assert_eq!(
                name,
                expected,
                "{} is not named by its {algo:?} digest",
                pack.display()
            );
            assert_eq!(
                shard_name,
                &name[..2],
                "{} is in the wrong shard directory",
                pack.display()
            );
            visited += 1;
        }
    }
    assert!(
        visited > 0,
        "no pack files found under {}",
        repo_dir.display()
    );
}

/// Deterministic, non-repeating filler (splitmix64) so nothing dedups against
/// itself.
fn pseudo_random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        out.extend_from_slice(&z.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// Write, delete, compact and restore so that packs produced by both a
/// backup and a repack are checked against `algo` via [`assert_pack_names`].
///
/// Two incompressible ~2 MiB files land in one data pack (well under the
/// test config's `min_pack_size`). Backing up, dropping one file, deleting the
/// first snapshot and compacting at threshold 0 leaves that pack partially
/// live, which forces a real repack rather than a whole-pack delete.
pub fn exercise_pack_naming(
    config: &VykarConfig,
    passphrase: Option<&str>,
    source_dir: &Path,
    algo: HashAlgorithm,
) {
    let repo_dir = Path::new(&config.repository.url);
    let xattrs = config.xattrs.enabled;

    let keep = pseudo_random_bytes(0x9E37_79B9_7F4A_7C15, 2 * 1024 * 1024);
    let drop = pseudo_random_bytes(0xD1B5_4A32_D192_ED03, 2 * 1024 * 1024);
    std::fs::write(source_dir.join("pn-keep.bin"), &keep).unwrap();
    std::fs::write(source_dir.join("pn-drop.bin"), &drop).unwrap();

    let stats = backup_source(
        config,
        source_dir,
        "pack-naming",
        "pn-a",
        passphrase,
        xattrs,
    );
    assert!(
        stats.deduplicated_size >= (keep.len() + drop.len()) as u64,
        "expected both files to be newly stored, got {} bytes",
        stats.deduplicated_size
    );
    assert_pack_names(repo_dir, algo);

    std::fs::remove_file(source_dir.join("pn-drop.bin")).unwrap();
    backup_source(
        config,
        source_dir,
        "pack-naming",
        "pn-b",
        passphrase,
        xattrs,
    );

    let deleted =
        commands::delete::run(config, passphrase, &["pn-a"], false, &CancelToken::new()).unwrap();
    assert_eq!(deleted.len(), 1);

    // pn-a's backup segment and packs are old, so the sweep takes its
    // entries (compact keeps those of segments younger than T_pack).
    age_repo_objects(repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let compact = commands::compact::run(
        config,
        passphrase,
        &commands::compact::CompactRequest {
            threshold: 0.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap();
    assert!(
        compact.packs_repacked > 0,
        "compaction repacked nothing, so repack pack names went unchecked: {compact:?}"
    );
    assert_pack_names(repo_dir, algo);

    let dest = repo_dir.parent().unwrap().join("pn-restore");
    commands::restore::run(
        config,
        passphrase,
        &RestoreRequest {
            snapshot: "pn-b",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: xattrs,
                verify_chunks: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(std::fs::read(dest.join("pn-keep.bin")).unwrap(), keep);
    assert!(!dest.join("pn-drop.bin").exists());
}
