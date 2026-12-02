#![allow(clippy::unwrap_used)]
#![allow(clippy::pedantic)]
#![allow(clippy::panic, clippy::indexing_slicing)]
// `set_mtime_secs` calls `utimensat`; SAFETY per block.
#![allow(unsafe_code)]

mod common;

use vykar_core::commands;
use vykar_core::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use vykar_core::compress::Compression;
use vykar_core::config::{ChunkerConfig, EncryptionModeConfig, VykarConfig};
use vykar_core::repo::ChunkerParams;
use vykar_core::repo::control::{CancelToken, FnMutSink};
use vykar_core::repo::pack::PackType;
use vykar_core::repo::{
    EncryptionMode, HostEnv, OpenOptions, Repo, WriteSession, WriteSessionOptions,
};
use vykar_core::snapshot::item::ItemType;
use vykar_storage::local_backend::LocalBackend;
use vykar_types::error::VykarError;

use crate::common::{
    backup_source, init_test_environment, make_test_config, open_local_repo_cached,
};

/// [`common::init_local_repo`] with a write session begun over it.
fn init_local_repo_with_session(dir: &std::path::Path) -> (Repo, WriteSession) {
    let repo = common::init_local_repo(dir);
    let ws = repo.begin_write_session(&WriteSessionOptions::default());
    (repo, ws)
}

#[cfg(unix)]
fn xattr_test_name() -> &'static str {
    "user.vykar.test"
}

#[cfg(unix)]
fn supports_xattrs(dir: &std::path::Path) -> bool {
    let probe = dir.join(".xattr-probe");
    if std::fs::write(&probe, b"probe").is_err() {
        return false;
    }

    let name = xattr_test_name();
    let supported = match xattr::set(&probe, name, b"1") {
        Ok(()) => true,
        Err(_) => false,
    };
    let _ = xattr::remove(&probe, name);
    let _ = std::fs::remove_file(&probe);
    supported
}

/// Probe whether the filesystem accepts a `user.*` xattr set on a *symlink
/// itself* (no-follow). `supports_xattrs` only probes a regular file; Linux
/// forbids `user.*` xattrs on symlinks, so this effectively gates symlink-xattr
/// tests to macOS and skips them cleanly on Linux.
#[cfg(unix)]
fn supports_symlink_xattrs(dir: &std::path::Path) -> bool {
    let link = dir.join(".symlink-xattr-probe");
    let _ = std::fs::remove_file(&link);
    if std::os::unix::fs::symlink("probe-target", &link).is_err() {
        return false;
    }
    // `xattr::set` (xattr 1.6.x) is no-follow → operates on the link itself.
    let ok = xattr::set(&link, xattr_test_name(), b"1").is_ok();
    let _ = std::fs::remove_file(&link);
    ok
}

/// Set a path's mtime (seconds, nanos=0) via `utimensat`. `nofollow` targets a
/// symlink itself (`AT_SYMLINK_NOFOLLOW`).
#[cfg(unix)]
fn set_mtime_secs(path: &std::path::Path, secs: i64, nofollow: bool) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
    let times = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: secs as _,
            tv_nsec: 0,
        },
    ];
    let flags = if nofollow {
        libc::AT_SYMLINK_NOFOLLOW
    } else {
        0
    };
    // SAFETY: c_path is a valid NUL-terminated CString; times is a stack-owned
    // 2-element timespec array; flags is a valid utimensat flag set.
    let ret = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), flags) };
    assert_eq!(ret, 0, "utimensat failed for {}", path.display());
}

#[test]
fn init_store_reopen_read() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    // Init and store chunks
    // Repetitive enough that lz4 shrinks them, so the lz4 decode path runs
    // (an incompressible chunk is stored raw).
    let data1 = b"chunk one data for integration test ".repeat(32);
    let data2 = b"chunk two data for integration test ".repeat(32);
    let (id1, id2) = {
        let (mut repo, mut ws) = init_local_repo_with_session(dir);
        let (id1, _, _) = ws
            .store_chunk(&repo, &data1, Compression::Lz4, PackType::Data)
            .unwrap();
        let (id2, _, _) = ws
            .store_chunk(&repo, &data2, Compression::Lz4, PackType::Data)
            .unwrap();
        // No cfg(test) writer outside the crate: save in an exclusive session.
        commands::util::with_exclusive_session(&mut repo, |w| w.save_session(ws)).unwrap();
        (id1, id2)
    };

    // Reopen and verify
    let repo = open_local_repo_cached(dir, Some(common::TEST_PASSPHRASE));
    assert_eq!(repo.chunk_index().len(), 2);
    let read1 = repo.read_chunk(&id1).unwrap();
    let read2 = repo.read_chunk(&id2).unwrap();
    assert_eq!(read1, data1);
    assert_eq!(read2, data2);
}

#[test]
fn snapshot_list_survives_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("file.txt"), b"reopen-test").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_patterns: Vec<String> = Vec::new();
    let exclude_if_present: Vec<String> = Vec::new();

    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "test-snapshot",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    // Reopen and check snapshot list
    let repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    assert_eq!(repo.manifest().snapshots.len(), 1);
    assert_eq!(repo.manifest().snapshots[0].name, "test-snapshot");
}

#[test]
fn init_rejects_odd_chunker_parameters_without_writing_config() {
    for (min_size, avg_size, max_size) in [(257, 1024, 4096), (256, 1025, 4096), (256, 1024, 4095)]
    {
        let tmp = tempfile::tempdir().unwrap();
        let mut config = make_test_config(tmp.path());
        config.chunker = ChunkerConfig {
            min_size,
            avg_size,
            max_size,
        };
        let error = commands::init::run(&config, common::pass(&config))
            .err()
            .unwrap();
        assert!(error.to_string().contains("must be even"), "{error}");
        assert!(!tmp.path().join("config").exists());
    }
}

#[test]
fn init_rejects_min_pack_size_above_max_without_writing_config() {
    let tmp = tempfile::tempdir().unwrap();
    let mut config = make_test_config(tmp.path());
    config.repository.min_pack_size = 64 * 1024 * 1024;
    config.repository.max_pack_size = 32 * 1024 * 1024;
    let error = commands::init::run(&config, common::pass(&config))
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("exceeds max_pack_size"),
        "{error}"
    );
    assert!(!tmp.path().join("config").exists());
}

#[test]
fn backup_rejects_stored_invalid_chunker_parameters_but_restore_still_works() {
    for (expected, chunker) in [
        (
            "chunker.min_size must be even",
            ChunkerParams {
                min_size: 257,
                avg_size: 1024,
                max_size: 4096,
            },
        ),
        (
            "chunker.avg_size must be even",
            ChunkerParams {
                min_size: 256,
                avg_size: 1025,
                max_size: 4096,
            },
        ),
        (
            "chunker.max_size must be even",
            ChunkerParams {
                min_size: 256,
                avg_size: 1024,
                max_size: 4095,
            },
        ),
        // `config` is unauthenticated: out-of-range values reach FastCDC
        // unless backup checks them.
        (
            "chunker.min_size must be in",
            ChunkerParams {
                min_size: 0,
                avg_size: 1024,
                max_size: 4096,
            },
        ),
        (
            "chunker.max_size must be in",
            ChunkerParams {
                min_size: 256,
                avg_size: 1024,
                max_size: 64 * 1024 * 1024,
            },
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("repo");
        let source_dir = tmp.path().join("source");
        std::fs::create_dir_all(&source_dir).unwrap();
        let payload = b"existing snapshot remains readable";
        std::fs::write(source_dir.join("file.txt"), payload).unwrap();
        let mut config = make_test_config(&repo_dir);
        common::init_repo(&config);
        backup_source(
            &config,
            &source_dir,
            "source",
            "before",
            common::pass(&config),
            false,
        );

        // Simulate parameters written by an older binary in a temporary repo.
        // The application config deliberately keeps even defaults, proving
        // that backup checks persisted values rather than just YAML values.
        let config_path = repo_dir.join("config");
        let mut stored =
            vykar_core::repo::RepoConfig::decode(&std::fs::read(&config_path).unwrap())
                .unwrap()
                .into_repo_config();
        stored.chunker_params = chunker;
        let config_bytes = stored.encode().unwrap();
        std::fs::write(&config_path, &config_bytes).unwrap();

        let source_paths = vec![source_dir.to_string_lossy().into_owned()];
        for threads in [1, 2] {
            config.limits.threads = threads;
            let error = commands::backup::run(
                &config,
                commands::backup::BackupRequest {
                    snapshot_name: "rejected",
                    passphrase: Some(common::TEST_PASSPHRASE),
                    source_paths: &source_paths,
                    source_label: "source",
                    exclude_patterns: &[],
                    exclude_if_present: &[],
                    one_file_system: true,
                    git_ignore: false,
                    xattrs_enabled: false,
                    compression: Compression::None,
                    command_dumps: &[],
                    verbose: false,
                },
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains(expected), "{error}");
            assert!(error.contains("stored repository"), "{error}");
            assert_eq!(std::fs::read(&config_path).unwrap(), config_bytes);
            assert_eq!(
                std::fs::read_dir(repo_dir.join("sessions"))
                    .unwrap()
                    .count(),
                0,
                "rejected backup must deregister its session"
            );
        }

        let repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        assert_eq!(repo.manifest().snapshots.len(), 1);
        assert_eq!(repo.manifest().snapshots[0].name, "before");
        drop(repo);
        let dest = tmp.path().join("restored");
        commands::restore::run(
            &config,
            common::pass(&config),
            &RestoreRequest {
                snapshot: "before",
                dest: dest.to_str().unwrap(),
                selection: RestoreSelection::All,
                options: RestoreOptions {
                    verify_chunks: true,
                    ..Default::default()
                },
            },
            None,
            &CancelToken::new(),
        )
        .unwrap();
        assert_eq!(std::fs::read(dest.join("file.txt")).unwrap(), payload);
    }
}

/// The quick benchmark (`with_quick_cipher_selection`) runs the same selection path as
/// the production one.
#[test]
fn init_auto_mode_persists_concrete_encryption_mode() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();

    let mut config = make_test_config(&repo_dir);
    config.encryption.mode = EncryptionModeConfig::Auto;

    let repo = vykar_core::testing::with_cheap_kdf(|| {
        vykar_core::testing::with_quick_cipher_selection(|| {
            commands::init::run(&config, Some("test-passphrase"))
        })
    })
    .unwrap();
    let selected = repo.config().encryption.clone();
    assert!(matches!(
        selected,
        EncryptionMode::Aes256Gcm | EncryptionMode::Chacha20Poly1305
    ));
    drop(repo);

    let storage = Box::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap());
    let reopened = Repo::open(
        storage,
        Some("test-passphrase"),
        None,
        OpenOptions::new().with_index(),
    )
    .unwrap();
    assert_eq!(reopened.config().encryption, selected);
}

#[test]
fn backup_exclude_if_present_skips_marked_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(source_dir.join("keep")).unwrap();
    std::fs::create_dir_all(source_dir.join("skip")).unwrap();
    std::fs::write(source_dir.join("keep").join("keep.txt"), b"keep").unwrap();
    std::fs::write(source_dir.join("skip").join("skip.txt"), b"skip").unwrap();
    std::fs::write(source_dir.join("skip").join(".nobackup"), b"").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present = vec![".nobackup".to_string()];
    let exclude_patterns: Vec<String> = Vec::new();

    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-marker",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 1);
}

#[test]
fn backup_git_ignore_respected_when_enabled() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(source_dir.join("target")).unwrap();
    std::fs::write(source_dir.join(".gitignore"), b"target/\n").unwrap();
    std::fs::write(source_dir.join("keep.txt"), b"keep").unwrap();
    std::fs::write(source_dir.join("target").join("ignored.txt"), b"ignore me").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let stats_without_gitignore = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-no-gitignore",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    let stats_with_gitignore = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-with-gitignore",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: true,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats_without_gitignore.nfiles, 3);
    assert_eq!(stats_with_gitignore.nfiles, 2);
}

#[test]
fn backup_deduplicates_identical_files_and_extracts_correctly() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let payload: Vec<u8> = (0u32..512 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("a.bin"), &payload).unwrap();
    std::fs::write(source_dir.join("b.bin"), &payload).unwrap();

    let mut config = make_test_config(&repo_dir);
    config.chunker = ChunkerConfig {
        min_size: 8 * 1024,
        avg_size: 16 * 1024,
        max_size: 64 * 1024,
    };

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();
    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-dedup",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 2);
    assert!(stats.deduplicated_size > 0);
    assert!(stats.deduplicated_size < stats.compressed_size);

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-dedup", &CancelToken::new()).unwrap();
    let file_items: Vec<_> = items
        .iter()
        .filter(|item| item.entry_type == ItemType::RegularFile)
        .collect();
    assert_eq!(file_items.len(), 2);

    let first_ids: Vec<_> = file_items[0].chunks.iter().map(|c| c.id).collect();
    let second_ids: Vec<_> = file_items[1].chunks.iter().map(|c| c.id).collect();
    assert!(!first_ids.is_empty());
    assert_eq!(first_ids, second_ids);

    // Every shared chunk has its entry.
    for chunk_id in first_ids {
        assert!(repo.chunk_index().contains(&chunk_id));
    }

    let restore_dir = tmp.path().join("restore");
    let extract_stats = commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-dedup",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: config.xattrs.enabled,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(extract_stats.files, 2);

    assert_eq!(std::fs::read(restore_dir.join("a.bin")).unwrap(), payload);
    assert_eq!(std::fs::read(restore_dir.join("b.bin")).unwrap(), payload);
}

#[test]
fn backup_run_with_progress_emits_events_and_final_stats() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("one.txt"), b"one").unwrap();
    std::fs::write(source_dir.join("two.txt"), b"two").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let mut events = Vec::new();
    let mut on_progress = |event| events.push(event);

    let stats = commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-progress",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
        Some(&FnMutSink::new(&mut on_progress)),
        &CancelToken::new(),
    )
    .unwrap()
    .stats;

    let file_started_count = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                commands::backup::BackupProgressEvent::FileStarted { .. }
            )
        })
        .count();
    assert_eq!(file_started_count, 2);

    let final_stats_event = events
        .iter()
        .rev()
        .find_map(|event| match event {
            commands::backup::BackupProgressEvent::StatsUpdated {
                nfiles,
                original_size,
                compressed_size,
                deduplicated_size,
                ..
            } => Some((
                *nfiles,
                *original_size,
                *compressed_size,
                *deduplicated_size,
            )),
            _ => None,
        })
        .expect("expected at least one StatsUpdated event");

    assert_eq!(final_stats_event.0, stats.nfiles);
    assert_eq!(final_stats_event.1, stats.original_size);
    assert_eq!(final_stats_event.2, stats.compressed_size);
    assert_eq!(final_stats_event.3, stats.deduplicated_size);
}

/// Progress names only files whose content is read: on a second backup the
/// unchanged file is a cache hit (`reused: true`, its final `StatsUpdated`
/// names no file) and the changed one is read (`reused: false`).
#[test]
fn backup_progress_marks_cache_hits_as_reused() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::write(source_dir.join("same.txt"), b"unchanged content").unwrap();
    std::fs::write(source_dir.join("changed.txt"), b"first").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();
    let run = |snapshot_name: &str| {
        let mut events = Vec::new();
        let mut on_progress = |event| events.push(event);
        commands::backup::run_with_progress(
            &config,
            commands::backup::BackupRequest {
                snapshot_name,
                passphrase: Some(common::TEST_PASSPHRASE),
                source_paths: &source_paths,
                source_label: "source",
                exclude_patterns: &exclude_patterns,
                exclude_if_present: &exclude_if_present,
                one_file_system: true,
                git_ignore: false,
                xattrs_enabled: config.xattrs.enabled,
                compression: Compression::None,
                command_dumps: &[],
                verbose: false,
            },
            Some(&FnMutSink::new(&mut on_progress)),
            &CancelToken::new(),
        )
        .unwrap();
        events
    };

    let started = |events: &[commands::backup::BackupProgressEvent]| -> Vec<(String, bool)> {
        let mut v: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                commands::backup::BackupProgressEvent::FileStarted { path, reused } => {
                    Some((path.rsplit('/').next().unwrap().to_owned(), *reused))
                }
                _ => None,
            })
            .collect();
        v.sort();
        v
    };
    let named = |events: &[commands::backup::BackupProgressEvent]| -> Vec<String> {
        let mut v: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                commands::backup::BackupProgressEvent::StatsUpdated {
                    current_file: Some(f),
                    ..
                } => Some(f.rsplit('/').next().unwrap().to_owned()),
                _ => None,
            })
            .collect();
        v.sort();
        v
    };

    let first = run("snap-1");
    assert_eq!(
        started(&first),
        vec![("changed.txt".into(), false), ("same.txt".into(), false)]
    );
    assert_eq!(named(&first), vec!["changed.txt", "same.txt"]);

    std::fs::write(source_dir.join("changed.txt"), b"second, longer").unwrap();
    let second = run("snap-2");
    assert_eq!(
        started(&second),
        vec![("changed.txt".into(), false), ("same.txt".into(), true)]
    );
    assert_eq!(named(&second), vec!["changed.txt"]);
}

/// Backing up a source containing a Unix socket (a file type vykar's data
/// model can't represent) must warn-only: emit a `Warning` event naming the
/// socket, but leave `stats.errors == 0` and `is_partial == false` so the
/// backup still reports full success. Exercised at one and two workers.
#[test]
#[cfg(unix)]
fn backup_warns_but_does_not_fail_on_unsupported_special_file() {
    fn run_case(threads: usize, snapshot_name: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("repo");
        let source_dir = tmp.path().join("source");
        std::fs::create_dir_all(&source_dir).unwrap();
        // A normal file so the snapshot has real content too.
        std::fs::write(source_dir.join("regular.txt"), b"data").unwrap();
        // A Unix socket — unrepresentable in vykar's ItemType.
        let sock_path = source_dir.join("daemon.sock");
        let listener = match std::os::unix::net::UnixListener::bind(&sock_path) {
            Ok(l) => l,
            // Skip when the socket fixture can't be created: restricted
            // sandbox (EPERM) or a tempdir path too long for the ~104-byte
            // sun_path limit on macOS (EINVAL).
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput
                ) =>
            {
                return;
            }
            Err(e) => panic!("unexpected bind error: {e}"),
        };
        let _listener = listener;

        let mut config = make_test_config(&repo_dir);
        config.limits.threads = threads;
        common::init_repo(&config);

        let source_paths = vec![source_dir.to_string_lossy().to_string()];
        let exclude_patterns: Vec<String> = Vec::new();
        let exclude_if_present: Vec<String> = Vec::new();

        let mut events = Vec::new();
        let mut on_progress = |event| events.push(event);

        let outcome = commands::backup::run_with_progress(
            &config,
            commands::backup::BackupRequest {
                snapshot_name,
                passphrase: Some(common::TEST_PASSPHRASE),
                source_paths: &source_paths,
                source_label: "source",
                exclude_patterns: &exclude_patterns,
                exclude_if_present: &exclude_if_present,
                one_file_system: true,
                git_ignore: false,
                xattrs_enabled: config.xattrs.enabled,
                compression: Compression::None,
                command_dumps: &[],
                verbose: false,
            },
            Some(&FnMutSink::new(&mut on_progress)),
            &CancelToken::new(),
        )
        .unwrap();

        // (a) A per-entry warning naming the socket must have been emitted.
        let warned = events.iter().any(|event| match event {
            commands::backup::BackupProgressEvent::Warning { message } => {
                message.contains("socket") && message.contains("daemon.sock")
            }
            _ => false,
        });
        assert!(
            warned,
            "threads={threads}: expected a Warning event naming the skipped socket, got {events:?}"
        );

        // (b) The warn-only guarantee: no errors counted, backup not partial.
        assert_eq!(
            outcome.stats.errors, 0,
            "threads={threads}: unsupported special files must not count as errors"
        );
        assert!(
            !outcome.is_partial,
            "threads={threads}: backup must report full success"
        );

        // The regular file alongside the socket must still have been backed up.
        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, snapshot_name, &CancelToken::new())
                .unwrap();
        assert!(
            items.iter().any(|i| i.path.ends_with("regular.txt")),
            "threads={threads}: the regular file must still be in the snapshot"
        );
    }

    // One and two workers.
    run_case(2, "snap-socket-pipeline");
    run_case(1, "snap-socket-one-thread");
}

#[test]
#[cfg(unix)]
fn backup_and_restore_preserves_file_xattrs_when_enabled() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    if !supports_xattrs(&source_dir) {
        return;
    }

    let source_file = source_dir.join("file.txt");
    std::fs::write(&source_file, b"hello xattrs").unwrap();

    let attr_name = xattr_test_name();
    let attr_value = b"vykar-value".to_vec();
    xattr::set(&source_file, attr_name, &attr_value).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-xattrs",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: true,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-xattrs", &CancelToken::new()).unwrap();
    let item = items.iter().find(|i| i.path == "file.txt").unwrap();
    let stored = item
        .xattrs
        .as_ref()
        .and_then(|map| map.get(attr_name))
        .cloned();
    assert_eq!(stored, Some(attr_value.clone()));

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-xattrs",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored_file = restore_dir.join("file.txt");
    let restored = xattr::get(&restored_file, attr_name).unwrap();
    assert_eq!(restored, Some(attr_value));
}

#[test]
#[cfg(unix)]
fn backup_skips_xattrs_when_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    if !supports_xattrs(&source_dir) {
        return;
    }

    let source_file = source_dir.join("file.txt");
    std::fs::write(&source_file, b"hello xattrs").unwrap();

    let attr_name = xattr_test_name();
    xattr::set(&source_file, attr_name, b"vykar-value").unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-no-xattrs",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-no-xattrs", &CancelToken::new())
            .unwrap();
    let item = items.iter().find(|i| i.path == "file.txt").unwrap();
    assert!(item.xattrs.is_none());
}

// ---------------------------------------------------------------------------
// Hard-link preservation (Unix). Regular files sharing one inode are
// regrouped at restore so they share an inode again; each node still carries
// its own chunks, so partial restores and lone-survivor groups degrade to
// normal files.
// ---------------------------------------------------------------------------

/// Run a one-shot backup of `sources` into the repo. Helper for the hard-link
/// tests below.
#[cfg(unix)]
fn backup_sources(config: &VykarConfig, snapshot_name: &str, sources: &[String]) {
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();
    commands::backup::run(
        config,
        commands::backup::BackupRequest {
            snapshot_name,
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: sources,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();
}

/// Scenario 1: a 2-link group restores to two paths that share one inode, both
/// report `nlink == 2`, and content is identical.
#[test]
#[cfg(unix)]
fn backup_and_restore_preserves_hard_links() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let a = source_dir.join("a.txt");
    std::fs::write(&a, b"hard-linked-content").unwrap();
    let b = source_dir.join("b.txt");
    std::fs::hard_link(&a, &b).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    let sources = vec![source_dir.to_string_lossy().to_string()];
    backup_sources(&config, "snap-hl", &sources);

    // Both items carry the same hardlink key.
    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-hl", &CancelToken::new()).unwrap();
    let a_item = items.iter().find(|i| i.path == "a.txt").unwrap();
    let b_item = items.iter().find(|i| i.path == "b.txt").unwrap();
    assert!(a_item.hardlink.is_some());
    assert_eq!(a_item.hardlink, b_item.hardlink);

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-hl",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let ra = restore_dir.join("a.txt");
    let rb = restore_dir.join("b.txt");
    let ma = std::fs::metadata(&ra).unwrap();
    let mb = std::fs::metadata(&rb).unwrap();
    assert_eq!(ma.ino(), mb.ino(), "restored links must share one inode");
    assert_eq!(ma.nlink(), 2, "shared inode must report nlink == 2");
    assert_eq!(std::fs::read(&ra).unwrap(), b"hard-linked-content");
    assert_eq!(std::fs::read(&rb).unwrap(), b"hard-linked-content");
}

/// Scenario 2: with the representative filtered out by `--pattern`, an included
/// link still restores correctly from its own chunks (self-materialized).
#[test]
#[cfg(unix)]
fn restore_pattern_excluding_representative_restores_link_from_own_chunks() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(repo_dir.as_path()).unwrap();
    std::fs::create_dir_all(source_dir.join("drop")).unwrap();
    std::fs::create_dir_all(source_dir.join("keep")).unwrap();

    let a = source_dir.join("drop/a.txt");
    std::fs::write(&a, b"shared-body").unwrap();
    let b = source_dir.join("keep/b.txt");
    std::fs::hard_link(&a, &b).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    let sources = vec![source_dir.to_string_lossy().to_string()];
    backup_sources(&config, "snap-hl-partial", &sources);

    let restore_dir = tmp.path().join("restore");
    // `*` spans `/` (literal_separator(false)), so "keep*" selects keep/b.txt
    // and excludes drop/a.txt (the would-be representative).
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-hl-partial",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::Pattern("keep*"),
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    assert!(!restore_dir.join("drop").exists(), "drop/ must be excluded");
    let rb = restore_dir.join("keep/b.txt");
    assert_eq!(
        std::fs::read(&rb).unwrap(),
        b"shared-body",
        "the lone surviving member self-materializes"
    );
}

/// Scenario 3: a file with `nlink > 1` whose only in-set member is backed up
/// (its sibling link lives outside the source) restores as a normal standalone
/// file — there is no group sibling to link to.
#[test]
#[cfg(unix)]
fn restore_single_in_set_hardlink_is_standalone_file() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let outside_dir = tmp.path().join("outside");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();

    // The inode has two links, but only `in_set.txt` is under the source.
    let outside = outside_dir.join("external.txt");
    std::fs::write(&outside, b"only-one-in-set").unwrap();
    let in_set = source_dir.join("in_set.txt");
    std::fs::hard_link(&outside, &in_set).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    let sources = vec![source_dir.to_string_lossy().to_string()];
    backup_sources(&config, "snap-hl-single", &sources);

    // The item records hardlink (nlink > 1) but is the only member in the set.
    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-hl-single", &CancelToken::new())
            .unwrap();
    let item = items.iter().find(|i| i.path == "in_set.txt").unwrap();
    assert!(item.hardlink.is_some());

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-hl-single",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("in_set.txt");
    assert_eq!(std::fs::read(&restored).unwrap(), b"only-one-in-set");
    assert_eq!(
        std::fs::metadata(&restored).unwrap().nlink(),
        1,
        "a lone in-set member restores as a standalone file"
    );
}

/// Scenario 4: a hard-link group that spans two source roots is relinked after
/// restore — `(dev, ino)` grouping is plan-global, not per-source. Paths are
/// prefix-disambiguated under multi-source naming, so we assert on inode
/// sharing among restored files rather than on exact paths.
#[test]
#[cfg(unix)]
fn restore_relinks_cross_source_hard_link_group() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let src_a = tmp.path().join("srcA");
    let src_b = tmp.path().join("srcB");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&src_a).unwrap();
    std::fs::create_dir_all(&src_b).unwrap();

    let a = src_a.join("file.txt");
    std::fs::write(&a, b"cross-source-body").unwrap();
    let b = src_b.join("file.txt");
    std::fs::hard_link(&a, &b).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    let sources = vec![
        src_a.to_string_lossy().to_string(),
        src_b.to_string_lossy().to_string(),
    ];
    backup_sources(&config, "snap-hl-cross", &sources);

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-hl-cross",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    // Collect inodes of every restored regular file with the shared body.
    let mut inodes = std::collections::HashSet::new();
    let mut count = 0;
    for entry in walkdir_files(&restore_dir) {
        if std::fs::read(&entry).unwrap() == b"cross-source-body" {
            inodes.insert(std::fs::metadata(&entry).unwrap().ino());
            count += 1;
        }
    }
    assert_eq!(count, 2, "both cross-source members must be restored");
    assert_eq!(inodes.len(), 1, "both members must share one inode");
}

/// Scenario 5: a second backup of an unchanged hard-linked file (a cache hit)
/// still records `hardlink: Some(..)` and restores as a link.
#[test]
#[cfg(unix)]
fn second_backup_cache_hit_preserves_hard_link() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let a = source_dir.join("a.txt");
    std::fs::write(&a, b"cache-hit-body").unwrap();
    let b = source_dir.join("b.txt");
    std::fs::hard_link(&a, &b).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    let sources = vec![source_dir.to_string_lossy().to_string()];
    backup_sources(&config, "snap-hl-1", &sources);
    // Second backup of the unchanged tree: file bodies hit the local cache.
    backup_sources(&config, "snap-hl-2", &sources);

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-hl-2", &CancelToken::new()).unwrap();
    let a_item = items.iter().find(|i| i.path == "a.txt").unwrap();
    let b_item = items.iter().find(|i| i.path == "b.txt").unwrap();
    assert!(
        a_item.hardlink.is_some() && a_item.hardlink == b_item.hardlink,
        "cache-hit second backup must still record the hardlink group"
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-hl-2",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let ma = std::fs::metadata(restore_dir.join("a.txt")).unwrap();
    let mb = std::fs::metadata(restore_dir.join("b.txt")).unwrap();
    assert_eq!(ma.ino(), mb.ino(), "cache-hit restore must still relink");
}

/// Minimal recursive file walker for the cross-source inode check (avoids a
/// dev-dependency on the `walkdir` crate in the integration target).
#[cfg(unix)]
fn walkdir_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file() {
                out.push(path);
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Restore metadata fidelity (F1 uid/gid is privileged; F2 dir mtime, F5
// symlink mtime, deferred dir mode, and xattrs-before-chmod are non-root).
// ---------------------------------------------------------------------------

/// F2: a directory's captured mtime is restored (it is no longer re-bumped by
/// child writes, because the deepest-first dir pass sets it last).
#[test]
#[cfg(unix)]
fn backup_and_restore_preserves_directory_mtime() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let inner = source_dir.join("subdir");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&inner).unwrap();
    std::fs::write(inner.join("f.txt"), b"hi").unwrap();

    // Set the child first, then the directory, so the source dir's mtime is the
    // value we expect after restore.
    let past: i64 = 1_500_000_000; // 2017-07-14
    set_mtime_secs(&inner.join("f.txt"), past, false);
    set_mtime_secs(&inner, past, false);

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-dirmtime",
        common::pass(&config),
        false,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-dirmtime",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("subdir");
    assert_eq!(
        std::fs::metadata(&restored).unwrap().mtime(),
        past,
        "directory mtime not restored"
    );
}

/// F5: a symlink's own mtime is restored (proves `AT_SYMLINK_NOFOLLOW`).
#[test]
#[cfg(unix)]
fn backup_and_restore_preserves_symlink_mtime() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::os::unix::fs::symlink("some-target", source_dir.join("link")).unwrap();

    let past: i64 = 1_400_000_000; // 2014
    set_mtime_secs(&source_dir.join("link"), past, true);

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-symmtime",
        common::pass(&config),
        false,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-symmtime",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("link");
    let meta = std::fs::symlink_metadata(&restored).unwrap();
    assert!(meta.file_type().is_symlink());
    assert_eq!(meta.mtime(), past, "symlink mtime not restored (no-follow)");
}

/// F5 correction: a `user.*` xattr set on the symlink *itself* round-trips onto
/// the restored symlink and is not applied to the target. Gated on
/// `supports_symlink_xattrs` → effectively macOS-only.
#[test]
#[cfg(unix)]
fn backup_and_restore_preserves_symlink_xattrs() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    if !supports_symlink_xattrs(&source_dir) {
        return;
    }

    // A real target file the symlink points at — must NOT receive the xattr.
    std::fs::write(source_dir.join("target.txt"), b"payload").unwrap();
    let link = source_dir.join("link");
    std::os::unix::fs::symlink("target.txt", &link).unwrap();
    let attr_name = xattr_test_name();
    let attr_value = b"on-the-link".to_vec();
    xattr::set(&link, attr_name, &attr_value).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-symxattr",
        common::pass(&config),
        true,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-symxattr",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored_link = restore_dir.join("link");
    assert!(
        restored_link
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    // The xattr is on the link.
    assert_eq!(
        xattr::get(&restored_link, attr_name).unwrap(),
        Some(attr_value)
    );
    // The target did not receive it.
    assert_eq!(
        xattr::get(restore_dir.join("target.txt"), attr_name).unwrap(),
        None
    );
}

/// Deferred dir mode regression: a read-only (`0o555`) directory containing a
/// file restores without EACCES and lands at the captured mode.
#[test]
#[cfg(unix)]
fn restore_populates_readonly_directory() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let ro = source_dir.join("ro");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&ro).unwrap();
    std::fs::write(ro.join("inside.txt"), b"contents").unwrap();
    std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o555)).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-rodir",
        common::pass(&config),
        false,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-rodir",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("ro");
    assert_eq!(
        std::fs::read(restored.join("inside.txt")).unwrap(),
        b"contents"
    );
    let mode = std::fs::metadata(&restored).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o555, "read-only dir final mode not restored");
}

/// xattrs-before-chmod regression (file): a `0o444` file carrying a `user.*`
/// xattr restores with BOTH the xattr and the final read-only mode. With
/// chmod-first the owner gets EACCES on `setxattr` and the xattr is dropped.
#[test]
#[cfg(unix)]
fn restore_readonly_file_keeps_xattr_and_mode() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    if !supports_xattrs(&source_dir) {
        return;
    }

    let file = source_dir.join("ro.txt");
    std::fs::write(&file, b"data").unwrap();
    let attr_name = xattr_test_name();
    let attr_value = b"survives-chmod".to_vec();
    xattr::set(&file, attr_name, &attr_value).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-rofile-xattr",
        common::pass(&config),
        true,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-rofile-xattr",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("ro.txt");
    assert_eq!(
        xattr::get(&restored, attr_name).unwrap(),
        Some(attr_value),
        "xattr dropped on read-only file (chmod ran before setxattr?)"
    );
    let mode = std::fs::metadata(&restored).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o444, "final mode not applied after xattrs");
}

/// xattrs-before-chmod regression (dir): a `0o555` directory carrying a
/// `user.*` xattr restores with BOTH the xattr and the final mode.
#[test]
#[cfg(unix)]
fn restore_readonly_dir_keeps_xattr_and_mode() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let rodir = source_dir.join("rodir");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&rodir).unwrap();

    if !supports_xattrs(&source_dir) {
        return;
    }

    let attr_name = xattr_test_name();
    let attr_value = b"dir-xattr".to_vec();
    xattr::set(&rodir, attr_name, &attr_value).unwrap();
    std::fs::set_permissions(&rodir, std::fs::Permissions::from_mode(0o555)).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);
    backup_source(
        &config,
        &source_dir,
        "source",
        "snap-rodir-xattr",
        common::pass(&config),
        true,
    );

    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-rodir-xattr",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: true,
                ..Default::default()
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let restored = restore_dir.join("rodir");
    assert_eq!(
        xattr::get(&restored, attr_name).unwrap(),
        Some(attr_value),
        "xattr dropped on read-only dir (chmod ran before setxattr?)"
    );
    let mode = std::fs::metadata(&restored).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o555, "final dir mode not applied after xattrs");
}

#[test]
fn file_cache_persists_and_matches_snapshot_items() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let payload_a: Vec<u8> = (0u32..256 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("a.bin"), &payload_a).unwrap();
    std::fs::write(source_dir.join("b.bin"), b"small file").unwrap();

    let mut config = make_test_config(&repo_dir);
    config.chunker = ChunkerConfig {
        min_size: 8 * 1024,
        avg_size: 16 * 1024,
        max_size: 64 * 1024,
    };

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    // First backup — populates the file cache.
    let stats1 = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-1",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;
    assert_eq!(stats1.nfiles, 2);
    assert!(
        stats1.deduplicated_size > 0,
        "first backup should store new data"
    );

    // Verify file cache was persisted and its chunk_refs match the snapshot.
    {
        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, "snap-1", &CancelToken::new()).unwrap();
        let files: Vec<_> = items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .collect();
        assert_eq!(files.len(), 2);

        // Cache keys are canonicalized (matches walker behavior).
        let canonical_source = std::fs::canonicalize(&source_dir).unwrap();
        let canonical_roots = vec![canonical_source.to_string_lossy().to_string()];

        // Set up the active section for lookup (keyed by canonical roots).
        repo.file_cache_mut()
            .activate_for_walk_roots(&canonical_roots);

        // Each file's cache entry should be findable via lookup with matching metadata.
        for file_item in &files {
            let abs_path = canonical_source.join(&file_item.path);
            let abs_str = abs_path.to_str().unwrap();
            let meta = std::fs::symlink_metadata(&abs_path).unwrap();
            let ft = meta.file_type();
            let ms = vykar_core::platform::fs::summarize_metadata(&meta, &ft);
            let cached_refs = repo
                .file_cache()
                .lookup(
                    abs_str,
                    ms.device,
                    ms.inode,
                    ms.mtime_ns,
                    ms.ctime_ns,
                    ms.size,
                )
                .unwrap_or_else(|| panic!("cache should have entry for {}", file_item.path));
            let cached_ids: Vec<_> = cached_refs.as_slice().iter().map(|c| c.id).collect();
            let snap_ids: Vec<_> = file_item.chunks.iter().map(|c| c.id).collect();
            assert_eq!(
                cached_ids, snap_ids,
                "cache chunk_refs should match snapshot for {}",
                file_item.path
            );
        }
    }

    // Second backup — unchanged files. Produces identical snapshot.
    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-2",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items1 =
        commands::list::load_snapshot_items(&mut repo, "snap-1", &CancelToken::new()).unwrap();
    let items2 =
        commands::list::load_snapshot_items(&mut repo, "snap-2", &CancelToken::new()).unwrap();
    let files1: Vec<_> = items1
        .iter()
        .filter(|i| i.entry_type == ItemType::RegularFile)
        .collect();
    let files2: Vec<_> = items2
        .iter()
        .filter(|i| i.entry_type == ItemType::RegularFile)
        .collect();
    for (f1, f2) in files1.iter().zip(files2.iter()) {
        let ids1: Vec<_> = f1.chunks.iter().map(|c| c.id).collect();
        let ids2: Vec<_> = f2.chunks.iter().map(|c| c.id).collect();
        assert_eq!(
            ids1, ids2,
            "unchanged file {} should have same chunks",
            f1.path
        );
    }

    // Every chunk has its entry.
    for file_item in &files1 {
        for cr in &file_item.chunks {
            assert!(repo.chunk_index().contains(&cr.id), "chunk {}", cr.id);
        }
    }
}

#[test]
fn file_cache_misses_on_modified_file() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let payload: Vec<u8> = (0u32..256 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("unchanged.bin"), &payload).unwrap();
    std::fs::write(source_dir.join("modified.bin"), &payload).unwrap();

    let mut config = make_test_config(&repo_dir);
    config.chunker = ChunkerConfig {
        min_size: 8 * 1024,
        avg_size: 16 * 1024,
        max_size: 64 * 1024,
    };

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    // First backup.
    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-1",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    // Collect chunk IDs from the first snapshot.
    let snap1_chunks: std::collections::HashMap<String, Vec<_>> = {
        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, "snap-1", &CancelToken::new()).unwrap();
        items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .map(|i| (i.path.clone(), i.chunks.iter().map(|c| c.id).collect()))
            .collect()
    };

    // Modify one file with completely different content.
    let new_payload: Vec<u8> = (0u32..256 * 1024).map(|i| (i % 199) as u8).collect();
    std::fs::write(source_dir.join("modified.bin"), &new_payload).unwrap();

    // Second backup — cache should miss on modified.bin, hit on unchanged.bin.
    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-2",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items2 =
        commands::list::load_snapshot_items(&mut repo, "snap-2", &CancelToken::new()).unwrap();
    let files2: std::collections::HashMap<String, Vec<_>> = items2
        .iter()
        .filter(|i| i.entry_type == ItemType::RegularFile)
        .map(|i| (i.path.clone(), i.chunks.iter().map(|c| c.id).collect()))
        .collect();

    // unchanged.bin should have the same chunks.
    assert_eq!(
        snap1_chunks["unchanged.bin"], files2["unchanged.bin"],
        "unchanged file should keep the same chunks"
    );

    // modified.bin should have different chunks.
    assert_ne!(
        snap1_chunks["modified.bin"], files2["modified.bin"],
        "modified file should have new chunks"
    );

    // The cache should now reflect the new content for modified.bin.
    // Cache keys are canonicalized (matches walker behavior).
    let canonical_source = std::fs::canonicalize(&source_dir).unwrap();
    let canonical_roots = vec![canonical_source.to_string_lossy().to_string()];
    repo.file_cache_mut()
        .activate_for_walk_roots(&canonical_roots);
    let abs_modified = canonical_source.join("modified.bin");
    let abs_str = abs_modified.to_str().unwrap();
    let meta = std::fs::symlink_metadata(&abs_modified).unwrap();
    let ft = meta.file_type();
    let ms = vykar_core::platform::fs::summarize_metadata(&meta, &ft);
    let cached_refs = repo
        .file_cache()
        .lookup(
            abs_str,
            ms.device,
            ms.inode,
            ms.mtime_ns,
            ms.ctime_ns,
            ms.size,
        )
        .expect("cache should have entry for modified.bin after re-backup");
    let cached_ids: Vec<_> = cached_refs.as_slice().iter().map(|c| c.id).collect();
    assert_eq!(
        cached_ids, files2["modified.bin"],
        "cache should be updated with new chunks for modified.bin"
    );
}

#[test]
fn info_reports_repository_statistics() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let payload: Vec<u8> = (0u32..256 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("a.bin"), &payload).unwrap();
    std::fs::write(source_dir.join("b.bin"), &payload).unwrap();

    let mut config = make_test_config(&repo_dir);
    config.chunker = ChunkerConfig {
        min_size: 8 * 1024,
        avg_size: 16 * 1024,
        max_size: 64 * 1024,
    };

    common::init_repo(&config);

    let empty = commands::info::run(&config, common::pass(&config)).unwrap();
    assert_eq!(empty.snapshot_count, 0);
    assert!(empty.last_snapshot_at.is_none());
    assert_eq!(empty.original_size, 0);
    assert_eq!(empty.compressed_size, 0);
    assert_eq!(empty.deduplicated_size, 0);
    assert_eq!(empty.unique_stored_size, 0);
    assert_eq!(empty.referenced_stored_size, None);
    assert_eq!(empty.unique_chunk_count, 0);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();
    let backup_stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-info",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: config.xattrs.enabled,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    let info = commands::info::run(&config, common::pass(&config)).unwrap();
    assert_eq!(info.snapshot_count, 1);
    assert!(info.last_snapshot_at.is_some());
    assert_eq!(info.original_size, backup_stats.original_size);
    assert_eq!(info.compressed_size, backup_stats.compressed_size);
    assert_eq!(info.deduplicated_size, backup_stats.deduplicated_size);
    assert!(info.unique_chunk_count > 0);
    assert!(info.unique_stored_size > 0);
    // Known only once a compact swept.
    assert_eq!(info.referenced_stored_size, None);
    commands::compact::run(
        &config,
        common::pass(&config),
        &commands::compact::CompactRequest {
            threshold: 10.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap();
    let info = commands::info::run(&config, common::pass(&config)).unwrap();
    assert!(info.referenced_stored_size >= Some(info.unique_stored_size));
}

#[test]
#[cfg(unix)]
fn command_dump_backup_and_restore() {
    let repo_dir = tempfile::tempdir().unwrap();
    init_local_repo_with_session(repo_dir.path());
    let config = make_test_config(repo_dir.path());

    let dumps = vec![vykar_core::config::CommandDump {
        name: "hello.txt".to_string(),
        command: "echo hello world".to_string(),
    }];

    // Backup with command dumps only (no source paths)
    let source_paths: Vec<String> = Vec::new();
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-dumps",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "dumps",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &dumps,
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 1);
    assert!(stats.original_size > 0);

    // List snapshot contents — verify vykar-dumps/hello.txt appears
    let mut repo = open_local_repo_cached(repo_dir.path(), Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-dumps", &CancelToken::new()).unwrap();
    let dump_items: Vec<_> = items
        .iter()
        .filter(|i| i.path == "vykar-dumps/hello.txt")
        .collect();
    assert_eq!(dump_items.len(), 1);
    assert_eq!(dump_items[0].entry_type, ItemType::RegularFile);
    assert_eq!(dump_items[0].size, 12); // "hello world\n"

    // Verify the vykar-dumps directory item exists
    let dir_items: Vec<_> = items.iter().filter(|i| i.path == "vykar-dumps").collect();
    assert_eq!(dir_items.len(), 1);
    assert_eq!(dir_items[0].entry_type, ItemType::Directory);

    // Extract and verify file contents
    let extract_dir = tempfile::tempdir().unwrap();
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-dumps",
            dest: extract_dir.path().to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let dump_file = extract_dir.path().join("vykar-dumps/hello.txt");
    assert!(dump_file.exists(), "dump file should exist after restore");
    let contents = std::fs::read_to_string(&dump_file).unwrap();
    assert_eq!(contents, "hello world\n");
}

#[test]
#[cfg(unix)]
fn command_dump_failing_command_aborts_backup() {
    let repo_dir = tempfile::tempdir().unwrap();
    init_local_repo_with_session(repo_dir.path());
    let config = make_test_config(repo_dir.path());

    let dumps = vec![vykar_core::config::CommandDump {
        name: "fail.txt".to_string(),
        command: "false".to_string(),
    }];

    let source_paths: Vec<String> = Vec::new();
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let result = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-fail",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "dumps",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &dumps,
            verbose: false,
        },
    );

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("command_dump 'fail.txt' failed"),
        "unexpected error: {err_msg}"
    );
}

#[test]
#[cfg(unix)]
fn command_dump_mixed_with_files() {
    let repo_dir = tempfile::tempdir().unwrap();
    init_local_repo_with_session(repo_dir.path());
    let config = make_test_config(repo_dir.path());

    // Create a source directory with a regular file
    let source_dir = tempfile::tempdir().unwrap();
    std::fs::write(source_dir.path().join("real.txt"), "real file\n").unwrap();

    let dumps = vec![vykar_core::config::CommandDump {
        name: "dump.txt".to_string(),
        command: "echo dump output".to_string(),
    }];

    let source_paths = vec![source_dir.path().to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-mixed",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "mixed",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &dumps,
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    // Should have both the real file and the dump
    assert_eq!(stats.nfiles, 2);

    let mut repo = open_local_repo_cached(repo_dir.path(), Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-mixed", &CancelToken::new()).unwrap();
    let has_real = items.iter().any(|i| i.path == "real.txt");
    let has_dump = items.iter().any(|i| i.path == "vykar-dumps/dump.txt");
    assert!(has_real, "should contain real.txt");
    assert!(has_dump, "should contain vykar-dumps/dump.txt");

    // Extract and verify both files
    let extract_dir = tempfile::tempdir().unwrap();
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-mixed",
            dest: extract_dir.path().to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    let real_contents = std::fs::read_to_string(extract_dir.path().join("real.txt")).unwrap();
    assert_eq!(real_contents, "real file\n");

    let dump_contents =
        std::fs::read_to_string(extract_dir.path().join("vykar-dumps/dump.txt")).unwrap();
    assert_eq!(dump_contents, "dump output\n");
}

/// Backup 500 small files (1 KiB each) + 1 large file, verify roundtrip.
/// The second backup runs at one thread and hits the file cache of the first.
#[test]
fn backup_many_small_files_plus_large_file_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    // Create 500 small files (1 KiB each) with unique content.
    for i in 0..500 {
        let content: Vec<u8> = (0..1024).map(|j| ((i * 7 + j * 13) % 251) as u8).collect();
        std::fs::write(source_dir.join(format!("small_{i:04}.bin")), &content).unwrap();
    }

    // Create 1 large file (256 KiB).
    let large_payload: Vec<u8> = (0u32..256 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("large.bin"), &large_payload).unwrap();

    let config = make_test_config(&repo_dir);
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    // First backup (default thread count).
    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-small-1",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 501);
    assert!(stats.original_size > 0);

    // Verify all items present in the snapshot.
    {
        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, "snap-small-1", &CancelToken::new())
                .unwrap();
        let files: Vec<_> = items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .collect();
        assert_eq!(files.len(), 501, "all files should be in snapshot");

        // Walk order is name order on every filesystem; the check below only
        // needs the set.
        let mut paths: Vec<_> = items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .map(|i| i.path.clone())
            .collect();
        paths.sort();
        let expected: Vec<String> = {
            let mut v: Vec<_> = (0..500)
                .map(|i| format!("small_{i:04}.bin"))
                .chain(std::iter::once("large.bin".to_string()))
                .collect();
            v.sort();
            v
        };
        assert_eq!(paths, expected, "all expected files should be present");
    }

    // Extract and verify all file contents.
    let restore_dir = tmp.path().join("restore1");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-small-1",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    for i in 0..500 {
        let expected: Vec<u8> = (0..1024).map(|j| ((i * 7 + j * 13) % 251) as u8).collect();
        let restored = std::fs::read(restore_dir.join(format!("small_{i:04}.bin"))).unwrap();
        assert_eq!(restored, expected, "small file {i} content mismatch");
    }
    assert_eq!(
        std::fs::read(restore_dir.join("large.bin")).unwrap(),
        large_payload
    );

    // Second backup at one thread (all cache hits).
    let mut seq_config = make_test_config(&repo_dir);
    seq_config.limits.threads = 1;

    let stats2 = commands::backup::run(
        &seq_config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-small-2",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats2.nfiles, 501);

    // Verify the second snapshot also has correct walk order.
    {
        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, "snap-small-2", &CancelToken::new())
                .unwrap();
        let files: Vec<_> = items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .collect();
        assert_eq!(files.len(), 501);

        let mut paths: Vec<_> = items
            .iter()
            .filter(|i| i.entry_type == ItemType::RegularFile)
            .map(|i| i.path.clone())
            .collect();
        paths.sort();
        let expected: Vec<String> = {
            let mut v: Vec<_> = (0..500)
                .map(|i| format!("small_{i:04}.bin"))
                .chain(std::iter::once("large.bin".to_string()))
                .collect();
            v.sort();
            v
        };
        assert_eq!(
            paths, expected,
            "all expected files should be present (seq)"
        );
    }

    // Extract and verify second snapshot too.
    let restore_dir2 = tmp.path().join("restore2");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-small-2",
            dest: restore_dir2.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    for i in 0..500 {
        let expected: Vec<u8> = (0..1024).map(|j| ((i * 7 + j * 13) % 251) as u8).collect();
        let restored = std::fs::read(restore_dir2.join(format!("small_{i:04}.bin"))).unwrap();
        assert_eq!(restored, expected, "small file {i} content mismatch (seq)");
    }
    assert_eq!(
        std::fs::read(restore_dir2.join("large.bin")).unwrap(),
        large_payload
    );
}

/// Verify pipeline threshold splitting: a file above the large_file_threshold
/// takes the LargeFile (streaming) path while a smaller file takes the
/// ProcessedFile (buffered) path. Both should round-trip correctly.
#[test]
fn backup_pipeline_threshold_splitting_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    // 12 MiB file → should exceed large_file_threshold (LargeFile path).
    let large_payload: Vec<u8> = (0u32..12 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(source_dir.join("large.bin"), &large_payload).unwrap();

    // 2 MiB file → should stay under threshold (ProcessedFile path).
    let small_payload: Vec<u8> = (0u32..2 * 1024 * 1024).map(|i| (i % 199) as u8).collect();
    std::fs::write(source_dir.join("small.bin"), &small_payload).unwrap();

    let mut config = make_test_config(&repo_dir);
    // Two workers.
    config.limits.threads = 2;

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-threshold",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 2);
    assert!(stats.original_size > 0);

    // Extract and verify contents match.
    let restore_dir = tmp.path().join("restore");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-threshold",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    assert_eq!(
        std::fs::read(restore_dir.join("large.bin")).unwrap(),
        large_payload,
        "large file content mismatch after pipeline threshold split"
    );
    assert_eq!(
        std::fs::read(restore_dir.join("small.bin")).unwrap(),
        small_payload,
        "small file content mismatch after pipeline threshold split"
    );
}

/// Verify that the pipeline preserves deterministic walk order even when
/// files have very different processing times.
#[test]
fn backup_pipeline_preserves_walk_order_with_mixed_file_sizes() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::create_dir_all(source_dir.join("dir")).unwrap();

    // Intentionally vary file sizes so worker completion order differs from path order.
    let a_large: Vec<u8> = (0u32..12 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let b_small: Vec<u8> = (0u32..64 * 1024).map(|i| (i % 197) as u8).collect();
    let c_medium: Vec<u8> = (0u32..2 * 1024 * 1024).map(|i| (i % 191) as u8).collect();
    let d_small: Vec<u8> = (0u32..32 * 1024).map(|i| (i % 173) as u8).collect();

    std::fs::write(source_dir.join("a-large.bin"), &a_large).unwrap();
    std::fs::write(source_dir.join("b-small.bin"), &b_small).unwrap();
    std::fs::write(source_dir.join("c-medium.bin"), &c_medium).unwrap();
    std::fs::write(source_dir.join("dir").join("d-small.bin"), &d_small).unwrap();

    let mut config = make_test_config(&repo_dir);
    // Two workers.
    config.limits.threads = 2;

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let stats = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-order",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats.nfiles, 4);

    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items =
        commands::list::load_snapshot_items(&mut repo, "snap-order", &CancelToken::new()).unwrap();
    let mut paths: Vec<_> = items.iter().map(|i| i.path.clone()).collect();
    paths.sort();
    assert_eq!(
        paths,
        vec![
            "a-large.bin",
            "b-small.bin",
            "c-medium.bin",
            "dir",
            "dir/d-small.bin"
        ],
        "all expected items should be present"
    );
}

/// Verify a second pipeline backup that includes all three runtime paths:
/// cache-hit files, new buffered files (ProcessedFile), and new large streamed files.
#[test]
fn backup_pipeline_mixed_cache_hit_processed_and_large_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let keep_small: Vec<u8> = (0u32..2 * 1024 * 1024).map(|i| (i % 211) as u8).collect();
    let keep_large: Vec<u8> = (0u32..12 * 1024 * 1024).map(|i| (i % 199) as u8).collect();

    std::fs::write(source_dir.join("keep-small.bin"), &keep_small).unwrap();
    std::fs::write(source_dir.join("keep-large.bin"), &keep_large).unwrap();

    let mut config = make_test_config(&repo_dir);
    // Two workers.
    config.limits.threads = 2;

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-mixed-1",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    let new_small: Vec<u8> = (0u32..2 * 1024 * 1024).map(|i| (i % 181) as u8).collect();
    let new_large: Vec<u8> = (0u32..12 * 1024 * 1024).map(|i| (i % 167) as u8).collect();

    std::fs::write(source_dir.join("new-small.bin"), &new_small).unwrap();
    std::fs::write(source_dir.join("new-large.bin"), &new_large).unwrap();

    let stats2 = commands::backup::run(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-mixed-2",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::Lz4,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap()
    .stats;

    assert_eq!(stats2.nfiles, 4);
    assert!(stats2.original_size > 0);

    let restore_dir = tmp.path().join("restore-mixed");
    commands::restore::run(
        &config,
        common::pass(&config),
        &RestoreRequest {
            snapshot: "snap-mixed-2",
            dest: restore_dir.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions::default(),
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();

    assert_eq!(
        std::fs::read(restore_dir.join("keep-small.bin")).unwrap(),
        keep_small
    );
    assert_eq!(
        std::fs::read(restore_dir.join("keep-large.bin")).unwrap(),
        keep_large
    );
    assert_eq!(
        std::fs::read(restore_dir.join("new-small.bin")).unwrap(),
        new_small
    );
    assert_eq!(
        std::fs::read(restore_dir.join("new-large.bin")).unwrap(),
        new_large
    );
}

#[test]
fn backup_emits_intermediate_progress_during_large_file() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    // 70 MiB → two 64 MiB segments → one intermediate `StatsUpdated(None)`
    // after segment 0 plus the final one.
    let big_data = vec![0xABu8; 70 * 1024 * 1024];
    std::fs::write(source_dir.join("big.bin"), &big_data).unwrap();

    let mut config = make_test_config(&repo_dir);
    // One worker.
    config.limits.threads = 1;

    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let mut events = Vec::new();
    let mut on_progress = |event| events.push(event);

    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-intermediate",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
        Some(&FnMutSink::new(&mut on_progress)),
        &CancelToken::new(),
    )
    .unwrap();

    // Scope assertions to the big.bin window: from FileStarted{big.bin} until
    // the final StatsUpdated with current_file: Some(..big.bin).  This avoids
    // false failures from StatsUpdated events emitted for other entries
    // (directories, small files, cache hits) outside the large-file window.
    let big_start = events
        .iter()
        .position(|e| matches!(e, commands::backup::BackupProgressEvent::FileStarted { path, .. } if path.ends_with("big.bin")))
        .expect("expected FileStarted for big.bin");

    let big_end = events
        .iter()
        .rposition(|e| matches!(e, commands::backup::BackupProgressEvent::StatsUpdated { current_file: Some(f), .. } if f.ends_with("big.bin")))
        .expect("expected final StatsUpdated for big.bin");

    let big_stats: Vec<_> = events[big_start..=big_end]
        .iter()
        .filter_map(|e| match e {
            commands::backup::BackupProgressEvent::StatsUpdated {
                original_size,
                current_file,
                ..
            } => Some((*original_size, current_file.clone())),
            _ => None,
        })
        .collect();

    // Must have at least 2 events in the window: ≥1 intermediate (None) + 1 final (Some).
    assert!(
        big_stats.len() >= 2,
        "expected at least 2 StatsUpdated events for big.bin, got {}",
        big_stats.len()
    );

    // Intermediate events (all but last) should have current_file: None.
    for (i, (_size, file)) in big_stats.iter().take(big_stats.len() - 1).enumerate() {
        assert!(
            file.is_none(),
            "intermediate StatsUpdated[{i}] should have current_file: None, got {file:?}"
        );
    }

    // Last event in the window should identify big.bin.
    let (_, last_file) = big_stats.last().unwrap();
    assert!(
        last_file.as_ref().is_some_and(|f| f.ends_with("big.bin")),
        "final StatsUpdated should reference big.bin, got {last_file:?}"
    );

    // original_size must increase monotonically across the window.
    for window in big_stats.windows(2) {
        assert!(
            window[1].0 >= window[0].0,
            "original_size should increase: {} -> {}",
            window[0].0,
            window[1].0
        );
    }
}

#[cfg(unix)]
#[test]
fn command_dump_emits_progress_events() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    let mut config = make_test_config(&repo_dir);
    // Use small chunker params so 10 MiB produces many chunks, ensuring
    // multiple intermediate progress events at the 4 MiB threshold even
    // with content-defined boundary variance.
    config.chunker = ChunkerConfig {
        min_size: 1024,
        avg_size: 4096,
        max_size: 16384,
    };

    common::init_repo(&config);

    // 10 MiB dump — with small chunks this produces ~600+ chunks,
    // guaranteeing multiple 4 MiB progress emissions.
    let dumps = vec![vykar_core::config::CommandDump {
        name: "big_dump.bin".to_string(),
        command: "head -c 10485760 /dev/urandom".to_string(),
    }];

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let mut events = Vec::new();
    let mut on_progress = |event| events.push(event);

    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-dump-progress",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &dumps,
            verbose: false,
        },
        Some(&FnMutSink::new(&mut on_progress)),
        &CancelToken::new(),
    )
    .unwrap();

    // 1. Must have a FileStarted for the dump.
    let dump_start = events
        .iter()
        .position(|e| {
            matches!(e, commands::backup::BackupProgressEvent::FileStarted { path, .. } if path == "vykar-dumps/big_dump.bin")
        })
        .expect("expected FileStarted for vykar-dumps/big_dump.bin");

    // 2. Find the final StatsUpdated with current_file identifying the dump.
    let dump_end = events
        .iter()
        .rposition(|e| {
            matches!(e, commands::backup::BackupProgressEvent::StatsUpdated { current_file: Some(f), .. } if f == "vykar-dumps/big_dump.bin")
        })
        .expect("expected final StatsUpdated for vykar-dumps/big_dump.bin");

    // 3. Collect StatsUpdated events in the window.
    let dump_stats: Vec<_> = events[dump_start..=dump_end]
        .iter()
        .filter_map(|e| match e {
            commands::backup::BackupProgressEvent::StatsUpdated {
                original_size,
                current_file,
                ..
            } => Some((*original_size, current_file.clone())),
            _ => None,
        })
        .collect();

    // At least 2 events: >=1 intermediate (None) + 1 final (Some).
    assert!(
        dump_stats.len() >= 2,
        "expected at least 2 StatsUpdated events for big_dump.bin, got {}",
        dump_stats.len()
    );

    // 4. Intermediate events have current_file: None; final has Some.
    for (i, (_size, file)) in dump_stats.iter().take(dump_stats.len() - 1).enumerate() {
        assert!(
            file.is_none(),
            "intermediate StatsUpdated[{i}] should have current_file: None, got {file:?}"
        );
    }

    let (_, last_file) = dump_stats.last().unwrap();
    assert!(
        last_file
            .as_ref()
            .is_some_and(|f| f == "vykar-dumps/big_dump.bin"),
        "final StatsUpdated should reference big_dump.bin, got {last_file:?}"
    );

    // 5. original_size increases monotonically.
    for window in dump_stats.windows(2) {
        assert!(
            window[1].0 >= window[0].0,
            "original_size should increase: {} -> {}",
            window[0].0,
            window[1].0
        );
    }
}

#[cfg(unix)]
#[test]
fn command_dump_mixed_progress_events() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();

    // Create a regular file.
    std::fs::write(source_dir.join("hello.txt"), "hello world\n").unwrap();

    let config = make_test_config(&repo_dir);

    common::init_repo(&config);

    let dumps = vec![vykar_core::config::CommandDump {
        name: "mixed_dump.txt".to_string(),
        command: "echo dump content".to_string(),
    }];

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    let mut events = Vec::new();
    let mut on_progress = |event| events.push(event);

    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap-mixed-progress",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &dumps,
            verbose: false,
        },
        Some(&FnMutSink::new(&mut on_progress)),
        &CancelToken::new(),
    )
    .unwrap();

    // FileStarted events should appear for both the regular file and the dump.
    let file_started_paths: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            commands::backup::BackupProgressEvent::FileStarted { path, .. } => Some(path.clone()),
            _ => None,
        })
        .collect();

    assert!(
        file_started_paths.iter().any(|p| p.ends_with("hello.txt")),
        "expected FileStarted for hello.txt, got: {file_started_paths:?}"
    );
    assert!(
        file_started_paths
            .iter()
            .any(|p| p == "vykar-dumps/mixed_dump.txt"),
        "expected FileStarted for vykar-dumps/mixed_dump.txt, got: {file_started_paths:?}"
    );

    // StatsUpdated events should cover both (final nfiles == 2).
    let final_stats = events
        .iter()
        .rev()
        .find_map(|e| match e {
            commands::backup::BackupProgressEvent::StatsUpdated { nfiles, .. } => Some(*nfiles),
            _ => None,
        })
        .expect("expected at least one StatsUpdated");

    assert_eq!(final_stats, 2, "final nfiles should be 2 (file + dump)");
}

#[test]
fn verbose_file_processed_events_classify_new_modified_unchanged() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    let cache_dir = tmp.path().join("cache");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::write(source_dir.join("alpha.txt"), b"alpha content").unwrap();
    std::fs::write(source_dir.join("beta.txt"), b"beta content").unwrap();

    let config = {
        let mut cfg = make_test_config(&repo_dir);
        cfg.cache_dir = Some(cache_dir.to_string_lossy().to_string());
        cfg
    };
    common::init_repo(&config);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_if_present: Vec<String> = Vec::new();
    let exclude_patterns: Vec<String> = Vec::new();

    // Helper to extract FileProcessed events.
    fn file_processed_events(
        events: &[commands::backup::BackupProgressEvent],
    ) -> Vec<(String, commands::backup::FileStatus, u64)> {
        events
            .iter()
            .filter_map(|e| match e {
                commands::backup::BackupProgressEvent::FileProcessed {
                    path,
                    status,
                    added_bytes,
                } => Some((path.clone(), *status, *added_bytes)),
                _ => None,
            })
            .collect()
    }

    // --- First backup: all files should be New ---
    let mut events1 = Vec::new();
    let mut cb1 = |e| events1.push(e);
    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap1",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: true,
        },
        Some(&FnMutSink::new(&mut cb1)),
        &CancelToken::new(),
    )
    .unwrap();
    let fp1 = file_processed_events(&events1);
    assert_eq!(
        fp1.len(),
        2,
        "expected 2 FileProcessed events, got {}",
        fp1.len()
    );
    for (path, status, added_bytes) in &fp1 {
        assert_eq!(
            *status,
            commands::backup::FileStatus::New,
            "first backup: {path} should be New"
        );
        assert!(
            *added_bytes > 0,
            "first backup: {path} should have added_bytes > 0"
        );
    }

    // --- Second backup (no changes): all files should be Unchanged ---
    let mut events2 = Vec::new();
    let mut cb2 = |e| events2.push(e);
    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap2",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: true,
        },
        Some(&FnMutSink::new(&mut cb2)),
        &CancelToken::new(),
    )
    .unwrap();
    let fp2 = file_processed_events(&events2);
    assert_eq!(
        fp2.len(),
        2,
        "expected 2 FileProcessed events, got {}",
        fp2.len()
    );
    for (path, status, added_bytes) in &fp2 {
        assert_eq!(
            *status,
            commands::backup::FileStatus::Unchanged,
            "second backup: {path} should be Unchanged"
        );
        assert_eq!(
            *added_bytes, 0,
            "second backup: {path} should have added_bytes == 0"
        );
    }

    // --- Modify one file, third backup: one Modified, one Unchanged ---
    // Ensure mtime changes (some filesystems have 1s resolution).
    std::thread::sleep(std::time::Duration::from_millis(1100));
    std::fs::write(source_dir.join("alpha.txt"), b"alpha CHANGED content").unwrap();

    let mut events3 = Vec::new();
    let mut cb3 = |e| events3.push(e);
    commands::backup::run_with_progress(
        &config,
        commands::backup::BackupRequest {
            snapshot_name: "snap3",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: Compression::None,
            command_dumps: &[],
            verbose: true,
        },
        Some(&FnMutSink::new(&mut cb3)),
        &CancelToken::new(),
    )
    .unwrap();
    let fp3 = file_processed_events(&events3);
    assert_eq!(
        fp3.len(),
        2,
        "expected 2 FileProcessed events, got {}",
        fp3.len()
    );

    let alpha = fp3
        .iter()
        .find(|(p, _, _)| p.contains("alpha"))
        .expect("alpha event");
    let beta = fp3
        .iter()
        .find(|(p, _, _)| p.contains("beta"))
        .expect("beta event");

    assert_eq!(
        alpha.1,
        commands::backup::FileStatus::Modified,
        "third backup: alpha should be Modified"
    );
    assert!(
        alpha.2 > 0,
        "third backup: modified file should have added_bytes > 0"
    );

    assert_eq!(
        beta.1,
        commands::backup::FileStatus::Unchanged,
        "third backup: beta should be Unchanged"
    );
    assert_eq!(
        beta.2, 0,
        "third backup: unchanged file should have added_bytes == 0"
    );
}

// ---------------------------------------------------------------------------
// Bug 2: an exclusive session (`check --repair`, upgrade, pack maps) refuses
// beside a live SessionGuard (10-single-protocol step 8; maintenance under
// the lock ran beside it since 04 step 7)
// ---------------------------------------------------------------------------

#[test]
fn maintenance_refuses_beside_a_live_session_guard() {
    use vykar_core::commands::util::with_exclusive_session;
    use vykar_core::repo::sessions;

    init_test_environment();
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();

    // Init a repo so with_exclusive_session can open it
    let repo = common::init_local_repo(&repo_dir);
    drop(repo);

    // Register a session (as a backup does) and adopt it with a guard
    let storage: std::sync::Arc<dyn vykar_storage::StorageBackend> =
        std::sync::Arc::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap());
    let session_id = format!("{:032x}", rand::random::<u128>());
    let registration =
        sessions::register_session(storage.as_ref(), &session_id, &HostEnv::system()).unwrap();
    let guard = sessions::SessionGuard::adopt(
        std::sync::Arc::clone(&storage),
        registration,
        HostEnv::system(),
    )
    .unwrap();

    // An exclusive session refuses while the session is live, and leaves
    // its marker.
    let mut repo2 = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let refused = with_exclusive_session(&mut repo2, |_| Ok(()));
    assert!(
        matches!(refused, Err(VykarError::ActiveSessions(_))),
        "{refused:?}"
    );
    let live = sessions::list_session_entries(storage.as_ref()).unwrap();
    assert_eq!(live.len(), 1, "the live session's marker is kept");
    assert_eq!(live[0].0, session_id);
    assert_eq!(live[0].1.as_ref().unwrap().elapsed_secs, Some(0));

    // Drop the guard — session deregistered
    drop(guard);
    assert!(
        sessions::list_sessions(storage.as_ref())
            .unwrap()
            .is_empty()
    );

    let mut repo3 = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    with_exclusive_session(&mut repo3, |_| Ok(())).unwrap();
}

// ---------------------------------------------------------------------------
// Issue #107: stale (>45 min) session markers must be reaped on maintenance
// ---------------------------------------------------------------------------

#[test]
fn maintenance_reaps_session_older_than_45_minutes() {
    use vykar_core::commands::util::with_exclusive_session;
    use vykar_core::repo::sessions;

    init_test_environment();
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();

    // Init a repo.
    let repo = common::init_local_repo(&repo_dir);
    drop(repo);

    // Fabricate a session marker last written 50 min ago — no live process
    // owns it, so maintenance must reap it and proceed. Its age is its
    // mtime on the storage's clock (04 step 5), so the file is backdated
    // too, not only the timestamps inside it.
    let fifty_min_ago = (chrono::Utc::now() - chrono::Duration::minutes(50)).to_rfc3339();
    let marker = format!(
        r#"{{"hostname":"ghost","pid":12345,"registered_at":"{fifty_min_ago}","last_refresh":"{fifty_min_ago}"}}"#
    );
    let sessions_dir = repo_dir.join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let marker_path = sessions_dir.join("stale-session.json");
    std::fs::write(&marker_path, marker.as_bytes()).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&marker_path)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(50 * 60))
        .unwrap();
    assert!(marker_path.exists());

    // An exclusive session's registration should clean the stale marker and
    // succeed.
    let mut repo2 = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    with_exclusive_session(&mut repo2, |_| Ok(())).unwrap();

    assert!(
        !marker_path.exists(),
        "stale marker must be reaped by maintenance"
    );
    // Sanity: listing sessions should now be empty.
    let storage = Box::new(LocalBackend::new(repo_dir.to_str().unwrap()).unwrap());
    let remaining = sessions::list_sessions(storage.as_ref()).unwrap();
    assert!(remaining.is_empty(), "no sessions should remain");
}

/// An exclusive registration counts a young malformed marker as a live
/// session (fail closed): it refuses with `ActiveSessions` listing it as
/// malformed, and the marker stays (the lock holder yielded `Locked` before
/// 10-single-protocol step 8).
#[test]
fn maintenance_refuses_beside_a_young_malformed_session_marker() {
    use vykar_core::commands::util::with_exclusive_session;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    drop(common::init_local_repo(&repo_dir));

    // Plant a malformed marker — unparseable JSON.
    let sessions_dir = repo_dir.join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let marker_path = sessions_dir.join("corrupt-session.json");
    std::fs::write(&marker_path, b"this is not json at all").unwrap();

    let mut repo2 = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    match with_exclusive_session(&mut repo2, |_| Ok(())) {
        Err(VykarError::ActiveSessions(list)) => {
            assert!(list.has_malformed(), "{list}");
            assert!(list.to_string().contains("corrupt-session"), "{list}");
        }
        other => panic!("expected ActiveSessions, got {:?}", other.err()),
    }

    // Marker must still be on disk — cleanup does not delete it.
    assert!(
        marker_path.exists(),
        "malformed marker must be preserved for operator intervention"
    );
}

/// Files above 64 MiB are cut into the same fixed segments at every thread
/// count, so their chunk IDs do not depend on `limits.threads`. Chunk IDs are
/// keyed per repository, so all runs share one repository and back up the
/// same bytes from distinct source paths (no file-cache hit).
#[test]
fn large_file_chunk_ids_do_not_depend_on_threads() {
    const SEGMENT: u64 = 64 * 1024 * 1024;
    const FILE_LEN: usize = 69 * 1024 * 1024;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let init_config = make_test_config(&repo_dir);
    common::init_repo(&init_config);

    let mut data = Vec::with_capacity(FILE_LEN);
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    while data.len() < FILE_LEN {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        data.extend_from_slice(&x.to_le_bytes());
    }
    data.truncate(FILE_LEN);
    let original = tmp.path().join("big.bin");
    std::fs::write(&original, &data).unwrap();
    drop(data);

    let thread_counts = [1usize, 2, 8];
    let mut runs = Vec::new();
    for threads in thread_counts {
        let source_dir = tmp.path().join(format!("source-{threads}"));
        std::fs::create_dir_all(&source_dir).unwrap();
        std::fs::copy(&original, source_dir.join("big.bin")).unwrap();

        let mut config = make_test_config(&repo_dir);
        config.limits.threads = threads;
        let snapshot_name = format!("snap-threads-{threads}");
        let source_label = format!("source-{threads}");
        let source_paths = vec![source_dir.to_string_lossy().to_string()];
        let no_patterns: Vec<String> = Vec::new();

        let mut statuses = Vec::new();
        let mut on_progress = |event| {
            if let commands::backup::BackupProgressEvent::FileProcessed { path, status, .. } = event
                && path.ends_with("big.bin")
            {
                statuses.push(status);
            }
        };
        commands::backup::run_with_progress(
            &config,
            commands::backup::BackupRequest {
                snapshot_name: &snapshot_name,
                passphrase: Some(common::TEST_PASSPHRASE),
                source_paths: &source_paths,
                source_label: &source_label,
                exclude_patterns: &no_patterns,
                exclude_if_present: &no_patterns,
                one_file_system: true,
                git_ignore: false,
                xattrs_enabled: false,
                compression: Compression::None,
                command_dumps: &[],
                verbose: true,
            },
            Some(&FnMutSink::new(&mut on_progress)),
            &CancelToken::new(),
        )
        .unwrap();
        assert_eq!(
            statuses,
            vec![commands::backup::FileStatus::New],
            "threads {threads}: big.bin must be read, not taken from the file cache"
        );

        let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
        let items =
            commands::list::load_snapshot_items(&mut repo, &snapshot_name, &CancelToken::new())
                .unwrap();
        let item = items
            .iter()
            .find(|i| i.path.ends_with("big.bin"))
            .expect("big.bin in snapshot");
        let chunks: Vec<_> = item.chunks.iter().map(|c| (c.id, c.size)).collect();
        runs.push((threads, chunks));
    }

    let (_, first) = &runs[0];
    for (threads, chunks) in &runs[1..] {
        assert_eq!(
            chunks, first,
            "threads {threads}: chunk list differs from threads {}",
            runs[0].0
        );
    }

    let total: u64 = first.iter().map(|&(_, size)| u64::from(size)).sum();
    assert_eq!(total, FILE_LEN as u64);
    let mut prefix = 0u64;
    let seam = first.iter().any(|&(_, size)| {
        prefix += u64::from(size);
        prefix == SEGMENT
    });
    assert!(seam, "no chunk boundary at the 64 MiB segment seam");
}

/// Backups at the default thread count and at one thread produce identical
/// item metadata for symlinks, directories, and xattrs.
#[test]
#[cfg(unix)]
fn backup_item_metadata_does_not_depend_on_threads() {
    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let source_dir = tmp.path().join("source");
    std::fs::create_dir_all(&source_dir).unwrap();

    // Regular file
    std::fs::write(source_dir.join("file.txt"), b"hello").unwrap();

    // Subdirectory with a file
    std::fs::create_dir(source_dir.join("sub")).unwrap();
    std::fs::write(source_dir.join("sub/nested.txt"), b"nested").unwrap();

    // Symlink (valid target)
    std::os::unix::fs::symlink("file.txt", source_dir.join("link")).unwrap();

    // Dangling symlink (target doesn't exist)
    std::os::unix::fs::symlink("nonexistent", source_dir.join("dangling")).unwrap();

    // Set xattrs if supported
    let xattrs_ok = supports_xattrs(&source_dir);
    if xattrs_ok {
        xattr::set(source_dir.join("file.txt"), xattr_test_name(), b"val1").unwrap();
    }

    let config_pipeline = make_test_config(&repo_dir);
    common::init_repo(&config_pipeline);

    let source_paths = vec![source_dir.to_string_lossy().to_string()];
    let exclude_patterns: Vec<String> = Vec::new();
    let exclude_if_present: Vec<String> = Vec::new();

    // Pipeline backup (default threads)
    commands::backup::run(
        &config_pipeline,
        commands::backup::BackupRequest {
            snapshot_name: "snap-pipeline",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: xattrs_ok,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    // One-thread backup
    let mut config_seq = make_test_config(&repo_dir);
    config_seq.limits.threads = 1;
    commands::backup::run(
        &config_seq,
        commands::backup::BackupRequest {
            snapshot_name: "snap-one-thread",
            passphrase: Some(common::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "source",
            exclude_patterns: &exclude_patterns,
            exclude_if_present: &exclude_if_present,
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: xattrs_ok,
            compression: Compression::None,
            command_dumps: &[],
            verbose: false,
        },
    )
    .unwrap();

    // Compare item lists — should be identical
    let mut repo = open_local_repo_cached(&repo_dir, Some(common::TEST_PASSPHRASE));
    let items_p =
        commands::list::load_snapshot_items(&mut repo, "snap-pipeline", &CancelToken::new())
            .unwrap();
    let items_s =
        commands::list::load_snapshot_items(&mut repo, "snap-one-thread", &CancelToken::new())
            .unwrap();

    // Sort by path for deterministic comparison (walk order may differ)
    let mut sorted_p: Vec<_> = items_p.iter().collect();
    let mut sorted_s: Vec<_> = items_s.iter().collect();
    sorted_p.sort_by_key(|i| &i.path);
    sorted_s.sort_by_key(|i| &i.path);

    assert_eq!(sorted_p.len(), sorted_s.len(), "item count mismatch");
    for (p, s) in sorted_p.iter().zip(sorted_s.iter()) {
        assert_eq!(p.path, s.path);
        assert_eq!(p.entry_type, s.entry_type, "type mismatch for {}", p.path);
        assert_eq!(
            p.link_target, s.link_target,
            "link_target mismatch for {}",
            p.path
        );
        assert_eq!(p.xattrs, s.xattrs, "xattrs mismatch for {}", p.path);
        assert_eq!(p.mode, s.mode, "mode mismatch for {}", p.path);
        assert_eq!(p.uid, s.uid, "uid mismatch for {}", p.path);
        assert_eq!(p.gid, s.gid, "gid mismatch for {}", p.path);
        assert_eq!(p.mtime, s.mtime, "mtime mismatch for {}", p.path);
        assert_eq!(p.ctime, s.ctime, "ctime mismatch for {}", p.path);
        assert_eq!(p.size, s.size, "size mismatch for {}", p.path);
    }

    // Verify symlinks actually present
    let link_item = sorted_p
        .iter()
        .find(|i| i.path == "link")
        .expect("symlink missing");
    assert_eq!(link_item.entry_type, ItemType::Symlink);
    assert_eq!(link_item.link_target.as_deref(), Some("file.txt"));

    let dangling = sorted_p
        .iter()
        .find(|i| i.path == "dangling")
        .expect("dangling symlink missing");
    assert_eq!(dangling.entry_type, ItemType::Symlink);
    assert_eq!(dangling.link_target.as_deref(), Some("nonexistent"));

    // Verify xattrs if supported
    if xattrs_ok {
        let file_item = sorted_p.iter().find(|i| i.path == "file.txt").unwrap();
        let xmap = file_item
            .xattrs
            .as_ref()
            .expect("xattrs should be populated");
        assert_eq!(xmap.get(xattr_test_name()), Some(&b"val1".to_vec()));
    }
}
