//! A segmented large file committed in pieces (`FileTxn`): a skip after
//! its first segment drops the file's item, reuse and stats but keeps its
//! chunks, which later files dedup against and compact sweeps; a failed
//! command dump leaves its packs in the session journal for the next run; a
//! cancel stops a running command dump.
//!
//! A file is segmented only above the 64 MiB segment size, so these tests
//! back up one of 64 MiB + 64 KiB (two segments). A file above
//! `STREAM_MIN_FILE_BYTES` (16 MiB) is streamed like a segment and committed
//! in pieces the same way, as segment 0 of 1.

use std::fs;
use std::path::Path;

use super::helpers::pass;
use crate::commands;
use crate::commands::backup;
use crate::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use crate::config::{CommandDump, VykarConfig};
use crate::repo::control::CancelToken;
use crate::snapshot::item::Item;
use crate::tests::helpers::{
    PAST_T_PACK, age_repo_objects, make_test_config, open_local_repo, try_backup_single_source,
};

/// 64 MiB + 64 KiB: two segments.
const LARGE: usize = 64 * 1024 * 1024 + 64 * 1024;

/// `len` bytes of word-wise xorshift output (fast in a debug build, no
/// chunk repeats).
fn pseudo_random(len: usize, seed: u64) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15 ^ seed;
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// One worker (segments are read in order), the test chunker of
/// `backup_metrics`, an initialised repository at `<dir>/repo`.
fn config_in(dir: &Path) -> VykarConfig {
    let mut config = make_test_config(&dir.join("repo"));
    config.limits.threads = 1;
    config.chunker.min_size = 1024;
    config.chunker.avg_size = 2048;
    config.chunker.max_size = 4096;
    config.xattrs.enabled = false;
    commands::init::run(&config, pass(&config)).unwrap();
    config
}

fn items_of(config: &VykarConfig, snapshot: &str) -> Vec<Item> {
    let repo = open_local_repo(Path::new(&config.repository.url));
    commands::list::load_snapshot_items(&repo, snapshot, &CancelToken::new()).unwrap()
}

fn item<'a>(items: &'a [Item], name: &str) -> Option<&'a Item> {
    items
        .iter()
        .find(|i| i.path.rsplit('/').next() == Some(name))
}

fn unreferenced(config: &VykarConfig) -> commands::compact::UnreferencedReport {
    let mut repo = open_local_repo(Path::new(&config.repository.url));
    commands::compact::report_unreferenced_on_repo(&mut repo, &CancelToken::new()).unwrap()
}

fn check_clean(config: &VykarConfig) {
    let result = commands::check::run(
        config,
        pass(config),
        &commands::check::CheckRequest {
            verify_data: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
}

fn restore(config: &VykarConfig, snapshot: &str, dest: &Path) {
    commands::restore::run(
        config,
        pass(config),
        &RestoreRequest {
            snapshot,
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
}

/// The restored file `name` under `dest` (restore keeps the source's
/// absolute path below the destination).
fn restored(dest: &Path, name: &str) -> Vec<u8> {
    fn find(dir: &Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in fs::read_dir(dir).ok()? {
            let path = entry.ok()?.path();
            if path.is_dir() {
                if let Some(p) = find(&path, name) {
                    return Some(p);
                }
            } else if path.file_name().is_some_and(|n| n == name) {
                return Some(path);
            }
        }
        None
    }
    let path = find(dest, name).unwrap_or_else(|| panic!("{name} not restored"));
    fs::read(path).unwrap()
}

/// A large file's first chunks go into the open pack after the files before
/// it: nothing seals the pack when the file starts.
#[test]
#[ignore = "slow: runs in CI"]
fn large_file_shares_a_pack_with_the_files_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = config_in(dir.path());
    fs::write(src.join("a.bin"), pseudo_random(8 * 1024, 1)).unwrap();
    fs::write(src.join("z.bin"), pseudo_random(LARGE, 2)).unwrap();

    try_backup_single_source(&config, &src, "src", "s1").unwrap();

    let items = items_of(&config, "s1");
    let a = item(&items, "a.bin").unwrap().chunks[0].id;
    let z = item(&items, "z.bin").unwrap().chunks[0].id;
    let repo = open_local_repo(Path::new(&config.repository.url));
    let index = repo.chunk_index();
    assert_eq!(
        index.get(&a).unwrap().pack_id,
        index.get(&z).unwrap().pack_id
    );
}

/// Drift in the second segment skips `z.bin` after its first segment was
/// committed. The file is not in the snapshot and its share of the stats is
/// gone; its chunks stay as unreferenced entries, which `zz.bin` (a prefix
/// of `z.bin`, read later) dedups against and a compact sweeps once they
/// are old.
#[cfg(unix)]
#[test]
#[ignore = "slow: runs in CI"]
fn drift_in_a_later_segment_skips_the_file_and_keeps_its_chunks() {
    use std::io::Write;

    crate::testutil::init_test_environment();
    let _guard = crate::testutil::CWD_LOCK.lock().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = config_in(dir.path());
    let z_data = pseudo_random(LARGE, 3);
    fs::write(src.join("a.txt"), b"a small file").unwrap();
    fs::write(src.join("z.bin"), &z_data).unwrap();
    fs::write(src.join("zz.bin"), &z_data[..1024 * 1024]).unwrap();

    // Fires once segment 1 is being read: segment 0 is committed.
    let z = src.join("z.bin");
    let append_to = z.clone();
    backup::read_source::test_hooks::install_hook(z, 64 * 1024 * 1024 + 1, move || {
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&append_to)
            .unwrap();
        f.write_all(&[0xaa; 4096]).unwrap();
        f.sync_all().unwrap();
    });
    let outcome = try_backup_single_source(&config, &src, "src", "s1");
    backup::read_source::test_hooks::clear_hook();
    let outcome = outcome.unwrap();

    assert!(outcome.is_partial);
    assert_eq!(outcome.stats.errors, 1);
    assert_eq!(outcome.stats.nfiles, 2);
    let items = items_of(&config, "s1");
    assert!(
        item(&items, "z.bin").is_none(),
        "the skipped file is absent"
    );
    let small = item(&items, "a.txt").unwrap();
    let prefix = item(&items, "zz.bin").unwrap();
    // New bytes: a.txt and zz.bin's last chunk (cut at its end, so not one
    // of z.bin's). Every other chunk of zz.bin is one segment 0 of the
    // skipped z.bin stored, and adds nothing.
    let small_bytes: u64 = small.chunks.iter().map(|c| u64::from(c.csize)).sum();
    let last = prefix.chunks.last().unwrap();
    assert!(prefix.chunks.len() > 1);
    assert_eq!(
        outcome.stats.deduplicated_size,
        small_bytes + u64::from(last.csize),
        "zz.bin dedups against the skipped file's chunks"
    );

    let report = unreferenced(&config);
    assert!(
        !report.unreferenced.is_empty(),
        "segment 0's chunks are indexed, unreferenced"
    );
    check_clean(&config);

    let dest = dir.path().join("restore-1");
    restore(&config, "s1", &dest);
    assert_eq!(restored(&dest, "a.txt"), b"a small file");
    assert_eq!(restored(&dest, "zz.bin"), &z_data[..1024 * 1024]);

    // Once old, compact sweeps them.
    let repo_dir = Path::new(&config.repository.url);
    age_repo_objects(repo_dir, &["index.d", "packs"], PAST_T_PACK);
    let compacted = commands::compact::run(
        &config,
        pass(&config),
        &commands::compact::CompactRequest {
            threshold: 0.0,
            max_repack_size: None,
            dry_run: false,
        },
        &CancelToken::new(),
    )
    .unwrap();
    assert!(compacted.chunks_unreferenced > 0, "{compacted:?}");
    assert!(unreferenced(&config).unreferenced.is_empty());
    check_clean(&config);
    let dest = dir.path().join("restore-2");
    restore(&config, "s1", &dest);
    assert_eq!(restored(&dest, "a.txt"), b"a small file");
    assert_eq!(restored(&dest, "zz.bin"), &z_data[..1024 * 1024]);
}

/// Above `STREAM_MIN_FILE_BYTES`: streamed to the consumer chunk by chunk.
const STREAMED: usize = 17 * 1024 * 1024;

/// Like [`config_in`] with `threads` workers and a chunker of 64 KiB /
/// 256 KiB / 1 MiB, so a streamed file is a few dozen parts.
fn streaming_config_in(dir: &Path, threads: usize) -> VykarConfig {
    let mut config = make_test_config(&dir.join("repo"));
    config.limits.threads = threads;
    config.chunker.min_size = 64 * 1024;
    config.chunker.avg_size = 256 * 1024;
    config.chunker.max_size = 1024 * 1024;
    config.xattrs.enabled = false;
    commands::init::run(&config, pass(&config)).unwrap();
    config
}

/// Streamed files (several at once, at four workers) and small files
/// between them back up, check and restore intact.
#[test]
fn streamed_files_round_trip_at_four_workers() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = streaming_config_in(dir.path(), 4);
    let files: Vec<(String, Vec<u8>)> = (0..4u64)
        .flat_map(|i| {
            [
                (
                    format!("s{i}.bin"),
                    pseudo_random(STREAMED + i as usize * 4096, 10 + i),
                ),
                (format!("t{i}.txt"), pseudo_random(3000, 20 + i)),
            ]
        })
        .collect();
    for (name, data) in &files {
        fs::write(src.join(name), data).unwrap();
    }

    let outcome = try_backup_single_source(&config, &src, "src", "s1").unwrap();
    assert!(!outcome.is_partial);
    assert_eq!(outcome.stats.nfiles, files.len() as u64);
    check_clean(&config);
    let dest = dir.path().join("restore");
    restore(&config, "s1", &dest);
    for (name, data) in &files {
        assert!(restored(&dest, name) == *data, "{name} restored intact");
    }
}

/// A streamed file followed by more empty files than the walk-ahead bound
/// (`MAX_BUFFERED_WALK_ENTRIES`; they go to the consumer in walk batches,
/// which it may hold back behind the file): the backup completes, checks
/// and restores, with the same items in the same order as at one worker.
#[test]
fn many_walk_entries_behind_a_streamed_file_keep_walk_order() {
    const EMPTY: usize = 10_600;
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let z = src.join("z");
    fs::create_dir_all(&z).unwrap();
    let a_data = pseudo_random(STREAMED, 7);
    fs::write(src.join("a.bin"), &a_data).unwrap();
    for i in 0..EMPTY {
        fs::write(z.join(format!("{i:05}")), b"").unwrap();
    }

    let backup = |threads: usize, sub: &str| -> (VykarConfig, u64, Vec<String>) {
        let config = streaming_config_in(&dir.path().join(sub), threads);
        let outcome = try_backup_single_source(&config, &src, "src", "s1").unwrap();
        assert!(!outcome.is_partial);
        check_clean(&config);
        let paths = items_of(&config, "s1")
            .into_iter()
            .map(|i| i.path)
            .collect();
        (config, outcome.stats.nfiles, paths)
    };
    let (config, nfiles, four) = backup(4, "four");
    let (_, nfiles_one, one) = backup(1, "one");
    // Empty files are not counted (they are stored as non-file items).
    assert_eq!((nfiles, nfiles_one), (1, 1));
    let in_z = |p: &String| p.rsplit('/').nth(1) == Some("z");
    assert_eq!(four.iter().filter(|p| in_z(p)).count(), EMPTY);
    assert!(four == one, "same items in the same order at four workers");
    let a = four.iter().position(|p| p.ends_with("a.bin")).unwrap();
    let first_z = four.iter().position(in_z).unwrap();
    assert!(
        a < first_z,
        "the streamed file comes before the empty files"
    );

    let dest = dir.path().join("restore");
    restore(&config, "s1", &dest);
    assert!(restored(&dest, "a.bin") == a_data, "a.bin restored intact");
}

/// Drift while a streamed file is read skips it after some of its parts
/// were committed: the file is absent and its share of the stats is gone,
/// its committed chunks stay unreferenced (as for a later segment's drift),
/// and the files around it are intact.
#[cfg(unix)]
#[test]
fn drift_in_a_streamed_file_skips_it_and_keeps_its_chunks() {
    use std::io::Write;

    crate::testutil::init_test_environment();
    let _guard = crate::testutil::CWD_LOCK.lock().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = streaming_config_in(dir.path(), 1);
    let m_data = pseudo_random(STREAMED, 4);
    fs::write(src.join("a.txt"), b"a small file").unwrap();
    fs::write(src.join("m.bin"), &m_data).unwrap();
    fs::write(src.join("z.txt"), b"another small file").unwrap();

    // Fires half way through: the parts read before it were sent.
    let m = src.join("m.bin");
    let append_to = m.clone();
    backup::read_source::test_hooks::install_hook(m, 8 * 1024 * 1024, move || {
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&append_to)
            .unwrap();
        f.write_all(&[0xaa; 4096]).unwrap();
        f.sync_all().unwrap();
    });
    let outcome = try_backup_single_source(&config, &src, "src", "s1");
    backup::read_source::test_hooks::clear_hook();
    let outcome = outcome.unwrap();

    assert!(outcome.is_partial);
    assert_eq!(outcome.stats.errors, 1);
    assert_eq!(outcome.stats.nfiles, 2);
    let items = items_of(&config, "s1");
    assert!(
        item(&items, "m.bin").is_none(),
        "the skipped file is absent"
    );
    let kept: u64 = ["a.txt", "z.txt"]
        .iter()
        .flat_map(|n| item(&items, n).unwrap().chunks.iter())
        .map(|c| u64::from(c.csize))
        .sum();
    assert_eq!(
        outcome.stats.deduplicated_size, kept,
        "the skipped file's bytes are taken back out of the stats"
    );
    assert!(
        !unreferenced(&config).unreferenced.is_empty(),
        "the committed parts' chunks are indexed, unreferenced"
    );
    check_clean(&config);
    let dest = dir.path().join("restore");
    restore(&config, "s1", &dest);
    assert_eq!(restored(&dest, "a.txt"), b"a small file");
    assert_eq!(restored(&dest, "z.txt"), b"another small file");
}

fn backup_with_dump(
    config: &VykarConfig,
    src: &Path,
    snapshot: &str,
    dump: &CommandDump,
) -> vykar_types::error::Result<backup::BackupOutcome> {
    backup_with_dump_cancel(config, src, snapshot, dump, &CancelToken::new())
}

fn backup_with_dump_cancel(
    config: &VykarConfig,
    src: &Path,
    snapshot: &str,
    dump: &CommandDump,
    cancel: &CancelToken,
) -> vykar_types::error::Result<backup::BackupOutcome> {
    let source_paths = vec![src.to_string_lossy().to_string()];
    backup::run_with_progress(
        config,
        backup::BackupRequest {
            snapshot_name: snapshot,
            passphrase: Some(crate::testing::TEST_PASSPHRASE),
            source_paths: &source_paths,
            source_label: "src",
            exclude_patterns: &[],
            exclude_if_present: &[],
            one_file_system: true,
            git_ignore: false,
            xattrs_enabled: false,
            compression: crate::compress::Compression::None,
            command_dumps: std::slice::from_ref(dump),
            verbose: false,
        },
        None,
        cancel,
    )
}

/// A cancel during a command dump kills the dump's process group at once and
/// fails the backup with `Interrupted`, instead of waiting for the dump.
#[cfg(unix)]
#[test]
fn cancel_stops_a_running_dump() {
    use nix::errno::Errno;
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = config_in(dir.path());
    let pid_tmp = dir.path().join("dump.pid.tmp");
    let pid_file = dir.path().join("dump.pid");
    // $$ is the shell, i.e. the process group leader; sleep is a second
    // member of the group. The rename makes the pid visible atomically.
    let dump = CommandDump {
        name: "slow.dump".into(),
        command: format!(
            "echo $$ > '{}' && mv '{}' '{}'; sleep 60; echo late",
            pid_tmp.display(),
            pid_tmp.display(),
            pid_file.display()
        ),
    };
    let cancel = CancelToken::new();
    let canceller = {
        let cancel = cancel.clone();
        let pid_file = pid_file.clone();
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !pid_file.exists() {
                assert!(Instant::now() < deadline, "the dump never started");
                std::thread::sleep(Duration::from_millis(10));
            }
            let at = Instant::now();
            cancel.cancel();
            at
        })
    };
    let err = backup_with_dump_cancel(&config, &src, "s1", &dump, &cancel).unwrap_err();
    let cancelled_at = canceller.join().unwrap();
    assert!(
        matches!(err, vykar_types::error::VykarError::Interrupted),
        "{err}"
    );
    // Without the fix the dump runs its full 60 s before the backup notices.
    assert!(
        cancelled_at.elapsed() < Duration::from_secs(10),
        "{:?}",
        cancelled_at.elapsed()
    );

    let pgid: i32 = fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match killpg(Pid::from_raw(pgid), None) {
            Err(Errno::ESRCH) => break,
            _ => {
                assert!(
                    Instant::now() < deadline,
                    "process group {pgid} survived the cancel"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// A dump that fails after its output fails the backup and leaves its packs
/// in the session journal; the next run recovers them and, the output being
/// the same, stores none of it again.
#[cfg(unix)]
#[test]
fn failed_dump_leaves_its_packs_in_the_journal() {
    const DUMP_LEN: usize = 2 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = config_in(dir.path());
    let output = dir.path().join("dump-output");
    fs::write(&output, pseudo_random(DUMP_LEN, 4)).unwrap();
    let dump = |exit: u8| CommandDump {
        name: "db.dump".into(),
        command: format!("cat '{}'; exit {exit}", output.display()),
    };

    let err = backup_with_dump(&config, &src, "s1", &dump(1)).unwrap_err();
    assert!(err.to_string().contains("db.dump"), "{err}");
    let sessions = dir.path().join("repo").join("sessions");
    let journals: Vec<_> = fs::read_dir(&sessions)
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            name.ends_with(".index").then_some(name)
        })
        .collect();
    assert_eq!(journals.len(), 1, "{journals:?}");

    let outcome = backup_with_dump(&config, &src, "s2", &dump(0)).unwrap();
    let items = items_of(&config, "s2");
    let dumped = item(&items, "db.dump").expect("the dump is in the snapshot");
    assert_eq!(dumped.size, DUMP_LEN as u64);
    assert!(
        outcome.stats.deduplicated_size < (DUMP_LEN / 4) as u64,
        "the dump's chunks were recovered, not stored again: {}",
        outcome.stats.deduplicated_size
    );
    check_clean(&config);
}

/// An unchanged dump stores nothing on the next backup: every dump chunk is
/// found again through the one chunk-store entry.
#[cfg(unix)]
#[test]
fn unchanged_dump_stores_nothing_on_the_second_backup() {
    const DUMP_LEN: usize = 2 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let config = config_in(dir.path());
    let output = dir.path().join("dump-output");
    fs::write(&output, pseudo_random(DUMP_LEN, 5)).unwrap();
    let dump = CommandDump {
        name: "db.dump".into(),
        command: format!("cat '{}'", output.display()),
    };

    let first = backup_with_dump(&config, &src, "s1", &dump).unwrap();
    assert!(
        first.stats.deduplicated_size >= DUMP_LEN as u64,
        "{}",
        first.stats.deduplicated_size
    );
    let second = backup_with_dump(&config, &src, "s2", &dump).unwrap();
    assert_eq!(second.stats.deduplicated_size, 0);

    let chunks_of = |snapshot: &str| {
        let items = items_of(&config, snapshot);
        let dumped = item(&items, "db.dump").expect("the dump is in the snapshot");
        assert_eq!(dumped.size, DUMP_LEN as u64);
        dumped.chunks.clone()
    };
    assert_eq!(chunks_of("s1"), chunks_of("s2"));
    check_clean(&config);
}
