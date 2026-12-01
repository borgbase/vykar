//! Readers against storage that refuses every write (04 step 7's done
//! criterion "restore succeeds against storage that refuses every write",
//! extended): readers register no session marker and take no lock, so a
//! restore, an item listing, find, diff and check open and run with
//! read-only storage access and attempt no write at all; dry runs of prune
//! and delete likewise.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use vykar_storage::local_backend::LocalBackend;
use vykar_storage::{InnerBackend, StorageBackend, delegate_storage_backend};
use vykar_types::error::{Result, VykarError};

use super::mark::Fx;
use crate::commands;
use crate::commands::delete::DeleteResult;
use crate::commands::find::FindFilter;
use crate::commands::list::{ItemStreamReader, LISTING_BATCH_CHUNKS, LISTING_BATCH_STORED_BYTES};
use crate::commands::prune::{PruneListEntry, PruneRequest};
use crate::commands::restore::{RestoreOptions, RestoreRequest, RestoreSelection};
use crate::repo::control::CancelToken;
use crate::repo::{OpenOptions, Repo, TreeChunkSource};

/// Refuses (and counts) every write: PUTs of any kind, staged writes,
/// deletes, directory creation and the temp-file sweep.
struct RefuseWrites {
    inner: LocalBackend,
    writes: Arc<AtomicUsize>,
}

impl RefuseWrites {
    fn refuse(&self, what: &str, key: &str) -> VykarError {
        self.writes.fetch_add(1, Ordering::SeqCst);
        VykarError::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("read-only storage: {what} {key}"),
        ))
    }
}

impl InnerBackend for RefuseWrites {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for RefuseWrites;
    except [
        put, delete, create_dir, put_owned, put_pack, begin_staged_put,
        remove_stale_temp_files, conditional, batch_delete, profile
    ];

    fn conditional(&self) -> Option<&dyn vykar_storage::ConditionalWrite> {
        None
    }

    fn batch_delete(&self) -> Option<&dyn vykar_storage::BatchDelete> {
        None
    }

    fn profile(&self) -> vykar_storage::BackendProfile {
        vykar_storage::BackendProfile {
            staged_put: false,
            ..self.inner.profile()
        }
    }

    fn put(&self, key: &str, _data: &[u8]) -> Result<()> {
        Err(self.refuse("put", key))
    }

    fn put_owned(&self, key: &str, _data: Vec<u8>) -> Result<()> {
        Err(self.refuse("put", key))
    }

    fn put_pack(&self, key: &str, _data: vykar_storage::PackData) -> Result<()> {
        Err(self.refuse("put", key))
    }

    fn begin_staged_put(&self, prefix: &str) -> Result<Option<Box<dyn vykar_storage::StagedPut>>> {
        Err(self.refuse("staged put", prefix))
    }

    fn delete(&self, key: &str) -> Result<()> {
        Err(self.refuse("delete", key))
    }

    fn create_dir(&self, key: &str) -> Result<()> {
        Err(self.refuse("mkdir", key))
    }

    fn remove_stale_temp_files(&self, _older_than: std::time::Duration) -> Result<usize> {
        Err(self.refuse("sweep", "temp files"))
    }
}

/// An encrypted repository (both key copies present, so the open has
/// nothing to backfill) with `s1` and `s2`.
fn fixture() -> Fx {
    let fx = Fx::new();
    let one = fx.src("one");
    std::fs::write(one.join("a.txt"), b"first file").unwrap();
    std::fs::create_dir_all(one.join("sub")).unwrap();
    std::fs::write(one.join("sub/b.txt"), b"second file").unwrap();
    fx.backup(&one, "s1");
    std::fs::write(one.join("c.txt"), b"third file").unwrap();
    fx.backup(&one, "s2");
    fx
}

fn open_read_only(fx: &Fx, writes: &Arc<AtomicUsize>) -> Repo {
    let backend = RefuseWrites {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
        writes: Arc::clone(writes),
    };
    commands::util::open_repo_on(
        Box::new(backend),
        &commands::util::open_request(&fx.config),
        fx.pass,
        OpenOptions::new(),
    )
    .unwrap()
}

#[test]
fn readers_work_against_storage_that_refuses_writes() {
    let fx = fixture();
    let writes = Arc::new(AtomicUsize::new(0));

    // Restore.
    let mut repo = open_read_only(&fx, &writes);
    let dest = fx.src("out");
    let stats = commands::restore::run_on_repo(
        &mut repo,
        &RestoreRequest {
            snapshot: "s2",
            dest: dest.to_str().unwrap(),
            selection: RestoreSelection::All,
            options: RestoreOptions {
                xattrs_enabled: false,
                verify_chunks: true,
                continue_on_error: false,
            },
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert_eq!(stats.files, 3);
    for (rel, data) in [
        ("a.txt", &b"first file"[..]),
        ("sub/b.txt", b"second file"),
        ("c.txt", b"third file"),
    ] {
        assert_eq!(std::fs::read(dest.join(rel)).unwrap(), data, "{rel}");
    }

    // Item listing.
    let mut repo = open_read_only(&fx, &writes);
    let meta = commands::list::load_snapshot_meta(&repo, "s1").unwrap();
    ItemStreamReader::new(&repo)
        .ensure_index(&mut repo)
        .unwrap();
    let mut paths = Vec::new();
    commands::list::for_each_item_by_chunk(
        &repo,
        &meta.item_ptrs,
        TreeChunkSource::CacheFirst,
        LISTING_BATCH_CHUNKS,
        LISTING_BATCH_STORED_BYTES,
        &CancelToken::new(),
        |item| {
            paths.push(item.path);
            Ok(())
        },
    )
    .unwrap();
    assert!(paths.iter().any(|p| p.ends_with("sub/b.txt")), "{paths:?}");

    // Find (its `_on_repo` form: `find::run` takes a config).
    let mut repo = open_read_only(&fx, &writes);
    let entries = repo.manifest().snapshots.clone();
    let filter = FindFilter::build(None, Some("c.txt"), None, None, None, None, None).unwrap();
    let (timelines, _) =
        commands::find::find_on_repo(&mut repo, &entries, &filter, &CancelToken::new()).unwrap();
    assert_eq!(timelines.len(), 1);

    // Diff (likewise).
    let mut repo = open_read_only(&fx, &writes);
    let base = repo.manifest().find_snapshot("s1").unwrap().clone();
    let target = repo.manifest().find_snapshot("s2").unwrap().clone();
    let (diff, _) =
        commands::diff::diff_on_repo(&mut repo, &base, &target, &CancelToken::new()).unwrap();
    assert_eq!(diff.len(), 1, "c.txt added");

    // Check.
    let mut repo = open_read_only(&fx, &writes);
    let result = commands::check::run_on_repo(
        &mut repo,
        &fx.config,
        &commands::check::CheckRequest {
            distrust_server: true,
            ..Default::default()
        },
        None,
        &CancelToken::new(),
    )
    .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);

    assert_eq!(
        writes.load(Ordering::SeqCst),
        0,
        "a reader attempted a write"
    );
}

/// The keep/prune decisions of a prune run as `(action, name)` pairs, sorted.
fn decisions(list: &[PruneListEntry]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = list
        .iter()
        .map(|e| (e.action.clone(), e.snapshot_name.clone()))
        .collect();
    out.sort();
    out
}

fn deleted_names(result: &DeleteResult) -> Vec<&str> {
    result
        .stats
        .iter()
        .map(|s| s.snapshot_name.as_str())
        .collect()
}

#[test]
fn dry_runs_of_prune_and_delete_write_nothing() {
    let fx = fixture();
    let writes = Arc::new(AtomicUsize::new(0));
    let cancel = CancelToken::new();

    let mut repo = open_read_only(&fx, &writes);
    let result = commands::delete::run_on_repo(&mut repo, &["s1", "s1"], true, &cancel).unwrap();
    assert_eq!(deleted_names(&result), ["s1"], "names deduplicated");
    assert!(result.warnings.is_empty());

    let mut repo = open_read_only(&fx, &writes);
    let err = commands::delete::run_on_repo(&mut repo, &["nope"], true, &cancel)
        .err()
        .unwrap();
    assert!(
        matches!(&err, VykarError::SnapshotNotFound(n) if n == "nope"),
        "{err}"
    );

    let mut cfg = fx.config.clone();
    cfg.retention.keep_last = Some(1);
    let dry = PruneRequest {
        dry_run: true,
        ..Default::default()
    };
    let mut repo = open_read_only(&fx, &writes);
    let (stats, list) = commands::prune::run_on_repo(&mut repo, &cfg, &dry, &cancel).unwrap();
    assert_eq!((stats.kept, stats.pruned), (1, 1));
    assert!(stats.warnings.is_empty());
    assert_eq!(
        decisions(&list),
        [
            ("keep".to_string(), "s2".to_string()),
            ("prune".to_string(), "s1".to_string())
        ],
        "a dry run lists every decision"
    );

    let mut repo = open_read_only(&fx, &writes);
    let err = commands::prune::run_on_repo(&mut repo, &fx.config, &dry, &cancel)
        .err()
        .unwrap();
    assert!(
        matches!(&err, VykarError::Config(m) if m.contains("no retention rules configured")),
        "{err}"
    );

    assert_eq!(
        writes.load(Ordering::SeqCst),
        0,
        "a dry run attempted a write"
    );
}

type SessionLog = Arc<Mutex<Vec<(&'static str, String)>>>;

/// Passes everything through and records PUTs and deletes under
/// `sessions/`. Without staged puts or batch deletes, so every such write
/// goes through a recorded method.
struct RecordSessionWrites {
    inner: LocalBackend,
    log: SessionLog,
}

impl RecordSessionWrites {
    fn record(&self, what: &'static str, key: &str) {
        if key.starts_with("sessions/") {
            self.log.lock().unwrap().push((what, key.to_string()));
        }
    }
}

impl InnerBackend for RecordSessionWrites {
    fn inner_backend(&self) -> &dyn StorageBackend {
        &self.inner
    }
}

delegate_storage_backend! {
    for RecordSessionWrites;
    except [
        put, delete, put_owned, put_pack, begin_staged_put, conditional,
        batch_delete, profile
    ];

    fn conditional(&self) -> Option<&dyn vykar_storage::ConditionalWrite> {
        self.inner.conditional()
    }

    fn batch_delete(&self) -> Option<&dyn vykar_storage::BatchDelete> {
        None
    }

    fn profile(&self) -> vykar_storage::BackendProfile {
        vykar_storage::BackendProfile {
            staged_put: false,
            ..self.inner.profile()
        }
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.record("put", key);
        self.inner.put(key, data)
    }

    fn put_owned(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.record("put", key);
        self.inner.put_owned(key, data)
    }

    fn put_pack(&self, key: &str, data: vykar_storage::PackData) -> Result<()> {
        self.record("put", key);
        self.inner.put_pack(key, data)
    }

    fn begin_staged_put(&self, _prefix: &str) -> Result<Option<Box<dyn vykar_storage::StagedPut>>> {
        Ok(None)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.record("delete", key);
        self.inner.delete(key)
    }
}

fn open_recording(fx: &Fx, log: &SessionLog) -> Repo {
    let backend = RecordSessionWrites {
        inner: LocalBackend::new(fx.repo_dir.to_str().unwrap()).unwrap(),
        log: Arc::clone(log),
    };
    commands::util::open_repo_on(
        Box::new(backend),
        &commands::util::open_request(&fx.config),
        fx.pass,
        OpenOptions::new(),
    )
    .unwrap()
}

/// The log holds exactly one marker PUT and the delete of the same key.
fn assert_one_session(log: &SessionLog, what: &str) {
    let entries = std::mem::take(&mut *log.lock().unwrap());
    let is_marker = |k: &str| {
        k.strip_prefix("sessions/")
            .and_then(|r| r.strip_suffix(".json"))
            .is_some_and(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
    };
    let puts: Vec<&String> = entries
        .iter()
        .filter(|(op, k)| *op == "put" && is_marker(k))
        .map(|(_, k)| k)
        .collect();
    assert_eq!(puts.len(), 1, "{what}: {entries:?}");
    assert!(
        entries
            .iter()
            .any(|(op, k)| *op == "delete" && k == puts[0]),
        "{what} deregisters: {entries:?}"
    );
}

#[test]
fn removals_register_a_session_and_dry_runs_do_not() {
    let fx = fixture();
    let log: SessionLog = Arc::new(Mutex::new(Vec::new()));
    let cancel = CancelToken::new();
    let mut cfg = fx.config.clone();
    cfg.retention.keep_last = Some(1);

    let mut repo = open_recording(&fx, &log);
    commands::delete::run_on_repo(&mut repo, &["s1"], true, &cancel).unwrap();
    let mut repo = open_recording(&fx, &log);
    let dry = PruneRequest {
        dry_run: true,
        ..Default::default()
    };
    commands::prune::run_on_repo(&mut repo, &cfg, &dry, &cancel).unwrap();
    assert!(
        log.lock().unwrap().is_empty(),
        "dry runs wrote under sessions/: {:?}",
        log.lock().unwrap()
    );

    let mut repo = open_recording(&fx, &log);
    let (stats, _) =
        commands::prune::run_on_repo(&mut repo, &cfg, &PruneRequest::default(), &cancel).unwrap();
    assert_eq!(stats.pruned, 1);
    assert_one_session(&log, "prune");

    let mut repo = open_recording(&fx, &log);
    let result = commands::delete::run_on_repo(&mut repo, &["s2"], false, &cancel).unwrap();
    assert_eq!(deleted_names(&result), ["s2"]);
    assert_one_session(&log, "delete");
}
