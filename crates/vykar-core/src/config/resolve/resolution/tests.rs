use super::super::super::defaults::*;
use super::*;
use crate::tests::helpers::{make_test_repo, make_test_source};
use std::fs;
use vykar_common::paths;

#[test]
fn test_load_and_resolve_missing_file() {
    let err = load_and_resolve(Path::new("/nonexistent/path/config.yaml")).unwrap_err();
    assert!(err.to_string().contains("cannot read"), "{err}");
}

#[test]
fn test_single_repo() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    label: main
encryption:
  mode: aes256gcm
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 1);
    assert_eq!(repos[0].label.as_deref(), Some("main"));
    assert_eq!(repos[0].config.repository.url, "/tmp/repo");
    assert_eq!(repos[0].config.encryption.mode, "aes256gcm");
    assert_eq!(repos[0].sources.len(), 1);
    assert_eq!(repos[0].sources[0].paths, vec!["/home/user"]);
    assert_eq!(repos[0].sources[0].label, "user");
}

#[test]
fn test_multi_repo_basic() {
    let yaml = r#"
encryption:
  mode: aes256gcm
sources:
  - /home/user
compression:
  algorithm: lz4
retention:
  keep_daily: 7

repositories:
  - url: /backups/local
    label: local
  - url: /backups/remote
    label: remote
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 2);

    assert_eq!(repos[0].label.as_deref(), Some("local"));
    assert_eq!(repos[0].config.repository.url, "/backups/local");
    // Inherits top-level defaults
    assert_eq!(repos[0].config.encryption.mode, "aes256gcm");
    assert_eq!(repos[0].config.compression.algorithm, "lz4");
    assert_eq!(repos[0].config.retention.keep_daily, Some(7));
    assert_eq!(repos[0].sources.len(), 1);
    assert_eq!(repos[0].sources[0].paths, vec!["/home/user"]);

    assert_eq!(repos[1].label.as_deref(), Some("remote"));
    assert_eq!(repos[1].config.repository.url, "/backups/remote");
    assert_eq!(repos[1].sources.len(), 1);
}

#[test]
fn test_cache_dir_empty_string_resolves_to_none() {
    let yaml = r#"
cache_dir: ""
repositories:
  - url: /tmp/repo
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].config.cache_dir, None);
}

#[test]
fn test_cache_dir_whitespace_resolves_to_none() {
    let yaml = r#"
cache_dir: "   "
repositories:
  - url: /tmp/repo
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].config.cache_dir, None);
}

#[test]
fn test_cache_dir_tilde_expands_when_nonempty() {
    let yaml = r#"
cache_dir: "~/vykar-cache"
repositories:
  - url: /tmp/repo
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let home = paths::home_dir().expect("home dir should be available in test env");
    let expected = home.join("vykar-cache").to_string_lossy().to_string();
    assert_eq!(
        repos[0].config.cache_dir.as_deref(),
        Some(expected.as_str())
    );
}

#[test]
fn test_sftp_repository_options_parse() {
    let yaml = r#"
repositories:
  - url: sftp://backup@nas.local/backups/vykar
    sftp_key: /tmp/id_ed25519
    sftp_agent: /tmp/agent.sock
    sftp_known_hosts: /tmp/known_hosts
    sftp_timeout: 60
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 1);
    let repo = &repos[0].config.repository;
    assert_eq!(
        repo.sftp_key.as_deref(),
        Some("/tmp/id_ed25519"),
        "sftp_key should be parsed"
    );
    assert_eq!(
        repo.sftp_agent.as_deref(),
        Some("/tmp/agent.sock"),
        "sftp_agent should be parsed"
    );
    assert_eq!(
        repo.sftp_known_hosts.as_deref(),
        Some("/tmp/known_hosts"),
        "sftp_known_hosts should be parsed"
    );
    assert_eq!(repo.sftp_timeout, Some(60), "sftp_timeout should be parsed");
}

#[test]
fn test_encryption_mode_defaults_to_auto_when_omitted() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].config.encryption.mode, "auto");
}

#[test]
fn test_encryption_mode_chacha20poly1305_parses() {
    let yaml = r#"
encryption:
  mode: chacha20poly1305
repositories:
  - url: /tmp/repo
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].config.encryption.mode, "chacha20poly1305");
}

#[test]
fn test_multi_repo_overrides() {
    let yaml = r#"
encryption:
  mode: aes256gcm
sources:
  - /home/user
compression:
  algorithm: lz4
retention:
  keep_daily: 7

repositories:
  - url: /backups/local
    label: local
  - url: /backups/remote
    label: remote
    encryption:
      mode: aes256gcm
      passcommand: "pass show vykar-remote"
    compression:
      algorithm: zstd
    retention:
      keep_daily: 30
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 2);

    // First repo uses defaults
    let local = &repos[0];
    assert_eq!(local.config.compression.algorithm, "lz4");
    assert_eq!(local.config.retention.keep_daily, Some(7));
    assert_eq!(local.sources.len(), 1);
    assert_eq!(local.sources[0].paths, vec!["/home/user"]);

    // Second repo uses overrides
    let remote = &repos[1];
    assert_eq!(remote.config.compression.algorithm, "zstd");
    assert_eq!(remote.config.retention.keep_daily, Some(30));
    assert_eq!(
        remote.config.encryption.passcommand.as_deref(),
        Some("pass show vykar-remote")
    );
    assert_eq!(remote.sources.len(), 1);
}

#[test]
fn test_limits_inherit_and_repo_override() {
    let yaml = r#"
limits:
  threads: 4
  nice: 5
  connections: 3
  upload_mib_per_sec: 50
  download_mib_per_sec: 80

repositories:
  - url: /backups/local
    label: local
  - url: /backups/remote
    label: remote
    limits:
      threads: 2
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 2);

    let local = &repos[0].config.limits;
    assert_eq!(local.threads, 4);
    assert_eq!(local.nice, 5);
    assert_eq!(local.connections, 3);
    assert_eq!(local.upload_mib_per_sec, 50);
    assert_eq!(local.download_mib_per_sec, 80);

    let remote = &repos[1].config.limits;
    assert_eq!(remote.threads, 2);
    assert_eq!(remote.nice, 0);
    assert_eq!(remote.connections, 2); // default
    assert_eq!(remote.upload_mib_per_sec, 0);
    assert_eq!(remote.download_mib_per_sec, 0);
}

#[test]
fn test_schedule_inherit_and_repo_override() {
    let yaml = r#"
schedule:
  enabled: true
  every: "1d"
  jitter_seconds: 30

repositories:
  - url: /backups/remote
    label: remote
  - url: /backups/nas
    label: nas
    schedule:
      enabled: true
      every: "1h"
      on_startup: true
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();

    let remote = &repos[0].config.schedule;
    assert!(remote.enabled);
    assert_eq!(remote.every.as_deref(), Some("1d"));
    assert_eq!(remote.jitter_seconds, 30);
    assert!(!remote.on_startup);

    // Wholesale override: unset fields fall back to ScheduleConfig defaults,
    // not to the global stanza.
    let nas = &repos[1].config.schedule;
    assert!(nas.enabled);
    assert_eq!(nas.every.as_deref(), Some("1h"));
    assert_eq!(nas.jitter_seconds, 0);
    assert!(nas.on_startup);
}

#[test]
fn test_repo_schedule_every_and_cron_rejected() {
    let yaml = r#"
repositories:
  - url: /backups/nas
    label: nas
    schedule:
      enabled: true
      every: "1h"
      cron: "0 * * * *"
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("mutually exclusive"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_repo_schedule_cadence_without_enabled_rejected() {
    let yaml = r#"
schedule:
  enabled: true
  every: "1d"

repositories:
  - url: /backups/nas
    label: nas
    schedule:
      every: "1h"
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("'enabled' is false") && msg.contains("nas"),
        "unexpected error: {msg}"
    );
}

#[test]
fn test_repo_schedule_explicitly_disabled_is_allowed() {
    // No cadence fields set — the repo simply opts out of the global schedule.
    let yaml = r#"
schedule:
  enabled: true
  every: "1d"

repositories:
  - url: /backups/nas
    label: nas
    schedule:
      enabled: false
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert!(!repos[0].config.schedule.enabled);
}

#[test]
fn test_limits_invalid_nice_rejected() {
    let yaml = r#"
limits:
  nice: 25
repositories:
  - url: /backups/local
sources:
  - /home/user
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("limits.nice"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_multi_repo_pack_size_defaults() {
    let yaml = r#"
repositories:
  - url: /backups/a
    min_pack_size: 1048576
  - url: /backups/b
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].config.repository.min_pack_size, 1048576);
    assert_eq!(
        repos[1].config.repository.min_pack_size,
        default_min_pack_size()
    );
    assert_eq!(
        repos[1].config.repository.max_pack_size,
        default_max_pack_size()
    );
}

#[test]
fn test_missing_repositories_returns_empty_vec() {
    let yaml = r#"
encryption:
  mode: aes256gcm
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let result = load_and_resolve(&path).unwrap();
    assert!(
        result.is_empty(),
        "expected empty vec when repositories key is missing"
    );
}

fn load_err(yaml: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();
    load_and_resolve(&path).unwrap_err().to_string()
}

fn load_ok(yaml: &str) -> Vec<ResolvedRepo> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();
    load_and_resolve(&path).unwrap()
}

fn compression_yaml(algorithm: &str, level: i32) -> String {
    format!(
        "repositories:\n  - url: /tmp/repo\nsources:\n  - /data\n\
         compression:\n  algorithm: {algorithm}\n  zstd_level: {level}\n"
    )
}

#[test]
fn zstd_level_out_of_range_is_rejected() {
    for level in [23, -200000] {
        let err = load_err(&compression_yaml("zstd", level));
        assert!(
            err.contains("compression.zstd_level") && err.contains(&level.to_string()),
            "{level}: unexpected: {err}"
        );
    }
}

#[test]
fn zstd_level_out_of_range_in_repository_override_names_it() {
    let err = load_err(
        "repositories:\n  - url: /tmp/repo\n    label: nas\n    compression:\n      \
         algorithm: zstd\n      zstd_level: 99\nsources:\n  - /data\n",
    );
    assert!(
        err.contains("repository 'nas': compression.zstd_level"),
        "unexpected: {err}"
    );
}

#[test]
fn negative_and_zero_zstd_levels_load() {
    for level in [-5, 0] {
        let repos = load_ok(&compression_yaml("zstd", level));
        assert_eq!(repos[0].config.compression.zstd_level, level);
    }
    // The level is checked whatever the algorithm: `--compression zstd`
    // can select it later.
    let err = load_err(&compression_yaml("lz4", 30));
    assert!(err.contains("compression.zstd_level"), "unexpected: {err}");
}

#[test]
fn compression_defaults_to_auto() {
    use crate::compress::Compression;

    let repos = load_ok("repositories:\n  - url: /tmp/repo\nsources:\n  - /data\n");
    let compression = &repos[0].config.compression;
    assert_eq!(compression.algorithm, "auto");
    assert_eq!(compression.zstd_level, 3);
    assert_eq!(compression.to_compression(), Compression::Auto { level: 3 });

    // A section without `algorithm:` means auto at the given level.
    let repos = load_ok(
        "repositories:\n  - url: /tmp/repo\nsources:\n  - /data\n\
         compression:\n  zstd_level: 6\n",
    );
    assert_eq!(
        repos[0].config.compression.to_compression(),
        Compression::Auto { level: 6 }
    );

    let err = load_err(&compression_yaml("auto", 99));
    assert!(err.contains("compression.zstd_level"), "unexpected: {err}");
    let repos = load_ok(&compression_yaml("auto", -5));
    assert_eq!(
        repos[0].config.compression.to_compression(),
        Compression::Auto { level: -5 }
    );
}

#[test]
fn test_encryption_mode_none_is_refused() {
    let err = load_err("repositories:\n  - url: /tmp/repo\nencryption:\n  mode: none\n");
    assert!(
        err.contains("no longer supported") && err.contains("new repository"),
        "{err}"
    );
}

/// One repository's override saying mode none fails the whole file, and
/// the error names that repository.
#[test]
fn test_encryption_mode_none_on_one_repository_names_it() {
    let err = load_err(
        "repositories:\n  - url: /backups/a\n    label: good\n  - url: /backups/b\n    \
         label: old\n    encryption:\n      mode: none\nencryption:\n  mode: aes256gcm\n",
    );
    assert!(err.contains("no longer supported"), "{err}");
    assert!(err.contains("'old'"), "{err}");
    assert!(!err.contains("'good'"), "{err}");
}

/// Both the top-level section and one override say mode none: the error
/// names both, so one edit does not lead to the same refusal again.
#[test]
fn test_encryption_mode_none_at_both_levels_names_both() {
    let err = load_err(
        "repositories:\n  - url: /backups/a\n    label: good\n  - url: /backups/b\n    \
         label: old\n    encryption:\n      mode: none\nencryption:\n  mode: none\n",
    );
    assert!(err.contains("no longer supported"), "{err}");
    assert!(
        err.contains("the top-level encryption section and repository 'old': "),
        "{err}"
    );
}

#[test]
fn test_unknown_encryption_mode_keeps_the_serde_error() {
    let err = load_err("repositories:\n  - url: /tmp/repo\nencryption:\n  mode: rot13\n");
    assert!(err.contains("unknown variant"), "{err}");
    assert!(!err.contains("no longer supported"), "{err}");
}

#[test]
fn test_empty_repositories_returns_empty_vec() {
    let yaml = r#"
repositories: []
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let result = load_and_resolve(&path).unwrap();
    assert!(result.is_empty(), "expected empty vec for repositories: []");
}

#[test]
fn test_reject_duplicate_labels() {
    let yaml = r#"
repositories:
  - url: /backups/a
    label: same
  - url: /backups/b
    label: same
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("duplicate repository label"),
        "unexpected error: {msg}"
    );
}

#[test]
fn test_reject_duplicate_unlabeled_urls() {
    // Both entries resolve to the name "/backups/a", so `--repo`, the GUI
    // selector and the daemon's per-repo rows could not tell them apart.
    let yaml = r#"
repositories:
  - url: /backups/a
  - url: /backups/a
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("duplicate repository name") && msg.contains("/backups/a"),
        "unexpected error: {msg}"
    );
}

#[test]
fn test_reject_label_colliding_with_unlabeled_url() {
    let yaml = r#"
repositories:
  - url: /backups/a
  - url: /backups/b
    label: /backups/a
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("duplicate repository name"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_labeled_repos_may_share_a_url() {
    // Distinct labels disambiguate, so the same URL twice stays legal.
    let yaml = r#"
repositories:
  - url: /backups/a
    label: docs
  - url: /backups/a
    label: media
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos.len(), 2);
}

#[test]
fn test_select_repo_by_label() {
    let repos = vec![
        make_test_repo("/backups/local", Some("local")),
        make_test_repo("/backups/remote", Some("remote")),
    ];

    let found = select_repo(&repos, "remote").unwrap();
    assert_eq!(found.config.repository.url, "/backups/remote");
}

#[test]
fn test_select_repo_by_url() {
    let repos = vec![
        make_test_repo("/backups/local", Some("local")),
        make_test_repo("/backups/unlabeled", None),
    ];

    let found = select_repo(&repos, "/backups/unlabeled").unwrap();
    assert!(found.label.is_none());
    assert_eq!(found.config.repository.url, "/backups/unlabeled");
}

#[test]
fn test_select_repo_no_match() {
    let repos = vec![make_test_repo("/backups/local", Some("local"))];

    assert!(select_repo(&repos, "nonexistent").is_none());
}

#[test]
fn test_load_and_resolve_keeps_repository_order() {
    let yaml = r#"
repositories:
  - url: /tmp/first
  - url: /tmp/second
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let urls: Vec<&str> = repos
        .iter()
        .map(|r| r.config.repository.url.as_str())
        .collect();
    assert_eq!(urls, ["/tmp/first", "/tmp/second"]);
}

#[test]
fn test_select_sources_by_label() {
    let sources = vec![
        make_test_source("docs"),
        make_test_source("photos"),
        make_test_source("music"),
    ];

    let result = select_sources(&sources, &["photos".into()]).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].label, "photos");
}

#[test]
fn test_select_sources_multiple() {
    let sources = vec![
        make_test_source("docs"),
        make_test_source("photos"),
        make_test_source("music"),
    ];

    let result = select_sources(&sources, &["docs".into(), "music".into()]).unwrap();
    assert_eq!(result.len(), 2);
    assert_eq!(result[0].label, "docs");
    assert_eq!(result[1].label, "music");
}

#[test]
fn test_select_sources_no_match() {
    let sources = vec![make_test_source("docs"), make_test_source("photos")];

    let err = select_sources(&sources, &["nonexistent".into()]).unwrap_err();
    assert!(
        err.contains("no source matching 'nonexistent'"),
        "unexpected: {err}"
    );
    assert!(err.contains("docs"), "should list available sources: {err}");
    assert!(
        err.contains("photos"),
        "should list available sources: {err}"
    );
}

#[test]
fn test_select_sources_empty_selectors() {
    let sources = vec![make_test_source("docs")];

    let result = select_sources(&sources, &[]).unwrap();
    assert!(result.is_empty());
}
