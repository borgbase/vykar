use super::super::super::deserialize::STRICT_STRING_ERROR;
use super::*;
use std::fs;
use vykar_common::paths;

#[test]
fn test_hooks_deserialize() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
hooks:
  before_backup:
    - "pg_dump mydb > /tmp/db.sql"
  finally_backup:
    - "rm -f /tmp/db.sql"
  after:
    - "echo done"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].global_hooks.get_hooks("before_backup").len(), 1);
    assert_eq!(repos[0].global_hooks.get_hooks("finally_backup").len(), 1);
    assert_eq!(repos[0].global_hooks.get_hooks("after").len(), 1);
    assert!(repos[0].global_hooks.get_hooks("before").is_empty());
}

#[test]
fn test_hooks_default_empty() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert!(repos[0].global_hooks.is_empty());
    assert!(repos[0].repo_hooks.is_empty());
}

#[test]
fn test_hooks_per_repo() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    label: main
    hooks:
      before:
        - "mount /mnt/nas"
      finally:
        - "umount /mnt/nas"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert!(repos[0].global_hooks.is_empty());
    assert_eq!(repos[0].repo_hooks.get_hooks("before").len(), 1);
    assert_eq!(repos[0].repo_hooks.get_hooks("finally").len(), 1);
}

#[test]
fn test_hooks_validation_rejects_bad_keys() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
hooks:
  before_invalid_command:
    - "echo nope"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("invalid hook key"), "unexpected error: {msg}");
}

#[test]
fn test_hooks_reject_placeholders_at_every_level() {
    let global = r#"
repositories:
  - url: /tmp/repo
hooks:
  failed: logger {error}
"#;
    let per_repo = r#"
repositories:
  - url: /tmp/repo
    hooks:
      failed:
        - "notify-send 'vykar failed: {error}'"
"#;
    let per_source = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    label: docs
    hooks:
      failed: 'notify-send "vykar failed: {error}"'
"#;
    for (yaml, location) in [
        (global, "hook 'failed'"),
        (per_repo, "hook 'failed'"),
        (per_source, "source 'docs': hook 'failed'"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        fs::write(&path, yaml).unwrap();

        let msg = load_and_resolve(&path).unwrap_err().to_string();
        assert!(msg.contains(location), "unexpected error: {msg}");
        assert!(msg.contains("{error}"), "unexpected error: {msg}");
        assert!(msg.contains("VYKAR_ERROR"), "unexpected error: {msg}");
    }
}

#[test]
fn test_hooks_accept_env_vars() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
hooks:
  after_backup: 'echo "Backed up to $VYKAR_REPOSITORY"'
  failed: 'notify-send "vykar $VYKAR_COMMAND failed: $VYKAR_ERROR"'
sources:
  - path: /home/user
    label: docs
    hooks:
      failed: 'logger "$VYKAR_SOURCE_LABEL: $VYKAR_ERROR"'
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    load_and_resolve(&path).unwrap();
}

#[test]
fn test_hooks_rejects_bool_in_command_list() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
hooks:
  before_backup:
    - true
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains(STRICT_STRING_ERROR),
        "unexpected: {err}"
    );
}

#[test]
fn test_hooks_validation_rejects_non_automation_command_keys() {
    let dir = tempfile::tempdir().unwrap();

    for key in ["before_info", "after_init", "failed_run"] {
        let yaml = format!(
            r#"
repositories:
  - url: /tmp/repo
hooks:
  {key}:
    - "echo nope"
"#
        );
        let path = dir.path().join(format!("{key}.yaml"));
        fs::write(&path, yaml).unwrap();

        let err = load_and_resolve(&path).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("invalid hook key"), "unexpected error: {msg}");
        assert!(msg.contains(key), "error should mention key {key}: {msg}");
    }
}

#[test]
fn test_hooks_validation_rejects_bad_repo_keys() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    hooks:
      on_start:
        - "echo nope"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("invalid hook key"), "unexpected error: {msg}");
}

#[test]
fn test_hooks_string_and_list_global_and_repo() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    hooks:
      before: "echo repo-before"
      after:
        - "echo repo-after-1"
        - "echo repo-after-2"
hooks:
  before_backup: "pg_dump mydb > /tmp/db.sql"
  after:
    - "echo done"
  failed: "curl -fsS -m 10 https://hc-ping.com/uuid/fail"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();

    // Global hooks: string and list both work
    assert_eq!(
        repos[0].global_hooks.get_hooks("before_backup"),
        &["pg_dump mydb > /tmp/db.sql"]
    );
    assert_eq!(repos[0].global_hooks.get_hooks("after"), &["echo done"]);
    assert_eq!(
        repos[0].global_hooks.get_hooks("failed"),
        &["curl -fsS -m 10 https://hc-ping.com/uuid/fail"]
    );

    // Per-repo hooks: string and list both work
    assert_eq!(
        repos[0].repo_hooks.get_hooks("before"),
        &["echo repo-before"]
    );
    assert_eq!(
        repos[0].repo_hooks.get_hooks("after"),
        &["echo repo-after-1", "echo repo-after-2"]
    );
}

#[test]
fn test_hooks_rejects_bool_as_string_value() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
hooks:
  before_backup: true
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains(STRICT_STRING_ERROR), "unexpected error: {msg}");
}

#[test]
fn test_sources_simple_single() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - /home/user/documents
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources.len(), 1);
    assert_eq!(repos[0].sources[0].paths, vec!["/home/user/documents"]);
    assert_eq!(repos[0].sources[0].label, "documents");
}

#[test]
fn test_sources_simple_multiple_grouped() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - /home/user/documents
  - /home/user/photos
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    // Multiple simple sources are grouped into a single entry
    assert_eq!(repos[0].sources.len(), 1);
    assert_eq!(
        repos[0].sources[0].paths,
        vec!["/home/user/documents", "/home/user/photos"]
    );
    assert_eq!(repos[0].sources[0].label, "default");
}

#[test]
fn test_sources_rich() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    label: main
sources:
  - path: /home/user/documents
    label: docs
    exclude:
      - "*.tmp"
    retention:
      keep_daily: 14
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources.len(), 1);
    let src = &repos[0].sources[0];
    assert_eq!(src.paths, vec!["/home/user/documents"]);
    assert_eq!(src.label, "docs");
    assert_eq!(src.exclude, vec!["*.tmp"]);
    assert_eq!(src.retention.as_ref().unwrap().keep_daily, Some(14));
}

#[test]
fn test_sources_mixed_simple_and_rich() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - /home/user/photos
  - path: /home/user/documents
    label: docs
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources.len(), 2);
    // Simple entries come first (grouped), then rich entries
    assert_eq!(repos[0].sources[0].label, "photos");
    assert_eq!(repos[0].sources[0].paths, vec!["/home/user/photos"]);
    assert_eq!(repos[0].sources[1].label, "docs");
    assert_eq!(repos[0].sources[1].paths, vec!["/home/user/documents"]);
}

#[test]
fn test_sources_repo_targeting() {
    let yaml = r#"
repositories:
  - url: /backups/local
    label: local
  - url: /backups/remote
    label: remote

sources:
  - path: /home/user/documents
    label: docs
    repos:
      - local
  - path: /home/user/photos
    label: photos
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();

    // local repo should have both (docs targets local, photos targets all)
    let local = &repos[0];
    assert_eq!(local.sources.len(), 2);

    // remote repo should only have photos (docs targets local only)
    let remote = &repos[1];
    assert_eq!(remote.sources.len(), 1);
    assert_eq!(remote.sources[0].label, "photos");
}

#[test]
fn test_sources_exclude_merge() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
exclude_patterns:
  - "*.cache"
sources:
  - path: /home/user/documents
    exclude:
      - "*.tmp"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let src = &repos[0].sources[0];
    // Global + per-source excludes should be merged
    assert_eq!(src.exclude, vec!["*.cache", "*.tmp"]);
}

#[test]
fn test_exclusion_feature_defaults() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - /home/user/documents
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert!(repos[0].config.exclude_if_present.is_empty());
    assert!(!repos[0].config.one_file_system);
    assert!(!repos[0].config.git_ignore);
    assert!(repos[0].config.xattrs.enabled);

    let src = &repos[0].sources[0];
    assert!(src.exclude_if_present.is_empty());
    assert!(!src.one_file_system);
    assert!(!src.git_ignore);
    assert!(src.xattrs_enabled);
}

#[test]
fn test_source_exclusion_feature_overrides() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
exclude_if_present:
  - .nobackup
  - CACHEDIR.TAG
one_file_system: true
git_ignore: false
xattrs:
  enabled: false
sources:
  - path: /home/user/documents
    label: docs
    exclude_if_present:
      - .skip
    one_file_system: false
    git_ignore: true
    xattrs:
      enabled: true
  - path: /home/user/photos
    label: photos
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let docs = repos[0].sources.iter().find(|s| s.label == "docs").unwrap();
    let photos = repos[0]
        .sources
        .iter()
        .find(|s| s.label == "photos")
        .unwrap();

    // Per-source marker list replaces global markers when set.
    assert_eq!(docs.exclude_if_present, vec![".skip"]);
    assert!(!docs.one_file_system);
    assert!(docs.git_ignore);
    assert!(docs.xattrs_enabled);

    // Sources without overrides inherit global defaults.
    assert_eq!(photos.exclude_if_present, vec![".nobackup", "CACHEDIR.TAG"]);
    assert!(photos.one_file_system);
    assert!(!photos.git_ignore);
    assert!(!photos.xattrs_enabled);
}

#[test]
fn test_sources_reject_duplicate_labels() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /a
    label: same
  - path: /b
    label: same
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("duplicate source label"), "unexpected: {msg}");
}

#[test]
fn test_sources_reject_unknown_repo_ref() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
    label: main
sources:
  - path: /home/user
    repos:
      - nonexistent
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("unknown repository"), "unexpected: {msg}");
}

#[test]
fn test_sources_hooks_string_and_list() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    hooks:
      before: "echo single"
      after:
        - "echo first"
        - "echo second"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let hooks = &repos[0].sources[0].hooks;
    assert_eq!(hooks.before, vec!["echo single"]);
    assert_eq!(hooks.after, vec!["echo first", "echo second"]);
    assert!(hooks.failed.is_empty());
    assert!(hooks.finally.is_empty());
}

#[test]
fn test_source_hooks_rejects_unknown_keys() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    hooks:
      before_backup:
        - "echo wrong"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    // deny_unknown_fields on SourceHooksConfig names the key.
    assert!(
        msg.contains("unknown field `before_backup`"),
        "expected deserialization error for unknown hook key, got: {msg}"
    );
}

#[test]
fn test_source_entry_scalar_must_be_a_string() {
    let yaml = "repositories:\n  - url: /tmp/repo\nsources:\n  - 7\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let msg = load_and_resolve(&path).unwrap_err().to_string();
    assert!(
        msg.contains("string value must be quoted"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_empty_url_is_refused() {
    let yaml = "repositories:\n  - url: \"\"\nsources:\n  - /data\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let msg = load_and_resolve(&path).unwrap_err().to_string();
    assert!(
        msg.contains("repository #1: url is empty"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_empty_source_path_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");

    fs::write(
        &path,
        "repositories:\n  - url: /tmp/repo\nsources:\n  - \"\"\n",
    )
    .unwrap();
    let msg = load_and_resolve(&path).unwrap_err().to_string();
    assert!(
        msg.contains("source #1: path is empty"),
        "unexpected: {msg}"
    );

    fs::write(
        &path,
        "repositories:\n  - url: /tmp/repo\nsources:\n  - /data\n  - path: \"\"\n",
    )
    .unwrap();
    let msg = load_and_resolve(&path).unwrap_err().to_string();
    assert!(
        msg.contains("source #2: path is empty"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_empty_sources_allowed() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert!(repos[0].sources.is_empty());
}

#[test]
fn test_tilde_expanded_in_repo_url_and_sources() {
    let yaml = r#"
repositories:
  - url: ~/backups/repo
sources:
  - ~/documents
  - path: ~/photos
    label: pics
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let home = paths::home_dir().unwrap().to_string_lossy().to_string();

    // Repository URL should be expanded
    assert!(
        repos[0].config.repository.url.starts_with(&home),
        "repo url not expanded: {}",
        repos[0].config.repository.url
    );
    // Path::join inserts OS separator at the join point but preserves
    // internal separators from the YAML value ("backups/repo").
    let expected_suffix = format!("{}backups/repo", std::path::MAIN_SEPARATOR);
    assert!(
        repos[0].config.repository.url.ends_with(&expected_suffix),
        "repo url suffix wrong: {}",
        repos[0].config.repository.url
    );

    // Simple source path should be expanded
    assert!(
        repos[0].sources[0].paths[0].starts_with(&home),
        "source path not expanded: {}",
        repos[0].sources[0].paths[0]
    );

    // Rich source path should be expanded
    assert!(
        repos[0].sources[1].paths[0].starts_with(&home),
        "rich source path not expanded: {}",
        repos[0].sources[1].paths[0]
    );
}
