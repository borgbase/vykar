use super::*;
use std::fs;

#[test]
fn test_sources_rich_paths_plural() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - paths:
      - /home/user/documents
      - /home/user/photos
    label: multi
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources.len(), 1);
    let src = &repos[0].sources[0];
    assert_eq!(src.paths, vec!["/home/user/documents", "/home/user/photos"]);
    assert_eq!(src.label, "multi");
}

#[test]
fn test_sources_rich_path_singular_still_works() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user/documents
    label: docs
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources[0].paths, vec!["/home/user/documents"]);
    assert_eq!(repos[0].sources[0].label, "docs");
}

#[test]
fn test_sources_reject_both_path_and_paths() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user/documents
    paths:
      - /home/user/photos
    label: bad
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("cannot have both 'path' and 'paths'"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_sources_reject_neither_path_nor_paths() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - label: bad
    exclude:
      - "*.tmp"
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("must have 'path', 'paths', or 'command_dumps'"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_sources_multi_path_requires_label() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - paths:
      - /home/user/documents
      - /home/user/photos
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("require an explicit 'label'"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_sources_accept_duplicate_basenames_in_multi_path() {
    // Multi-path sources with duplicate basenames are accepted at load
    // time — disambiguation now happens at ResolvedSource::resolve_all
    // via the full-path snapshot prefix. (Issue #143.)
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a").join("docs");
    let b = dir.path().join("b").join("docs");
    fs::create_dir_all(&a).unwrap();
    fs::create_dir_all(&b).unwrap();
    let yaml = format!(
        r#"
repositories:
  - url: /tmp/repo
sources:
  - paths:
      - {}
      - {}
    label: multi
"#,
        a.display(),
        b.display()
    );
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(repos[0].sources[0].paths.len(), 2);
}

#[test]
fn test_sources_reject_empty_paths_list() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - paths: []
    label: empty
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("must not be empty"), "unexpected: {msg}");
}

#[test]
fn test_command_dumps_parse() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    command_dumps:
      - name: mydb.sql
        command: pg_dump mydb
      - name: other.sql
        command: pg_dumpall
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let source = &repos[0].sources[0];
    assert_eq!(source.command_dumps.len(), 2);
    assert_eq!(source.command_dumps[0].name, "mydb.sql");
    assert_eq!(source.command_dumps[0].command, "pg_dump mydb");
    assert_eq!(source.command_dumps[1].name, "other.sql");
}

#[test]
fn test_command_dumps_empty_name_rejected() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    command_dumps:
      - name: ""
        command: echo hi
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("'name' must not be empty"),
        "unexpected: {err}"
    );
}

#[test]
fn test_command_dumps_slash_in_name_rejected() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    command_dumps:
      - name: sub/dir.sql
        command: echo hi
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("must not contain '/' or '\\'"),
        "unexpected: {err}"
    );
}

#[test]
fn test_command_dumps_duplicate_names_rejected() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    command_dumps:
      - name: dump.sql
        command: echo a
      - name: dump.sql
        command: echo b
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string().contains("duplicate name 'dump.sql'"),
        "unexpected: {err}"
    );
}

#[test]
fn test_command_dumps_only_source_no_paths() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - label: databases
    command_dumps:
      - name: all.sql
        command: pg_dumpall
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let repos = load_and_resolve(&path).unwrap();
    let source = &repos[0].sources[0];
    assert!(source.paths.is_empty());
    assert_eq!(source.label, "databases");
    assert_eq!(source.command_dumps.len(), 1);
}

#[test]
fn test_command_dumps_only_source_requires_label() {
    let yaml = r#"
repositories:
  - url: /tmp/repo
sources:
  - command_dumps:
      - name: all.sql
        command: pg_dumpall
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();

    let err = load_and_resolve(&path).unwrap_err();
    assert!(
        err.to_string()
            .contains("dump-only source entries require an explicit 'label'"),
        "unexpected: {err}"
    );
}

#[test]
fn hostname_override_parsed_from_yaml() {
    let yaml = "repositories:\n  - url: /tmp/repo\nsources:\n  - /tmp/src\nhostname: MyOverride\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();
    let repos = load_and_resolve(&path).unwrap();
    assert_eq!(
        repos[0].config.hostname_override.as_deref(),
        Some("MyOverride")
    );
}

#[test]
fn hostname_override_trims_whitespace() {
    let yaml = "repositories:\n  - url: /tmp/repo\nsources:\n  - /tmp/src\nhostname: \"  \"\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();
    let repos = load_and_resolve(&path).unwrap();
    assert!(repos[0].config.hostname_override.is_none());
}

fn load_err(yaml: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    fs::write(&path, yaml).unwrap();
    load_and_resolve(&path).unwrap_err().to_string()
}

#[test]
fn test_rich_source_unknown_field_refused() {
    for yaml in [
        r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    excludes: ["*.tmp"]
"#,
        r#"
repositories:
  - url: /tmp/repo
    label: main
sources:
  - path: /home/user
    label: s
    repo: main
"#,
    ] {
        let msg = load_err(yaml);
        assert!(msg.contains("unknown field"), "unexpected: {msg}");
    }
    let msg = load_err(
        r#"
repositories:
  - url: /tmp/repo
sources:
  - path: /home/user
    excludes: ["*.tmp"]
"#,
    );
    assert!(msg.contains("excludes"), "unexpected: {msg}");
}

#[test]
fn test_command_dump_unknown_field_refused() {
    let msg = load_err(
        r#"
repositories:
  - url: /tmp/repo
sources:
  - label: db
    command_dumps:
      - name: mydb.sql
        command: pg_dump mydb
        cmd: x
"#,
    );
    assert!(
        msg.contains("unknown field") && msg.contains("cmd"),
        "unexpected: {msg}"
    );
}

#[test]
fn test_sources_reject_empty_element_in_paths() {
    for elem in [r#""""#, r#""  ""#] {
        let msg = load_err(&format!(
            "repositories:\n  - url: /tmp/repo\nsources:\n  - paths: [\"/a\", {elem}]\n    label: s\n"
        ));
        assert!(
            msg.contains("source 's': path is empty"),
            "{elem}: unexpected: {msg}"
        );
    }
}

#[test]
fn test_schedule_every_invalid_refused_at_load() {
    for yaml in [
        r#"
repositories:
  - url: /tmp/repo
schedule:
  enabled: true
  every: "6x"
"#,
        r#"
repositories:
  - url: /tmp/repo
    schedule:
      enabled: true
      every: "6x"
"#,
        r#"
repositories:
  - url: /tmp/repo
schedule:
  every: "0h"
"#,
    ] {
        let msg = load_err(yaml);
        assert!(msg.contains("schedule.every"), "unexpected: {msg}");
    }
}

#[test]
fn test_keep_within_validated_at_every_level() {
    fn yaml(level: &str, value: &str) -> String {
        match level {
            "global" => {
                format!("repositories:\n  - url: /tmp/repo\nretention:\n  keep_within: {value}\n")
            }
            "repo" => format!(
                "repositories:\n  - url: /tmp/repo\n    label: nas\n    retention:\n      keep_within: {value}\n"
            ),
            _ => format!(
                "repositories:\n  - url: /tmp/repo\nsources:\n  - path: /a\n    label: docs\n    retention:\n      keep_within: {value}\n"
            ),
        }
    }
    fn load_ok(yaml: &str) -> Vec<ResolvedRepo> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        fs::write(&path, yaml).unwrap();
        load_and_resolve(&path).unwrap()
    }

    for (level, prefix) in [
        ("global", ""),
        ("repo", "repository 'nas': "),
        ("source", "source 'docs': "),
    ] {
        let msg = load_err(&yaml(level, "abc"));
        assert!(
            msg.contains(&format!("{prefix}retention.keep_within: invalid duration")),
            "{level}: unexpected: {msg}"
        );
        for neg in [r#""-1""#, "-1"] {
            let msg = load_err(&yaml(level, neg));
            assert!(
                msg.contains(&format!("{prefix}retention.keep_within: '-1' is negative")),
                "{level} {neg}: unexpected: {msg}"
            );
        }
        let msg = load_err(&yaml(level, r#""99999999999999999""#));
        assert!(
            msg.contains("retention.keep_within: invalid duration"),
            "{level}: unexpected: {msg}"
        );

        for good in ["1w", "2m"] {
            let repos = load_ok(&yaml(level, good));
            let kept = match level {
                "global" | "repo" => repos[0].config.retention.keep_within.clone(),
                _ => repos[0].sources[0]
                    .retention
                    .as_ref()
                    .and_then(|r| r.keep_within.clone()),
            };
            assert_eq!(kept.as_deref(), Some(good), "{level}");
        }
    }
}
