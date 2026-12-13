use super::*;

mod corpus;
mod primitives;
mod props;
mod quoting;
mod repository;
mod sources;
mod views;

fn keep_daily(n: u64) -> RetentionForm {
    RetentionForm {
        keep_daily: Some(n),
        ..RetentionForm::default()
    }
}

fn new_repo(url: &str) -> NewRepository {
    NewRepository {
        url: url.to_string(),
        ..NewRepository::default()
    }
}

fn ok(text: &str, edit: ConfigEdit) -> String {
    match apply(text, &edit) {
        Ok(out) => out,
        Err(e) => panic!("{edit:?} on {text:?}: {e}"),
    }
}

fn update(index: usize, form: RepositoryForm) -> ConfigEdit {
    ConfigEdit::UpdateRepository { index, form }
}

/// Write `text` to a temp file and load it the way the CLI does.
fn load(text: &str) -> vykar_types::error::Result<Vec<crate::config::ResolvedRepo>> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vykar.yaml");
    std::fs::write(&path, text).unwrap();
    crate::config::load_and_resolve(&path)
}

#[test]
fn defaults_guard_source_and_compression_sections_independently() {
    let source = ConfigEdit::UpdateDefaults(DefaultsForm {
        git_ignore: FieldEdit::Set(true),
        ..Default::default()
    });
    let compression = ConfigEdit::UpdateDefaults(DefaultsForm {
        compression: FieldEdit::Remove,
        ..Default::default()
    });
    let text = "git_ignore: ${FLAG}\ncompression:\n  algorithm: auto\n";
    assert!(matches!(
        apply(text, &source),
        Err(EditError::ReadOnly { .. })
    ));
    assert_eq!(ok(text, compression.clone()), "git_ignore: ${FLAG}\n");
    let text = "compression:\n  future_option: 1\n";
    assert!(matches!(
        apply(text, &compression),
        Err(EditError::ReadOnly { .. })
    ));
    assert!(ok(text, source).starts_with(text));
}

#[test]
fn new_defaults_go_above_the_lists() {
    let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
        passphrase_source: Some(PassphraseSource::Stored("pw".into())),
        compression: FieldEdit::Set(CompressionForm {
            algorithm: crate::config::CompressionAlgorithm::Zstd,
            zstd_level: Some(5),
        }),
        ..Default::default()
    });
    let text = "# Destinations\nrepositories:\n  - url: /a\n\nsources:\n  - /h\n";
    let out = ok(text, edit.clone());
    assert!(out.ends_with(text), "{out}");
    let head = &out[..out.len() - text.len()];
    assert!(
        head.contains("compression:\n") && head.contains("encryption:\n"),
        "{out}"
    );
    let text = "sources:\n  - /h\nrepositories:\n  - url: /a\n";
    assert!(ok(text, edit).ends_with(text));
}

#[test]
fn default_passphrase_switches_sources_without_touching_modes_or_overrides() {
    let edit = |source| {
        ConfigEdit::UpdateDefaults(DefaultsForm {
            passphrase_source: Some(source),
            ..DefaultsForm::default()
        })
    };
    let repositories =
        "repositories:\n  - url: /a\n  - url: /b\n    encryption:\n      passphrase: private\n";
    for top in ["", "encryption:\n  mode: aes256gcm # preserve\n"] {
        let input = format!("{top}{repositories}");
        let stored = edit(PassphraseSource::Stored("shared secret".into()));
        assert!(!format!("{stored:?}").contains("shared secret"));
        let text = ok(&input, stored);
        let cfg = EditableConfig::parse(&text).unwrap();
        assert_eq!(cfg.encryption.view.source(), PassphraseSourceKind::Stored);
        let command = edit(PassphraseSource::Command("pass show secret".into()));
        assert!(!format!("{command:?}").contains("pass show secret"));
        let text = ok(&text, command);
        assert!(text.contains(repositories));
        assert!(!text.contains("shared secret"));
        let cfg = EditableConfig::parse(&text).unwrap();
        assert_eq!(cfg.encryption.view.source(), PassphraseSourceKind::Command);
        let text = ok(&text, edit(PassphraseSource::Prompt));
        assert_eq!(text.trim(), input.trim());
    }
}

#[test]
fn default_passphrase_rejects_empty_values_and_preserves_unsupported_sections() {
    for source in [
        PassphraseSource::Stored(String::new()),
        PassphraseSource::Command(" ".into()),
    ] {
        let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
            passphrase_source: Some(source),
            ..Default::default()
        });
        assert!(matches!(
            apply("", &edit),
            Err(EditError::InvalidValue { .. })
        ));
    }
    let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
        passphrase_source: Some(PassphraseSource::Prompt),
        ..Default::default()
    });
    assert!(matches!(
        apply("encryption: {passphrase: existing}\n", &edit),
        Err(EditError::ReadOnly { .. })
    ));
}

#[test]
fn list_edits_preserve_surviving_scalars() {
    let old = "exclude_patterns:\n  - \"*.tmp\" # cache\n  - old\n  - \".DS_Store\"\n\nsources:\n  - /docs\n";
    let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
        exclude_patterns: FieldEdit::Set(vec!["*.tmp".into(), ".DS_Store".into(), "new".into()]),
        one_file_system: FieldEdit::Set(true),
        ..Default::default()
    });
    let expected = "exclude_patterns:\n  - \"*.tmp\" # cache\n  - \".DS_Store\"\n  - \"new\"\n\none_file_system: true\n\nsources:\n  - /docs\n";
    for lb in ["\n", "\r\n"] {
        assert_eq!(
            ok(&old.replace('\n', lb), edit.clone()),
            expected.replace('\n', lb)
        );
    }
}

#[test]
fn appended_patterns_follow_double_quoted_siblings() {
    for (old, expected) in [
        (
            "  - \"*.tmp\"\n",
            "  - \"*.tmp\"\n  - \"*.log\"\n  - \"a\\\\b\\\"c\"\n",
        ),
        ("[\"*.tmp\"]\n", "[\"*.tmp\", \"*.log\", \"a\\\\b\\\"c\"]\n"),
    ] {
        let separator = if old.starts_with('[') { " " } else { "\n" };
        let prefix = format!("exclude_patterns:{separator}");
        let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
            exclude_patterns: FieldEdit::Set(vec![
                "*.tmp".into(),
                "*.log".into(),
                "a\\b\"c".into(),
            ]),
            ..Default::default()
        });
        assert_eq!(
            ok(&format!("{prefix}{old}"), edit),
            format!("{prefix}{expected}")
        );
    }
}

#[test]
fn defaults_keep_inline_quotes_and_comments() {
    let old = "exclude_patterns: [\"*.tmp\", '.DS_Store'] # cache\nsources:\n  - /docs\n";
    let edit = ConfigEdit::UpdateDefaults(DefaultsForm {
        exclude_patterns: FieldEdit::Set(vec!["*.tmp".into(), "a,b".into()]),
        ..Default::default()
    });
    assert_eq!(ok(old, edit), old.replace("'.DS_Store'", "'a,b'"));
}

#[test]
fn nested_policies_round_trip_and_protect_unknown_rules() {
    let text = "repositories:\n  - url: /repo\nsources:\n  - path: /docs\n";
    let custom = update(
        0,
        RepositoryForm {
            retention: FieldEdit::Set(keep_daily(3)),
            schedule: FieldEdit::Set(ScheduleForm {
                enabled: true,
                every: Some("6h".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let with_repo = ok(text, custom.clone());
    let source = |retention| ConfigEdit::UpdateSource {
        index: 0,
        form: SourceForm {
            retention,
            ..Default::default()
        },
    };
    let keep_all = ok(&with_repo, source(FieldEdit::Set(RetentionForm::default())));
    assert!(keep_all.contains("retention: {}"));
    assert_eq!(ok(&keep_all, source(FieldEdit::Remove)), with_repo);
    let both = ok(&with_repo, source(FieldEdit::Set(keep_daily(7))));
    let cfg = EditableConfig::parse(&both).unwrap();
    assert_eq!(
        cfg.sources.items[0].retention.view.form(),
        Some(keep_daily(7))
    );
    assert_eq!(
        cfg.repositories.items[0].retention.view.form(),
        Some(keep_daily(3))
    );
    assert_eq!(
        cfg.repositories.items[0]
            .schedule
            .view
            .form()
            .unwrap()
            .every
            .as_deref(),
        Some("6h")
    );
    assert_eq!(ok(&both, source(FieldEdit::Remove)), with_repo);
    assert_eq!(
        ok(
            &with_repo,
            update(
                0,
                RepositoryForm {
                    schedule: FieldEdit::Remove,
                    retention: FieldEdit::Remove,
                    ..Default::default()
                }
            )
        ),
        text
    );
    let future = with_repo.replace("keep_daily", "future_rule");
    assert!(matches!(
        apply(&future, &custom),
        Err(EditError::ReadOnly { .. })
    ));
}
