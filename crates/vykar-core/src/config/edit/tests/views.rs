use super::*;

fn view(text: &str) -> EditableConfig {
    match EditableConfig::parse(text) {
        Ok(v) => v,
        Err(e) => panic!("{text:?}: {e}"),
    }
}

fn read_only(e: &Editability) -> ReadOnlyReason {
    match e {
        Editability::ReadOnly(r) => r.clone(),
        Editability::Editable => panic!("expected read-only"),
    }
}

const SAMPLE: &str = "\
encryption:
  mode: aes256gcm
  passcommand: pass show vykar
repositories:
  - url: s3://h:9000/b/r
    label: \"nas\"
    region: eu-1
    access_key_id: AK
    secret_access_key: hunter2-secret
    allow_insecure_http: false
    encryption:
      passphrase: hunter2-secret
    compression:
      algorithm: zstd
      zstd_level: 5
    retention:
      keep_daily: 3
  - url: https://rest/r
    rest_token: tok-secret
sources:
  - /home
  - path: /srv
    label: srv
    repos: [nas]
    retention:
      keep_daily: 1
retention:
  keep_within: 2d
  keep_daily: 7
  keep_weekly: 0
schedule:
  enabled: true
  every: 6h
  on_startup: true
  jitter_seconds: 30
  passphrase_prompt_timeout_seconds: 300
compression:
  algorithm: lz4
";

#[test]
fn sample_gives_raw_scalars_and_forms() {
    let v = view(SAMPLE);
    assert!(v.retention.present && v.retention.editability.is_editable());
    assert_eq!(
        v.retention.view.form(),
        Some(RetentionForm {
            keep_within: Some("2d".into()),
            keep_daily: Some(7),
            keep_weekly: Some(0),
            ..RetentionForm::default()
        })
    );
    assert!(v.schedule.editability.is_editable());
    assert!(v.schedule.view.has_deprecated_prompt_timeout);
    assert_eq!(
        v.schedule.view.form(),
        Some(ScheduleForm {
            enabled: true,
            every: Some("6h".into()),
            cron: None,
            on_startup: true,
            jitter_seconds: 30,
        })
    );
    assert_eq!(v.encryption.view.source(), PassphraseSourceKind::Command);
    assert_eq!(v.encryption.view.mode.as_ref().unwrap().text(), "aes256gcm");
    assert_eq!(
        v.compression.view.form().unwrap().algorithm,
        crate::config::CompressionAlgorithm::Lz4
    );

    assert_eq!(v.repositories.items.len(), 2);
    let nas = &v.repositories.items[0];
    assert_eq!(nas.url.as_ref().unwrap().text(), "s3://h:9000/b/r");
    let label = nas.label.as_ref().unwrap();
    assert_eq!(label.text(), "nas");
    assert!(!label.is_plain());
    assert_eq!(nas.connection.region.as_ref().unwrap().text(), "eu-1");
    assert_eq!(
        nas.connection
            .allow_insecure_http
            .as_ref()
            .unwrap()
            .as_bool(),
        Some(false)
    );
    assert_eq!(nas.encryption.view.source(), PassphraseSourceKind::Stored);
    assert!(nas.compression.editability.is_editable());
    assert_eq!(nas.compression.view.form().unwrap().zstd_level, Some(5));
    assert!(nas.retention.present);
    assert!(nas.editability.is_editable() && nas.removability.is_editable());

    let rest = &v.repositories.items[1];
    assert_eq!(rest.connection.access_token_key, Some(TokenKey::RestToken));
    assert_eq!(
        rest.connection.access_token.as_ref().unwrap().text(),
        "tok-secret"
    );
    assert!(!rest.encryption.present);

    assert_eq!(v.sources.items.len(), 2);
    assert!(
        matches!(&v.sources.items[0].source, SourceView::Plain { path } if path.text() == "/home")
    );
    match &v.sources.items[1].source {
        SourceView::Rich {
            label,
            has_retention,
            repos,
            ..
        } => {
            assert_eq!(label.as_ref().unwrap().text(), "srv");
            assert!(*has_retention);
            assert_eq!(
                repos.iter().map(RawScalar::text).collect::<Vec<_>>(),
                ["nas"]
            );
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn debug_output_has_no_secrets() {
    let v = view(SAMPLE);
    let form = RepositoryForm {
        secret_access_key: FieldEdit::Set("hunter2-secret".into()),
        access_token: FieldEdit::Set("tok-secret".into()),
        encryption: EncryptionEdit::Override(PassphraseSource::Stored("hunter2-secret".into())),
        ..RepositoryForm::default()
    };
    let new = NewRepository {
        secret_access_key: Some("hunter2-secret".into()),
        access_token: Some("tok-secret".into()),
        passphrase: Some("hunter2-secret".into()),
        ..new_repo("/r")
    };
    let new_command = NewRepository {
        passcommand: Some("pass show vykar".into()),
        ..new_repo("/r")
    };
    let command = EncryptionEdit::Override(PassphraseSource::Command("pass show vykar".into()));
    for text in [
        format!("{v:?}"),
        format!("{form:?}"),
        format!("{new:?}"),
        format!("{:?}", update(0, form.clone())),
        format!("{:?}", ConfigEdit::AddRepository(new.clone())),
        format!("{command:?}"),
        format!("{new_command:?}"),
    ] {
        assert!(!text.contains("hunter2-secret"), "{text}");
        assert!(!text.contains("tok-secret"), "{text}");
        assert!(!text.contains("pass show vykar"), "{text}");
    }
}

#[test]
fn retention_field_reasons() {
    let reason = |t: &str| read_only(&view(t).retention.editability);
    assert_eq!(
        reason("retention:\n  keep_daily: ${N}\n"),
        ReadOnlyReason::Placeholder {
            field: "keep_daily"
        }
    );
    for bad in ["0x10", "'7'", "~", "007", "7.0", "-1"] {
        assert_eq!(
            reason(&format!("retention:\n  keep_daily: {bad}\n")),
            ReadOnlyReason::Unrepresentable {
                field: "keep_daily"
            },
            "{bad}"
        );
    }
    assert_eq!(
        reason("retention:\n  keep_daily:\n"),
        ReadOnlyReason::Unrepresentable {
            field: "keep_daily"
        }
    );
    assert_eq!(
        reason("retention:\n  keep_daily: 7\n  keep_forever: 1\n"),
        ReadOnlyReason::UnknownKey
    );
    assert_eq!(
        reason("retention: {keep_daily: 7}\n"),
        ReadOnlyReason::FlowStyle
    );
    assert_eq!(
        reason("retention: &r\n  keep_daily: 7\n"),
        ReadOnlyReason::AnchorOrAlias
    );
    assert_eq!(
        reason("retention:\n  keep_daily: !!int 7\n"),
        ReadOnlyReason::Tag
    );
    assert_eq!(
        reason("retention:\n  keep_within: !!str 7\n"),
        ReadOnlyReason::Tag
    );
    // Zero and an integer keep_within are fine.
    let v = view("retention:\n  keep_daily: 0\n  keep_within: 14\n");
    assert_eq!(
        v.retention.view.form(),
        Some(RetentionForm {
            keep_daily: Some(0),
            keep_within: Some("14".into()),
            ..RetentionForm::default()
        })
    );
    // A null section means defaults: editable, not present.
    let v = view("retention:\n");
    assert!(!v.retention.present && v.retention.editability.is_editable());
}

#[test]
fn integer_leading_zeros_are_unrepresentable() {
    let v = view("repositories:\n  - url: /a\n    compression:\n      zstd_level: -07\n");
    assert_eq!(
        read_only(&v.repositories.items[0].compression.editability),
        ReadOnlyReason::Unrepresentable {
            field: "zstd_level"
        }
    );
    let v = view("schedule:\n  jitter_seconds: 007\n");
    assert_eq!(
        read_only(&v.schedule.editability),
        ReadOnlyReason::Unrepresentable {
            field: "jitter_seconds"
        }
    );
}

#[test]
fn repository_structure_reasons() {
    let alias = "\
encryption: &e
  passphrase: x
repositories:
  - url: /a
    encryption: *e
";
    let v = view(alias);
    assert_eq!(
        read_only(&v.repositories.items[0].editability),
        ReadOnlyReason::AnchorOrAlias
    );
    assert_eq!(
        read_only(&v.encryption.editability),
        ReadOnlyReason::AnchorOrAlias
    );

    let merge = "\
defaults: &d
  region: x
repositories:
  - <<: *d
    url: /a
";
    // `defaults` is unknown to the loader, but the view only reads.
    let v = view(merge);
    assert_eq!(
        read_only(&v.repositories.items[0].editability),
        ReadOnlyReason::MergeKey
    );

    // An alias only in hooks leaves the entry editable.
    let hooks = "\
hooks: &h
  before: [echo]
repositories:
  - url: /a
    hooks: *h
";
    let v = view(hooks);
    let entry = &v.repositories.items[0];
    assert!(entry.editability.is_editable());
    assert!(entry.removability.is_editable());

    // An anchor in entry 0 aliased in entry 1: entry 0 cannot be removed.
    let anchored = "\
repositories:
  - url: /a
    hooks: &h
      before: [echo]
  - url: /b
    hooks: *h
";
    let v = view(anchored);
    assert_eq!(
        read_only(&v.repositories.items[0].removability),
        ReadOnlyReason::AnchorOrAlias
    );
    assert!(v.repositories.items[0].editability.is_editable());
    assert!(v.repositories.items[1].removability.is_editable());
    assert!(matches!(
        apply(anchored, &ConfigEdit::RemoveRepository { index: 0 }),
        Err(EditError::ReadOnly { .. })
    ));

    let tagged = "repositories:\n  - url: /a\n    region: !!str eu\n";
    assert_eq!(
        read_only(&view(tagged).repositories.items[0].editability),
        ReadOnlyReason::Tag
    );

    let both = "repositories:\n  - url: /a\n    access_token: a\n    rest_token: b\n";
    let v = view(both);
    assert_eq!(
        read_only(&v.repositories.items[0].editability),
        ReadOnlyReason::ConflictingKeys
    );
    assert_eq!(
        v.repositories.items[0].connection.access_token_key,
        Some(TokenKey::AccessToken)
    );

    let flow_entry = "repositories:\n  - {url: /a}\n";
    let v = view(flow_entry);
    assert_eq!(
        read_only(&v.repositories.items[0].editability),
        ReadOnlyReason::FlowStyle
    );

    let flow_list = "repositories: [/a]\n";
    assert_eq!(
        read_only(&view(flow_list).repositories.editability),
        ReadOnlyReason::FlowStyle
    );

    let dash_comment = "repositories:\n  - # c\n    url: /a\n";
    let v = view(dash_comment);
    assert_eq!(
        read_only(&v.repositories.items[0].removability),
        ReadOnlyReason::Layout
    );
}

#[test]
fn document_level_reasons() {
    let v = view("\u{FEFF}retention:\n  keep_daily: 7\nrepositories:\n  - url: /a\n");
    assert_eq!(
        read_only(&v.retention.editability),
        ReadOnlyReason::ByteOrderMark
    );
    assert_eq!(
        read_only(&v.schedule.editability),
        ReadOnlyReason::ByteOrderMark
    );
    assert_eq!(
        read_only(&v.repositories.editability),
        ReadOnlyReason::ByteOrderMark
    );
    assert_eq!(
        read_only(&v.repositories.items[0].editability),
        ReadOnlyReason::ByteOrderMark
    );
    assert_eq!(
        read_only(&v.repositories.items[0].removability),
        ReadOnlyReason::ByteOrderMark
    );
    assert_eq!(
        read_only(&v.sources.editability),
        ReadOnlyReason::ByteOrderMark
    );

    let v = view("{retention: {keep_daily: 7}}\n");
    assert_eq!(
        read_only(&v.retention.editability),
        ReadOnlyReason::FlowStyle
    );
    assert_eq!(read_only(&v.sources.editability), ReadOnlyReason::FlowStyle);

    let v = view("retention:\r  keep_daily: 7\r");
    assert_eq!(read_only(&v.retention.editability), ReadOnlyReason::Layout);

    // Keys appended after a `...` line would start a second document.
    for text in ["---\n...\n", "--- ~\n...\n", "# c\n...\n"] {
        let v = view(text);
        assert_eq!(read_only(&v.retention.editability), ReadOnlyReason::Layout);
        assert_eq!(
            apply(text, &ConfigEdit::SetRetention(Some(keep_daily(7)))),
            Err(EditError::ReadOnly {
                section: "retention",
                reason: ReadOnlyReason::Layout
            })
        );
    }

    let v = view("- a\n");
    assert_eq!(
        read_only(&v.retention.editability),
        ReadOnlyReason::NotAMapping
    );

    for bad in [
        "a: 1\n---\nb: 2\n",
        "a: 1\na: 2\n",
        "a:\n\tb: 1\n",
        "a: [\n",
    ] {
        assert!(
            matches!(EditableConfig::parse(bad), Err(EditError::Parse(_))),
            "{bad:?}"
        );
        assert!(matches!(
            apply(bad, &ConfigEdit::SetRetention(None)),
            Err(EditError::Parse(_))
        ));
    }
}

#[test]
fn empty_documents_are_editable() {
    for text in ["", "# only a comment\n", "---\n"] {
        let v = view(text);
        assert!(v.retention.editability.is_editable(), "{text:?}");
        assert!(v.repositories.editability.is_editable(), "{text:?}");
        assert!(v.repositories.items.is_empty());
    }
    assert_eq!(
        ok(
            "---\n",
            ConfigEdit::AddSource(NewSource {
                label: "h".into(),
                paths: vec!["/h".into()],
            })
        ),
        "---\n\nsources:\n  - label: h\n    path: /h\n"
    );
}

#[test]
fn source_removability() {
    let v = view("sources:\n  - /a\n  - path: /b\n    label: &x l\n  - - nested\n");
    assert!(v.sources.items[0].removability.is_editable());
    assert_eq!(
        read_only(&v.sources.items[1].removability),
        ReadOnlyReason::AnchorOrAlias
    );
    // A nested list item starts at its inner dash; the whole line goes.
    assert!(matches!(v.sources.items[2].source, SourceView::Other));
    assert!(v.sources.items[2].removability.is_editable());

    let v = view("sources:\n  -   # c\n    /a\n");
    assert_eq!(
        read_only(&v.sources.items[0].removability),
        ReadOnlyReason::Layout
    );
}

#[test]
fn encryption_inheritable_matches_apply() {
    let entry = |enc: &str| format!("repositories:\n  - url: /a\n{enc}    label: a\n");
    let top = "encryption:\n  mode: aes256gcm\n";
    let alias = |m: &str| format!("x-mode: &m {m}\nencryption:\n  mode: *m\n");
    let cases = [
        (String::new(), entry(""), true),
        (String::new(), entry("    encryption:\n"), true),
        (
            String::new(),
            entry("    encryption:\n      passphrase: pw\n"),
            true,
        ),
        (
            top.to_string(),
            entry("    encryption:\n      mode: aes256gcm\n      passcommand: c\n"),
            true,
        ),
        (
            top.to_string(),
            entry("    encryption:\n      mode: chacha20poly1305\n"),
            false,
        ),
        (
            top.to_string(),
            entry("    encryption:\n      mode: auto\n"),
            false,
        ),
        (
            String::new(),
            entry("    encryption:\n      mode: auto\n      passphrase: pw\n"),
            true,
        ),
        (
            String::new(),
            entry("    encryption:\n      mode: aes256gcm\n"),
            false,
        ),
        (
            alias("aes256gcm"),
            entry("    encryption:\n      mode: aes256gcm\n"),
            true,
        ),
        (
            alias("chacha20poly1305"),
            entry("    encryption:\n      mode: aes256gcm\n"),
            false,
        ),
    ];
    for (head, body, expected) in cases {
        let text = format!("{head}{body}");
        let cfg = view(&text);
        let inheritable = cfg.repositories.items[0].encryption_inheritable;
        assert_eq!(inheritable, expected, "{text:?}");
        let out = apply(
            &text,
            &ConfigEdit::UpdateRepository {
                index: 0,
                form: RepositoryForm {
                    encryption: EncryptionEdit::Inherit,
                    ..RepositoryForm::default()
                },
            },
        )
        .unwrap();
        assert_eq!(
            inheritable,
            !view(&out).repositories.items[0].encryption.present,
            "{text:?}"
        );
    }
}
