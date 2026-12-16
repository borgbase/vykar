use super::*;
use crate::config::CompressionAlgorithm;

const TWO: &str = "\
repositories:
  - url: s3://h/b/one
    min_pack_size: 1000
    hooks:
      before: [echo hi]
    retry:
      max_retries: 3
    sftp_timeout: 30
    limits: {threads: 2}
    s3_soft_delete: true
    label: one
  - label: two
    url: s3://h/b/two
    max_pack_size: 9000
    region: old-region
    hooks:
      after:
        - echo done
    secret_access_key: old-secret
    retry:
      max_retries: 5
# trailing
";

#[test]
fn update_touches_only_the_owned_keys() {
    let form = RepositoryForm {
        region: FieldEdit::Set("new-region".into()),
        secret_access_key: FieldEdit::Set("new-secret".into()),
        ..RepositoryForm::default()
    };
    let out = ok(TWO, update(1, form));
    assert_eq!(
        out,
        TWO.replace("region: old-region", "region: new-region")
            .replace(
                "secret_access_key: old-secret",
                "secret_access_key: new-secret"
            )
    );
}

#[test]
fn update_appends_new_keys_after_unowned_ones() {
    let form = RepositoryForm {
        access_key_id: FieldEdit::Set("AK".into()),
        allow_insecure_http: FieldEdit::Set(true),
        ..RepositoryForm::default()
    };
    let out = ok(TWO, update(0, form));
    assert_eq!(
        out,
        TWO.replace(
            "    label: one\n",
            "    label: one\n    access_key_id: AK\n    allow_insecure_http: true\n"
        )
    );
}

fn enc(edit: EncryptionEdit) -> ConfigEdit {
    update(
        0,
        RepositoryForm {
            encryption: edit,
            ..RepositoryForm::default()
        },
    )
}

fn stored(p: &str) -> EncryptionEdit {
    EncryptionEdit::Override(PassphraseSource::Stored(p.into()))
}

fn command(c: &str) -> EncryptionEdit {
    EncryptionEdit::Override(PassphraseSource::Command(c.into()))
}

const PROMPT: EncryptionEdit = EncryptionEdit::Override(PassphraseSource::Prompt);

#[test]
fn encryption_stored_to_command_and_back() {
    let before = "repositories:\n  - url: /a\n    encryption:\n      passphrase: pw\n";
    assert_eq!(
        ok(before, enc(command("pass show vykar"))),
        "repositories:\n  - url: /a\n    encryption:\n      passcommand: 'pass show vykar'\n"
    );
    let cmd =
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n      passcommand: x\n";
    assert_eq!(
        ok(cmd, enc(stored("pw"))),
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n      passphrase: pw\n"
    );
}

#[test]
fn encryption_inherit() {
    let only_secret =
        "repositories:\n  - url: /a\n    encryption:\n      passphrase: pw\n    label: a\n";
    assert_eq!(
        ok(only_secret, enc(EncryptionEdit::Inherit)),
        "repositories:\n  - url: /a\n    label: a\n"
    );
    let with_mode = "repositories:\n  - url: /a\n    encryption:\n      mode: chacha20poly1305\n      passphrase: pw\n";
    assert_eq!(
        ok(with_mode, enc(EncryptionEdit::Inherit)),
        "repositories:\n  - url: /a\n    encryption:\n      mode: chacha20poly1305\n"
    );
    let null = "repositories:\n  - url: /a\n    encryption:\n";
    assert_eq!(
        ok(null, enc(EncryptionEdit::Inherit)),
        "repositories:\n  - url: /a\n"
    );
    let absent = "repositories:\n  - url: /a\n";
    assert_eq!(ok(absent, enc(EncryptionEdit::Inherit)), absent);
}

#[test]
fn encryption_inherit_removes_a_block_matching_the_global_mode() {
    let top = "encryption:\n  mode: aes256gcm\nrepositories:\n  - url: /a\n";
    let same = format!("{top}    encryption:\n      mode: aes256gcm\n      passphrase: pw\n");
    assert_eq!(ok(&same, enc(EncryptionEdit::Inherit)), top);

    let auto = "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n    label: a\n";
    assert_eq!(
        ok(auto, enc(EncryptionEdit::Inherit)),
        "repositories:\n  - url: /a\n    label: a\n"
    );

    let other = format!("{top}    encryption:\n      mode: chacha20poly1305\n");
    assert_eq!(ok(&other, enc(EncryptionEdit::Inherit)), other);
}

#[test]
fn override_then_inherit_round_trips() {
    let original = "\
encryption:
  mode: aes256gcm
repositories:
  - url: /a
    label: a
  # between
  - url: /b
";
    for edit in [stored("pw"), command("c"), PROMPT] {
        let overridden = ok(original, enc(edit));
        assert_ne!(overridden, original);
        assert_eq!(ok(&overridden, enc(EncryptionEdit::Inherit)), original);
    }
}

#[test]
fn encryption_prompt_writes_a_mode() {
    let absent = "repositories:\n  - url: /a\n";
    assert_eq!(
        ok(absent, enc(PROMPT)),
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n"
    );
    let top = "encryption:\n  mode: aes256gcm\nrepositories:\n  - url: /a\n";
    assert_eq!(
        ok(top, enc(PROMPT)),
        "encryption:\n  mode: aes256gcm\nrepositories:\n  - url: /a\n    encryption:\n      mode: aes256gcm\n"
    );
    let only_secret = "repositories:\n  - url: /a\n    encryption:\n      passcommand: x\n";
    assert_eq!(
        ok(only_secret, enc(PROMPT)),
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n"
    );
    let with_mode =
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n      passphrase: pw\n";
    assert_eq!(
        ok(with_mode, enc(PROMPT)),
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n"
    );
}

/// A new per-entry block replaces the top-level one wholesale, so it copies
/// the top-level mode; without one, only Prompt writes `mode`.
#[test]
fn new_encryption_blocks_copy_the_top_level_mode() {
    let top = "encryption:\n  mode: chacha20poly1305\nrepositories:\n  - url: /a\n";
    assert_eq!(
        ok(top, enc(stored("pw"))),
        format!("{top}    encryption:\n      mode: chacha20poly1305\n      passphrase: pw\n")
    );
    assert_eq!(
        ok(top, enc(command("c"))),
        format!("{top}    encryption:\n      mode: chacha20poly1305\n      passcommand: c\n")
    );
    let added = ok(
        top,
        ConfigEdit::AddRepository(NewRepository {
            passphrase: Some("pw".into()),
            ..new_repo("/b")
        }),
    );
    assert_eq!(
        added,
        format!(
            "{top}  - url: /b\n    encryption:\n      mode: chacha20poly1305\n      passphrase: pw\n"
        )
    );

    let no_top = "repositories:\n  - url: /a\n    encryption:\n";
    assert_eq!(
        ok(no_top, enc(stored("pw"))),
        "repositories:\n  - url: /a\n    encryption:\n      passphrase: pw\n"
    );
    let added = ok(
        "repositories:\n  - url: /a\n",
        ConfigEdit::AddRepository(NewRepository {
            passphrase: Some("pw".into()),
            ..new_repo("/b")
        }),
    );
    assert_eq!(
        added,
        "repositories:\n  - url: /a\n  - url: /b\n    encryption:\n      passphrase: pw\n"
    );
}

#[test]
fn add_repository_writes_a_passcommand() {
    let with_command = |c: &str| {
        ConfigEdit::AddRepository(NewRepository {
            passcommand: Some(c.into()),
            ..new_repo("/b")
        })
    };
    let top = "encryption:\n  mode: chacha20poly1305\nrepositories:\n  - url: /a\n";
    assert_eq!(
        ok(top, with_command("pass show vykar")),
        format!(
            "{top}  - url: /b\n    encryption:\n      mode: chacha20poly1305\n      passcommand: 'pass show vykar'\n"
        )
    );
    let base = "repositories:\n  - url: /a\n";
    let command = r#"security find-generic-password -a "$USER" -s 'vykar' -w $(echo x)"#;
    let out = ok(base, with_command(command));
    let view = EditableConfig::parse(&out).unwrap();
    let entry = view.repositories.items.last().unwrap();
    assert_eq!(
        entry.encryption.view.passcommand.as_ref().unwrap().text(),
        command
    );
    assert!(entry.encryption.view.passphrase.is_none());

    let both = ConfigEdit::AddRepository(NewRepository {
        passphrase: Some("pw".into()),
        passcommand: Some("c".into()),
        ..new_repo("/b")
    });
    assert!(matches!(
        apply(base, &both),
        Err(EditError::InvalidValue {
            field: "passcommand",
            ..
        })
    ));
}

#[test]
fn add_sftp_repository_writes_key() {
    let added = ok(
        "repositories:\n  - url: /a\n",
        ConfigEdit::AddRepository(NewRepository {
            label: Some("nas".into()),
            sftp_key: Some("~/.ssh/id_ed25519".into()),
            ..new_repo("sftp://backup@nas:2222/srv/vykar")
        }),
    );
    assert_eq!(
        added,
        "repositories:\n  - url: /a\n  - url: 'sftp://backup@nas:2222/srv/vykar'\n    label: nas\n    sftp_key: '~/.ssh/id_ed25519'\n"
    );
}

#[test]
fn compression_set_and_remove() {
    let before =
        "repositories:\n  - url: /a\n    compression:\n      algorithm: lz4\n    label: a\n";
    let set = RepositoryForm {
        compression: FieldEdit::Set(CompressionForm {
            algorithm: CompressionAlgorithm::Zstd,
            zstd_level: Some(-3),
        }),
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(before, update(0, set)),
        "repositories:\n  - url: /a\n    compression:\n      algorithm: zstd\n      zstd_level: -3\n    label: a\n"
    );
    let remove = RepositoryForm {
        compression: FieldEdit::Remove,
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(before, update(0, remove)),
        "repositories:\n  - url: /a\n    label: a\n"
    );
}

#[test]
fn update_refuses_a_read_only_target() {
    let flow = "repositories:\n  - url: /a\n    encryption: {passphrase: pw}\n";
    let err = apply(flow, &enc(EncryptionEdit::Inherit)).unwrap_err();
    assert_eq!(
        err,
        EditError::ReadOnly {
            section: "repository",
            reason: ReadOnlyReason::FlowStyle
        }
    );
    assert_eq!(
        apply(flow, &update(5, RepositoryForm::default())),
        Err(EditError::IndexOutOfRange {
            list: "repositories",
            index: 5
        })
    );
}
