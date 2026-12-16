use super::*;
use crate::config::minimal_config_template;

#[test]
fn replace_top_level_block_keeps_surrounding_comments() {
    let before = "\
# head
retention:  # same-line, lost
  keep_daily: 7
  keep_weekly: 4
# after
sources:
  - /home
";
    let after = "\
# head
retention:
  keep_daily: 3
# after
sources:
  - /home
";
    assert_eq!(
        ok(before, ConfigEdit::SetRetention(Some(keep_daily(3)))),
        after
    );
}

#[test]
fn new_key_keeps_the_comment_above_a_list_attached() {
    let text = "\
encryption:
  mode: auto
  # indented: stays with encryption

# Where backups go
# (two lines)
repositories:
  - url: /a
# What to back up
sources:
  - /h
";
    let expected = "\
encryption:
  mode: auto
  # indented: stays with encryption

retention:
  keep_daily: 7

# Where backups go
# (two lines)
repositories:
  - url: /a
# What to back up
sources:
  - /h
";
    assert_eq!(
        ok(text, ConfigEdit::SetRetention(Some(keep_daily(7)))),
        expected
    );
    assert_eq!(ok(expected, ConfigEdit::SetRetention(None)), text);

    let compact = "encryption:\n  mode: auto\n# Lists\nsources:\n  - /h\n";
    assert_eq!(
        ok(compact, ConfigEdit::SetRetention(Some(keep_daily(7)))),
        "encryption:\n  mode: auto\nretention:\n  keep_daily: 7\n# Lists\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(
            "# Lists\nsources:\n  - /h\n",
            ConfigEdit::SetRetention(Some(keep_daily(7)))
        ),
        "retention:\n  keep_daily: 7\n\n# Lists\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(
            "retention:\n  keep_daily: 7\n\n# Lists\nsources:\n  - /h\n",
            ConfigEdit::SetRetention(None)
        ),
        "# Lists\nsources:\n  - /h\n"
    );
}

#[test]
fn replace_reuses_the_existing_indentation_step() {
    let before = "retention:\n    keep_daily: 7\nsources:\n  - /h\n";
    let after = "retention:\n    keep_daily: 3\nsources:\n  - /h\n";
    assert_eq!(
        ok(before, ConfigEdit::SetRetention(Some(keep_daily(3)))),
        after
    );
}

#[test]
fn new_top_level_key_goes_before_the_lists() {
    assert_eq!(
        ok(
            "sources:\n  - /home\n",
            ConfigEdit::SetRetention(Some(keep_daily(7)))
        ),
        "retention:\n  keep_daily: 7\n\nsources:\n  - /home\n"
    );
    assert_eq!(
        ok(
            "compression:\n  algorithm: zstd\n",
            ConfigEdit::SetRetention(Some(keep_daily(7)))
        ),
        "compression:\n  algorithm: zstd\n\nretention:\n  keep_daily: 7\n"
    );
    assert_eq!(
        ok(
            "sources:\n  - /h\n",
            ConfigEdit::AddRepository(new_repo("/b"))
        ),
        "sources:\n  - /h\n\nrepositories:\n  - url: /b\n"
    );
    let template = minimal_config_template();
    let out = ok(template, ConfigEdit::SetRetention(Some(keep_daily(7))));
    assert_eq!(out, format!("{template}\nretention:\n  keep_daily: 7\n"));
}

#[test]
fn empty_and_comment_only_files() {
    assert_eq!(
        ok("", ConfigEdit::SetRetention(Some(keep_daily(7)))),
        "retention:\n  keep_daily: 7\n"
    );
    assert_eq!(
        ok("# c\n", ConfigEdit::SetRetention(Some(keep_daily(7)))),
        "# c\n\nretention:\n  keep_daily: 7\n"
    );
    assert_eq!(
        ok(
            "",
            ConfigEdit::AddSource(NewSource {
                label: "home".into(),
                paths: vec!["/home".into()],
            })
        ),
        "sources:\n  - label: home\n    path: /home\n"
    );
}

#[test]
fn removing_an_appended_key_restores_the_original_line_endings() {
    for lb in ["\n", "\r\n"] {
        for final_break in ["", lb, &format!("{lb}{lb}"), &format!("{lb}# end{lb}")] {
            let text = format!("compression:{lb}  algorithm: zstd{final_break}");
            let with = ok(&text, ConfigEdit::SetRetention(Some(keep_daily(7))));
            assert_eq!(ok(&with, ConfigEdit::SetRetention(None)), text);
        }
    }
}

#[test]
fn replace_null_valued_key() {
    let before = "retention:\n  # keep_daily: 7\nsources:\n";
    assert_eq!(
        ok(before, ConfigEdit::SetRetention(Some(keep_daily(7)))),
        "retention:\n  keep_daily: 7\n  # keep_daily: 7\nsources:\n"
    );
}

#[test]
fn emptied_root_reads_as_null() {
    assert_eq!(
        ok(
            "retention:\n  keep_daily: 7\n",
            ConfigEdit::SetRetention(None)
        ),
        ""
    );
    let template = minimal_config_template();
    let with = format!("{template}retention:\n  keep_daily: 7\n");
    assert_eq!(ok(&with, ConfigEdit::SetRetention(None)), template);
    assert_eq!(
        ok(
            &with,
            ConfigEdit::SetRetention(Some(RetentionForm::default()))
        ),
        template
    );
}

#[test]
fn crlf_is_preserved() {
    let before = "repositories:\r\n  - url: /a\r\nsources:\r\n  - /home\r\n";
    let out = ok(
        before,
        ConfigEdit::AddSource(NewSource {
            label: "b".into(),
            paths: vec!["/b".into()],
        }),
    );
    assert_eq!(
        out,
        "repositories:\r\n  - url: /a\r\nsources:\r\n  - /home\r\n  - label: b\r\n    path: /b\r\n"
    );
    let out = ok(before, ConfigEdit::SetRetention(Some(keep_daily(7))));
    assert_eq!(
        out,
        "retention:\r\n  keep_daily: 7\r\n\r\nrepositories:\r\n  - url: /a\r\nsources:\r\n  - /home\r\n"
    );
    let out = ok(
        "# lists\r\nrepositories:\r\n  - url: /a\r\n",
        ConfigEdit::SetRetention(Some(keep_daily(7))),
    );
    assert_eq!(
        out,
        "retention:\r\n  keep_daily: 7\r\n\r\n# lists\r\nrepositories:\r\n  - url: /a\r\n"
    );
    assert!(!out.replace("\r\n", "").contains('\n'));
}

#[test]
fn missing_final_newline_stays_missing() {
    // Insert at EOF.
    assert_eq!(
        ok(
            "compression:\n  algorithm: zstd",
            ConfigEdit::SetRetention(Some(keep_daily(7)))
        ),
        "compression:\n  algorithm: zstd\n\nretention:\n  keep_daily: 7"
    );
    // Insert before the lists.
    assert_eq!(
        ok(
            "sources:\n  - /home",
            ConfigEdit::SetRetention(Some(keep_daily(7)))
        ),
        "retention:\n  keep_daily: 7\n\nsources:\n  - /home"
    );
    // Replace at EOF.
    assert_eq!(
        ok(
            "retention:\n  keep_daily: 7",
            ConfigEdit::SetRetention(Some(keep_daily(3)))
        ),
        "retention:\n  keep_daily: 3"
    );
    // Remove at EOF.
    assert_eq!(
        ok(
            "sources:\n  - /a\nretention:\n  keep_daily: 7",
            ConfigEdit::SetRetention(None)
        ),
        "sources:\n  - /a"
    );
    assert_eq!(
        ok(
            "sources:\n  - /a\n  - /b",
            ConfigEdit::RemoveSource { index: 1 }
        ),
        "sources:\n  - /a"
    );
    // With a final newline, it stays.
    assert_eq!(
        ok(
            "sources:\n  - /a\n  - /b\n",
            ConfigEdit::RemoveSource { index: 1 }
        ),
        "sources:\n  - /a\n"
    );
}

#[test]
fn remove_key_layouts() {
    let first_on_line = "repositories:\n  - url: /a\n    region: x\n    label: l\n";
    let form = RepositoryForm {
        region: FieldEdit::Remove,
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(first_on_line, update(0, form.clone())),
        "repositories:\n  - url: /a\n    label: l\n"
    );
    let after_dash = "repositories:\n  - region: x\n    url: /a\n";
    assert_eq!(
        ok(after_dash, update(0, form)),
        "repositories:\n  - url: /a\n"
    );

    let only_key = "repositories:\n  - region: x\n";
    let path = [tree::Seg::Key("repositories"), tree::Seg::Index(0)];
    assert!(matches!(
        splice::remove_key(only_key, &path, "region"),
        Err(EditError::Internal(_))
    ));
}

#[test]
fn append_repository() {
    assert_eq!(
        ok(
            "repositories:\n  - url: /a\n",
            ConfigEdit::AddRepository(new_repo("/b"))
        ),
        "repositories:\n  - url: /a\n  - url: /b\n"
    );
    assert_eq!(
        ok(
            "repositories:\n- url: /a\n",
            ConfigEdit::AddRepository(new_repo("/b"))
        ),
        "repositories:\n- url: /a\n- url: /b\n"
    );
    assert_eq!(
        ok(
            "sources:\n  - /h\n",
            ConfigEdit::AddRepository(new_repo("/b"))
        ),
        "sources:\n  - /h\n\nrepositories:\n  - url: /b\n"
    );
    let full = NewRepository {
        url: "s3://h:9000/b/r".into(),
        label: Some("nas".into()),
        region: Some("eu-1".into()),
        access_key_id: Some("AK".into()),
        secret_access_key: Some("SK".into()),
        access_token: None,
        sftp_key: None,
        allow_insecure_http: true,
        passphrase: Some("pw".into()),
        passcommand: None,
    };
    assert_eq!(
        ok(
            "repositories:\n  - url: /a\n",
            ConfigEdit::AddRepository(full)
        ),
        "\
repositories:
  - url: /a
  - url: 's3://h:9000/b/r'
    label: nas
    region: eu-1
    access_key_id: AK
    secret_access_key: SK
    allow_insecure_http: true
    encryption:
      passphrase: pw
"
    );
}

/// Text inserted after the last item lands before that item's trailing
/// commented-out lines (cosmetic; the data is unchanged).
#[test]
fn append_lands_before_trailing_comments() {
    assert_eq!(
        ok(
            "repositories:\n  - url: /a\n    # label: x\n",
            ConfigEdit::AddRepository(new_repo("/b"))
        ),
        "repositories:\n  - url: /a\n  - url: /b\n    # label: x\n"
    );
}

#[test]
fn remove_items() {
    let three = "\
repositories:
  - url: /a
    label: a
  # comment above b
  - url: /b
    label: b
  - url: /c
sources:
  - /h
";
    assert_eq!(
        ok(three, ConfigEdit::RemoveRepository { index: 1 }),
        "repositories:\n  - url: /a\n    label: a\n  # comment above b\n  - url: /c\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(three, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:\n  # comment above b\n  - url: /b\n    label: b\n  - url: /c\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(three, ConfigEdit::RemoveRepository { index: 2 }),
        "repositories:\n  - url: /a\n    label: a\n  # comment above b\n  - url: /b\n    label: b\nsources:\n  - /h\n"
    );
    assert_eq!(
        apply(three, &ConfigEdit::RemoveRepository { index: 3 }),
        Err(EditError::IndexOutOfRange {
            list: "repositories",
            index: 3
        })
    );

    let one = "repositories:\n  - url: /a\nsources:\n  - /h\n";
    let out = ok(one, ConfigEdit::RemoveRepository { index: 0 });
    assert_eq!(out, "repositories:\nsources:\n  - /h\n");
    assert!(load(&out).unwrap().is_empty());
}

/// The parser ends a block scalar after the next line's indentation; edit
/// ranges must still stop at that line's start.
#[test]
fn block_scalar_before_a_sibling_item() {
    let text = "\
repositories:
  - url: /a
    hooks:
      before: |
        echo hi
  - url: /b
sources:
  - path: /s
    hooks:
      before: >-
        dump
  - /h
";
    assert_eq!(
        ok(text, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:\n  - url: /b\nsources:\n  - path: /s\n    hooks:\n      before: >-\n        dump\n  - /h\n"
    );
    assert_eq!(
        ok(text, ConfigEdit::RemoveSource { index: 0 }),
        "repositories:\n  - url: /a\n    hooks:\n      before: |\n        echo hi\n  - url: /b\nsources:\n  - /h\n"
    );
    let region = RepositoryForm {
        region: FieldEdit::Set("eu".into()),
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(text, update(0, region)),
        "repositories:\n  - url: /a\n    hooks:\n      before: |\n        echo hi\n    region: eu\n  - url: /b\nsources:\n  - path: /s\n    hooks:\n      before: >-\n        dump\n  - /h\n"
    );
}

#[test]
fn block_scalar_before_a_sibling_key() {
    let stored = RepositoryForm {
        encryption: EncryptionEdit::Override(PassphraseSource::Stored("pw".into())),
        ..RepositoryForm::default()
    };
    let same_indent = "repositories:\n  - url: /a\n    encryption:\n      passcommand: |\n        cat k\n      mode: auto\n";
    assert_eq!(
        ok(same_indent, update(0, stored.clone())),
        "repositories:\n  - url: /a\n    encryption:\n      mode: auto\n      passphrase: pw\n"
    );
    let outer = "repositories:\n  - url: /a\n    encryption:\n      passcommand: >-\n        cat\n        k\n    label: a\n";
    assert_eq!(
        ok(outer, update(0, stored)),
        "repositories:\n  - url: /a\n    encryption:\n      passphrase: pw\n    label: a\n"
    );
    let inherit = RepositoryForm {
        encryption: EncryptionEdit::Inherit,
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(outer, update(0, inherit)),
        "repositories:\n  - url: /a\n    label: a\n"
    );
}

/// An indented comment after a block scalar stays, and an appended item lands
/// before it as in `append_lands_before_trailing_comments`.
#[test]
fn block_scalar_before_an_indented_comment() {
    let text = "\
repositories:
  - url: /a
    hooks:
      before: |
        echo hi
  # - url: /old
sources:
  - /h
";
    assert_eq!(
        ok(text, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:\n  # - url: /old\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(text, ConfigEdit::AddRepository(new_repo("/b"))),
        "repositories:\n  - url: /a\n    hooks:\n      before: |\n        echo hi\n  - url: /b\n  # - url: /old\nsources:\n  - /h\n"
    );
}

#[test]
fn empty_block_scalar_before_an_indented_line() {
    let text = "\
repositories:
  - url: /a
    hooks:
      before: |
  # - url: /old
sources:
  - /h
";
    assert_eq!(
        ok(text, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:\n  # - url: /old\nsources:\n  - /h\n"
    );
    assert_eq!(
        ok(text, ConfigEdit::AddRepository(new_repo("/b"))),
        "repositories:\n  - url: /a\n    hooks:\n      before: |\n  - url: /b\n  # - url: /old\nsources:\n  - /h\n"
    );

    for scalar in ["|", ">-", "|\n"] {
        let text = format!("repositories:\n  - url: /a\n    label: {scalar}\n  - url: /b\n");
        assert_eq!(
            ok(&text, ConfigEdit::RemoveRepository { index: 0 }),
            "repositories:\n  - url: /b\n"
        );
    }
}

#[test]
fn block_scalar_at_the_end_of_the_file() {
    let text = "repositories:\n  - url: /a\n    hooks:\n      before: |\n        echo hi\n";
    assert_eq!(
        ok(text, ConfigEdit::AddRepository(new_repo("/b"))),
        format!("{text}  - url: /b\n")
    );
    assert_eq!(
        ok(text, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:\n"
    );

    let unterminated = text.trim_end();
    assert_eq!(
        ok(unterminated, ConfigEdit::AddRepository(new_repo("/b"))),
        format!("{text}  - url: /b")
    );
    assert_eq!(
        ok(unterminated, ConfigEdit::RemoveRepository { index: 0 }),
        "repositories:"
    );
    assert_eq!(
        ok(unterminated, ConfigEdit::SetRetention(Some(keep_daily(7)))),
        format!("retention:\n  keep_daily: 7\n\n{unterminated}")
    );
}

#[test]
fn rest_token_is_renamed_in_place_and_removed() {
    let before = "repositories:\n  - url: https://h/r\n    rest_token: old\n    label: r\n";
    let set = RepositoryForm {
        access_token: FieldEdit::Set("new".into()),
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(before, update(0, set)),
        "repositories:\n  - url: https://h/r\n    access_token: new\n    label: r\n"
    );
    let remove = RepositoryForm {
        access_token: FieldEdit::Remove,
        ..RepositoryForm::default()
    };
    assert_eq!(
        ok(before, update(0, remove)),
        "repositories:\n  - url: https://h/r\n    label: r\n"
    );
}

#[test]
fn post_condition_refuses_a_corrupted_splice() {
    fn drop_last_byte(
        text: &str,
        edit: &ConfigEdit,
        old: &plain::PlainNode,
    ) -> Result<String, EditError> {
        let mut out = splice_edit(text, edit, old)?;
        out.pop();
        out.pop();
        Ok(out)
    }
    fn change_digit(
        text: &str,
        edit: &ConfigEdit,
        old: &plain::PlainNode,
    ) -> Result<String, EditError> {
        Ok(splice_edit(text, edit, old)?.replace('7', "8"))
    }
    let text = "sources:\n  - /home\n";
    let edit = ConfigEdit::SetRetention(Some(keep_daily(7)));
    assert!(matches!(
        apply_with(text, &edit, drop_last_byte),
        Err(EditError::Internal(_))
    ));
    assert!(matches!(
        apply_with(text, &edit, change_digit),
        Err(EditError::Internal(_))
    ));
}

/// A later step of a splice chain that cannot parse what an earlier step
/// wrote reports a mismatch, not a parse error in the user's file.
#[test]
fn parse_error_inside_the_splicer_is_a_mismatch() {
    fn break_then_splice(
        text: &str,
        edit: &ConfigEdit,
        old: &plain::PlainNode,
    ) -> Result<String, EditError> {
        splice_edit(&format!("{text}a: [\n"), edit, old)
    }
    let text = "sources:\n  - /home\n";
    assert_eq!(
        apply_with(
            text,
            &ConfigEdit::SetRetention(Some(keep_daily(7))),
            break_then_splice
        ),
        Err(MISMATCH)
    );
}

#[test]
fn replace_item_keeps_neighbours_and_wide_indent() {
    let before = "sources:\n  # c1\n  -   /a   # same line, lost\n  # c2\n  - /b\n";
    let value = emit::Value::Map(vec![
        ("label", emit::Value::Str("x")),
        ("path", emit::Value::Str("/a")),
    ]);
    assert_eq!(
        splice::replace_item(before, &[], "sources", 0, &value).unwrap(),
        "sources:\n  # c1\n  -   label: x\n      path: /a\n  # c2\n  - /b\n"
    );
    assert_eq!(
        splice::replace_item(before, &[], "sources", 1, &emit::Value::Str("/c")).unwrap(),
        "sources:\n  # c1\n  -   /a   # same line, lost\n  # c2\n  - /c\n"
    );
    assert_eq!(
        splice::replace_item(before, &[], "sources", 2, &value),
        Err(EditError::IndexOutOfRange {
            list: "sources",
            index: 2
        })
    );
}

#[test]
fn empty_list_is_written_flow() {
    assert_eq!(
        emit::block("k", &emit::Value::Seq(Vec::new()), 4, 2, false).unwrap(),
        "    k: []\n"
    );
}
