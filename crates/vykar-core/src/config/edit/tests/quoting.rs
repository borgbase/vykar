use super::*;
use plain::{PlainNode, parse_plain};

const VALUES: &[&str] = &[
    "no",
    "yes",
    "on",
    "true",
    "7",
    "0x1f",
    "1e3",
    ".inf",
    "null",
    "~",
    "~/x",
    r"C:\Users\me",
    "*x",
    "&x",
    "#x",
    "- x",
    "a: b",
    " lead",
    "trail ",
    "it's",
    "é",
    "/home/a b",
    "s3://h:9000/b/r",
    "%x",
    "@x",
    "`x",
    "|x",
    ">x",
    "!x",
    "Null",
    "NULL",
    "-",
    "?",
    "a #b",
    "[x]",
    "{x}",
    "x,y",
    "",
];

#[test]
fn labels_read_back_identically() {
    for value in VALUES.iter().copied().chain(["${VAR}"]) {
        let text = ok(
            "",
            ConfigEdit::AddRepository(NewRepository {
                label: Some(value.to_string()),
                ..new_repo("/tmp/r")
            }),
        );
        let v = EditableConfig::parse(&text).unwrap();
        let label = v.repositories.items[0].label.as_ref().unwrap();
        assert_eq!(label.text(), value, "{text}");
        assert_eq!(label.as_text(), Some(value), "{text}");
    }
}

#[test]
fn labels_load_identically() {
    for value in VALUES.iter().copied().filter(|v| !v.is_empty()) {
        let text = ok(
            "",
            ConfigEdit::AddRepository(NewRepository {
                label: Some(value.to_string()),
                ..new_repo("/tmp/r")
            }),
        );
        let repos = load(&text).unwrap_or_else(|e| panic!("{value:?}: {e}\n{text}"));
        assert_eq!(repos[0].label_or_url(), value, "{text}");
    }
}

#[test]
fn empty_string_round_trips() {
    assert_eq!(emit::scalar("f", "").unwrap(), "''");
    assert_eq!(
        parse_plain("k: ''\n").unwrap(),
        PlainNode::Map(vec![(PlainNode::str("k"), PlainNode::str(""))])
    );
}

#[test]
fn control_characters_are_refused_without_the_value() {
    for bad in ["a\nb", "a\tb", "\u{2028}", "x\u{85}y", "\u{FEFF}"] {
        let err = apply(
            "",
            &ConfigEdit::AddRepository(NewRepository {
                label: Some(bad.to_string()),
                ..new_repo("/tmp/r")
            }),
        )
        .unwrap_err();
        assert!(
            matches!(err, EditError::InvalidValue { field: "label", .. }),
            "{err:?}"
        );
        assert!(!err.to_string().contains(bad), "{err}");
    }
}

#[test]
fn plain_when_safe() {
    assert_eq!(emit::scalar("f", "/home/me").unwrap(), "/home/me");
    assert_eq!(emit::scalar("f", "6h").unwrap(), "6h");
    assert_eq!(emit::scalar("f", "no").unwrap(), "'no'");
    assert_eq!(emit::scalar("f", "${VAR}").unwrap(), "'${VAR}'");
    assert_eq!(emit::scalar("f", r"C:\Users\me").unwrap(), r"'C:\Users\me'");
    assert_eq!(emit::scalar("f", "it's").unwrap(), "'it''s'");
}

#[test]
fn contains_placeholder_cases() {
    use crate::config::contains_placeholder;
    assert!(contains_placeholder("${A}"));
    assert!(contains_placeholder("x${"));
    assert!(!contains_placeholder("$A"));
    assert!(!contains_placeholder(""));
}
