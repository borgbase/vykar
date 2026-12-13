use proptest::prelude::*;

use super::*;
use crate::config::minimal_config_template;

const COMMENTED: &str = "\
# my backups
repositories:
  - url: /backups/a   # local
    label: a
  # - url: /backups/old
sources:
  - /home
retention:   # keep it short
  keep_daily: 7
# schedule:
#   every: 1h
compression:
  algorithm: zstd
";

/// Text drawn to hit quoting edge cases: quotes, colon, `#`, `${`,
/// spaces, non-ASCII and YAML keywords.
fn text() -> impl Strategy<Value = String> {
    prop_oneof![
        "[a-zA-Z0-9 :#'\"${}é~*&!%@|>,\\[\\]./-]{0,12}",
        prop::sample::select(vec![
            "no",
            "yes",
            "on",
            "true",
            "null",
            "~",
            "7",
            "0x1f",
            "1e3",
            ".inf",
            "${VAR}",
            "it's",
            "a: b",
            " lead",
            "trail ",
            "- x",
            "C:\\Users",
            "2d",
            "6h",
            "007",
        ])
        .prop_map(str::to_string),
    ]
}

fn retention_form() -> impl Strategy<Value = RetentionForm> {
    (
        prop::option::of(text()),
        prop::option::of(any::<u64>()),
        prop::option::of(0..100u64),
        prop::option::of(0..100u64),
        prop::option::of(0..100u64),
        prop::option::of(0..100u64),
        prop::option::of(0..100u64),
    )
        .prop_map(
            |(within, last, hourly, daily, weekly, monthly, yearly)| RetentionForm {
                keep_within: within,
                keep_last: last,
                keep_hourly: hourly,
                keep_daily: daily,
                keep_weekly: weekly,
                keep_monthly: monthly,
                keep_yearly: yearly,
            },
        )
}

fn schedule_form() -> impl Strategy<Value = ScheduleForm> {
    (
        any::<bool>(),
        prop::option::of(text()),
        prop::option::of(text()),
        any::<bool>(),
        any::<u64>(),
    )
        .prop_map(
            |(enabled, every, cron, on_startup, jitter_seconds)| ScheduleForm {
                enabled,
                every,
                cron,
                on_startup,
                jitter_seconds,
            },
        )
}

fn field_edit<T: Clone + std::fmt::Debug>(
    value: impl Strategy<Value = T>,
) -> impl Strategy<Value = FieldEdit<T>> {
    prop_oneof![
        Just(FieldEdit::Keep),
        value.prop_map(FieldEdit::Set),
        Just(FieldEdit::Remove),
    ]
}

fn source_form() -> impl Strategy<Value = SourceForm> {
    let list = || field_edit(prop::collection::vec(text(), 0..3));
    (
        field_edit(text()),
        list(),
        list(),
        list(),
        field_edit(any::<bool>()),
        field_edit(any::<bool>()),
        field_edit(any::<bool>()),
        list(),
    )
        .prop_map(
            |(
                label,
                paths,
                exclude,
                exclude_if_present,
                one_file_system,
                git_ignore,
                xattrs,
                repos,
            )| {
                SourceForm {
                    retention: FieldEdit::Keep,
                    label,
                    paths,
                    exclude,
                    exclude_if_present,
                    one_file_system,
                    git_ignore,
                    xattrs,
                    repos,
                }
            },
        )
}

const FIXED_SOURCE: &str = "\
sources:
  - label: fixed
    path: /a
    exclude:
      - '*.tmp'
    one_file_system: true
    hooks:
      before: echo hi
";

/// `old` after `edit`, as the view reads it back.
fn merged<T: Clone>(old: Option<T>, edit: &FieldEdit<T>) -> Option<T> {
    match edit {
        FieldEdit::Keep => old,
        FieldEdit::Set(v) => Some(v.clone()),
        FieldEdit::Remove => None,
    }
}

proptest! {
    #[test]
    fn new_source_round_trips(label in text(), paths in prop::collection::vec(text(), 1..4)) {
        prop_assume!(!label.trim().is_empty() && paths.iter().all(|p| !p.trim().is_empty()));
        for base in [minimal_config_template(), COMMENTED] {
            let out = ok(base, ConfigEdit::AddSource(NewSource {
                label: label.clone(),
                paths: paths.clone(),
            }));
            let view = EditableConfig::parse(&out).unwrap();
            let values = view.sources.items.last().unwrap().values().unwrap();
            prop_assert_eq!(values.label, Some(label.clone()));
            prop_assert_eq!(values.paths, paths.clone());
        }
    }

    #[test]
    fn source_form_round_trips(form in source_form()) {
        let edit = ConfigEdit::UpdateSource { index: 0, form: form.clone() };
        prop_assume!(!matches!(
            apply(FIXED_SOURCE, &edit),
            Err(EditError::InvalidValue { .. })
        ));
        let out = ok(FIXED_SOURCE, edit);
        let view = EditableConfig::parse(&out).unwrap();
        let item = &view.sources.items[0];
        let list = |old: &[&str], edit: &FieldEdit<Vec<String>>| {
            let old = old.iter().map(|s| s.to_string()).collect();
            merged(Some(old), edit).unwrap_or_default()
        };
        let expected = SourceValues {
            label: merged(Some("fixed".to_string()), &form.label),
            paths: list(&["/a"], &form.paths),
            exclude: list(&["*.tmp"], &form.exclude),
            exclude_if_present: merged(None, &form.exclude_if_present),
            one_file_system: merged(Some(true), &form.one_file_system),
            git_ignore: merged(None, &form.git_ignore),
            xattrs: merged(None, &form.xattrs),
            repos: list(&[], &form.repos),
        };
        prop_assert_eq!(item.values(), Some(expected));
        let has_hooks = matches!(item.source, SourceView::Rich { has_hooks: true, .. });
        prop_assert!(has_hooks);
    }
}

proptest! {
    #[test]
    fn retention_round_trips(form in retention_form()) {
        for base in [minimal_config_template(), COMMENTED] {
            let out = ok(base, ConfigEdit::SetRetention(Some(form.clone())));
            let view = EditableConfig::parse(&out).unwrap();
            prop_assert_eq!(view.retention.view.form(), Some(form.clone()));
            prop_assert_eq!(view.retention.present, !form.is_empty());
        }
    }

    #[test]
    fn schedule_round_trips(form in schedule_form()) {
        for base in [minimal_config_template(), COMMENTED] {
            let out = ok(base, ConfigEdit::SetSchedule(Some(form.clone())));
            let view = EditableConfig::parse(&out).unwrap();
            prop_assert_eq!(view.schedule.view.form(), Some(form.clone()));
        }
    }

    #[test]
    fn new_repository_round_trips(label in text(), url in text()) {
        prop_assume!(!url.trim().is_empty());
        for base in [minimal_config_template(), COMMENTED] {
            let out = ok(base, ConfigEdit::AddRepository(NewRepository {
                label: Some(label.clone()),
                ..new_repo(&url)
            }));
            let view = EditableConfig::parse(&out).unwrap();
            let entry = view.repositories.items.last().unwrap();
            prop_assert_eq!(entry.label.as_ref().unwrap().text(), label.as_str());
            prop_assert_eq!(entry.url.as_ref().unwrap().text(), url.as_str());
        }
    }
}
