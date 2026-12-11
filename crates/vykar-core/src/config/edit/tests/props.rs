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
