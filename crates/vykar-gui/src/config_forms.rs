//! Form pages (Retention, Schedule): conversion between the config edit
//! layer's view and the Slint form state, and seeding from ConfigForms. The
//! repository Settings page is in `repo_settings`, the source page's form in
//! `source_form`; the Add source step's state (sources_readonly,
//! sources_pending, the label note) is seeded through `add_sources`.

use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::fmt::Write;
use vykar_core::config::edit::{
    Editability, EditableConfig, FieldEdit, RepositoryView, RetentionForm, RetentionView,
    ScheduleForm, ScheduleView, Section, SourceView,
};

use crate::messages::{FormId, FormsData};
use crate::ui_state;
use crate::{
    ConfigOverride, FormState, MainWindow, Page, RetentionOverride, RetentionValues,
    ScheduleOverride, ScheduleValues,
};

/// (suffix, ComboBox label), index = unit.
const UNITS: [(char, &str); 4] = [
    ('s', "seconds"),
    ('m', "minutes"),
    ('h', "hours"),
    ('d', "days"),
];
/// Unit index of hours.
const HOURS: i32 = 2;

/// Split an `every` value into (count, unit index). Accepts ASCII digits with an
/// optional lowercase s/m/h/d suffix; bare digits are days. Anything else
/// (uppercase unit, spaces, 0, above i32::MAX, a placeholder) is None.
pub(crate) fn split_every(raw: &str) -> Option<(i32, i32)> {
    let last = raw.chars().last()?;
    let (digits, unit) = if last.is_ascii_digit() {
        (raw, 3)
    } else {
        let unit = UNITS.iter().position(|(s, _)| *s == last)?;
        (raw.strip_suffix(last)?, unit)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i32 = digits.parse().ok()?;
    (count >= 1).then_some((count, i32::try_from(unit).ok()?))
}

/// Inverse of [`split_every`], for saving: "{count}{suffix}". None for a unit
/// outside 0..=3 or a count below 1.
pub(crate) fn join_every(count: i32, unit: i32) -> Option<String> {
    let (suffix, _) = UNITS.get(usize::try_from(unit).ok()?)?;
    (count >= 1).then(|| format!("{count}{suffix}"))
}

pub(crate) fn read_only_sentence(reason: &str) -> String {
    format!("This section cannot be edited here because {reason}.")
}

/// The read-only sentence for a section, "" when the form can edit it.
fn reason_of<T>(section: &Section<T>, converted: &Result<impl Sized, String>) -> String {
    match (&section.editability, converted) {
        (Editability::ReadOnly(r), _) => read_only_sentence(&r.to_string()),
        (Editability::Editable, Err(clause)) => read_only_sentence(clause),
        (Editability::Editable, Ok(_)) => String::new(),
    }
}

fn retention_from_form(f: &RetentionForm) -> Result<RetentionValues, String> {
    let slot = |name: &str, count: Option<u64>| -> Result<(bool, i32), String> {
        match count {
            None => Ok((false, 0)),
            Some(n) => i32::try_from(n)
                .map(|v| (true, v))
                .map_err(|_| format!("{name} is too large for the form")),
        }
    };
    let (last_on, last) = slot("keep_last", f.keep_last)?;
    let (hourly_on, hourly) = slot("keep_hourly", f.keep_hourly)?;
    let (daily_on, daily) = slot("keep_daily", f.keep_daily)?;
    let (weekly_on, weekly) = slot("keep_weekly", f.keep_weekly)?;
    let (monthly_on, monthly) = slot("keep_monthly", f.keep_monthly)?;
    let (yearly_on, yearly) = slot("keep_yearly", f.keep_yearly)?;
    Ok(RetentionValues {
        last_on,
        last,
        hourly_on,
        hourly,
        daily_on,
        daily,
        weekly_on,
        weekly,
        monthly_on,
        monthly,
        yearly_on,
        yearly,
        keep_within: f.keep_within.clone().unwrap_or_default().into(),
    })
}

/// Page values and the read-only sentence ("" when editable).
pub(crate) fn retention_values(section: &Section<RetentionView>) -> (RetentionValues, String) {
    let converted = section
        .view
        .form()
        .ok_or_else(|| "it has a value the form cannot show".to_string())
        .and_then(|f| retention_from_form(&f));
    let reason = reason_of(section, &converted);
    (converted.unwrap_or_default(), reason)
}

fn raw_summary(fields: &[(&str, Option<&vykar_core::config::edit::RawScalar>)]) -> String {
    fields
        .iter()
        .filter_map(|(name, raw)| raw.map(|r| format!("{name}: {}", r.text())))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `keep_daily: 7, keep_within: <raw text>` from the raw scalars (read-only case).
fn retention_raw(view: &RetentionView) -> String {
    raw_summary(&[
        ("keep_within", view.keep_within.as_ref()),
        ("keep_last", view.keep_last.as_ref()),
        ("keep_hourly", view.keep_hourly.as_ref()),
        ("keep_daily", view.keep_daily.as_ref()),
        ("keep_weekly", view.keep_weekly.as_ref()),
        ("keep_monthly", view.keep_monthly.as_ref()),
        ("keep_yearly", view.keep_yearly.as_ref()),
    ])
}

fn schedule_raw(view: &ScheduleView) -> String {
    raw_summary(&[
        ("enabled", view.enabled.as_ref()),
        ("every", view.every.as_ref()),
        ("cron", view.cron.as_ref()),
        ("on_startup", view.on_startup.as_ref()),
        ("jitter_seconds", view.jitter_seconds.as_ref()),
    ])
}

fn default_schedule() -> ScheduleValues {
    ScheduleValues {
        enabled: false,
        mode: 0,
        interval: 24,
        unit: HOURS,
        cron: SharedString::default(),
        on_startup: false,
        jitter: 0,
    }
}

fn schedule_from_form(f: &ScheduleForm) -> Result<ScheduleValues, String> {
    let mut v = default_schedule();
    v.enabled = f.enabled;
    v.on_startup = f.on_startup;
    v.jitter = i32::try_from(f.jitter_seconds)
        .map_err(|_| "jitter_seconds is too large for the form".to_string())?;
    match (&f.every, &f.cron) {
        (Some(_), Some(_)) => return Err("it sets both every and cron".into()),
        (Some(every), None) => {
            let (interval, unit) = split_every(every)
                .ok_or_else(|| "every has a value the form cannot show".to_string())?;
            v.interval = interval;
            v.unit = unit;
        }
        (None, Some(cron)) => {
            v.mode = 1;
            v.cron = cron.as_str().into();
        }
        (None, None) => {}
    }
    Ok(v)
}

/// Page values and the read-only sentence ("" when editable).
pub(crate) fn schedule_values(section: &Section<ScheduleView>) -> (ScheduleValues, String) {
    let converted = section
        .view
        .form()
        .ok_or_else(|| "it has a value the form cannot show".to_string())
        .and_then(|f| schedule_from_form(&f));
    let reason = reason_of(section, &converted);
    (converted.unwrap_or_else(|_| default_schedule()), reason)
}

pub(crate) fn retention_form(v: &RetentionValues) -> Result<RetentionForm, String> {
    let count = |on: bool, value: i32, label: &str| -> Result<Option<u64>, String> {
        if !on {
            return Ok(None);
        }
        u64::try_from(value)
            .map(Some)
            .map_err(|_| format!("{label} must not be negative."))
    };
    let keep_within = v.keep_within.trim();
    Ok(RetentionForm {
        keep_within: (!keep_within.is_empty()).then(|| keep_within.to_string()),
        keep_last: count(v.last_on, v.last, "Keep last")?,
        keep_hourly: count(v.hourly_on, v.hourly, "Hourly")?,
        keep_daily: count(v.daily_on, v.daily, "Daily")?,
        keep_weekly: count(v.weekly_on, v.weekly, "Weekly")?,
        keep_monthly: count(v.monthly_on, v.monthly, "Monthly")?,
        keep_yearly: count(v.yearly_on, v.yearly, "Yearly")?,
    })
}

/// The schedule edit; `Ok(None)` removes the block (all defaults).
/// `every_absent`: the seeded section had neither every nor cron.
pub(crate) fn schedule_form(
    v: &ScheduleValues,
    every_absent: bool,
) -> Result<Option<ScheduleForm>, String> {
    if v.mode == 1 {
        return Err("Cron schedules can only be edited in the configuration file.".into());
    }
    if v.interval < 1 {
        return Err("The interval must be at least 1.".into());
    }
    let every = if every_absent && (v.interval, v.unit) == (24, HOURS) {
        None
    } else {
        Some(join_every(v.interval, v.unit).ok_or("Choose a unit for the interval.")?)
    };
    let jitter_seconds = u64::try_from(v.jitter)
        .map_err(|_| "The random delay must not be negative.".to_string())?;
    let form = ScheduleForm {
        enabled: v.enabled,
        every,
        cron: None,
        on_startup: v.on_startup,
        jitter_seconds,
    };
    Ok((form != ScheduleForm::default()).then_some(form))
}

pub(crate) fn display_schedule(brief: &str) -> SharedString {
    let Some((count, unit)) = crate::config_forms::split_every(brief) else {
        return brief.into();
    };
    let unit = match unit {
        0 => "second",
        1 => "minute",
        2 => "hour",
        _ => "day",
    };
    if count == 1 {
        format!("Every {unit}").into()
    } else {
        format!("Every {count} {unit}s").into()
    }
}

fn rules(section: &Section<RetentionView>) -> String {
    let (v, reason) = retention_values(section);
    if reason.is_empty() {
        retention_brief(&v)
    } else {
        retention_raw(&section.view)
    }
}

fn timing(section: &Section<ScheduleView>) -> String {
    let (v, reason) = schedule_values(section);
    if !reason.is_empty() {
        return schedule_raw(&section.view);
    }
    schedule_brief(&v)
}

pub(crate) fn schedule_brief(v: &ScheduleValues) -> String {
    if !v.enabled {
        return "Off".into();
    }
    let mut text = if v.mode == 1 {
        format!("Cron · {}", v.cron)
    } else {
        display_schedule(&join_every(v.interval, v.unit).unwrap_or_default()).to_string()
    };
    if v.on_startup {
        text.push_str(" · At startup")
    }
    if v.jitter > 0 {
        let _ = write!(text, " · Up to {} s delay", v.jitter);
    }
    text
}

pub(crate) fn seed_repo_policy(g: &FormState<'_>, cfg: &EditableConfig, index: usize) {
    let Some(r) = cfg.repositories.items.get(index) else {
        return;
    };
    let section = if r.retention.present {
        &r.retention
    } else {
        &cfg.retention
    };
    g.set_rs_retention_brief(rules(section).into());
    g.set_rs_retention(retention_override(section, !r.retention.present));
    let schedule = if r.schedule.present {
        &r.schedule
    } else {
        &cfg.schedule
    };
    let (mut value, reason) = schedule_values(schedule);
    // The inherited cron remains visible in default_schedule_brief. Seed an
    // interval for a new override without copying or editing the default cron.
    if !r.schedule.present && value.mode == 1 {
        value.mode = 0;
        value.cron = SharedString::default();
    }
    g.set_rs_schedule(ScheduleOverride {
        baseline: value.clone(),
        value,
        inherit: !r.schedule.present,
        saved_inherit: !r.schedule.present,
        readonly: reason.into(),
    });
}

fn retention_override(section: &Section<RetentionView>, inherit: bool) -> RetentionOverride {
    let (value, reason) = retention_values(section);
    RetentionOverride {
        baseline: value.clone(),
        value,
        inherit,
        saved_inherit: inherit,
        readonly: reason.into(),
    }
}

/// A repository's label text, else its URL text.
fn repo_text(r: &RepositoryView) -> Option<&str> {
    r.label
        .as_ref()
        .and_then(|l| l.as_text())
        .or_else(|| r.url.as_ref().and_then(|u| u.as_text()))
}

pub(crate) fn seed_source_policy(g: &FormState<'_>, cfg: &EditableConfig, index: Option<usize>) {
    let item = index.and_then(|i| cfg.sources.items.get(i));
    let custom = item.map(|s| &s.retention).filter(|r| r.present);
    g.set_sf_retention(retention_override(
        custom.unwrap_or(&cfg.retention),
        custom.is_none(),
    ));
    let mut summary = String::new();
    let repositories = item
        .and_then(|s| match &s.source {
            SourceView::Rich { repos, .. } => Some(repos.as_slice()),
            _ => None,
        })
        .unwrap_or_default();
    for r in &cfg.repositories.items {
        let label = repo_text(r).unwrap_or("Repository");
        if r.retention.present
            && (repositories.is_empty() || repositories.iter().any(|d| d.text() == label))
        {
            let _ = writeln!(summary, "{label} · {}", rules(&r.retention));
        }
    }
    if !summary.is_empty() {
        summary.push_str("Repository rules replace the global rules. Source rules take precedence.")
    }
    g.set_sf_retention_summary(summary.into());
}

pub(crate) fn retention_edit(
    dirty: bool,
    o: &RetentionOverride,
) -> Result<FieldEdit<RetentionForm>, String> {
    if !dirty {
        return Ok(FieldEdit::Keep);
    }
    if o.inherit {
        return Ok(FieldEdit::Remove);
    }
    Ok(FieldEdit::Set(retention_form(&o.value)?))
}

fn repository_schedule(v: &ScheduleValues) -> Result<ScheduleForm, String> {
    // A disabled per-repository schedule must omit cadence and startup.
    if !v.enabled && v.mode == 0 {
        return Ok(ScheduleForm::default());
    }
    Ok(schedule_form(v, false)?.unwrap_or_default())
}

pub(crate) fn repo_policy(
    g: &FormState<'_>,
    form: Option<vykar_core::config::edit::RepositoryForm>,
) -> Result<Option<vykar_core::config::edit::RepositoryForm>, String> {
    if !g.get_rs_retention_dirty() && !g.get_rs_schedule_dirty() {
        return Ok(form);
    }
    let mut form = form.unwrap_or_default();
    form.retention = retention_edit(g.get_rs_retention_dirty(), &g.get_rs_retention())?;
    let schedule = g.get_rs_schedule();
    if g.get_rs_schedule_dirty() {
        form.schedule = if schedule.inherit {
            FieldEdit::Remove
        } else {
            FieldEdit::Set(repository_schedule(&schedule.value)?)
        };
    }
    Ok(Some(form))
}

fn repository_names(
    cfg: &EditableConfig,
    detail: impl Fn(&RepositoryView) -> Option<String>,
) -> Vec<ConfigOverride> {
    cfg.repositories
        .items
        .iter()
        .enumerate()
        .filter_map(|(i, r)| {
            Some(ConfigOverride {
                detail: detail(r)?.into(),
                name: repo_text(r)
                    .map_or_else(|| format!("repository {}", i + 1), str::to_string)
                    .into(),
                is_source: false,
            })
        })
        .collect()
}

/// Repositories and sources with their own retention rules.
pub(crate) fn retention_overrides(cfg: &EditableConfig) -> Vec<ConfigOverride> {
    let mut out = repository_names(cfg, |r| r.retention.present.then(|| rules(&r.retention)));
    for (i, item) in cfg.sources.items.iter().enumerate() {
        if let SourceView::Rich {
            has_retention: true,
            label,
            ..
        } = &item.source
        {
            out.push(ConfigOverride {
                name: crate::source_page::rich_label(&item.source)
                    .or_else(|| label.as_ref().and_then(|l| l.as_text()).map(str::to_string))
                    .unwrap_or_else(|| format!("source {}", i + 1))
                    .into(),
                detail: rules(&item.retention).into(),
                is_source: true,
            });
        }
    }
    out
}

/// Repositories with their own schedule.
pub(crate) fn schedule_overrides(cfg: &EditableConfig) -> Vec<ConfigOverride> {
    repository_names(cfg, |r| r.schedule.present.then(|| timing(&r.schedule)))
}

/// One-line summary of the retention rules for Overview.
pub(crate) fn retention_brief(v: &RetentionValues) -> String {
    let mut parts = Vec::new();
    if v.last_on {
        parts.push(format!("last {}", v.last));
    }
    for (on, n, period) in [
        (v.hourly_on, v.hourly, "hourly"),
        (v.daily_on, v.daily, "daily"),
        (v.weekly_on, v.weekly, "weekly"),
        (v.monthly_on, v.monthly, "monthly"),
        (v.yearly_on, v.yearly, "yearly"),
    ] {
        if on {
            parts.push(format!("{n} {period}"));
        }
    }
    if !v.keep_within.is_empty() {
        parts.push(format!("everything within {}", v.keep_within));
    }
    if parts.is_empty() {
        "No rules: prune keeps every snapshot".to_string()
    } else {
        format!("Keep {}", parts.join(", "))
    }
}

pub(crate) fn overrides_model(items: Vec<ConfigOverride>) -> ModelRc<ConfigOverride> {
    ModelRc::new(VecModel::from(items))
}

// A saved source can disappear between launches. Later reloads deliberately
// keep the selected label so it can resolve again if the source returns.
fn missing_startup_source(first_load: bool, page: Page, source_index: i32) -> bool {
    first_load && page == Page::Source && source_index < 0
}

/// Seed FormState from a ConfigForms event and cache it in ui_state. Always
/// overwrites values and baselines, sets loaded, clears both error lines; does
/// not touch *_saving (only ConfigEditResult clears it).
pub(crate) fn apply_forms(ui: &MainWindow, data: FormsData) {
    let g = ui.global::<FormState>();
    let first_load = !g.get_loaded();
    g.set_loaded(true);
    g.set_retention_error(SharedString::default());
    g.set_schedule_error(SharedString::default());
    g.set_repo_settings_error(SharedString::default());
    g.set_src_error(SharedString::default());
    g.set_sf_error(SharedString::default());
    match &data.config {
        Err(msg) => {
            g.set_unavailable(msg.as_str().into());
            g.set_retention_brief(SharedString::default());
        }
        Ok(cfg) => {
            g.set_unavailable(SharedString::default());

            let (values, readonly) = retention_values(&cfg.retention);
            g.set_retention(values.clone());
            let raw = if readonly.is_empty() {
                g.set_retention_brief(retention_brief(&values).into());
                String::new()
            } else {
                let raw = retention_raw(&cfg.retention.view);
                g.set_retention_brief(raw.clone().into());
                raw
            };
            g.set_retention_baseline(values);
            g.set_retention_readonly(readonly.into());
            g.set_retention_raw(raw.into());
            g.set_retention_overrides(overrides_model(retention_overrides(cfg)));

            g.set_default_schedule_brief(timing(&cfg.schedule).into());
            let (values, readonly) = schedule_values(&cfg.schedule);
            g.set_schedule(values.clone());
            g.set_schedule_baseline(values);
            let raw = if readonly.is_empty() {
                String::new()
            } else {
                schedule_raw(&cfg.schedule.view)
            };
            g.set_schedule_readonly(readonly.into());
            g.set_schedule_raw(raw.into());
            g.set_schedule_drops_deprecated(cfg.schedule.view.has_deprecated_prompt_timeout);
            g.set_schedule_overrides(overrides_model(schedule_overrides(cfg)));
        }
    }
    crate::defaults::seed(&g, &data);
    crate::add_sources::seed_forms(&g, &data.config);
    crate::add_repository::seed_forms(&g, &data.config);
    ui_state::set_config_forms(data);
    ui_state::publish_source_nav(ui);
    // SourceModelData precedes ConfigForms. Only now are raw sources from
    // configurations without a repository available in the sidebar too.
    if missing_startup_source(
        first_load,
        ui.get_current_page(),
        ui.get_current_source_index(),
    ) {
        ui_state::clear_selected_source();
        ui.set_current_page(Page::Home);
    }
    crate::repo_settings::seed(ui, true);
    crate::add_repository::after_forms(ui);
}

/// Clear *_saving of `form` and set its error line (or clear it).
pub(crate) fn apply_edit_result(ui: &MainWindow, form: FormId, error: Option<String>) {
    let g = ui.global::<FormState>();
    let error: SharedString = error.unwrap_or_default().into();
    match form {
        FormId::Defaults => {
            g.set_defaults_saving(false);
            g.set_defaults_error(error);
        }
        FormId::Retention => {
            g.set_retention_saving(false);
            g.set_retention_error(error);
        }
        FormId::Schedule => {
            g.set_schedule_saving(false);
            g.set_schedule_error(error);
        }
        FormId::Repository => {
            g.set_repo_settings_saving(false);
            if ui_state::take_saving_repo() == ui_state::current_repo_name(ui) {
                g.set_repo_settings_error(error);
            }
        }
        FormId::RepositoryRemoval => {
            g.set_repo_settings_saving(false);
            let removed = ui_state::take_removing_repo();
            let succeeded = error.is_empty();
            g.set_repo_settings_error(error);
            if succeeded {
                crate::repo_settings::after_removal(ui, removed.as_deref());
            }
        }
        FormId::Source => {
            g.set_sf_saving(false);
            if ui_state::take_saving_source() == ui_state::selected_source() {
                g.set_sf_error(error);
            }
        }
        FormId::SourceRemoval => {
            g.set_sf_saving(false);
            let removed = ui_state::take_removing_source();
            let succeeded = error.is_empty();
            if removed == ui_state::selected_source() {
                g.set_sf_error(error);
            }
            if succeeded {
                crate::source_form::after_removal(ui, removed.as_deref());
            }
        }
        FormId::Sources => {
            g.set_src_saving(false);
            let added = ui_state::take_adding_source();
            let succeeded = error.is_empty();
            g.set_src_error(error);
            if succeeded {
                crate::add_sources::close(ui);
                // SourceModelData and ConfigForms arrive before this result,
                // so the new source is in the sidebar list.
                if let Some(label) = added {
                    ui_state::open_source(ui, &label);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_source_at_startup_falls_back_to_overview() {
        let labels = vec!["Workspace".to_owned()];
        let index = |saved| crate::source_page::source_index(&labels, saved);
        assert!(missing_startup_source(true, Page::Source, index(None)));
        assert!(missing_startup_source(
            true,
            Page::Source,
            index(Some("old"))
        ));
        assert!(!missing_startup_source(
            true,
            Page::Source,
            index(Some("Workspace"))
        ));
        assert!(!missing_startup_source(false, Page::Source, -1));
        assert!(!missing_startup_source(true, Page::Snapshots, -1));
    }

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    #[test]
    fn split_every_accepts_digits_with_lowercase_unit() {
        assert_eq!(split_every("3"), Some((3, 3)));
        assert_eq!(split_every("90m"), Some((90, 1)));
        assert_eq!(split_every("1h"), Some((1, 2)));
        assert_eq!(split_every("2d"), Some((2, 3)));
        assert_eq!(split_every("10s"), Some((10, 0)));
        for raw in [
            "1H",
            "1w",
            "0h",
            "0",
            " 1h",
            "h",
            "",
            "${EVERY}",
            "99999999999d",
        ] {
            assert_eq!(split_every(raw), None, "{raw:?}");
        }
    }

    #[test]
    fn join_every_inverts_split_every() {
        for (unit, suffix) in ["s", "m", "h", "d"].iter().enumerate() {
            let raw = format!("7{suffix}");
            let (count, u) = split_every(&raw).unwrap();
            assert_eq!(u, unit as i32);
            assert_eq!(join_every(count, u).as_deref(), Some(raw.as_str()));
        }
        assert_eq!(join_every(0, 2), None);
        assert_eq!(join_every(1, 4), None);
        assert_eq!(join_every(1, -1), None);
    }

    #[test]
    fn retention_zero_and_unset_round_trip() {
        let cfg = parse("retention:\n  keep_last: 0\n  keep_within: 2d\n");
        let (values, readonly) = retention_values(&cfg.retention);
        assert_eq!(readonly, "");
        assert!(values.last_on);
        assert_eq!(values.last, 0);
        assert!(!values.daily_on);
        let form = retention_form(&values).unwrap();
        assert_eq!(form.keep_last, Some(0));
        assert_eq!(form.keep_daily, None);
        assert_eq!(form.keep_within.as_deref(), Some("2d"));
    }

    #[test]
    fn retention_brief_lists_set_rules() {
        let none = RetentionValues::default();
        assert_eq!(
            retention_brief(&none),
            "No rules: prune keeps every snapshot"
        );
        let v = RetentionValues {
            last_on: true,
            last: 3,
            daily_on: true,
            daily: 7,
            weekly_on: true,
            weekly: 0,
            keep_within: "2d".into(),
            ..Default::default()
        };
        assert_eq!(
            retention_brief(&v),
            "Keep last 3, 7 daily, 0 weekly, everything within 2d"
        );
    }

    #[test]
    fn retention_keep_within_is_trimmed() {
        let mut values = RetentionValues {
            keep_within: "  2d ".into(),
            ..RetentionValues::default()
        };
        assert_eq!(
            retention_form(&values).unwrap().keep_within.as_deref(),
            Some("2d")
        );
        values.keep_within = "  ".into();
        let form = retention_form(&values).unwrap();
        assert!(form.is_empty(), "{form:?}");
    }

    #[test]
    fn retention_count_above_i32_is_read_only() {
        let cfg = parse("retention:\n  keep_daily: 3000000000\n");
        let (values, readonly) = retention_values(&cfg.retention);
        assert_eq!(
            readonly,
            "This section cannot be edited here because keep_daily is too large for the form."
        );
        assert!(!values.daily_on);
        assert_eq!(retention_raw(&cfg.retention.view), "keep_daily: 3000000000");
    }

    #[test]
    fn flow_style_retention_is_read_only_with_the_core_reason() {
        let cfg = parse("retention: {keep_daily: 7}\n");
        let (_, readonly) = retention_values(&cfg.retention);
        assert_eq!(
            readonly,
            format!(
                "This section cannot be edited here because {}.",
                vykar_core::config::edit::ReadOnlyReason::FlowStyle
            )
        );
    }

    #[test]
    fn schedule_values_from_the_section() {
        let (values, readonly) = schedule_values(&parse("sources: []\n").schedule);
        assert_eq!(readonly, "");
        assert_eq!((values.enabled, values.mode), (false, 0));
        assert_eq!((values.interval, values.unit), (24, HOURS));

        let cfg = parse("schedule:\n  enabled: true\n  cron: '0 3 * * *'\n  jitter_seconds: 5\n");
        let (values, readonly) = schedule_values(&cfg.schedule);
        assert_eq!(readonly, "");
        assert_eq!(values.mode, 1);
        assert_eq!(values.cron.as_str(), "0 3 * * *");
        assert_eq!(values.jitter, 5);

        let cfg = parse("schedule:\n  every: 1H\n");
        let (_, readonly) = schedule_values(&cfg.schedule);
        assert_eq!(
            readonly,
            "This section cannot be edited here because every has a value the form cannot show."
        );
        assert_eq!(schedule_raw(&cfg.schedule.view), "every: 1H");
    }

    #[test]
    fn disabled_repository_schedule_drops_inherited_cadence() {
        let v = ScheduleValues {
            on_startup: true,
            interval: 6,
            ..default_schedule()
        };
        assert_eq!(repository_schedule(&v).unwrap(), ScheduleForm::default());
        let v = ScheduleValues { enabled: true, ..v };
        assert_eq!(
            repository_schedule(&v).unwrap().every.as_deref(),
            Some("6h")
        );
    }

    #[test]
    fn schedule_summary_follows_the_draft() {
        let mut draft = default_schedule();
        assert_eq!(schedule_brief(&draft), "Off");
        draft.enabled = true;
        draft.interval = 6;
        assert_eq!(schedule_brief(&draft), "Every 6 hours");
        draft.on_startup = true;
        draft.jitter = 30;
        assert_eq!(
            schedule_brief(&draft),
            "Every 6 hours · At startup · Up to 30 s delay"
        );
    }

    #[test]
    fn schedule_form_rules() {
        let base = default_schedule();
        // Absent every saved as 24 hours stays absent; all defaults remove the block.
        assert_eq!(schedule_form(&base, true), Ok(None));
        let enabled = ScheduleValues {
            enabled: true,
            ..base.clone()
        };
        assert_eq!(schedule_form(&enabled, true).unwrap().unwrap().every, None);
        assert_eq!(
            schedule_form(&enabled, false)
                .unwrap()
                .unwrap()
                .every
                .as_deref(),
            Some("24h")
        );
        let twelve = ScheduleValues {
            interval: 12,
            ..enabled.clone()
        };
        assert_eq!(
            schedule_form(&twelve, true)
                .unwrap()
                .unwrap()
                .every
                .as_deref(),
            Some("12h")
        );

        let cron = ScheduleValues {
            mode: 1,
            cron: "  ".into(),
            ..enabled.clone()
        };
        assert!(schedule_form(&cron, true).is_err());
        let cron = ScheduleValues {
            cron: " 0 3 * * * ".into(),
            ..cron
        };
        assert!(schedule_form(&cron, false).is_err());
        assert!(repository_schedule(&cron).is_err());
    }

    #[test]
    fn overrides_list_repositories_and_sources() {
        let cfg = parse(
            "repositories:\n\
             \x20 - url: /a\n    label: nas\n    retention:\n      keep_daily: 1\n\
             \x20 - url: /b\n    schedule:\n      enabled: true\n\
             \x20 - url: /c\n\
             sources:\n\
             \x20 - path: /x\n    label: docs\n    retention:\n      keep_last: 2\n\
             \x20 - path: /y\n    retention:\n      keep_last: 2\n\
             \x20 - /z\n\
             \x20 - path: '${D}/w'\n    retention:\n      keep_last: 2\n",
        );
        let custom = retention_overrides(&cfg);
        assert_eq!(custom.first().unwrap().detail.as_str(), "Keep 1 daily");
        assert_eq!(custom.get(1).unwrap().detail.as_str(), "Keep last 2");
        assert_eq!(
            schedule_overrides(&cfg).first().unwrap().detail.as_str(),
            "Every 24 hours"
        );
        let names = |v: Vec<ConfigOverride>| -> Vec<(String, bool)> {
            v.into_iter()
                .map(|o| (o.name.to_string(), o.is_source))
                .collect()
        };
        assert_eq!(
            names(retention_overrides(&cfg)),
            [
                ("nas".to_string(), false),
                ("docs".to_string(), true),
                ("y".to_string(), true),
                ("source 4".to_string(), true),
            ]
        );
        assert_eq!(names(schedule_overrides(&cfg)), [("/b".to_string(), false)]);
    }
}
