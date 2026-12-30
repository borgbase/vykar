//! Retention and Schedule: conversion between the config edit layer's view
//! and the Slint form state, for the pages and for the per-repository and
//! per-source policy rows. Also seeds every form from ConfigForms
//! (`apply_forms`) and applies save results (`apply_edit_result`). The
//! repository Settings page is in `repo_settings`, the source page's form in
//! `source_form`, the Add source step's state in `add_sources`.

use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::fmt::Write;
use vykar_core::config::edit::{
    Editability, EditableConfig, FieldEdit, RawScalar, RepositoryView, RetentionForm,
    RetentionView, ScheduleForm, ScheduleView, Section, SourceView,
};
use vykar_core::config::{DEFAULT_SCHEDULE_EVERY, RetentionConfig, ScheduleConfig};

use crate::form_common::{
    read_only_sentence, readonly_of, repo_display_name, repo_target, source_display_name,
};
use crate::messages::{FormId, FormsData};
use crate::ui_state::{self, Pending};
use crate::{
    ConfigOverride, FormState, MainWindow, RetentionOverride, RetentionValues, ScheduleOverride,
    ScheduleValues,
};

/// `every` suffixes; index = unit (the Schedule ComboBox order).
const UNITS: [char; 4] = ['s', 'm', 'h', 'd'];

/// Split an `every` value into (count, unit index). Accepts ASCII digits with an
/// optional lowercase s/m/h/d suffix; bare digits are days. Anything else
/// (uppercase unit, spaces, 0, above i32::MAX, a placeholder) is None.
fn split_every(raw: &str) -> Option<(i32, i32)> {
    let last = raw.chars().last()?;
    let (digits, unit) = if last.is_ascii_digit() {
        (raw, 3)
    } else {
        let unit = UNITS.iter().position(|s| *s == last)?;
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
fn join_every(count: i32, unit: i32) -> Option<String> {
    let suffix = UNITS.get(usize::try_from(unit).ok()?)?;
    (count >= 1).then(|| format!("{count}{suffix}"))
}

/// The read-only sentence for a section, "" when the form can edit it.
fn reason_of<T>(section: &Section<T>, converted: &Result<impl Sized, String>) -> String {
    match (&section.editability, converted) {
        (Editability::Editable, Err(clause)) => read_only_sentence(clause),
        (editability, _) => readonly_of(editability),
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
fn retention_values(section: &Section<RetentionView>) -> (RetentionValues, String) {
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

/// (count, unit index) of core's default `every`.
fn default_every() -> (i32, i32) {
    split_every(DEFAULT_SCHEDULE_EVERY).expect("DEFAULT_SCHEDULE_EVERY is a count and unit")
}

fn default_schedule() -> ScheduleValues {
    let (interval, unit) = default_every();
    ScheduleValues {
        enabled: false,
        mode: 0,
        interval,
        unit,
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
fn schedule_values(section: &Section<ScheduleView>) -> (ScheduleValues, String) {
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
    let every = if every_absent && (v.interval, v.unit) == default_every() {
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

/// "Every 6 hours" for an `every` value; other text as is.
fn display_every(every: &str) -> String {
    let Some((count, unit)) = split_every(every) else {
        return every.into();
    };
    let unit = match unit {
        0 => "second",
        1 => "minute",
        2 => "hour",
        _ => "day",
    };
    if count == 1 {
        format!("Every {unit}")
    } else {
        format!("Every {count} {unit}s")
    }
}

/// When a schedule runs: "Off", "Every 6 hours" or `"Cron · <expression>"`.
/// The repository cards show this; the forms add the options
/// ([`schedule_brief`]).
fn cadence(enabled: bool, every: &str, cron: Option<&str>) -> String {
    match (enabled, cron) {
        (false, _) => "Off".into(),
        (true, Some(cron)) => format!("Cron · {cron}"),
        (true, None) => display_every(every),
    }
}

/// [`cadence`] of a resolved schedule.
pub(crate) fn resolved_cadence(s: &ScheduleConfig) -> String {
    cadence(
        s.enabled,
        s.every.as_deref().unwrap_or(DEFAULT_SCHEDULE_EVERY),
        s.cron.as_deref(),
    )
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

/// The form summary: [`cadence`], then the startup and delay options.
pub(crate) fn schedule_brief(v: &ScheduleValues) -> String {
    let every = join_every(v.interval, v.unit).unwrap_or_default();
    let mut text = cadence(v.enabled, &every, (v.mode == 1).then_some(v.cron.as_str()));
    if !v.enabled {
        return text;
    }
    if v.on_startup {
        text.push_str(" · At startup")
    }
    if v.jitter > 0 {
        let _ = write!(text, " · Up to {} s delay", v.jitter);
    }
    text
}

/// The Settings page's retention and schedule rows for one repository.
pub(crate) struct RepoPolicy {
    retention_brief: String,
    retention: RetentionOverride,
    schedule: ScheduleOverride,
}

impl RepoPolicy {
    /// None when `index` is not a raw repository entry.
    pub(crate) fn of(cfg: &EditableConfig, index: usize) -> Option<Self> {
        let r = cfg.repositories.items.get(index)?;
        let section = if r.retention.present {
            &r.retention
        } else {
            &cfg.retention
        };
        Some(Self {
            retention_brief: rules(section),
            retention: retention_override(section, !r.retention.present),
            schedule: repo_schedule_override(cfg, r),
        })
    }

    pub(crate) fn apply(self, g: &FormState<'_>) {
        g.set_rs_retention_brief(self.retention_brief.into());
        g.set_rs_retention(self.retention);
        g.set_rs_schedule(self.schedule);
    }
}

fn repo_schedule_override(cfg: &EditableConfig, r: &RepositoryView) -> ScheduleOverride {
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
    ScheduleOverride {
        baseline: value.clone(),
        value,
        inherit: !r.schedule.present,
        saved_inherit: !r.schedule.present,
        readonly: reason.into(),
    }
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

/// The source form's retention row and the repository rules that apply to
/// the source.
pub(crate) struct SourcePolicy {
    retention: RetentionOverride,
    summary: String,
}

impl SourcePolicy {
    /// `index`: the raw entry of a mapping source; None for the plain group.
    pub(crate) fn of(cfg: &EditableConfig, index: Option<usize>) -> Self {
        let item = index.and_then(|i| cfg.sources.items.get(i));
        let custom = item.map(|s| &s.retention).filter(|r| r.present);
        Self {
            retention: retention_override(custom.unwrap_or(&cfg.retention), custom.is_none()),
            summary: repository_rules(cfg, item),
        }
    }

    pub(crate) fn apply(self, g: &FormState<'_>) {
        g.set_sf_retention(self.retention);
        g.set_sf_retention_summary(self.summary.into());
    }
}

fn repository_rules(
    cfg: &EditableConfig,
    item: Option<&vykar_core::config::edit::SourceItem>,
) -> String {
    let mut summary = String::new();
    let repositories = item
        .and_then(|s| match &s.source {
            SourceView::Rich { repos, .. } => Some(repos.as_slice()),
            _ => None,
        })
        .unwrap_or_default();
    for (i, r) in cfg.repositories.items.iter().enumerate() {
        let label = repo_display_name(r, i);
        if r.retention.present
            && (repositories.is_empty() || repositories.iter().any(|d| d.text() == label))
        {
            let _ = writeln!(summary, "{label} · {}", rules(&r.retention));
        }
    }
    if !summary.is_empty() {
        summary.push_str("Repository rules replace the global rules. Source rules take precedence.")
    }
    summary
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
    names: &[String],
    detail: impl Fn(&RepositoryView) -> Option<String>,
) -> Vec<ConfigOverride> {
    cfg.repositories
        .items
        .iter()
        .enumerate()
        .filter_map(|(i, r)| {
            Some(ConfigOverride {
                detail: detail(r)?.into(),
                name: repo_display_name(r, i).into(),
                target: repo_target(names, cfg.repositories.items.len(), r, i).into(),
                is_source: false,
            })
        })
        .collect()
}

/// Repositories and sources with their own retention rules.
fn retention_overrides(cfg: &EditableConfig, names: &[String]) -> Vec<ConfigOverride> {
    let mut out = repository_names(cfg, names, |r| {
        r.retention.present.then(|| rules(&r.retention))
    });
    for (i, item) in cfg.sources.items.iter().enumerate() {
        if let SourceView::Rich {
            has_retention: true,
            ..
        } = &item.source
        {
            let name: SharedString = source_display_name(&item.source, i).into();
            out.push(ConfigOverride {
                target: name.clone(),
                name,
                detail: rules(&item.retention).into(),
                is_source: true,
            });
        }
    }
    out
}

/// Repositories with their own schedule.
fn schedule_overrides(cfg: &EditableConfig, names: &[String]) -> Vec<ConfigOverride> {
    repository_names(cfg, names, |r| {
        r.schedule.present.then(|| timing(&r.schedule))
    })
}

/// "Keep last 7, 3 daily, everything within 2d"; None when no rule is set.
/// `periods`: hourly, daily, weekly, monthly, yearly.
fn keep_rules<N: std::fmt::Display>(
    last: Option<N>,
    periods: [Option<N>; 5],
    within: Option<&str>,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(n) = last {
        parts.push(format!("last {n}"));
    }
    for (n, period) in periods
        .into_iter()
        .zip(["hourly", "daily", "weekly", "monthly", "yearly"])
    {
        if let Some(n) = n {
            parts.push(format!("{n} {period}"));
        }
    }
    if let Some(within) = within {
        parts.push(format!("everything within {within}"));
    }
    (!parts.is_empty()).then(|| format!("Keep {}", parts.join(", ")))
}

/// One-line summary of the retention rules for Overview and the forms.
pub(crate) fn retention_brief(v: &RetentionValues) -> String {
    let on = |on: bool, n: i32| on.then_some(n);
    keep_rules(
        on(v.last_on, v.last),
        [
            on(v.hourly_on, v.hourly),
            on(v.daily_on, v.daily),
            on(v.weekly_on, v.weekly),
            on(v.monthly_on, v.monthly),
            on(v.yearly_on, v.yearly),
        ],
        Some(v.keep_within.as_str()).filter(|w| !w.is_empty()),
    )
    .unwrap_or_else(|| "Keep all snapshots".to_string())
}

/// [`retention_brief`] wording for a resolved source's own rules; "" when
/// none is set.
pub(crate) fn resolved_retention(r: &RetentionConfig) -> String {
    keep_rules(
        r.keep_last,
        [
            r.keep_hourly,
            r.keep_daily,
            r.keep_weekly,
            r.keep_monthly,
            r.keep_yearly,
        ],
        r.keep_within.as_deref(),
    )
    .unwrap_or_default()
}

pub(crate) fn overrides_model(items: Vec<ConfigOverride>) -> ModelRc<ConfigOverride> {
    ModelRc::new(VecModel::from(items))
}

/// The Folders page represents one group of paths with no source overrides.
/// Repository overrides (including a passphrase set during setup) remain editable.
fn supports_simple_mode(cfg: &EditableConfig) -> bool {
    if cfg.repositories.items.len() != 1 {
        return false;
    }
    let sources = &cfg.sources.items;
    let is_folder = |path: &RawScalar| !path.is_null() && !path.text().trim().is_empty();
    !sources.is_empty()
        && sources.iter().all(|item| match &item.source {
            // All plain paths belong to one group.
            SourceView::Plain { path } => is_folder(path),
            SourceView::Rich {
                label: _,
                paths,
                paths_key: _,
                exclude,
                exclude_if_present,
                one_file_system,
                git_ignore,
                xattrs,
                repos,
                has_retention,
                has_hooks,
                has_command_dumps,
            } => {
                sources.len() == 1
                    && !paths.is_empty()
                    && paths.iter().all(is_folder)
                    && exclude.is_empty()
                    && exclude_if_present.is_none()
                    && one_file_system.is_none()
                    && git_ignore.is_none()
                    && xattrs.is_none()
                    && repos.is_empty()
                    && !has_retention
                    && !has_hooks
                    && !has_command_dumps
            }
            SourceView::Other => false,
        })
}

/// Seed FormState from a ConfigForms event and cache it in ui_state. Always
/// overwrites values and baselines, sets loaded, clears both error lines; does
/// not touch *_saving (only ConfigEditResult clears it).
pub(crate) fn apply_forms(ui: &MainWindow, data: FormsData) {
    let g = ui.global::<FormState>();
    let simple = data
        .config
        .as_ref()
        .ok()
        .filter(|cfg| supports_simple_mode(cfg));
    ui.set_simple_config(simple.is_some());
    ui.set_simple_folder_count(simple.map_or(0, |cfg| {
        cfg.sources
            .items
            .iter()
            .map(|item| match &item.source {
                SourceView::Plain { .. } => 1,
                SourceView::Rich { paths, .. } => paths.len() as i32,
                SourceView::Other => 0,
            })
            .sum()
    }));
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
            g.set_retention_overrides(overrides_model(retention_overrides(cfg, &data.repo_names)));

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
            g.set_schedule_overrides(overrides_model(schedule_overrides(cfg, &data.repo_names)));
        }
    }
    crate::defaults::seed(&g, &data);
    crate::add_sources::seed_forms(&g, &data.config);
    crate::add_repository::seed_forms(&g, &data.config);
    ui_state::set_config_forms(data);
    ui_state::publish_source_nav(ui);
    crate::repo_settings::seed(ui, true);
    crate::add_repository::after_forms(ui);
}

/// The error line of `form`; a removal shares its page's line.
pub(crate) fn set_form_error(g: &FormState<'_>, form: FormId, msg: SharedString) {
    match form {
        FormId::Defaults => g.set_defaults_error(msg),
        FormId::Retention => g.set_retention_error(msg),
        FormId::Schedule => g.set_schedule_error(msg),
        FormId::Repository | FormId::RepositoryRemoval => g.set_repo_settings_error(msg),
        FormId::Sources => g.set_src_error(msg),
        FormId::Source | FormId::SourceRemoval => g.set_sf_error(msg),
    }
}

/// The *_saving flag of `form`; a removal shares its page's flag.
pub(crate) fn set_form_saving(g: &FormState<'_>, form: FormId, saving: bool) {
    match form {
        FormId::Defaults => g.set_defaults_saving(saving),
        FormId::Retention => g.set_retention_saving(saving),
        FormId::Schedule => g.set_schedule_saving(saving),
        FormId::Repository | FormId::RepositoryRemoval => g.set_repo_settings_saving(saving),
        FormId::Sources => g.set_src_saving(saving),
        FormId::Source | FormId::SourceRemoval => g.set_sf_saving(saving),
    }
}

/// The checks a disabled Save or Next button already makes, repeated for
/// the callback: no unsaved editor text and no form save in flight.
pub(crate) fn may_save_form(ui: &MainWindow, set_error: impl FnOnce(SharedString)) -> bool {
    if ui.get_editor_dirty() {
        set_error("Save or discard the YAML editor changes first.".into());
        return false;
    }
    !ui.global::<FormState>().get_any_saving()
}

/// Clear *_saving of `form` and set its error line (or clear it).
pub(crate) fn apply_edit_result(ui: &MainWindow, form: FormId, error: Option<String>) {
    let g = ui.global::<FormState>();
    let error: SharedString = error.unwrap_or_default().into();
    set_form_saving(&g, form, false);
    match form {
        FormId::Defaults | FormId::Retention | FormId::Schedule => {
            set_form_error(&g, form, error);
        }
        FormId::Repository => {
            if ui_state::take_pending(Pending::SavingRepo) == ui_state::current_repo_name(ui) {
                g.set_repo_settings_error(error);
            }
        }
        FormId::RepositoryRemoval => {
            let removed = ui_state::take_pending(Pending::RemovingRepo);
            let succeeded = error.is_empty();
            g.set_repo_settings_error(error);
            if succeeded {
                crate::repo_settings::after_removal(ui, removed.as_deref());
            }
        }
        FormId::Source => {
            if ui_state::take_pending(Pending::SavingSource) == ui_state::selected_source() {
                g.set_sf_error(error);
            }
        }
        FormId::SourceRemoval => {
            let removed = ui_state::take_pending(Pending::RemovingSource);
            let succeeded = error.is_empty();
            if removed == ui_state::selected_source() {
                g.set_sf_error(error);
            }
            if succeeded {
                crate::source_form::after_removal(ui, removed.as_deref());
            }
        }
        FormId::Sources => {
            let added = ui_state::take_pending(Pending::AddingSource);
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

    fn parse(text: &str) -> EditableConfig {
        EditableConfig::parse(text).unwrap()
    }

    #[test]
    fn simple_mode_requires_one_repository_and_one_group_of_folders() {
        let repo = "repositories:\n  - url: /backup\n";
        let folders = "sources:\n  - /docs\n  - /photos\n";
        let group = "  - label: home\n    paths: [/docs, /photos]\n";
        let eligible = |text: &str| supports_simple_mode(&parse(text));
        assert!(eligible(&format!("{repo}{folders}")));
        assert!(eligible(&format!("{repo}sources:\n{group}")));
        assert!(!eligible(repo));
        assert!(!eligible(folders));
        assert!(!eligible(&format!("{repo}{folders}{group}")));
        assert!(!eligible(&format!("{repo}  - url: /other\n{folders}")));
    }

    #[test]
    fn simple_mode_allows_repository_overrides_but_requires_folders_only() {
        let config = "repositories:
  - url: /backup
    label: nas
    encryption:
      passphrase: gui-test
    retention:
      keep_last: 5
sources:
  - label: home
";
        let eligible = |source: &str| supports_simple_mode(&parse(&format!("{config}{source}")));
        let folder = "    path: /docs\n";
        let dump = "command_dumps: [{name: db.sql, command: dump}]";
        assert!(eligible(folder));
        assert!(!eligible("    paths: []\n"));
        assert!(!eligible("    path: /docs\n  - path: /photos\n"));
        assert!(!eligible(&format!("    {dump}\n")));
        for setting in [
            "exclude: ['*.tmp']",
            "exclude_if_present: []",
            "one_file_system: false",
            "git_ignore: true",
            "xattrs: {enabled: false}",
            "repos: [nas]",
            "retention: {keep_last: 2}",
            "hooks: {before: echo}",
            dump,
        ] {
            assert!(!eligible(&format!("{folder}    {setting}\n")), "{setting}");
        }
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
        assert_eq!(retention_brief(&none), "Keep all snapshots");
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
        assert_eq!((values.interval, values.unit), (24, 2));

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
    fn resolved_summaries_use_the_form_wording() {
        let mut s = ScheduleConfig {
            enabled: true,
            ..ScheduleConfig::default()
        };
        assert_eq!(resolved_cadence(&s), "Every 24 hours");
        s.cron = Some("0 3 * * *".into());
        assert_eq!(resolved_cadence(&s), "Cron · 0 3 * * *");
        s.enabled = false;
        assert_eq!(resolved_cadence(&s), "Off");

        let r = RetentionConfig {
            keep_within: Some("2d".into()),
            keep_last: Some(7),
            keep_daily: Some(3),
            ..RetentionConfig::default()
        };
        assert_eq!(
            resolved_retention(&r),
            "Keep last 7, 3 daily, everything within 2d"
        );
        assert_eq!(resolved_retention(&RetentionConfig::default()), "");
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
        let custom = retention_overrides(&cfg, &[]);
        assert_eq!(custom.first().unwrap().detail.as_str(), "Keep 1 daily");
        assert_eq!(custom.get(1).unwrap().detail.as_str(), "Keep last 2");
        assert_eq!(
            schedule_overrides(&cfg, &[])
                .first()
                .unwrap()
                .detail
                .as_str(),
            "Every 24 hours"
        );
        let names = |v: Vec<ConfigOverride>| -> Vec<(String, bool)> {
            v.into_iter()
                .map(|o| (o.name.to_string(), o.is_source))
                .collect()
        };
        assert_eq!(
            names(retention_overrides(&cfg, &[])),
            [
                ("nas".to_string(), false),
                ("docs".to_string(), true),
                ("y".to_string(), true),
                ("source 4".to_string(), true),
            ]
        );
        assert_eq!(
            names(schedule_overrides(&cfg, &[])),
            [("/b".to_string(), false)]
        );
    }

    #[test]
    fn override_links_navigate_by_resolved_name() {
        let cfg = parse(
            "repositories:\n\
             \x20 - url: ~/repo-b\n    schedule:\n      enabled: true\n",
        );
        let resolved = ["/home/u/repo-b".to_string()];
        let row = schedule_overrides(&cfg, &resolved).remove(0);
        assert_eq!(row.name.as_str(), "~/repo-b");
        assert_eq!(row.target.as_str(), "/home/u/repo-b");
        // A names list that does not cover every entry is not trusted.
        let row = schedule_overrides(&cfg, &[]).remove(0);
        assert_eq!(row.target.as_str(), "~/repo-b");
    }
}
