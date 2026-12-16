//! Exclusions & file handling and Passphrase & compression share one defaults form.
use slint::{Model, ModelRc, SharedString};
use vykar_core::compress::DEFAULT_ZSTD_LEVEL;
use vykar_core::config::edit::{
    ConfigEdit, DefaultsForm, EditableConfig, FieldEdit, PassphraseSource, PassphraseSourceKind,
    RawScalar, SourceView,
};

use crate::add_sources::string_model;
use crate::messages::FormsData;
use crate::{ConfigOverride, DefaultsValues, FormState, repo_settings, ui_state};

/// Built-in values of the source toggles when no default is configured.
pub(crate) const BUILTIN_ONE_FILE_SYSTEM: bool = false;
pub(crate) const BUILTIN_GIT_IGNORE: bool = false;
pub(crate) const BUILTIN_XATTRS: bool = true;

fn values(cfg: &EditableConfig) -> DefaultsValues {
    let source = &cfg.source_defaults;
    let flag = |raw: &Option<RawScalar>, builtin| {
        raw.as_ref().and_then(RawScalar::as_bool).unwrap_or(builtin)
    };
    let compression = cfg.compression.view.form();
    DefaultsValues {
        one_file_system: flag(&source.one_file_system, BUILTIN_ONE_FILE_SYSTEM),
        git_ignore: flag(&source.git_ignore, BUILTIN_GIT_IGNORE),
        xattrs: flag(&source.xattrs, BUILTIN_XATTRS),
        algorithm: compression.map_or(0, |f| repo_settings::algorithm_index(f.algorithm)),
        level: compression
            .and_then(|f| f.zstd_level)
            .unwrap_or(DEFAULT_ZSTD_LEVEL),
    }
}

fn patterns(cfg: &EditableConfig, marker: bool) -> Vec<String> {
    let d = &cfg.source_defaults;
    let items = if marker {
        &d.exclude_if_present
    } else {
        &d.exclude_patterns
    };
    items
        .iter()
        .flatten()
        .map(|r| r.text().to_owned())
        .collect()
}

fn repo_name(names: &[String], index: usize) -> String {
    names
        .get(index)
        .cloned()
        .unwrap_or_else(|| format!("repository {}", index + 1))
}

fn passphrase_scope(cfg: &EditableConfig, names: &[String]) -> String {
    let repos = &cfg.repositories.items;
    let custom: Vec<_> = repos
        .iter()
        .enumerate()
        .filter(|(_, repo)| repo.encryption.present)
        .map(|(index, _)| repo_name(names, index))
        .collect();
    if repos.is_empty() {
        "You can use the global passphrase settings when adding a repository.".into()
    } else if custom.is_empty() {
        "All configured repositories use the global passphrase settings.".into()
    } else {
        format!(
            "{} of {} repositories use the global passphrase settings. Custom settings apply to {}.",
            repos.len() - custom.len(),
            repos.len(),
            custom.join(", ")
        )
    }
}

fn overrides(cfg: &EditableConfig, names: &[String]) -> Vec<ConfigOverride> {
    let mut items = Vec::new();
    for (i, item) in cfg.sources.items.iter().enumerate() {
        if let SourceView::Rich {
            exclude,
            exclude_if_present,
            one_file_system,
            git_ignore,
            xattrs,
            ..
        } = &item.source
            && (!exclude.is_empty()
                || exclude_if_present.is_some()
                || one_file_system.is_some()
                || git_ignore.is_some()
                || xattrs.is_some())
        {
            let mut details = Vec::new();
            if !exclude.is_empty() {
                details.push(format!(
                    "{} additional exclude pattern{}",
                    exclude.len(),
                    if exclude.len() == 1 { "" } else { "s" }
                ));
            }
            for (name, flag) in [
                ("Stay on one file system", one_file_system),
                ("Respect .gitignore files", git_ignore),
                ("Back up extended attributes", xattrs),
            ] {
                if let Some(flag) = flag {
                    details.push(format!(
                        "{name} {}",
                        match flag.as_bool() {
                            Some(true) => "On",
                            Some(false) => "Off",
                            None => "Custom",
                        }
                    ))
                }
            }
            if let Some(markers) = exclude_if_present {
                details.push(if markers.is_empty() {
                    "No folder markers".into()
                } else {
                    format!(
                        "Skip folders containing {}",
                        markers
                            .iter()
                            .map(RawScalar::text)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                })
            }
            items.push(ConfigOverride {
                name: crate::source_page::rich_label(&item.source)
                    .unwrap_or_else(|| format!("source {}", i + 1))
                    .into(),
                detail: details.join(" · ").into(),
                is_source: true,
            });
        }
    }
    for (i, repo) in cfg.repositories.items.iter().enumerate() {
        if repo.compression.present || repo.encryption.present {
            items.push(ConfigOverride {
                detail: {
                    let mut details = Vec::new();
                    if repo.compression.present {
                        details.push(format!(
                            "Compression {}",
                            repo.compression.view.form().map_or_else(
                                || "Custom".to_string(),
                                |f| repo_settings::compression_text(&f)
                            )
                        ))
                    }
                    if repo.encryption.present {
                        let enc = &repo.encryption.view;
                        details.push(format!(
                            "Passphrase {}",
                            repo_settings::source_text(enc.source())
                        ));
                    }
                    details.join(" · ").into()
                },
                name: repo_name(names, i).into(),
                is_source: false,
            });
        }
    }
    items
}

pub(crate) fn seed(g: &FormState<'_>, data: &FormsData) {
    g.set_defaults_error(SharedString::default());
    g.set_default_passphrase(SharedString::default());
    g.set_default_passcommand(SharedString::default());
    g.set_default_passcommand_baseline(SharedString::default());
    g.set_saved_passphrase_source(0);
    let Ok(cfg) = &data.config else { return };
    let source = repo_settings::source_index(cfg.encryption.view.source());
    g.set_saved_passphrase_source(source);
    g.set_default_passphrase_source(source);
    g.set_default_passphrase_scope(passphrase_scope(cfg, &data.repo_names).into());
    let mut readonly = repo_settings::readonly_of(&cfg.encryption.editability);
    match saved_command(cfg) {
        Ok(command) => {
            g.set_default_passcommand(command.as_str().into());
            g.set_default_passcommand_baseline(command.into());
        }
        Err(reason) if readonly.is_empty() => readonly = reason,
        Err(_) => {}
    }
    g.set_defaults_passphrase_readonly(readonly.into());
    g.set_defaults_source_readonly(
        repo_settings::readonly_of(&cfg.source_defaults_editability).into(),
    );
    g.set_defaults_compression_readonly(
        repo_settings::readonly_of(&cfg.compression.editability).into(),
    );
    let (sources, repos) = overrides(cfg, &data.repo_names)
        .into_iter()
        .partition(|item| item.is_source);
    g.set_source_overrides(crate::config_forms::overrides_model(sources));
    g.set_repo_overrides(crate::config_forms::overrides_model(repos));
    let v = values(cfg);
    g.set_defaults(v.clone());
    g.set_defaults_baseline(v);
    g.set_default_patterns(string_model(patterns(cfg, false)));
    g.set_default_markers(string_model(patterns(cfg, true)));
    g.set_default_lists_dirty(false);
}

pub(crate) fn discard(g: &FormState<'_>) {
    if let Some(data) = ui_state::with_config_forms(|data| data.cloned()) {
        seed(g, &data);
    }
}

fn strings(model: ModelRc<SharedString>) -> Vec<String> {
    model.iter().map(|s| s.to_string()).collect()
}

pub(crate) fn change_list(g: &FormState<'_>, marker: bool, update: impl FnOnce(&mut Vec<String>)) {
    let mut excludes = strings(g.get_default_patterns());
    let mut markers = strings(g.get_default_markers());
    update(if marker { &mut markers } else { &mut excludes });
    let dirty = ui_state::with_config_forms(|data| {
        data.and_then(|d| d.config.as_ref().ok())
            .is_some_and(|cfg| patterns(cfg, false) != excludes || patterns(cfg, true) != markers)
    });
    g.set_default_patterns(string_model(excludes));
    g.set_default_markers(string_model(markers));
    g.set_default_lists_dirty(dirty);
    g.set_defaults_error(SharedString::default());
}

fn changed<T: PartialEq>(old: T, new: T) -> FieldEdit<T> {
    if old == new {
        FieldEdit::Keep
    } else {
        FieldEdit::Set(new)
    }
}

// Restore implicit defaults without rewriting unchanged explicit values.
fn flag_edit(old: bool, new: bool, builtin: bool) -> FieldEdit<bool> {
    if old != new && new == builtin {
        FieldEdit::Remove
    } else {
        changed(old, new)
    }
}

fn form(
    cfg: &EditableConfig,
    v: DefaultsValues,
    excludes: Vec<String>,
    markers: Vec<String>,
) -> Result<DefaultsForm, String> {
    let old = values(cfg);
    let compression = if old.algorithm == v.algorithm && old.level == v.level {
        FieldEdit::Keep
    } else {
        repo_settings::compression_settings(
            v.algorithm,
            v.level,
            cfg.compression.view.zstd_level.is_some(),
        )?
    };
    Ok(DefaultsForm {
        passphrase_source: None,
        exclude_patterns: changed(patterns(cfg, false), excludes),
        exclude_if_present: changed(patterns(cfg, true), markers),
        one_file_system: flag_edit(
            old.one_file_system,
            v.one_file_system,
            BUILTIN_ONE_FILE_SYSTEM,
        ),
        git_ignore: flag_edit(old.git_ignore, v.git_ignore, BUILTIN_GIT_IGNORE),
        xattrs: flag_edit(old.xattrs, v.xattrs, BUILTIN_XATTRS),
        compression,
    })
}

/// The saved global command, shown verbatim; "" when the source is not a
/// command. Err is the read-only sentence.
fn saved_command(cfg: &EditableConfig) -> Result<String, String> {
    let view = &cfg.encryption.view;
    if view.source() != PassphraseSourceKind::Command {
        return Ok(String::new());
    }
    repo_settings::seed_text("passcommand", &view.passcommand)
        .map_err(|r| repo_settings::sentence(&r))
}

// Never prefill the stored passphrase: a blank field keeps it. The command is
// prefilled, so one left as seeded (`saved_command`) keeps it; this matches
// default_passphrase_dirty.
fn passphrase_edit(
    saved: i32,
    selected: i32,
    pass: &str,
    command: &str,
    saved_command: &str,
) -> Result<Option<PassphraseSource>, String> {
    let source = match selected {
        0 if saved == 0 => return Ok(None),
        0 => PassphraseSource::Prompt,
        1 if saved == 1 && pass.is_empty() => return Ok(None),
        1 => {
            crate::add_repository::check_passphrase(pass)?;
            PassphraseSource::Stored(pass.to_owned())
        }
        2 if saved == 2 && command == saved_command => return Ok(None),
        2 => PassphraseSource::Command(
            crate::add_repository::check_passcommand(command, saved_command)?.to_owned(),
        ),
        _ => return Err("Choose a passphrase source.".into()),
    };
    Ok(Some(source))
}

pub(crate) fn edit(g: &FormState<'_>) -> Result<ConfigEdit, String> {
    let v = g.get_defaults();
    let excludes = strings(g.get_default_patterns());
    let markers = strings(g.get_default_markers());
    let passphrase_source = passphrase_edit(
        g.get_saved_passphrase_source(),
        g.get_default_passphrase_source(),
        g.get_default_passphrase().as_str(),
        g.get_default_passcommand().as_str(),
        g.get_default_passcommand_baseline().as_str(),
    )?;
    ui_state::with_config_forms(|data| {
        let cfg = data
            .and_then(|d| d.config.as_ref().ok())
            .ok_or(repo_settings::UNAVAILABLE)?;
        let mut settings = form(cfg, v, excludes, markers)?;
        settings.passphrase_source = passphrase_source;
        Ok(ConfigEdit::UpdateDefaults(settings))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use vykar_core::config::edit::apply;

    #[test]
    fn compression_overrides_do_not_block_passphrase_inheritance() {
        let cfg = EditableConfig::parse("repositories:\n  - url: /a\n    compression:\n      algorithm: none\n  - url: /b\n    encryption:\n      mode: auto\n").unwrap();
        let scope = passphrase_scope(&cfg, &["first".into(), "second".into()]);
        assert!(scope.starts_with("1 of 2"));
        assert!(scope.contains("second"));
        assert!(!scope.contains("first"));
    }

    #[test]
    fn exclusions_alone_appear_in_source_overrides() {
        let cfg = EditableConfig::parse(
            "sources:\n  - path: /docs\n    label: docs\n    exclude: ['*.tmp']\n  - path: /other\n",
        ).unwrap();
        let rows = overrides(&cfg, &[]);
        assert_eq!(rows.len(), 1);
        let row = rows.first().unwrap();
        assert!(row.is_source);
        assert_eq!(row.name, "docs");
        assert_eq!(row.detail, "1 additional exclude pattern");
    }

    #[test]
    fn override_list_reports_method_without_credentials() {
        let cfg=EditableConfig::parse("repositories:\n  - url: /repo\n    encryption:\n      passcommand: 'fetch private-key'\n").unwrap();
        let rows = overrides(&cfg, &["office".into()]);
        let detail = rows.first().unwrap().detail.as_str();
        assert!(detail.contains("command"));
        assert!(!detail.contains("private-key"));
    }

    #[test]
    fn only_explicit_passphrase_changes_replace_secrets() {
        for source in 0..=1 {
            assert_eq!(passphrase_edit(source, source, "", "", "").unwrap(), None);
        }
        assert!(passphrase_edit(0, 1, "", "", "").is_err());
        assert!(passphrase_edit(1, 1, "${PW}", "", "").is_err());
        assert!(passphrase_edit(1, 2, "", " ", "").is_err());
        assert!(passphrase_edit(1, 2, "", "echo ${PW}", "").is_err());
        assert_eq!(
            passphrase_edit(0, 1, " pw ", "", "").unwrap(),
            Some(PassphraseSource::Stored(" pw ".into()))
        );
        assert_eq!(
            passphrase_edit(1, 2, "ignored", " pass show backup ", "").unwrap(),
            Some(PassphraseSource::Command("pass show backup".into()))
        );
        assert_eq!(
            passphrase_edit(2, 0, "", "ignored", "pass show x").unwrap(),
            Some(PassphraseSource::Prompt)
        );
    }

    #[test]
    fn saved_command_is_prefilled_and_kept_until_changed() {
        let cfg =
            EditableConfig::parse("encryption:\n  passcommand: 'pass show ${VAULT}'\n").unwrap();
        let saved = saved_command(&cfg).unwrap();
        assert_eq!(saved, "pass show ${VAULT}");
        assert_eq!(passphrase_edit(2, 2, "", &saved, &saved).unwrap(), None);
        // Edited, so it is dirty and written; the saved placeholder is kept.
        assert_eq!(
            passphrase_edit(2, 2, "", " pass show ${VAULT} ", &saved).unwrap(),
            Some(PassphraseSource::Command(saved.clone()))
        );
        let padded = " pass show ${VAULT} ";
        assert_eq!(passphrase_edit(2, 2, "", padded, padded).unwrap(), None);
        assert!(passphrase_edit(2, 2, "", "", &saved).is_err());
        assert_eq!(
            passphrase_edit(2, 2, "", "pass show other", &saved).unwrap(),
            Some(PassphraseSource::Command("pass show other".into()))
        );

        let stored = EditableConfig::parse("encryption:\n  passphrase: pw\n").unwrap();
        assert_eq!(saved_command(&stored).unwrap(), "");
        let number = EditableConfig::parse("encryption:\n  passcommand: 5\n").unwrap();
        assert!(saved_command(&number).is_err());
    }

    #[test]
    fn unchanged_values_leave_implicit_defaults_absent() {
        let cfg = EditableConfig::parse("").unwrap();
        let v = values(&cfg);
        assert!(v.xattrs && !v.git_ignore && !v.one_file_system);
        assert_eq!(v.algorithm, 0);
        assert_eq!(v.level, DEFAULT_ZSTD_LEVEL);
        assert_eq!(
            form(&cfg, v, vec![], vec![]).unwrap(),
            DefaultsForm::default()
        );
    }

    #[test]
    fn saving_then_reverting_flags_restores_implicit_defaults() {
        let original = "sources:\n  - /docs\n";
        let mut text = original.to_string();
        for enabled in [true, false] {
            let cfg = EditableConfig::parse(&text).unwrap();
            let mut v = values(&cfg);
            v.one_file_system = enabled;
            v.git_ignore = enabled;
            v.xattrs = !enabled;
            let edit = form(&cfg, v, vec![], vec![]).unwrap();
            text = apply(&text, &ConfigEdit::UpdateDefaults(edit)).unwrap();
            assert_eq!(
                values(&EditableConfig::parse(&text).unwrap()).one_file_system,
                enabled
            );
        }
        assert_eq!(text, original);
    }

    #[test]
    fn changing_defaults_keeps_overrides_secrets_and_unedited_yaml() {
        let encryption = "encryption:\n  passcommand: 'fetch secret'\n";
        let lists = "repositories:\n  - url: /repo\n    compression:\n      algorithm: none\nsources:\n  - path: /docs\n    label: docs\n    exclude_if_present: []\n  - path: /pictures\n";
        let text =
            format!("exclude_patterns: ['*.tmp']\ngit_ignore: true # keep\n{encryption}{lists}");
        let cfg = EditableConfig::parse(&text).unwrap();
        let overrides = overrides(&cfg, &["backup".into()]);
        assert_eq!(
            overrides
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            ["docs", "backup"]
        );
        let mut v = values(&cfg);
        v.algorithm = 3;
        v.level = 7;
        v.xattrs = false;
        v.one_file_system = true;
        let edit = form(&cfg, v.clone(), vec![], vec![".skip".into()]).unwrap();
        let out = apply(&text, &ConfigEdit::UpdateDefaults(edit)).unwrap();
        let head = out.strip_suffix(lists).expect("lists stay last");
        assert!(head.contains(encryption));
        assert!(
            head.contains("\ncompression:\n  algorithm: zstd\n"),
            "{out}"
        );
        assert!(out.contains("git_ignore: true # keep"));
        assert!(!out.contains("exclude_patterns"));
        let after = EditableConfig::parse(&out).unwrap();
        assert_eq!(values(&after), v);
        assert_eq!(patterns(&after, true), [".skip"]);
    }
}
