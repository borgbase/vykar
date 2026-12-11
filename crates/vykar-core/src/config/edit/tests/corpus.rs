//! Every YAML example of the configuration reference, edited every way the
//! forms can.

use super::*;
use crate::config::{expand_tilde, minimal_config_template, plain_group_label};
use splice::locate;
use tree::Seg;

const REFERENCE: &str = include_str!("../../../../../../docs/src/content/docs/configuration.md");

fn yaml_blocks() -> Vec<String> {
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in REFERENCE.lines() {
        match &mut current {
            None if line.trim_start().starts_with("```yaml") => current = Some(String::new()),
            None => {}
            Some(block) => {
                if line.trim_start().starts_with("```") {
                    blocks.push(std::mem::take(block));
                    current = None;
                } else {
                    block.push_str(line);
                    block.push('\n');
                }
            }
        }
    }
    blocks.push(minimal_config_template().to_string());
    blocks
}

/// The changed byte range of `old`, from the common prefix and suffix.
fn changed_range(old: &str, new: &str) -> (usize, usize) {
    let (a, b) = (old.as_bytes(), new.as_bytes());
    let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let max_suffix = a.len().min(b.len()) - prefix;
    let suffix = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take(max_suffix)
        .take_while(|(x, y)| x == y)
        .count();
    (prefix, a.len() - suffix)
}

struct Case {
    name: &'static str,
    edit: ConfigEdit,
    editability: Editability,
    /// The pair or item the edit may change; `None` for a pure insertion.
    target: Option<Vec<Seg>>,
    load_check: bool,
}

fn cases(text: &str, view: &EditableConfig) -> Vec<Case> {
    let root_key = |key: &'static str| locate(text, &[Seg::Key(key)]).map(|_| vec![Seg::Key(key)]);
    let sample_retention = RetentionForm {
        keep_within: Some("2d".into()),
        keep_daily: Some(7),
        keep_monthly: Some(6),
        ..RetentionForm::default()
    };
    let sample_schedule = ScheduleForm {
        enabled: true,
        every: Some("6h".into()),
        cron: None,
        on_startup: true,
        jitter_seconds: 0,
    };
    let mut cases = vec![
        Case {
            name: "set retention",
            edit: ConfigEdit::SetRetention(Some(sample_retention)),
            editability: view.retention.editability.clone(),
            target: root_key("retention"),
            load_check: true,
        },
        Case {
            name: "remove retention",
            edit: ConfigEdit::SetRetention(None),
            editability: view.retention.editability.clone(),
            target: root_key("retention"),
            load_check: true,
        },
        Case {
            name: "set schedule",
            edit: ConfigEdit::SetSchedule(Some(sample_schedule)),
            editability: view.schedule.editability.clone(),
            target: root_key("schedule"),
            load_check: true,
        },
        Case {
            name: "add source with several folders",
            edit: ConfigEdit::AddSource(NewSource {
                label: "corpus-new-sources".into(),
                paths: vec!["/tmp/corpus a".into(), "/tmp/corpus b".into()],
            }),
            editability: view.sources.editability.clone(),
            target: root_key("sources"),
            load_check: true,
        },
        Case {
            name: "add repository",
            edit: ConfigEdit::AddRepository(NewRepository {
                label: Some("corpus-new".into()),
                ..new_repo("/tmp/corpus-new")
            }),
            editability: view.repositories.editability.clone(),
            target: root_key("repositories"),
            // A config without repositories loads without checking
            // `sources[].repos`; the new one makes those references count.
            load_check: !view.repositories.items.is_empty()
                || view.sources.items.iter().all(
                    |s| !matches!(&s.source, SourceView::Rich { repos, .. } if !repos.is_empty()),
                ),
        },
    ];
    if let Some(entry) = view.repositories.items.first() {
        cases.push(Case {
            name: "update repository",
            edit: update(
                0,
                RepositoryForm {
                    region: FieldEdit::Set("corpus-region".into()),
                    ..RepositoryForm::default()
                },
            ),
            editability: entry.editability.clone(),
            target: Some(vec![Seg::Key("repositories"), Seg::Index(0)]),
            load_check: true,
        });
    }
    cases.push(Case {
        name: "add source",
        edit: ConfigEdit::AddSource(NewSource {
            label: "corpus-new-source".into(),
            paths: vec!["/tmp/corpus src".into()],
        }),
        editability: view.sources.editability.clone(),
        target: root_key("sources"),
        load_check: true,
    });
    if let Some((i, source)) = view
        .sources
        .items
        .iter()
        .enumerate()
        .find(|(_, s)| matches!(s.source, SourceView::Rich { .. }))
    {
        cases.push(Case {
            name: "update source",
            edit: ConfigEdit::UpdateSource {
                index: i,
                form: SourceForm {
                    one_file_system: FieldEdit::Set(true),
                    ..SourceForm::default()
                },
            },
            editability: source.editability.clone(),
            target: Some(vec![Seg::Key("sources"), Seg::Index(i)]),
            load_check: true,
        });
    }
    let plain: Vec<String> = view
        .sources
        .items
        .iter()
        .filter_map(|s| match &s.source {
            SourceView::Plain { path } => Some(expand_tilde(path.text())),
            _ => None,
        })
        .collect();
    if let Some(label) = plain_group_label(&plain) {
        cases.push(Case {
            name: "convert plain sources",
            edit: ConfigEdit::ConvertPlainSources {
                label,
                form: SourceForm::default(),
            },
            editability: view.plain_group.clone(),
            target: root_key("sources"),
            load_check: true,
        });
    }
    if let Some(source) = view.sources.items.first() {
        let editability = if view.sources.editability.is_editable() {
            source.removability.clone()
        } else {
            view.sources.editability.clone()
        };
        cases.push(Case {
            name: "remove source",
            edit: ConfigEdit::RemoveSource { index: 0 },
            editability,
            target: Some(vec![Seg::Key("sources"), Seg::Index(0)]),
            load_check: false,
        });
    }
    cases
}

#[test]
fn reference_examples_edit_cleanly() {
    let mut parsed = 0;
    let mut applied = 0;
    for (n, before) in yaml_blocks().iter().enumerate() {
        let Ok(view) = EditableConfig::parse(before) else {
            continue;
        };
        parsed += 1;
        let loads = load(before).is_ok();
        for case in cases(before, &view) {
            let ctx = format!("block {n}, {}:\n{before}", case.name);
            let after = match apply(before, &case.edit) {
                Ok(after) => after,
                Err(EditError::ReadOnly { .. }) if !case.editability.is_editable() => continue,
                Err(e) => panic!("{ctx}\n=> {e}"),
            };
            assert!(
                case.editability.is_editable(),
                "{ctx}\nedited a read-only section"
            );
            applied += 1;

            match case.target.as_ref().and_then(|path| locate(before, path)) {
                Some((s0, s1)) => {
                    let kept_suffix = &before[s1..];
                    assert!(
                        after.starts_with(&before[..s0])
                            && after.ends_with(kept_suffix)
                            && after.len() >= s0 + kept_suffix.len(),
                        "{ctx}\nchanged bytes outside {s0}..{s1}\n=> {after}"
                    );
                }
                None => {
                    let (start, end) = changed_range(before, &after);
                    assert!(start == end, "{ctx}\nchanged {start}..{end} with no target");
                }
            }

            if loads
                && case.load_check
                && let Err(e) = load(&after)
            {
                panic!("{ctx}\n=> {after}\nno longer loads: {e}");
            }
        }
    }
    assert!(parsed >= 20, "only {parsed} reference blocks parsed");
    assert!(applied >= 5 * parsed, "only {applied} edits applied");
}
