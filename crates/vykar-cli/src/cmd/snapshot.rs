use std::cmp::Reverse;

use chrono::Local;
use comfy_table::{Cell, CellAlignment};

use vykar_core::app::views::SnapshotRowView;
use vykar_core::commands;
use vykar_core::repo::OpenOptions;
use vykar_core::repo::control::CancelToken;

use crate::cli::{SnapshotCommand, SortField};
use crate::error::{CliError, CliResult};
use crate::format::{format_bytes, parse_size};
use crate::table::{CliTableTheme, add_kv_row};
use vykar_common::display::{format_duration_seconds, format_optional_size, format_size_delta};
use vykar_core::app::passphrase::RepoPassphrase;

fn normalize_path_filter(raw: &str) -> String {
    let s = raw.trim_prefix("./");
    s.trim_end_matches('/').to_string()
}

/// Split nanoseconds since the epoch into whole seconds and a non-negative
/// sub-second part. Euclidean division keeps pre-1970 times with a
/// sub-second part valid: -0.5 s is (-1, 500_000_000), not (0, -500_000_000).
fn split_mtime_nanos(nanos: i64) -> (i64, u32) {
    (
        nanos.div_euclid(1_000_000_000),
        nanos.rem_euclid(1_000_000_000) as u32,
    )
}

/// `--long` mtime column in timezone `tz`; "-" if chrono cannot represent it.
fn format_mtime_in<Tz: chrono::TimeZone>(nanos: i64, tz: &Tz) -> String
where
    Tz::Offset: std::fmt::Display,
{
    let (secs, nsecs) = split_mtime_nanos(nanos);
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nsecs)
        .map(|dt| dt.with_timezone(tz).format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| "-".to_string())
}

pub(crate) fn run_snapshot_command(
    command: &SnapshotCommand,
    cancel: &CancelToken,
    passphrase: &mut RepoPassphrase<'_>,
) -> CliResult<()> {
    match command {
        SnapshotCommand::List {
            snapshot,
            path,
            long,
            sort,
            ..
        } => {
            // Path filter (empty after normalization means "all items"):
            // only that subtree is read where the snapshot allows it, and
            // only matching items are kept.
            let filter = path
                .as_deref()
                .map(normalize_path_filter)
                .filter(|f| !f.is_empty());
            let mut items = Vec::new();
            let mut repo = passphrase.open::<CliError>(OpenOptions::new(), cancel)?;
            commands::list::for_each_listed_item_on_repo(
                &mut repo,
                snapshot,
                filter.as_deref(),
                cancel,
                |item| {
                    items.push(item);
                    Ok(())
                },
            )?;
            drop(repo);

            // Apply sort
            match sort {
                SortField::Name => items.sort_by(|a, b| a.path.cmp(&b.path)),
                SortField::Size => items.sort_by_key(|a| Reverse(a.size)),
                SortField::Mtime => items.sort_by_key(|a| Reverse(a.mtime)),
            }

            if *long {
                for item in &items {
                    let type_char = match item.entry_type {
                        vykar_core::snapshot::item::ItemType::Directory => "d",
                        vykar_core::snapshot::item::ItemType::RegularFile => "-",
                        vykar_core::snapshot::item::ItemType::Symlink => "l",
                    };
                    let mtime = format_mtime_in(item.mtime, &Local);
                    println!(
                        "{}{:04o} {:>10} {} {}",
                        type_char,
                        item.mode & 0o7777,
                        format_bytes(item.size),
                        mtime,
                        item.path,
                    );
                }
            } else {
                for item in &items {
                    println!("{}", item.path);
                }
            }
            Ok(())
        }
        SnapshotCommand::Delete {
            snapshots, dry_run, ..
        } => super::delete::run_delete(snapshots, *dry_run, cancel, passphrase),
        SnapshotCommand::Diff {
            snapshot_a,
            snapshot_b,
            ..
        } => run_snapshot_diff(snapshot_a, snapshot_b, cancel, passphrase),
        SnapshotCommand::Find {
            path,
            source,
            last,
            name,
            iname,
            entry_type,
            since,
            larger,
            smaller,
            ..
        } => run_snapshot_find(
            path, source, last, name, iname, entry_type, since, larger, smaller, cancel, passphrase,
        ),
        SnapshotCommand::Info { snapshot, .. } => {
            let repo = passphrase.open::<CliError>(OpenOptions::new(), cancel)?;
            let name = repo.manifest().resolve_snapshot(snapshot)?.name.clone();
            let meta = commands::list::load_snapshot_meta(&repo, &name)?;
            drop(repo);

            let theme = CliTableTheme::detect();

            // Group 1: snapshot metadata
            let mut t1 = theme.new_kv_table();
            add_kv_row(&mut t1, theme, "Name", &meta.name);
            add_kv_row(&mut t1, theme, "Hostname", &meta.hostname);
            add_kv_row(&mut t1, theme, "Username", &meta.username);
            add_kv_row(
                &mut t1,
                theme,
                "Start time",
                meta.time.with_timezone(&Local).format("%Y-%m-%d %H:%M:%S"),
            );
            add_kv_row(
                &mut t1,
                theme,
                "End time",
                meta.time_end
                    .with_timezone(&Local)
                    .format("%Y-%m-%d %H:%M:%S"),
            );
            let duration = meta.time_end.signed_duration_since(meta.time);
            add_kv_row(
                &mut t1,
                theme,
                "Duration",
                format_duration_seconds(duration.num_seconds()),
            );
            let effective_label =
                SnapshotRowView::effective_label_parts(&meta.source_label, &meta.label);
            add_kv_row(&mut t1, theme, "Label", effective_label);
            add_kv_row(&mut t1, theme, "Source paths", meta.source_paths.join(", "));
            if !meta.comment.is_empty() {
                add_kv_row(&mut t1, theme, "Comment", &meta.comment);
            }
            println!("{t1}");
            println!();

            // Group 2: statistics
            let mut t2 = theme.new_kv_table();
            add_kv_row(&mut t2, theme, "Files", meta.stats.nfiles);
            add_kv_row(
                &mut t2,
                theme,
                "Original size",
                format_bytes(meta.stats.original_size),
            );
            add_kv_row(
                &mut t2,
                theme,
                "Compressed",
                format_bytes(meta.stats.compressed_size),
            );
            add_kv_row(
                &mut t2,
                theme,
                "Deduplicated",
                format_bytes(meta.stats.deduplicated_size),
            );
            println!("{t2}");
            Ok(())
        }
    }
}

fn run_snapshot_diff(
    snapshot_a: &str,
    snapshot_b: &str,
    cancel: &CancelToken,
    passphrase: &mut RepoPassphrase<'_>,
) -> CliResult<()> {
    let mut repo = passphrase.open::<CliError>(OpenOptions::new(), cancel)?;
    let diff = commands::diff::run_on_repo(&mut repo, snapshot_a, snapshot_b, cancel)?;
    drop(repo);

    if diff.entries.is_empty() {
        println!("No file changes found.");
        return Ok(());
    }

    let theme = CliTableTheme::detect();
    let mut table = theme.new_data_table(&["Change", "Path", "Old Size", "New Size", "Delta"]);
    for col_idx in [2, 3, 4] {
        let col = table.column_mut(col_idx).expect("size column");
        col.set_cell_alignment(CellAlignment::Right);
    }

    for entry in &diff.entries {
        let change = match entry.change {
            commands::diff::DiffChangeKind::Added => "Added",
            commands::diff::DiffChangeKind::Removed => "Removed",
            commands::diff::DiffChangeKind::Modified => "Modified",
        };
        table.add_row(vec![
            Cell::new(change),
            Cell::new(&entry.path),
            Cell::new(format_optional_size(entry.old_size)),
            Cell::new(format_optional_size(entry.new_size)),
            Cell::new(format_size_delta(entry.size_delta)),
        ]);
    }

    println!("{table}");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_snapshot_find(
    path: &Option<String>,
    source: &Option<String>,
    last: &Option<u64>,
    name: &Option<String>,
    iname: &Option<String>,
    entry_type: &Option<String>,
    since: &Option<String>,
    larger: &Option<String>,
    smaller: &Option<String>,
    cancel: &CancelToken,
    passphrase: &mut RepoPassphrase<'_>,
) -> CliResult<()> {
    use commands::find::{FileStatus, FindFilter, FindScope};
    use vykar_core::snapshot::item::ItemType;

    let scope = FindScope {
        source_label: source.clone(),
        last_n: last.map(|n| n as usize),
    };

    let path_prefix = path.as_deref().map(normalize_path_filter);

    let item_type: Option<ItemType> = entry_type
        .as_deref()
        .map(|t| match t {
            "f" => Ok(ItemType::RegularFile),
            "d" => Ok(ItemType::Directory),
            "l" => Ok(ItemType::Symlink),
            _ => Err(CliError::from(format!(
                "unknown --type '{t}': use f, d, or l"
            ))),
        })
        .transpose()?;

    let since_dt = since
        .as_deref()
        .map(|s| -> CliResult<_> {
            if !s.trim().ends_with(|c: char| c.is_ascii_alphabetic()) {
                return Err(CliError::from(format!(
                    "--since requires a unit suffix (h, d, w, m, y), got '{s}'"
                )));
            }
            let dur = vykar_core::prune::parse_timespan(s)?;
            if dur <= chrono::Duration::zero() {
                return Err(CliError::from(format!(
                    "--since duration must be positive (got '{s}')"
                )));
            }
            Ok(chrono::Utc::now() - dur)
        })
        .transpose()?;

    let larger_than = larger.as_deref().map(parse_size).transpose()?;

    let smaller_than = smaller.as_deref().map(parse_size).transpose()?;

    let filter = FindFilter::build(
        path_prefix,
        name.as_deref(),
        iname.as_deref(),
        item_type,
        since_dt,
        larger_than,
        smaller_than,
    )?;

    let mut repo = passphrase.open::<CliError>(OpenOptions::new(), cancel)?;
    let timelines = commands::find::run_on_repo(&mut repo, &scope, &filter, cancel)?;
    drop(repo);

    if timelines.is_empty() {
        println!("No matching files found.");
        return Ok(());
    }

    for timeline in &timelines {
        println!("{}", timeline.path);
        println!("  {:<12} {:<20} {:>10}  Status", "Snapshot", "Date", "Size");
        for ah in &timeline.hits {
            let date = ah
                .hit
                .snapshot_time
                .with_timezone(&Local)
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let size = format_bytes(ah.hit.size);
            let status = match ah.status {
                FileStatus::Added => "added",
                FileStatus::Modified => "modified",
                FileStatus::Unchanged => "unchanged",
            };
            println!(
                "  {:<12} {:<20} {:>10}  {}",
                ah.hit.snapshot_name, date, size, status
            );
        }
        println!();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_mtime_nanos_floors_pre_epoch() {
        assert_eq!(split_mtime_nanos(-500_000_000), (-1, 500_000_000));
        assert_eq!(split_mtime_nanos(-1_000_000_000), (-1, 0));
        assert_eq!(split_mtime_nanos(-1), (-1, 999_999_999));
        assert_eq!(split_mtime_nanos(1_500_000_000), (1, 500_000_000));
        assert_eq!(split_mtime_nanos(0), (0, 0));
    }

    #[test]
    fn format_mtime_shows_pre_epoch_subsecond_times() {
        // The old truncating split turned this into "-".
        assert_eq!(
            format_mtime_in(-500_000_000, &chrono::Utc),
            "1969-12-31 23:59:59"
        );
        assert_eq!(
            format_mtime_in(1_700_000_000_500_000_000, &chrono::Utc),
            "2023-11-14 22:13:20"
        );
        // Saturated values from out-of-range filesystem timestamps display.
        assert_eq!(
            format_mtime_in(i64::MIN, &chrono::Utc),
            "1677-09-21 00:12:43"
        );
        assert_eq!(
            format_mtime_in(i64::MAX, &chrono::Utc),
            "2262-04-11 23:47:16"
        );
    }
}
