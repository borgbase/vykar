use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::super::hooks::HooksConfig;
use super::super::sources::{SourceEntry, normalize_sources};
use super::super::types::*;
use super::super::util::expand_tilde;
use super::document::{ConfigDocument, EnvFilePre};
use super::env::parse_env_files;
use super::env_de::from_str_expanding;

/// A fully resolved repository with its merged config.
#[derive(Debug, Clone)]
pub struct ResolvedRepo {
    pub label: Option<String>,
    pub config: VykarConfig,
    pub global_hooks: HooksConfig,
    pub repo_hooks: HooksConfig,
    pub sources: Vec<SourceEntry>,
}

impl ResolvedRepo {
    /// The repository's display name: its configured label, or the URL when it
    /// has none. This is also the selector `-R/--repo` and the GUI's
    /// `RunBackupRepos` match against, so name and selector cannot drift.
    #[must_use]
    pub fn label_or_url(&self) -> &str {
        self.label.as_deref().unwrap_or(&self.config.repository.url)
    }
}

/// Load and resolve a config file into one `ResolvedRepo` per repository entry.
pub fn load_and_resolve(path: &Path) -> vykar_types::error::Result<Vec<ResolvedRepo>> {
    let contents = std::fs::read_to_string(path).map_err(|e| {
        vykar_types::error::VykarError::Config(format!("cannot read '{}': {e}", path.display()))
    })?;

    // Pre-parse the raw text for env_file paths; placeholders are expanded
    // later, per value, while the document is deserialized.
    let pre: EnvFilePre = crate::config::yaml::from_str(&contents).map_err(|e| {
        vykar_types::error::VykarError::Config(format!("invalid config '{}': {e}", path.display()))
    })?;

    // Parse env files into an overlay map (does not mutate process env).
    let base_dir = path.parent().unwrap_or(Path::new("."));
    let env_paths: Vec<PathBuf> = pre
        .env_file
        .iter()
        .map(|s| base_dir.join(expand_tilde(s)))
        .collect();
    let env_overlay = parse_env_files(path, &env_paths)?;

    // Placeholders are expanded per value while the document is
    // deserialized; the text itself is never rewritten.
    let raw: ConfigDocument = from_str_expanding(&contents, &env_overlay).map_err(|e| {
        let text = e.to_string();
        let named = if text.contains(PLAINTEXT_MODE_REFUSAL) {
            unencrypted_repositories(&contents, &env_overlay)
        } else {
            String::new()
        };
        vykar_types::error::VykarError::Config(format!(
            "invalid config '{}': {named}{text}",
            path.display()
        ))
    })?;

    resolve_document(raw)
}

/// `"repository 'x': "` for the repositories whose own `encryption.mode`
/// is `none`, by label or url, read leniently from `yaml`, with placeholders
/// expanded, naming the
/// top-level section too when it says `none` as well; empty when no
/// repository entry does (only the top-level mode says it) or the file
/// cannot be read that way.
fn unencrypted_repositories(yaml: &str, overlay: &HashMap<String, String>) -> String {
    #[derive(serde::Deserialize)]
    struct Probe {
        #[serde(default)]
        encryption: Option<ProbeEncryption>,
        #[serde(default)]
        repositories: Vec<ProbeRepo>,
    }
    #[derive(serde::Deserialize)]
    struct ProbeRepo {
        #[serde(default)]
        url: Option<String>,
        #[serde(default)]
        label: Option<String>,
        #[serde(default)]
        encryption: Option<ProbeEncryption>,
    }
    #[derive(serde::Deserialize)]
    struct ProbeEncryption {
        #[serde(default)]
        mode: Option<String>,
    }

    let Ok(probe) = from_str_expanding::<Probe>(yaml, overlay) else {
        return String::new();
    };
    let says_none = |e: &Option<ProbeEncryption>| {
        e.as_ref()
            .is_some_and(|e| e.mode.as_deref() == Some("none"))
    };
    let top = if says_none(&probe.encryption) {
        "the top-level encryption section and "
    } else {
        ""
    };
    let names: Vec<String> = probe
        .repositories
        .into_iter()
        .filter(|r| says_none(&r.encryption))
        .filter_map(|r| r.label.or(r.url))
        .map(|name| format!("'{name}'"))
        .collect();
    match names.as_slice() {
        [] => String::new(),
        [one] => format!("{top}repository {one}: "),
        _ => format!("{top}repositories {}: ", names.join(", ")),
    }
}

pub(super) fn resolve_document(
    mut raw: ConfigDocument,
) -> vykar_types::error::Result<Vec<ResolvedRepo>> {
    if raw.repositories.is_empty() {
        return Ok(Vec::new());
    }

    // Check for duplicate repo labels
    let mut seen = std::collections::HashSet::new();
    for label in raw.repositories.iter().filter_map(|e| e.label.as_deref()) {
        if !seen.insert(label) {
            return Err(vykar_types::error::VykarError::Config(format!(
                "duplicate repository label: '{label}'"
            )));
        }
    }

    // A url that is empty after expansion (an empty variable, or an empty
    // default) is refused here, by repository, instead of at the first open.
    for (i, entry) in raw.repositories.iter().enumerate() {
        if entry.url.trim().is_empty() {
            let which = entry
                .label
                .as_deref()
                .map_or_else(|| format!("#{}", i + 1), |l| format!("'{l}'"));
            return Err(vykar_types::error::VykarError::Config(format!(
                "repository {which}: url is empty"
            )));
        }
    }

    // Repositories are addressed by label, or by URL when unlabeled — `--repo`,
    // the GUI selector, the daemon's per-repo schedule rows. Two entries that
    // resolve to the same name are indistinguishable to all of them, so reject
    // the collision here. Two *labeled* entries may still share a URL: their
    // labels tell them apart.
    let mut seen_names = std::collections::HashSet::new();
    for entry in &raw.repositories {
        let name = entry
            .label
            .clone()
            .unwrap_or_else(|| expand_tilde(&entry.url));
        if !seen_names.insert(name.clone()) {
            return Err(vykar_types::error::VykarError::Config(format!(
                "duplicate repository name: '{name}' — repositories are identified by their \
                 label, or by their url when unlabeled; give each a distinct 'label'"
            )));
        }
    }

    // Validate global hooks, schedule, retention, chunker and compression params
    raw.hooks.validate()?;
    raw.schedule.validate()?;
    raw.limits.validate()?;
    raw.chunker.validate()?;
    raw.compact.validate();
    raw.check.validate()?;
    raw.retention.validate(None)?;
    raw.compression.validate(None)?;

    // Validate per-repo hooks, limits, retention, compression and schedule
    for entry in &raw.repositories {
        if let Some(ref h) = entry.hooks {
            h.validate()?;
        }
        if let Some(ref limits) = entry.limits {
            limits.validate()?;
        }
        if let Some(ref r) = entry.retention {
            let name = entry.label.as_deref().unwrap_or(&entry.url);
            r.validate(Some(&format!("repository '{name}'")))?;
        }
        if let Some(ref c) = entry.compression {
            let name = entry.label.as_deref().unwrap_or(&entry.url);
            c.validate(Some(&format!("repository '{name}'")))?;
        }
        if let Some(ref s) = entry.schedule {
            s.validate()?;
            // A per-repo override replaces the global stanza wholesale, and
            // `enabled` defaults to false — so `schedule: {every: 1h}` on a repo
            // would silently disable it. The global stanza may legitimately
            // carry a cadence while disabled (pre-configured, daemon off), so
            // this check is per-repo only.
            if !s.enabled && (s.every.is_some() || s.cron.is_some() || s.on_startup) {
                return Err(vykar_types::error::VykarError::Config(format!(
                    "repository '{}': schedule sets a cadence but 'enabled' is false; \
                     set `enabled: true` or remove the override",
                    entry.label.as_deref().unwrap_or(&entry.url)
                )));
            }
        }
        // Warned here, on config load, rather than on every backend open:
        // the daemon opens a backend each minute to poll for changes.
        let url = entry.url.to_ascii_lowercase();
        if entry.allow_insecure_http
            && (url.starts_with("http://") || url.starts_with("s3+http://"))
        {
            tracing::warn!(
                repo = entry.label.as_deref().unwrap_or(&entry.url),
                "repository uses plaintext HTTP; allow_insecure_http=true enables this unsafe mode"
            );
        }
    }

    // Normalize sources
    let all_sources: Vec<SourceEntry> = normalize_sources(
        raw.sources,
        &raw.exclude_if_present,
        raw.one_file_system,
        raw.git_ignore,
        raw.xattrs.enabled,
    )?;

    // Validate source hooks and retention, and check for duplicate labels
    let mut source_labels = std::collections::HashSet::new();
    for src in &all_sources {
        src.hooks.validate(&src.label)?;
        if let Some(ref r) = src.retention {
            r.validate(Some(&format!("source '{}'", src.label)))?;
        }
        if !source_labels.insert(&src.label) {
            return Err(vykar_types::error::VykarError::Config(format!(
                "duplicate source label: '{}'",
                src.label
            )));
        }
    }

    // Validate that source `repos` references exist
    let repo_labels: std::collections::HashSet<&str> = raw
        .repositories
        .iter()
        .filter_map(|e| e.label.as_deref())
        .collect();
    for src in &all_sources {
        for repo_ref in &src.repos {
            if !repo_labels.contains(repo_ref.as_str()) {
                return Err(vykar_types::error::VykarError::Config(format!(
                    "source '{}' references unknown repository '{repo_ref}'",
                    src.label
                )));
            }
        }
    }

    let repos = raw
        .repositories
        .into_iter()
        .map(|entry| {
            let entry_label = entry.label.clone();
            let repo_hooks = entry.hooks.clone().unwrap_or_default();

            // Filter sources for this repo: include sources whose `repos` is empty
            // (meaning all repos) or whose `repos` list contains this repo's label.
            let sources_for_repo: Vec<SourceEntry> = all_sources
                .iter()
                .filter(|src| {
                    src.repos.is_empty()
                        || entry_label
                            .as_deref()
                            .is_some_and(|l| src.repos.iter().any(|r| r == l))
                })
                .map(|src| {
                    // Merge exclude patterns: global + per-source
                    let mut merged_exclude = raw.exclude_patterns.clone();
                    merged_exclude.extend(src.exclude.clone());
                    SourceEntry {
                        paths: src.paths.clone(),
                        label: src.label.clone(),
                        exclude: merged_exclude,
                        exclude_if_present: src.exclude_if_present.clone(),
                        one_file_system: src.one_file_system,
                        git_ignore: src.git_ignore,
                        xattrs_enabled: src.xattrs_enabled,
                        hooks: src.hooks.clone(),
                        retention: src.retention.clone(),
                        repos: src.repos.clone(),
                        command_dumps: src.command_dumps.clone(),
                    }
                })
                .collect();

            ResolvedRepo {
                label: entry_label,
                config: VykarConfig {
                    repository: entry.to_repo_config(),
                    encryption: entry.encryption.unwrap_or_else(|| raw.encryption.clone()),
                    exclude_patterns: raw.exclude_patterns.clone(),
                    exclude_if_present: raw.exclude_if_present.clone(),
                    one_file_system: raw.one_file_system,
                    git_ignore: raw.git_ignore,
                    chunker: raw.chunker.clone(),
                    compression: entry.compression.unwrap_or_else(|| raw.compression.clone()),
                    retention: entry.retention.unwrap_or_else(|| raw.retention.clone()),
                    xattrs: raw.xattrs.clone(),
                    schedule: entry.schedule.unwrap_or_else(|| raw.schedule.clone()),
                    limits: entry.limits.unwrap_or_else(|| raw.limits.clone()),
                    compact: raw.compact.clone(),
                    check: raw.check.clone(),
                    cache_dir: raw
                        .cache_dir
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(expand_tilde),
                    trust_repo: false,
                    hostname_override: raw
                        .hostname
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from),
                },
                global_hooks: raw.hooks.clone(),
                repo_hooks,
                sources: sources_for_repo,
            }
        })
        .collect();

    Ok(repos)
}

/// Select a repository by label or URL from a list of resolved repos.
pub fn select_repo<'a>(repos: &'a [ResolvedRepo], selector: &str) -> Option<&'a ResolvedRepo> {
    // Try label match first
    repos
        .iter()
        .find(|r| r.label.as_deref() == Some(selector))
        .or_else(|| {
            // Fall back to URL match
            repos.iter().find(|r| r.config.repository.url == selector)
        })
}

/// Select sources by label from a list of source entries.
///
/// Returns an error with available source labels if any selector doesn't match.
pub fn select_sources<'a>(
    sources: &'a [SourceEntry],
    selectors: &[String],
) -> std::result::Result<Vec<&'a SourceEntry>, String> {
    let mut result = Vec::new();
    for sel in selectors {
        match sources.iter().find(|s| s.label == *sel) {
            Some(s) => result.push(s),
            None => {
                let available: Vec<&str> = sources.iter().map(|s| s.label.as_str()).collect();
                return Err(format!(
                    "no source matching '{sel}'\nAvailable sources: {}",
                    available.join(", ")
                ));
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod merge_behavior_tests;

#[cfg(test)]
mod source_shape_tests;
