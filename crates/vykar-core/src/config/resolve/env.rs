use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Parse `.env` files into a variable overlay map. Does not modify the
/// process environment — the returned map is passed to `expand_env_placeholders`
/// which checks it before falling back to `std::env::var`.
///
/// Supported `.env` format:
/// - `KEY=VALUE`
/// - `export KEY=VALUE`
/// - `KEY="VALUE"` or `KEY='VALUE'` (quotes stripped)
/// - Blank lines and `#` comment lines are skipped
///
/// Paths are resolved relative to the config file's parent directory.
pub(super) fn parse_env_files(
    config_path: &Path,
    env_paths: &[PathBuf],
) -> vykar_types::error::Result<HashMap<String, String>> {
    let mut vars = HashMap::new();

    for env_path in env_paths {
        let contents = std::fs::read_to_string(env_path).map_err(|e| {
            vykar_types::error::VykarError::Config(format!(
                "cannot read env_file '{}' (referenced in '{}'): {e}",
                env_path.display(),
                config_path.display()
            ))
        })?;

        for (line_no, line) in contents.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            // Strip optional `export ` prefix.
            let line = line.trim_prefix("export ");

            let Some(eq_pos) = line.find('=') else {
                return Err(vykar_types::error::VykarError::Config(format!(
                    "invalid env_file '{}': missing '=' on line {}",
                    env_path.display(),
                    line_no + 1
                )));
            };

            let key = line[..eq_pos].trim();
            if key.is_empty() || !is_valid_env_var_name(key) {
                return Err(vykar_types::error::VykarError::Config(format!(
                    "invalid env_file '{}': invalid variable name '{}' on line {}",
                    env_path.display(),
                    key,
                    line_no + 1
                )));
            }

            let mut value = line[eq_pos + 1..].trim();

            // Strip matched quotes.
            if value.len() >= 2
                && ((value.starts_with('"') && value.ends_with('"'))
                    || (value.starts_with('\'') && value.ends_with('\'')))
            {
                value = &value[1..value.len() - 1];
            }

            vars.insert(key.to_string(), value.to_string());
        }
    }

    Ok(vars)
}

/// The result of expanding the placeholders of one value.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Expanded {
    /// The value with every placeholder replaced.
    pub(super) text: String,
    /// The variable names the value referenced, each once, in order of appearance.
    pub(super) vars: Vec<String>,
}

/// Whether `value` goes through environment expansion when the config is
/// loaded: it contains `${`. A malformed placeholder counts too (the load
/// reports it), so a caller never treats such a value as literal text.
pub fn contains_placeholder(value: &str) -> bool {
    value.contains("${")
}

/// Expand ${VAR} and ${VAR:-default} placeholders in one parsed value.
/// Variables are looked up first in overlay (from env_file), then in
/// std::env. The result is never parsed as YAML. Errors carry no location;
/// the caller adds the key path and the YAML deserializer the line and column.
pub(super) fn expand_env_placeholders(
    value: &str,
    overlay: &HashMap<String, String>,
) -> Result<Expanded, String> {
    let mut text = String::with_capacity(value.len());
    let mut vars: Vec<String> = Vec::new();
    let mut cursor = 0usize;

    while let Some(offset) = value[cursor..].find("${") {
        let start = cursor + offset;
        text.push_str(&value[cursor..start]);

        let token_start = start + 2;
        let Some(token_end_rel) = value[token_start..].find('}') else {
            return Err("unterminated environment placeholder".to_string());
        };
        let token_end = token_start + token_end_rel;
        let token = &value[token_start..token_end];
        let (name, replacement) = resolve_env_token(token, overlay)?;
        if !vars.iter().any(|v| v == name) {
            vars.push(name.to_string());
        }
        text.push_str(&replacement);
        cursor = token_end + 1;
    }

    text.push_str(&value[cursor..]);
    Ok(Expanded { text, vars })
}

/// The variable name and replacement text for one placeholder body.
fn resolve_env_token<'t>(
    token: &'t str,
    overlay: &HashMap<String, String>,
) -> Result<(&'t str, String), String> {
    if token.is_empty() {
        return Err("empty environment placeholder".to_string());
    }

    if let Some(split_at) = token.find(":-") {
        let name = &token[..split_at];
        let default = &token[split_at + 2..];
        if !is_valid_env_var_name(name) {
            return Err(format!("invalid environment variable name '{name}'"));
        }
        return match lookup_var(name, overlay) {
            Ok(value) if !value.is_empty() => Ok((name, value)),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok((name, default.to_string())),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(format!("environment variable '{name}' is not valid UTF-8"))
            }
        };
    }

    if !is_valid_env_var_name(token) {
        return Err(format!("invalid environment placeholder '{token}'"));
    }

    match lookup_var(token, overlay) {
        Ok(value) => Ok((token, value)),
        Err(std::env::VarError::NotPresent) => {
            Err(format!("environment variable '{token}' is not set"))
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("environment variable '{token}' is not valid UTF-8"))
        }
    }
}

/// Look up a variable name: check the overlay first, then the process environment.
fn lookup_var(name: &str, overlay: &HashMap<String, String>) -> Result<String, std::env::VarError> {
    if let Some(val) = overlay.get(name) {
        return Ok(val.clone());
    }
    std::env::var(name)
}

fn is_valid_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first == '_' || first.is_ascii_alphabetic()) {
        return false;
    }
    chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests;
