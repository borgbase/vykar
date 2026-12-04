/// Returns a minimal YAML config template suitable for bootstrapping.
pub fn minimal_config_template() -> &'static str {
    r#"# vykar configuration file
# Minimal required configuration.
# Full reference: https://vykar.borgbase.com/configuration

# repositories:
#   - url: /path/to/repo

# sources:
#   - /path/to/source

# Windows paths: use single quotes or no quotes (double quotes break on backslashes)
#   - 'C:\Users\me\Documents'

# --- Common optional settings (uncomment as needed) ---

# encryption:
#   passphrase: "secret"
#
# retention:
#   keep_daily: 7
#   keep_weekly: 4
#
# compression:
#   algorithm: zstd
#   zstd_level: 3
#
# exclude_patterns:                  # Gitignore-style, relative to each source dir
#   - "*.tmp"
#   - ".cache/**"
#   - "/Downloads"                   # Leading / anchors to source root, not filesystem root
#   # NOTE: absolute paths like "/Users/jane/Movies/TV" do NOT work
#
# schedule:                          # A repository entry may override this
#   enabled: true                    # wholesale with its own `schedule:` block
#   every: "24h"
#
# check:                             # Integrity check during a full `vykar` cycle,
#   max_percent: 10                  # `vykar daemon`, or a GUI backup run.
#   full_every: "60d"                # Sample 10% each cycle; 100% check every 60 days.
"#
}

#[cfg(test)]
mod tests {
    use super::super::document::ConfigDocument;
    use super::super::resolution::resolve_document;
    use super::*;

    #[test]
    fn test_minimal_template_is_valid_yaml() {
        let template = minimal_config_template();
        // Template is valid YAML (everything uncommented is still parseable).
        let parsed: Result<ConfigDocument, _> = crate::config::yaml::from_str(template);
        assert!(
            parsed.is_ok(),
            "template should parse as valid YAML: {:?}",
            parsed.err()
        );
        // With repositories commented out, resolve_document should return an empty vec.
        let raw = parsed.unwrap();
        let result = resolve_document(raw).unwrap();
        assert!(result.is_empty(), "expected empty vec for template config");
    }

    /// Uncommenting a section header but not its children leaves a YAML null.
    /// Existing configs rely on that meaning "use the defaults", and serde-saphyr
    /// 2.x rejects it, so this guards any future bump.
    #[test]
    fn test_blank_sections_parse_as_defaults() {
        let yaml = "\
repositories:
  # - url: /path/to/repo
sources:
  # - /path/to/source
encryption:
  # passphrase: secret
retention:
  # keep_daily: 7
compression:
schedule:
limits:
compact:
check:
hooks:
xattrs:
";
        let parsed: Result<ConfigDocument, _> = crate::config::yaml::from_str(yaml);
        assert!(parsed.is_ok(), "blank sections: {:?}", parsed.err());
        assert!(resolve_document(parsed.unwrap()).unwrap().is_empty());
    }
}
