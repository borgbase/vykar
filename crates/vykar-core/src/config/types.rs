use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::chunker::ChunkerParams;

use super::defaults::*;
use super::deserialize::*;
use super::limits::ResourceLimitsConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VykarConfig {
    pub repository: RepositoryConfig,
    #[serde(default)]
    pub encryption: EncryptionConfig,
    #[serde(default)]
    pub exclude_patterns: Vec<String>,
    #[serde(default)]
    pub exclude_if_present: Vec<String>,
    #[serde(default = "default_one_file_system")]
    pub one_file_system: bool,
    #[serde(default)]
    pub git_ignore: bool,
    #[serde(default)]
    pub chunker: ChunkerConfig,
    #[serde(default)]
    pub compression: CompressionConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
    #[serde(default)]
    pub xattrs: XattrsConfig,
    #[serde(default)]
    pub schedule: ScheduleConfig,
    #[serde(default)]
    pub limits: ResourceLimitsConfig,
    #[serde(default)]
    pub compact: CompactConfig,
    #[serde(default)]
    pub check: CheckConfig,
    /// Root directory for all local caches and pack temp files.
    /// Default: platform cache dir + "vykar" (e.g. ~/.cache/vykar/).
    #[serde(default)]
    pub cache_dir: Option<String>,
    /// Runtime-only: accept a changed repository identity and re-pin.
    #[serde(skip)]
    pub trust_repo: bool,
    /// Override hostname in snapshot metadata. Runtime-only.
    #[serde(skip)]
    pub hostname_override: Option<String>,
}

impl Default for VykarConfig {
    /// The config an empty YAML document would deserialize to (bar the
    /// mandatory `repository.url`). Not derived, for the same reason
    /// [`RepositoryConfig`]'s impl is not.
    fn default() -> Self {
        Self {
            repository: RepositoryConfig::default(),
            encryption: EncryptionConfig::default(),
            exclude_patterns: Vec::new(),
            exclude_if_present: Vec::new(),
            one_file_system: default_one_file_system(),
            git_ignore: false,
            chunker: ChunkerConfig::default(),
            compression: CompressionConfig::default(),
            retention: RetentionConfig::default(),
            xattrs: XattrsConfig::default(),
            schedule: ScheduleConfig::default(),
            limits: ResourceLimitsConfig::default(),
            compact: CompactConfig::default(),
            check: CheckConfig::default(),
            cache_dir: None,
            trust_repo: false,
            hostname_override: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    /// Keep all snapshots within this time interval (e.g. "2d", "48h", "1w")
    #[serde(default, deserialize_with = "deserialize_optional_duration_string")]
    pub keep_within: Option<String>,
    /// Keep the N most recent snapshots
    pub keep_last: Option<usize>,
    pub keep_hourly: Option<usize>,
    pub keep_daily: Option<usize>,
    pub keep_weekly: Option<usize>,
    pub keep_monthly: Option<usize>,
    pub keep_yearly: Option<usize>,
}

impl RetentionConfig {
    /// Returns true if at least one keep_* option is set.
    pub fn has_any_rule(&self) -> bool {
        self.keep_within.is_some()
            || self.keep_last.is_some()
            || self.keep_hourly.is_some()
            || self.keep_daily.is_some()
            || self.keep_weekly.is_some()
            || self.keep_monthly.is_some()
            || self.keep_yearly.is_some()
    }

    /// Check `keep_within` with the grammar prune applies it with
    /// ([`crate::prune::parse_timespan`]: `m` = months, `w`/`y` allowed, a
    /// plain number = days), and refuse a negative span. `scope` names the
    /// owner for the message (`"repository 'nas'"`, `"source 'docs'"`);
    /// `None` for the top-level section.
    pub fn validate(&self, scope: Option<&str>) -> vykar_types::error::Result<()> {
        use vykar_types::error::VykarError;

        let Some(ref raw) = self.keep_within else {
            return Ok(());
        };
        let prefix = scope.map_or_else(String::new, |s| format!("{s}: "));
        let span = crate::prune::parse_timespan(raw).map_err(|_| {
            VykarError::Config(format!(
                "{prefix}retention.keep_within: invalid duration '{raw}' \
                 (use h/d/w/m/y; a plain number means days)"
            ))
        })?;
        if span < chrono::Duration::zero() {
            return Err(VykarError::Config(format!(
                "{prefix}retention.keep_within: '{raw}' is negative"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct XattrsConfig {
    #[serde(default = "default_xattrs_enabled")]
    pub enabled: bool,
}

impl Default for XattrsConfig {
    fn default() -> Self {
        Self {
            enabled: default_xattrs_enabled(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, deserialize_with = "deserialize_optional_duration_string")]
    pub every: Option<String>,
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default)]
    pub on_startup: bool,
    #[serde(default)]
    pub jitter_seconds: u64,
    /// Deprecated: accepted but ignored. Interactive passphrase prompts are
    /// never timed out. Retained so existing configs keep deserializing under
    /// `deny_unknown_fields`.
    #[serde(default = "default_passphrase_prompt_timeout_seconds")]
    pub passphrase_prompt_timeout_seconds: u64,
}

impl Default for ScheduleConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            every: None,
            cron: None,
            on_startup: false,
            jitter_seconds: 0,
            passphrase_prompt_timeout_seconds: default_passphrase_prompt_timeout_seconds(),
        }
    }
}

impl ScheduleConfig {
    pub fn every_duration(&self) -> vykar_types::error::Result<Duration> {
        let raw = self.every.as_deref().unwrap_or("24h");
        super::defaults::parse_interval(raw)
    }

    pub fn is_cron(&self) -> bool {
        self.cron.is_some()
    }

    pub fn validate(&self) -> vykar_types::error::Result<()> {
        use vykar_types::error::VykarError;

        if self.every.is_some() && self.cron.is_some() {
            return Err(VykarError::Config(
                "schedule: 'every' and 'cron' are mutually exclusive".into(),
            ));
        }

        if let Some(ref raw) = self.every {
            super::defaults::parse_interval(raw).map_err(|_| {
                VykarError::Config(format!(
                    "schedule.every: invalid duration '{raw}' (use s/m/h/d)"
                ))
            })?;
        }

        if let Some(ref expr) = self.cron {
            parse_cron(expr).map_err(|e| {
                VykarError::Config(format!("schedule.cron: invalid expression '{expr}': {e}"))
            })?;
            // Reject 6-field (with seconds) and 7-field expressions
            let field_count = expr.split_whitespace().count();
            if field_count != 5 {
                return Err(VykarError::Config(format!(
                    "schedule.cron: expected 5 fields (minute hour dom month dow), got {field_count}"
                )));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepositoryConfig {
    /// Repository URL: bare path, `file://`, `s3://`, `s3+http://`, `sftp://`, or `http(s)://`.
    pub url: String,
    /// S3 region (default: us-east-1).
    pub region: Option<String>,
    /// S3 access key ID.
    pub access_key_id: Option<String>,
    /// S3 secret access key.
    pub secret_access_key: Option<String>,
    /// Path to SSH private key for SFTP backend.
    pub sftp_key: Option<String>,
    /// Path to the SSH agent socket for SFTP (default: `SSH_AUTH_SOCK`).
    pub sftp_agent: Option<String>,
    /// Path to OpenSSH known_hosts file for SFTP host key verification.
    pub sftp_known_hosts: Option<String>,
    /// Per-request SFTP timeout in seconds (default: 30).
    pub sftp_timeout: Option<u64>,
    /// Bearer token for server backend authentication.
    pub access_token: Option<String>,
    /// Allow plaintext HTTP transport for remote endpoints (unsafe; defaults to false).
    #[serde(default = "default_allow_insecure_http")]
    pub allow_insecure_http: bool,
    #[serde(default = "default_min_pack_size")]
    pub min_pack_size: u32,
    #[serde(default = "default_max_pack_size")]
    pub max_pack_size: u32,
    /// Retry settings for remote backends (S3, SFTP, REST).
    #[serde(default)]
    pub retry: RetryConfig,
    /// Use soft-delete for S3 Object Lock compatibility.
    ///
    /// When enabled, `delete()` overwrites the object with a zero-byte tombstone
    /// instead of issuing a real DELETE. Combined with S3 Object Lock, this
    /// preserves previous versions for the configured retention period.
    #[serde(default)]
    pub s3_soft_delete: bool,
    /// Put-if-absent on S3: `auto` (hosts of a tested or documented service,
    /// today AWS, after a check), `on` (assert the service supports it; still
    /// checked; refused on a known-bad service), `off`. See backends.md.
    #[serde(default)]
    pub s3_conditional_writes: S3ConditionalWrites,
}

impl RepositoryConfig {
    /// The transport settings a storage backend is built from, with its
    /// connection pool sized to `connections` (SFTP pool size and the
    /// parallelism of every storage operation).
    ///
    /// `self` is destructured exhaustively (no `..` rest pattern), so a field
    /// added to `RepositoryConfig` fails to compile here instead of being
    /// dropped silently on the way to the backend.
    ///
    /// Its cancel token is never cancelled; a caller that has a token attaches
    /// it with [`vykar_storage::StorageConfig::with_cancel`].
    pub fn storage_config(&self, connections: usize) -> vykar_storage::StorageConfig {
        let RepositoryConfig {
            url,
            region,
            access_key_id,
            secret_access_key,
            sftp_key,
            sftp_agent,
            sftp_known_hosts,
            sftp_timeout,
            access_token,
            allow_insecure_http,
            // Pack sizing is a repository-format concern, not a transport one.
            min_pack_size: _,
            max_pack_size: _,
            retry,
            s3_soft_delete,
            s3_conditional_writes,
        } = self;

        vykar_storage::StorageConfig {
            url: url.clone(),
            region: region.clone(),
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            sftp_key: sftp_key.clone(),
            sftp_agent: sftp_agent.clone(),
            sftp_known_hosts: sftp_known_hosts.clone(),
            max_connections: Some(connections),
            sftp_timeout: *sftp_timeout,
            access_token: access_token.clone(),
            allow_insecure_http: *allow_insecure_http,
            retry: *retry,
            s3_soft_delete: *s3_soft_delete,
            s3_conditional_writes: *s3_conditional_writes,
            cancel: vykar_types::cancel::CancelToken::new(),
        }
    }

    /// The pack sizing and URL that `Repo::init` takes.
    ///
    /// `url` is `Some` even when it is empty, so the capability-probe error
    /// names exactly what was configured.
    pub fn init_options(&self) -> crate::repo::InitOptions {
        crate::repo::InitOptions {
            url: Some(self.url.clone()),
            min_pack_size: self.min_pack_size,
            max_pack_size: self.max_pack_size,
        }
    }
}

impl Default for RepositoryConfig {
    /// Mirrors the `#[serde(default = …)]` attributes above, so a hand-built
    /// config and one deserialized from YAML that omits those keys agree.
    ///
    /// Written out rather than derived: `#[derive(Default)]` would zero the
    /// pack sizes, and a zero `min_pack_size`/`max_pack_size` is rejected by
    /// repository validation.
    fn default() -> Self {
        Self {
            url: String::new(),
            region: None,
            access_key_id: None,
            secret_access_key: None,
            sftp_key: None,
            sftp_agent: None,
            sftp_known_hosts: None,
            sftp_timeout: None,
            access_token: None,
            allow_insecure_http: default_allow_insecure_http(),
            min_pack_size: default_min_pack_size(),
            max_pack_size: default_max_pack_size(),
            retry: RetryConfig::default(),
            s3_soft_delete: false,
            s3_conditional_writes: S3ConditionalWrites::Auto,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptionConfig {
    #[serde(default = "default_encryption_mode")]
    pub mode: EncryptionModeConfig,
    #[serde(default, deserialize_with = "deserialize_optional_strict_string")]
    pub passphrase: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_strict_string")]
    pub passcommand: Option<String>,
}

pub use crate::repo::PLAINTEXT_MODE_REFUSAL;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "EncryptionModeName")]
pub enum EncryptionModeConfig {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "aes256gcm")]
    Aes256Gcm,
    #[serde(rename = "chacha20poly1305")]
    Chacha20Poly1305,
}

impl EncryptionModeConfig {
    pub fn as_str(self) -> &'static str {
        match self {
            EncryptionModeConfig::Auto => "auto",
            EncryptionModeConfig::Aes256Gcm => "aes256gcm",
            EncryptionModeConfig::Chacha20Poly1305 => "chacha20poly1305",
        }
    }
}

/// What `encryption.mode` may say in YAML, `none` included so that it is
/// refused with [`PLAINTEXT_MODE_REFUSAL`] rather than a variant list.
#[derive(Deserialize)]
enum EncryptionModeName {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "aes256gcm")]
    Aes256Gcm,
    #[serde(rename = "chacha20poly1305")]
    Chacha20Poly1305,
}

impl TryFrom<EncryptionModeName> for EncryptionModeConfig {
    type Error = &'static str;

    fn try_from(name: EncryptionModeName) -> Result<Self, Self::Error> {
        match name {
            EncryptionModeName::None => Err(PLAINTEXT_MODE_REFUSAL),
            EncryptionModeName::Auto => Ok(Self::Auto),
            EncryptionModeName::Aes256Gcm => Ok(Self::Aes256Gcm),
            EncryptionModeName::Chacha20Poly1305 => Ok(Self::Chacha20Poly1305),
        }
    }
}

impl PartialEq<&str> for EncryptionModeConfig {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            mode: default_encryption_mode(),
            passphrase: None,
            passcommand: None,
        }
    }
}

pub use crate::chunker::CHUNK_MAX_SIZE_HARD_CAP;

/// The YAML `chunker:` section. A repository stores its parameters as
/// `ChunkerParams` (see `ChunkerConfig::params`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkerConfig {
    #[serde(default = "default_min_size")]
    pub min_size: u32,
    #[serde(default = "default_avg_size")]
    pub avg_size: u32,
    #[serde(default = "default_max_size")]
    pub max_size: u32,
}

impl Default for ChunkerConfig {
    fn default() -> Self {
        Self {
            min_size: default_min_size(),
            avg_size: default_avg_size(),
            max_size: default_max_size(),
        }
    }
}

/// Parse a cron expression using vykar's accepted dialect.
///
/// croner 4 rejects the bare `N/step` step form (e.g. `5/10`) that croner 3
/// accepted, in favour of OCPS/vixie-cron compliance. `sloppy_ranges` restores
/// it so existing user configs keep working across the upgrade. Both the
/// validation path and the scheduler must parse through here, or a config that
/// validates could still fail at run time.
pub(crate) fn parse_cron(
    expr: &str,
) -> std::result::Result<croner::Cron, croner::errors::CronError> {
    croner::parser::CronParser::builder()
        .sloppy_ranges(true)
        .build()
        .parse(expr)
}

impl ChunkerConfig {
    /// The parameters a new repository stores.
    pub fn params(&self) -> ChunkerParams {
        ChunkerParams {
            min_size: self.min_size,
            avg_size: self.avg_size,
            max_size: self.max_size,
        }
    }

    /// Clamp `max_size` to `CHUNK_MAX_SIZE_HARD_CAP` with a warning if it
    /// was configured above the cap, then check what FastCDC requires
    /// (`ChunkerParams::validate_stored`).
    pub fn validate(&mut self) -> vykar_types::error::Result<()> {
        if self.max_size > CHUNK_MAX_SIZE_HARD_CAP {
            tracing::warn!(
                configured = self.max_size,
                cap = CHUNK_MAX_SIZE_HARD_CAP,
                "chunker.max_size exceeds hard cap, clamping"
            );
            self.max_size = CHUNK_MAX_SIZE_HARD_CAP;
        }
        self.params().validate_stored()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompressionConfig {
    #[serde(default = "default_algorithm")]
    pub algorithm: CompressionAlgorithm,
    #[serde(default = "default_zstd_level")]
    pub zstd_level: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionAlgorithm {
    Auto,
    None,
    Lz4,
    Zstd,
}

impl CompressionAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            CompressionAlgorithm::Auto => "auto",
            CompressionAlgorithm::None => "none",
            CompressionAlgorithm::Lz4 => "lz4",
            CompressionAlgorithm::Zstd => "zstd",
        }
    }
}

impl PartialEq<&str> for CompressionAlgorithm {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl CompressionConfig {
    /// The codec this section selects. `zstd_level` applies to zstd and auto.
    pub fn to_compression(&self) -> crate::compress::Compression {
        use crate::compress::Compression;
        match self.algorithm {
            CompressionAlgorithm::None => Compression::None,
            CompressionAlgorithm::Lz4 => Compression::Lz4,
            CompressionAlgorithm::Zstd => Compression::Zstd {
                level: self.zstd_level,
            },
            CompressionAlgorithm::Auto => Compression::Auto {
                level: self.zstd_level,
            },
        }
    }

    /// Refuse a `zstd_level` libzstd would clamp
    /// ([`crate::compress::zstd_level_range`]), whatever the algorithm: the
    /// level must be valid before `--compression zstd` can select it. `scope`
    /// names the owner for the message (`"repository 'nas'"`); `None` for the
    /// top-level section.
    pub fn validate(&self, scope: Option<&str>) -> vykar_types::error::Result<()> {
        match crate::compress::zstd_level_error(self.zstd_level) {
            None => Ok(()),
            Some(reason) => {
                let prefix = scope.map_or_else(String::new, |s| format!("{s}: "));
                Err(vykar_types::error::VykarError::Config(format!(
                    "{prefix}compression.zstd_level: {reason}"
                )))
            }
        }
    }
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            algorithm: default_algorithm(),
            zstd_level: default_zstd_level(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactConfig {
    #[serde(default = "default_compact_threshold")]
    pub threshold: f64,
}

impl Default for CompactConfig {
    fn default() -> Self {
        Self {
            threshold: default_compact_threshold(),
        }
    }
}

impl CompactConfig {
    pub fn validate(&mut self) {
        if !self.threshold.is_finite() || self.threshold < 0.0 || self.threshold > 100.0 {
            tracing::warn!(
                configured = self.threshold,
                "compact.threshold out of range (0–100), resetting to default"
            );
            self.threshold = default_compact_threshold();
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckConfig {
    /// Percentage of packs/snapshots to verify per cycle (0–100).
    /// 0 = skip partial checks; only full_every triggers checks.
    #[serde(default)]
    pub max_percent: u8,
    /// Run a full 100% check on this interval (e.g. "60d").
    /// Unset = no periodic full check. Overrides max_percent to 100 when due.
    #[serde(default, deserialize_with = "deserialize_optional_duration_string")]
    pub full_every: Option<String>,
}

impl CheckConfig {
    pub fn full_every_duration(&self) -> Option<Duration> {
        self.full_every
            .as_deref()
            .and_then(|s| super::defaults::parse_interval(s).ok())
    }

    pub fn validate(&self) -> vykar_types::error::Result<()> {
        use vykar_types::error::VykarError;

        if self.max_percent > 100 {
            return Err(VykarError::Config(format!(
                "check.max_percent must be 0–100, got {}",
                self.max_percent
            )));
        }

        if let Some(ref raw) = self.full_every {
            super::defaults::parse_interval(raw).map_err(|_| {
                VykarError::Config(format!(
                    "check.full_every: invalid duration '{raw}' (use s/m/h/d)"
                ))
            })?;
        }

        Ok(())
    }
}

// RetryConfig and S3ConditionalWrites are defined in vykar-storage; re-exported
// here for ergonomic config construction.
pub use vykar_storage::{RetryConfig, S3ConditionalWrites};

#[cfg(test)]
mod tests {
    use super::*;
    use fastcdc::v2020::MINIMUM_MIN;

    fn schedule(every: Option<&str>, cron: Option<&str>) -> ScheduleConfig {
        ScheduleConfig {
            every: every.map(String::from),
            cron: cron.map(String::from),
            ..Default::default()
        }
    }

    #[test]
    fn validate_accepts_every_only() {
        assert!(schedule(Some("6h"), None).validate().is_ok());
    }

    #[test]
    fn validate_accepts_cron_only() {
        assert!(schedule(None, Some("0 3 * * *")).validate().is_ok());
    }

    #[test]
    fn validate_accepts_neither() {
        assert!(schedule(None, None).validate().is_ok());
    }

    #[test]
    fn validate_rejects_both_every_and_cron() {
        let err = schedule(Some("6h"), Some("0 3 * * *"))
            .validate()
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("mutually exclusive"), "got: {msg}");
    }

    #[test]
    fn validate_rejects_invalid_cron() {
        let err = schedule(None, Some("bad")).validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("invalid expression"), "got: {msg}");
    }

    /// croner 4 tightened step parsing to OCPS/vixie-cron rules, which rejects
    /// the bare `N/step` form. vykar re-enables `sloppy_ranges` so configs
    /// written against croner 3 keep parsing across the upgrade.
    #[test]
    fn validate_accepts_sloppy_step_cron() {
        for expr in ["5/10 * * * *", "2/5 * * * *", "0 0/6 * * *"] {
            assert!(
                schedule(None, Some(expr)).validate().is_ok(),
                "`{expr}` parsed under croner 3 and must keep parsing"
            );
        }
    }

    /// croner 5 rejects names outside their own field and a bare `L` in
    /// day-of-week, which croner 4 accepted with a wrong schedule
    /// (`0 0 * * jan` ran on Mondays).
    #[test]
    fn validate_rejects_misplaced_cron_names() {
        for expr in ["0 0 * * jan", "0 0 mon * *", "0 0 * * L"] {
            assert!(
                schedule(None, Some(expr)).validate().is_err(),
                "`{expr}` must be rejected"
            );
        }
    }

    #[test]
    fn validate_rejects_six_field_cron() {
        let err = schedule(None, Some("0 0 3 * * *")).validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("expected 5 fields"), "got: {msg}");
    }

    #[test]
    fn validate_rejects_seven_field_cron() {
        let err = schedule(None, Some("0 0 3 * * * 2025"))
            .validate()
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("expected 5 fields"), "got: {msg}");
    }

    #[test]
    fn validate_rejects_invalid_every() {
        for bad in ["6x", "0h", "5w", ""] {
            let err = schedule(Some(bad), None).validate().unwrap_err();
            assert!(
                err.to_string().contains("schedule.every"),
                "{bad:?}: unexpected: {err}"
            );
        }
        for good in ["12", "10s"] {
            schedule(Some(good), None).validate().unwrap();
        }
    }

    fn retention(keep_within: &str) -> RetentionConfig {
        RetentionConfig {
            keep_within: Some(keep_within.into()),
            ..Default::default()
        }
    }

    #[test]
    fn retention_validate_accepts_prune_grammar() {
        for good in ["1w", "2m", "1y", "48h", "7", "0"] {
            retention(good).validate(None).unwrap();
        }
        RetentionConfig::default().validate(None).unwrap();
    }

    #[test]
    fn retention_validate_rejects_bad_keep_within() {
        for bad in ["abc", "5x", "9223372036854775807m"] {
            let err = retention(bad).validate(None).unwrap_err().to_string();
            assert!(
                err.contains("retention.keep_within: invalid duration"),
                "{bad:?}: unexpected: {err}"
            );
        }
        let err = retention("-1").validate(None).unwrap_err().to_string();
        assert!(err.contains("is negative"), "unexpected: {err}");
    }

    #[test]
    fn retention_validate_prefixes_the_scope() {
        let err = retention("abc")
            .validate(Some("source 'x'"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("source 'x': retention.keep_within"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn check_config_defaults() {
        let cfg = CheckConfig::default();
        assert_eq!(cfg.max_percent, 0);
        assert!(cfg.full_every.is_none());
        assert!(cfg.full_every_duration().is_none());
    }

    #[test]
    fn check_config_validate_rejects_over_100() {
        let cfg = CheckConfig {
            max_percent: 101,
            full_every: None,
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("max_percent"), "got: {err}");
    }

    #[test]
    fn check_config_validate_rejects_bad_duration() {
        let cfg = CheckConfig {
            max_percent: 50,
            full_every: Some("bad".into()),
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("full_every"), "got: {err}");
    }

    #[test]
    fn check_config_validate_accepts_none_full_every() {
        let cfg = CheckConfig {
            max_percent: 50,
            full_every: None,
        };
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn chunker_validate_accepts_defaults() {
        let mut config = ChunkerConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn chunker_validate_clamps_hard_cap() {
        let mut config = ChunkerConfig {
            min_size: 256,
            avg_size: 1024,
            max_size: CHUNK_MAX_SIZE_HARD_CAP + 1,
        };

        config.validate().unwrap();
        assert_eq!(config.max_size, CHUNK_MAX_SIZE_HARD_CAP);
    }

    #[test]
    fn chunker_validate_rejects_fastcdc_bounds() {
        let mut config = ChunkerConfig {
            min_size: (MINIMUM_MIN - 1) as u32,
            avg_size: 1024,
            max_size: 4096,
        };

        let err = config.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("chunker.min_size"), "got: {msg}");
    }

    /// Reject odd parameters rather than silently changing chunk boundaries.
    #[test]
    fn chunker_validate_rejects_odd_sizes() {
        for (min, avg, max) in [
            (512 * 1024 + 1, 2 * 1024 * 1024, 8 * 1024 * 1024),
            (512 * 1024, 2 * 1024 * 1024 + 1, 8 * 1024 * 1024),
            (512 * 1024, 2 * 1024 * 1024, 8 * 1024 * 1024 - 1),
        ] {
            let mut config = ChunkerConfig {
                min_size: min,
                avg_size: avg,
                max_size: max,
            };
            let error = config.validate().unwrap_err();
            assert!(error.to_string().contains("must be even"));
            assert_eq!(
                (config.min_size, config.avg_size, config.max_size),
                (min, avg, max)
            );
        }
    }

    /// The YAML section and the stored parameters agree on defaults, and
    /// `params` copies every field.
    #[test]
    fn chunker_config_params_copies_fields_and_defaults_agree() {
        assert_eq!(ChunkerConfig::default().params(), ChunkerParams::default());
        let config = ChunkerConfig {
            min_size: 256,
            avg_size: 1024,
            max_size: 8192,
        };
        assert_eq!(
            config.params(),
            ChunkerParams {
                min_size: 256,
                avg_size: 1024,
                max_size: 8192,
            }
        );
    }

    /// An empty URL still names itself in the capability-probe error, and the
    /// connection count always reaches the backend.
    #[test]
    fn repository_config_init_options_and_storage_config() {
        let repo = RepositoryConfig {
            min_pack_size: 1024,
            max_pack_size: 4096,
            ..Default::default()
        };
        let opts = repo.init_options();
        assert_eq!(opts.url.as_deref(), Some(""));
        assert_eq!((opts.min_pack_size, opts.max_pack_size), (1024, 4096));
        assert_eq!(repo.storage_config(7).max_connections, Some(7));
    }

    #[test]
    fn chunker_validate_rejects_invalid_ordering() {
        let mut config = ChunkerConfig {
            min_size: 4096,
            avg_size: 1024,
            max_size: 8192,
        };

        let err = config.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("min_size <= avg_size"), "got: {msg}");
    }
}
