#[derive(Debug, Clone)]
pub struct ServerSection {
    /// Root directory where repositories are stored.
    pub data_dir: String,

    /// Shared bearer token for authentication.
    pub token: String,

    /// If true, committed objects are neither overwritten nor deleted: only
    /// `locks/`, `sessions/` and the legacy `index` and `index.gen` stay
    /// mutable, and `index.d/` objects may be re-PUT with their own bytes.
    /// Only temp files, locks and sessions can be deleted.
    pub append_only: bool,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/vykar".to_string(),
            token: String::new(),
            append_only: false,
        }
    }
}

pub use vykar_common::display::parse_size;
