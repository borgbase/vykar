use crate::config::{EncryptionModeConfig, VykarConfig};
use crate::repo::{EncryptionMode, Repo, RepoFormat, identity};
use crate::storage;
use vykar_crypto::select::{self, AutoAeadMode};
use vykar_types::error::Result;

/// Run `vykar init`.
pub fn run(config: &VykarConfig, passphrase: Option<&str>) -> Result<Repo> {
    run_at_format(config, passphrase, RepoFormat::CURRENT)
}

/// [`run`] at an explicit format, for tests of formats `init` no longer creates.
#[doc(hidden)]
pub fn run_at_format(
    config: &VykarConfig,
    passphrase: Option<&str>,
    format: RepoFormat,
) -> Result<Repo> {
    let backend =
        storage::backend_from_config(&config.repository.storage_config(config.limits.connections))?;

    let encryption = match config.encryption.mode {
        EncryptionModeConfig::Auto => match select_auto_aead() {
            AutoAeadMode::Aes256Gcm => EncryptionMode::Aes256Gcm,
            AutoAeadMode::Chacha20Poly1305 => EncryptionMode::Chacha20Poly1305,
        },
        EncryptionModeConfig::Aes256Gcm => EncryptionMode::Aes256Gcm,
        EncryptionModeConfig::Chacha20Poly1305 => EncryptionMode::Chacha20Poly1305,
    };

    let repo = Repo::init_at_format(
        backend,
        encryption,
        config.chunker.params(),
        passphrase,
        Some(&config.repository.init_options()),
        super::util::cache_dir_from_config(config),
        format,
    )?;

    // Pin the repository identity immediately to close the TOFU window.
    // Failure is non-fatal: the repo already exists on storage.
    if let Err(e) = identity::verify_or_pin(
        &config.repository.url,
        &repo.config().id,
        repo.crypto().chunk_hasher().key(),
        super::util::cache_dir_from_config(config).as_deref(),
        true, // always pin at init (no pre-existing pin to conflict with)
    ) {
        tracing::warn!("could not pin repository identity: {e}");
    }

    Ok(repo)
}

#[cfg(feature = "testing")]
thread_local! {
    /// Set while [`with_quick_cipher_selection`] runs on this thread.
    static QUICK_CIPHER_SELECTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `f` with every `encryption.mode: auto` init on this thread
/// choosing its cipher from the quick benchmark (`select_best_aead_quick`,
/// about 1.25 MiB per candidate) instead of the 36 MiB production one. The
/// selection logic and the persisted result are the same.
/// Not API: test support (feature testing).
#[cfg(feature = "testing")]
#[doc(hidden)]
pub fn with_quick_cipher_selection<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            QUICK_CIPHER_SELECTION.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(QUICK_CIPHER_SELECTION.with(|c| c.replace(true)));
    f()
}

/// The cipher for `encryption.mode: auto`.
fn select_auto_aead() -> AutoAeadMode {
    #[cfg(feature = "testing")]
    if QUICK_CIPHER_SELECTION.with(std::cell::Cell::get) {
        return select::select_best_aead_quick();
    }
    select::select_best_aead()
}
