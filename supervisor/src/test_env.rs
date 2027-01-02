//! Process-wide locking for tests that mutate environment variables.
//!
//! The environment is process state, and `cargo test` runs a binary's tests
//! concurrently. Several tests here need a temporary `HOME`/`XDG_*`/
//! `CRUSH_*` layout so config resolution reads a fixture instead of the
//! runner's real configuration — and a test that pins `HOME` while another
//! test resolves a config path will observe the other test's directories.
//! That is how `config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`
//! failed intermittently: it pins a model and expects it to survive a reload,
//! and a concurrent test moving `HOME` made the reload resolve a different
//! config file.
//!
//! Function-local `static ENV_LOCK` values (the previous shape) serialize a
//! test against *itself* only: two such statics are two different mutexes. So
//! the lock lives here, once, and every test that touches the *path* keys
//! holds it for its whole body:
//!
//! * async tests: [`lock_path_env`];
//! * plain `#[test]` functions: [`blocking_lock_path_env`].
//!
//! Only path-resolving keys need this. Keys that name a credential or a
//! feature flag are read back only by the test that set them, and tests that
//! do need determinism there pass their values through the workspace `env`
//! list or the config file instead of the process environment.

/// Held by any test that rewrites a path-resolving environment key.
pub(crate) static PATH_ENV: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Takes the path-environment lock from an async test.
pub(crate) async fn lock_path_env() -> tokio::sync::MutexGuard<'static, ()> {
    PATH_ENV.lock().await
}

/// Takes the path-environment lock from a plain `#[test]` function, which has
/// no runtime to await on.
///
/// `dead_code`: this module is compiled into both crate roots (`server` is
/// part of the binary too), and only the library's tests need this form.
#[allow(dead_code)]
pub(crate) fn blocking_lock_path_env() -> tokio::sync::MutexGuard<'static, ()> {
    PATH_ENV.blocking_lock()
}

/// The keys this lock guards. Named here so the invariant is one list rather
/// than a convention scattered over the tests.
#[allow(dead_code)]
pub(crate) const PATH_KEYS: &[&str] = &[
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "CRUSH_GLOBAL_CONFIG",
    "CRUSH_GLOBAL_DATA",
    "CRUSH_DATA_DIR",
    "CRUSH_SUPERVISOR_CONFIG_FILE",
];
