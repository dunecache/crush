//! A process-wide, thread-reentrant lock for tests that mutate environment
//! variables.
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
//!
//! # Why it is not a plain mutex
//!
//! Unifying the module-local mutexes means one test can reach the lock twice:
//! `resolve_provider_kind_matrix_covers_every_kind` isolates the Azure, Vertex
//! and Bedrock environments through three helpers, which used to be three
//! different mutexes. A plain mutex would deadlock there, so the lock is
//! re-entrant *per thread*: a second acquisition on the holding thread bumps a
//! depth counter instead of waiting. Tests are expected to take it once at the
//! top; the re-entrancy exists so the helpers can stay composable.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// Owner thread token; 0 means free.
static OWNER: AtomicU64 = AtomicU64::new(0);
static DEPTH: AtomicUsize = AtomicUsize::new(0);

/// Guards the path-resolving environment keys until dropped.
#[allow(dead_code)]
pub(crate) struct PathEnvGuard(());

impl Drop for PathEnvGuard {
    fn drop(&mut self) {
        if DEPTH.fetch_sub(1, Ordering::SeqCst) == 1 {
            OWNER.store(0, Ordering::SeqCst);
        }
    }
}

// A token per OS thread, assigned on first use.
//
// It must be *stable for a thread*: the re-entrancy check compares the token
// of the caller with the owner's, so a value that changed per call would make
// a thread fail to recognise its own lock and wait for itself. (Hashing
// `ThreadId` with a fresh `RandomState` does exactly that.)
thread_local! {
    static THREAD_TOKEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

/// A token that identifies the calling thread, and is never 0.
fn thread_token() -> u64 {
    THREAD_TOKEN.with(|cell| {
        let mut token = cell.get();
        if token == 0 {
            token = NEXT_TOKEN.fetch_add(1, Ordering::SeqCst);
            cell.set(token);
        }
        token
    })
}

fn try_acquire() -> bool {
    let me = thread_token();
    if OWNER.load(Ordering::SeqCst) == me {
        DEPTH.fetch_add(1, Ordering::SeqCst);
        return true;
    }
    if OWNER
        .compare_exchange(0, me, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        DEPTH.store(1, Ordering::SeqCst);
        return true;
    }
    false
}

/// Takes the lock from an async test without blocking a runtime worker.
#[allow(dead_code)]
pub(crate) async fn lock_path_env() -> PathEnvGuard {
    while !try_acquire() {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    PathEnvGuard(())
}

/// Takes the lock from a plain `#[test]` function, which has no runtime to
/// await on.
///
/// `dead_code`: this module is compiled into both crate roots (`server` is
/// part of the binary too), and only the library's tests need this form.
#[allow(dead_code)]
pub(crate) fn blocking_lock_path_env() -> PathEnvGuard {
    while !try_acquire() {
        std::thread::sleep(Duration::from_millis(1));
    }
    PathEnvGuard(())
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
