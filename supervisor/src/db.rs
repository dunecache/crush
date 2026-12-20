use std::collections::HashMap;
use std::fmt;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rusqlite::types::Value;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

const DB_FILE: &str = "crush.db";
const LOCK_FILE: &str = "crush.lock";

const MIGRATIONS: &[(&str, &str)] = &[
    (
        "20250424200609_initial.sql",
        include_str!("migrations/20250424200609_initial.sql"),
    ),
    (
        "20250515105448_add_summary_message_id.sql",
        include_str!("migrations/20250515105448_add_summary_message_id.sql"),
    ),
    (
        "20250624000000_add_created_at_indexes.sql",
        include_str!("migrations/20250624000000_add_created_at_indexes.sql"),
    ),
    (
        "20250627000000_add_provider_to_messages.sql",
        include_str!("migrations/20250627000000_add_provider_to_messages.sql"),
    ),
    (
        "20250810000000_add_is_summary_message.sql",
        include_str!("migrations/20250810000000_add_is_summary_message.sql"),
    ),
    (
        "20250812000000_add_todos_to_sessions.sql",
        include_str!("migrations/20250812000000_add_todos_to_sessions.sql"),
    ),
    (
        "20260127000000_add_read_files_table.sql",
        include_str!("migrations/20260127000000_add_read_files_table.sql"),
    ),
    (
        "20260902000000_add_prism_model_to_messages.sql",
        include_str!("migrations/20260902000000_add_prism_model_to_messages.sql"),
    ),
    (
        "20260912000000_add_messages_role_index.sql",
        include_str!("migrations/20260912000000_add_messages_role_index.sql"),
    ),
    (
        "20260921000000_add_channel_to_sessions.sql",
        include_str!("migrations/20260921000000_add_channel_to_sessions.sql"),
    ),
    (
        "20260928000000_add_mcp_disabled_servers.sql",
        include_str!("migrations/20260928000000_add_mcp_disabled_servers.sql"),
    ),
    (
        "20260928000001_add_mcp_enabled_servers.sql",
        include_str!("migrations/20260928000001_add_mcp_enabled_servers.sql"),
    ),
    (
        "20261106000000_add_model_name_to_messages.sql",
        include_str!("migrations/20261106000000_add_model_name_to_messages.sql"),
    ),
    (
        "20261109000000_add_skill_overrides.sql",
        include_str!("migrations/20261109000000_add_skill_overrides.sql"),
    ),
    (
        "20261207000000_add_directory_to_sessions.sql",
        include_str!("migrations/20261207000000_add_directory_to_sessions.sql"),
    ),
    (
        "20261207000001_add_worktrees.sql",
        include_str!("migrations/20261207000001_add_worktrees.sql"),
    ),
];

const GOOSE_CREATE_TABLE: &str = "CREATE TABLE goose_db_version (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	version_id INTEGER NOT NULL,
	is_applied INTEGER NOT NULL,
	tstamp TIMESTAMP DEFAULT (datetime('now'))
)";

#[derive(Debug, Clone, PartialEq)]
pub struct Session {
    pub id: String,
    pub parent_session_id: Option<String>,
    pub title: String,
    pub message_count: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cost: f64,
    pub summary_message_id: Option<String>,
    pub todos: Option<String>,
    pub channel: Option<String>,
    pub directory: Option<String>,
    pub updated_at: i64,
    pub created_at: i64,
}

impl Session {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Session {
            id: row.get("id")?,
            parent_session_id: row.get("parent_session_id")?,
            title: row.get("title")?,
            message_count: row.get("message_count")?,
            prompt_tokens: row.get("prompt_tokens")?,
            completion_tokens: row.get("completion_tokens")?,
            cost: row.get("cost")?,
            summary_message_id: row.get("summary_message_id")?,
            todos: row.get("todos")?,
            channel: row.get("channel")?,
            directory: row.get("directory")?,
            updated_at: row.get("updated_at")?,
            created_at: row.get("created_at")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreateSessionParams {
    pub id: String,
    pub parent_session_id: Option<String>,
    pub title: String,
    pub message_count: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cost: f64,
    pub directory: Option<String>,
}

impl CreateSessionParams {
    pub fn new(id: impl Into<String>, title: impl Into<String>) -> Self {
        CreateSessionParams {
            id: id.into(),
            parent_session_id: None,
            title: title.into(),
            message_count: 0,
            prompt_tokens: 0,
            completion_tokens: 0,
            cost: 0.0,
            directory: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub id: String,
    pub session_id: String,
    pub role: String,
    pub parts: String,
    pub model: Option<String>,
    pub model_name: Option<String>,
    pub provider: Option<String>,
    pub is_summary_message: i64,
    pub prism_model_id: Option<String>,
    pub prism_model_name: Option<String>,
    pub prism_hypercredit_savings: Option<f64>,
    pub prism_dollar_savings: Option<f64>,
    pub finished_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl Message {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Message {
            id: row.get("id")?,
            session_id: row.get("session_id")?,
            role: row.get("role")?,
            parts: row.get("parts")?,
            model: row.get("model")?,
            model_name: row.get("model_name")?,
            provider: row.get("provider")?,
            is_summary_message: row.get("is_summary_message")?,
            prism_model_id: row.get("prism_model_id")?,
            prism_model_name: row.get("prism_model_name")?,
            prism_hypercredit_savings: row.get("prism_hypercredit_savings")?,
            prism_dollar_savings: row.get("prism_dollar_savings")?,
            finished_at: row.get("finished_at")?,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreateMessageParams {
    pub id: String,
    pub session_id: String,
    pub role: String,
    pub parts: String,
    pub model: Option<String>,
    pub model_name: Option<String>,
    pub provider: Option<String>,
    pub is_summary_message: i64,
}

impl CreateMessageParams {
    pub fn new(
        id: impl Into<String>,
        session_id: impl Into<String>,
        role: impl Into<String>,
        parts: impl Into<String>,
    ) -> Self {
        CreateMessageParams {
            id: id.into(),
            session_id: session_id.into(),
            role: role.into(),
            parts: parts.into(),
            model: None,
            model_name: None,
            provider: None,
            is_summary_message: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OwnerInfo {
    pub pid: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
}

#[derive(Debug)]
pub enum DbError {
    DataDirLocked { owner_pid: Option<i64> },
    Io(std::io::Error),
    Sqlite(rusqlite::Error),
    Serialize(serde_json::Error),
    Message(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::DataDirLocked {
                owner_pid: Some(pid),
            } => {
                write!(
                    f,
                    "data directory already in use by another crush process (owner pid={pid})"
                )
            }
            DbError::DataDirLocked { owner_pid: None } => {
                write!(f, "data directory already in use by another crush process")
            }
            DbError::Io(e) => write!(f, "io error: {e}"),
            DbError::Sqlite(e) => write!(f, "sqlite error: {e}"),
            DbError::Serialize(e) => write!(f, "serialize error: {e}"),
            DbError::Message(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<rusqlite::Error> for DbError {
    fn from(e: rusqlite::Error) -> Self {
        DbError::Sqlite(e)
    }
}

impl From<std::io::Error> for DbError {
    fn from(e: std::io::Error) -> Self {
        DbError::Io(e)
    }
}

impl From<serde_json::Error> for DbError {
    fn from(e: serde_json::Error) -> Self {
        DbError::Serialize(e)
    }
}

pub struct Db {
    conn: Connection,
    _lock_file: Option<std::fs::File>,
    pub data_dir: PathBuf,
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

pub fn open(data_dir: &Path) -> Result<Db, DbError> {
    open_inner(data_dir, true)
}

impl Db {
    /// Test-only raw SQL seam (e.g. installing a one-shot fault
    /// trigger): supervisor persist errors cannot be induced
    /// through the typed API, so tests that need a persist
    /// failure install it at the SQL layer instead.
    #[cfg(test)]
    pub(crate) fn execute_batch(&self, sql: &str) -> Result<(), DbError> {
        self.conn.execute_batch(sql)?;
        Ok(())
    }
}

/// Opens a handle on the shared database file without taking the
/// data-directory lock. Kept for library/test use only; the serving
/// path must go through [`DbPool`], which takes the lock.
pub fn open_shared(data_dir: &Path) -> Result<Db, DbError> {
    open_inner(data_dir, false)
}

/// One pooled entry: the shared connection for a data directory,
/// its reference count, and (inside the `Db`) the data-directory
/// lock that gates access to this entry. Mirrors Go's `connEntry`
/// in `internal/db/connect.go`.
struct PoolEntry {
    db: Db,
    refs: usize,
}

/// Refcounted pool of shared DB connections keyed by resolved data
/// directory. The first acquire for a directory opens the DB with
/// the per-data-directory flock (and runs migrations exactly once,
/// under that lock); later acquires for the same directory share
/// the connection. The last release closes the connection and
/// releases the lock, so a second crush process can never co-write
/// the same DB while this process serves it. `CRUSH_SKIP_DATADIR_LOCK`
/// still bypasses flock acquisition, as in Go.
pub struct DbPool {
    entries: Mutex<HashMap<PathBuf, PoolEntry>>,
}

impl std::fmt::Debug for DbPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbPool").finish_non_exhaustive()
    }
}

impl Default for DbPool {
    fn default() -> Self {
        Self::new()
    }
}

impl DbPool {
    /// Creates an empty pool.
    pub fn new() -> Self {
        DbPool {
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Acquires one reference to the shared connection for
    /// `data_dir`, opening it (locked, migrations applied) on
    /// first use. Returns the pool key for the directory; pass it
    /// to [`DbPool::release`] / [`DbPool::with_db`] so different
    /// spellings of one directory share one entry.
    pub fn acquire(&self, data_dir: &Path) -> Result<PathBuf, DbError> {
        std::fs::create_dir_all(data_dir)?;
        let key = pool_key(data_dir);
        let mut entries = self.entries.lock().expect("db pool mutex poisoned");
        if let Some(entry) = entries.get_mut(&key) {
            entry.refs += 1;
            return Ok(key);
        }
        // Open while holding the pool lock: concurrent acquires for
        // the same directory serialize here, so migrations run once
        // under the flock instead of racing per-workspace opens.
        let db = open(data_dir)?;
        entries.insert(key.clone(), PoolEntry { db, refs: 1 });
        Ok(key)
    }

    /// Drops one reference for `key`. When the last reference goes,
    /// the entry is removed, closing the connection and releasing
    /// the directory lock.
    pub fn release(&self, key: &Path) {
        let mut entries = self.entries.lock().expect("db pool mutex poisoned");
        let Some(entry) = entries.get_mut(key) else {
            return;
        };
        entry.refs = entry.refs.saturating_sub(1);
        if entry.refs == 0 {
            entries.remove(key);
        }
    }

    /// Runs `f` with the shared `Db` for `key`, holding the pool
    /// lock (the registry lock is held by callers first, so lock
    /// ordering is always registry -> pool). Returns `None` when
    /// no live entry holds `key`.
    pub fn with_db<R>(&self, key: &Path, f: impl FnOnce(&Db) -> R) -> Option<R> {
        let entries = self.entries.lock().expect("db pool mutex poisoned");
        entries.get(key).map(|entry| f(&entry.db))
    }
}

/// Resolves a pooled data directory to its identity key:
/// canonicalized when the directory exists (it does, after
/// `create_dir_all`), else a cleaned absolute spelling.
fn pool_key(data_dir: &Path) -> PathBuf {
    if let Ok(resolved) = std::fs::canonicalize(data_dir) {
        return resolved;
    }
    let abs = if data_dir.is_absolute() {
        data_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(data_dir)
    };
    clean_path_lexically(&abs)
}

/// Lexically removes `.` components and resolves `..` components,
/// mirroring Go's `filepath.Clean` for absolute paths.
fn clean_path_lexically(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(Path::new("/")),
            Component::CurDir => {}
            Component::ParentDir => {
                let at_root = out.as_os_str() == "/" || out.as_os_str().is_empty();
                if !at_root {
                    out.pop();
                }
            }
            Component::Normal(c) => out.push(c),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

fn open_inner(data_dir: &Path, acquire_lock: bool) -> Result<Db, DbError> {
    std::fs::create_dir_all(data_dir)?;

    let lock_file = if acquire_lock {
        let lock_path = data_dir.join(LOCK_FILE);
        acquire_data_dir_lock(&lock_path, data_dir)?
    } else {
        None
    };

    let db_path = data_dir.join(DB_FILE);
    let mut conn = Connection::open(&db_path)?;
    apply_pragmas(&conn)?;
    run_migrations(&mut conn)?;

    Ok(Db {
        conn,
        _lock_file: lock_file,
        data_dir: data_dir.to_path_buf(),
    })
}

fn skip_data_dir_lock() -> bool {
    match std::env::var("CRUSH_SKIP_DATADIR_LOCK") {
        Ok(v) => parse_bool(&v),
        Err(_) => false,
    }
}

fn parse_bool(v: &str) -> bool {
    matches!(v, "1" | "t" | "T" | "TRUE" | "true" | "True")
}

fn acquire_data_dir_lock(
    lock_path: &Path,
    data_dir: &Path,
) -> Result<Option<std::fs::File>, DbError> {
    if skip_data_dir_lock() {
        return Ok(None);
    }
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)?;
    // SAFETY: flock on our own fd; no aliasing concerns.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            let owner = read_owner_info(lock_path);
            let _ = data_dir;
            return Err(DbError::DataDirLocked {
                owner_pid: if owner.pid != 0 {
                    Some(owner.pid)
                } else {
                    None
                },
            });
        }
        return Err(DbError::Io(err));
    }
    write_owner_info(&mut file).ok();
    Ok(Some(file))
}

fn write_owner_info(file: &mut std::fs::File) -> Result<(), DbError> {
    use std::io::{Read, Seek, SeekFrom};
    let info = OwnerInfo {
        pid: std::process::id() as i64,
        version: env!("CARGO_PKG_VERSION").to_string(),
        started_at: rfc3339_now(),
    };
    let mut payload = serde_json::to_string_pretty(&info)?;
    payload.push('\n');
    file.seek(SeekFrom::Start(0))?;
    file.read_to_end(&mut Vec::new())?;
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(payload.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

fn read_owner_info(path: &Path) -> OwnerInfo {
    let empty = OwnerInfo {
        pid: 0,
        version: String::new(),
        started_at: String::new(),
    };
    let Ok(raw) = std::fs::read(path) else {
        return empty;
    };
    if raw.is_empty() {
        return empty;
    }
    serde_json::from_slice(&raw).unwrap_or(OwnerInfo {
        pid: 0,
        version: String::new(),
        started_at: String::new(),
    })
}

fn rfc3339_now() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    format_unix_rfc3339(secs)
}

fn format_unix_rfc3339(secs: i64) -> String {
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (hour, min, sec) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn apply_pragmas(conn: &Connection) -> Result<(), DbError> {
    let pragmas: [(&str, &str); 8] = [
        ("foreign_keys", "ON"),
        ("journal_mode", "WAL"),
        ("page_size", "4096"),
        ("temp_store", "MEMORY"),
        ("cache_size", "-8000"),
        ("synchronous", "NORMAL"),
        ("secure_delete", "ON"),
        ("busy_timeout", "30000"),
    ];
    for (name, value) in pragmas {
        conn.execute_batch(&format!("PRAGMA {name} = {value};"))?;
    }
    Ok(())
}

fn migration_version(filename: &str) -> i64 {
    let prefix: String = filename
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    prefix.parse::<i64>().unwrap_or(0)
}

fn extract_up_statements(sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut buf = String::new();
    let mut in_up = false;
    let mut in_block = false;
    let mut seen_up = false;
    for line in sql.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("--") && line.contains("+goose") {
            if trimmed.contains("Up")
                && !trimmed.contains("StatementBegin")
                && !trimmed.contains("StatementEnd")
            {
                in_up = true;
                seen_up = true;
                continue;
            }
            if trimmed.contains("Down") {
                in_up = false;
                continue;
            }
            if trimmed.contains("StatementBegin") {
                if in_up {
                    in_block = true;
                }
                continue;
            }
            if trimmed.contains("StatementEnd") {
                if in_block {
                    let s = buf.trim().to_string();
                    if !s.is_empty() {
                        stmts.push(s);
                    }
                    buf.clear();
                    in_block = false;
                }
                continue;
            }
            continue;
        }
        if !in_up && !seen_up {
            continue;
        }
        if !in_up {
            continue;
        }
        if buf.is_empty() && (trimmed.starts_with("--") || trimmed.is_empty()) {
            continue;
        }
        buf.push_str(line);
        buf.push('\n');
        if !in_block && trimmed.ends_with(';') {
            let s = buf.trim().to_string();
            if !s.is_empty() {
                stmts.push(s);
            }
            buf.clear();
        }
    }
    stmts
}

fn goose_table_exists(conn: &Connection) -> bool {
    let mut stmt = match conn.prepare(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='goose_db_version'",
    ) {
        Ok(s) => s,
        Err(_) => return false,
    };
    let count: i64 = stmt.query_row([], |r| r.get(0)).unwrap_or(0);
    count > 0
}

fn run_migrations(conn: &mut Connection) -> Result<(), DbError> {
    if !goose_table_exists(conn) {
        let tx = conn.transaction()?;
        tx.execute(GOOSE_CREATE_TABLE, [])?;
        tx.execute(
            "INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, ?)",
            params![0, 1],
        )?;
        tx.commit()?;
    }

    let applied: Vec<i64> = {
        let mut stmt =
            conn.prepare("SELECT version_id FROM goose_db_version WHERE is_applied = 1")?;
        let mut rows = stmt.query([])?;
        let mut v = Vec::new();
        while let Some(row) = rows.next()? {
            v.push(row.get::<_, i64>(0)?);
        }
        v
    };

    for (filename, sql) in MIGRATIONS {
        let version = migration_version(filename);
        if applied.contains(&version) {
            continue;
        }
        let stmts = extract_up_statements(sql);
        let tx = conn.transaction()?;
        for stmt in &stmts {
            tx.execute_batch(stmt)?;
        }
        tx.execute(
            "INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, ?)",
            params![version, 1],
        )?;
        tx.commit()?;
    }
    Ok(())
}

const SESSION_COLUMNS: &str = "id, parent_session_id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at, summary_message_id, todos, channel, directory";
const MESSAGE_COLUMNS: &str = "id, session_id, role, parts, model, created_at, updated_at, finished_at, provider, is_summary_message, prism_model_id, prism_model_name, prism_hypercredit_savings, prism_dollar_savings, model_name";

/// Parameters for updating a message row.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateMessageParams {
    pub id: String,
    pub role: String,
    pub parts: String,
    pub model: Option<String>,
    pub model_name: Option<String>,
    pub provider: Option<String>,
    pub is_summary_message: i64,
}

/// Parameters for updating a session row.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateSessionParams {
    pub id: String,
    pub parent_session_id: Option<String>,
    pub title: String,
    pub message_count: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cost: f64,
    pub summary_message_id: Option<String>,
    pub channel: Option<String>,
    pub directory: Option<String>,
}

/// One row of the `files` table: a versioned file snapshot tracked
/// in session history (Go `history.File` / `proto.File`).
#[derive(Debug, Clone, PartialEq)]
pub struct SessionFile {
    pub id: String,
    pub session_id: String,
    pub path: String,
    pub content: String,
    pub version: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

impl SessionFile {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(SessionFile {
            id: row.get("id")?,
            session_id: row.get("session_id")?,
            path: row.get("path")?,
            content: row.get("content")?,
            version: row.get("version")?,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
}

/// One row of the `worktrees` table: a managed Git worktree recorded
/// for a workspace (Go `db.Worktree`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeRow {
    pub directory: String,
    pub strategy: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl WorktreeRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(WorktreeRow {
            directory: row.get("directory")?,
            strategy: row.get("strategy")?,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
}

const FILE_COLUMNS: &str = "id, session_id, path, content, version, created_at, updated_at";

impl Db {
    /// Lists a session's history files ordered by version then
    /// creation time, mirroring Go's `ListFilesBySession`.
    pub fn list_session_files(&self, session_id: &str) -> Result<Vec<SessionFile>, DbError> {
        let sql = format!(
            "SELECT {FILE_COLUMNS} FROM files WHERE session_id = ? ORDER BY version ASC, created_at ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![session_id])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(SessionFile::from_row(row)?);
        }
        Ok(out)
    }

    pub fn create_session(&self, p: &CreateSessionParams) -> Result<Session, DbError> {
        let sql = format!(
            "INSERT INTO sessions (id, parent_session_id, title, message_count, prompt_tokens, completion_tokens, cost, summary_message_id, directory, updated_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, null, ?, strftime('%s', 'now'), strftime('%s', 'now')) RETURNING {SESSION_COLUMNS}"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let s = stmt.query_row(
            params![
                p.id,
                p.parent_session_id,
                p.title,
                p.message_count,
                p.prompt_tokens,
                p.completion_tokens,
                p.cost,
                p.directory
            ],
            Session::from_row,
        )?;
        Ok(s)
    }

    pub fn get_session(&self, id: &str) -> Result<Option<Session>, DbError> {
        let sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ? LIMIT 1");
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![id])?;
        match rows.next()? {
            Some(row) => Ok(Some(Session::from_row(row)?)),
            None => Ok(None),
        }
    }

    pub fn list_sessions(&self) -> Result<Vec<Session>, DbError> {
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM sessions WHERE parent_session_id is NULL ORDER BY updated_at DESC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Session::from_row(row)?);
        }
        Ok(out)
    }

    /// Lists repository-scoped disabled MCP server names ordered
    /// by name (Go `ListMCPDisabledServers`).
    pub fn list_mcp_disabled_servers(&self) -> Result<Vec<String>, DbError> {
        self.list_mcp_override_names("SELECT name FROM mcp_disabled_servers ORDER BY name")
    }

    /// Records a repository-scoped disabled override (Go
    /// `InsertMCPDisabledServer`).
    pub fn insert_mcp_disabled_server(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT OR IGNORE INTO mcp_disabled_servers (name) VALUES (?)",
            params![name],
        )?;
        Ok(())
    }

    /// Drops a repository-scoped disabled override (Go
    /// `DeleteMCPDisabledServer`).
    pub fn delete_mcp_disabled_server(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "DELETE FROM mcp_disabled_servers WHERE name = ?",
            params![name],
        )?;
        Ok(())
    }

    /// Lists repository-scoped enabled-override MCP server names
    /// ordered by name (Go `ListMCPEnabledServers`).
    pub fn list_mcp_enabled_servers(&self) -> Result<Vec<String>, DbError> {
        self.list_mcp_override_names("SELECT name FROM mcp_enabled_servers ORDER BY name")
    }

    /// Records a repository-scoped enabled override (Go
    /// `InsertMCPEnabledServer`).
    pub fn insert_mcp_enabled_server(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT OR IGNORE INTO mcp_enabled_servers (name) VALUES (?)",
            params![name],
        )?;
        Ok(())
    }

    /// Drops a repository-scoped enabled override (Go
    /// `DeleteMCPEnabledServer`).
    pub fn delete_mcp_enabled_server(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "DELETE FROM mcp_enabled_servers WHERE name = ?",
            params![name],
        )?;
        Ok(())
    }

    fn list_mcp_override_names(&self, sql: &str) -> Result<Vec<String>, DbError> {
        let mut stmt = self.conn.prepare(sql)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get(0)?);
        }
        Ok(out)
    }

    /// Lists repository-scoped disabled skill names ordered by name
    /// (Go `ListSkillsDisabled`).
    pub fn list_skills_disabled(&self) -> Result<Vec<String>, DbError> {
        self.list_mcp_override_names("SELECT name FROM disabled_skills ORDER BY name")
    }

    /// Records a repository-scoped disabled skill override (Go
    /// `InsertSkillsDisabled`).
    pub fn insert_skill_disabled(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT OR IGNORE INTO disabled_skills (name) VALUES (?)",
            params![name],
        )?;
        Ok(())
    }

    /// Drops a repository-scoped disabled skill override (Go
    /// `DeleteSkillsDisabled`).
    pub fn delete_skill_disabled(&self, name: &str) -> Result<(), DbError> {
        self.conn
            .execute("DELETE FROM disabled_skills WHERE name = ?", params![name])?;
        Ok(())
    }

    /// Lists repository-scoped enabled-override skill names ordered by
    /// name (Go `ListSkillsEnabled`).
    pub fn list_skills_enabled(&self) -> Result<Vec<String>, DbError> {
        self.list_mcp_override_names("SELECT name FROM enabled_skills ORDER BY name")
    }

    /// Records a repository-scoped enabled skill override (Go
    /// `InsertSkillsEnabled`).
    pub fn insert_skill_enabled(&self, name: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT OR IGNORE INTO enabled_skills (name) VALUES (?)",
            params![name],
        )?;
        Ok(())
    }

    /// Drops a repository-scoped enabled skill override (Go
    /// `DeleteSkillsEnabled`).
    pub fn delete_skill_enabled(&self, name: &str) -> Result<(), DbError> {
        self.conn
            .execute("DELETE FROM enabled_skills WHERE name = ?", params![name])?;
        Ok(())
    }

    /// Applies Go's repository skill-override precedence in one
    /// transaction (`session.SetSkillDisabled`): disabling records the
    /// disabled row and drops any enabled row; enabling drops the
    /// disabled row and records an enabled row only when the merged
    /// config disables the skill.
    pub fn set_skill_disabled(
        &self,
        name: &str,
        disabled: bool,
        config_disabled: bool,
    ) -> Result<(), DbError> {
        let tx = self.conn.unchecked_transaction()?;
        if disabled {
            tx.execute(
                "INSERT OR IGNORE INTO disabled_skills (name) VALUES (?)",
                params![name],
            )?;
        } else {
            tx.execute("DELETE FROM disabled_skills WHERE name = ?", params![name])?;
        }
        if !disabled && config_disabled {
            tx.execute(
                "INSERT OR IGNORE INTO enabled_skills (name) VALUES (?)",
                params![name],
            )?;
        } else {
            tx.execute("DELETE FROM enabled_skills WHERE name = ?", params![name])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn update_session(&self, p: &UpdateSessionParams) -> Result<Session, DbError> {
        let sql = format!(
            "UPDATE sessions SET parent_session_id = ?, title = ?, message_count = ?, prompt_tokens = ?, completion_tokens = ?, cost = ?, summary_message_id = ?, channel = ?, directory = ?, updated_at = strftime('%s', 'now') WHERE id = ? RETURNING {SESSION_COLUMNS}"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let s = stmt.query_row(
            params![
                p.parent_session_id,
                p.title,
                p.message_count,
                p.prompt_tokens,
                p.completion_tokens,
                p.cost,
                p.summary_message_id,
                p.channel,
                p.directory,
                p.id
            ],
            Session::from_row,
        )?;
        Ok(s)
    }

    pub fn delete_session(&self, id: &str) -> Result<(), DbError> {
        self.conn
            .execute("DELETE FROM sessions WHERE id = ?", params![id])?;
        Ok(())
    }

    /// Updates only a session's working directory and returns the
    /// updated row. A missing session maps to Go's exact
    /// `sql: no rows in result set` error text.
    pub fn set_session_directory(
        &self,
        session_id: &str,
        directory: &str,
    ) -> Result<Session, DbError> {
        let sql =
            format!("UPDATE sessions SET directory = ? WHERE id = ? RETURNING {SESSION_COLUMNS}");
        let mut stmt = self.conn.prepare(&sql)?;
        match stmt.query_row(params![directory, session_id], Session::from_row) {
            Ok(session) => Ok(session),
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                Err(DbError::Message("sql: no rows in result set".to_string()))
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn create_message(&self, p: &CreateMessageParams) -> Result<Message, DbError> {
        let sql = format!(
            "INSERT INTO messages (id, session_id, role, parts, model, model_name, provider, is_summary_message, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, strftime('%s', 'now'), strftime('%s', 'now')) RETURNING {MESSAGE_COLUMNS}"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let m = stmt.query_row(
            params![
                p.id,
                p.session_id,
                p.role,
                p.parts,
                p.model,
                p.model_name,
                p.provider,
                p.is_summary_message
            ],
            Message::from_row,
        )?;
        Ok(m)
    }

    /// Rewrites one message row (streamed assistant updates),
    /// mirroring Go's `messages.Update`.
    pub fn update_message(&self, p: &UpdateMessageParams) -> Result<Message, DbError> {
        let sql = format!(
            "UPDATE messages SET role = ?, parts = ?, model = ?, model_name = ?, provider = ?, is_summary_message = ?, updated_at = strftime('%s', 'now') WHERE id = ? RETURNING {MESSAGE_COLUMNS}"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let result = stmt.query_row(
            params![
                p.role,
                p.parts,
                p.model,
                p.model_name,
                p.provider,
                p.is_summary_message,
                p.id
            ],
            Message::from_row,
        );
        match result {
            Ok(m) => Ok(m),
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                Err(DbError::Message(format!("message not found: {}", p.id)))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Messages from the summary onward (`ListMessagesBySessionFromSummary`):
    /// every message whose `created_at` is at or after the summary's.
    /// `created_at` has one-second resolution, so a few messages
    /// preceding the summary can come back too; the caller slices
    /// from the summary by id, mirroring Go's `ListFromSummary`.
    pub fn list_messages_by_session_from_summary(
        &self,
        session_id: &str,
        summary_message_id: &str,
    ) -> Result<Vec<Message>, DbError> {
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages m WHERE m.session_id = ? AND m.created_at >= (SELECT s.created_at FROM messages s WHERE s.id = ?) ORDER BY m.created_at ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![session_id, summary_message_id])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Message::from_row(row)?);
        }
        Ok(out)
    }

    /// Atomically updates only the title and usage counters,
    /// appending the usage deltas (Go `UpdateSessionTitleAndUsage`),
    /// but only when the row still carries `expected_title` and
    /// `expected_updated_at` — the title-generation guard: a manual
    /// rename landing while the model call was in flight changes
    /// the title (and bumps `updated_at`), so the generated title
    /// must not clobber it. Returns whether the row was updated.
    #[allow(clippy::too_many_arguments)]
    pub fn update_session_title_and_usage_if_unchanged(
        &self,
        id: &str,
        title: &str,
        expected_title: &str,
        expected_updated_at: i64,
        prompt_tokens_delta: i64,
        completion_tokens_delta: i64,
        cost_delta: f64,
    ) -> Result<bool, DbError> {
        let changed = self.conn.execute(
            "UPDATE sessions SET title = ?, prompt_tokens = prompt_tokens + ?, completion_tokens = completion_tokens + ?, cost = cost + ?, updated_at = strftime('%s', 'now') WHERE id = ? AND title = ? AND updated_at = ?",
            params![
                title,
                prompt_tokens_delta,
                completion_tokens_delta,
                cost_delta,
                id,
                expected_title,
                expected_updated_at
            ],
        )?;
        Ok(changed > 0)
    }

    pub fn list_messages(&self, session_id: &str) -> Result<Vec<Message>, DbError> {
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE session_id = ? ORDER BY created_at ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![session_id])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Message::from_row(row)?);
        }
        Ok(out)
    }

    /// User-role messages for one session, newest first, capped at
    /// 200 (Go `ListUserMessagesBySession`, backs prompt history).
    pub fn list_user_messages(&self, session_id: &str) -> Result<Vec<Message>, DbError> {
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE session_id = ? AND role = 'user' ORDER BY created_at DESC LIMIT 200"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![session_id])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Message::from_row(row)?);
        }
        Ok(out)
    }

    /// User-role messages across every root session, newest first,
    /// capped at 200. Child sessions are excluded: a subagent's task
    /// prompt is a user message the human never typed (Go
    /// `ListAllUserMessages`).
    pub fn list_all_user_messages(&self) -> Result<Vec<Message>, DbError> {
        let sql = "SELECT m.* FROM messages m JOIN sessions s ON s.id = m.session_id WHERE m.role = 'user' AND s.parent_session_id IS NULL ORDER BY m.created_at DESC LIMIT 200";
        let mut stmt = self.conn.prepare(sql)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Message::from_row(row)?);
        }
        Ok(out)
    }

    /// Records (or refreshes) a file read for a session.
    pub fn record_file_read(&self, session_id: &str, path: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT INTO read_files (session_id, path, read_at) VALUES (?, ?, strftime('%s', 'now')) ON CONFLICT(path, session_id) DO UPDATE SET read_at = excluded.read_at",
            params![session_id, path],
        )?;
        Ok(())
    }

    /// The Unix second a file was last read in a session, if ever.
    pub fn get_file_read(&self, session_id: &str, path: &str) -> Result<Option<i64>, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT read_at FROM read_files WHERE session_id = ? AND path = ? LIMIT 1")?;
        let mut rows = stmt.query(params![session_id, path])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    }

    /// Paths read in a session, newest read first (Go
    /// `ListSessionReadFiles`).
    pub fn list_session_read_files(&self, session_id: &str) -> Result<Vec<String>, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT path FROM read_files WHERE session_id = ? ORDER BY read_at DESC")?;
        let mut rows = stmt.query(params![session_id])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get(0)?);
        }
        Ok(out)
    }

    /// Lists stored worktree rows newest first, then by directory
    /// (Go `ListWorktrees`).
    pub fn list_worktrees(&self) -> Result<Vec<WorktreeRow>, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM worktrees ORDER BY created_at DESC, directory ASC")?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(WorktreeRow::from_row(row)?);
        }
        Ok(out)
    }

    /// Records or refreshes a managed worktree row (Go
    /// `UpsertWorktree`).
    pub fn upsert_worktree(&self, directory: &str, strategy: &str) -> Result<WorktreeRow, DbError> {
        let mut stmt = self.conn.prepare(
            "INSERT INTO worktrees (directory, strategy, created_at, updated_at) VALUES (?, ?, strftime('%s', 'now'), strftime('%s', 'now')) ON CONFLICT(directory) DO UPDATE SET strategy = excluded.strategy, updated_at = strftime('%s', 'now') RETURNING directory, strategy, created_at, updated_at",
        )?;
        Ok(stmt.query_row(params![directory, strategy], WorktreeRow::from_row)?)
    }

    /// Deletes a stored worktree row by directory (Go
    /// `DeleteWorktree`).
    pub fn delete_worktree(&self, directory: &str) -> Result<(), DbError> {
        self.conn.execute(
            "DELETE FROM worktrees WHERE directory = ?",
            params![directory],
        )?;
        Ok(())
    }

    pub fn pragma(&self, name: &str) -> Result<Value, DbError> {
        let mut stmt = self.conn.prepare(&format!("PRAGMA {name}"))?;
        let v = stmt.query_row([], |r| r.get::<_, Value>(0))?;
        Ok(v)
    }

    pub fn goose_version_count(&self) -> Result<i64, DbError> {
        let mut stmt = self.conn.prepare("SELECT count(*) FROM goose_db_version")?;
        Ok(stmt.query_row([], |r| r.get::<_, i64>(0))?)
    }

    pub fn goose_max_version(&self) -> Result<i64, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT MAX(version_id) FROM goose_db_version")?;
        Ok(stmt.query_row([], |r| r.get::<_, i64>(0))?)
    }

    pub fn table_exists(&self, name: &str) -> Result<bool, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?")?;
        let c: i64 = stmt.query_row(params![name], |r| r.get(0))?;
        Ok(c > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_db(tag: &str) -> (Db, PathBuf) {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-supervisor-dbunit-{}-{tag}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create db test dir");
        let db = open(&dir).expect("open db");
        (db, dir)
    }

    #[test]
    fn skill_override_lists_order_and_inserts_are_idempotent() {
        let (db, dir) = temp_db("lists");
        db.insert_skill_disabled("zeta").unwrap();
        db.insert_skill_disabled("alpha").unwrap();
        db.insert_skill_disabled("alpha").unwrap();
        assert_eq!(db.list_skills_disabled().unwrap(), ["alpha", "zeta"]);
        db.insert_skill_enabled("beta").unwrap();
        db.insert_skill_enabled("beta").unwrap();
        assert_eq!(db.list_skills_enabled().unwrap(), ["beta"]);
        db.delete_skill_disabled("alpha").unwrap();
        db.delete_skill_disabled("zeta").unwrap();
        db.delete_skill_enabled("beta").unwrap();
        assert!(db.list_skills_disabled().unwrap().is_empty());
        assert!(db.list_skills_enabled().unwrap().is_empty());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_skill_disabled_precedence_matrix() {
        let (db, dir) = temp_db("precedence");

        db.set_skill_disabled("a", true, false).unwrap();
        assert_eq!(db.list_skills_disabled().unwrap(), ["a"]);
        assert!(db.list_skills_enabled().unwrap().is_empty());

        db.set_skill_disabled("a", false, false).unwrap();
        assert!(db.list_skills_disabled().unwrap().is_empty());
        assert!(db.list_skills_enabled().unwrap().is_empty());

        db.set_skill_disabled("a", false, true).unwrap();
        assert!(db.list_skills_disabled().unwrap().is_empty());
        assert_eq!(db.list_skills_enabled().unwrap(), ["a"]);

        db.set_skill_disabled("a", true, true).unwrap();
        assert_eq!(db.list_skills_disabled().unwrap(), ["a"]);
        assert!(db.list_skills_enabled().unwrap().is_empty());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_session_directory_updates_only_directory_and_errors_like_go() {
        let (db, dir) = temp_db("set-session-dir");
        let created = db
            .create_session(&CreateSessionParams::new("s1", "title"))
            .expect("create session");
        assert_eq!(created.directory, None);

        let moved = db
            .set_session_directory("s1", "/repo/wt")
            .expect("set directory");
        assert_eq!(moved.id, "s1");
        assert_eq!(moved.title, "title");
        assert_eq!(moved.directory.as_deref(), Some("/repo/wt"));
        assert_eq!(moved.message_count, created.message_count);
        assert_eq!(moved.created_at, created.created_at);
        assert!(moved.updated_at >= created.updated_at);

        let missing = db
            .set_session_directory("missing", "/repo/wt")
            .expect_err("missing session must error");
        assert_eq!(missing.to_string(), "sql: no rows in result set");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
