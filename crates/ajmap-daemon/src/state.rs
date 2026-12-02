//! Local SQLite state database (`~/.ajmap/state.db` or `--state-dir/state.db`) for
//! watcher cursor checkpointing, deduplication across restarts, workspace-to-thread
//! bindings, and stable device identity.

use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// Errors returned by [`LocalState`].
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("I/O error initializing state directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Persisted incremental checkpoint for a single watched ADE session source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatcherCursor {
    /// Unique stable key identifying the watched file or session (e.g., `claude-code:/abs/path.jsonl`).
    pub source_key: String,
    /// Adapter name (`claude-code`, `opencode`, `hermes`, `generic`, etc.).
    pub ade: String,
    /// Byte offset (for append-only JSONL/log files) or row/count offset (for SQLite/JSON stores).
    pub offset: u64,
    /// Last seen turn sequence number synced to the server for this session.
    pub last_seq: u64,
    /// Remote Agent-JMAP `AgentThread.id` bound to this local session.
    pub thread_id: Option<String>,
    /// Remote `WorkspaceSnapshot.id` most recently captured for this session.
    pub latest_snapshot_id: Option<String>,
    /// Git tree SHA of the most recently captured snapshot (used for no-op dedup).
    pub last_tree_sha: Option<String>,
    /// Adapter-specific checkpoint metadata (e.g., set of already-synced message IDs or memory keys).
    pub extra_json: String,
    /// Timestamp of last checkpoint update.
    pub updated_at: DateTime<Utc>,
}

impl WatcherCursor {
    pub fn new(source_key: impl Into<String>, ade: impl Into<String>) -> Self {
        Self {
            source_key: source_key.into(),
            ade: ade.into(),
            offset: 0,
            last_seq: 0,
            thread_id: None,
            latest_snapshot_id: None,
            last_tree_sha: None,
            extra_json: "{}".to_string(),
            updated_at: Utc::now(),
        }
    }
}

/// Persisted binding between a local workspace directory and a remote `AgentThread`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBinding {
    pub workspace_path: String,
    pub thread_id: String,
    pub last_snapshot_id: Option<String>,
    pub last_tree_sha: Option<String>,
    pub repo_fingerprint: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Thread-safe local SQLite state manager for `ajmapd`.
#[derive(Clone)]
pub struct LocalState {
    conn: Arc<Mutex<Connection>>,
    state_dir: PathBuf,
}

impl std::fmt::Debug for LocalState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalState")
            .field("state_dir", &self.state_dir)
            .finish()
    }
}

impl LocalState {
    /// Returns the default state directory (`$HOME/.ajmap` or `./.ajmap`).
    pub fn default_state_dir() -> PathBuf {
        if let Some(home) = std::env::var_os("HOME") {
            PathBuf::from(home).join(".ajmap")
        } else {
            PathBuf::from(".ajmap")
        }
    }

    /// Opens (or initializes) `<state_dir>/state.db`.
    pub fn open_in_dir(state_dir: impl AsRef<Path>) -> Result<Self, StateError> {
        let dir = state_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let db_path = dir.join("state.db");
        let conn = Connection::open(&db_path)?;
        let state = Self {
            conn: Arc::new(Mutex::new(conn)),
            state_dir: dir,
        };
        state.init_schema()?;
        Ok(state)
    }

    /// Opens an ephemeral in-memory state DB (useful for unit tests) while using `temp_dir` for
    /// auxiliary files such as safety snapshots.
    pub fn open_in_memory(state_dir: impl AsRef<Path>) -> Result<Self, StateError> {
        let dir = state_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let conn = Connection::open_in_memory()?;
        let state = Self {
            conn: Arc::new(Mutex::new(conn)),
            state_dir: dir,
        };
        state.init_schema()?;
        Ok(state)
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// Directory where local safety snapshots are stored prior to destructive workspace restores.
    pub fn safety_snapshot_dir(&self) -> Result<PathBuf, StateError> {
        let dir = self.state_dir.join("safety-snapshots");
        std::fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    fn init_schema(&self) -> Result<(), StateError> {
        let conn = self.conn.lock().expect("state db lock");
        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watcher_cursors (
                source_key          TEXT PRIMARY KEY,
                ade                 TEXT NOT NULL,
                offset              INTEGER NOT NULL DEFAULT 0,
                last_seq            INTEGER NOT NULL DEFAULT 0,
                thread_id           TEXT,
                latest_snapshot_id  TEXT,
                last_tree_sha       TEXT,
                extra_json          TEXT NOT NULL DEFAULT '{}',
                updated_at          TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS workspace_bindings (
                workspace_path      TEXT PRIMARY KEY,
                thread_id           TEXT NOT NULL,
                last_snapshot_id    TEXT,
                last_tree_sha       TEXT,
                repo_fingerprint    TEXT,
                updated_at          TEXT NOT NULL
            );
            "#,
        )?;
        Ok(())
    }

    /// Returns a stable device identifier persisted in `meta`, generating one if absent.
    pub fn device_id(&self, override_id: Option<&str>) -> Result<String, StateError> {
        if let Some(id) = override_id {
            if !id.trim().is_empty() {
                return Ok(id.to_string());
            }
        }
        let conn = self.conn.lock().expect("state db lock");
        if let Some(existing) = conn
            .query_row("SELECT value FROM meta WHERE key = 'device_id'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        {
            return Ok(existing);
        }
        let generated = format!("dev_{}", Uuid::new_v4().simple());
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('device_id', ?1)",
            params![generated],
        )?;
        Ok(generated)
    }

    /// Loads a persisted watcher cursor for `source_key`, if present.
    pub fn get_cursor(&self, source_key: &str) -> Result<Option<WatcherCursor>, StateError> {
        let conn = self.conn.lock().expect("state db lock");
        let row = conn
            .query_row(
                "SELECT source_key, ade, offset, last_seq, thread_id, latest_snapshot_id, last_tree_sha, extra_json, updated_at
                 FROM watcher_cursors WHERE source_key = ?1",
                params![source_key],
                |r| {
                    let ts: String = r.get(8)?;
                    let updated_at = DateTime::parse_from_rfc3339(&ts)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now());
                    Ok(WatcherCursor {
                        source_key: r.get(0)?,
                        ade: r.get(1)?,
                        offset: r.get::<_, i64>(2)? as u64,
                        last_seq: r.get::<_, i64>(3)? as u64,
                        thread_id: r.get(4)?,
                        latest_snapshot_id: r.get(5)?,
                        last_tree_sha: r.get(6)?,
                        extra_json: r.get(7)?,
                        updated_at,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Upserts a watcher cursor atomically.
    pub fn upsert_cursor(&self, cursor: &WatcherCursor) -> Result<(), StateError> {
        let conn = self.conn.lock().expect("state db lock");
        conn.execute(
            "INSERT INTO watcher_cursors
                (source_key, ade, offset, last_seq, thread_id, latest_snapshot_id, last_tree_sha, extra_json, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(source_key) DO UPDATE SET
                ade = excluded.ade,
                offset = excluded.offset,
                last_seq = excluded.last_seq,
                thread_id = excluded.thread_id,
                latest_snapshot_id = excluded.latest_snapshot_id,
                last_tree_sha = excluded.last_tree_sha,
                extra_json = excluded.extra_json,
                updated_at = excluded.updated_at",
            params![
                cursor.source_key,
                cursor.ade,
                cursor.offset as i64,
                cursor.last_seq as i64,
                cursor.thread_id,
                cursor.latest_snapshot_id,
                cursor.last_tree_sha,
                cursor.extra_json,
                cursor.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(())
    }

    /// Lists all persisted watcher cursors.
    pub fn list_cursors(&self) -> Result<Vec<WatcherCursor>, StateError> {
        let conn = self.conn.lock().expect("state db lock");
        let mut stmt = conn.prepare(
            "SELECT source_key, ade, offset, last_seq, thread_id, latest_snapshot_id, last_tree_sha, extra_json, updated_at
             FROM watcher_cursors ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            let ts: String = r.get(8)?;
            let updated_at = DateTime::parse_from_rfc3339(&ts)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            Ok(WatcherCursor {
                source_key: r.get(0)?,
                ade: r.get(1)?,
                offset: r.get::<_, i64>(2)? as u64,
                last_seq: r.get::<_, i64>(3)? as u64,
                thread_id: r.get(4)?,
                latest_snapshot_id: r.get(5)?,
                last_tree_sha: r.get(6)?,
                extra_json: r.get(7)?,
                updated_at,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Canonicalizes a workspace path into a consistent string key.
    pub fn normalize_workspace_key(path: &Path) -> String {
        std::fs::canonicalize(path)
            .unwrap_or_else(|_| path.to_path_buf())
            .to_string_lossy()
            .into_owned()
    }

    /// Reads the workspace binding for `workspace_path`, if attached.
    pub fn get_workspace_binding(
        &self,
        workspace_path: &Path,
    ) -> Result<Option<WorkspaceBinding>, StateError> {
        let key = Self::normalize_workspace_key(workspace_path);
        let conn = self.conn.lock().expect("state db lock");
        let row = conn
            .query_row(
                "SELECT workspace_path, thread_id, last_snapshot_id, last_tree_sha, repo_fingerprint, updated_at
                 FROM workspace_bindings WHERE workspace_path = ?1",
                params![key],
                |r| {
                    let ts: String = r.get(5)?;
                    let updated_at = DateTime::parse_from_rfc3339(&ts)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now());
                    Ok(WorkspaceBinding {
                        workspace_path: r.get(0)?,
                        thread_id: r.get(1)?,
                        last_snapshot_id: r.get(2)?,
                        last_tree_sha: r.get(3)?,
                        repo_fingerprint: r.get(4)?,
                        updated_at,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Upserts a workspace binding.
    pub fn upsert_workspace_binding(&self, binding: &WorkspaceBinding) -> Result<(), StateError> {
        let conn = self.conn.lock().expect("state db lock");
        conn.execute(
            "INSERT INTO workspace_bindings
                (workspace_path, thread_id, last_snapshot_id, last_tree_sha, repo_fingerprint, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(workspace_path) DO UPDATE SET
                thread_id = excluded.thread_id,
                last_snapshot_id = excluded.last_snapshot_id,
                last_tree_sha = excluded.last_tree_sha,
                repo_fingerprint = excluded.repo_fingerprint,
                updated_at = excluded.updated_at",
            params![
                binding.workspace_path,
                binding.thread_id,
                binding.last_snapshot_id,
                binding.last_tree_sha,
                binding.repo_fingerprint,
                binding.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(())
    }
}
