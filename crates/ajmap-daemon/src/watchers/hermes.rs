//! Passive watcher adapter for **Hermes Agent** sessions and memory stores.
//!
//! Supports both:
//! 1. Hermes SQLite databases (`~/.hermes/state.db` / `*.db` with `sessions`/`messages` and
//!    optional `memories` tables).
//! 2. Hermes JSONL session & memory exports (`*.jsonl` with conversation turns and
//!    `type: "memory"` entries).

use ajmap_protocol::{ContentPart, MemoryScope, ToolCall, ToolResult, TurnRole};
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Map, Value};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::state::{LocalState, WatcherCursor};
use crate::watchers::{
    collect_files_recursive, derive_title_from_text, AdeSessionAdapter, ParsedMemory, ParsedTurn,
    SessionDelta, WatcherError,
};

/// Passive session & memory adapter for unmodified Hermes Agent instances.
#[derive(Debug, Default)]
pub struct HermesAdapter;

impl HermesAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl AdeSessionAdapter for HermesAdapter {
    fn name(&self) -> &'static str {
        "hermes"
    }

    fn default_watch_dirs(&self) -> Vec<PathBuf> {
        if let Some(home) = std::env::var_os("HOME") {
            vec![PathBuf::from(home).join(".hermes")]
        } else {
            Vec::new()
        }
    }

    fn scan_once(
        &self,
        root: &Path,
        state: &LocalState,
    ) -> Result<Vec<SessionDelta>, WatcherError> {
        let mut deltas = Vec::new();

        // 1. Scan Hermes SQLite databases.
        let db_files = collect_files_recursive(root, &|p| {
            matches!(
                p.extension().and_then(|e| e.to_str()),
                Some("db") | Some("sqlite") | Some("sqlite3")
            )
        });
        for db in db_files {
            deltas.extend(scan_hermes_sqlite(&db, state, self.name())?);
        }

        // 2. Scan Hermes JSONL exports.
        let jsonl_files = collect_files_recursive(root, &|p| {
            p.extension().and_then(|e| e.to_str()) == Some("jsonl")
        });
        for jf in jsonl_files {
            let source_key = format!(
                "hermes:{}",
                std::fs::canonicalize(&jf)
                    .unwrap_or_else(|_| jf.clone())
                    .to_string_lossy()
            );
            let existing = state.get_cursor(&source_key)?;
            if let Some(delta) = self.parse_delta(&jf, existing.as_ref())? {
                deltas.push(delta);
            }
        }

        Ok(deltas)
    }

    fn parse_delta(
        &self,
        path: &Path,
        existing_cursor: Option<&WatcherCursor>,
    ) -> Result<Option<SessionDelta>, WatcherError> {
        let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let source_key = format!("hermes:{}", canonical.to_string_lossy());
        let file_len = std::fs::metadata(path)?.len();

        let mut cursor = existing_cursor
            .cloned()
            .unwrap_or_else(|| WatcherCursor::new(&source_key, self.name()));
        if file_len < cursor.offset {
            cursor.offset = 0;
        }
        if file_len == cursor.offset {
            return Ok(None);
        }

        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(cursor.offset))?;
        let mut reader = BufReader::new(file);

        let mut session_id = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("hermes-session")
            .to_string();
        let mut title: Option<String> = None;
        let mut workspace_hint: Option<PathBuf> = None;
        let mut turns = Vec::new();
        let mut memories = Vec::new();
        let mut bytes_consumed = cursor.offset;
        let mut line = String::new();

        loop {
            line.clear();
            let n = reader.read_line(&mut line)?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                bytes_consumed += n as u64;
                continue;
            }
            let entry: Value = match serde_json::from_str(trimmed) {
                Ok(v) => {
                    bytes_consumed += n as u64;
                    v
                }
                Err(_) => {
                    if !line.ends_with('\n') {
                        break;
                    }
                    bytes_consumed += n as u64;
                    continue;
                }
            };

            if let Some(sid) = entry
                .get("session_id")
                .or_else(|| entry.get("sessionId"))
                .and_then(Value::as_str)
            {
                session_id = sid.to_string();
            }
            if let Some(ws) = entry
                .get("workspace")
                .or_else(|| entry.get("cwd"))
                .and_then(Value::as_str)
            {
                workspace_hint = Some(PathBuf::from(ws));
            }
            if let Some(t) = entry.get("title").and_then(Value::as_str) {
                title = Some(derive_title_from_text(t, &session_id));
            }

            let kind = entry
                .get("type")
                .or_else(|| entry.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if kind == "memory" {
                if let Some(mem) = parse_hermes_memory(&entry) {
                    memories.push(mem);
                }
                continue;
            }

            if let Some(turn) = parse_hermes_turn(&entry) {
                if title.is_none() && turn.role == TurnRole::User {
                    if let Some(ContentPart::Text { text }) = turn.content_parts.first() {
                        title = Some(derive_title_from_text(text, &session_id));
                    }
                }
                turns.push(turn);
            }
        }

        if turns.is_empty() && memories.is_empty() {
            return Ok(None);
        }

        cursor.offset = bytes_consumed;
        cursor.updated_at = Utc::now();

        Ok(Some(SessionDelta {
            source_key,
            ade: self.name().to_string(),
            session_id: session_id.clone(),
            title: title.unwrap_or_else(|| format!("Hermes: {session_id}")),
            workspace_hint,
            turns,
            memories,
            metadata: Map::new(),
            next_cursor: cursor,
        }))
    }
}

fn table_has_column(conn: &Connection, table: &str, column: &str) -> bool {
    conn.prepare(&format!(
        "SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1"
    ))
    .and_then(|mut stmt| stmt.exists([column]))
    .unwrap_or(false)
}

fn scan_hermes_sqlite(
    db_path: &Path,
    state: &LocalState,
    ade: &str,
) -> Result<Vec<SessionDelta>, WatcherError> {
    let Ok(conn) = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return Ok(Vec::new());
    };

    let has_sessions: bool = conn
        .query_row(
            "SELECT COUNT(*) = 2 FROM sqlite_master WHERE type='table' AND name IN ('sessions', 'messages')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(false);
    let has_memories: bool = conn
        .query_row(
            "SELECT COUNT(*) = 1 FROM sqlite_master WHERE type='table' AND name = 'memories'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(false);

    if !has_sessions && !has_memories {
        return Ok(Vec::new());
    }

    let canonical = std::fs::canonicalize(db_path).unwrap_or_else(|_| db_path.to_path_buf());
    let mut deltas = Vec::new();

    if has_sessions {
        // Hermes moved `model` from `messages` to `sessions`; read it from wherever this
        // database keeps it, and leave it unset when neither table has it.
        let model_expr = if table_has_column(&conn, "messages", "model") {
            "COALESCE(m.model, '')"
        } else if table_has_column(&conn, "sessions", "model") {
            "COALESCE(s.model, '')"
        } else {
            "''"
        };
        let mut sstmt = conn.prepare("SELECT id, COALESCE(title, '') FROM sessions")?;
        let sessions: Vec<(String, String)> = sstmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .filter_map(Result::ok)
            .collect();

        for (sid, raw_title) in sessions {
            let source_key = format!("hermes-sqlite:{}:{}", canonical.to_string_lossy(), sid);
            let mut cursor = state
                .get_cursor(&source_key)?
                .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));

            let mut mstmt = conn.prepare(&format!(
                "SELECT m.rowid, m.role, COALESCE(m.content, ''), {model_expr}
                 FROM messages m JOIN sessions s ON s.id = m.session_id
                 WHERE m.session_id = ?1 AND m.rowid > ?2 ORDER BY m.rowid ASC"
            ))?;
            let rows: Vec<(i64, String, String, String)> = mstmt
                .query_map(rusqlite::params![&sid, cursor.offset as i64], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?
                .filter_map(Result::ok)
                .collect();

            if rows.is_empty() {
                continue;
            }

            let mut max_rowid = cursor.offset;
            let mut turns = Vec::new();
            for (rowid, role_s, content, model_s) in rows {
                max_rowid = max_rowid.max(rowid as u64);
                let role = match role_s.as_str() {
                    "user" => TurnRole::User,
                    "assistant" => TurnRole::Assistant,
                    "system" => TurnRole::System,
                    "tool" => TurnRole::Tool,
                    _ => continue,
                };
                turns.push(ParsedTurn {
                    role,
                    content_parts: vec![ContentPart::text(content)],
                    tool_calls: Vec::new(),
                    tool_results: Vec::new(),
                    model: if model_s.is_empty() {
                        None
                    } else {
                        Some(model_s)
                    },
                    token_usage: None,
                    created_at: Some(Utc::now()),
                });
            }

            if turns.is_empty() {
                continue;
            }

            cursor.offset = max_rowid;
            cursor.updated_at = Utc::now();

            deltas.push(SessionDelta {
                source_key,
                ade: ade.to_string(),
                session_id: sid.clone(),
                title: if raw_title.is_empty() {
                    format!("Hermes: {sid}")
                } else {
                    derive_title_from_text(&raw_title, &sid)
                },
                workspace_hint: None,
                turns,
                memories: Vec::new(),
                metadata: Map::new(),
                next_cursor: cursor,
            });
        }
    }

    if has_memories {
        let source_key = format!("hermes-memories:{}", canonical.to_string_lossy());
        let mut cursor = state
            .get_cursor(&source_key)?
            .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));

        if let Ok(mut mstmt) = conn.prepare(
            "SELECT rowid, COALESCE(scope, 'personal'), COALESCE(namespace, 'hermes'), key, content
             FROM memories WHERE rowid > ?1 ORDER BY rowid ASC",
        ) {
            let rows: Vec<(i64, String, String, String, String)> = mstmt
                .query_map([cursor.offset as i64], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .filter_map(Result::ok)
                .collect();

            if !rows.is_empty() {
                let mut max_rowid = cursor.offset;
                let mut memories = Vec::new();
                for (rowid, scope_s, namespace, key, content) in rows {
                    max_rowid = max_rowid.max(rowid as u64);
                    memories.push(ParsedMemory {
                        scope: parse_scope(&scope_s),
                        namespace,
                        key,
                        content,
                        tags: vec!["hermes".to_string()],
                    });
                }
                cursor.offset = max_rowid;
                cursor.updated_at = Utc::now();
                deltas.push(SessionDelta {
                    source_key,
                    ade: ade.to_string(),
                    session_id: "hermes-memory-sync".to_string(),
                    title: "Hermes Memory Store".to_string(),
                    workspace_hint: None,
                    turns: Vec::new(),
                    memories,
                    metadata: Map::new(),
                    next_cursor: cursor,
                });
            }
        }
    }

    Ok(deltas)
}

fn parse_hermes_memory(entry: &Value) -> Option<ParsedMemory> {
    let key = entry.get("key").and_then(Value::as_str)?.to_string();
    let content = entry
        .get("content")
        .or_else(|| entry.get("value"))
        .and_then(Value::as_str)?
        .to_string();
    let scope = entry
        .get("scope")
        .and_then(Value::as_str)
        .map(parse_scope)
        .unwrap_or(MemoryScope::Personal);
    let namespace = entry
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or("hermes")
        .to_string();
    let tags = entry
        .get("tags")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_else(|| vec!["hermes".to_string()]);
    Some(ParsedMemory {
        scope,
        namespace,
        key,
        content,
        tags,
    })
}

fn parse_hermes_turn(entry: &Value) -> Option<ParsedTurn> {
    let role = match entry.get("role").and_then(Value::as_str)? {
        "user" => TurnRole::User,
        "assistant" => TurnRole::Assistant,
        "system" => TurnRole::System,
        "tool" => TurnRole::Tool,
        _ => return None,
    };
    let mut content_parts = Vec::new();
    if let Some(text) = entry
        .get("content")
        .or_else(|| entry.get("text"))
        .and_then(Value::as_str)
    {
        if !text.is_empty() {
            content_parts.push(ContentPart::text(text.to_string()));
        }
    }
    let mut tool_calls = Vec::new();
    if let Some(calls) = entry.get("tool_calls").and_then(Value::as_array) {
        for c in calls {
            let id = c
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("call")
                .to_string();
            let name = c
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let arguments = c
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| Value::Object(Map::new()));
            tool_calls.push(ToolCall {
                id,
                name,
                arguments,
            });
        }
    }
    let mut tool_results = Vec::new();
    if let Some(results) = entry.get("tool_results").and_then(Value::as_array) {
        for r in results {
            tool_results.push(ToolResult {
                tool_call_id: r
                    .get("tool_call_id")
                    .or_else(|| r.get("toolCallId"))
                    .and_then(Value::as_str)
                    .unwrap_or("call")
                    .to_string(),
                name: r.get("name").and_then(Value::as_str).map(String::from),
                is_error: r.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                output: r.get("output").and_then(Value::as_str).map(String::from),
                blob_id: None,
            });
        }
    }

    if content_parts.is_empty() && tool_calls.is_empty() && tool_results.is_empty() {
        return None;
    }

    let created_at = entry
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));

    Some(ParsedTurn {
        role,
        content_parts,
        tool_calls,
        tool_results,
        model: entry.get("model").and_then(Value::as_str).map(String::from),
        token_usage: None,
        created_at,
    })
}

fn parse_scope(s: &str) -> MemoryScope {
    match s.to_lowercase().as_str() {
        "project" => MemoryScope::Project,
        "org" | "organization" => MemoryScope::Org,
        _ => MemoryScope::Personal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hermes_db(dir: &Path, schema: &str) -> PathBuf {
        let path = dir.join("state.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(schema).unwrap();
        path
    }

    #[test]
    fn a_hermes_2e0157_database_syncs_its_turns_with_the_session_model() {
        let tmp = tempfile::tempdir().unwrap();
        let db = hermes_db(tmp.path(), include_str!("fixtures/hermes_2e0157.sql"));
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "INSERT INTO sessions (id, source, model, title, started_at)
                 VALUES ('s1', 'cli', 'mistral-large-3', 'Deploy notes', 1.0);
             INSERT INTO messages (session_id, role, content, timestamp)
                 VALUES ('s1', 'user', 'How do we deploy?', 1.0);
             INSERT INTO messages (session_id, role, content, tool_calls, timestamp)
                 VALUES ('s1', 'assistant', NULL, '[]', 2.0);
             INSERT INTO messages (session_id, role, content, timestamp)
                 VALUES ('s1', 'assistant', 'Run just deploy-prod.', 3.0);",
        )
        .unwrap();
        drop(conn);

        let state = LocalState::open_in_memory(tmp.path().join("ajmap")).unwrap();
        let deltas = scan_hermes_sqlite(&db, &state, "hermes").expect("scan a 2e0157 database");

        assert_eq!(deltas.len(), 1);
        let turns = &deltas[0].turns;
        assert_eq!(
            turns.len(),
            3,
            "a row with NULL content is kept, not dropped"
        );
        assert_eq!(turns[0].role, TurnRole::User);
        assert_eq!(turns[2].model.as_deref(), Some("mistral-large-3"));
        assert_eq!(deltas[0].next_cursor.offset, 3);
    }

    #[test]
    fn an_older_hermes_database_with_a_per_message_model_still_syncs() {
        let tmp = tempfile::tempdir().unwrap();
        let db = hermes_db(
            tmp.path(),
            "CREATE TABLE sessions (id TEXT PRIMARY KEY, title TEXT);
             CREATE TABLE messages (session_id TEXT, role TEXT, content TEXT, model TEXT);
             INSERT INTO sessions VALUES ('s1', NULL);
             INSERT INTO messages VALUES ('s1', 'assistant', 'hi', 'gpt-x');",
        );

        let state = LocalState::open_in_memory(tmp.path().join("ajmap")).unwrap();
        let deltas = scan_hermes_sqlite(&db, &state, "hermes").expect("scan an older database");

        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].turns[0].model.as_deref(), Some("gpt-x"));
    }
}
