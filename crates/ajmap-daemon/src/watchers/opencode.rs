//! Passive watcher adapter for **OpenCode** session stores.
//!
//! Supports:
//! 1. OpenCode's hierarchical JSON storage layout (`session/<proj>/<sid>.json`,
//!    `message/<sid>/<mid>.json`, `part/<mid>/<pid>.json`).
//! 2. Standalone JSON session files (`{ "id", "title", "directory", "messages": [...] }`).
//! 3. OpenCode SQLite databases (`opencode.db` / `*.db`): OpenCode 2.x's `session_v2`,
//!    `session_message` and `session_part` tables, or the older `session`/`message` tables.

use ajmap_protocol::{ContentPart, TokenUsage, ToolCall, ToolResult, TurnRole};
use chrono::{DateTime, TimeZone, Utc};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::state::{LocalState, WatcherCursor};
use crate::watchers::{
    collect_files_recursive, derive_title_from_text, AdeSessionAdapter, ParsedTurn, SessionDelta,
    WatcherError,
};

/// Passive session adapter for unmodified OpenCode installations.
#[derive(Debug, Default)]
pub struct OpenCodeAdapter;

impl OpenCodeAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl AdeSessionAdapter for OpenCodeAdapter {
    fn name(&self) -> &'static str {
        "opencode"
    }

    fn default_watch_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = Vec::new();
        if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
            dirs.push(PathBuf::from(xdg).join("opencode"));
        }
        if let Some(home) = std::env::var_os("HOME") {
            let h = PathBuf::from(home);
            dirs.push(h.join(".local").join("share").join("opencode"));
            dirs.push(h.join(".opencode"));
        }
        dirs
    }

    fn scan_once(
        &self,
        root: &Path,
        state: &LocalState,
    ) -> Result<Vec<SessionDelta>, WatcherError> {
        let mut deltas = Vec::new();

        // 1. Check for OpenCode hierarchical storage layout (`session/`, `message/`, `part/`).
        let storage_root = if root.join("storage").join("session").is_dir() {
            Some(root.join("storage"))
        } else if root.join("session").is_dir() {
            Some(root.to_path_buf())
        } else {
            None
        };

        if let Some(ref sroot) = storage_root {
            let session_files = collect_files_recursive(&sroot.join("session"), &|p| {
                p.extension().and_then(|e| e.to_str()) == Some("json")
            });
            for sf in session_files {
                let source_key = format!(
                    "opencode:{}",
                    std::fs::canonicalize(&sf)
                        .unwrap_or_else(|_| sf.clone())
                        .to_string_lossy()
                );
                let existing = state.get_cursor(&source_key)?;
                if let Some(delta) =
                    parse_hierarchical_session(sroot, &sf, existing.as_ref(), self.name())?
                {
                    deltas.push(delta);
                }
            }
        }

        // 2. Scan standalone JSON session files (outside `session/`, `message/`, `part/`).
        let json_files = collect_files_recursive(root, &|p| {
            if p.extension().and_then(|e| e.to_str()) != Some("json") {
                return false;
            }
            if let Some(ref sroot) = storage_root {
                if p.starts_with(sroot.join("session"))
                    || p.starts_with(sroot.join("message"))
                    || p.starts_with(sroot.join("part"))
                {
                    return false;
                }
            }
            true
        });
        for jf in json_files {
            let source_key = format!(
                "opencode:{}",
                std::fs::canonicalize(&jf)
                    .unwrap_or_else(|_| jf.clone())
                    .to_string_lossy()
            );
            let existing = state.get_cursor(&source_key)?;
            if let Some(delta) = self.parse_delta(&jf, existing.as_ref())? {
                deltas.push(delta);
            }
        }

        // 3. Scan SQLite databases (`*.db` / `*.sqlite`).
        let db_files = collect_files_recursive(root, &|p| {
            matches!(
                p.extension().and_then(|e| e.to_str()),
                Some("db") | Some("sqlite") | Some("sqlite3")
            )
        });
        for db in db_files {
            deltas.extend(scan_opencode_sqlite(&db, state, self.name())?);
        }

        Ok(deltas)
    }

    fn parse_delta(
        &self,
        path: &Path,
        existing_cursor: Option<&WatcherCursor>,
    ) -> Result<Option<SessionDelta>, WatcherError> {
        let raw = std::fs::read_to_string(path)?;
        let Ok(doc) = serde_json::from_str::<Value>(&raw) else {
            return Ok(None);
        };
        let Some(messages) = doc.get("messages").and_then(Value::as_array) else {
            return Ok(None);
        };

        let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let source_key = format!("opencode:{}", canonical.to_string_lossy());
        let mut cursor = existing_cursor
            .cloned()
            .unwrap_or_else(|| WatcherCursor::new(&source_key, self.name()));

        let mut seen_ids = load_seen_ids(&cursor.extra_json);
        let session_id = doc
            .get("id")
            .or_else(|| doc.get("sessionId"))
            .and_then(Value::as_str)
            .map(String::from)
            .unwrap_or_else(|| {
                path.file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("opencode-session")
                    .to_string()
            });
        let workspace_hint = doc
            .get("directory")
            .or_else(|| doc.get("cwd"))
            .and_then(Value::as_str)
            .map(PathBuf::from);
        let title = doc
            .get("title")
            .and_then(Value::as_str)
            .map(|t| derive_title_from_text(t, &session_id))
            .unwrap_or_else(|| format!("OpenCode: {session_id}"));

        let mut turns = Vec::new();
        for (idx, msg) in messages.iter().enumerate() {
            let msg_id = msg
                .get("id")
                .and_then(Value::as_str)
                .map(String::from)
                .unwrap_or_else(|| format!("idx-{idx}"));
            if seen_ids.contains(&msg_id) {
                continue;
            }
            if let Some(turn) = parse_opencode_message(msg, None) {
                seen_ids.insert(msg_id);
                turns.push(turn);
            }
        }

        if turns.is_empty() {
            return Ok(None);
        }

        cursor.offset = seen_ids.len() as u64;
        cursor.extra_json = save_seen_ids(&seen_ids);
        cursor.updated_at = Utc::now();

        Ok(Some(SessionDelta {
            source_key,
            ade: self.name().to_string(),
            session_id,
            title,
            workspace_hint,
            turns,
            memories: Vec::new(),
            metadata: Map::new(),
            next_cursor: cursor,
        }))
    }
}

fn parse_hierarchical_session(
    storage_root: &Path,
    session_file: &Path,
    existing_cursor: Option<&WatcherCursor>,
    ade: &str,
) -> Result<Option<SessionDelta>, WatcherError> {
    let raw = std::fs::read_to_string(session_file)?;
    let Ok(session_doc) = serde_json::from_str::<Value>(&raw) else {
        return Ok(None);
    };
    let Some(session_id) = session_doc.get("id").and_then(Value::as_str) else {
        return Ok(None);
    };

    let canonical =
        std::fs::canonicalize(session_file).unwrap_or_else(|_| session_file.to_path_buf());
    let source_key = format!("opencode:{}", canonical.to_string_lossy());
    let mut cursor = existing_cursor
        .cloned()
        .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));
    let mut seen_ids = load_seen_ids(&cursor.extra_json);

    let msg_dir = storage_root.join("message").join(session_id);
    if !msg_dir.is_dir() {
        return Ok(None);
    }

    let mut msg_files = collect_files_recursive(&msg_dir, &|p| {
        p.extension().and_then(|e| e.to_str()) == Some("json")
    });
    msg_files.sort();

    let mut turns = Vec::new();
    for mf in msg_files {
        let Ok(mraw) = std::fs::read_to_string(&mf) else {
            continue;
        };
        let Ok(mdoc) = serde_json::from_str::<Value>(&mraw) else {
            continue;
        };
        let msg_id = mdoc
            .get("id")
            .and_then(Value::as_str)
            .map(String::from)
            .unwrap_or_else(|| {
                mf.file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("msg")
                    .to_string()
            });
        if seen_ids.contains(&msg_id) {
            continue;
        }

        // Load sibling parts under `storage/part/<msg_id>/*.json` if present.
        let part_dir = storage_root.join("part").join(&msg_id);
        let mut parts_vec = Vec::new();
        if part_dir.is_dir() {
            let part_files = collect_files_recursive(&part_dir, &|p| {
                p.extension().and_then(|e| e.to_str()) == Some("json")
            });
            for pf in part_files {
                if let Ok(praw) = std::fs::read_to_string(&pf) {
                    if let Ok(pdoc) = serde_json::from_str::<Value>(&praw) {
                        parts_vec.push(pdoc);
                    }
                }
            }
        }

        if let Some(turn) = parse_opencode_message(&mdoc, Some(&parts_vec)) {
            seen_ids.insert(msg_id);
            turns.push(turn);
        }
    }

    if turns.is_empty() {
        return Ok(None);
    }

    let workspace_hint = session_doc
        .get("directory")
        .or_else(|| session_doc.get("cwd"))
        .and_then(Value::as_str)
        .map(PathBuf::from);
    let title = session_doc
        .get("title")
        .and_then(Value::as_str)
        .map(|t| derive_title_from_text(t, session_id))
        .unwrap_or_else(|| format!("OpenCode: {session_id}"));

    cursor.offset = seen_ids.len() as u64;
    cursor.extra_json = save_seen_ids(&seen_ids);
    cursor.updated_at = Utc::now();

    Ok(Some(SessionDelta {
        source_key,
        ade: ade.to_string(),
        session_id: session_id.to_string(),
        title,
        workspace_hint,
        turns,
        memories: Vec::new(),
        metadata: Map::new(),
        next_cursor: cursor,
    }))
}

fn scan_opencode_sqlite(
    db_path: &Path,
    state: &LocalState,
    ade: &str,
) -> Result<Vec<SessionDelta>, WatcherError> {
    let Ok(conn) = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return Ok(Vec::new());
    };

    // OpenCode 2.x keeps sessions in `session_v2`, messages in `session_message` and each
    // assistant message's content in `session_part`; earlier versions used `session`/`message`.
    let layout = if has_table(&conn, "session_v2") && has_table(&conn, "session_message") {
        SqliteLayout::V2 {
            parts: has_table(&conn, "session_part"),
        }
    } else if has_table(&conn, "session") && has_table(&conn, "message") {
        SqliteLayout::Legacy
    } else {
        if db_path.file_name().and_then(|n| n.to_str()) == Some("opencode.db") {
            tracing::warn!(
                db = %db_path.display(),
                "opencode.db has neither session_v2/session_message nor session/message tables; \
                 this OpenCode version's storage is not supported, nothing synced from it"
            );
        }
        return Ok(Vec::new());
    };

    let canonical = std::fs::canonicalize(db_path).unwrap_or_else(|_| db_path.to_path_buf());
    let session_table = match layout {
        SqliteLayout::V2 { .. } => "session_v2",
        SqliteLayout::Legacy => "session",
    };
    let mut stmt = conn.prepare(&format!(
        "SELECT id, COALESCE(title, ''), COALESCE(directory, '') FROM {session_table}"
    ))?;
    let sessions: Vec<(String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .filter_map(Result::ok)
        .collect();

    let mut deltas = Vec::new();
    for (sid, raw_title, directory) in sessions {
        let source_key = format!("opencode-sqlite:{}:{}", canonical.to_string_lossy(), sid);
        let mut cursor = state
            .get_cursor(&source_key)?
            .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));
        let mut seen_ids = load_seen_ids(&cursor.extra_json);

        let query = match layout {
            // `type` is the message's role (`user`, `assistant`) or an event such as `idle`,
            // which `parse_opencode_message` skips.
            SqliteLayout::V2 { .. } => {
                "SELECT id, type, data FROM session_message WHERE session_id = ?1 ORDER BY seq ASC"
            }
            SqliteLayout::Legacy => {
                "SELECT id, NULL, data FROM message WHERE session_id = ?1 ORDER BY time_created ASC, id ASC"
            }
        };
        let Ok(mut mstmt) = conn.prepare(query) else {
            continue;
        };
        let rows: Vec<(String, Option<String>, String)> = mstmt
            .query_map([&sid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .filter_map(Result::ok)
            .collect();

        let mut turns = Vec::new();
        for (mid, kind, data_json) in rows {
            if seen_ids.contains(&mid) {
                continue;
            }
            let Ok(mut mdoc) = serde_json::from_str::<Value>(&data_json) else {
                continue;
            };
            let mut parts = Vec::new();
            if let SqliteLayout::V2 { parts: has_parts } = layout {
                if let (Some(kind), Some(obj)) = (kind, mdoc.as_object_mut()) {
                    obj.insert("role".into(), Value::String(kind));
                }
                // An assistant message is written before it finishes streaming; take it once
                // it is complete, so a later scan doesn't miss the rest of its parts.
                let role = mdoc.get("role").and_then(Value::as_str);
                let completed = mdoc.pointer("/time/completed").is_some();
                if role == Some("assistant") && !completed {
                    continue;
                }
                if has_parts {
                    parts = message_parts(&conn, &mid)?;
                }
            }
            if let Some(turn) = parse_opencode_message(&mdoc, Some(&parts)) {
                seen_ids.insert(mid);
                turns.push(turn);
            }
        }

        if turns.is_empty() {
            continue;
        }

        cursor.offset = seen_ids.len() as u64;
        cursor.extra_json = save_seen_ids(&seen_ids);
        cursor.updated_at = Utc::now();

        deltas.push(SessionDelta {
            source_key,
            ade: ade.to_string(),
            session_id: sid.clone(),
            title: if raw_title.is_empty() {
                format!("OpenCode: {sid}")
            } else {
                derive_title_from_text(&raw_title, &sid)
            },
            workspace_hint: if directory.is_empty() {
                None
            } else {
                Some(PathBuf::from(directory))
            },
            turns,
            memories: Vec::new(),
            metadata: Map::new(),
            next_cursor: cursor,
        });
    }

    Ok(deltas)
}

#[derive(Debug, Clone, Copy)]
enum SqliteLayout {
    /// OpenCode 2.x: `session_v2`, `session_message`, and `session_part` when it exists.
    V2 { parts: bool },
    /// Earlier OpenCode: `session` and `message`, each message's parts inline in its JSON.
    Legacy,
}

fn has_table(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) = 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [name],
        |r| r.get(0),
    )
    .unwrap_or(false)
}

/// The `session_part` rows of one OpenCode 2.x message, in order, as JSON.
fn message_parts(conn: &Connection, message_id: &str) -> Result<Vec<Value>, WatcherError> {
    let mut stmt =
        conn.prepare("SELECT data FROM session_part WHERE message_id = ?1 ORDER BY ordinal ASC")?;
    let parts = stmt
        .query_map([message_id], |r| r.get::<_, String>(0))?
        .filter_map(Result::ok)
        .filter_map(|data| serde_json::from_str::<Value>(&data).ok())
        .collect();
    Ok(parts)
}

fn parse_opencode_message(msg: &Value, external_parts: Option<&[Value]>) -> Option<ParsedTurn> {
    let role = match msg.get("role").and_then(Value::as_str).unwrap_or("") {
        "user" => TurnRole::User,
        "assistant" => TurnRole::Assistant,
        "system" => TurnRole::System,
        "tool" => TurnRole::Tool,
        _ => return None,
    };

    let mut content_parts = Vec::new();
    let mut tool_calls = Vec::new();
    let mut tool_results = Vec::new();

    if let Some(text) = msg
        .get("content")
        .or_else(|| msg.get("text"))
        .and_then(Value::as_str)
    {
        if !text.is_empty() {
            content_parts.push(ContentPart::text(text.to_string()));
        }
    }

    let inline_parts = msg
        .get("parts")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let all_parts = inline_parts
        .iter()
        .chain(external_parts.unwrap_or(&[]).iter());

    for part in all_parts {
        let ptype = part.get("type").and_then(Value::as_str).unwrap_or("text");
        match ptype {
            "text" => {
                if let Some(t) = part.get("text").and_then(Value::as_str) {
                    if !t.is_empty() {
                        content_parts.push(ContentPart::text(t.to_string()));
                    }
                }
            }
            "reasoning" | "thinking" => {
                if let Some(t) = part.get("text").and_then(Value::as_str) {
                    if !t.is_empty() {
                        content_parts.push(ContentPart::Thinking {
                            text: t.to_string(),
                        });
                    }
                }
            }
            "tool" | "tool-invocation" | "tool_use" => {
                let id = part
                    .get("callID")
                    .or_else(|| part.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("call")
                    .to_string();
                let name = part
                    .get("tool")
                    .or_else(|| part.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string();
                let state_obj = part.get("state").unwrap_or(part);
                let arguments = state_obj
                    .get("input")
                    .or_else(|| part.get("arguments"))
                    .cloned()
                    .unwrap_or_else(|| Value::Object(Map::new()));
                tool_calls.push(ToolCall {
                    id: id.clone(),
                    name: name.clone(),
                    arguments,
                });
                if let Some(output) = state_obj.get("output").and_then(Value::as_str) {
                    let is_error = state_obj
                        .get("status")
                        .and_then(Value::as_str)
                        .map(|s| s == "error")
                        .unwrap_or(false);
                    tool_results.push(ToolResult {
                        tool_call_id: id,
                        name: Some(name),
                        is_error,
                        output: Some(output.to_string()),
                        blob_id: None,
                    });
                }
            }
            _ => {}
        }
    }

    if content_parts.is_empty() && tool_calls.is_empty() && tool_results.is_empty() {
        return None;
    }

    // `modelID` in older stores; OpenCode 2.x writes `model: { id, providerID }`.
    let model = msg
        .get("modelID")
        .or_else(|| msg.get("model"))
        .and_then(|m| m.as_str().or_else(|| m.get("id").and_then(Value::as_str)))
        .map(String::from);

    let token_usage = msg.get("tokens").and_then(|t| {
        let input = t.get("input").and_then(Value::as_u64)?;
        let output = t.get("output").and_then(Value::as_u64).unwrap_or(0);
        Some(TokenUsage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: t
                .get("cache")
                .and_then(|c| c.get("read"))
                .and_then(Value::as_u64),
            cache_write_tokens: t
                .get("cache")
                .and_then(|c| c.get("write"))
                .and_then(Value::as_u64),
            reasoning_tokens: t.get("reasoning").and_then(Value::as_u64),
        })
    });

    let created_at = msg
        .get("time")
        .and_then(|t| t.get("created"))
        .and_then(Value::as_i64)
        .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
        .or_else(|| {
            msg.get("timestamp")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc))
        });

    Some(ParsedTurn {
        role,
        content_parts,
        tool_calls,
        tool_results,
        model,
        token_usage,
        created_at,
    })
}

fn load_seen_ids(extra_json: &str) -> HashSet<String> {
    serde_json::from_str::<Value>(extra_json)
        .ok()
        .and_then(|v| v.get("seenIds").and_then(Value::as_array).cloned())
        .map(|arr| {
            arr.into_iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn save_seen_ids(seen: &HashSet<String>) -> String {
    let mut ids: Vec<&String> = seen.iter().collect();
    ids.sort();
    serde_json::json!({ "seenIds": ids }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An OpenCode 2.5.1 database holding one session, with rows shaped as 2.5.1 writes them.
    fn opencode_2_5_1_db(dir: &Path, assistant_completed: bool) -> PathBuf {
        let path = dir.join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(include_str!("fixtures/opencode_2_5_1.sql"))
            .unwrap();
        let completed = if assistant_completed {
            r#","completed":1797428897441"#
        } else {
            ""
        };
        conn.execute_batch(&format!(
            r#"INSERT INTO project (id, worktree, time_created, time_updated, sandboxes)
                   VALUES ('p1', '/work', 1, 1, '[]');
               INSERT INTO session_v2 (id, project_id, slug, directory, title, version, time_created, time_updated)
                   VALUES ('ses_1', 'p1', 'playful-wizard', '/work', 'Deploy notes', '2.5.1', 1, 1);
               INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
                   VALUES ('msg_u', 'ses_1', 'user', 4, 1, 1,
                           '{{"time":{{"created":1797428897354}},"text":"How do we deploy?","files":[]}}');
               INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
                   VALUES ('msg_a', 'ses_1', 'assistant', 7, 2, 2,
                           '{{"time":{{"created":1797428897387{completed}}},"agent":"build","model":{{"id":"mistral-large-3","providerID":"mistral"}},"content":[],"finish":"stop","tokens":{{"input":5,"output":3,"reasoning":0,"cache":{{"read":0,"write":0}}}}}}');
               INSERT INTO session_part (message_id, session_id, ordinal, type, time_created, time_updated, data)
                   VALUES ('msg_a', 'ses_1', 0, 'text', 2, 2, '{{"type":"text","text":"Run just deploy-prod."}}');
               INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
                   VALUES ('msg_i', 'ses_1', 'idle', 13, 3, 3,
                           '{{"time":{{"created":1797428897445}},"outcome":"succeeded"}}');"#
        ))
        .unwrap();
        path
    }

    #[test]
    fn an_opencode_2_5_1_database_syncs_its_conversation() {
        let tmp = tempfile::tempdir().unwrap();
        let db = opencode_2_5_1_db(tmp.path(), true);
        let state = LocalState::open_in_memory(tmp.path().join("ajmap")).unwrap();

        let deltas = scan_opencode_sqlite(&db, &state, "opencode").expect("scan a 2.5.1 database");

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert_eq!(d.session_id, "ses_1");
        assert_eq!(d.workspace_hint.as_deref(), Some(Path::new("/work")));
        assert_eq!(d.turns.len(), 2, "the idle event is not a turn");
        assert_eq!(d.turns[0].role, TurnRole::User);
        assert_eq!(d.turns[1].role, TurnRole::Assistant);
        assert!(matches!(
            &d.turns[1].content_parts[0],
            ContentPart::Text { text, .. } if text == "Run just deploy-prod."
        ));
        assert_eq!(d.turns[1].model.as_deref(), Some("mistral-large-3"));
    }

    #[test]
    fn an_assistant_message_still_streaming_waits_for_a_later_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let db = opencode_2_5_1_db(tmp.path(), false);
        let state = LocalState::open_in_memory(tmp.path().join("ajmap")).unwrap();

        let deltas = scan_opencode_sqlite(&db, &state, "opencode").expect("scan");

        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].turns.len(), 1);
        assert_eq!(deltas[0].turns[0].role, TurnRole::User);
    }

    #[test]
    fn an_older_opencode_database_with_session_and_message_tables_still_syncs() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            r#"CREATE TABLE session (id TEXT PRIMARY KEY, title TEXT, directory TEXT);
               CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
               INSERT INTO session VALUES ('s1', 'Old', '/old');
               INSERT INTO message VALUES ('m1', 's1', 1, '{"role":"user","content":"hello"}');"#,
        )
        .unwrap();
        drop(conn);
        let state = LocalState::open_in_memory(tmp.path().join("ajmap")).unwrap();

        let deltas = scan_opencode_sqlite(&path, &state, "opencode").expect("scan");

        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].turns.len(), 1);
    }
}
