//! Zero-config **Generic JSONL & Markdown Transcript Adapter** for any custom ADE or CLI tool.
//!
//! - **JSONL (`*.jsonl`)**: Any line-delimited JSON transcript with `{ "role", "content"|"text", ... }`.
//! - **Markdown (`*.md` / `*.markdown`)**: Sections headed by `## User` / `## Assistant` /
//!   `### User` / `### Assistant` / `**User:**` / `**Assistant:**`.

use ajmap_protocol::{ContentPart, ToolCall, ToolResult, TurnRole};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::state::{LocalState, WatcherCursor};
use crate::watchers::{
    collect_files_recursive, derive_title_from_text, AdeSessionAdapter, ParsedTurn, SessionDelta,
    WatcherError,
};

/// Drop-in zero-config adapter for any custom ADE or CLI writing JSONL or Markdown transcripts.
#[derive(Debug, Default)]
pub struct GenericTranscriptAdapter;

impl GenericTranscriptAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl AdeSessionAdapter for GenericTranscriptAdapter {
    fn name(&self) -> &'static str {
        "generic"
    }

    fn default_watch_dirs(&self) -> Vec<PathBuf> {
        if let Some(home) = std::env::var_os("HOME") {
            vec![PathBuf::from(home).join(".ajmap").join("transcripts")]
        } else {
            Vec::new()
        }
    }

    fn scan_once(
        &self,
        root: &Path,
        state: &LocalState,
    ) -> Result<Vec<SessionDelta>, WatcherError> {
        let files = collect_files_recursive(root, &|p| {
            matches!(
                p.extension().and_then(|e| e.to_str()),
                Some("jsonl") | Some("md") | Some("markdown")
            )
        });
        let mut deltas = Vec::new();
        for path in files {
            let source_key = format!(
                "generic:{}",
                std::fs::canonicalize(&path)
                    .unwrap_or_else(|_| path.clone())
                    .to_string_lossy()
            );
            let existing = state.get_cursor(&source_key)?;
            if let Some(delta) = self.parse_delta(&path, existing.as_ref())? {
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
        match path.extension().and_then(|e| e.to_str()) {
            Some("jsonl") => parse_generic_jsonl(path, existing_cursor, self.name()),
            Some("md") | Some("markdown") => {
                parse_generic_markdown(path, existing_cursor, self.name())
            }
            _ => Ok(None),
        }
    }
}

fn parse_generic_jsonl(
    path: &Path,
    existing_cursor: Option<&WatcherCursor>,
    ade: &str,
) -> Result<Option<SessionDelta>, WatcherError> {
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let source_key = format!("generic:{}", canonical.to_string_lossy());
    let file_len = std::fs::metadata(path)?.len();

    let mut cursor = existing_cursor
        .cloned()
        .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));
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
        .unwrap_or("transcript")
        .to_string();
    let mut title: Option<String> = None;
    let mut workspace_hint: Option<PathBuf> = None;
    let mut custom_ade = ade.to_string();
    let mut turns = Vec::new();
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
            .or_else(|| entry.get("threadId"))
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
        if let Some(a) = entry
            .get("sourceAde")
            .or_else(|| entry.get("ade"))
            .and_then(Value::as_str)
        {
            if !a.is_empty() {
                custom_ade = a.to_string();
            }
        }
        if let Some(t) = entry.get("title").and_then(Value::as_str) {
            title = Some(derive_title_from_text(t, &session_id));
        }

        let Some(role_str) = entry.get("role").and_then(Value::as_str) else {
            continue;
        };
        let role = match role_str.to_lowercase().as_str() {
            "user" | "human" => TurnRole::User,
            "assistant" | "agent" | "model" => TurnRole::Assistant,
            "system" => TurnRole::System,
            "tool" => TurnRole::Tool,
            _ => continue,
        };

        let mut content_parts = Vec::new();
        if let Some(t) = entry.get("thinking").and_then(Value::as_str) {
            if !t.is_empty() {
                content_parts.push(ContentPart::Thinking {
                    text: t.to_string(),
                });
            }
        }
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
        if let Some(calls) = entry
            .get("tool_calls")
            .or_else(|| entry.get("toolCalls"))
            .and_then(Value::as_array)
        {
            for c in calls {
                tool_calls.push(ToolCall {
                    id: c
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("call")
                        .to_string(),
                    name: c
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string(),
                    arguments: c
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| Value::Object(Map::new())),
                });
            }
        }

        let mut tool_results = Vec::new();
        if let Some(results) = entry
            .get("tool_results")
            .or_else(|| entry.get("toolResults"))
            .and_then(Value::as_array)
        {
            for r in results {
                tool_results.push(ToolResult {
                    tool_call_id: r
                        .get("tool_call_id")
                        .or_else(|| r.get("toolCallId"))
                        .and_then(Value::as_str)
                        .unwrap_or("call")
                        .to_string(),
                    name: r.get("name").and_then(Value::as_str).map(String::from),
                    is_error: r
                        .get("is_error")
                        .or_else(|| r.get("isError"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    output: r.get("output").and_then(Value::as_str).map(String::from),
                    blob_id: None,
                });
            }
        }

        if content_parts.is_empty() && tool_calls.is_empty() && tool_results.is_empty() {
            continue;
        }

        if title.is_none() && role == TurnRole::User {
            if let Some(ContentPart::Text { text }) = content_parts.first() {
                title = Some(derive_title_from_text(text, &session_id));
            }
        }

        let created_at = entry
            .get("timestamp")
            .or_else(|| entry.get("createdAt"))
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc));

        turns.push(ParsedTurn {
            role,
            content_parts,
            tool_calls,
            tool_results,
            model: entry.get("model").and_then(Value::as_str).map(String::from),
            token_usage: None,
            created_at,
        });
    }

    if turns.is_empty() {
        return Ok(None);
    }

    cursor.offset = bytes_consumed;
    cursor.updated_at = Utc::now();

    Ok(Some(SessionDelta {
        source_key,
        ade: custom_ade,
        session_id: session_id.clone(),
        title: title.unwrap_or_else(|| format!("Transcript: {session_id}")),
        workspace_hint,
        turns,
        memories: Vec::new(),
        metadata: Map::new(),
        next_cursor: cursor,
    }))
}

fn parse_generic_markdown(
    path: &Path,
    existing_cursor: Option<&WatcherCursor>,
    ade: &str,
) -> Result<Option<SessionDelta>, WatcherError> {
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let source_key = format!("generic:{}", canonical.to_string_lossy());
    let content = std::fs::read_to_string(path)?;

    let mut cursor = existing_cursor
        .cloned()
        .unwrap_or_else(|| WatcherCursor::new(&source_key, ade));

    let session_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("markdown-transcript")
        .to_string();

    let mut title: Option<String> = None;
    let mut parsed_turns: Vec<ParsedTurn> = Vec::new();
    let mut current_role: Option<TurnRole> = None;
    let mut current_buf = String::new();

    let flush = |role_opt: &mut Option<TurnRole>, buf: &mut String, out: &mut Vec<ParsedTurn>| {
        if let Some(role) = role_opt.take() {
            let trimmed = buf.trim().to_string();
            buf.clear();
            if !trimmed.is_empty() {
                out.push(ParsedTurn {
                    role,
                    content_parts: vec![ContentPart::text(trimmed)],
                    tool_calls: Vec::new(),
                    tool_results: Vec::new(),
                    model: None,
                    token_usage: None,
                    created_at: None,
                });
            }
        }
    };

    for line in content.lines() {
        let trimmed = line.trim();
        if title.is_none() && trimmed.starts_with("# ") {
            title = Some(derive_title_from_text(
                trimmed.trim_start_matches("# "),
                &session_id,
            ));
            continue;
        }
        if let Some((role, inline_rest)) = detect_markdown_role_header(trimmed) {
            flush(&mut current_role, &mut current_buf, &mut parsed_turns);
            current_role = Some(role);
            if !inline_rest.is_empty() {
                current_buf.push_str(inline_rest);
                current_buf.push('\n');
            }
        } else if current_role.is_some() {
            current_buf.push_str(line);
            current_buf.push('\n');
        }
    }
    flush(&mut current_role, &mut current_buf, &mut parsed_turns);

    let already_synced = cursor.offset as usize;
    if parsed_turns.len() <= already_synced {
        return Ok(None);
    }

    let new_turns: Vec<ParsedTurn> = parsed_turns.drain(already_synced..).collect();
    cursor.offset = (already_synced + new_turns.len()) as u64;
    cursor.updated_at = Utc::now();

    if title.is_none() {
        if let Some(first_user) = new_turns.iter().find(|t| t.role == TurnRole::User) {
            if let Some(ContentPart::Text { text }) = first_user.content_parts.first() {
                title = Some(derive_title_from_text(text, &session_id));
            }
        }
    }

    Ok(Some(SessionDelta {
        source_key,
        ade: ade.to_string(),
        session_id: session_id.clone(),
        title: title.unwrap_or_else(|| format!("Markdown: {session_id}")),
        workspace_hint: None,
        turns: new_turns,
        memories: Vec::new(),
        metadata: Map::new(),
        next_cursor: cursor,
    }))
}

fn detect_markdown_role_header(line: &str) -> Option<(TurnRole, &str)> {
    let lower = line.to_lowercase();
    for prefix in ["## ", "### "] {
        if let Some(rest) = lower.strip_prefix(prefix) {
            let role_word = rest.trim().trim_end_matches(':');
            if role_word.starts_with("user") || role_word.starts_with("human") {
                return Some((TurnRole::User, ""));
            }
            if role_word.starts_with("assistant") || role_word.starts_with("agent") {
                return Some((TurnRole::Assistant, ""));
            }
            if role_word.starts_with("system") {
                return Some((TurnRole::System, ""));
            }
            if role_word.starts_with("tool") {
                return Some((TurnRole::Tool, ""));
            }
        }
    }
    if let Some(rest) = line.strip_prefix("**User:**") {
        return Some((TurnRole::User, rest.trim()));
    }
    if let Some(rest) = line.strip_prefix("**Assistant:**") {
        return Some((TurnRole::Assistant, rest.trim()));
    }
    None
}
