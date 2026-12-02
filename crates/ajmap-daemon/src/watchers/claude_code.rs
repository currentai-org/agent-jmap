//! Passive watcher adapter for **Claude Code** JSONL transcripts
//! (`~/.claude/projects/<project-slug>/<session-id>.jsonl`).

use ajmap_protocol::{ContentPart, TokenUsage, ToolCall, ToolResult, TurnRole};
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

/// Passive session adapter for unmodified Claude Code JSONL logs.
#[derive(Debug, Default)]
pub struct ClaudeCodeAdapter;

impl ClaudeCodeAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl AdeSessionAdapter for ClaudeCodeAdapter {
    fn name(&self) -> &'static str {
        "claude-code"
    }

    fn default_watch_dirs(&self) -> Vec<PathBuf> {
        if let Some(home) = std::env::var_os("HOME") {
            vec![PathBuf::from(home).join(".claude").join("projects")]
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
            p.extension().and_then(|e| e.to_str()) == Some("jsonl")
        });
        let mut deltas = Vec::new();
        for path in files {
            let source_key = format!(
                "claude-code:{}",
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
        let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let source_key = format!("claude-code:{}", canonical.to_string_lossy());

        let meta = std::fs::metadata(path)?;
        let file_len = meta.len();

        let mut cursor = existing_cursor
            .cloned()
            .unwrap_or_else(|| WatcherCursor::new(&source_key, self.name()));

        // Handle file truncation/rotation cleanly.
        if file_len < cursor.offset {
            cursor.offset = 0;
        }
        if file_len == cursor.offset {
            return Ok(None);
        }

        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(cursor.offset))?;
        let mut reader = BufReader::new(file);

        let mut turns = Vec::new();
        let mut session_id = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("claude-session")
            .to_string();
        let mut title: Option<String> = None;
        let mut workspace_hint: Option<PathBuf> = None;
        let mut extra_meta = Map::new();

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

            let parsed: Value = match serde_json::from_str(trimmed) {
                Ok(v) => {
                    bytes_consumed += n as u64;
                    v
                }
                Err(_) => {
                    // Partial line still being written by Claude Code — stop before consuming it.
                    if !line.ends_with('\n') {
                        break;
                    }
                    // Malformed complete line — skip to avoid wedging the cursor.
                    bytes_consumed += n as u64;
                    continue;
                }
            };

            if let Some(sid) = parsed.get("sessionId").and_then(Value::as_str) {
                if !sid.is_empty() {
                    session_id = sid.to_string();
                }
            }
            if let Some(cwd) = parsed.get("cwd").and_then(Value::as_str) {
                if !cwd.is_empty() {
                    workspace_hint = Some(PathBuf::from(cwd));
                }
            }
            if let Some(branch) = parsed.get("gitBranch").and_then(Value::as_str) {
                extra_meta.insert("claude.gitBranch".to_string(), Value::String(branch.to_string()));
            }
            if parsed.get("type").and_then(Value::as_str) == Some("summary") {
                if let Some(s) = parsed.get("summary").and_then(Value::as_str) {
                    title = Some(derive_title_from_text(s, &session_id));
                }
                continue;
            }

            if let Some(turn) = parse_claude_entry(&parsed) {
                if title.is_none() && turn.role == TurnRole::User {
                    for part in &turn.content_parts {
                        if let ContentPart::Text { text } = part {
                            title = Some(derive_title_from_text(text, &session_id));
                            break;
                        }
                    }
                }
                turns.push(turn);
            }
        }

        if turns.is_empty() {
            return Ok(None);
        }

        cursor.offset = bytes_consumed;
        cursor.updated_at = Utc::now();

        Ok(Some(SessionDelta {
            source_key,
            ade: self.name().to_string(),
            session_id: session_id.clone(),
            title: title.unwrap_or_else(|| format!("Claude Code: {session_id}")),
            workspace_hint,
            turns,
            memories: Vec::new(),
            metadata: extra_meta,
            next_cursor: cursor,
        }))
    }
}

fn parse_claude_entry(entry: &Value) -> Option<ParsedTurn> {
    let entry_type = entry.get("type").and_then(Value::as_str).unwrap_or("");
    let message = entry.get("message").unwrap_or(entry);

    let role_str = message
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or(entry_type);

    let role = match role_str {
        "user" => TurnRole::User,
        "assistant" => TurnRole::Assistant,
        "system" => TurnRole::System,
        "tool" => TurnRole::Tool,
        _ => return None,
    };

    let mut content_parts = Vec::new();
    let mut tool_calls = Vec::new();
    let mut tool_results = Vec::new();

    if let Some(content) = message.get("content") {
        match content {
            Value::String(s) => {
                if !s.is_empty() {
                    content_parts.push(ContentPart::text(s.clone()));
                }
            }
            Value::Array(blocks) => {
                for block in blocks {
                    let btype = block.get("type").and_then(Value::as_str).unwrap_or("text");
                    match btype {
                        "text" => {
                            if let Some(text) = block.get("text").and_then(Value::as_str) {
                                if !text.is_empty() {
                                    content_parts.push(ContentPart::text(text.to_string()));
                                }
                            }
                        }
                        "thinking" => {
                            if let Some(text) = block
                                .get("thinking")
                                .or_else(|| block.get("text"))
                                .and_then(Value::as_str)
                            {
                                if !text.is_empty() {
                                    content_parts.push(ContentPart::Thinking {
                                        text: text.to_string(),
                                    });
                                }
                            }
                        }
                        "tool_use" => {
                            let id = block
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("call")
                                .to_string();
                            let name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("unknown")
                                .to_string();
                            let arguments = block
                                .get("input")
                                .cloned()
                                .unwrap_or_else(|| Value::Object(Map::new()));
                            tool_calls.push(ToolCall {
                                id,
                                name,
                                arguments,
                            });
                        }
                        "tool_result" => {
                            let tool_call_id = block
                                .get("tool_use_id")
                                .and_then(Value::as_str)
                                .unwrap_or("call")
                                .to_string();
                            let is_error = block
                                .get("is_error")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let output = extract_tool_result_output(block.get("content"));
                            tool_results.push(ToolResult {
                                tool_call_id,
                                name: block
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .map(String::from),
                                is_error,
                                output,
                                blob_id: None,
                            });
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    if content_parts.is_empty() && tool_calls.is_empty() && tool_results.is_empty() {
        return None;
    }

    // If a "user" entry contains exclusively tool_results, map cleanly to TurnRole::Tool.
    let final_role = if role == TurnRole::User
        && content_parts.is_empty()
        && tool_calls.is_empty()
        && !tool_results.is_empty()
    {
        TurnRole::Tool
    } else {
        role
    };

    let model = message
        .get("model")
        .and_then(Value::as_str)
        .map(String::from);

    let token_usage = message.get("usage").and_then(|u| {
        let input = u.get("input_tokens").and_then(Value::as_u64)?;
        let output = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
        Some(TokenUsage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: u.get("cache_read_input_tokens").and_then(Value::as_u64),
            cache_write_tokens: u.get("cache_creation_input_tokens").and_then(Value::as_u64),
            reasoning_tokens: None,
        })
    });

    let created_at = entry
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
        .map(|d| d.with_timezone(&Utc));

    Some(ParsedTurn {
        role: final_role,
        content_parts,
        tool_calls,
        tool_results,
        model,
        token_usage,
        created_at,
    })
}

fn extract_tool_result_output(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => Some(s.clone()),
        Value::Array(items) => {
            let joined: Vec<String> = items
                .iter()
                .filter_map(|item| {
                    item.get("text")
                        .and_then(Value::as_str)
                        .map(String::from)
                        .or_else(|| item.as_str().map(String::from))
                })
                .collect();
            if joined.is_empty() {
                Some(Value::Array(items.clone()).to_string())
            } else {
                Some(joined.join("\n"))
            }
        }
        other => Some(other.to_string()),
    }
}
