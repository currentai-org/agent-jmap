//! Zero-Fork Model Context Protocol (MCP) JSON-RPC 2.0 Server over stdio (`ajmapd mcp`).
//!
//! Any MCP-capable ADE (Claude Code, OpenCode, Hermes Agent, Orca, Cursor, Antigravity, etc.)
//! can adopt Agent-JMAP on day 1 with zero upstream code changes by registering `ajmapd mcp`
//! in its MCP server configuration.
//!
//! Exposed tools:
//! - `ajmap_list_threads`
//! - `ajmap_handoff_export`
//! - `ajmap_handoff_import`
//! - `ajmap_snapshot_workspace`
//! - `ajmap_restore_workspace`
//! - `ajmap_memory_search`
//! - `ajmap_memory_put`

use ajmap_protocol::{AgentThreadFilter, MemoryEntryFilter, MemoryScope, ThreadStatus};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tracing::{debug, warn};

use crate::shadow_git::RestoreOptions;
use crate::sync::SyncService;

/// MCP JSON-RPC 2.0 protocol version advertised by `ajmapd mcp`.
pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// Zero-fork MCP server wrapping [`SyncService`].
#[derive(Debug, Clone)]
pub struct McpServer {
    sync: SyncService,
    default_workspace: Option<PathBuf>,
    ade_name: String,
}

impl McpServer {
    pub fn new(
        sync: SyncService,
        default_workspace: Option<PathBuf>,
        ade_name: impl Into<String>,
    ) -> Self {
        Self {
            sync,
            default_workspace,
            ade_name: ade_name.into(),
        }
    }

    /// Runs the MCP JSON-RPC 2.0 loop over process `stdin` / `stdout`.
    pub async fn run_stdio(&self) -> std::io::Result<()> {
        let stdin = tokio::io::stdin();
        let stdout = tokio::io::stdout();
        self.run_over_io(BufReader::new(stdin), stdout).await
    }

    /// Runs the MCP JSON-RPC 2.0 loop over arbitrary async line-delimited streams (also used by tests).
    pub async fn run_over_io<R, W>(&self, mut reader: R, mut writer: W) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let msg: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(err) => {
                    let resp = jsonrpc_error(Value::Null, -32700, format!("parse error: {err}"));
                    write_json_line(&mut writer, &resp).await?;
                    continue;
                }
            };
            if let Some(response) = self.handle_message(msg).await {
                write_json_line(&mut writer, &response).await?;
            }
        }
        Ok(())
    }

    /// Dispatches a single MCP JSON-RPC 2.0 message. Returns `None` for notifications.
    pub async fn handle_message(&self, msg: Value) -> Option<Value> {
        let id = msg.get("id").cloned();
        let method = match msg.get("method").and_then(Value::as_str) {
            Some(m) => m,
            None => {
                // Ignore client responses or malformed notifications without id.
                return id.map(|req_id| {
                    jsonrpc_error(req_id, -32600, "invalid request: missing method")
                });
            }
        };
        let params = msg
            .get("params")
            .cloned()
            .unwrap_or_else(|| Value::Object(serde_json::Map::new()));

        debug!(method, "handling MCP request");

        match method {
            "initialize" => {
                let req_id = id.unwrap_or(Value::Null);
                let client_version = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or(MCP_PROTOCOL_VERSION);
                Some(jsonrpc_ok(
                    req_id,
                    json!({
                        "protocolVersion": client_version,
                        "capabilities": {
                            "tools": {
                                "listChanged": false
                            }
                        },
                        "serverInfo": {
                            "name": "ajmapd",
                            "version": env!("CARGO_PKG_VERSION")
                        }
                    }),
                ))
            }
            "notifications/initialized" | "initialized" | "notifications/cancelled" => None,
            "ping" => id.map(|req_id| jsonrpc_ok(req_id, json!({}))),
            "tools/list" => {
                let req_id = id.unwrap_or(Value::Null);
                Some(jsonrpc_ok(req_id, json!({ "tools": tool_definitions() })))
            }
            "tools/call" => {
                let req_id = id.unwrap_or(Value::Null);
                let tool_name = match params.get("name").and_then(Value::as_str) {
                    Some(n) => n,
                    None => {
                        return Some(jsonrpc_error(
                            req_id,
                            -32602,
                            "tools/call requires 'name' string",
                        ));
                    }
                };
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                let tool_result = self.call_tool(tool_name, args).await;
                Some(jsonrpc_ok(req_id, tool_result))
            }
            other => {
                warn!(method = other, "unknown MCP method");
                id.map(|req_id| {
                    jsonrpc_error(req_id, -32601, format!("method not found: {other}"))
                })
            }
        }
    }

    async fn call_tool(&self, name: &str, args: Value) -> Value {
        let res = match name {
            "ajmap_list_threads" => self.tool_list_threads(args).await,
            "ajmap_handoff_export" => self.tool_handoff_export(args).await,
            "ajmap_handoff_import" => self.tool_handoff_import(args).await,
            "ajmap_snapshot_workspace" => self.tool_snapshot_workspace(args).await,
            "ajmap_restore_workspace" => self.tool_restore_workspace(args).await,
            "ajmap_memory_search" => self.tool_memory_search(args).await,
            "ajmap_memory_put" => self.tool_memory_put(args).await,
            unknown => Err(format!("unknown tool: {unknown}")),
        };

        match res {
            Ok(payload) => {
                let text = serde_json::to_string_pretty(&payload)
                    .unwrap_or_else(|_| payload.to_string());
                json!({
                    "content": [{ "type": "text", "text": text }],
                    "structuredContent": payload,
                    "isError": false
                })
            }
            Err(err_msg) => json!({
                "content": [{ "type": "text", "text": err_msg }],
                "isError": true
            }),
        }
    }

    fn resolve_workspace(&self, args: &Value) -> Result<PathBuf, String> {
        if let Some(p) = args
            .get("workspace_path")
            .or_else(|| args.get("workspacePath"))
            .and_then(Value::as_str)
        {
            return Ok(PathBuf::from(p));
        }
        if let Some(ref default_ws) = self.default_workspace {
            return Ok(default_ws.clone());
        }
        std::env::current_dir().map_err(|e| format!("failed to resolve workspace: {e}"))
    }

    async fn tool_list_threads(&self, args: Value) -> Result<Value, String> {
        let status = args
            .get("status")
            .and_then(Value::as_str)
            .and_then(parse_thread_status);
        let filter = AgentThreadFilter {
            status,
            source_ade: args
                .get("source_ade")
                .or_else(|| args.get("sourceAde"))
                .and_then(Value::as_str)
                .map(String::from),
            branch: args.get("branch").and_then(Value::as_str).map(String::from),
            tag: args.get("tag").and_then(Value::as_str).map(String::from),
            text: args.get("text").and_then(Value::as_str).map(String::from),
            ..AgentThreadFilter::default()
        };
        let limit = args.get("limit").and_then(Value::as_u64).or(Some(50));
        let threads = self
            .sync
            .list_threads(Some(filter), limit)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!({
            "count": threads.len(),
            "threads": threads
        }))
    }

    async fn tool_handoff_export(&self, args: Value) -> Result<Value, String> {
        let workspace = self.resolve_workspace(&args)?;
        let thread_id = args
            .get("thread_id")
            .or_else(|| args.get("threadId"))
            .and_then(Value::as_str);
        let title = args.get("title").and_then(Value::as_str);
        let ade = args
            .get("ade")
            .and_then(Value::as_str)
            .unwrap_or(&self.ade_name);
        let summary_note = args
            .get("summary_note")
            .or_else(|| args.get("summaryNote"))
            .and_then(Value::as_str);

        let exported = self
            .sync
            .export_handoff(&workspace, thread_id, title, ade, summary_note)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_value(exported).map_err(|e| e.to_string())
    }

    async fn tool_handoff_import(&self, args: Value) -> Result<Value, String> {
        let thread_id = args
            .get("thread_id")
            .or_else(|| args.get("threadId"))
            .and_then(Value::as_str)
            .ok_or_else(|| "ajmap_handoff_import requires 'thread_id'".to_string())?;
        let restore_workspace = args
            .get("restore_workspace")
            .or_else(|| args.get("restoreWorkspace"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let workspace = if restore_workspace {
            Some(self.resolve_workspace(&args)?)
        } else {
            args.get("workspace_path")
                .or_else(|| args.get("workspacePath"))
                .and_then(Value::as_str)
                .map(PathBuf::from)
                .or_else(|| self.default_workspace.clone())
        };
        let restore_opts = parse_restore_options(&args);

        let imported = self
            .sync
            .import_handoff(
                thread_id,
                workspace.as_deref(),
                restore_workspace,
                restore_opts,
            )
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_value(imported).map_err(|e| e.to_string())
    }

    async fn tool_snapshot_workspace(&self, args: Value) -> Result<Value, String> {
        let workspace = self.resolve_workspace(&args)?;
        let ade = args
            .get("ade")
            .and_then(Value::as_str)
            .unwrap_or(&self.ade_name);
        let force = args.get("force").and_then(Value::as_bool).unwrap_or(false);

        let thread_id = if let Some(tid) = args
            .get("thread_id")
            .or_else(|| args.get("threadId"))
            .and_then(Value::as_str)
        {
            tid.to_string()
        } else if let Some(binding) = self
            .sync
            .state()
            .get_workspace_binding(&workspace)
            .map_err(|e| e.to_string())?
        {
            binding.thread_id
        } else {
            return Err(
                "ajmap_snapshot_workspace requires 'thread_id' (or an attached workspace)"
                    .to_string(),
            );
        };

        let thread = self
            .sync
            .get_thread(&thread_id)
            .await
            .map_err(|e| e.to_string())?;
        let binding = self
            .sync
            .state()
            .get_workspace_binding(&workspace)
            .map_err(|e| e.to_string())?;

        let result = self
            .sync
            .capture_and_upload_snapshot(
                &workspace,
                &thread.id,
                thread.latest_snapshot_id.as_deref(),
                binding.as_ref().and_then(|b| b.last_tree_sha.as_deref()),
                ade,
                force,
            )
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_value(result).map_err(|e| e.to_string())
    }

    async fn tool_restore_workspace(&self, args: Value) -> Result<Value, String> {
        let snapshot_id = args
            .get("snapshot_id")
            .or_else(|| args.get("snapshotId"))
            .and_then(Value::as_str)
            .ok_or_else(|| "ajmap_restore_workspace requires 'snapshot_id'".to_string())?;
        let workspace = self.resolve_workspace(&args)?;
        let opts = parse_restore_options(&args);
        let report = self
            .sync
            .restore_workspace_snapshot(&workspace, snapshot_id, opts)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!({
            "restoredPath": report.restored_path,
            "snapshotId": report.snapshot_id,
            "treeSha": report.tree_sha,
            "baseCommitSha": report.base_commit_sha,
            "strategy": report.strategy,
            "safetySnapshotPath": report.safety_snapshot_path,
            "createdBranch": report.created_branch,
            "appliedFiles": report.applied_files
        }))
    }

    async fn tool_memory_search(&self, args: Value) -> Result<Value, String> {
        let scope = args
            .get("scope")
            .and_then(Value::as_str)
            .map(parse_memory_scope);
        let filter = MemoryEntryFilter {
            scope,
            namespace: args
                .get("namespace")
                .and_then(Value::as_str)
                .map(String::from),
            key: args.get("key").and_then(Value::as_str).map(String::from),
            tag: args.get("tag").and_then(Value::as_str).map(String::from),
            text: args.get("text").and_then(Value::as_str).map(String::from),
            provenance_thread_id: args
                .get("provenance_thread_id")
                .or_else(|| args.get("provenanceThreadId"))
                .and_then(Value::as_str)
                .map(String::from),
            include_superseded: Some(
                args.get("include_superseded")
                    .or_else(|| args.get("includeSuperseded"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            ),
        };
        let limit = args.get("limit").and_then(Value::as_u64).or(Some(50));
        let entries = self
            .sync
            .memory_search(filter, limit)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!({
            "count": entries.len(),
            "entries": entries
        }))
    }

    async fn tool_memory_put(&self, args: Value) -> Result<Value, String> {
        let scope = args
            .get("scope")
            .and_then(Value::as_str)
            .map(parse_memory_scope)
            .unwrap_or(MemoryScope::Personal);
        let namespace = args
            .get("namespace")
            .and_then(Value::as_str)
            .unwrap_or("global");
        let key = args
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| "ajmap_memory_put requires 'key'".to_string())?;
        let content = args
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(|| "ajmap_memory_put requires 'content'".to_string())?;
        let tags: Vec<String> = args
            .get("tags")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let provenance_thread_id = args
            .get("provenance_thread_id")
            .or_else(|| args.get("provenanceThreadId"))
            .and_then(Value::as_str)
            .map(String::from);

        let entry = self
            .sync
            .memory_put(scope, namespace, key, content, tags, provenance_thread_id)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_value(entry).map_err(|e| e.to_string())
    }
}

/// Returns the canonical MCP tool descriptors exposed by `ajmapd mcp`.
pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "ajmap_list_threads",
            "description": "List Agent-JMAP threads across all connected ADEs and devices.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": { "type": "string", "enum": ["active", "paused", "completed", "archived"] },
                    "source_ade": { "type": "string", "description": "Filter by origin ADE (e.g. claude-code, opencode, hermes)" },
                    "branch": { "type": "string" },
                    "tag": { "type": "string" },
                    "text": { "type": "string", "description": "Substring search across title and tags" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                }
            }
        }),
        json!({
            "name": "ajmap_handoff_export",
            "description": "Capture the current workspace via Shadow Git (zero pollution of .git) and export a portable cross-ADE handoff with threadId, snapshotId, and summary.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspace_path": { "type": "string", "description": "Local workspace directory (defaults to daemon --workspace)" },
                    "thread_id": { "type": "string", "description": "Existing AgentThread ID (creates or reuses attached thread if omitted)" },
                    "title": { "type": "string" },
                    "ade": { "type": "string", "description": "Identifier of the exporting ADE" },
                    "summary_note": { "type": "string", "description": "Optional handoff note appended as a turn for the resuming ADE" }
                }
            }
        }),
        json!({
            "name": "ajmap_handoff_import",
            "description": "Pull a full AgentThread's turns and optionally restore its latest Shadow Git workspace snapshot so any ADE on any machine can resume immediately.",
            "inputSchema": {
                "type": "object",
                "required": ["thread_id"],
                "properties": {
                    "thread_id": { "type": "string" },
                    "workspace_path": { "type": "string", "description": "Target workspace directory for optional restore" },
                    "restore_workspace": { "type": "boolean", "default": false, "description": "If true, restore the thread's latest WorkspaceSnapshot into workspace_path" },
                    "force": { "type": "boolean", "default": false, "description": "Overwrite dirty workspace (after capturing a local safety snapshot)" },
                    "three_way_merge": { "type": "boolean", "default": false, "description": "Perform conflict-safe 3-way Git merge if local changes exist" },
                    "target_worktree": { "type": "string", "description": "Optional path to create an isolated git worktree for restore" },
                    "target_branch": { "type": "string", "description": "Optional local Git branch name to import snapshot onto" }
                }
            }
        }),
        json!({
            "name": "ajmap_snapshot_workspace",
            "description": "Capture and upload a standalone Shadow Git WorkspaceSnapshot (tracked edits, staged changes, and untracked files) without touching real .git state.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string" },
                    "workspace_path": { "type": "string" },
                    "ade": { "type": "string" },
                    "force": { "type": "boolean", "default": false, "description": "Force upload even if treeSha matches the previous snapshot" }
                }
            }
        }),
        json!({
            "name": "ajmap_restore_workspace",
            "description": "Download and safely restore a WorkspaceSnapshot into a local repository, worktree, or branch.",
            "inputSchema": {
                "type": "object",
                "required": ["snapshot_id"],
                "properties": {
                    "snapshot_id": { "type": "string" },
                    "workspace_path": { "type": "string" },
                    "force": { "type": "boolean", "default": false },
                    "three_way_merge": { "type": "boolean", "default": false },
                    "target_worktree": { "type": "string" },
                    "target_branch": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "ajmap_memory_search",
            "description": "Search cross-ADE shared MemoryEntry items across personal, project, or org scopes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "scope": { "type": "string", "enum": ["personal", "project", "org"] },
                    "namespace": { "type": "string" },
                    "key": { "type": "string" },
                    "tag": { "type": "string" },
                    "text": { "type": "string" },
                    "include_superseded": { "type": "boolean", "default": false },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                }
            }
        }),
        json!({
            "name": "ajmap_memory_put",
            "description": "Store or supersede a cross-ADE shared MemoryEntry accessible from any ADE and device.",
            "inputSchema": {
                "type": "object",
                "required": ["key", "content"],
                "properties": {
                    "scope": { "type": "string", "enum": ["personal", "project", "org"], "default": "personal" },
                    "namespace": { "type": "string", "default": "global" },
                    "key": { "type": "string" },
                    "content": { "type": "string" },
                    "tags": { "type": "array", "items": { "type": "string" } },
                    "provenance_thread_id": { "type": "string" }
                }
            }
        }),
    ]
}

fn parse_restore_options(args: &Value) -> RestoreOptions {
    RestoreOptions {
        force: args.get("force").and_then(Value::as_bool).unwrap_or(false),
        three_way_merge: args
            .get("three_way_merge")
            .or_else(|| args.get("threeWayMerge"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        create_safety_snapshot: true,
        safety_dir: None,
        target_worktree: args
            .get("target_worktree")
            .or_else(|| args.get("targetWorktree"))
            .and_then(Value::as_str)
            .map(PathBuf::from),
        target_branch: args
            .get("target_branch")
            .or_else(|| args.get("targetBranch"))
            .and_then(Value::as_str)
            .map(String::from),
    }
}

fn parse_thread_status(s: &str) -> Option<ThreadStatus> {
    match s.to_lowercase().as_str() {
        "active" => Some(ThreadStatus::Active),
        "paused" => Some(ThreadStatus::Paused),
        "completed" => Some(ThreadStatus::Completed),
        "archived" => Some(ThreadStatus::Archived),
        _ => None,
    }
}

fn parse_memory_scope(s: &str) -> MemoryScope {
    match s.to_lowercase().as_str() {
        "project" => MemoryScope::Project,
        "org" | "organization" => MemoryScope::Org,
        _ => MemoryScope::Personal,
    }
}

fn jsonrpc_ok(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

fn jsonrpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into()
        }
    })
}

async fn write_json_line<W: AsyncWrite + Unpin>(writer: &mut W, value: &Value) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(value).unwrap_or_default();
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await
}

/// Helper to construct a path reference if needed by external callers.
pub fn workspace_hint_or_none(path: Option<&Path>) -> Option<PathBuf> {
    path.map(Path::to_path_buf)
}
