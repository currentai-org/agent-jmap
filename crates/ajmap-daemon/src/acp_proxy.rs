//! Transparent Agent Client Protocol (ACP) Stdio Proxy (`ajmapd acp-proxy -- <agent-cmd> [args...]`).
//!
//! Spawns any unmodified ACP agent subprocess (e.g., `opencode acp`, `claude-acp`, etc.)
//! and transparently proxies line-delimited JSON-RPC 2.0 between the host editor's stdin/stdout
//! and the child agent with **zero blocking latency**.
//!
//! Passively mirrors `session/new`, `session/prompt`, `session/update`, and `requestPermission`
//! traffic asynchronously into `AgentThread`, `AgentTurn`, and Shadow Git `WorkspaceSnapshot`
//! objects on `ajmap-server`.

use ajmap_protocol::{AgentTurnCreate, ContentPart, ToolCall, ToolResult, TurnRole};
use chrono::Utc;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::sync::SyncService;

/// Errors returned by [`AcpProxy`].
#[derive(Debug, thiserror::Error)]
pub enum AcpProxyError {
    #[error("missing child agent command after `--`")]
    MissingCommand,
    #[error("failed to spawn ACP agent '{cmd}': {source}")]
    Spawn {
        cmd: String,
        #[source]
        source: std::io::Error,
    },
    #[error("I/O error in ACP proxy: {0}")]
    Io(#[from] std::io::Error),
}

/// Configuration for running [`AcpProxy`].
#[derive(Debug, Clone)]
pub struct AcpProxyConfig {
    pub command: String,
    pub args: Vec<String>,
    pub workspace: PathBuf,
    pub ade_name: String,
    pub capture_snapshots: bool,
}

#[derive(Debug)]
enum TapEvent {
    ClientToAgent(String),
    AgentToClient(String),
}

/// Transparent stdio ACP proxy with asynchronous Agent-JMAP mirroring.
pub struct AcpProxy {
    sync: SyncService,
    config: AcpProxyConfig,
}

impl AcpProxy {
    pub fn new(sync: SyncService, config: AcpProxyConfig) -> Self {
        Self { sync, config }
    }

    /// Runs the proxy bound to process `stdin` / `stdout`, returning the child exit code.
    pub async fn run_stdio(&self) -> Result<i32, AcpProxyError> {
        let stdin = tokio::io::stdin();
        let stdout = tokio::io::stdout();
        self.run_over_io(BufReader::new(stdin), stdout).await
    }

    /// Runs the proxy over arbitrary client async streams (enabling full in-process integration tests).
    pub async fn run_over_io<R, W>(
        &self,
        mut client_in: R,
        mut client_out: W,
    ) -> Result<i32, AcpProxyError>
    where
        R: AsyncBufRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        if self.config.command.trim().is_empty() {
            return Err(AcpProxyError::MissingCommand);
        }

        let mut child = Command::new(&self.config.command)
            .args(&self.config.args)
            .current_dir(&self.config.workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|source| AcpProxyError::Spawn {
                cmd: self.config.command.clone(),
                source,
            })?;

        let mut child_stdin = child
            .stdin
            .take()
            .ok_or_else(|| AcpProxyError::Io(std::io::Error::other("child stdin unavailable")))?;
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| AcpProxyError::Io(std::io::Error::other("child stdout unavailable")))?;

        let (tx, rx) = mpsc::unbounded_channel::<TapEvent>();

        // Background non-blocking mirror worker -> syncs turns & snapshots to ajmap-server.
        let mirror_handle = tokio::spawn(run_mirror_worker(
            rx,
            self.sync.clone(),
            self.config.workspace.clone(),
            self.config.ade_name.clone(),
            self.config.capture_snapshots,
        ));

        // Task 1: Client -> Agent (transparent pass-through).
        let tx_c2a = tx.clone();
        let c2a = tokio::spawn(async move {
            let mut line = String::new();
            loop {
                line.clear();
                match client_in.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let _ = tx_c2a.send(TapEvent::ClientToAgent(line.clone()));
                        if child_stdin.write_all(line.as_bytes()).await.is_err() {
                            break;
                        }
                        if child_stdin.flush().await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            drop(child_stdin);
        });

        // Task 2: Agent -> Client (transparent pass-through).
        let tx_a2c = tx.clone();
        let a2c = tokio::spawn(async move {
            let mut reader = BufReader::new(child_stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let _ = tx_a2c.send(TapEvent::AgentToClient(line.clone()));
                        if client_out.write_all(line.as_bytes()).await.is_err() {
                            break;
                        }
                        if client_out.flush().await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        drop(tx);
        let _ = a2c.await;
        let _ = c2a.await;
        let status = child.wait().await?;

        // Wait for background mirror worker to finish flushing all queued turns & snapshots.
        let _ = mirror_handle.await;

        Ok(status.code().unwrap_or(0))
    }
}

#[derive(Debug, Default)]
struct SessionMirrorState {
    thread_id: String,
    cwd: PathBuf,
    last_seq: u64,
    last_snapshot_id: Option<String>,
    last_tree_sha: Option<String>,
    assistant_text: String,
    assistant_thinking: String,
    pending_tool_calls: Vec<ToolCall>,
    pending_tool_results: Vec<ToolResult>,
}

#[derive(Debug)]
enum PendingClientCall {
    SessionNew { cwd: Option<PathBuf> },
    SessionPrompt { session_id: String },
}

async fn run_mirror_worker(
    mut rx: mpsc::UnboundedReceiver<TapEvent>,
    sync: SyncService,
    default_workspace: PathBuf,
    ade_name: String,
    capture_snapshots: bool,
) {
    let mut sessions: HashMap<String, SessionMirrorState> = HashMap::new();
    let mut pending_client_calls: HashMap<String, PendingClientCall> = HashMap::new();
    let mut pending_permissions: HashMap<String, (String, String)> = HashMap::new();

    while let Some(event) = rx.recv().await {
        match event {
            TapEvent::ClientToAgent(raw) => {
                let Ok(msg) = serde_json::from_str::<Value>(raw.trim()) else {
                    continue;
                };
                if let Some(method) = msg.get("method").and_then(Value::as_str) {
                    let id_key = msg.get("id").map(id_to_key);
                    let params = msg.get("params").unwrap_or(&Value::Null);

                    match method {
                        "session/new" => {
                            let cwd = params
                                .get("cwd")
                                .and_then(Value::as_str)
                                .map(PathBuf::from);
                            if let Some(k) = id_key {
                                pending_client_calls.insert(k, PendingClientCall::SessionNew { cwd });
                            }
                        }
                        "session/prompt" => {
                            let session_id = params
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .unwrap_or("default")
                                .to_string();
                            if let Some(k) = id_key {
                                pending_client_calls.insert(
                                    k,
                                    PendingClientCall::SessionPrompt {
                                        session_id: session_id.clone(),
                                    },
                                );
                            }
                            let prompt_text = extract_acp_prompt_text(params);
                            ensure_session_thread(
                                &mut sessions,
                                &session_id,
                                default_workspace.clone(),
                                &sync,
                                &ade_name,
                                Some(&prompt_text),
                            )
                            .await;

                            if !prompt_text.is_empty() {
                                if let Some(st) = sessions.get_mut(&session_id) {
                                    st.last_seq += 1;
                                    let turn = AgentTurnCreate {
                                        thread_id: st.thread_id.clone(),
                                        seq: Some(st.last_seq),
                                        role: TurnRole::User,
                                        content_parts: vec![ContentPart::text(prompt_text)],
                                        tool_calls: Vec::new(),
                                        tool_results: Vec::new(),
                                        snapshot_id: None,
                                        source_ade: ade_name.clone(),
                                        device_id: Some(sync.device_id().to_string()),
                                        model: None,
                                        token_usage: None,
                                        created_at: Some(Utc::now()),
                                    };
                                    if let Err(err) = sync.append_turns(vec![turn]).await {
                                        warn!(error = %err, "failed to mirror ACP user prompt turn");
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                } else if let Some(id_key) = msg.get("id").map(id_to_key) {
                    // Client -> Agent JSON-RPC response (e.g., response to requestPermission!).
                    if let Some((session_id, perm_title)) = pending_permissions.remove(&id_key) {
                        let outcome = msg
                            .get("result")
                            .and_then(|r| r.get("outcome"))
                            .map(Value::to_string)
                            .unwrap_or_else(|| "responded".to_string());
                        if let Some(st) = sessions.get_mut(&session_id) {
                            st.last_seq += 1;
                            let turn = AgentTurnCreate {
                                thread_id: st.thread_id.clone(),
                                seq: Some(st.last_seq),
                                role: TurnRole::System,
                                content_parts: vec![ContentPart::text(format!(
                                    "[ACP Permission] {perm_title}: {outcome}"
                                ))],
                                tool_calls: Vec::new(),
                                tool_results: Vec::new(),
                                snapshot_id: None,
                                source_ade: ade_name.clone(),
                                device_id: Some(sync.device_id().to_string()),
                                model: None,
                                token_usage: None,
                                created_at: Some(Utc::now()),
                            };
                            let _ = sync.append_turns(vec![turn]).await;
                        }
                    }
                }
            }
            TapEvent::AgentToClient(raw) => {
                let Ok(msg) = serde_json::from_str::<Value>(raw.trim()) else {
                    continue;
                };
                if let Some(method) = msg.get("method").and_then(Value::as_str) {
                    let params = msg.get("params").unwrap_or(&Value::Null);
                    match method {
                        "session/update" => {
                            let session_id = params
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .unwrap_or("default")
                                .to_string();
                            ensure_session_thread(
                                &mut sessions,
                                &session_id,
                                default_workspace.clone(),
                                &sync,
                                &ade_name,
                                None,
                            )
                            .await;
                            if let Some(st) = sessions.get_mut(&session_id) {
                                ingest_session_update(st, params);
                            }
                        }
                        "session/request_permission" | "requestPermission" => {
                            if let Some(id_key) = msg.get("id").map(id_to_key) {
                                let session_id = params
                                    .get("sessionId")
                                    .and_then(Value::as_str)
                                    .unwrap_or("default")
                                    .to_string();
                                let title = params
                                    .get("toolCall")
                                    .and_then(|t| t.get("title"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("permission")
                                    .to_string();
                                pending_permissions.insert(id_key, (session_id, title));
                            }
                        }
                        _ => {}
                    }
                } else if let Some(id_key) = msg.get("id").map(id_to_key) {
                    // Agent -> Client JSON-RPC response!
                    if let Some(pending) = pending_client_calls.remove(&id_key) {
                        match pending {
                            PendingClientCall::SessionNew { cwd } => {
                                if let Some(session_id) = msg
                                    .get("result")
                                    .and_then(|r| r.get("sessionId"))
                                    .and_then(Value::as_str)
                                {
                                    let ws = cwd.unwrap_or_else(|| default_workspace.clone());
                                    ensure_session_thread(
                                        &mut sessions,
                                        session_id,
                                        ws,
                                        &sync,
                                        &ade_name,
                                        None,
                                    )
                                    .await;
                                }
                            }
                            PendingClientCall::SessionPrompt { session_id } => {
                                if let Some(st) = sessions.get_mut(&session_id) {
                                    flush_assistant_turn(
                                        st,
                                        &sync,
                                        &ade_name,
                                        capture_snapshots,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // Drain any buffered assistant output on clean stream close.
    for st in sessions.values_mut() {
        flush_assistant_turn(st, &sync, &ade_name, capture_snapshots).await;
    }
}

async fn ensure_session_thread(
    sessions: &mut HashMap<String, SessionMirrorState>,
    session_id: &str,
    workspace: PathBuf,
    sync: &SyncService,
    ade_name: &str,
    title_hint: Option<&str>,
) {
    if sessions.contains_key(session_id) {
        return;
    }
    let title = title_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(80).collect::<String>())
        .unwrap_or_else(|| format!("ACP Session: {session_id}"));

    let mut meta = Map::new();
    meta.insert(
        "acp.sessionId".to_string(),
        Value::String(session_id.to_string()),
    );

    let ws_opt = if workspace.exists() {
        Some(workspace.as_path())
    } else {
        None
    };

    match sync
        .create_thread(title, ade_name, ws_opt, vec!["acp".to_string(), ade_name.to_string()], meta)
        .await
    {
        Ok(thread) => {
            debug!(session_id, thread_id = %thread.id, "mirrored ACP session to AgentThread");
            sessions.insert(
                session_id.to_string(),
                SessionMirrorState {
                    thread_id: thread.id,
                    cwd: workspace,
                    ..SessionMirrorState::default()
                },
            );
        }
        Err(err) => {
            warn!(session_id, error = %err, "failed to create AgentThread for ACP session");
        }
    }
}

fn ingest_session_update(st: &mut SessionMirrorState, params: &Value) {
    let update = params.get("update").unwrap_or(params);
    let kind = update
        .get("sessionUpdate")
        .or_else(|| update.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");

    match kind {
        "agent_message_chunk" => {
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .or_else(|| update.get("text"))
                .and_then(Value::as_str)
            {
                st.assistant_text.push_str(text);
            }
        }
        "agent_thought_chunk" => {
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .or_else(|| update.get("text"))
                .and_then(Value::as_str)
            {
                st.assistant_thinking.push_str(text);
            }
        }
        "tool_call" => {
            let id = update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("call")
                .to_string();
            let name = update
                .get("title")
                .or_else(|| update.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let arguments = update
                .get("rawInput")
                .cloned()
                .unwrap_or_else(|| Value::Object(Map::new()));
            st.pending_tool_calls.push(ToolCall {
                id,
                name,
                arguments,
            });
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            if status == "completed" || status == "failed" || update.get("rawOutput").is_some() {
                let id = update
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .unwrap_or("call")
                    .to_string();
                let output = update.get("rawOutput").map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                });
                st.pending_tool_results.push(ToolResult {
                    tool_call_id: id,
                    name: update
                        .get("title")
                        .and_then(Value::as_str)
                        .map(String::from),
                    is_error: status == "failed",
                    output,
                    blob_id: None,
                });
            }
        }
        _ => {
            // Fallback: capture plain text if present on unknown update chunk types.
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
            {
                st.assistant_text.push_str(text);
            }
        }
    }
}

async fn flush_assistant_turn(
    st: &mut SessionMirrorState,
    sync: &SyncService,
    ade_name: &str,
    capture_snapshots: bool,
) {
    let text = std::mem::take(&mut st.assistant_text);
    let thinking = std::mem::take(&mut st.assistant_thinking);
    let tool_calls = std::mem::take(&mut st.pending_tool_calls);
    let tool_results = std::mem::take(&mut st.pending_tool_results);

    if text.trim().is_empty()
        && thinking.trim().is_empty()
        && tool_calls.is_empty()
        && tool_results.is_empty()
    {
        return;
    }

    let mut content_parts = Vec::new();
    if !thinking.trim().is_empty() {
        content_parts.push(ContentPart::Thinking { text: thinking });
    }
    if !text.trim().is_empty() {
        content_parts.push(ContentPart::text(text));
    }

    let mut snapshot_id = None;
    if capture_snapshots && st.cwd.exists() {
        match sync
            .capture_and_upload_snapshot(
                &st.cwd,
                &st.thread_id,
                st.last_snapshot_id.as_deref(),
                st.last_tree_sha.as_deref(),
                ade_name,
                false,
            )
            .await
        {
            Ok(res) => {
                snapshot_id = Some(res.snapshot.id.clone());
                st.last_snapshot_id = Some(res.snapshot.id);
                st.last_tree_sha = Some(res.snapshot.tree_sha);
            }
            Err(err) => {
                warn!(error = %err, "ACP proxy snapshot capture failed");
            }
        }
    }

    st.last_seq += 1;
    let turn = AgentTurnCreate {
        thread_id: st.thread_id.clone(),
        seq: Some(st.last_seq),
        role: TurnRole::Assistant,
        content_parts,
        tool_calls,
        tool_results,
        snapshot_id,
        source_ade: ade_name.to_string(),
        device_id: Some(sync.device_id().to_string()),
        model: None,
        token_usage: None,
        created_at: Some(Utc::now()),
    };

    if let Err(err) = sync.append_turns(vec![turn]).await {
        warn!(error = %err, "failed to mirror ACP assistant turn");
    }
}

fn extract_acp_prompt_text(params: &Value) -> String {
    if let Some(arr) = params.get("prompt").and_then(Value::as_array) {
        let mut parts = Vec::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                parts.push(t.to_string());
            } else if let Some(s) = item.as_str() {
                parts.push(s.to_string());
            }
        }
        return parts.join("\n");
    }
    params
        .get("prompt")
        .or_else(|| params.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn id_to_key(id: &Value) -> String {
    match id {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        other => other.to_string(),
    }
}

/// Convenience helper for deriving a default ADE label from a child command basename.
pub fn infer_ade_name_from_command(cmd: &str) -> String {
    let base = Path::new(cmd)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("acp-agent");
    format!("acp:{base}")
}
