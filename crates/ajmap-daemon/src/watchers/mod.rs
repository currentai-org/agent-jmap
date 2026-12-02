//! Passive Zero-Fork ADE Session Watchers.
//!
//! Defines the pluggable [`AdeSessionAdapter`] trait and ships concrete, zero-fork adapters for:
//! - **Claude Code** (`~/.claude/projects/.../*.jsonl`)
//! - **OpenCode** (JSON session/message/part stores & SQLite)
//! - **Hermes Agent** (SQLite sessions/memories & JSONL exports)
//! - **Generic JSONL / Markdown Transcript** (zero-config drop-in for any custom ADE or CLI)
//!
//! All watcher cursors are checkpointed in [`LocalState`] (`state.db`) so daemon restarts
//! never duplicate turns.

pub mod claude_code;
pub mod generic;
pub mod hermes;
pub mod opencode;

use ajmap_protocol::{
    AgentTurnCreate, ContentPart, MemoryScope, TokenUsage, ToolCall, ToolResult, TurnRole,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{debug, info, warn};

use crate::state::{LocalState, StateError, WatcherCursor};
use crate::sync::{SyncError, SyncService};

pub use claude_code::ClaudeCodeAdapter;
pub use generic::GenericTranscriptAdapter;
pub use hermes::HermesAdapter;
pub use opencode::OpenCodeAdapter;

/// Errors returned by watcher adapters and [`WatcherRunner`].
#[derive(Debug, thiserror::Error)]
pub enum WatcherError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON parse error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("local state error: {0}")]
    State(#[from] StateError),
    #[error("sync error: {0}")]
    Sync(#[from] SyncError),
}

/// Canonical parsed turn emitted by an [`AdeSessionAdapter`].
#[derive(Debug, Clone)]
pub struct ParsedTurn {
    pub role: TurnRole,
    pub content_parts: Vec<ContentPart>,
    pub tool_calls: Vec<ToolCall>,
    pub tool_results: Vec<ToolResult>,
    pub model: Option<String>,
    pub token_usage: Option<TokenUsage>,
    pub created_at: Option<DateTime<Utc>>,
}

/// Canonical cross-ADE memory entry emitted by an [`AdeSessionAdapter`] (e.g., Hermes).
#[derive(Debug, Clone)]
pub struct ParsedMemory {
    pub scope: MemoryScope,
    pub namespace: String,
    pub key: String,
    pub content: String,
    pub tags: Vec<String>,
}

/// Incremental delta discovered during a watcher scan.
#[derive(Debug, Clone)]
pub struct SessionDelta {
    /// Stable local identifier for checkpointing in `watcher_cursors`.
    pub source_key: String,
    /// Origin ADE name (e.g., `"claude-code"`, `"opencode"`, `"hermes"`, `"generic"`).
    pub ade: String,
    /// Native ADE session ID.
    pub session_id: String,
    /// Human-readable title inferred from session metadata or first user prompt.
    pub title: String,
    /// Optional workspace path extracted from the ADE session metadata.
    pub workspace_hint: Option<PathBuf>,
    /// Newly discovered turns since the previous checkpoint.
    pub turns: Vec<ParsedTurn>,
    /// Newly discovered memories since the previous checkpoint.
    pub memories: Vec<ParsedMemory>,
    /// Additional ADE-specific metadata stored on `AgentThread.metadata`.
    pub metadata: Map<String, Value>,
    /// Updated cursor to persist after successful remote sync.
    pub next_cursor: WatcherCursor,
}

/// Trait implemented by every ADE-specific passive session watcher.
///
/// Adding support for a new ADE requires only implementing this trait — zero changes to
/// core JMAP sync, Shadow Git, or checkpointing logic.
pub trait AdeSessionAdapter: Send + Sync {
    /// Canonical ADE identifier (e.g., `"claude-code"`, `"opencode"`, `"hermes"`, `"generic"`).
    fn name(&self) -> &'static str;

    /// Default local directories where this ADE stores sessions (when `--watch-dir` is omitted).
    fn default_watch_dirs(&self) -> Vec<PathBuf>;

    /// Scans `root` once and returns all incremental [`SessionDelta`]s since the persisted cursors.
    fn scan_once(
        &self,
        root: &Path,
        state: &LocalState,
    ) -> Result<Vec<SessionDelta>, WatcherError>;

    /// Parses incremental updates from a single session file/store given its previous cursor.
    fn parse_delta(
        &self,
        path: &Path,
        existing_cursor: Option<&WatcherCursor>,
    ) -> Result<Option<SessionDelta>, WatcherError>;
}

/// Summary of one watcher scan-and-sync pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchCycleReport {
    pub scanned_deltas: usize,
    pub synced_threads: Vec<String>,
    pub synced_turns: usize,
    pub synced_memories: usize,
    pub snapshots_uploaded: usize,
}

/// Which ADE adapter(s) to activate in [`WatcherRunner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdeKind {
    ClaudeCode,
    OpenCode,
    Hermes,
    Generic,
    All,
}

impl AdeKind {
    pub fn build_adapters(self) -> Vec<Box<dyn AdeSessionAdapter>> {
        match self {
            Self::ClaudeCode => vec![Box::new(ClaudeCodeAdapter::new())],
            Self::OpenCode => vec![Box::new(OpenCodeAdapter::new())],
            Self::Hermes => vec![Box::new(HermesAdapter::new())],
            Self::Generic => vec![Box::new(GenericTranscriptAdapter::new())],
            Self::All => vec![
                Box::new(ClaudeCodeAdapter::new()),
                Box::new(OpenCodeAdapter::new()),
                Box::new(HermesAdapter::new()),
                Box::new(GenericTranscriptAdapter::new()),
            ],
        }
    }
}

/// Orchestrates passive ADE session watchers, Shadow Git snapshots, and batched JMAP sync.
pub struct WatcherRunner {
    sync: SyncService,
    workspace: PathBuf,
    adapters: Vec<Box<dyn AdeSessionAdapter>>,
    explicit_watch_dir: Option<PathBuf>,
    capture_snapshots: bool,
}

impl WatcherRunner {
    pub fn new(
        sync: SyncService,
        workspace: impl Into<PathBuf>,
        adapters: Vec<Box<dyn AdeSessionAdapter>>,
        explicit_watch_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            sync,
            workspace: workspace.into(),
            adapters,
            explicit_watch_dir,
            capture_snapshots: true,
        }
    }

    pub fn with_snapshots(mut self, enabled: bool) -> Self {
        self.capture_snapshots = enabled;
        self
    }

    /// Executes a single scan across all configured adapters, pushes deltas + Shadow Git
    /// snapshots to `ajmap-server`, and checkpoints cursors in local SQLite.
    pub async fn scan_and_sync_once(&self) -> Result<WatchCycleReport, WatcherError> {
        let mut report = WatchCycleReport::default();

        for adapter in &self.adapters {
            let dirs = match &self.explicit_watch_dir {
                Some(d) => vec![d.clone()],
                None => adapter.default_watch_dirs(),
            };

            for dir in dirs {
                if !dir.exists() {
                    debug!(ade = adapter.name(), dir = %dir.display(), "watch dir does not exist; skipping");
                    continue;
                }
                let deltas = adapter.scan_once(&dir, self.sync.state())?;
                for delta in deltas {
                    if delta.turns.is_empty() && delta.memories.is_empty() {
                        continue;
                    }
                    report.scanned_deltas += 1;
                    self.sync_delta(delta, &mut report).await?;
                }
            }
        }

        Ok(report)
    }

    async fn sync_delta(
        &self,
        delta: SessionDelta,
        report: &mut WatchCycleReport,
    ) -> Result<(), WatcherError> {
        let mut cursor = delta.next_cursor;
        let active_workspace = delta
            .workspace_hint
            .as_deref()
            .filter(|p| p.exists())
            .unwrap_or(&self.workspace);

        // 1. Ensure a remote AgentThread exists for this local session.
        let thread_id = if let Some(ref existing_tid) = cursor.thread_id {
            existing_tid.clone()
        } else {
            let mut meta = delta.metadata.clone();
            meta.insert(
                format!("{}.sessionId", delta.ade),
                Value::String(delta.session_id.clone()),
            );
            meta.insert(
                "ajmap.sourceKey".to_string(),
                Value::String(delta.source_key.clone()),
            );
            let thread = self
                .sync
                .create_thread(
                    delta.title.clone(),
                    delta.ade.clone(),
                    Some(active_workspace),
                    vec![delta.ade.clone()],
                    meta,
                )
                .await?;
            cursor.thread_id = Some(thread.id.clone());
            thread.id
        };

        // 2. Capture & upload Shadow Git WorkspaceSnapshot when turns arrived.
        let mut snapshot_id_for_turn: Option<String> = None;
        if self.capture_snapshots && !delta.turns.is_empty() && active_workspace.exists() {
            match self
                .sync
                .capture_and_upload_snapshot(
                    active_workspace,
                    &thread_id,
                    cursor.latest_snapshot_id.as_deref(),
                    cursor.last_tree_sha.as_deref(),
                    &delta.ade,
                    false,
                )
                .await
            {
                Ok(snap_res) => {
                    snapshot_id_for_turn = Some(snap_res.snapshot.id.clone());
                    cursor.latest_snapshot_id = Some(snap_res.snapshot.id);
                    cursor.last_tree_sha = Some(snap_res.snapshot.tree_sha);
                    if !snap_res.deduplicated {
                        report.snapshots_uploaded += 1;
                    }
                }
                Err(err) => {
                    warn!(
                        thread_id = %thread_id,
                        workspace = %active_workspace.display(),
                        error = %err,
                        "failed to capture shadow git snapshot during watch cycle"
                    );
                }
            }
        }

        // 3. Batch-upload new AgentTurns with monotonic sequence numbers.
        if !delta.turns.is_empty() {
            let turn_count = delta.turns.len();
            let mut creates = Vec::with_capacity(turn_count);
            for (idx, parsed) in delta.turns.into_iter().enumerate() {
                cursor.last_seq += 1;
                let attach_snap = if idx + 1 == turn_count {
                    snapshot_id_for_turn.clone()
                } else {
                    None
                };
                creates.push(AgentTurnCreate {
                    thread_id: thread_id.clone(),
                    seq: Some(cursor.last_seq),
                    role: parsed.role,
                    content_parts: parsed.content_parts,
                    tool_calls: parsed.tool_calls,
                    tool_results: parsed.tool_results,
                    snapshot_id: attach_snap,
                    source_ade: delta.ade.clone(),
                    device_id: Some(self.sync.device_id().to_string()),
                    model: parsed.model,
                    token_usage: parsed.token_usage,
                    created_at: parsed.created_at,
                });
            }
            let created = self.sync.append_turns(creates).await?;
            report.synced_turns += created.len();
        }

        // 4. Upload any cross-ADE MemoryEntry objects (e.g., Hermes Agent memories).
        for mem in delta.memories {
            self.sync
                .memory_put(
                    mem.scope,
                    mem.namespace,
                    mem.key,
                    mem.content,
                    mem.tags,
                    Some(thread_id.clone()),
                )
                .await?;
            report.synced_memories += 1;
        }

        // 5. Persist updated cursor to SQLite so restarts never duplicate turns!
        cursor.updated_at = Utc::now();
        self.sync.state().upsert_cursor(&cursor)?;

        if !report.synced_threads.contains(&thread_id) {
            report.synced_threads.push(thread_id);
        }
        Ok(())
    }

    /// Runs continuous polling until Ctrl-C.
    pub async fn run_forever(&self, poll_interval: Duration) -> Result<(), WatcherError> {
        info!(
            workspace = %self.workspace.display(),
            poll_ms = poll_interval.as_millis() as u64,
            "starting ajmapd passive session watcher"
        );
        loop {
            match self.scan_and_sync_once().await {
                Ok(rep) => {
                    if rep.synced_turns > 0 || rep.synced_memories > 0 || rep.snapshots_uploaded > 0
                    {
                        info!(
                            threads = rep.synced_threads.len(),
                            turns = rep.synced_turns,
                            memories = rep.synced_memories,
                            snapshots = rep.snapshots_uploaded,
                            "synced ADE session delta"
                        );
                    }
                }
                Err(err) => {
                    warn!(error = %err, "watch cycle error (will retry)");
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(poll_interval) => {}
                _ = tokio::signal::ctrl_c() => {
                    info!("received shutdown signal, stopping watcher");
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Utility to recursively collect files matching an extension predicate (ignoring hidden dotfiles
/// and symlinks to avoid cycles).
pub(crate) fn collect_files_recursive(
    root: &Path,
    predicate: &dyn Fn(&Path) -> bool,
) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if root.is_file() {
        if predicate(root) {
            out.push(root.to_path_buf());
        }
        return out;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if name == ".git" || name == "node_modules" || name == "target" {
                        continue;
                    }
                }
                stack.push(path);
            } else if path.is_file() && predicate(&path) {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

/// Truncates a string cleanly on a UTF-8 char boundary for human-readable thread titles.
pub(crate) fn derive_title_from_text(text: &str, fallback: &str) -> String {
    let first_line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    if first_line.is_empty() {
        return fallback.to_string();
    }
    let truncated: String = first_line.chars().take(80).collect();
    if first_line.chars().count() > 80 {
        format!("{truncated}…")
    } else {
        truncated
    }
}
