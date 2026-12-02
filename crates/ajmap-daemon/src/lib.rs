//! # `ajmap-daemon` (`ajmapd`)
//!
//! ADE-agnostic, zero-fork local sync daemon for **Agent-JMAP v1**
//! (`urn:currentai:params:jmap:agents:v1`).
//!
//! Enables *any* existing unmodified ADE (Claude Code, OpenCode, Hermes Agent, Orca,
//! Cursor, Antigravity, or custom CLI agents) to synchronize conversations, uncommitted
//! workspace files, and shared memory across devices via three composable surfaces:
//!
//! 1. **Isolated Shadow Git Workspace Engine** ([`shadow_git`]) — zero mutation of real `.git/`.
//! 2. **Passive ADE Session Watchers** ([`watchers`]) — pluggable [`AdeSessionAdapter`] trait
//!    with concrete adapters for Claude Code, OpenCode, Hermes Agent, and Generic JSONL/Markdown.
//! 3. **Zero-Fork MCP Sync Server** ([`mcp`]) — standard JSON-RPC 2.0 over stdio.
//! 4. **Transparent ACP Proxy** ([`acp_proxy`]) — wraps any Agent Client Protocol stdio agent.

pub mod acp_proxy;
pub mod cli;
pub mod mcp;
pub mod shadow_git;
pub mod state;
pub mod sync;
pub mod watchers;

pub use acp_proxy::{AcpProxy, AcpProxyConfig, AcpProxyError};
pub use mcp::{McpServer, MCP_PROTOCOL_VERSION};
pub use shadow_git::{
    CapturedSnapshot, RestoreOptions, RestoreReport, ShadowGit, ShadowGitError, WorkspaceInfo,
    EMPTY_BASE_COMMIT_SHA,
};
pub use state::{LocalState, StateError, WatcherCursor, WorkspaceBinding};
pub use sync::{
    format_handoff_summary, HandoffExportResult, HandoffImportResult, SnapshotUploadResult,
    SyncError, SyncService,
};
pub use watchers::{
    AdeKind, AdeSessionAdapter, ClaudeCodeAdapter, GenericTranscriptAdapter, HermesAdapter,
    OpenCodeAdapter, ParsedMemory, ParsedTurn, SessionDelta, WatchCycleReport, WatcherError,
    WatcherRunner,
};
