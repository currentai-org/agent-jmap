//! Unified `ajmapd` CLI definition (`clap`) and command dispatcher.

use clap::{Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;
use std::time::Duration;

use crate::acp_proxy::{infer_ade_name_from_command, AcpProxy, AcpProxyConfig};
use crate::mcp::McpServer;
use crate::shadow_git::RestoreOptions;
use crate::state::LocalState;
use crate::sync::SyncService;
use crate::watchers::{AdeKind, WatcherRunner};

/// Zero-fork Agent-JMAP local sync daemon (`ajmapd`).
#[derive(Debug, Parser)]
#[command(
    name = "ajmapd",
    version,
    about = "ADE-agnostic zero-fork sync daemon for Agent-JMAP v1 (Shadow Git, Watchers, MCP, ACP Proxy)"
)]
pub struct Cli {
    /// Directory for local daemon SQLite state (`state.db`) and safety snapshots.
    #[arg(long, env = "AJMAP_STATE_DIR", global = true)]
    pub state_dir: Option<PathBuf>,

    /// Stable device identifier override (defaults to a generated UUID stored in state.db).
    #[arg(long, env = "AJMAP_DEVICE_ID", global = true)]
    pub device_id: Option<String>,

    #[command(subcommand)]
    pub command: Commands,
}

/// Shared Agent-JMAP server connection flags.
#[derive(Debug, Clone, Args)]
pub struct ConnectionArgs {
    /// Base URL of the Agent-JMAP sync server (e.g., `http://127.0.0.1:8787`).
    #[arg(long, env = "AJMAP_SERVER")]
    pub server: String,

    /// Bearer authentication token for the Agent-JMAP server.
    #[arg(long, env = "AJMAP_TOKEN")]
    pub token: String,
}

/// CLI selector for passive ADE watcher adapter(s).
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum AdeArg {
    ClaudeCode,
    /// Spelled `opencode`, as the README and this help text give it; `open-code` still works.
    #[value(name = "opencode", alias = "open-code")]
    OpenCode,
    Hermes,
    Generic,
    All,
}

impl From<AdeArg> for AdeKind {
    fn from(value: AdeArg) -> Self {
        match value {
            AdeArg::ClaudeCode => AdeKind::ClaudeCode,
            AdeArg::OpenCode => AdeKind::OpenCode,
            AdeArg::Hermes => AdeKind::Hermes,
            AdeArg::Generic => AdeKind::Generic,
            AdeArg::All => AdeKind::All,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Passively watch unmodified ADE session logs and sync turns + Shadow Git snapshots.
    Watch {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Local repository/workspace directory paired with the watched sessions.
        #[arg(long)]
        workspace: PathBuf,

        /// Which ADE adapter(s) to watch (`claude-code`, `opencode`, `hermes`, `generic`, `all`).
        #[arg(long, value_enum, default_value_t = AdeArg::All)]
        ade: AdeArg,

        /// Explicit directory or file to scan instead of the ADE's default home location.
        #[arg(long)]
        watch_dir: Option<PathBuf>,

        /// Polling interval in milliseconds when watching continuously.
        #[arg(long, default_value_t = 2000)]
        poll_interval_ms: u64,

        /// Run a single scan-and-sync cycle and exit (useful for cron/hooks/CI).
        #[arg(long)]
        once: bool,

        /// Skip Shadow Git workspace snapshot capture during watch cycles.
        #[arg(long)]
        no_snapshots: bool,
    },

    /// Capture and upload a Shadow Git WorkspaceSnapshot without touching real `.git/` state.
    Snapshot {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Local repository/workspace directory to snapshot.
        #[arg(long)]
        workspace: PathBuf,

        /// Target `AgentThread` ID to attach the snapshot to.
        #[arg(long)]
        thread: String,

        /// ADE label recorded on `WorkspaceSnapshot.capturedByAde`.
        #[arg(long, default_value = "ajmapd-cli")]
        ade: String,

        /// Upload a new snapshot even if `treeSha` matches the previous snapshot.
        #[arg(long)]
        force: bool,
    },

    /// Download and safely restore a `WorkspaceSnapshot` into a local workspace/worktree/branch.
    Restore {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Target repository or directory to restore into.
        #[arg(long)]
        workspace: PathBuf,

        /// `WorkspaceSnapshot` ID to restore.
        #[arg(long)]
        snapshot: String,

        /// Overwrite dirty local files (after capturing an automatic local safety snapshot).
        #[arg(long)]
        force: bool,

        /// Perform a conflict-safe 3-way Git merge when local edits exist.
        #[arg(long)]
        merge: bool,

        /// Create an isolated Git worktree at this path and restore into it instead.
        #[arg(long)]
        worktree: Option<PathBuf>,

        /// Import the snapshot onto a local Git branch without touching the current working tree.
        #[arg(long)]
        branch: Option<String>,
    },

    /// Run the zero-fork MCP JSON-RPC 2.0 sync server over stdin/stdout.
    Mcp {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Default local workspace path for MCP snapshot/restore/handoff tool calls.
        #[arg(long)]
        workspace: Option<PathBuf>,

        /// Default ADE identifier attributed to snapshots/exports from this MCP instance.
        #[arg(long, default_value = "mcp")]
        ade: String,
    },

    /// Wrap any Agent Client Protocol (ACP) stdio agent and transparently mirror sessions.
    AcpProxy {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Local workspace directory passed to the ACP agent and captured via Shadow Git.
        #[arg(long)]
        workspace: PathBuf,

        /// Optional ADE identifier (defaults to `acp:<agent-binary>`).
        #[arg(long)]
        ade: Option<String>,

        /// Disable automatic Shadow Git snapshots on turn completion.
        #[arg(long)]
        no_snapshots: bool,

        /// Child ACP agent command and arguments after `--`.
        #[arg(required = true, last = true)]
        agent_cmd: Vec<String>,
    },

    /// Pull a full `AgentThread` (turns + latest workspace snapshot) to resume in any ADE.
    Handoff {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// `AgentThread` ID to import and hand off.
        thread_id: String,

        /// Target workspace directory to restore files into.
        #[arg(long)]
        target: PathBuf,

        /// Overwrite dirty local files in `--target` (after capturing a local safety snapshot).
        #[arg(long)]
        force: bool,

        /// Attempt a conflict-safe 3-way merge if `--target` has local edits.
        #[arg(long)]
        merge: bool,

        /// Only fetch conversation context without modifying files in `--target`.
        #[arg(long)]
        no_restore: bool,

        /// Emit structured JSON instead of Markdown summary.
        #[arg(long)]
        json: bool,
    },

    /// Manage local workspace-to-thread bindings (`ajmapd workspace attach` / `status`).
    Workspace {
        #[command(subcommand)]
        action: WorkspaceCommands,
    },
}

#[derive(Debug, Subcommand)]
pub enum WorkspaceCommands {
    /// Attach a local workspace directory to an `AgentThread` (and optionally restore its snapshot).
    Attach {
        #[command(flatten)]
        conn: ConnectionArgs,

        /// Local workspace directory to attach.
        #[arg(long)]
        workspace: PathBuf,

        /// Existing `AgentThread` ID to attach (creates a new thread if omitted).
        #[arg(long)]
        thread: Option<String>,

        /// Title when creating a new thread.
        #[arg(long)]
        title: Option<String>,

        /// Origin ADE identifier when creating a new thread.
        #[arg(long, default_value = "ajmapd-cli")]
        ade: String,

        /// Immediately restore the attached thread's latest `WorkspaceSnapshot`.
        #[arg(long)]
        restore: bool,

        /// Force overwrite if restoring into a dirty workspace.
        #[arg(long)]
        force: bool,

        /// Attempt 3-way merge if restoring into a dirty workspace.
        #[arg(long)]
        merge: bool,
    },

    /// Show the current local Agent-JMAP attachment state for a workspace.
    Status {
        /// Local workspace directory to inspect.
        #[arg(long, default_value = ".")]
        workspace: PathBuf,
    },
}

/// Top-level CLI execution error.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Sync(#[from] crate::sync::SyncError),
    #[error(transparent)]
    Watcher(#[from] crate::watchers::WatcherError),
    #[error(transparent)]
    AcpProxy(#[from] crate::acp_proxy::AcpProxyError),
    #[error(transparent)]
    State(#[from] crate::state::StateError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Executes a parsed [`Cli`] command. Returns process exit code.
pub async fn run(cli: Cli) -> Result<i32, CliError> {
    let state_dir = cli
        .state_dir
        .unwrap_or_else(LocalState::default_state_dir);
    let device_override = cli.device_id.as_deref();

    match cli.command {
        Commands::Watch {
            conn,
            workspace,
            ade,
            watch_dir,
            poll_interval_ms,
            once,
            no_snapshots,
        } => {
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let adapters = AdeKind::from(ade).build_adapters();
            let runner = WatcherRunner::new(sync, workspace, adapters, watch_dir)
                .with_snapshots(!no_snapshots);
            if once {
                let report = runner.scan_and_sync_once().await?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                runner
                    .run_forever(Duration::from_millis(poll_interval_ms))
                    .await?;
            }
            Ok(0)
        }

        Commands::Snapshot {
            conn,
            workspace,
            thread,
            ade,
            force,
        } => {
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let existing_thread = sync.get_thread(&thread).await?;
            let binding = sync.state().get_workspace_binding(&workspace)?;
            let res = sync
                .capture_and_upload_snapshot(
                    &workspace,
                    &existing_thread.id,
                    existing_thread.latest_snapshot_id.as_deref(),
                    binding.as_ref().and_then(|b| b.last_tree_sha.as_deref()),
                    &ade,
                    force,
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(0)
        }

        Commands::Restore {
            conn,
            workspace,
            snapshot,
            force,
            merge,
            worktree,
            branch,
        } => {
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let opts = RestoreOptions {
                force,
                three_way_merge: merge,
                create_safety_snapshot: true,
                safety_dir: None,
                target_worktree: worktree,
                target_branch: branch,
            };
            let report = sync
                .restore_workspace_snapshot(&workspace, &snapshot, opts)
                .await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "restoredPath": report.restored_path,
                    "snapshotId": report.snapshot_id,
                    "treeSha": report.tree_sha,
                    "baseCommitSha": report.base_commit_sha,
                    "strategy": report.strategy,
                    "safetySnapshotPath": report.safety_snapshot_path,
                    "createdBranch": report.created_branch,
                    "appliedFiles": report.applied_files,
                }))?
            );
            Ok(0)
        }

        Commands::Mcp {
            conn,
            workspace,
            ade,
        } => {
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let server = McpServer::new(sync, workspace, ade);
            server.run_stdio().await?;
            Ok(0)
        }

        Commands::AcpProxy {
            conn,
            workspace,
            ade,
            no_snapshots,
            agent_cmd,
        } => {
            let (cmd, args) = agent_cmd
                .split_first()
                .ok_or_else(|| CliError::Message("expected agent command after `--`".into()))?;
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let ade_name = ade.unwrap_or_else(|| infer_ade_name_from_command(cmd));
            let proxy = AcpProxy::new(
                sync,
                AcpProxyConfig {
                    command: cmd.clone(),
                    args: args.to_vec(),
                    workspace,
                    ade_name,
                    capture_snapshots: !no_snapshots,
                },
            );
            let exit_code = proxy.run_stdio().await?;
            Ok(exit_code)
        }

        Commands::Handoff {
            conn,
            thread_id,
            target,
            force,
            merge,
            no_restore,
            json,
        } => {
            let sync =
                SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                    .await?;
            let opts = RestoreOptions {
                force,
                three_way_merge: merge,
                create_safety_snapshot: true,
                ..RestoreOptions::default()
            };
            let result = sync
                .import_handoff(&thread_id, Some(&target), !no_restore, opts)
                .await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&result)?);
            } else {
                println!("{}", result.prompt_context);
                if result.workspace_restored {
                    eprintln!(
                        "\n[ajmapd] Restored workspace at {} (strategy: {})",
                        result.restored_path.as_deref().unwrap_or(""),
                        result.restore_strategy.as_deref().unwrap_or("unknown")
                    );
                }
            }
            Ok(0)
        }

        Commands::Workspace { action } => match action {
            WorkspaceCommands::Attach {
                conn,
                workspace,
                thread,
                title,
                ade,
                restore,
                force,
                merge,
            } => {
                let sync =
                    SyncService::connect(&conn.server, &conn.token, &state_dir, device_override)
                        .await?;
                let opts = RestoreOptions {
                    force,
                    three_way_merge: merge,
                    create_safety_snapshot: true,
                    ..RestoreOptions::default()
                };
                let (binding, report) = sync
                    .attach_workspace(
                        &workspace,
                        thread.as_deref(),
                        title.as_deref(),
                        &ade,
                        restore,
                        opts,
                    )
                    .await?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "binding": binding,
                        "restored": report.as_ref().map(|r| serde_json::json!({
                            "path": r.restored_path,
                            "snapshotId": r.snapshot_id,
                            "strategy": r.strategy,
                            "appliedFiles": r.applied_files,
                        }))
                    }))?
                );
                Ok(0)
            }
            WorkspaceCommands::Status { workspace } => {
                let state = LocalState::open_in_dir(&state_dir)?;
                let binding = state.get_workspace_binding(&workspace)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "workspace": LocalState::normalize_workspace_key(&workspace),
                        "attached": binding.is_some(),
                        "binding": binding,
                    }))?
                );
                Ok(0)
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn watched_ade(spelling: &str) -> AdeArg {
        let cli = Cli::try_parse_from([
            "ajmapd",
            "watch",
            "--server",
            "http://127.0.0.1:8787",
            "--token",
            "t",
            "--workspace",
            ".",
            "--ade",
            spelling,
        ])
        .unwrap_or_else(|e| panic!("--ade {spelling}: {e}"));
        match cli.command {
            Commands::Watch { ade, .. } => ade,
            other => panic!("parsed as {other:?}"),
        }
    }

    #[test]
    fn the_readme_spelling_opencode_selects_the_opencode_watcher() {
        assert!(matches!(watched_ade("opencode"), AdeArg::OpenCode));
        assert!(matches!(watched_ade("open-code"), AdeArg::OpenCode));
    }
}
