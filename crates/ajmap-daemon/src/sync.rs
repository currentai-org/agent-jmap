//! High-level Agent-JMAP sync service unifying [`AjmapClient`], [`ShadowGit`], and [`LocalState`].
//!
//! Shared across all `ajmapd` surfaces (`watch`, `mcp`, `acp-proxy`, `snapshot`, `restore`,
//! `handoff`, and `workspace attach`).

use ajmap_protocol::{
    AgentThread, AgentThreadCreate, AgentThreadFilter, AgentThreadPatch, AgentTurn,
    AgentTurnCreate, AgentTurnFilter, AjmapClient, ClientError, ContentPart, GetRequest,
    GetResponse, MemoryEntry, MemoryEntryCreate, MemoryEntryFilter, MemoryEntryPatch, MemoryScope,
    QueryRequest, QueryResponse, Request, ResultReference, SetRequest, SetResponse, ThreadStatus,
    WorkspaceSnapshot, WorkspaceSnapshotCreate, TYPE_AGENT_THREAD, TYPE_AGENT_TURN,
    TYPE_MEMORY_ENTRY, TYPE_WORKSPACE_SNAPSHOT,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::Path;

use crate::shadow_git::{RestoreOptions, RestoreReport, ShadowGit, ShadowGitError};
use crate::state::{LocalState, StateError, WorkspaceBinding};

/// Errors returned by [`SyncService`].
#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    #[error("JMAP client error: {0}")]
    Client(#[from] ClientError),
    #[error("Shadow Git error: {0}")]
    ShadowGit(#[from] ShadowGitError),
    #[error("local state error: {0}")]
    State(#[from] StateError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("thread '{0}' not found")]
    ThreadNotFound(String),
    #[error("snapshot '{0}' not found")]
    SnapshotNotFound(String),
    #[error("server rejected mutation: {0}")]
    MutationRejected(String),
}

/// Result of exporting a portable cross-ADE handoff.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffExportResult {
    pub thread_id: String,
    pub title: String,
    pub snapshot_id: Option<String>,
    pub tree_sha: Option<String>,
    pub changed_files: usize,
    pub turn_count: usize,
    pub summary_markdown: String,
}

/// Result of importing a portable cross-ADE handoff into a target workspace/ADE.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffImportResult {
    pub thread: AgentThread,
    pub turns: Vec<AgentTurn>,
    pub latest_snapshot: Option<WorkspaceSnapshot>,
    pub workspace_restored: bool,
    pub restore_strategy: Option<String>,
    pub restored_path: Option<String>,
    pub safety_snapshot_path: Option<String>,
    pub prompt_context: String,
}

/// Outcome of capturing and uploading a workspace snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotUploadResult {
    pub snapshot: WorkspaceSnapshot,
    pub deduplicated: bool,
}

/// Reusable async Agent-JMAP sync engine.
#[derive(Debug, Clone)]
pub struct SyncService {
    client: AjmapClient,
    account_id: String,
    state: LocalState,
    device_id: String,
}

impl SyncService {
    /// Connects to `server_url` with `bearer_token`, runs RFC 8620 discovery
    /// (`GET /.well-known/jmap-agents`), and opens `state_dir/state.db`.
    pub async fn connect(
        server_url: &str,
        bearer_token: &str,
        state_dir: &Path,
        device_id_override: Option<&str>,
    ) -> Result<Self, SyncError> {
        let (client, session) = AjmapClient::discover(server_url, bearer_token).await?;
        let account_id = AjmapClient::primary_account_id(&session)?.to_string();
        let state = LocalState::open_in_dir(state_dir)?;
        let device_id = state.device_id(device_id_override)?;
        Ok(Self {
            client,
            account_id,
            state,
            device_id,
        })
    }

    /// Constructs a [`SyncService`] from an already-discovered [`AjmapClient`] and [`LocalState`].
    pub fn from_parts(
        client: AjmapClient,
        account_id: impl Into<String>,
        state: LocalState,
        device_id: impl Into<String>,
    ) -> Self {
        Self {
            client,
            account_id: account_id.into(),
            state,
            device_id: device_id.into(),
        }
    }

    pub fn client(&self) -> &AjmapClient {
        &self.client
    }

    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    pub fn state(&self) -> &LocalState {
        &self.state
    }

    pub fn device_id(&self) -> &str {
        &self.device_id
    }

    // ------------------------------------------------------------------------
    // Threads & Turns
    // ------------------------------------------------------------------------

    /// Queries and fetches `AgentThread`s in a single pipelined JMAP `#resultReference` roundtrip.
    pub async fn list_threads(
        &self,
        filter: Option<AgentThreadFilter>,
        limit: Option<u64>,
    ) -> Result<Vec<AgentThread>, SyncError> {
        let mut q = QueryRequest::new(&self.account_id);
        q.filter = filter;
        q.limit = limit;

        let get = GetRequest {
            account_id: self.account_id.clone(),
            ids: None,
            properties: None,
        };

        let req = Request::builder()
            .call_typed(format!("{TYPE_AGENT_THREAD}/query"), &q, "q0")?
            .call_with_refs(
                format!("{TYPE_AGENT_THREAD}/get"),
                &get,
                [(
                    "ids".to_string(),
                    ResultReference::new("q0", format!("{TYPE_AGENT_THREAD}/query"), "/ids"),
                )],
                "g0",
            )?
            .build();

        let resp = self.client.call(&req).await?;
        let get_resp: GetResponse<AgentThread> = resp
            .parse_response("g0")
            .map_err(ClientError::ResponseParse)?;
        Ok(get_resp.list)
    }

    /// Fetches a single `AgentThread` by ID.
    pub async fn get_thread(&self, thread_id: &str) -> Result<AgentThread, SyncError> {
        let resp = self
            .client
            .get_threads(&GetRequest {
                account_id: self.account_id.clone(),
                ids: Some(vec![thread_id.to_string()]),
                properties: None,
            })
            .await?;
        resp.list
            .into_iter()
            .next()
            .ok_or_else(|| SyncError::ThreadNotFound(thread_id.to_string()))
    }

    /// Creates a new `AgentThread` populated with inspected workspace Git metadata (if available).
    pub async fn create_thread(
        &self,
        title: impl Into<String>,
        source_ade: impl Into<String>,
        workspace: Option<&Path>,
        tags: Vec<String>,
        metadata: Map<String, Value>,
    ) -> Result<AgentThread, SyncError> {
        let ws_info = workspace.and_then(|p| ShadowGit::inspect(p).ok());
        let create = AgentThreadCreate {
            title: title.into(),
            source_ade: source_ade.into(),
            repo_fingerprint: ws_info.as_ref().and_then(|i| i.repo_fingerprint.clone()),
            repo_remote: ws_info.as_ref().and_then(|i| i.repo_remote.clone()),
            branch: ws_info.as_ref().and_then(|i| i.branch.clone()),
            latest_snapshot_id: None,
            status: ThreadStatus::Active,
            tags,
            metadata,
        };

        let mut req = SetRequest::new(&self.account_id);
        let mut map = BTreeMap::new();
        map.insert("t0".to_string(), create);
        req.create = Some(map);

        let resp = self.client.set_threads(&req).await?;
        if let Some(mut created) = resp.created {
            if let Some(thread) = created.remove("t0") {
                return Ok(thread);
            }
        }
        Err(SyncError::MutationRejected(format!(
            "failed to create AgentThread: {:?}",
            resp.not_created
        )))
    }

    /// Appends one or more `AgentTurn`s in batched `AgentTurn/set` calls.
    pub async fn append_turns(
        &self,
        turns: Vec<AgentTurnCreate>,
    ) -> Result<Vec<AgentTurn>, SyncError> {
        if turns.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_created = Vec::with_capacity(turns.len());
        // Batch in chunks of 100 to stay well within server maxTurnsPerBatch (250).
        for chunk in turns.chunks(100) {
            let mut create_map = BTreeMap::new();
            for (idx, turn) in chunk.iter().enumerate() {
                create_map.insert(format!("u{idx:04}"), turn.clone());
            }
            let mut req = SetRequest::new(&self.account_id);
            req.create = Some(create_map);
            let resp = self.client.set_turns(&req).await?;
            if let Some(not_created) = resp.not_created {
                if !not_created.is_empty() {
                    return Err(SyncError::MutationRejected(format!(
                        "AgentTurn/set rejected turns: {not_created:?}"
                    )));
                }
            }
            if let Some(created) = resp.created {
                all_created.extend(created.into_values());
            }
        }
        Ok(all_created)
    }

    /// Fetches all `AgentTurn`s for `thread_id` ordered by `(seq ASC, createdAt ASC, id ASC)`
    /// in a single pipelined `#resultReference` roundtrip.
    pub async fn get_thread_turns(
        &self,
        thread_id: &str,
        limit: Option<u64>,
    ) -> Result<Vec<AgentTurn>, SyncError> {
        let mut q = QueryRequest::new(&self.account_id);
        q.filter = Some(AgentTurnFilter {
            thread_id: Some(thread_id.to_string()),
            ..AgentTurnFilter::default()
        });
        q.limit = limit;

        let get = GetRequest {
            account_id: self.account_id.clone(),
            ids: None,
            properties: None,
        };

        let req = Request::builder()
            .call_typed(format!("{TYPE_AGENT_TURN}/query"), &q, "q0")?
            .call_with_refs(
                format!("{TYPE_AGENT_TURN}/get"),
                &get,
                [(
                    "ids".to_string(),
                    ResultReference::new("q0", format!("{TYPE_AGENT_TURN}/query"), "/ids"),
                )],
                "g0",
            )?
            .build();

        let resp = self.client.call(&req).await?;
        let mut turns: Vec<AgentTurn> = resp
            .parse_response::<GetResponse<AgentTurn>>("g0")
            .map_err(ClientError::ResponseParse)?
            .list;
        turns.sort_by(|a, b| {
            a.seq
                .cmp(&b.seq)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(turns)
    }

    // ------------------------------------------------------------------------
    // Shadow Git Snapshots & Workspace Restore
    // ------------------------------------------------------------------------

    /// Captures `workspace` via [`ShadowGit::capture`], uploads the Git bundle + optional patch
    /// to `/jmap/upload/{accountId}`, and atomically creates a `WorkspaceSnapshot` + updates
    /// `AgentThread.latestSnapshotId` in one batched JMAP request.
    ///
    /// If `previous_tree_sha` matches the newly captured `tree_sha` and `force_new` is `false`
    /// and `parent_snapshot_id` is `Some`, returns the existing snapshot without re-uploading.
    pub async fn capture_and_upload_snapshot(
        &self,
        workspace: &Path,
        thread_id: &str,
        parent_snapshot_id: Option<&str>,
        previous_tree_sha: Option<&str>,
        captured_by_ade: &str,
        force_new: bool,
    ) -> Result<SnapshotUploadResult, SyncError> {
        let captured = ShadowGit::capture(workspace)?;

        // Tree SHA deduplication when unchanged.
        if !force_new {
            if let (Some(prev_tree), Some(prev_snap_id)) = (previous_tree_sha, parent_snapshot_id) {
                if prev_tree == captured.tree_sha {
                    if let Ok(existing) = self.get_snapshot(prev_snap_id).await {
                        return Ok(SnapshotUploadResult {
                            snapshot: existing,
                            deduplicated: true,
                        });
                    }
                }
            }
        }

        // Upload Git bundle blob.
        let bundle_upload = self
            .client
            .upload_blob(
                &self.account_id,
                "application/x-git-bundle",
                captured.bundle_bytes,
            )
            .await?;

        // Upload optional unified diff patch blob for lightweight inspection.
        let patch_blob_id = match captured.patch_bytes {
            Some(patch) if !patch.is_empty() => {
                let up = self
                    .client
                    .upload_blob(&self.account_id, "text/x-diff", patch)
                    .await?;
                Some(up.blob_id)
            }
            _ => None,
        };

        let snap_create = WorkspaceSnapshotCreate {
            thread_id: thread_id.to_string(),
            parent_snapshot_id: parent_snapshot_id.map(String::from),
            base_commit_sha: captured.base_commit_sha.clone(),
            tree_sha: captured.tree_sha.clone(),
            bundle_blob_id: Some(bundle_upload.blob_id),
            patch_blob_id,
            changed_files: captured.changed_files,
            captured_by_ade: captured_by_ade.to_string(),
            device_id: Some(self.device_id.clone()),
            encryption: None,
        };

        // Pipeline WorkspaceSnapshot/set + AgentThread/set(update latestSnapshotId="#s0") in 1 HTTP call!
        let mut snap_set = SetRequest::<WorkspaceSnapshotCreate>::new(&self.account_id);
        let mut snap_map = BTreeMap::new();
        snap_map.insert("s0".to_string(), snap_create);
        snap_set.create = Some(snap_map);

        let mut thread_set =
            SetRequest::<AgentThreadCreate, AgentThreadPatch>::new(&self.account_id);
        let mut thread_updates = BTreeMap::new();
        thread_updates.insert(
            thread_id.to_string(),
            AgentThreadPatch {
                latest_snapshot_id: Some(Some("#s0".to_string())),
                branch: captured
                    .workspace_info
                    .branch
                    .clone()
                    .map(Some),
                ..AgentThreadPatch::default()
            },
        );
        thread_set.update = Some(thread_updates);

        let req = Request::builder()
            .call_typed(format!("{TYPE_WORKSPACE_SNAPSHOT}/set"), &snap_set, "c0")?
            .call_typed(format!("{TYPE_AGENT_THREAD}/set"), &thread_set, "c1")?
            .build();

        let resp = self.client.call(&req).await?;
        let snap_resp: SetResponse<WorkspaceSnapshot> = resp
            .parse_response("c0")
            .map_err(ClientError::ResponseParse)?;
        let snapshot = snap_resp
            .created
            .and_then(|mut m| m.remove("s0"))
            .ok_or_else(|| {
                SyncError::MutationRejected(format!(
                    "WorkspaceSnapshot/set failed: {:?}",
                    snap_resp.not_created
                ))
            })?;

        // Update local workspace binding cache if present.
        let ws_key = LocalState::normalize_workspace_key(workspace);
        let _ = self.state.upsert_workspace_binding(&WorkspaceBinding {
            workspace_path: ws_key,
            thread_id: thread_id.to_string(),
            last_snapshot_id: Some(snapshot.id.clone()),
            last_tree_sha: Some(snapshot.tree_sha.clone()),
            repo_fingerprint: captured.workspace_info.repo_fingerprint.clone(),
            updated_at: Utc::now(),
        });

        Ok(SnapshotUploadResult {
            snapshot,
            deduplicated: false,
        })
    }

    /// Fetches a `WorkspaceSnapshot` metadata object by ID.
    pub async fn get_snapshot(&self, snapshot_id: &str) -> Result<WorkspaceSnapshot, SyncError> {
        let resp = self
            .client
            .get_snapshots(&GetRequest {
                account_id: self.account_id.clone(),
                ids: Some(vec![snapshot_id.to_string()]),
                properties: None,
            })
            .await?;
        resp.list
            .into_iter()
            .next()
            .ok_or_else(|| SyncError::SnapshotNotFound(snapshot_id.to_string()))
    }

    /// Downloads `snapshot_id`'s Git bundle from `ajmap-server` and safely restores it into `workspace`.
    pub async fn restore_workspace_snapshot(
        &self,
        workspace: &Path,
        snapshot_id: &str,
        mut options: RestoreOptions,
    ) -> Result<RestoreReport, SyncError> {
        let snapshot = self.get_snapshot(snapshot_id).await?;
        let blob_id = snapshot
            .bundle_blob_id
            .as_deref()
            .ok_or(ShadowGitError::MissingBundle)?;
        let bytes = self
            .client
            .download_blob(&self.account_id, blob_id, "snapshot.bundle")
            .await?;

        if options.safety_dir.is_none() {
            options.safety_dir = Some(self.state.safety_snapshot_dir()?);
        }

        let report = ShadowGit::restore_snapshot(workspace, &snapshot, &bytes, &options)?;

        // Record local workspace binding.
        let ws_key = LocalState::normalize_workspace_key(&report.restored_path);
        let info = ShadowGit::inspect(&report.restored_path).ok();
        let _ = self.state.upsert_workspace_binding(&WorkspaceBinding {
            workspace_path: ws_key,
            thread_id: snapshot.thread_id.clone(),
            last_snapshot_id: Some(snapshot.id.clone()),
            last_tree_sha: Some(snapshot.tree_sha.clone()),
            repo_fingerprint: info.and_then(|i| i.repo_fingerprint),
            updated_at: Utc::now(),
        });

        Ok(report)
    }

    // ------------------------------------------------------------------------
    // Cross-ADE Handoff & Workspace Attach
    // ------------------------------------------------------------------------

    /// Exports the current workspace & thread as a portable cross-ADE handoff bundle.
    pub async fn export_handoff(
        &self,
        workspace: &Path,
        thread_id: Option<&str>,
        title: Option<&str>,
        ade: &str,
        summary_note: Option<&str>,
    ) -> Result<HandoffExportResult, SyncError> {
        // Resolve or create the thread.
        let thread = if let Some(tid) = thread_id {
            self.get_thread(tid).await?
        } else if let Some(binding) = self.state.get_workspace_binding(workspace)? {
            match self.get_thread(&binding.thread_id).await {
                Ok(t) => t,
                Err(_) => {
                    let default_title = title.unwrap_or("Cross-ADE Handoff").to_string();
                    self.create_thread(default_title, ade, Some(workspace), vec!["handoff".into()], Map::new())
                        .await?
                }
            }
        } else {
            let dir_name = workspace
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("workspace");
            let default_title = title
                .map(String::from)
                .unwrap_or_else(|| format!("Handoff: {dir_name}"));
            self.create_thread(default_title, ade, Some(workspace), vec!["handoff".into()], Map::new())
                .await?
        };

        // Capture & upload workspace snapshot.
        let binding = self.state.get_workspace_binding(workspace)?;
        let snap_res = self
            .capture_and_upload_snapshot(
                workspace,
                &thread.id,
                thread.latest_snapshot_id.as_deref(),
                binding.as_ref().and_then(|b| b.last_tree_sha.as_deref()),
                ade,
                false,
            )
            .await?;

        // Optionally append a handoff summary note turn.
        if let Some(note) = summary_note {
            if !note.trim().is_empty() {
                self.append_turns(vec![AgentTurnCreate {
                    thread_id: thread.id.clone(),
                    seq: None,
                    role: ajmap_protocol::TurnRole::Assistant,
                    content_parts: vec![ContentPart::text(format!("[Handoff Note] {note}"))],
                    tool_calls: Vec::new(),
                    tool_results: Vec::new(),
                    snapshot_id: Some(snap_res.snapshot.id.clone()),
                    source_ade: ade.to_string(),
                    device_id: Some(self.device_id.clone()),
                    model: None,
                    token_usage: None,
                    created_at: Some(Utc::now()),
                }])
                .await?;
            }
        }

        let turns = self.get_thread_turns(&thread.id, Some(200)).await?;
        let summary_markdown = format_handoff_summary(&thread, &turns, Some(&snap_res.snapshot));

        Ok(HandoffExportResult {
            thread_id: thread.id,
            title: thread.title,
            snapshot_id: Some(snap_res.snapshot.id),
            tree_sha: Some(snap_res.snapshot.tree_sha),
            changed_files: snap_res.snapshot.changed_files.len(),
            turn_count: turns.len(),
            summary_markdown,
        })
    }

    /// Imports an `AgentThread`, all its `AgentTurn`s, and optionally restores its latest
    /// `WorkspaceSnapshot` into `workspace` via Shadow Git.
    pub async fn import_handoff(
        &self,
        thread_id: &str,
        workspace: Option<&Path>,
        restore_workspace: bool,
        restore_opts: RestoreOptions,
    ) -> Result<HandoffImportResult, SyncError> {
        let thread = self.get_thread(thread_id).await?;
        let turns = self.get_thread_turns(thread_id, Some(500)).await?;
        let latest_snapshot = match thread.latest_snapshot_id.as_deref() {
            Some(sid) => self.get_snapshot(sid).await.ok(),
            None => None,
        };

        let mut workspace_restored = false;
        let mut restore_strategy = None;
        let mut restored_path = None;
        let mut safety_snapshot_path = None;

        if restore_workspace {
            if let (Some(ws), Some(ref snap)) = (workspace, &latest_snapshot) {
                let report = self
                    .restore_workspace_snapshot(ws, &snap.id, restore_opts)
                    .await?;
                workspace_restored = true;
                restore_strategy = Some(report.strategy);
                restored_path = Some(report.restored_path.to_string_lossy().into_owned());
                safety_snapshot_path = report
                    .safety_snapshot_path
                    .map(|p| p.to_string_lossy().into_owned());
            }
        }

        let prompt_context = format_handoff_summary(&thread, &turns, latest_snapshot.as_ref());

        Ok(HandoffImportResult {
            thread,
            turns,
            latest_snapshot,
            workspace_restored,
            restore_strategy,
            restored_path,
            safety_snapshot_path,
            prompt_context,
        })
    }

    /// Binds a local workspace directory to a remote `AgentThread` (creating one if `thread_id`
    /// is omitted) and optionally restores its latest snapshot.
    pub async fn attach_workspace(
        &self,
        workspace: &Path,
        thread_id: Option<&str>,
        title: Option<&str>,
        ade: &str,
        restore: bool,
        restore_opts: RestoreOptions,
    ) -> Result<(WorkspaceBinding, Option<RestoreReport>), SyncError> {
        let info = ShadowGit::inspect(workspace)?;
        let thread = match thread_id {
            Some(tid) => self.get_thread(tid).await?,
            None => {
                let default_title = title.map(String::from).unwrap_or_else(|| {
                    info.work_root
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("workspace")
                        .to_string()
                });
                self.create_thread(default_title, ade, Some(workspace), Vec::new(), Map::new())
                    .await?
            }
        };

        let mut restore_report = None;
        if restore {
            if let Some(ref snap_id) = thread.latest_snapshot_id {
                restore_report = Some(
                    self.restore_workspace_snapshot(workspace, snap_id, restore_opts)
                        .await?,
                );
            }
        }

        let binding = WorkspaceBinding {
            workspace_path: LocalState::normalize_workspace_key(&info.work_root),
            thread_id: thread.id.clone(),
            last_snapshot_id: thread.latest_snapshot_id.clone(),
            last_tree_sha: restore_report.as_ref().map(|r| r.tree_sha.clone()),
            repo_fingerprint: info.repo_fingerprint,
            updated_at: Utc::now(),
        };
        self.state.upsert_workspace_binding(&binding)?;

        Ok((binding, restore_report))
    }

    // ------------------------------------------------------------------------
    // Cross-ADE Shared Memory (`MemoryEntry`)
    // ------------------------------------------------------------------------

    /// Stores or updates (via provenance-preserving supersession when `key` already exists in
    /// `(scope, namespace)`) a cross-ADE `MemoryEntry`.
    pub async fn memory_put(
        &self,
        scope: MemoryScope,
        namespace: impl Into<String>,
        key: impl Into<String>,
        content: impl Into<String>,
        tags: Vec<String>,
        provenance_thread_id: Option<String>,
    ) -> Result<MemoryEntry, SyncError> {
        let namespace = namespace.into();
        let key = key.into();
        let content = content.into();

        // Check if an active (non-superseded) memory already exists for (scope, namespace, key).
        let existing = self
            .memory_search(MemoryEntryFilter {
                scope: Some(scope),
                namespace: Some(namespace.clone()),
                key: Some(key.clone()),
                include_superseded: Some(false),
                ..MemoryEntryFilter::default()
            }, Some(5))
            .await?;

        let create = MemoryEntryCreate {
            scope,
            namespace,
            key,
            content,
            tags,
            provenance_thread_id,
            superseded_by_id: None,
        };

        let mut set_req = SetRequest::<MemoryEntryCreate, MemoryEntryPatch>::new(&self.account_id);
        let mut creates = BTreeMap::new();
        creates.insert("m0".to_string(), create);
        set_req.create = Some(creates);

        // Supersede previous entries atomically using `#m0` creation ID reference!
        if !existing.is_empty() {
            let mut updates = BTreeMap::new();
            for old in existing {
                updates.insert(
                    old.id,
                    MemoryEntryPatch {
                        superseded_by_id: Some(Some("#m0".to_string())),
                        ..MemoryEntryPatch::default()
                    },
                );
            }
            set_req.update = Some(updates);
        }

        let resp = self.client.set_memories(&set_req).await?;
        resp.created
            .and_then(|mut m| m.remove("m0"))
            .ok_or_else(|| {
                SyncError::MutationRejected(format!(
                    "MemoryEntry/set failed: {:?}",
                    resp.not_created
                ))
            })
    }

    /// Queries and fetches matching `MemoryEntry` items in a single pipelined `#resultReference` call.
    pub async fn memory_search(
        &self,
        filter: MemoryEntryFilter,
        limit: Option<u64>,
    ) -> Result<Vec<MemoryEntry>, SyncError> {
        let mut q = QueryRequest::new(&self.account_id);
        q.filter = Some(filter);
        q.limit = limit;

        let get = GetRequest {
            account_id: self.account_id.clone(),
            ids: None,
            properties: None,
        };

        let req = Request::builder()
            .call_typed(format!("{TYPE_MEMORY_ENTRY}/query"), &q, "q0")?
            .call_with_refs(
                format!("{TYPE_MEMORY_ENTRY}/get"),
                &get,
                [(
                    "ids".to_string(),
                    ResultReference::new("q0", format!("{TYPE_MEMORY_ENTRY}/query"), "/ids"),
                )],
                "g0",
            )?
            .build();

        let resp = self.client.call(&req).await?;
        let get_resp: GetResponse<MemoryEntry> = resp
            .parse_response("g0")
            .map_err(ClientError::ResponseParse)?;
        Ok(get_resp.list)
    }

    /// Queries `AgentThread` IDs directly (exposed helper).
    pub async fn query_thread_ids(
        &self,
        filter: Option<AgentThreadFilter>,
        limit: Option<u64>,
    ) -> Result<QueryResponse, SyncError> {
        let mut q = QueryRequest::new(&self.account_id);
        q.filter = filter;
        q.limit = limit;
        Ok(self.client.query_threads(&q).await?)
    }
}

/// Formats a portable, ADE-agnostic Markdown handoff briefing from a thread, its turns, and
/// its latest workspace snapshot.
pub fn format_handoff_summary(
    thread: &AgentThread,
    turns: &[AgentTurn],
    snapshot: Option<&WorkspaceSnapshot>,
) -> String {
    let mut out = String::new();
    out.push_str(&format!("# Agent-JMAP Handoff: {}\n\n", thread.title));
    out.push_str(&format!("- **Thread ID:** `{}`\n", thread.id));
    out.push_str(&format!("- **Origin ADE:** `{}`\n", thread.source_ade));
    if let Some(ref branch) = thread.branch {
        out.push_str(&format!("- **Branch:** `{branch}`\n"));
    }
    if let Some(snap) = snapshot {
        out.push_str(&format!(
            "- **Latest Snapshot:** `{}` (base `{}`, {} changed file(s))\n",
            snap.id,
            &snap.base_commit_sha[..snap.base_commit_sha.len().min(12)],
            snap.changed_files.len()
        ));
        if !snap.changed_files.is_empty() {
            out.push_str("\n## Changed Files\n");
            for f in &snap.changed_files {
                out.push_str(&format!("- `{}` ({:?})\n", f.path, f.status));
            }
        }
    }

    out.push_str(&format!("\n## Conversation History ({} turns)\n", turns.len()));
    for turn in turns {
        out.push_str(&format!(
            "\n### [Turn {} | {} | {}]\n",
            turn.seq,
            turn.role.as_str(),
            turn.source_ade
        ));
        for part in &turn.content_parts {
            match part {
                ContentPart::Text { text } => {
                    out.push_str(text);
                    out.push('\n');
                }
                ContentPart::Thinking { text } => {
                    out.push_str(&format!("> _Thinking:_ {text}\n"));
                }
                ContentPart::CodeDiff { path, diff } => {
                    out.push_str(&format!("```diff\n# {path}\n{diff}\n```\n"));
                }
                ContentPart::Image { blob_id, alt, .. } => {
                    out.push_str(&format!(
                        "[Image: {} ({})]\n",
                        alt.as_deref().unwrap_or("attachment"),
                        blob_id
                    ));
                }
                ContentPart::BlobRef { blob_id, name, .. } => {
                    out.push_str(&format!(
                        "[Blob: {} ({})]\n",
                        name.as_deref().unwrap_or("blob"),
                        blob_id
                    ));
                }
            }
        }
        for tc in &turn.tool_calls {
            out.push_str(&format!(
                "- Tool call `{}` (`{}`): `{}`\n",
                tc.name, tc.id, tc.arguments
            ));
        }
        for tr in &turn.tool_results {
            let preview = tr
                .output
                .as_deref()
                .unwrap_or("")
                .chars()
                .take(240)
                .collect::<String>();
            out.push_str(&format!(
                "- Tool result `{}` (error={}): {}\n",
                tr.tool_call_id, tr.is_error, preview
            ));
        }
    }
    out
}
