use ajmap_daemon::{
    AcpProxy, AcpProxyConfig, AdeKind, GenericTranscriptAdapter, HermesAdapter, McpServer,
    OpenCodeAdapter, RestoreOptions, ShadowGit, SyncService, WatcherRunner,
};
use ajmap_protocol::{ContentPart, MemoryEntryFilter, MemoryScope, TurnRole};
use ajmap_server::{build_router, AppState, ServerConfig, StaticAccountSpec};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

struct TestServer {
    _tmp: TempDir,
    base_url: String,
    token: String,
}

impl TestServer {
    async fn start() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let token = "tok_test_daemon".to_string();
        let mut config = ServerConfig {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            base_url: None,
            sqlite_path: tmp.path().join("server.db"),
            blob_dir: tmp.path().join("blobs"),
            ..ServerConfig::default()
        };
        config.static_tokens.insert(
            token.clone(),
            StaticAccountSpec::new("acc_dev", "dev@example.com"),
        );

        let state = AppState::from_config(config).expect("init server app state");
        let router = build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");

        tokio::spawn(async move {
            axum::serve(listener, router).await.expect("serve");
        });

        Self {
            _tmp: tmp,
            base_url: format!("http://{addr}"),
            token,
        }
    }

    async fn connect_sync(&self, state_dir: &Path, device_id: &str) -> SyncService {
        SyncService::connect(&self.base_url, &self.token, state_dir, Some(device_id))
            .await
            .expect("connect SyncService")
    }
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_sample_repo(dir: &Path) -> String {
    std::fs::create_dir_all(dir.join("src")).unwrap();
    git(dir, &["init", "-q"]);
    git(dir, &["config", "user.name", "Test Engineer"]);
    git(dir, &["config", "user.email", "eng@example.com"]);
    std::fs::write(dir.join(".gitignore"), "*.log\n").unwrap();
    std::fs::write(dir.join("src/auth.rs"), "pub fn refresh() -> bool { false }\n").unwrap();
    std::fs::write(dir.join("src/config.rs"), "pub const TIMEOUT: u64 = 10;\n").unwrap();
    std::fs::write(dir.join("obsolete.txt"), "remove me\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "initial commit"]);
    git(dir, &["rev-parse", "HEAD"]).trim().to_string()
}

fn sha256_file(path: &Path) -> String {
    let bytes = std::fs::read(path).expect("read file for sha256");
    hex::encode(Sha256::digest(&bytes))
}

#[tokio::test]
async fn test_1_shadow_git_zero_pollution_roundtrip() {
    let server = TestServer::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let repo_a = tmp.path().join("repo-a");
    let repo_b = tmp.path().join("repo-b");

    let base_sha = init_sample_repo(&repo_a);
    git(
        tmp.path(),
        &[
            "clone",
            "-q",
            &repo_a.to_string_lossy(),
            &repo_b.to_string_lossy(),
        ],
    );

    // Make tracked edit (unstaged), tracked edit (staged), deletion, untracked file, and ignored file in Repo A!
    std::fs::write(
        repo_a.join("src/auth.rs"),
        "pub fn refresh() -> bool { true /* mutex fixed */ }\n",
    )
    .unwrap();
    std::fs::write(repo_a.join("src/config.rs"), "pub const TIMEOUT: u64 = 30;\n").unwrap();
    git(&repo_a, &["add", "src/config.rs"]);
    std::fs::remove_file(repo_a.join("obsolete.txt")).unwrap();
    std::fs::write(
        repo_a.join("src/new_helper.rs"),
        "pub fn helper() -> &'static str { \"brand new untracked\" }\n",
    )
    .unwrap();
    std::fs::write(repo_a.join("debug.log"), "ignored build log\n").unwrap();

    // Snapshot Repo A's real `.git` invariants BEFORE Shadow Git capture.
    let status_before = git(&repo_a, &["status", "--porcelain"]);
    let head_before = git(&repo_a, &["rev-parse", "HEAD"]);
    let cached_diff_before = git(&repo_a, &["diff", "--cached"]);
    let index_hash_before = sha256_file(&repo_a.join(".git/index"));
    let refs_before = git(&repo_a, &["for-each-ref"]);

    // Capture via ShadowGit directly to verify manifest details.
    let captured = ShadowGit::capture(&repo_a).expect("shadow capture");
    assert_eq!(captured.base_commit_sha, base_sha);
    assert!(!captured.bundle_bytes.is_empty());
    assert!(captured.patch_bytes.is_some());
    assert!(
        captured
            .changed_files
            .iter()
            .any(|f| f.path == "src/auth.rs"),
        "expected modified src/auth.rs"
    );
    assert!(
        captured
            .changed_files
            .iter()
            .any(|f| f.path == "src/new_helper.rs"),
        "expected untracked src/new_helper.rs"
    );
    assert!(
        !captured.changed_files.iter().any(|f| f.path == "debug.log"),
        "gitignored file must not be captured"
    );

    // Upload snapshot to ajmap-server via SyncService.
    let sync_a = server
        .connect_sync(&tmp.path().join("state-a"), "device-a")
        .await;
    let thread = sync_a
        .create_thread(
            "OAuth refresh fix",
            "claude-code",
            Some(&repo_a),
            vec!["auth".into()],
            serde_json::Map::new(),
        )
        .await
        .expect("create thread");

    let uploaded = sync_a
        .capture_and_upload_snapshot(&repo_a, &thread.id, None, None, "claude-code", false)
        .await
        .expect("upload snapshot");
    assert!(!uploaded.deduplicated);
    assert!(uploaded.snapshot.bundle_blob_id.is_some());

    // ASSERT ZERO POLLUTION of Repo A!
    assert_eq!(git(&repo_a, &["status", "--porcelain"]), status_before);
    assert_eq!(git(&repo_a, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(git(&repo_a, &["diff", "--cached"]), cached_diff_before);
    assert_eq!(sha256_file(&repo_a.join(".git/index")), index_hash_before);
    assert_eq!(git(&repo_a, &["for-each-ref"]), refs_before);

    // Restore into Repo B from ajmap-server!
    let sync_b = server
        .connect_sync(&tmp.path().join("state-b"), "device-b")
        .await;
    let report = sync_b
        .restore_workspace_snapshot(&repo_b, &uploaded.snapshot.id, RestoreOptions::default())
        .await
        .expect("restore snapshot into repo B");
    assert_eq!(report.strategy, "clean-apply");
    assert_eq!(git(&repo_b, &["rev-parse", "HEAD"]).trim(), base_sha);

    // Verify exact modified tracked files, deleted file, and untracked file in Repo B!
    assert_eq!(
        std::fs::read_to_string(repo_b.join("src/auth.rs")).unwrap(),
        "pub fn refresh() -> bool { true /* mutex fixed */ }\n"
    );
    assert_eq!(
        std::fs::read_to_string(repo_b.join("src/config.rs")).unwrap(),
        "pub const TIMEOUT: u64 = 30;\n"
    );
    assert!(
        !repo_b.join("obsolete.txt").exists(),
        "deleted file must be removed in Repo B"
    );
    assert_eq!(
        std::fs::read_to_string(repo_b.join("src/new_helper.rs")).unwrap(),
        "pub fn helper() -> &'static str { \"brand new untracked\" }\n"
    );
    assert!(
        !repo_b.join("debug.log").exists(),
        "ignored file must not appear in Repo B"
    );

    // Also test isolated worktree restore & branch restore without touching Repo B's working tree!
    let wt_path = tmp.path().join("repo-b-wt");
    let wt_report = sync_b
        .restore_workspace_snapshot(
            &repo_b,
            &uploaded.snapshot.id,
            RestoreOptions {
                target_worktree: Some(wt_path.clone()),
                ..RestoreOptions::default()
            },
        )
        .await
        .expect("worktree restore");
    assert_eq!(wt_report.strategy, "worktree");
    assert!(wt_path.join("src/new_helper.rs").exists());

    let br_report = sync_b
        .restore_workspace_snapshot(
            &repo_b,
            &uploaded.snapshot.id,
            RestoreOptions {
                target_branch: Some("ajmap/restored".to_string()),
                ..RestoreOptions::default()
            },
        )
        .await
        .expect("branch restore");
    assert_eq!(br_report.strategy, "branch");
    assert_eq!(br_report.created_branch.as_deref(), Some("ajmap/restored"));
}

#[tokio::test]
async fn test_2_zero_fork_cross_ade_handoff_watcher_to_mcp() {
    let server = TestServer::start().await;
    let tmp = tempfile::tempdir().unwrap();

    let ws_a = tmp.path().join("workspace-a");
    let ws_b = tmp.path().join("workspace-b");
    let _base = init_sample_repo(&ws_a);
    git(
        tmp.path(),
        &[
            "clone",
            "-q",
            &ws_a.to_string_lossy(),
            &ws_b.to_string_lossy(),
        ],
    );

    // ADE A (Claude Code): edit tracked file + create untracked file + write native JSONL transcript.
    std::fs::write(
        ws_a.join("src/auth.rs"),
        "pub fn refresh() -> bool { /* guarded */ true }\n",
    )
    .unwrap();
    std::fs::write(
        ws_a.join("src/handoff_note.rs"),
        "pub const FROM_CLAUDE: &str = \"hello opencode\";\n",
    )
    .unwrap();

    let claude_dir = tmp.path().join("claude-projects/my-repo");
    std::fs::create_dir_all(&claude_dir).unwrap();
    let jsonl_path = claude_dir.join("session-abc.jsonl");
    let initial_jsonl = format!(
        "{}\n{}\n{}\n{}\n",
        json!({
            "type": "user",
            "sessionId": "session-abc",
            "cwd": ws_a.to_string_lossy(),
            "timestamp": "2026-12-02T20:00:00Z",
            "message": { "role": "user", "content": "Fix the auth refresh race and add handoff_note.rs" }
        }),
        json!({
            "type": "assistant",
            "sessionId": "session-abc",
            "cwd": ws_a.to_string_lossy(),
            "timestamp": "2026-12-02T20:00:02Z",
            "message": {
                "role": "assistant",
                "model": "claude-sonnet-4",
                "content": [
                    { "type": "thinking", "thinking": "Inspecting src/auth.rs first." },
                    { "type": "tool_use", "id": "tu_1", "name": "edit_file", "input": { "path": "src/auth.rs" } }
                ],
                "usage": { "input_tokens": 120, "output_tokens": 45 }
            }
        }),
        json!({
            "type": "user",
            "sessionId": "session-abc",
            "cwd": ws_a.to_string_lossy(),
            "timestamp": "2026-12-02T20:00:03Z",
            "message": {
                "role": "user",
                "content": [
                    { "type": "tool_result", "tool_use_id": "tu_1", "content": "edited src/auth.rs" }
                ]
            }
        }),
        json!({
            "type": "assistant",
            "sessionId": "session-abc",
            "cwd": ws_a.to_string_lossy(),
            "timestamp": "2026-12-02T20:00:05Z",
            "message": {
                "role": "assistant",
                "model": "claude-sonnet-4",
                "content": [
                    { "type": "text", "text": "Fixed refresh race in src/auth.rs and added src/handoff_note.rs." }
                ]
            }
        })
    );
    std::fs::write(&jsonl_path, &initial_jsonl).unwrap();

    // Run passive watcher scan on Device A!
    let state_a_dir = tmp.path().join("state-a");
    let sync_a = server.connect_sync(&state_a_dir, "laptop-claude").await;
    let runner = WatcherRunner::new(
        sync_a.clone(),
        &ws_a,
        AdeKind::ClaudeCode.build_adapters(),
        Some(claude_dir.clone()),
    );
    let report1 = runner.scan_and_sync_once().await.expect("first watch scan");
    assert_eq!(report1.synced_threads.len(), 1);
    assert_eq!(report1.synced_turns, 4);
    assert_eq!(report1.snapshots_uploaded, 1);

    // Simulate daemon restart on Device A -> verify SQLite cursor prevents duplicate turns!
    let sync_a_restarted = server.connect_sync(&state_a_dir, "laptop-claude").await;
    let runner_restarted = WatcherRunner::new(
        sync_a_restarted,
        &ws_a,
        AdeKind::ClaudeCode.build_adapters(),
        Some(claude_dir.clone()),
    );
    let report2 = runner_restarted
        .scan_and_sync_once()
        .await
        .expect("second watch scan after restart");
    assert_eq!(report2.synced_turns, 0, "restart must never duplicate turns");
    assert_eq!(report2.snapshots_uploaded, 0);

    // Append 1 more turn to JSONL -> verify incremental sync picks up ONLY the new turn!
    let mut updated_jsonl = initial_jsonl;
    updated_jsonl.push_str(&format!(
        "{}\n",
        json!({
            "type": "user",
            "sessionId": "session-abc",
            "cwd": ws_a.to_string_lossy(),
            "timestamp": "2026-12-02T20:01:00Z",
            "message": { "role": "user", "content": "Handing off to OpenCode on workstation." }
        })
    ));
    std::fs::write(&jsonl_path, updated_jsonl).unwrap();
    let report3 = runner_restarted
        .scan_and_sync_once()
        .await
        .expect("incremental watch scan");
    assert_eq!(report3.synced_turns, 1);

    // ADE B (e.g., OpenCode / Hermes) on Workspace B connects to `ajmapd mcp` over stdio!
    let sync_b = server
        .connect_sync(&tmp.path().join("state-b"), "workstation-opencode")
        .await;
    let mcp = McpServer::new(sync_b, Some(ws_b.clone()), "opencode");

    // Drive full MCP JSON-RPC 2.0 session over duplex streams:
    // initialize -> notifications/initialized -> tools/list -> ajmap_list_threads -> ajmap_handoff_import
    let (mut client_w, server_r) = tokio::io::duplex(64 * 1024);
    let (server_w, client_r) = tokio::io::duplex(64 * 1024);

    let mcp_task = tokio::spawn(async move {
        mcp.run_over_io(BufReader::new(server_r), server_w)
            .await
            .expect("mcp stdio loop");
    });

    let mut reader = BufReader::new(client_r);

    // Helper to send JSON-RPC line and read one response line.
    async fn rpc(
        w: &mut tokio::io::DuplexStream,
        r: &mut BufReader<tokio::io::DuplexStream>,
        msg: Value,
    ) -> Value {
        let mut line = serde_json::to_string(&msg).unwrap();
        line.push('\n');
        w.write_all(line.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        let mut resp_line = String::new();
        r.read_line(&mut resp_line).await.unwrap();
        serde_json::from_str(&resp_line).expect("valid JSON-RPC response")
    }

    // 1. initialize
    let init_resp = rpc(
        &mut client_w,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05", "clientInfo": { "name": "opencode" } }
        }),
    )
    .await;
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "ajmapd");

    // 2. notifications/initialized (no response expected)
    client_w
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await
        .unwrap();
    client_w.flush().await.unwrap();

    // 3. tools/list
    let tools_resp = rpc(
        &mut client_w,
        &mut reader,
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await;
    let tool_names: Vec<&str> = tools_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(tool_names.contains(&"ajmap_list_threads"));
    assert!(tool_names.contains(&"ajmap_handoff_import"));
    assert!(tool_names.contains(&"ajmap_memory_search"));

    // 4. tools/call -> ajmap_list_threads
    let list_resp = rpc(
        &mut client_w,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "ajmap_list_threads", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(list_resp["result"]["isError"], false);
    let threads = list_resp["result"]["structuredContent"]["threads"]
        .as_array()
        .unwrap();
    assert_eq!(threads.len(), 1);
    let thread_id = threads[0]["id"].as_str().unwrap().to_string();
    assert_eq!(threads[0]["sourceAde"], "claude-code");

    // 5. tools/call -> ajmap_handoff_import(restore_workspace: true)
    let import_resp = rpc(
        &mut client_w,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "ajmap_handoff_import",
                "arguments": {
                    "thread_id": thread_id,
                    "restore_workspace": true
                }
            }
        }),
    )
    .await;
    assert_eq!(import_resp["result"]["isError"], false);
    let imported = &import_resp["result"]["structuredContent"];
    assert_eq!(imported["workspaceRestored"], true);
    let turns = imported["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 5);
    assert_eq!(turns[0]["role"], "user");
    assert_eq!(turns[1]["toolCalls"][0]["name"], "edit_file");
    assert_eq!(turns[2]["role"], "tool");
    assert_eq!(
        turns[4]["contentParts"][0]["text"],
        "Handing off to OpenCode on workstation."
    );

    // Assert Workspace B now has the EXACT edited tracked file AND exact untracked file!
    assert_eq!(
        std::fs::read_to_string(ws_b.join("src/auth.rs")).unwrap(),
        "pub fn refresh() -> bool { /* guarded */ true }\n"
    );
    assert_eq!(
        std::fs::read_to_string(ws_b.join("src/handoff_note.rs")).unwrap(),
        "pub const FROM_CLAUDE: &str = \"hello opencode\";\n"
    );

    drop(client_w);
    mcp_task.await.unwrap();
}

#[tokio::test]
async fn test_3_transparent_acp_proxy_end_to_end() {
    let server = TestServer::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("acp-repo");
    let _base = init_sample_repo(&workspace);

    // Tiny mock ACP agent written in pure POSIX shell (no external runtime dependencies!).
    // Handles initialize, session/new, and session/prompt (emitting streaming session/update
    // notifications, mutating a file in workspace, and returning stopReason=end_turn).
    let mock_agent_path = tmp.path().join("mock-acp-agent.sh");
    let mock_script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":false}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-sess-99"}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-99","update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"Planning patch..."}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-99","update":{"sessionUpdate":"tool_call","toolCallId":"tc_1","title":"write_file","rawInput":{"path":"src/acp_output.rs"}}}}'
      printf 'pub fn from_acp() -> i32 { 7 }\n' > src/acp_output.rs
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-99","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc_1","status":"completed","rawOutput":"wrote src/acp_output.rs"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-99","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Created src/acp_output.rs successfully."}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
"#;
    std::fs::write(&mock_agent_path, mock_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&mock_agent_path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&mock_agent_path, perms).unwrap();
    }

    let sync = server
        .connect_sync(&tmp.path().join("state-acp"), "acp-host")
        .await;
    let proxy = AcpProxy::new(
        sync.clone(),
        AcpProxyConfig {
            command: mock_agent_path.to_string_lossy().into_owned(),
            args: Vec::new(),
            workspace: workspace.clone(),
            ade_name: "acp:mock-agent".to_string(),
            capture_snapshots: true,
        },
    );

    let client_input = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":1}}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/new\",\"params\":{\"cwd\":\".\"}}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"acp-sess-99\",\"prompt\":[{\"type\":\"text\",\"text\":\"Create src/acp_output.rs\"}]}}\n"
    );

    let (proxy_w, mut test_r) = tokio::io::duplex(64 * 1024);
    let read_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut test_r, &mut buf)
            .await
            .unwrap();
        buf
    });

    let exit_code = proxy
        .run_over_io(BufReader::new(client_input.as_bytes()), proxy_w)
        .await
        .expect("run acp proxy");
    assert_eq!(exit_code, 0);

    let client_output = read_task.await.unwrap();
    // 1. Verify the client received 100% untouched transparent ACP JSON-RPC frames!
    let out_str = String::from_utf8(client_output).unwrap();
    let lines: Vec<Value> = out_str
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid ACP json line"))
        .collect();
    assert_eq!(lines.len(), 7);
    assert_eq!(lines[0]["id"], 1);
    assert_eq!(lines[0]["result"]["protocolVersion"], 1);
    assert_eq!(lines[1]["id"], 2);
    assert_eq!(lines[1]["result"]["sessionId"], "acp-sess-99");
    assert_eq!(lines[2]["method"], "session/update");
    assert_eq!(lines[6]["id"], 3);
    assert_eq!(lines[6]["result"]["stopReason"], "end_turn");

    // 2. Verify ajmap-server automatically received mirrored AgentThread + AgentTurns + Snapshot!
    let threads = sync.list_threads(None, Some(10)).await.expect("list threads");
    assert_eq!(threads.len(), 1);
    let thread = &threads[0];
    assert_eq!(thread.source_ade, "acp:mock-agent");
    assert_eq!(
        thread.metadata.get("acp.sessionId").and_then(Value::as_str),
        Some("acp-sess-99")
    );
    assert!(
        thread.latest_snapshot_id.is_some(),
        "ACP proxy should have captured a Shadow Git snapshot on turn completion"
    );

    let turns = sync
        .get_thread_turns(&thread.id, Some(20))
        .await
        .expect("get mirrored turns");
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0].role, TurnRole::User);
    assert_eq!(
        turns[0].content_parts,
        vec![ContentPart::text("Create src/acp_output.rs")]
    );
    assert_eq!(turns[1].role, TurnRole::Assistant);
    assert!(turns[1]
        .content_parts
        .iter()
        .any(|p| matches!(p, ContentPart::Text { text } if text.contains("src/acp_output.rs"))));
    assert!(turns[1]
        .content_parts
        .iter()
        .any(|p| matches!(p, ContentPart::Thinking { text } if text.contains("Planning patch"))));
    assert_eq!(turns[1].tool_calls.len(), 1);
    assert_eq!(turns[1].tool_calls[0].name, "write_file");
    assert_eq!(turns[1].tool_results.len(), 1);
    assert!(turns[1].snapshot_id.is_some());
}

#[tokio::test]
async fn test_4_cross_ade_shared_memory_via_mcp() {
    let server = TestServer::start().await;
    let tmp = tempfile::tempdir().unwrap();

    // ADE A writes shared memory via MCP `ajmap_memory_put`.
    let sync_a = server
        .connect_sync(&tmp.path().join("state-mem-a"), "ade-claude")
        .await;
    let mcp_a = McpServer::new(sync_a, None, "claude-code");

    let put1 = mcp_a
        .handle_message(json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "ajmap_memory_put",
                "arguments": {
                    "scope": "project",
                    "namespace": "repo:currentai/agent-jmap",
                    "key": "testing-conventions",
                    "content": "Always run cargo clippy --workspace --all-targets -- -D warnings.",
                    "tags": ["rust", "ci"]
                }
            }
        }))
        .await
        .expect("put1 response");
    assert_eq!(put1["result"]["isError"], false);
    let first_id = put1["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // ADE B searches & retrieves via MCP `ajmap_memory_search`.
    let sync_b = server
        .connect_sync(&tmp.path().join("state-mem-b"), "ade-hermes")
        .await;
    let mcp_b = McpServer::new(sync_b, None, "hermes");

    let search1 = mcp_b
        .handle_message(json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "ajmap_memory_search",
                "arguments": {
                    "scope": "project",
                    "text": "clippy"
                }
            }
        }))
        .await
        .expect("search1 response");
    assert_eq!(search1["result"]["isError"], false);
    let entries = search1["result"]["structuredContent"]["entries"]
        .as_array()
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["id"], first_id);
    assert_eq!(entries[0]["key"], "testing-conventions");

    // ADE B supersedes the memory with updated guidance.
    let put2 = mcp_b
        .handle_message(json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "ajmap_memory_put",
                "arguments": {
                    "scope": "project",
                    "namespace": "repo:currentai/agent-jmap",
                    "key": "testing-conventions",
                    "content": "Run cargo test --workspace AND cargo clippy --workspace --all-targets -- -D warnings.",
                    "tags": ["rust", "ci", "tests"]
                }
            }
        }))
        .await
        .expect("put2 response");
    assert_eq!(put2["result"]["isError"], false);
    let second_id = put2["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(first_id, second_id);

    // Default search (include_superseded=false) returns only the latest version.
    let search2 = mcp_a
        .handle_message(json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": {
                "name": "ajmap_memory_search",
                "arguments": {
                    "scope": "project",
                    "namespace": "repo:currentai/agent-jmap"
                }
            }
        }))
        .await
        .expect("search2 response");
    let active_entries = search2["result"]["structuredContent"]["entries"]
        .as_array()
        .unwrap();
    assert_eq!(active_entries.len(), 1);
    assert_eq!(active_entries[0]["id"], second_id);

    // Searching with include_superseded=true shows full audit chain.
    let search_all = mcp_a
        .handle_message(json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": {
                "name": "ajmap_memory_search",
                "arguments": {
                    "scope": "project",
                    "namespace": "repo:currentai/agent-jmap",
                    "include_superseded": true
                }
            }
        }))
        .await
        .expect("search_all response");
    let all_entries = search_all["result"]["structuredContent"]["entries"]
        .as_array()
        .unwrap();
    assert_eq!(all_entries.len(), 2);
}

#[tokio::test]
async fn test_5_opencode_hermes_and_generic_adapters_sync() {
    let server = TestServer::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("shared-ws");
    let _base = init_sample_repo(&workspace);

    let sync = server
        .connect_sync(&tmp.path().join("state-multi"), "multi-ade-box")
        .await;

    // 1. OpenCode hierarchical JSON store (`storage/session`, `storage/message`, `storage/part`).
    let oc_dir = tmp.path().join("opencode-data");
    std::fs::create_dir_all(oc_dir.join("storage/session/proj1")).unwrap();
    std::fs::create_dir_all(oc_dir.join("storage/message/oc_s1")).unwrap();
    std::fs::create_dir_all(oc_dir.join("storage/part/oc_m1")).unwrap();
    std::fs::write(
        oc_dir.join("storage/session/proj1/oc_s1.json"),
        json!({ "id": "oc_s1", "title": "OpenCode Refactor", "directory": workspace.to_string_lossy() }).to_string(),
    )
    .unwrap();
    std::fs::write(
        oc_dir.join("storage/message/oc_s1/oc_m1.json"),
        json!({ "id": "oc_m1", "role": "assistant", "modelID": "claude-sonnet-4" }).to_string(),
    )
    .unwrap();
    std::fs::write(
        oc_dir.join("storage/part/oc_m1/p1.json"),
        json!({ "type": "text", "text": "Refactored module cleanly in OpenCode." }).to_string(),
    )
    .unwrap();

    let oc_runner = WatcherRunner::new(
        sync.clone(),
        &workspace,
        vec![Box::new(OpenCodeAdapter::new())],
        Some(oc_dir),
    );
    let oc_rep = oc_runner.scan_and_sync_once().await.expect("opencode scan");
    assert_eq!(oc_rep.synced_threads.len(), 1);
    assert_eq!(oc_rep.synced_turns, 1);

    // 2. Hermes JSONL with both conversation turn AND memory entry.
    let hermes_dir = tmp.path().join("hermes-data");
    std::fs::create_dir_all(&hermes_dir).unwrap();
    std::fs::write(
        hermes_dir.join("h1.jsonl"),
        format!(
            "{}\n{}\n",
            json!({ "session_id": "hermes-1", "role": "user", "content": "Remember our deploy command." }),
            json!({ "type": "memory", "scope": "org", "namespace": "team:infra", "key": "deploy-cmd", "content": "just deploy-prod" })
        ),
    )
    .unwrap();

    let hermes_runner = WatcherRunner::new(
        sync.clone(),
        &workspace,
        vec![Box::new(HermesAdapter::new())],
        Some(hermes_dir),
    );
    let hermes_rep = hermes_runner
        .scan_and_sync_once()
        .await
        .expect("hermes scan");
    assert_eq!(hermes_rep.synced_turns, 1);
    assert_eq!(hermes_rep.synced_memories, 1);

    let mems = sync
        .memory_search(
            MemoryEntryFilter {
                scope: Some(MemoryScope::Org),
                key: Some("deploy-cmd".into()),
                ..MemoryEntryFilter::default()
            },
            Some(5),
        )
        .await
        .expect("query hermes memory");
    assert_eq!(mems.len(), 1);
    assert_eq!(mems[0].content, "just deploy-prod");

    // 3. Generic Markdown transcript adapter.
    let gen_dir = tmp.path().join("generic-transcripts");
    std::fs::create_dir_all(&gen_dir).unwrap();
    std::fs::write(
        gen_dir.join("custom-cli.md"),
        "# Custom CLI Session\n\n## User\nCheck performance\n\n## Assistant\nProfiled hot loop.\n",
    )
    .unwrap();

    let gen_runner = WatcherRunner::new(
        sync.clone(),
        &workspace,
        vec![Box::new(GenericTranscriptAdapter::new())],
        Some(gen_dir),
    );
    let gen_rep = gen_runner.scan_and_sync_once().await.expect("generic scan");
    assert_eq!(gen_rep.synced_turns, 2);
    // Re-scan must not duplicate markdown turns.
    let gen_rep2 = gen_runner
        .scan_and_sync_once()
        .await
        .expect("generic rescan");
    assert_eq!(gen_rep2.synced_turns, 0);
}
