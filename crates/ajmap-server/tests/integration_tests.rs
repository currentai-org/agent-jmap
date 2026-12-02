use ajmap_protocol::{
    AgentThread, AgentThreadCreate, AgentThreadFilter, AgentThreadPatch, AgentTurn,
    AgentTurnCreate, AgentTurnFilter, AjmapClient, ChangedFile, ChangesRequest, ClientError,
    ContentPart, EncryptionAlgorithm, EncryptionEnvelope, ErrorType, FileChangeStatus, GetRequest,
    GetResponse, MemoryEntry, MemoryEntryCreate, MemoryEntryFilter, MemoryEntryPatch, MemoryScope,
    QueryRequest, QueryResponse, Request, ResponseParseError, ResultReference, SetErrorType,
    SetRequest, SetResponse, ThreadStatus, TokenUsage, ToolCall, ToolResult, TurnRole,
    WorkspaceSnapshot, WorkspaceSnapshotCreate, CAPABILITY_AGENTS_V1, CAPABILITY_CORE,
    TYPE_AGENT_THREAD, TYPE_AGENT_TURN, TYPE_MEMORY_ENTRY, TYPE_WORKSPACE_SNAPSHOT,
};
use ajmap_server::{
    build_router, AppState, JwtClaims, JwtHs256Auth, ServerConfig, StaticAccountSpec,
};
use chrono::Utc;
use futures::StreamExt;
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;

struct TestHarness {
    _tmp: TempDir,
    base_url: String,
    jwt_secret: String,
}

impl TestHarness {
    async fn start() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let jwt_secret = "test-hs256-secret-key".to_string();

        let mut config = ServerConfig {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            base_url: None,
            sqlite_path: tmp.path().join("ajmap-test.db"),
            blob_dir: tmp.path().join("blobs"),
            jwt_hs256_secret: Some(jwt_secret.clone()),
            ..ServerConfig::default()
        };
        config.static_tokens.insert(
            "tok_alice".to_string(),
            StaticAccountSpec::new("acc_alice", "alice@example.com"),
        );
        config.static_tokens.insert(
            "tok_bob".to_string(),
            StaticAccountSpec::new("acc_bob", "bob@example.com"),
        );
        config.static_tokens.insert(
            "tok_readonly".to_string(),
            StaticAccountSpec::new("acc_alice", "alice-ro@example.com").read_only(true),
        );

        let state = AppState::from_config(config).expect("init app state");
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
            jwt_secret,
        }
    }

    async fn client_for(&self, token: &str) -> AjmapClient {
        let (client, _session) = AjmapClient::discover(&self.base_url, token)
            .await
            .expect("discover session");
        client
    }
}

#[tokio::test]
async fn test_1_session_discovery_and_auth() {
    let harness = TestHarness::start().await;

    // 1. Valid token discovers session via /.well-known/jmap-agents
    let (client, session) = AjmapClient::discover(&harness.base_url, "tok_alice")
        .await
        .expect("discover");

    assert_eq!(session.username, "alice@example.com");
    assert!(session.capabilities.contains_key(CAPABILITY_CORE));
    assert!(session.capabilities.contains_key(CAPABILITY_AGENTS_V1));
    assert_eq!(
        AjmapClient::primary_account_id(&session).unwrap(),
        "acc_alice"
    );
    assert!(session.accounts.contains_key("acc_alice"));
    assert!(!session.accounts.contains_key("acc_bob"));
    assert_eq!(session.api_url, format!("{}/jmap", harness.base_url));
    assert!(session.upload_url.contains("{accountId}"));
    assert!(session.download_url.contains("{blobId}"));
    assert!(session.event_source_url.contains("/jmap/events"));

    // 2. Core/echo works
    let echo_req = Request::builder()
        .call("Core/echo", json!({ "hello": "agent-jmap", "n": 42 }), "e0")
        .build();
    let echo_resp = client.call(&echo_req).await.unwrap();
    let echoed = echo_resp.response_for("e0").unwrap();
    assert_eq!(echoed.name, "Core/echo");
    assert_eq!(echoed.arguments, json!({ "hello": "agent-jmap", "n": 42 }));

    // 3. Invalid token returns 401
    let bad_client = AjmapClient::new(&harness.base_url, "invalid-token").unwrap();
    let err = bad_client.session().await.unwrap_err();
    assert!(matches!(err, ClientError::HttpStatus { status: 401, .. }));

    // 4. HS256 JWT authentication works seamlessly
    let jwt_auth = JwtHs256Auth::new(harness.jwt_secret.as_bytes());
    let jwt = jwt_auth
        .mint(&JwtClaims {
            sub: "carol".to_string(),
            account_id: Some("acc_carol".to_string()),
            username: Some("carol@example.com".to_string()),
            read_only: Some(false),
            exp: Some(Utc::now().timestamp() + 300),
        })
        .unwrap();
    let (_carol_client, carol_session) = AjmapClient::discover(&harness.base_url, jwt)
        .await
        .expect("jwt discover");
    assert_eq!(carol_session.username, "carol@example.com");
    assert_eq!(
        AjmapClient::primary_account_id(&carol_session).unwrap(),
        "acc_carol"
    );
}

#[tokio::test]
async fn test_2_batched_pipelining_creation_ids_and_result_references() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;

    // Upload a shadow git bundle blob first so snapshot references a real blobId.
    let bundle_bytes = b"# v2 git bundle\ndummy-pack-data-for-pipelining-test";
    let uploaded = alice
        .upload_blob("acc_alice", "application/x-git-bundle", bundle_bytes.as_slice())
        .await
        .unwrap();

    // Part A: Create AgentThread (#t1) + WorkspaceSnapshot (#s1) + AgentTurn (#u1) + update thread.latestSnapshotId (#s1)
    // all in ONE single HTTP roundtrip!
    let mut thread_create = BTreeMap::new();
    thread_create.insert(
        "t1".to_string(),
        AgentThreadCreate {
            title: "Implement shadow git snapshotting".to_string(),
            source_ade: "claude-code".to_string(),
            repo_fingerprint: Some("sha256:repo-fp-123".to_string()),
            repo_remote: Some("git@github.com:currentai-org/agent-jmap.git".to_string()),
            branch: Some("feat/shadow-git".to_string()),
            status: ThreadStatus::Active,
            tags: vec!["rust".to_string(), "sync".to_string()],
            ..Default::default()
        },
    );

    let mut snap_create = BTreeMap::new();
    snap_create.insert(
        "s1".to_string(),
        WorkspaceSnapshotCreate {
            thread_id: "#t1".to_string(),
            parent_snapshot_id: None,
            base_commit_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            tree_sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
            bundle_blob_id: Some(uploaded.blob_id.clone()),
            patch_blob_id: None,
            changed_files: vec![ChangedFile {
                path: "src/shadow_git.rs".to_string(),
                status: FileChangeStatus::Untracked,
                sha256: Some("1111111111111111111111111111111111111111111111111111111111111111".to_string()),
                byte_size: Some(2048),
                executable: Some(false),
            }],
            captured_by_ade: "claude-code".to_string(),
            device_id: Some("macbook-pro".to_string()),
            encryption: Some(EncryptionEnvelope {
                algorithm: EncryptionAlgorithm::XChaCha20Poly1305,
                key_id: "kek_alice_v1".to_string(),
                wrapped_dek: "base64:d3JhcHBlZA==".to_string(),
                nonce: "base64:bm9uY2U=".to_string(),
                aad: Some("acc_alice:shadow".to_string()),
                plaintext_sha256: Some(uploaded.blob_id.clone()),
            }),
        },
    );

    let mut turn_create = BTreeMap::new();
    turn_create.insert(
        "u1".to_string(),
        AgentTurnCreate {
            thread_id: "#t1".to_string(),
            seq: None, // auto-assigned -> 1
            role: TurnRole::Assistant,
            content_parts: vec![ContentPart::text("Implemented shadow git index capture.")],
            tool_calls: vec![ToolCall {
                id: "tc_1".to_string(),
                name: "write_file".to_string(),
                arguments: json!({ "path": "src/shadow_git.rs" }),
            }],
            tool_results: vec![ToolResult {
                tool_call_id: "tc_1".to_string(),
                name: Some("write_file".to_string()),
                is_error: false,
                output: Some("ok".to_string()),
                blob_id: None,
            }],
            snapshot_id: Some("#s1".to_string()),
            source_ade: "claude-code".to_string(),
            device_id: Some("macbook-pro".to_string()),
            model: Some("claude-sonnet-4".to_string()),
            token_usage: Some(TokenUsage {
                input_tokens: 1200,
                output_tokens: 340,
                cache_read_tokens: Some(800),
                cache_write_tokens: None,
                reasoning_tokens: None,
            }),
            created_at: None,
        },
    );

    let mut thread_update = BTreeMap::new();
    thread_update.insert(
        "#t1".to_string(),
        AgentThreadPatch {
            latest_snapshot_id: Some(Some("#s1".to_string())),
            ..Default::default()
        },
    );

    let batch_create = Request::builder()
        .call_typed(
            "AgentThread/set",
            &SetRequest::<AgentThreadCreate, AgentThreadPatch> {
                account_id: "acc_alice".to_string(),
                if_in_state: None,
                create: Some(thread_create),
                update: None,
                destroy: None,
            },
            "c0",
        )
        .unwrap()
        .call_typed(
            "WorkspaceSnapshot/set",
            &SetRequest::<WorkspaceSnapshotCreate> {
                account_id: "acc_alice".to_string(),
                if_in_state: None,
                create: Some(snap_create),
                update: None,
                destroy: None,
            },
            "c1",
        )
        .unwrap()
        .call_typed(
            "AgentTurn/set",
            &SetRequest::<AgentTurnCreate> {
                account_id: "acc_alice".to_string(),
                if_in_state: None,
                create: Some(turn_create),
                update: None,
                destroy: None,
            },
            "c2",
        )
        .unwrap()
        .call_typed(
            "AgentThread/set",
            &SetRequest::<AgentThreadCreate, AgentThreadPatch> {
                account_id: "acc_alice".to_string(),
                if_in_state: None,
                create: None,
                update: Some(thread_update),
                destroy: None,
            },
            "c3",
        )
        .unwrap()
        .build();

    let batch_resp = alice.call(&batch_create).await.unwrap();
    let created_ids = batch_resp.created_ids.as_ref().expect("createdIds map");
    let thread_id = created_ids.get("t1").expect("t1 id").clone();
    let snap_id = created_ids.get("s1").expect("s1 id").clone();
    let turn_id = created_ids.get("u1").expect("u1 id").clone();

    let turn_set_resp: SetResponse<AgentTurn> = batch_resp.parse_response("c2").unwrap();
    let created_turn = turn_set_resp.created.unwrap().remove("u1").unwrap();
    assert_eq!(created_turn.id, turn_id);
    assert_eq!(created_turn.thread_id, thread_id);
    assert_eq!(created_turn.snapshot_id.as_deref(), Some(snap_id.as_str()));
    assert_eq!(created_turn.seq, 1);

    // Part B: 3-stage pipelined query -> get -> wildcard-ref get in ONE roundtrip!
    // AgentThread/query (q0) -> AgentThread/get (#ids from q0 /ids) -> WorkspaceSnapshot/get (#ids from g0 /list/*/latestSnapshotId)
    let pipeline_req = Request::builder()
        .call_typed(
            "AgentThread/query",
            &QueryRequest {
                account_id: "acc_alice".to_string(),
                filter: Some(AgentThreadFilter {
                    status: Some(ThreadStatus::Active),
                    tag: Some("rust".to_string()),
                    ..Default::default()
                }),
                calculate_total: Some(true),
                ..QueryRequest::new("acc_alice")
            },
            "q0",
        )
        .unwrap()
        .call_with_refs(
            "AgentThread/get",
            &GetRequest {
                account_id: "acc_alice".to_string(),
                ids: None,
                properties: None,
            },
            vec![(
                "#ids".to_string(),
                ResultReference::new("q0", "AgentThread/query", "/ids"),
            )],
            "g0",
        )
        .unwrap()
        .call_with_refs(
            "WorkspaceSnapshot/get",
            &GetRequest {
                account_id: "acc_alice".to_string(),
                ids: None,
                properties: None,
            },
            vec![(
                "#ids".to_string(),
                ResultReference::new("g0", "AgentThread/get", "/list/*/latestSnapshotId"),
            )],
            "g1",
        )
        .unwrap()
        .build();

    let pipe_resp = alice.call(&pipeline_req).await.unwrap();
    let q0: QueryResponse = pipe_resp.parse_response("q0").unwrap();
    assert_eq!(q0.ids, vec![thread_id.clone()]);
    assert_eq!(q0.total, Some(1));

    let g0: GetResponse<AgentThread> = pipe_resp.parse_response("g0").unwrap();
    assert_eq!(g0.list.len(), 1);
    assert_eq!(g0.list[0].latest_snapshot_id.as_deref(), Some(snap_id.as_str()));

    let g1: GetResponse<WorkspaceSnapshot> = pipe_resp.parse_response("g1").unwrap();
    assert_eq!(g1.list.len(), 1);
    assert_eq!(g1.list[0].id, snap_id);
    assert_eq!(
        g1.list[0].encryption.as_ref().unwrap().algorithm,
        EncryptionAlgorithm::XChaCha20Poly1305
    );

    // Also verify AgentTurn/query by threadId
    let turn_q = alice
        .query_turns(&QueryRequest {
            account_id: "acc_alice".to_string(),
            filter: Some(AgentTurnFilter {
                thread_id: Some(thread_id),
                has_snapshot: Some(true),
                ..Default::default()
            }),
            ..QueryRequest::new("acc_alice")
        })
        .await
        .unwrap();
    assert_eq!(turn_q.ids, vec![turn_id]);
}

#[tokio::test]
async fn test_3_incremental_changes_delta_sync_and_pagination() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;

    // Initial state is s0
    let initial_get = alice
        .get_threads(&GetRequest {
            account_id: "acc_alice".to_string(),
            ids: Some(vec![]),
            properties: None,
        })
        .await
        .unwrap();
    let s0 = initial_get.state;

    // Create 3 threads: t1, t2, t3
    let mut create = BTreeMap::new();
    for (k, title) in [("t1", "First"), ("t2", "Second"), ("t3", "Third")] {
        create.insert(
            k.to_string(),
            AgentThreadCreate {
                title: title.to_string(),
                source_ade: "opencode".to_string(),
                ..Default::default()
            },
        );
    }
    let set1 = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: Some(s0.clone()),
            create: Some(create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();
    let created = set1.created.unwrap();
    let id1 = created["t1"].id.clone();
    let id2 = created["t2"].id.clone();
    let id3 = created["t3"].id.clone();
    let s_after_create = set1.new_state;

    // Paginate /changes from s0 with maxChanges = 2
    let page1 = alice
        .changes_threads(&ChangesRequest {
            account_id: "acc_alice".to_string(),
            since_state: s0.clone(),
            max_changes: Some(2),
        })
        .await
        .unwrap();
    assert!(page1.has_more_changes);
    assert_eq!(page1.created.len(), 2);
    assert!(page1.updated.is_empty());
    assert!(page1.destroyed.is_empty());

    let page2 = alice
        .changes_threads(&ChangesRequest {
            account_id: "acc_alice".to_string(),
            since_state: page1.new_state.clone(),
            max_changes: Some(2),
        })
        .await
        .unwrap();
    assert!(!page2.has_more_changes);
    assert_eq!(page2.created.len(), 1);
    assert_eq!(page2.new_state, s_after_create);

    // Update id1 and destroy id2
    let mut updates = BTreeMap::new();
    updates.insert(
        id1.clone(),
        AgentThreadPatch {
            title: Some("First (renamed)".to_string()),
            status: Some(ThreadStatus::Completed),
            ..Default::default()
        },
    );
    let set2 = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: Some(s_after_create.clone()),
            create: None,
            update: Some(updates),
            destroy: Some(vec![id2.clone()]),
        })
        .await
        .unwrap();

    // Incremental delta since s_after_create shows id1 updated and id2 destroyed
    let delta = alice
        .changes_threads(&ChangesRequest {
            account_id: "acc_alice".to_string(),
            since_state: s_after_create,
            max_changes: None,
        })
        .await
        .unwrap();
    assert!(!delta.has_more_changes);
    assert!(delta.created.is_empty());
    assert_eq!(delta.updated, vec![id1.clone()]);
    assert_eq!(delta.destroyed, vec![id2.clone()]);
    assert_eq!(delta.new_state, set2.new_state);

    // Collapsed delta since s0: id1 (created+updated -> created), id2 (created+destroyed -> omitted), id3 (created)
    let collapsed = alice
        .changes_threads(&ChangesRequest {
            account_id: "acc_alice".to_string(),
            since_state: s0,
            max_changes: None,
        })
        .await
        .unwrap();
    assert_eq!(collapsed.created, vec![id1, id3]);
    assert!(collapsed.updated.is_empty());
    assert!(collapsed.destroyed.is_empty());
}

#[tokio::test]
async fn test_4_optimistic_concurrency_state_mismatch_and_partial_failures() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;

    let mut create = BTreeMap::new();
    create.insert(
        "t1".to_string(),
        AgentThreadCreate {
            title: "Initial".to_string(),
            source_ade: "hermes".to_string(),
            ..Default::default()
        },
    );
    let set1 = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();
    let stale_state = set1.old_state.clone();
    let current_state = set1.new_state.clone();
    let thread_id = set1.created.unwrap()["t1"].id.clone();

    // 1. Stale ifInState MUST fail with RFC 8620 stateMismatch
    let mut stale_update = BTreeMap::new();
    stale_update.insert(
        thread_id.clone(),
        AgentThreadPatch {
            title: Some("Should be rejected".to_string()),
            ..Default::default()
        },
    );
    let err = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: Some(stale_state),
            create: None,
            update: Some(stale_update),
            destroy: None,
        })
        .await
        .unwrap_err();

    match err {
        ClientError::ResponseParse(ResponseParseError::MethodError(me)) => {
            assert_eq!(me.error_type, ErrorType::StateMismatch);
        }
        other => panic!("expected stateMismatch MethodError, got {other:?}"),
    }

    // 2. Partial failure: valid update + invalid update on nonexistent ID
    let mut mixed_update = BTreeMap::new();
    mixed_update.insert(
        thread_id.clone(),
        AgentThreadPatch {
            title: Some("Valid update".to_string()),
            ..Default::default()
        },
    );
    mixed_update.insert(
        "thr_does_not_exist".to_string(),
        AgentThreadPatch {
            title: Some("Ghost".to_string()),
            ..Default::default()
        },
    );
    let partial = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: Some(current_state),
            create: None,
            update: Some(mixed_update),
            destroy: None,
        })
        .await
        .unwrap();
    assert!(partial.updated.as_ref().unwrap().contains_key(&thread_id));
    let not_upd = partial.not_updated.as_ref().unwrap();
    assert_eq!(not_upd["thr_does_not_exist"].error_type, SetErrorType::NotFound);

    // 3. Read-only token is rejected with accountReadOnly
    let ro = harness.client_for("tok_readonly").await;
    let ro_err = ro
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: None,
            update: None,
            destroy: Some(vec![thread_id.clone()]),
        })
        .await
        .unwrap_err();
    match ro_err {
        ClientError::ResponseParse(ResponseParseError::MethodError(me)) => {
            assert_eq!(me.error_type, ErrorType::AccountReadOnly);
        }
        other => panic!("expected accountReadOnly, got {other:?}"),
    }

    // 4. Attempting to mutate an immutable AgentTurn returns SetError::Forbidden
    let mut turn_create = BTreeMap::new();
    turn_create.insert(
        "u1".to_string(),
        AgentTurnCreate {
            thread_id,
            seq: Some(1),
            role: TurnRole::User,
            content_parts: vec![ContentPart::text("hello")],
            tool_calls: vec![],
            tool_results: vec![],
            snapshot_id: None,
            source_ade: "hermes".to_string(),
            device_id: None,
            model: None,
            token_usage: None,
            created_at: None,
        },
    );
    let created_turn_resp = alice
        .set_turns(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(turn_create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();
    let turn_id = created_turn_resp.created.unwrap()["u1"].id.clone();

    let mut forbidden_upd = BTreeMap::new();
    forbidden_upd.insert(turn_id.clone(), json!({ "role": "assistant" }));
    let turn_upd_resp = alice
        .set_turns(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: None,
            update: Some(forbidden_upd),
            destroy: None,
        })
        .await
        .unwrap();
    assert_eq!(
        turn_upd_resp.not_updated.unwrap()[&turn_id].error_type,
        SetErrorType::Forbidden
    );
}

#[tokio::test]
async fn test_5_content_addressed_blob_upload_download_and_dedup() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;

    let payload = b"synthetic-shadow-git-bundle-bytes-0123456789abcdef";
    let up1 = alice
        .upload_blob("acc_alice", "application/x-git-bundle", payload.as_slice())
        .await
        .unwrap();
    let up2 = alice
        .upload_blob("acc_alice", "application/x-git-bundle", payload.as_slice())
        .await
        .unwrap();

    // Content-addressed SHA-256 deduplication yields identical blobId & size
    assert!(up1.blob_id.starts_with("sha256:"));
    assert_eq!(up1.blob_id.len(), "sha256:".len() + 64);
    assert_eq!(up1.blob_id, up2.blob_id);
    assert_eq!(up1.size, payload.len() as u64);
    assert_eq!(up1.account_id, "acc_alice");

    let downloaded = alice
        .download_blob("acc_alice", &up1.blob_id, "snapshot.bundle")
        .await
        .unwrap();
    assert_eq!(downloaded.as_ref(), payload);
}

#[tokio::test]
async fn test_6_realtime_eventsource_sse_state_change_push() {
    let harness = TestHarness::start().await;
    let device_a = harness.client_for("tok_alice").await;
    let device_b = harness.client_for("tok_alice").await;

    // Device B subscribes to SSE filtered to AgentThread & WorkspaceSnapshot
    let mut stream = device_b
        .subscribe_events(Some(&[TYPE_AGENT_THREAD, TYPE_WORKSPACE_SNAPSHOT]), Some(15))
        .await
        .expect("subscribe SSE");

    // Device A mutates an unrelated type (MemoryEntry) -> should NOT trigger Device B's filtered stream,
    // followed by creating an AgentThread -> MUST trigger Device B's stream!
    let mut mem_create = BTreeMap::new();
    mem_create.insert(
        "m1".to_string(),
        MemoryEntryCreate {
            scope: MemoryScope::Project,
            namespace: "repo:agent-jmap".to_string(),
            key: "build-cmd".to_string(),
            content: "Always run cargo test --workspace".to_string(),
            tags: vec!["ci".to_string()],
            ..Default::default()
        },
    );
    device_a
        .set_memories(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(mem_create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();

    let mut thr_create = BTreeMap::new();
    thr_create.insert(
        "t1".to_string(),
        AgentThreadCreate {
            title: "Live handoff from Device A to Device B".to_string(),
            source_ade: "opencode".to_string(),
            ..Default::default()
        },
    );
    let thr_set = device_a
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(thr_create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();

    let state_change = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("SSE timeout")
        .expect("stream yielded event")
        .expect("valid StateChange");

    assert_eq!(state_change.object_type, "StateChange");
    let alice_changes = state_change
        .changed
        .get("acc_alice")
        .expect("acc_alice entry");
    assert_eq!(
        alice_changes.get(TYPE_AGENT_THREAD),
        Some(&thr_set.new_state)
    );
    // MemoryEntry was filtered out by `types=AgentThread,WorkspaceSnapshot`
    assert!(!alice_changes.contains_key(TYPE_MEMORY_ENTRY));
    assert!(!alice_changes.contains_key(TYPE_AGENT_TURN));
}

#[tokio::test]
async fn test_7_multi_account_tenant_isolation() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;
    let bob = harness.client_for("tok_bob").await;

    // Alice creates a private thread and uploads a private blob
    let mut create = BTreeMap::new();
    create.insert(
        "t1".to_string(),
        AgentThreadCreate {
            title: "Alice secret roadmap".to_string(),
            source_ade: "claude-code".to_string(),
            ..Default::default()
        },
    );
    let alice_set = alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();
    let alice_thread_id = alice_set.created.unwrap()["t1"].id.clone();

    let alice_blob = alice
        .upload_blob("acc_alice", "application/octet-stream", b"alice-proprietary-code".as_slice())
        .await
        .unwrap();

    // 1. Bob cannot query or get Alice's account via JMAP (returns accountNotFound)
    let bob_read_alice = bob
        .get_threads(&GetRequest {
            account_id: "acc_alice".to_string(),
            ids: Some(vec![alice_thread_id.clone()]),
            properties: None,
        })
        .await
        .unwrap_err();
    match bob_read_alice {
        ClientError::ResponseParse(ResponseParseError::MethodError(me)) => {
            assert_eq!(me.error_type, ErrorType::AccountNotFound);
        }
        other => panic!("expected accountNotFound, got {other:?}"),
    }

    // 2. Bob querying his own account does NOT see Alice's thread ID
    let bob_own_get = bob
        .get_threads(&GetRequest {
            account_id: "acc_bob".to_string(),
            ids: Some(vec![alice_thread_id]),
            properties: None,
        })
        .await
        .unwrap();
    assert!(bob_own_get.list.is_empty());
    assert_eq!(bob_own_get.not_found.len(), 1);

    // 3. Bob cannot download Alice's blob from acc_alice (403 Forbidden)
    let bob_dl_alice = bob
        .download_blob("acc_alice", &alice_blob.blob_id, "secret.bin")
        .await
        .unwrap_err();
    assert!(matches!(
        bob_dl_alice,
        ClientError::HttpStatus { status: 403, .. }
    ));

    // 4. Bob cannot download Alice's blob even via acc_bob by guessing the SHA-256 hash (404 Not Found)
    let bob_dl_probe = bob
        .download_blob("acc_bob", &alice_blob.blob_id, "secret.bin")
        .await
        .unwrap_err();
    assert!(matches!(
        bob_dl_probe,
        ClientError::HttpStatus { status: 404, .. }
    ));

    // 5. Bob's SSE stream MUST NOT receive Alice's StateChange events
    let mut bob_stream = bob.subscribe_events(None, Some(30)).await.unwrap();

    // Alice mutates her thread
    let mut alice_upd = BTreeMap::new();
    alice_upd.insert(
        "t2".to_string(),
        AgentThreadCreate {
            title: "Alice second secret".to_string(),
            source_ade: "claude-code".to_string(),
            ..Default::default()
        },
    );
    alice
        .set_threads(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(alice_upd),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();

    // Bob mutates his own thread; the very first SSE event Bob receives must ONLY be acc_bob!
    let mut bob_create = BTreeMap::new();
    bob_create.insert(
        "b1".to_string(),
        AgentThreadCreate {
            title: "Bob thread".to_string(),
            source_ade: "codex".to_string(),
            ..Default::default()
        },
    );
    bob.set_threads(&SetRequest {
        account_id: "acc_bob".to_string(),
        if_in_state: None,
        create: Some(bob_create),
        update: None,
        destroy: None,
    })
    .await
    .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(5), bob_stream.next())
        .await
        .expect("SSE timeout")
        .expect("event")
        .expect("StateChange");
    assert!(ev.changed.contains_key("acc_bob"));
    assert!(!ev.changed.contains_key("acc_alice"));
}

#[tokio::test]
async fn test_8_memory_supersession_and_schema_files_valid_json() {
    let harness = TestHarness::start().await;
    let alice = harness.client_for("tok_alice").await;

    // Create memory v1
    let mut m1_create = BTreeMap::new();
    m1_create.insert(
        "m1".to_string(),
        MemoryEntryCreate {
            scope: MemoryScope::Org,
            namespace: "team:core".to_string(),
            key: "db-engine".to_string(),
            content: "Use SQLite in rollback mode".to_string(),
            tags: vec!["sqlite".to_string()],
            ..Default::default()
        },
    );
    let r1 = alice
        .set_memories(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(m1_create),
            update: None,
            destroy: None,
        })
        .await
        .unwrap();
    let m1_id = r1.created.unwrap()["m1"].id.clone();

    // Atomically create v2 and mark v1 supersededById = "#m2" in one MemoryEntry/set call
    let mut m2_create = BTreeMap::new();
    m2_create.insert(
        "m2".to_string(),
        MemoryEntryCreate {
            scope: MemoryScope::Org,
            namespace: "team:core".to_string(),
            key: "db-engine".to_string(),
            content: "Use SQLite in WAL mode with busy_timeout=5000".to_string(),
            tags: vec!["sqlite".to_string(), "wal".to_string()],
            ..Default::default()
        },
    );
    let mut m1_patch = BTreeMap::new();
    m1_patch.insert(
        m1_id.clone(),
        MemoryEntryPatch {
            superseded_by_id: Some(Some("#m2".to_string())),
            ..Default::default()
        },
    );
    let r2 = alice
        .set_memories(&SetRequest {
            account_id: "acc_alice".to_string(),
            if_in_state: None,
            create: Some(m2_create),
            update: Some(m1_patch),
            destroy: None,
        })
        .await
        .unwrap();
    let m2_id = r2.created.unwrap()["m2"].id.clone();
    let updated_m1: MemoryEntry = r2.updated.unwrap().remove(&m1_id).unwrap().unwrap();
    assert_eq!(updated_m1.superseded_by_id.as_deref(), Some(m2_id.as_str()));

    // Query excluding superseded returns only m2
    let active_q = alice
        .query_memories(&QueryRequest {
            account_id: "acc_alice".to_string(),
            filter: Some(MemoryEntryFilter {
                scope: Some(MemoryScope::Org),
                include_superseded: Some(false),
                text: Some("sqlite".to_string()),
                ..Default::default()
            }),
            ..QueryRequest::new("acc_alice")
        })
        .await
        .unwrap();
    assert_eq!(active_q.ids, vec![m2_id]);

    // Verify all JSON schemas in spec/schemas/ parse cleanly as valid JSON
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let schemas_dir = workspace_root.join("spec/schemas");
    let expected_schemas = [
        "jmap-core.schema.json",
        "agent-thread.schema.json",
        "agent-turn.schema.json",
        "workspace-snapshot.schema.json",
        "memory-entry.schema.json",
    ];
    for file in expected_schemas {
        let content = std::fs::read_to_string(schemas_dir.join(file))
            .unwrap_or_else(|e| panic!("failed reading {file}: {e}"));
        let parsed: serde_json::Value = serde_json::from_str(&content)
            .unwrap_or_else(|e| panic!("invalid JSON in {file}: {e}"));
        assert!(parsed.is_object(), "{file} root must be JSON object");
    }
}
