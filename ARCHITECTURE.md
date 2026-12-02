# agent-jmap Architecture & Wire Contract

## Capability URNs

- `urn:ietf:params:jmap:core` — Core RFC 8620 request/response envelope, binary upload/download, EventSource push.
- `urn:currentai:params:jmap:agents:v1` — `AgentThread`, `AgentTurn`, `WorkspaceSnapshot`, `ArtifactBlob`, `MemoryEntry`.

## HTTP Endpoints

- `GET /.well-known/jmap-agents` (and `GET /jmap/session`) — Returns the JMAP Session object (accounts, capabilities, `apiUrl`, `uploadUrl`, `downloadUrl`, `eventSourceUrl`, `state`).
- `POST /jmap` — Batched RFC 8620 `Request { using, methodCalls }` -> `Response { methodResponses, sessionState }`, supporting `#resultReference` pipelining.
- `POST /jmap/upload/{accountId}` — Content-addressed blob upload (SHA-256 `blobId`, used for Git workspace packs, screenshots, tool outputs, attachments).
- `GET /jmap/download/{accountId}/{blobId}/{name}` — Binary blob download.
- `GET /jmap/events?types=*&ping=30` — Server-Sent Events (`text/event-stream`) pushing `StateChange` frames whenever any device/ADE mutates a thread, workspace snapshot, or memory entry.

## Core Data Types & Standard JMAP Methods

Each object supports standard JMAP methods (`<Type>/get`, `<Type>/changes`, `<Type>/set`, `<Type>/query`):

1. **`AgentThread`** — Logical conversation/task across devices and ADEs (`id`, `title`, `sourceAde`, `repoRemote`, `branch`, `latestSnapshotId`, `turnIds`, `tags`, `updatedAt`).
2. **`AgentTurn`** — Immutable turn/event inside a thread (`id`, `threadId`, `seq`, `role`, `content`, `toolCalls`, `snapshotId`, `sourceAde`, `model`, `createdAt`).
3. **`WorkspaceSnapshot`** — Content-addressed workspace filesystem state (`id`, `threadId`, `parentSnapshotId`, `baseCommitSha`, `treeSha`, `bundleBlobId`, `changedFiles`, `capturedByAde`, `createdAt`). Stored as a Git bundle/patch blob created via an isolated shadow Git index so the user's working tree and real `.git` history remain untouched.
4. **`MemoryEntry`** — Cross-ADE, cross-session shared or personal memory (`id`, `scope`: `personal|org|project`, `namespace`, `key`, `content`, `tags`, `provenanceThreadId`, `updatedAt`).

## Conflict Resolution & Continuous Sync

- Every type maintains an account-scoped monotonic `state` token.
- Clients issue `<Type>/changes { sinceState }` to pull only deltas since their last sync.
- Mutations use `<Type>/set { ifInState }` for optimistic concurrency; `WorkspaceSnapshot` forms a DAG (`parentSnapshotId`), allowing non-destructive branching/3-way merge when two devices edit concurrently.

## Zero-Fork Integration Surfaces (`ajmapd`)

1. **Passive Watchers + Shadow Git (`ajmapd watch`)** — Zero changes to the ADE. Tails ADE session stores (Claude Code JSONL, OpenCode sessions, Hermes state, generic directory adapter) and snapshots changed workspace files into `WorkspaceSnapshot` blobs.
2. **MCP Server (`ajmapd mcp`)** — Any MCP-compatible ADE calls `ajmap_list_threads`, `ajmap_handoff_export`, `ajmap_handoff_import`, `ajmap_snapshot_workspace`, `ajmap_restore_workspace`, `ajmap_memory_search`, `ajmap_memory_put`.
3. **Transparent ACP Proxy (`ajmapd acp-proxy -- <cmd>`)** — Proxies stdio JSON-RPC 2.0 between any ACP client and any ACP agent (`opencode acp`, etc.), transparently mirroring `session/new`, `session/prompt`, and `session/update` to the JMAP-Agent server.
