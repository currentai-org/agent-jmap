# Agent-JMAP v1: A JMAP Extension for Multi-Device, Multi-ADE Agent Synchronization

**Specification Version:** `1.0-draft`
**Capability URN:** `urn:currentai:params:jmap:agents:v1`
**Base Protocol:** RFC 8620 — The JSON Meta Application Protocol (JMAP)
**Status:** Open Draft Specification (CurrentAI / `agent-jmap`)

---

## Abstract

Agent-JMAP extends [RFC 8620 (JMAP)](https://datatracker.ietf.org/doc/html/rfc8620) to synchronize **agentic development sessions**, **uncommitted workspace filesystem state**, **content-addressed artifacts**, and **cross-tool shared memory** across heterogeneous Agentic Development Environments (ADEs) and devices.

Rather than inventing a bespoke synchronization protocol or requiring upstream forks of existing coding agents, Agent-JMAP reuses RFC 8620's proven primitives—batched JSON RPC, `#resultReference` method pipelining, monotonic per-type state tokens, incremental `/changes` delta sync, optimistic concurrency via `ifInState`, content-addressed binary `/upload`/`/download`, and `EventSource` SSE push—and pairs them with a workspace snapshot DAG built on isolated shadow Git bundles and zero-fork local integration surfaces.

---

## Table of Contents

1. [Motivation & System Constraints](#1-motivation--system-constraints)
2. [Conventions & Capability URNs](#2-conventions--capability-urns)
3. [Discovery & Session Resource](#3-discovery--session-resource)
4. [Batched API, Method Pipelining & `#resultReference`](#4-batched-api-method-pipelining--resultreference)
5. [Standard Data-Type Methods](#5-standard-data-type-methods)
6. [Canonical Agent Data Model](#6-canonical-agent-data-model)
   - 6.1 [`AgentThread`](#61-agentthread)
   - 6.2 [`AgentTurn`](#62-agentturn)
   - 6.3 [`WorkspaceSnapshot` & Shadow Git Bundles](#63-workspacesnapshot--shadow-git-bundles)
   - 6.4 [`MemoryEntry`](#64-memoryentry)
7. [Binary Blobs (`/upload`, `/download`, `ArtifactBlob`)](#7-binary-blobs-upload-download-artifactblob)
8. [Real-Time Push (`EventSource` SSE)](#8-real-time-push-eventsource-sse)
9. [Conflict Resolution & Offline Convergence](#9-conflict-resolution--offline-convergence)
10. [Security, Multi-Tenancy & End-to-End Encryption Envelope](#10-security-multi-tenancy--end-to-end-encryption-envelope)
11. [Zero-Fork Adoption Architecture](#11-zero-fork-adoption-architecture)
12. [Worked Wire Examples](#12-worked-wire-examples)

---

## 1. Motivation & System Constraints

Modern developers routinely switch across multiple ADEs (e.g., Claude Code, OpenCode, Codex CLI, Orca, Hermes Agent, IDE copilots, remote cloud sandboxes, and mobile/web interfaces) and multiple machines (laptop, workstation, remote VM). Synchronizing agentic work across these environments faces four hard systems constraints:

1. **Heterogeneous Local Stores.** Every ADE persists sessions differently—append-only JSONL logs, local SQLite databases, ephemeral stdio streams, or proprietary cloud threads. A universal sync protocol MUST define a canonical, tool-neutral wire schema with lossless extensibility (`metadata`, `sourceAde`, `contentParts`) rather than coupling to any single ADE's internal format.
2. **Uncommitted Filesystem Mutations.** Unlike chat applications, coding agents edit files, create untracked files, run build tools, and leave dirty working trees across dozens of intermediate turns before any `git commit` is made. Syncing a transcript without the corresponding workspace state leaves the resuming agent blind or destructive. Conversely, committing WIP snapshots onto the user's real Git branch pollutes commit history, breaks hooks, and disrupts staging areas.
3. **Multi-Device Concurrent Edits & Intermittent Connectivity.** A developer may run an agent on a desktop, continue on a laptop while offline, and review results on a cloud sandbox. The protocol MUST support cheap delta catch-up, non-destructive conflict handling for both transcripts and file trees, and single-roundtrip mobile/high-latency operations.
4. **Zero-Fork Adoption Requirement.** The ecosystem contains dozens of fast-moving OSS and proprietary ADEs. No protocol that demands upstream rewrites across every ADE will achieve adoption. The data model and sync semantics MUST allow an external local daemon to sync *unmodified* ADEs via passive watchers, MCP tools, and transparent protocol proxies, while also enabling first-class native integrations.

RFC 8620 JMAP was specifically engineered for multi-device, intermittently connected, state-synchronized structured data with binary attachments. Agent-JMAP adapts JMAP's exact transport and state-machine semantics to agentic engineering.

---

## 2. Conventions & Capability URNs

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **MAY**, and **OPTIONAL** in this document are to be interpreted as described in RFC 2119 and RFC 8174.

### 2.1 Capability URNs

| Capability URN | Purpose |
| :--- | :--- |
| `urn:ietf:params:jmap:core` | Core RFC 8620 request/response envelope, `Core/echo`, `#resultReference`, binary upload/download, and `EventSource` SSE push. |
| `urn:currentai:params:jmap:agents:v1` | Agent-JMAP v1 data types (`AgentThread`, `AgentTurn`, `WorkspaceSnapshot`, `MemoryEntry`) and their standard `/get`, `/changes`, `/set`, and `/query` methods. |

Every Agent-JMAP API request (`POST /jmap`) MUST include `urn:ietf:params:jmap:core` in its `using` array, and MUST include `urn:currentai:params:jmap:agents:v1` when invoking any Agent-JMAP method.

### 2.2 Common Primitive Types

- **`Id`**: Non-empty UTF-8 string of 1–255 characters matching `[A-Za-z0-9_:-]+`. Assigned by the server on creation (UUIDv7 or ULID recommended for time-ordered locality).
- **`StateToken`**: Opaque non-empty ASCII string representing a monotonic version of an account's collection for a specific data type (e.g., `"s0"`, `"s42"`). Clients MUST treat state tokens as opaque.
- **`UTCDate`**: RFC 3339 timestamp in UTC (e.g., `"2026-12-02T21:10:21Z"`).
- **`Sha256BlobId`**: Content-addressed blob identifier of the form `"sha256:<64 lowercase hex chars>"`.
- **`UnsignedInt`**: Non-negative integer in `[0, 2^53 - 1]`.
- **`PatchObject`**: JSON object mapping field names (or JSON Pointer paths per RFC 8620 Section 5.3) to replacement values (`null` clears optional nullable fields).

---

## 3. Discovery & Session Resource

Clients discover server endpoints, accounts, and capabilities via an authenticated HTTP `GET` request:

- **Well-known discovery endpoint:** `GET /.well-known/jmap-agents`
- **Canonical session endpoint:** `GET /jmap/session`

Servers SHOULD serve identical JSON representations at both endpoints (or redirect `/.well-known/jmap-agents` with `307`/`308` to `/jmap/session`).

### 3.1 Session Object Schema

```json
{
  "capabilities": {
    "urn:ietf:params:jmap:core": {
      "maxSizeUpload": 104857600,
      "maxConcurrentUpload": 4,
      "maxSizeRequest": 10485760,
      "maxConcurrentRequests": 8,
      "maxCallsInRequest": 64,
      "maxObjectsInGet": 500,
      "maxObjectsInSet": 500,
      "collationAlgorithms": ["i;ascii-casemap", "i;unicode-casemap"]
    },
    "urn:currentai:params:jmap:agents:v1": {
      "maxSnapshotBytes": 104857600,
      "supportedSnapshotFormats": ["git-bundle-v2", "unified-diff"],
      "encryptionSupported": true,
      "maxTurnsPerBatch": 250
    }
  },
  "accounts": {
    "acc_alice": {
      "name": "alice@example.com",
      "isPersonal": true,
      "isReadOnly": false,
      "accountCapabilities": {
        "urn:currentai:params:jmap:agents:v1": {
          "maxSnapshotBytes": 104857600,
          "supportedSnapshotFormats": ["git-bundle-v2", "unified-diff"],
          "encryptionSupported": true,
          "maxTurnsPerBatch": 250
        }
      }
    }
  },
  "primaryAccounts": {
    "urn:currentai:params:jmap:agents:v1": "acc_alice"
  },
  "username": "alice@example.com",
  "apiUrl": "https://sync.example.com/jmap",
  "downloadUrl": "https://sync.example.com/jmap/download/{accountId}/{blobId}/{name}",
  "uploadUrl": "https://sync.example.com/jmap/upload/{accountId}",
  "eventSourceUrl": "https://sync.example.com/jmap/events?types={types}&closeafter={closeafter}&ping={ping}",
  "state": "session-1"
}
```

Servers MUST only include accounts in `accounts` that the authenticated caller is authorized to access.

---

## 4. Batched API, Method Pipelining & `#resultReference`

All RPC operations occur via `POST {apiUrl}` (`Content-Type: application/json`).

### 4.1 Request & Response Envelope

A **Request** object contains:
- `using: String[]` — Required list of capability URNs used by this request.
- `methodCalls: Invocation[]` — Ordered array of `[methodName, argumentsObject, callId]` tuples executed sequentially by the server.
- `createdIds: Record<Id, Id>` (optional) — Client-supplied creation ID map from earlier requests.

A **Response** object contains:
- `methodResponses: Invocation[]` — Ordered array of `[responseMethodName, responseArgumentsObject, callId]` tuples matching each input invocation (or `["error", { "type": "...", ... }, callId]` on method-level failure).
- `createdIds: Record<Id, Id>` (optional) — Cumulative mapping of client creation IDs to server-assigned IDs created during this request.
- `sessionState: String` — Current Session resource state token.

### 4.2 `#resultReference` Method Pipelining (RFC 8620 Section 3.7)

To eliminate network roundtrips, any argument property in an invocation MAY be prefixed with `#` (e.g., `"#ids"`) whose value is a `ResultReference` object:

```json
{
  "resultOf": "c0",
  "name": "AgentThread/query",
  "path": "/ids"
}
```

Resolution rules:
1. The server locates the earlier response invocation in `methodResponses` whose `callId` equals `resultOf` and whose response method name equals `name`. If none exists (or the prior call returned `"error"`), the current invocation MUST fail with `invalidResultReference`.
2. The server evaluates `path` against that response's arguments object using **RFC 6901 JSON Pointer** extended with RFC 8620's `*` wildcard segment:
   - When `*` is applied to a JSON array, the remaining pointer segments are evaluated against every element of the array.
   - If evaluating a sub-element produces an array, the results are flattened by one level into the output array.
3. The `#<prop>` key is removed and replaced with `<prop>: <resolvedValue>`. If both `<prop>` and `#<prop>` are present on the same argument object, the server MUST return `invalidArguments`.

### 4.3 Creation ID Back-References (`#<creationId>`)

Within a single batched `POST /jmap` request, a client MAY create dependent objects in one roundtrip by assigning temporary creation IDs (e.g., `"t1"` in `AgentThread/set`) and referencing `"#t1"` in subsequent invocations of the same batch (e.g., `"threadId": "#t1"` in `WorkspaceSnapshot/set` and `AgentTurn/set`).

The server MUST resolve any `#<creationId>` string reference present in `createdIds` before validating or executing subsequent invocations in the batch.

### 4.4 Standard Error Types

Method-level errors return `["error", { "type": "<ErrorType>", "description": "..." }, callId]`:

- `unknownCapability` — A capability in `using` is unsupported.
- `unknownMethod` — The method name is unrecognized.
- `invalidArguments` — Malformed or missing arguments.
- `invalidResultReference` — A `#resultReference` failed to resolve.
- `accountNotFound` — `accountId` does not exist or is not accessible to the caller.
- `accountReadOnly` — Mutation attempted on a read-only account.
- `cannotCalculateChanges` — `sinceState` is unknown, expired, or invalid.
- `stateMismatch` — `ifInState` on `/set` did not match the server's current state token for that `(accountId, type)`.
- `forbidden` — Operation disallowed by authorization or immutability rules.
- `serverFail` — Unexpected internal server error.

---

## 5. Standard Data-Type Methods

Every Agent-JMAP v1 data type (`AgentThread`, `AgentTurn`, `WorkspaceSnapshot`, `MemoryEntry`) implements four standard RFC 8620 methods:

### 5.1 `<Type>/get`

- **Request:** `{ accountId, ids?: Id[] | null, properties?: String[] | null }`
  - If `ids` is `null` or omitted, the server returns all non-destroyed objects of `<Type>` in `accountId` (subject to `maxObjectsInGet`).
- **Response:** `{ accountId, state, list: Object[], notFound: Id[] }`

### 5.2 `<Type>/changes`

- **Request:** `{ accountId, sinceState: StateToken, maxChanges?: UnsignedInt | null }`
- **Response:** `{ accountId, oldState, newState, hasMoreChanges: Boolean, created: Id[], updated: Id[], destroyed: Id[] }`
- **Delta Collapse Rules (RFC 8620 Section 5.2):**
  - Created then updated since `sinceState` -> listed only in `created`.
  - Created then destroyed since `sinceState` -> omitted from all three arrays.
  - Existed prior to `sinceState`, updated then destroyed -> listed only in `destroyed`.
  - If `maxChanges` truncates the result, `hasMoreChanges` MUST be `true` and `newState` MUST represent the exact intermediate state of the last returned change so the client can resume with `sinceState = newState`.

### 5.3 `<Type>/set`

- **Request:**
  ```json
  {
    "accountId": "acc_alice",
    "ifInState": "s4",
    "create": { "c1": { ... } },
    "update": { "existing-id": { "title": "Updated" } },
    "destroy": ["old-id"]
  }
  ```
- **Response:**
  ```json
  {
    "accountId": "acc_alice",
    "oldState": "s4",
    "newState": "s5",
    "created": { "c1": { "id": "thr_01...", "createdAt": "...", "updatedAt": "..." } },
    "updated": { "existing-id": { "updatedAt": "..." } },
    "destroyed": ["old-id"],
    "notCreated": {},
    "notUpdated": {},
    "notDestroyed": {}
  }
  ```
- **Optimistic Concurrency (`ifInState`):** If `ifInState` is provided and differs from the server's current state token for `(accountId, <Type>)`, the server MUST reject the entire `/set` call with `stateMismatch` without modifying any object.
- **Partial Failure Semantics:** When `ifInState` matches (or is omitted), individual `create`, `update`, and `destroy` entries are evaluated independently. Invalid entries are returned in `notCreated`, `notUpdated`, or `notDestroyed` with a `SetError { type, description, properties }` (`notFound`, `invalidProperties`, `forbidden`, `singleton`, `overQuota`, `alreadyExists`), while valid entries commit atomically and advance `newState`.

### 5.4 `<Type>/query`

- **Request:** `{ accountId, filter?: FilterCondition, sort?: Comparator[], position?: Int, anchor?: Id, anchorOffset?: Int, limit?: UnsignedInt, calculateTotal?: Boolean }`
- **Response:** `{ accountId, queryState, canCalculateChanges: Boolean, position: UnsignedInt, ids: Id[], total?: UnsignedInt }`

---

## 6. Canonical Agent Data Model

### 6.1 `AgentThread`

Represents a logical engineering workstream or conversation that persists across devices and ADE switches.

| Field | Type | Mutability | Description |
| :--- | :--- | :--- | :--- |
| `id` | `Id` | Server-set | Unique identifier for the thread. |
| `title` | `String` | Mutable | Human-readable summary/title of the thread. |
| `sourceAde` | `String` | Mutable | Identifier of the originating or last-active ADE (e.g., `"claude-code"`, `"opencode"`, `"codex"`, `"hermes"`, `"orca"`, `"web"`). |
| `repoFingerprint` | `String?` | Mutable | Privacy-preserving repository identifier (e.g., SHA-256 of normalized remote URL or root commit SHA) allowing cross-device workspace matching without leaking private repo URLs. |
| `repoRemote` | `String?` | Mutable | Optional Git remote URL (e.g., `git@github.com:org/repo.git`). |
| `branch` | `String?` | Mutable | Git branch name active in the thread. |
| `latestSnapshotId` | `Id?` | Mutable | ID of the most recent `WorkspaceSnapshot` representing the thread's workspace tip. |
| `status` | `ThreadStatus` | Mutable | Lifecycle state: `"active"`, `"paused"`, `"completed"`, or `"archived"`. |
| `tags` | `String[]` | Mutable | Freeform labels/tags for organization and filtering. |
| `metadata` | `Object` | Mutable | Arbitrary JSON map for ADE-specific extensions (namespaced keys recommended, e.g., `"opencode.sessionId"`). |
| `createdAt` | `UTCDate` | Server-set | Timestamp when the thread was created. |
| `updatedAt` | `UTCDate` | Server-set | Timestamp of the most recent update. |

**`AgentThread/query` Filter Properties:** `status`, `sourceAde`, `repoFingerprint`, `repoRemote`, `branch`, `tag`, `text` (substring match across `title` and `tags`), `updatedAfter`, `updatedBefore`.
**Default Sort:** `updatedAt` descending.

---

### 6.2 `AgentTurn`

Represents an ordered, append-only turn or event within an `AgentThread`.

| Field | Type | Mutability | Description |
| :--- | :--- | :--- | :--- |
| `id` | `Id` | Server-set | Unique turn identifier. |
| `threadId` | `Id` | Immutable | Owning `AgentThread` ID. |
| `seq` | `UnsignedInt` | Immutable | Monotonic / Lamport sequence number within the thread. If omitted on create, the server assigns `max(existing seq) + 1`. |
| `role` | `TurnRole` | Immutable | `"user"`, `"assistant"`, `"system"`, or `"tool"`. |
| `contentParts` | `ContentPart[]` | Immutable | Ordered multimodal content array (`text`, `thinking`, `image`, `blobRef`, `codeDiff`). |
| `toolCalls` | `ToolCall[]` | Immutable | Tool invocations initiated in this turn (`id`, `name`, `arguments`). |
| `toolResults` | `ToolResult[]` | Immutable | Tool execution outputs (`toolCallId`, `name`, `isError`, `output`, `blobId`). |
| `snapshotId` | `Id?` | Immutable | Optional `WorkspaceSnapshot` ID capturing the filesystem state immediately after this turn. |
| `sourceAde` | `String` | Immutable | ADE that produced or captured this turn. |
| `deviceId` | `String?` | Immutable | Stable identifier of the originating machine/device. |
| `model` | `String?` | Immutable | Model identifier (e.g., `"claude-sonnet-4"`, `"gemini-2.5-pro"`, `"o3"`). |
| `tokenUsage` | `TokenUsage?` | Immutable | Optional accounting: `{ inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens, reasoningTokens }`. |
| `createdAt` | `UTCDate` | Server-set/Client-set | Creation timestamp (server defaults to current UTC time if omitted). |

**Immutability Rule:** `AgentTurn` objects are append-only. Servers MUST reject `AgentTurn/set` `update` operations with `SetError { type: "forbidden" }`. Destruction (`destroy`) MAY be permitted for retention/privacy purging.

**`AgentTurn/query` Filter Properties:** `threadId`, `role`, `sourceAde`, `model`, `minSeq`, `maxSeq`, `hasSnapshot`.
**Default Sort:** `seq` ascending, then `createdAt` ascending, then `id` ascending.

---

### 6.3 `WorkspaceSnapshot` & Shadow Git Bundles

Represents a point-in-time, content-addressed capture of a working tree—including tracked modifications, staged changes, deletions, and untracked files—forming an immutable Merkle/Git DAG per thread.

| Field | Type | Mutability | Description |
| :--- | :--- | :--- | :--- |
| `id` | `Id` | Server-set | Unique snapshot identifier. |
| `threadId` | `Id` | Immutable | Owning `AgentThread` ID. |
| `parentSnapshotId` | `Id?` | Immutable | Prior `WorkspaceSnapshot` ID in the DAG (`null` for root snapshot). |
| `baseCommitSha` | `String` | Immutable | 40-char (or 64-char SHA-256) Git commit SHA of `HEAD` on which the snapshot is based. |
| `treeSha` | `String` | Immutable | Git tree object SHA of the captured full working tree. |
| `bundleBlobId` | `Sha256BlobId?` | Immutable | Content-addressed blob ID (uploaded via `/upload`) containing a Git bundle (`git bundle create`) carrying the synthetic snapshot commit relative to `baseCommitSha`. |
| `patchBlobId` | `Sha256BlobId?` | Immutable | Optional content-addressed blob ID containing a unified diff (`git diff`) for lightweight human/LLM inspection without unpacking a Git bundle. |
| `changedFiles` | `ChangedFile[]` | Immutable | Manifest of modified/added/deleted/untracked files (`path`, `status`, `sha256`, `byteSize`, `executable`). |
| `capturedByAde` | `String` | Immutable | ADE or daemon surface that captured the snapshot. |
| `deviceId` | `String?` | Immutable | Device identifier where capture occurred. |
| `encryption` | `EncryptionEnvelope?` | Immutable | Present when `bundleBlobId` and/or `patchBlobId` are client-side E2E encrypted (Section 10.2). |
| `createdAt` | `UTCDate` | Server-set | Capture timestamp. |

#### Shadow Git Capture Algorithm (Zero Mutation of Real `.git`)

To capture uncommitted edits and untracked files **without ever touching the user's real `.git/index`, `.git/HEAD`, branches, reflogs, or working files**, compliant clients MUST use an isolated shadow index:

1. **Resolve Base Commit:** Read `BASE_SHA = git rev-parse HEAD` (or empty tree for unborn repos).
2. **Allocate Ephemeral Index:** Create a temporary index file outside `.git/` (e.g., `$TMPDIR/ajmap-index-<uuid>`) and set `GIT_INDEX_FILE=<tmp_index>`.
3. **Seed & Stage Working Tree in Shadow Index:**
   - Run `git read-tree HEAD` (with `GIT_INDEX_FILE` set) to seed the shadow index from `HEAD`.
   - Run `git add --all` (respecting `.gitignore` and optional `.ajmapignore` rules, excluding `.git/` and oversized binary build outputs) with `GIT_INDEX_FILE` set. Because `GIT_INDEX_FILE` points to the ephemeral file, the user's real staging area (`.git/index`) is 100% untouched.
4. **Materialize Tree & Detached Synthetic Commit:**
   - `TREE_SHA = git write-tree` (with `GIT_INDEX_FILE` set).
   - If `TREE_SHA` equals the previous snapshot's `treeSha`, skip capture (no-op deduplication).
   - `SNAP_COMMIT = git commit-tree $TREE_SHA -p $BASE_SHA -m "ajmap-snapshot"` — creates an unreachable commit object without moving `HEAD` or creating any branch ref.
5. **Export Incremental Bundle & Patch:**
   - Create a temporary ref under `refs/ajmap/tmp/<uuid>` (or pass explicit rev-list via bundle plumbing), run `git bundle create <tmp.bundle> $BASE_SHA..$SNAP_COMMIT` (or full bundle if `BASE_SHA` is absent), and immediately delete the temporary ref.
   - Optionally generate a unified patch (`git diff $BASE_SHA $SNAP_COMMIT`) for quick inspection.
   - Remove the ephemeral `GIT_INDEX_FILE`.
6. **Upload & Register:**
   - Optionally encrypt `<tmp.bundle>` with the client AEAD envelope (Section 10.2).
   - `POST /jmap/upload/{accountId}` to obtain `bundleBlobId`.
   - Invoke `WorkspaceSnapshot/set` (and optionally `AgentThread/set` to advance `latestSnapshotId`) in a single batched `POST /jmap` call.

#### Safe Restore Algorithm on a Target Machine

When Device B restores snapshot `S`:
1. Download `bundleBlobId` (and decrypt if `encryption` is set).
2. Verify `baseCommitSha` exists locally (or fetch from origin).
3. Unbundle the snapshot commit into a temporary ref `refs/ajmap/restore/<snapshotId>` (`git fetch <bundle> ...`), leaving `HEAD` and branches untouched.
4. Apply changes cleanly into the working tree via `git checkout <snapCommit> -- .` (after auto-capturing a local safety snapshot first!) or perform a 3-way merge (`git merge-tree --write-tree`) if the target working tree has diverged.

**`WorkspaceSnapshot/query` Filter Properties:** `threadId`, `parentSnapshotId`, `baseCommitSha`, `capturedByAde`.
**Default Sort:** `createdAt` descending.

---

### 6.4 `MemoryEntry`

Represents structured, cross-ADE knowledge (user preferences, architectural invariants, repo conventions, incident postmortems) portable across every tool.

| Field | Type | Mutability | Description |
| :--- | :--- | :--- | :--- |
| `id` | `Id` | Server-set | Unique memory identifier. |
| `scope` | `MemoryScope` | Mutable | `"personal"`, `"project"`, or `"org"`. |
| `namespace` | `String` | Mutable | Logical grouping (e.g., `"repo:currentai/agent-jmap"`, `"global"`, `"team:infra"`). |
| `key` | `String` | Mutable | Stable lookup key within `(scope, namespace)` (e.g., `"testing-conventions"`). |
| `content` | `String` | Mutable | Markdown or plain-text memory body. |
| `tags` | `String[]` | Mutable | Searchable tags. |
| `provenanceThreadId` | `Id?` | Mutable | Optional `AgentThread` ID where this memory was learned/extracted. |
| `supersededById` | `Id?` | Mutable | Optional `MemoryEntry` ID that supersedes this entry (preserves historical auditability). |
| `createdAt` | `UTCDate` | Server-set | Creation timestamp. |
| `updatedAt` | `UTCDate` | Server-set | Last update timestamp. |

**`MemoryEntry/query` Filter Properties:** `scope`, `namespace`, `key`, `tag`, `text` (substring search across `key`, `namespace`, `content`, `tags`), `provenanceThreadId`, `includeSuperseded` (boolean, default `false` when explicitly set to `false` excludes entries where `supersededById != null`).
**Default Sort:** `updatedAt` descending.

---

## 7. Binary Blobs (`/upload`, `/download`, `ArtifactBlob`)

Large binary payloads—Git bundles, unified diffs, terminal logs, screenshots, build artifacts—are stored out-of-band as content-addressed `ArtifactBlob` objects.

### 7.1 Upload

```http
POST /jmap/upload/{accountId} HTTP/1.1
Authorization: Bearer <token>
Content-Type: application/x-git-bundle
Content-Length: 48219

<raw binary bytes>
```

**Response (`201 Created` or `200 OK`):**

```json
{
  "accountId": "acc_alice",
  "blobId": "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "type": "application/x-git-bundle",
  "size": 48219
}
```

- Servers MUST compute `blobId` as `"sha256:" + lowercase_hex(SHA-256(body))`.
- Uploading identical bytes within the same account is idempotent and deduplicated.
- Servers MUST bind blob access authorization to `accountId` so Account A cannot probe or download blobs belonging solely to Account B even if Account A guesses the SHA-256 digest.

### 7.2 Download

```http
GET /jmap/download/{accountId}/{blobId}/{name} HTTP/1.1
Authorization: Bearer <token>
```

- Servers MUST verify `accountId` authorization and blob ownership before serving bytes.
- Servers SHOULD set `ETag: "<blobId>"`, `Cache-Control: private, max-age=31536000, immutable`, and `Content-Type` from the uploaded media type (defaulting to `application/octet-stream`).

---

## 8. Real-Time Push (`EventSource` SSE)

Clients subscribe to real-time state invalidations via RFC 8620 Section 7.3 Server-Sent Events:

```http
GET /jmap/events?types=AgentThread,WorkspaceSnapshot&closeafter=no&ping=30 HTTP/1.1
Authorization: Bearer <token>
Accept: text/event-stream
```

### Query Parameters

- `types`: `"*"` (all data types) or comma-separated list of type names (e.g., `AgentThread,AgentTurn,WorkspaceSnapshot,MemoryEntry`).
- `closeafter`: `"no"` (persistent stream) or `"state"` (close immediately after sending one `state` event).
- `ping`: Keepalive interval in seconds (`0` disables keepalive).

### Event Frames

Whenever any mutation commits for an account the subscriber is authorized to access, the server emits:

```text
event: state
data: {"@type":"StateChange","changed":{"acc_alice":{"AgentThread":"s7","WorkspaceSnapshot":"s3"}}}

```

Clients MUST treat `StateChange` as a lightweight invalidation signal and issue `<Type>/changes { sinceState }` over `POST /jmap` to fetch exact deltas. Because push notifications carry only state tokens (never full payloads or source diffs), SSE traffic remains minimal and resilient to temporary disconnects.

---

## 9. Conflict Resolution & Offline Convergence

Agent-JMAP separates conflict resolution by data type according to each object's natural algebraic structure:

### 9.1 `WorkspaceSnapshot` — Non-Destructive Content-Addressed DAG

Because every snapshot carries `parentSnapshotId`, concurrent offline edits on Device A and Device B naturally fork the snapshot graph without overwriting either device's work:

```text
        S1 (shared base snapshot)
       /  \
     S2a  S2b   (concurrent snapshots from Device A & Device B)
       \  /
        S3      (client-side 3-way merge snapshot via git merge-tree)
```

1. Both `S2a` and `S2b` succeed in `WorkspaceSnapshot/set` because snapshots are immutable DAG nodes.
2. When Device B attempts to advance `AgentThread.latestSnapshotId` with `ifInState`, the server returns `stateMismatch` if Device A already advanced it.
3. Device B pulls `WorkspaceSnapshot/changes`, discovers sibling head `S2a`, and either:
   - Performs an automatic 3-way Git merge (`git merge-tree --write-tree`) between `S1` (LCA), `S2a`, and `S2b`, uploading a merged snapshot `S3`, OR
   - Leaves both heads visible in the thread UI for explicit developer/agent resolution.

### 9.2 `AgentThread` — Optimistic Concurrency + Field-Level Merge

- Clients SHOULD pass `ifInState` on `AgentThread/set`.
- Upon `stateMismatch`, the client fetches `AgentThread/changes` + `AgentThread/get`, merges fields deterministically:
  - `tags`: Set union (add-wins set).
  - `metadata`: Per-key shallow merge (last-writer-wins by `updatedAt`).
  - `title`, `status`, `branch`: LWW by `updatedAt` (with `"archived"`/`"completed"` resolved explicitly if conflicting with `"active"`).
  - `latestSnapshotId`: DAG descendant wins; if concurrent siblings exist, trigger DAG merge (Section 9.1).
- Re-submits `AgentThread/set` with the refreshed `ifInState`.

### 9.3 `AgentTurn` — Append-Only Lamport Ordering

- Turns are immutable once written; two devices never overwrite each other's turns.
- Clients maintain a local Lamport clock `seq = max(local_seq, remote_seq) + 1`.
- Canonical display order is the deterministic total order `(seq ASC, createdAt ASC, id ASC)`.

### 9.4 `MemoryEntry` — Provenance & Explicit Supersession

- Rather than silently clobbering conflicting knowledge, agents updating an existing memory entry MAY create a new `MemoryEntry` and set `supersededById` on the older entry (atomically inside one `MemoryEntry/set` call using `#creationId`). This preserves full provenance and allows rollback of hallucinated memories.

---

## 10. Security, Multi-Tenancy & End-to-End Encryption Envelope

### 10.1 Authentication & Tenant Isolation

- All endpoints MUST require authentication (HTTP `Authorization: Bearer <token>`, supporting OAuth 2.0 / OIDC JWTs or scoped API tokens) over TLS in production.
- Every JMAP invocation, blob upload/download, and SSE subscription MUST enforce strict `accountId` isolation. Cross-account references MUST be rejected with `accountNotFound` or `forbidden`.

### 10.2 Client-Side E2E Encryption Envelope (Zero-Knowledge Relays)

Because `WorkspaceSnapshot` blobs contain proprietary source code and diffs, Agent-JMAP supports an **optional client-side Authenticated Encryption with Associated Data (AEAD) envelope** so untrusted or multi-tenant sync relays never see plaintext code:

```json
{
  "algorithm": "xchacha20-poly1305",
  "keyId": "kek_team_prod_2026_01",
  "wrappedDek": "base64:...",
  "nonce": "base64:...",
  "aad": "acc_alice:thr_01...:snap_01...",
  "plaintextSha256": "sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
}
```

- **Supported Algorithms:** `"xchacha20-poly1305"` (RECOMMENDED) and `"aes-256-gcm"`.
- **Key Hierarchy:** Each blob is encrypted with a fresh 256-bit Data Encryption Key (DEK), wrapped with the user's or organization's Key Encryption Key (KEK, managed via OS keychain, X25519 device keys, or enterprise KMS).
- **AAD Binding:** Associated Data (`aad`) MUST bind the ciphertext to `(accountId, threadId)` to prevent cross-thread or cross-account ciphertext transplantation attacks.
- **Deduplication Trade-off:** Randomized nonces prevent plaintext-equality leakage to untrusted relays (at the cost of cross-blob deduplication); trusted self-hosted servers MAY omit `encryption` to maximize SHA-256 deduplication across snapshots.

---

## 11. Zero-Fork Adoption Architecture

Agent-JMAP is designed so **unmodified ADEs** participate in full multi-device sync immediately via a local sync daemon (`ajmapd`) exposing three composable surfaces:

1. **Passive Watchers + Shadow Git (`ajmapd watch`):**
   - Watches native local state stores of unmodified ADEs (e.g., Claude Code `~/.claude/projects/*.jsonl`, OpenCode local sessions, Hermes state, or generic JSONL directories).
   - Translates new turns into `AgentTurn` objects and captures workspace changes via the Shadow Git algorithm (Section 6.3) into `WorkspaceSnapshot` blobs—completely invisible to the ADE.
2. **Model Context Protocol (MCP) Bridge (`ajmapd mcp`):**
   - Exposes standard MCP tools (`ajmap_list_threads`, `ajmap_handoff_export`, `ajmap_handoff_import`, `ajmap_snapshot_workspace`, `ajmap_restore_workspace`, `ajmap_memory_search`, `ajmap_memory_put`) so any MCP-capable ADE can explicitly pull threads, restore a colleague's or laptop's working tree, and query/write shared `MemoryEntry` objects.
3. **Transparent ACP Proxy (`ajmapd acp-proxy -- <agent-cmd>`):**
   - Wraps any Agent Client Protocol (ACP) stdio JSON-RPC 2.0 agent, transparently mirroring `session/new`, `session/prompt`, and `session/update` notifications into `AgentThread`/`AgentTurn` streams and triggering Shadow Git snapshots on turn completion.

Native ADE clients can also speak `POST /jmap` and `GET /jmap/events` directly using `ajmap-protocol`'s `AjmapClient`.

---

## 12. Worked Wire Examples

### 12.1 Single-Roundtrip Pipelined Create (Thread + Snapshot + Turn)

Using `#creationId` back-references, a device creates a thread, attaches an uploaded workspace snapshot, and appends the first turn in **one HTTP request**:

```json
{
  "using": [
    "urn:ietf:params:jmap:core",
    "urn:currentai:params:jmap:agents:v1"
  ],
  "methodCalls": [
    [
      "AgentThread/set",
      {
        "accountId": "acc_alice",
        "create": {
          "t1": {
            "title": "Fix OAuth token refresh race",
            "sourceAde": "claude-code",
            "repoFingerprint": "sha256:4a1b...",
            "branch": "fix/oauth-race",
            "status": "active",
            "tags": ["auth", "bugfix"]
          }
        }
      },
      "c0"
    ],
    [
      "WorkspaceSnapshot/set",
      {
        "accountId": "acc_alice",
        "create": {
          "s1": {
            "threadId": "#t1",
            "baseCommitSha": "8f3c2a1d9b0e4f5a6c7d8e9f0a1b2c3d4e5f6a7b",
            "treeSha": "1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b",
            "bundleBlobId": "sha256:7d865e959b2466918c9863afca942d0fb89d7c9ac0c99bafc3749504ded97730",
            "changedFiles": [
              { "path": "src/auth.rs", "status": "modified", "byteSize": 4120 }
            ],
            "capturedByAde": "claude-code"
          }
        }
      },
      "c1"
    ],
    [
      "AgentTurn/set",
      {
        "accountId": "acc_alice",
        "create": {
          "u1": {
            "threadId": "#t1",
            "seq": 1,
            "role": "assistant",
            "contentParts": [{ "type": "text", "text": "Added mutex around refresh flow." }],
            "snapshotId": "#s1",
            "sourceAde": "claude-code",
            "model": "claude-sonnet-4"
          }
        }
      },
      "c2"
    ],
    [
      "AgentThread/set",
      {
        "accountId": "acc_alice",
        "update": {
          "#t1": { "latestSnapshotId": "#s1" }
        }
      },
      "c3"
    ]
  ]
}
```

### 12.2 Single-Roundtrip Query + Get via `#resultReference`

```json
{
  "using": [
    "urn:ietf:params:jmap:core",
    "urn:currentai:params:jmap:agents:v1"
  ],
  "methodCalls": [
    [
      "AgentThread/query",
      {
        "accountId": "acc_alice",
        "filter": { "status": "active" },
        "limit": 20
      },
      "q0"
    ],
    [
      "AgentThread/get",
      {
        "accountId": "acc_alice",
        "#ids": {
          "resultOf": "q0",
          "name": "AgentThread/query",
          "path": "/ids"
        }
      },
      "g0"
    ]
  ]
}
```

### 12.3 Incremental Sync via `/changes` + `#resultReference`

```json
{
  "using": [
    "urn:ietf:params:jmap:core",
    "urn:currentai:params:jmap:agents:v1"
  ],
  "methodCalls": [
    [
      "AgentThread/changes",
      {
        "accountId": "acc_alice",
        "sinceState": "s12",
        "maxChanges": 100
      },
      "ch0"
    ],
    [
      "AgentThread/get",
      {
        "accountId": "acc_alice",
        "#ids": {
          "resultOf": "ch0",
          "name": "AgentThread/changes",
          "path": "/created"
        }
      },
      "g_created"
    ],
    [
      "AgentThread/get",
      {
        "accountId": "acc_alice",
        "#ids": {
          "resultOf": "ch0",
          "name": "AgentThread/changes",
          "path": "/updated"
        }
      },
      "g_updated"
    ]
  ]
}
```
