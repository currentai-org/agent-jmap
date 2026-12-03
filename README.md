# agent-jmap

**JMAP for Agents** — an open, ADE-agnostic protocol (built on [RFC 8620 JMAP](https://datatracker.ietf.org/doc/html/rfc8620)) and zero-fork Rust toolkit (`ajmapd` + `ajmap-server`) for continuously synchronizing **agent conversations, uncommitted workspace files, and shared team memory** across any machine and any AI coding tool.

> **Adoptable today without forking any open-source ADE.** Works immediately with **Claude Code**, **OpenCode**, **Hermes Agent**, **Orca**, **Cursor**, or any MCP / ACP / JSONL-based agent.

---

## Why JMAP for Agents?

AI coding agents today suffer from the exact same fragmentation email had before IMAP/JMAP:

1. **Tool lock-in**: Start a debugging session in Claude Code on your laptop, switch to OpenCode on a cloud workstation or Hermes in CI—your conversation history, tool traces, learned project facts, and half-edited files are stranded in proprietary local directories.
2. **Chat logs alone are useless without file state**: Copying a transcript to another tool doesn't move the 6 uncommitted files, deleted test fixture, or untracked migration sitting in your working tree.
3. **Forking ADEs doesn't scale**: The AI developer environment ecosystem moves weekly. Any sync protocol that requires every ADE maintainer to rewrite their storage engine won't get adopted.
4. **Heavyweight, chatty APIs break on flaky connections**: Agents emit bursts of tool calls, file diffs, and reasoning turns. You need delta state tokens, batch pipelining, content-addressed binary blobs, and push invalidations—**which RFC 8620 JMAP already standardized and battle-tested at scale.**

### What You Get with `agent-jmap`

| Benefit | How `agent-jmap` Achieves It |
| :--- | :--- |
| **True Cross-ADE Handoff** | Start a task in one ADE on Machine A and pick up the exact thread, tool call history, memory facts, and dirty working tree in a completely different ADE on Machine B. |
| **Zero Forks Required** | `ajmapd` bridges unmodified tools through **three non-invasive surfaces**: an **MCP Server**, **Passive File Watchers**, and a **Transparent ACP Proxy**. |
| **Zero `.git` Corruption (Shadow Git)** | Captures tracked edits, staged changes, deletions, and untracked non-ignored files into a content-addressed Git bundle using an ephemeral `GIT_INDEX_FILE` and shadow bare repo. **Your real `.git/index`, `HEAD`, branches, and `git status` are never touched.** |
| **Single-Roundtrip RFC 8620 Efficiency** | Batches `/query`, `/changes`, and `/get` in a single `POST /jmap` request using `#resultReference` back-references, SHA-256 deduplicated blobs, and real-time `SSE` `StateChange` push events. |
| **Multi-Tenant & Sovereign Ready** | Pairs directly with [`currentai-org/current-plane`](https://github.com/currentai-org/current-plane) (`sync-jmap-agents` plugin) so organizations control who can sync workspace state across devices and enforce permissions centrally. |

---

## 30-Second Quickstart

**Prerequisite:** [Rust (`cargo`)](https://rustup.rs) *(or Docker)*.

```bash
git clone https://github.com/currentai-org/agent-jmap.git
cd agent-jmap

# 1. Watch a full zero-fork cross-ADE handoff live (ADE A + Repo A -> ajmap-server -> ADE B + Repo B):
./quickstart

# 2. Or start the multi-tenant JMAP sync server locally (http://127.0.0.1:8787):
./quickstart --serve

# 3. Or install `ajmapd` and `ajmap-server` onto your PATH:
./quickstart --install
```

---

## Architecture & How It Works

```text
  ADE A (Claude Code / OpenCode / Hermes / Orca)       ADE B (Any other tool or machine)
       │                │                │                        ▲
       │ Passive Watch  │ MCP Tools      │ ACP Proxy              │ MCP / CLI Restore
       ▼                ▼                ▼                        │
  ┌────────────────────────────────────────────┐           ┌──────┴──────────┐
  │  ajmapd (Single Rust Local Daemon)         │           │ ajmapd          │
  │  • Isolated Shadow Git (zero .git damage!) │           │ • Safe 3-way    │
  │  • SQLite cursor dedup                     │           │   or worktree   │
  │  • Pipelined RFC 8620 JMAP client          │           │   restore       │
  └─────────────────────┬──────────────────────┘           └──────▲──────────┘
                        │  POST /jmap (batched + #resultRef)      │  SSE StateChange
                        ▼                                         │
              ┌───────────────────────────────────────────────────┴──┐
              │  ajmap-server (Axum + SQLite WAL + SHA-256 Blobs)    │
              │  AgentThread · AgentTurn · WorkspaceSnapshot · Memory│
              └──────────────────────────────────────────────────────┘
```

### The Protocol: `urn:currentai:params:jmap:agents:v1`
Built strictly on RFC 8620 JMAP Core (`/.well-known/jmap`, `POST /jmap`, `POST/GET /jmap/blob`, `GET /jmap/events` SSE), `agent-jmap` defines four clean, strongly-typed first-class data objects with full `/get`, `/changes`, `/set`, and `/query` methods:

1. **`AgentThread`** — Logical task or conversation thread (title, source ADE, repository identity, status, tags, latest snapshot reference).
2. **`AgentTurn`** — Individual user prompt, assistant response, tool call, or tool result belonging to a thread, with optional token/model metadata.
3. **`WorkspaceSnapshot`** — Content-addressed point-in-time capture of a repo's exact working tree (`baseCommit`, `bundleBlobId`, changed file manifest, diff summary) produced safely by Shadow Git.
4. **`MemoryItem`** — Durable cross-thread knowledge (architectural decisions, preferences, debugging findings) scoped to a user, repository, or organization.

Read the complete RFC-style specification in [`spec/SPEC.md`](spec/SPEC.md) and Draft 2020-12 JSON Schemas in [`spec/schemas/`](spec/schemas/).

---

## Connect Any Unmodified ADE Today

### 1. MCP Sync Server *(Claude Code, OpenCode, Hermes, Cursor, Antigravity)*
Drop `ajmapd mcp` into your ADE's MCP configuration to give any agent native tools for cross-device handoff (`ajmap_list_threads`, `ajmap_handoff_export`, `ajmap_handoff_import`, `ajmap_snapshot_workspace`, `ajmap_restore_workspace`, `ajmap_memory_search`, `ajmap_memory_put`):

```json
{
  "mcpServers": {
    "agent-jmap": {
      "command": "ajmapd",
      "args": [
        "mcp",
        "--server", "http://127.0.0.1:8787",
        "--token", "dev-token",
        "--workspace", "."
      ]
    }
  }
}
```

### 2. Passive Zero-Fork Watchers *(Zero Changes Inside the ADE)*
Run `ajmapd watch` alongside any unmodified ADE to continuously tail its native session logs and pair every new turn with an incremental Shadow Git snapshot:

```bash
ajmapd watch \
  --server http://127.0.0.1:8787 \
  --token dev-token \
  --workspace /path/to/repo \
  --ade claude-code   # also supports: opencode | hermes | generic
```

### 3. Transparent ACP Proxy *(Real-Time Streaming for ACP Agents)*
Wrap any Agent Client Protocol binary (`opencode acp`, etc.) to mirror prompts, streamed tokens, tool invocations, and file edits live with sub-millisecond overhead:

```bash
ajmapd acp-proxy \
  --server http://127.0.0.1:8787 \
  --token dev-token \
  --workspace /path/to/repo \
  -- opencode acp
```

---

## Seamless Integration with `current-plane`

Running [`currentai-org/current-plane`](https://github.com/currentai-org/current-plane) for organizational auth, billing, and model governance?

1. Open **Settings → Primary Providers → Cross-Device Sync** in Current Plane.
2. Select **Agent JMAP Sync Bridge** (`sync-jmap-agents`)—it connects directly to `http://127.0.0.1:8787` (or your hosted `ajmap-server` URL) with zero server restart.
3. Control organization-wide sync policy from **Permissions → Data, Sync & Compliance → Allow cross-device Agent JMAP sync**.

---

## Repository Structure

```text
agent-jmap/
├── quickstart                  # One-command demo, server launcher & binary installer
├── Makefile                    # Common tasks: demo, server, install, test, check
├── spec/
│   ├── SPEC.md                 # Full RFC-style Agent-JMAP v1 specification
│   └── schemas/                # Draft 2020-12 JSON Schemas (core + 4 agent objects)
├── crates/
│   ├── ajmap-protocol/         # RFC 8620 wire types, #resultReference resolver & AjmapClient
│   ├── ajmap-server/           # Multi-tenant Axum + SQLite WAL + SHA-256 blob + SSE server
│   └── ajmap-daemon/           # `ajmapd`: Shadow Git, passive watchers, MCP server, ACP proxy
└── examples/
    └── cross-ade-handoff.sh    # Runnable E2E zero-fork cross-ADE handoff demo
```

## Verification & Testing

```bash
make test    # 21/21 unit & E2E tests (protocol, server, Shadow Git, watchers, MCP, ACP proxy)
make check   # cargo clippy --workspace --all-targets -- -D warnings
make demo    # End-to-end zero-fork cross-ADE handoff shell walkthrough
```

## License

MIT
