# agent-jmap

**JMAP for Agents** — an open, ADE-agnostic protocol (modeled on [RFC 8620 JMAP](https://datatracker.ietf.org/doc/html/rfc8620)) and zero-fork Rust toolkit (`ajmapd` + `ajmap-server`) for continuous multi-device, multi-tool synchronization of **agent threads, uncommitted workspace file state, and shared memory**.

> **Adoptable today without forking any OSS ADE.** Works out of the box with Claude Code, OpenCode, Hermes Agent, Orca, Cursor, or any MCP / ACP / JSONL tool.

---

## 30-Second Quickstart

**Prerequisite:** [Rust (`cargo`)](https://rustup.rs) *(or Docker)*.

```bash
git clone https://github.com/currentai-org/agent-jmap.git
cd agent-jmap

# 1. Watch a full zero-fork cross-ADE handoff live (ADE A + Repo A -> ajmap-server -> ADE B + Repo B):
./quickstart

# 2. Or start the sync server locally (http://127.0.0.1:8787):
./quickstart --serve

# 3. Or install `ajmapd` and `ajmap-server` onto your PATH:
./quickstart --install
```

---

## How It Works (Zero Forks Required)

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

### Why Chat JSON Isn't Enough: Isolated Shadow Git
Syncing conversation logs without edited files leaves a resuming agent blind. `ajmapd` captures tracked edits, staged changes, deletions, and untracked non-ignored files into a content-addressed **Git bundle** using an ephemeral `GIT_INDEX_FILE` and shadow bare repo. **Your real `.git/index`, `HEAD`, branches, and `git status` are never touched.**

---

## Connect Any Existing ADE Today (Copy-Paste)

### Surface 1: MCP Sync Server (Works with Claude Code, OpenCode, Hermes, Cursor, Antigravity)
Add `ajmapd mcp` to your ADE's MCP config to unlock `ajmap_list_threads`, `ajmap_handoff_export`, `ajmap_handoff_import`, `ajmap_snapshot_workspace`, `ajmap_restore_workspace`, `ajmap_memory_search`, and `ajmap_memory_put`:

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

### Surface 2: Passive Zero-Fork Watchers (Zero Config Inside the ADE)
Run `ajmapd watch` alongside any unmodified ADE to continuously mirror turns + Shadow Git workspace snapshots:

```bash
ajmapd watch \
  --server http://127.0.0.1:8787 \
  --token dev-token \
  --workspace /path/to/repo \
  --ade claude-code   # or: opencode | hermes | generic
```

### Surface 3: Transparent ACP Proxy (Real-Time Streaming for ACP Agents)
Wrap any Agent Client Protocol agent (`opencode acp`, etc.) with zero latency overhead:

```bash
ajmapd acp-proxy \
  --server http://127.0.0.1:8787 \
  --token dev-token \
  --workspace /path/to/repo \
  -- opencode acp
```

---

## Plugs Into `current-plane`

Running [`currentai-org/current-plane`](https://github.com/currentai-org/current-plane) alongside `ajmap-server`? Enable the bundled **`sync:jmap-agents`** plugin—it defaults to `http://127.0.0.1:8787` and speaks `urn:currentai:params:jmap:agents:v1` out of the box.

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

## Verification

```bash
make test    # 21/21 unit & E2E tests (protocol, server, Shadow Git, watchers, MCP, ACP proxy)
make check   # cargo clippy --workspace --all-targets -- -D warnings
make demo    # End-to-end zero-fork cross-ADE handoff shell walkthrough
```

## License

MIT
