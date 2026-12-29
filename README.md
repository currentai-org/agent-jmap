# agent-jmap

**JMAP for Agents.** An open protocol, built on [RFC 8620 JMAP](https://datatracker.ietf.org/doc/html/rfc8620), for syncing **AI conversations, agent sessions, working files and shared memory** across apps, agents and devices. Comes with a reference Rust server (`ajmap-server`) and a local daemon (`ajmapd`) that connects tools you can't modify.

> **Status: open draft (v1.0-draft), from [Current AI](https://www.currentai.org).** We are publishing it early so other chat apps, agent tools and the people building an open AI reference stack can shape it with us. Issues and PRs welcome.

**Watch the 3-minute primer:** [docs/media/agent-jmap-primer.mp4](docs/media/agent-jmap-primer.mp4)

---

## The idea

Email got portable once IMAP, and later JMAP, let any mail client read the same mailbox. AI conversations haven't had that moment yet. Your chats, agent runs, half-edited files and what the assistant learned about you stay inside whichever app created them.

agent-jmap is a JMAP mailbox for that work. Any app that speaks it can read and write the same account:

- **Chat apps.** Start a conversation in one open-source chat app and continue it in another, on another device. Our first target is two-way sync between [Alpha](https://github.com/currentai-org/alpha) and Mozilla's [Thunderbolt](https://github.com/thunderbird/thunderbolt).
- **Agents over ACP.** Any [Agent Client Protocol](https://agentclientprotocol.com) agent or editor can mirror its sessions through a transparent proxy, with no changes to the agent.
- **Workspaces.** Coding agents also need the files they were working on. agent-jmap carries the uncommitted working tree with the conversation, so the next tool picks up exactly where the last one stopped.
- **Memory.** Durable facts and preferences, scoped to a person, a repository or an organization, travel with the user instead of living in one vendor's store.

One protocol covers all four. A plain chat is just a thread with no workspace attached.

### Why JMAP

Agents produce bursts of small writes over flaky connections. JMAP already solved that for mail: batched requests with back-references, per-type state tokens with cheap `/changes` catch-up, optimistic concurrency with `ifInState`, content-addressed blobs and server push. We reuse it instead of inventing another sync protocol.

### Why not just ACP

[ACP](https://agentclientprotocol.com) is the live wire between one client and one agent. It has no shared account that several apps read, no `/changes` catch-up for a client that was offline, and no push to a client that isn't connected. agent-jmap sits beside it, not in place of it: the ACP proxy mirrors a live ACP session into threads and turns, so other apps and devices can pick it up later.

---

## What syncs

The capability `urn:currentai:params:jmap:agents:v1` adds four object types, each with standard `/get`, `/changes`, `/set` and `/query` methods.

| Object | What it is | Used by |
| :--- | :--- | :--- |
| `AgentThread` | A conversation or task: title, status, tags, source app, optional repository and branch | Chats, ACP sessions, coding agents |
| `AgentTurn` | One append-only turn: user or assistant message, tool call or tool result, model and token usage | Chats, ACP sessions, coding agents |
| `WorkspaceSnapshot` | A content-addressed capture of a working tree, including uncommitted and untracked files | Coding agents, ACP sessions that edit files |
| `MemoryEntry` | Durable knowledge scoped to a user, repository or organization | Any app |

Repository fields on a thread are optional, so a chat from a consumer app and a coding session from a terminal agent are the same kind of object. App-specific fields go in a namespaced `metadata` map (for example `"alpha.provenance"`), which other apps keep and pass through untouched.

The full specification is in [`spec/SPEC.md`](spec/SPEC.md), with JSON Schemas in [`spec/schemas/`](spec/schemas/).

---

## Ways to connect

| Surface | For | Changes to the app |
| :--- | :--- | :--- |
| **Native JMAP client** | Chat apps that want first-class sync (Alpha, Thunderbolt) | A sync adapter in the app, speaking `POST /jmap` and SSE |
| **ACP proxy** (`ajmapd acp-proxy`) | Any ACP agent or editor | None. Wraps the agent's stdio |
| **MCP server** (`ajmapd mcp`) | Agents that support MCP (Claude Code, OpenCode, Cursor, Hermes) | None. Adds handoff and memory tools |
| **Passive watchers** (`ajmapd watch`) | Agents that write session logs (Claude Code, OpenCode, Hermes) | None. Tails the logs |

### Transports

agent-jmap is specified over HTTPS, like JMAP: `POST /jmap` for requests and SSE for push. The sync model doesn't depend on HTTP. Requests and push messages can also ride a peer-to-peer stream such as [iroh](https://iroh.computer), where devices dial each other by public key over QUIC, with a relay as fallback. An iroh binding is on the roadmap.

---

## Roadmap

What we know v1 still needs, mostly from the chat-app use case:

- **Branching.** Add a `parentTurnId` to `AgentTurn` so regenerated answers and edited prompts sync as branches, not a flat list.
- **Edits and deletes.** Define how a rename, a deleted conversation and an edited message travel, since turns are append-only today.
- **Chat app adapters.** Reference adapters for Alpha and Thunderbolt, starting from an existing prototype that already syncs chats, messages, renames and deletes between the two.
- **Linking and consent.** OAuth account linking between apps, with the user approving each direction.
- **ACP mapping.** A written mapping from ACP `session/*` messages to threads and turns, checked against more ACP clients.
- **Iroh binding.** Carry JMAP requests and push over an iroh QUIC stream under its own ALPN (for example `agent-jmap/0`), so a user's devices can sync by key with no public server. Thunderbolt already uses iroh for its ACP and MCP bridge.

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

---

## Connect an unmodified agent today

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
