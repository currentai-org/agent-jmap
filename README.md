# agent-jmap

**JMAP for Agents** — an open, ADE-agnostic protocol (modeled on [RFC 8620 JMAP](https://datatracker.ietf.org/doc/html/rfc8620)) and zero-fork Rust toolkit for continuous multi-device, multi-tool synchronization of **agent threads, workspace file state, and shared memory**.

## Why?

Moving between ADEs and machines (OpenCode, Orca, Hermes Agent, Claude Code, Codex, cloud sandboxes, web clients) breaks down in two ways:
1. **Chat JSON isn't enough.** Real agent sessions mutate files, run commands, and build working trees. Syncing a transcript without the accompanying workspace diff leaves the resuming agent blind.
2. **Nobody will fork 30 OSS ADEs.** For a protocol to be adoptable *today*, it must work with unmodified ADEs via drop-in surfaces—not require upstream rewrites.

## Architecture

1. **The Protocol (`spec/` + `crates/ajmap-protocol`)**
   - Faithful adaptation of RFC 8620 JMAP: single batched JSON endpoint (`/jmap`), method pipelining with result back-references (`#c0`), monotonic `state` tokens, `/changes` delta sync, `/set` optimistic concurrency (`ifInState`), binary `/upload` & `/download`, and `EventSource` SSE push.
   - Agent-native objects: `AgentThread`, `AgentTurn`, `WorkspaceSnapshot` (content-addressed **Git pack/bundle deltas** capturing working-tree edits without touching the user's real `.git`), `ArtifactBlob`, and `MemoryEntry`.
2. **Reference Sync Server (`crates/ajmap-server`)**
   - Rust (Axum + SQLite WAL + content-addressed blob store) multi-tenant JMAP-for-Agents server with real-time push notifications.
3. **Zero-Fork Local Sync Daemon (`crates/ajmap-daemon` / `ajmapd`)**
   - Works with *unmodified* ADEs today through three pluggable surfaces:
     - **Passive Watchers + Shadow Git:** Watches existing ADE state stores (OpenCode, Claude Code JSONL, Hermes, generic JSONL) and captures workspace file deltas using an isolated shadow Git index (`GIT_INDEX_FILE`), syncing continuously to the server.
     - **MCP Sync Server (`ajmapd mcp`):** Exposes thread handoff, workspace snapshot restore, and shared memory search/write as standard MCP tools for *any* MCP-capable ADE.
     - **Transparent ACP Proxy (`ajmapd acp-proxy -- <agent-cmd>`):** Wraps any Agent Client Protocol (`ACP`) agent over stdio JSON-RPC to stream live turns and file mutations into JMAP-Agent state with zero upstream changes.

## License

MIT
