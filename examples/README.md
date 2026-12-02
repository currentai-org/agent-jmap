# Agent-JMAP Zero-Fork Adoption Examples

`ajmapd` brings multi-device, cross-ADE synchronization and Shadow Git workspace snapshots to **any unmodified Agentic Development Environment (ADE)** today — with zero upstream forks required.

## 1. Runnable Cross-ADE Handoff Demo

[`cross-ade-handoff.sh`](./cross-ade-handoff.sh) runs a complete end-to-end demo locally on your machine:

1. Starts a local `ajmap-server` instance in a temporary directory.
2. Creates **Repo A** and clones **Repo B** (simulating two devices / two ADEs).
3. Simulates **ADE A** (Claude Code) editing a tracked file, creating a brand-new untracked file, and writing a native `.jsonl` session log — without making any `git commit`.
4. Runs `ajmapd watch --once` to passively parse ADE A's session log, capture Repo A via **Shadow Git** (leaving Repo A's `git status` and `HEAD` 100% untouched), and upload everything to `ajmap-server`.
5. Simulates **ADE B** (e.g., OpenCode / Hermes / Cursor) on Repo B calling `ajmapd handoff` and `ajmapd mcp` (`ajmap_list_threads` + `ajmap_handoff_import`) to receive both the complete conversation history AND the exact uncommitted file edits + untracked file!

```bash
./examples/cross-ade-handoff.sh
```

---

## 2. Zero-Fork MCP Config (Claude Code, OpenCode, Hermes, Orca, Cursor, Antigravity)

Add `ajmapd mcp` to any MCP-compatible ADE configuration:

```json
{
  "mcpServers": {
    "agent-jmap": {
      "command": "ajmapd",
      "args": [
        "mcp",
        "--server", "http://127.0.0.1:8787",
        "--token", "YOUR_BEARER_TOKEN",
        "--workspace", "/path/to/your/repo"
      ]
    }
  }
}
```

Once connected, the ADE automatically gains 7 portable sync tools:
- `ajmap_list_threads` — discover active threads across all devices and ADEs
- `ajmap_handoff_export` — snapshot the workspace (Shadow Git) and export a handoff summary
- `ajmap_handoff_import` — pull full conversation history and optionally restore exact uncommitted files
- `ajmap_snapshot_workspace` / `ajmap_restore_workspace` — standalone Shadow Git snapshot & safe restore
- `ajmap_memory_search` / `ajmap_memory_put` — cross-ADE personal/project/org shared memory

---

## 3. Passive Session Watcher (`ajmapd watch`)

Keep `ajmapd watch` running in the background while using unmodified Claude Code, OpenCode, Hermes Agent, or any custom tool writing JSONL/Markdown transcripts:

```bash
ajmapd watch \
  --server http://127.0.0.1:8787 \
  --token "$AJMAP_TOKEN" \
  --workspace /path/to/repo \
  --ade claude-code
```

---

## 4. Transparent ACP Proxy (`ajmapd acp-proxy`)

Wrap any Agent Client Protocol (ACP) stdio agent (such as `opencode acp`) without modifying either the editor or the agent:

```bash
ajmapd acp-proxy \
  --server http://127.0.0.1:8787 \
  --token "$AJMAP_TOKEN" \
  --workspace /path/to/repo \
  -- opencode acp
```

---

## 5. Workspace Attach Hook (`ajmapd workspace attach`)

Bind a local repository or worktree to an `AgentThread` (compatible with workspace orchestrators such as Orca):

```bash
ajmapd workspace attach \
  --server http://127.0.0.1:8787 \
  --token "$AJMAP_TOKEN" \
  --workspace /path/to/worktree \
  --thread "$THREAD_ID" \
  --restore
```
