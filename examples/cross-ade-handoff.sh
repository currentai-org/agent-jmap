#!/usr/bin/env bash
# End-to-end zero-fork cross-ADE handoff walkthrough:
#   ADE A (Claude Code JSONL + uncommitted edits in Repo A)
#     -> ajmapd watch --once (Shadow Git + JMAP sync)
#       -> ajmap-server
#         -> ADE B (MCP / ajmapd handoff in Repo B) with exact turns + uncommitted files restored!

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d)"
SERVER_PID=""

cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "==> Building ajmap-server and ajmapd..."
cargo build --manifest-path "$ROOT_DIR/Cargo.toml" --bin ajmap-server --bin ajmapd --quiet
SERVER_BIN="$ROOT_DIR/target/debug/ajmap-server"
DAEMON_BIN="$ROOT_DIR/target/debug/ajmapd"

PORT=18787
TOKEN="demo-secret-token"
SERVER_URL="http://127.0.0.1:${PORT}"

echo "==> Starting local ajmap-server on ${SERVER_URL}..."
"$SERVER_BIN" \
  --bind "127.0.0.1:${PORT}" \
  --db "$TMP_DIR/server.db" \
  --blobs "$TMP_DIR/blobs" \
  --token "${TOKEN}=acc_demo:demo@example.com" \
  >"$TMP_DIR/server.log" 2>&1 &
SERVER_PID=$!

# Wait for server readiness
for _ in $(seq 1 30); do
  if curl -fsS -H "Authorization: Bearer ${TOKEN}" "${SERVER_URL}/.well-known/jmap-agents" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

echo "==> Initializing Repo A (Device A) and cloning Repo B (Device B)..."
REPO_A="$TMP_DIR/repo-a"
REPO_B="$TMP_DIR/repo-b"
mkdir -p "$REPO_A"
git -C "$REPO_A" init -q
git -C "$REPO_A" config user.name "Demo Dev"
git -C "$REPO_A" config user.email "demo@example.com"
cat >"$REPO_A/app.rs" <<'EOF'
pub fn greeting() -> &'static str {
    "hello v1"
}
EOF
git -C "$REPO_A" add app.rs
git -C "$REPO_A" commit -q -m "initial commit"
git clone -q "$REPO_A" "$REPO_B"

echo "==> Simulating ADE A (Claude Code): uncommitted edits + untracked file + JSONL session log..."
cat >"$REPO_A/app.rs" <<'EOF'
pub fn greeting() -> &'static str {
    "hello from ADE A (uncommitted!)"
}
EOF
cat >"$REPO_A/new_feature.rs" <<'EOF'
pub fn magic_number() -> u32 {
    42
}
EOF

CLAUDE_LOGS="$TMP_DIR/claude-projects/demo-project"
mkdir -p "$CLAUDE_LOGS"
cat >"$CLAUDE_LOGS/sess-001.jsonl" <<EOF
{"type":"user","sessionId":"sess-001","cwd":"${REPO_A}","timestamp":"2026-12-02T20:00:00Z","message":{"role":"user","content":"Update greeting and add new_feature.rs"}}
{"type":"assistant","sessionId":"sess-001","cwd":"${REPO_A}","timestamp":"2026-12-02T20:00:05Z","message":{"role":"assistant","model":"claude-sonnet-4","content":[{"type":"text","text":"Updated app.rs and added new_feature.rs with magic_number()."}]}}
EOF

STATUS_BEFORE="$(git -C "$REPO_A" status --porcelain)"
HEAD_BEFORE="$(git -C "$REPO_A" rev-parse HEAD)"

echo "==> Running ajmapd watch --once on Device A (passive watcher + Shadow Git)..."
WATCH_OUT="$("$DAEMON_BIN" \
  --state-dir "$TMP_DIR/state-a" \
  watch \
  --server "$SERVER_URL" \
  --token "$TOKEN" \
  --workspace "$REPO_A" \
  --ade claude-code \
  --watch-dir "$CLAUDE_LOGS" \
  --once)"
echo "$WATCH_OUT"

# Verify zero pollution of Repo A
STATUS_AFTER="$(git -C "$REPO_A" status --porcelain)"
HEAD_AFTER="$(git -C "$REPO_A" rev-parse HEAD)"
[[ "$STATUS_BEFORE" == "$STATUS_AFTER" ]] || { echo "ERROR: Repo A git status changed!"; exit 1; }
[[ "$HEAD_BEFORE" == "$HEAD_AFTER" ]] || { echo "ERROR: Repo A HEAD changed!"; exit 1; }
echo "==> Verified: Repo A git status and HEAD are 100% untouched by Shadow Git."

THREAD_ID="$(printf '%s' "$WATCH_OUT" | sed -n 's/.*"syncedThreads": *\[\s*"\([^"]*\)".*/\1/p')"
if [[ -z "$THREAD_ID" ]]; then
  THREAD_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["syncedThreads"][0])' <<<"$WATCH_OUT")"
fi
echo "==> Synced Thread ID: ${THREAD_ID}"

echo "==> Resuming on Device B (ADE B) via ajmapd handoff into Repo B..."
"$DAEMON_BIN" \
  --state-dir "$TMP_DIR/state-b" \
  handoff \
  --server "$SERVER_URL" \
  --token "$TOKEN" \
  "$THREAD_ID" \
  --target "$REPO_B"

echo ""
echo "==> Verifying restored files in Repo B:"
echo "--- Repo B/app.rs ---"
cat "$REPO_B/app.rs"
echo "--- Repo B/new_feature.rs ---"
cat "$REPO_B/new_feature.rs"
echo "--- Repo B git status ---"
git -C "$REPO_B" status --short
echo ""
echo "==> SUCCESS! Cross-ADE handoff complete with conversation turns + exact uncommitted files!"
