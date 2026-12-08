#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="$HOME/.elan/bin:$PATH"

echo "[formal] checking Lean 4 proofs..."
lean --version >/dev/null 2>&1
LEAN_OUT="$(lean "$ROOT/formal/lean/MergeQueue.lean" 2>&1)" || {
  echo "$LEAN_OUT" >&2
  exit 1
}
if [ -n "$LEAN_OUT" ]; then
  echo "$LEAN_OUT"
  if printf '%s\n' "$LEAN_OUT" | grep -Eq '(MergeQueue\.lean:[0-9]+:[0-9]+: (warning|error):|declaration uses .sorry.)'; then
    echo "error: Lean 4 emitted warnings or errors" >&2
    exit 1
  fi
fi
echo "[formal] Lean 4: OK (0 sorry, 0 warnings)"

echo "[formal] model-checking TLA+ MergeQueue..."
META_DIR="${TMPDIR:-/tmp}/git-mq-tlc-meta"
mkdir -p "$META_DIR"
if command -v tlc >/dev/null 2>&1; then
  tlc -c "$ROOT/formal/tla/MergeQueue.cfg" "$ROOT/formal/tla/MergeQueue.tla"
elif [ -n "${TLA2TOOLS_JAR:-}" ] && [ -f "$TLA2TOOLS_JAR" ]; then
  java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC \
    -workers auto -cleanup -metadir "$META_DIR" \
    -config "$ROOT/formal/tla/MergeQueue.cfg" "$ROOT/formal/tla/MergeQueue.tla"
else
  echo "error: neither 'tlc' nor TLA2TOOLS_JAR found on PATH" >&2
  exit 1
fi

echo "[formal] ALL Lean 4 + TLA+ checks passed."
