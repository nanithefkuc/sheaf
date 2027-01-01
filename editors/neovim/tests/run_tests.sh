#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGIN_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="$(cd "$PLUGIN_DIR/../.." && pwd)"

if [ -z "${SHEAF_TEST_BIN_DIR:-}" ]; then
  for cand in \
    "$HOME/.local/share/sheaf-staged/bin/current" \
    "$REPO_ROOT/target/release" \
    "$REPO_ROOT/target/debug"; do
    if [ -x "$cand/sheaf" ] && [ -x "$cand/sheafd" ]; then
      SHEAF_TEST_BIN_DIR="$cand"
      break
    fi
  done
fi

if [ -z "${SHEAF_TEST_BIN_DIR:-}" ]; then
  echo "error: could not locate v2 sheaf/sheafd binaries; set SHEAF_TEST_BIN_DIR or run cargo build --release" >&2
  exit 1
fi

export SHEAF_TEST_BIN_DIR
exec nvim --headless -u NONE \
  --cmd "set rtp+=$PLUGIN_DIR" \
  -c "luafile $SCRIPT_DIR/e2e_spec.lua"
