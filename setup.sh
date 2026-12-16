#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${ROSHI_EMISSARY_VENV_DIR:-$HOME/.cache/roshi-emissary-mcp/venv}"

mkdir -p "$(dirname "$VENV_DIR")"
if [ ! -x "$VENV_DIR/bin/python" ]; then
  python3 -m venv "$VENV_DIR"
fi
"$VENV_DIR/bin/python" -m pip install --quiet --upgrade pip
"$VENV_DIR/bin/python" -m pip install --quiet -e "$REPO_ROOT"
printf "ok\n" > "$VENV_DIR/.deps_ready_v1"

if [ "${1:-}" = "--install-plugin" ]; then
  TARGET="$HOME/.gemini/config/plugins/roshi-emissary-mcp"
  mkdir -p "$TARGET"
  for item in plugin.json mcp_config.json .mcp.json .claude-plugin .codex-plugin .agents pyproject.toml server.json glama.json README.md LICENSE bootstrap_mcp.py run_mcp.py run_cli.py setup.ps1 setup.sh assets rules skills emissary_mcp; do
    if [ -e "$REPO_ROOT/$item" ]; then
      rm -rf "$TARGET/$item"
      cp -r "$REPO_ROOT/$item" "$TARGET/$item"
    fi
  done
  echo "Installed plugin to $TARGET"
fi
