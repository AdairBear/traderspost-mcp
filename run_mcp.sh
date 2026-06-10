#!/bin/bash
# Wrapper for the TradersPost MCP server — ensures clean stdio startup.
#
# Resolves its own directory so it works regardless of where the repo is cloned.
# Override the interpreter with TP_MCP_PYTHON if you don't use the bundled .venv.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${TP_MCP_PYTHON:-$DIR/.venv/bin/python}"
if [ ! -x "$PY" ]; then
  PY="$(command -v python3)"
fi
exec "$PY" "$DIR/traderspost_mcp.py" "$@"
