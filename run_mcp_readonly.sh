#!/bin/bash
# Wrapper for the READ-ONLY TradersPost MCP server.
#
# Exposes only status/read tools — no signal sending, no flatten, no engine
# control. Use this for any LLM-driven consumer that only needs to observe
# (e.g. the NY-Open GO/NO-GO alert).
#
# For the full server including trade tools, use run_mcp.sh instead.
#
# Resolves its own directory so it works regardless of where the repo is cloned.
# Override the interpreter with TP_MCP_PYTHON if you don't use the bundled .venv.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${TP_MCP_PYTHON:-$DIR/.venv/bin/python}"
if [ ! -x "$PY" ]; then
  PY="$(command -v python3)"
fi
exec "$PY" "$DIR/traderspost_mcp_readonly.py" "$@"
