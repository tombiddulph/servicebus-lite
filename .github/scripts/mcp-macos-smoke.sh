#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."

if (( $# != 0 )); then
  echo "usage: bash .github/scripts/mcp-macos-smoke.sh" >&2
  exit 2
fi

if [[ "$(uname -s)" != "Darwin" || "$(uname -m)" != "arm64" ]]; then
  echo "mcp-macos-smoke.sh requires native macOS arm64." >&2
  exit 1
fi

if ! command -v dotnet >/dev/null 2>&1; then
  echo "dotnet SDK not found on PATH." >&2
  exit 1
fi

exec bash .github/scripts/mcp-package-smoke.sh
