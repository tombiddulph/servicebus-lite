#!/usr/bin/env bash
set -Eeuo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
broker=${1:-${SERVICEBUSLITE_BROKER:-}}
if [[ -z "$broker" || ! -x "$broker" ]]; then
  echo "usage: $0 /path/to/servicebus-lite (or set SERVICEBUSLITE_BROKER)" >&2
  exit 2
fi
go_cmd=${GO:-go}
if ! command -v "$go_cmd" >/dev/null 2>&1; then
  echo "go command not found: $go_cmd" >&2
  exit 2
fi
if ! command -v curl >/dev/null 2>&1; then
  echo "curl is required for readiness checks" >&2
  exit 2
fi

amqp_port=15674
admin_port=15304
SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
SERVICEBUSLITE_CONFIG_PATH="$repo_root/tests/go/config.json" \
  "$broker" >/dev/null 2>&1 &
broker_pid=$!

cleanup() {
  kill -TERM "$broker_pid" 2>/dev/null || true
  wait "$broker_pid" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  if ! kill -0 "$broker_pid" 2>/dev/null; then
    echo "servicebus-lite exited before becoming ready" >&2
    exit 1
  fi
  if curl --silent --fail --max-time 1 "http://127.0.0.1:${admin_port}/health" >/dev/null; then
    break
  fi
  sleep 0.1
done
if ! curl --silent --fail --max-time 1 "http://127.0.0.1:${admin_port}/health" >/dev/null; then
  echo "timed out waiting for http://127.0.0.1:${admin_port}/health" >&2
  exit 1
fi

export SERVICEBUS_AMQP_CONNECTION_STRING="Endpoint=sb://127.0.0.1:${amqp_port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
export SERVICEBUS_ADMIN_CONNECTION_STRING="Endpoint=sb://127.0.0.1:${admin_port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
export SERVICEBUS_CONNECTION_STRING="$SERVICEBUS_AMQP_CONNECTION_STRING"

cd "$repo_root/tests/go"
"$go_cmd" test -count=1 -v ./...
"$go_cmd" run ./quickstart
