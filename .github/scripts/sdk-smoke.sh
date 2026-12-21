#!/usr/bin/env bash
set -Eeuo pipefail

sdk="$1"
shift

fail() {
  echo "::error title=$sdk SDK smoke test::$1"
  exit "${2:-1}"
}

broker="$RUNNER_TEMP/servicebus-lite-tool/servicebus-lite"
[[ -x "$broker" ]] || fail "The installed servicebus-lite tool is missing."
command -v curl >/dev/null || fail "curl is required for the readiness check."
if (( $# == 0 )) || ! command -v "$1" >/dev/null; then
  fail "The $sdk smoke command is missing."
fi

# Broker output and SDK assertion failures can contain credentials or message bodies.
echo "Starting a fresh servicebus-lite broker from the installed .NET tool for the $sdk SDK."
"$broker" >/dev/null 2>&1 &
host_pid=$!
cleanup() {
  kill -TERM "$host_pid" 2>/dev/null || true
  wait "$host_pid" 2>/dev/null || true
}
trap cleanup EXIT

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  kill -0 "$host_pid" 2>/dev/null || fail "The broker exited before it was ready."
  if curl --silent --fail --max-time 1 http://127.0.0.1:5300/health >/dev/null; then
    echo "Broker is ready; running the $sdk SDK smoke test."
    "$@" >/dev/null 2>&1 || fail "The SDK smoke command exited with status $?." "$?"
    echo "$sdk SDK smoke test passed."
    exit 0
  fi
  sleep 0.1
done

fail "Timed out waiting for the broker health endpoint."
