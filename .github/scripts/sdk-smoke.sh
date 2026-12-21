#!/usr/bin/env bash
set -Eeuo pipefail

sdk="$1"
shift
log="$RUNNER_TEMP/servicebus-lite-$sdk.log"

report_failure() {
  echo "::error title=$sdk SDK smoke test::$1"
  echo "::group::$sdk broker log"
  cat "$log"
  echo "::endgroup::"
}

echo "Starting a fresh servicebus-lite broker from the installed .NET tool for the $sdk SDK."
"$RUNNER_TEMP/servicebus-lite-tool/servicebus-lite" >"$log" 2>&1 &
host_pid=$!
cleanup() {
  kill -TERM "$host_pid" 2>/dev/null || true
  wait "$host_pid" 2>/dev/null || true
}
trap cleanup EXIT

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  if ! kill -0 "$host_pid" 2>/dev/null; then
    report_failure "The broker exited before it was ready."
    exit 1
  fi
  if curl --silent --fail --max-time 1 http://127.0.0.1:5300/health >/dev/null; then
    echo "Broker is ready; running the $sdk SDK smoke test."
    "$@" || {
      status=$?
      report_failure "The SDK smoke command exited with status $status."
      exit "$status"
    }
    exit 0
  fi
  sleep 0.1
done

report_failure "Timed out waiting for the broker health endpoint."
exit 1
