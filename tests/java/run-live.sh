#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"

broker="${1:-${SERVICEBUSLITE_BROKER:-}}"
if [[ -z "$broker" || ! -x "$broker" ]]; then
  echo "Usage: tests/java/run-live.sh /path/to/servicebus-lite" >&2
  echo "Set SERVICEBUSLITE_TEST_AMQP_PORT and SERVICEBUSLITE_TEST_ADMIN_PORT to override 15673/15303." >&2
  exit 2
fi

amqp_port="${SERVICEBUSLITE_TEST_AMQP_PORT:-15673}"
admin_port="${SERVICEBUSLITE_TEST_ADMIN_PORT:-15303}"
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/sbl-java.XXXXXX")"
broker_log="${work_dir}/broker.log"

echo "Java runtime: $(java -version 2>&1 | sed -n '1p')"
"${script_dir}/mvnw" --version | sed -n '1p'

echo "Starting a fresh servicebus-lite broker on AMQP ${amqp_port} and HTTP ${admin_port}."
SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
SERVICEBUSLITE_UI_ENABLED=false \
  "$broker" >"$broker_log" 2>&1 &
broker_pid=$!

cleanup() {
  kill -TERM "$broker_pid" 2>/dev/null || true
  wait "$broker_pid" 2>/dev/null || true
  rm -rf "$work_dir"
}
trap cleanup EXIT INT TERM

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  if ! kill -0 "$broker_pid" 2>/dev/null; then
    echo "servicebus-lite exited before readiness." >&2
    exit 1
  fi
  if curl --fail --silent --max-time 1 "http://127.0.0.1:${admin_port}/health" | grep -q '"ready":true'; then
    echo "Broker is ready."
    break
  fi
  sleep 0.1
done
if (( SECONDS >= deadline )); then
  echo "Timed out waiting for http://127.0.0.1:${admin_port}/health." >&2
  exit 1
fi

export SERVICEBUSLITE_TEST_AMQP_PORT="$amqp_port"
export SERVICEBUSLITE_TEST_ADMIN_PORT="$admin_port"
"${script_dir}/mvnw" -f "${script_dir}/pom.xml" -B test
