#!/usr/bin/env bash
set -Eeuo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
amqp_port=${SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT:-15671}
admin_port=${SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT:-15301}
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-masstransit.XXXXXX")
broker_pid=""

cleanup() {
  stop_broker
  if [[ -n "${work:-}" && -d "$work" ]]; then
    rm -rf "$work"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "MassTransit integration: $1" >&2
  exit 1
}

stop_broker() {
  if [[ -n "${broker_pid:-}" ]] && kill -0 "$broker_pid" 2>/dev/null; then
    kill -TERM "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" 2>/dev/null || true
  fi
  broker_pid=""
}

require_free_port() {
  local port="$1"
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    fail "port $port is already in use; refusing to reuse an existing broker."
  fi
}

start_broker() {
  local database="$1"
  local label="$2"
  shift 2
  local scheme=http
  local -a trust=()
  if [[ "$label" == https ]]; then
    scheme=https
    trust=(--cacert "$work/admin.crt")
  fi
  env SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
    SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
    SERVICEBUSLITE_METADATA_PATH="$database" \
    SERVICEBUSLITE_UI_ENABLED=false \
    "$@" dotnet "$broker_dll" >"$work/broker-$label.log" 2>&1 &
  broker_pid=$!

  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$broker_pid" 2>/dev/null; then
      echo "MassTransit integration: broker exited before readiness." >&2
      cat "$work/broker-$label.log" >&2 || true
      exit 1
    fi
    if curl --silent --fail "${trust[@]}" --max-time 1 "$scheme://127.0.0.1:$admin_port/health" 2>/dev/null | grep -q '"ready":true'; then
      return 0
    fi
    sleep 0.1
  done

  fail "timed out waiting for broker readiness."
}

run_https_scenario() {
  openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 1 \
    -keyout "$work/admin.key" -out "$work/admin.crt" \
    -subj "/CN=127.0.0.1" \
    -addext "subjectAltName=IP:127.0.0.1" >/dev/null 2>&1
  cat "$work/admin.crt" "$work/admin.key" >"$work/admin.pem"
  start_broker "$work/https.db" https \
    SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work/admin.pem"
  SSL_CERT_FILE="$work/admin.crt" dotnet "$probe_dll" \
    --mode scenario --amqp-port "$amqp_port" --admin-port "$admin_port" --https-admin
  stop_broker
}

cd "$root"
require_free_port "$amqp_port"
require_free_port "$admin_port"

dotnet build src/ServiceBusLite.Native/ServiceBusLite.Native.csproj -c Release --nologo -warnaserror --disable-build-servers >/dev/null
dotnet build tests/masstransit/MassTransitProbe.csproj -c Release --nologo -warnaserror --disable-build-servers >/dev/null

broker_dll="$root/src/ServiceBusLite.Native/bin/Release/net11.0/ServiceBusLite.Native.dll"
probe_dll="$root/tests/masstransit/bin/Release/net11.0/MassTransitProbe.dll"
[[ -f "$broker_dll" ]] || fail "missing built broker at $broker_dll."
[[ -f "$probe_dll" ]] || fail "missing built probe at $probe_dll."

start_broker "$work/blockers.db" blockers
dotnet "$probe_dll" --mode blockers --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

start_broker "$work/scenario.db" scenario
dotnet "$probe_dll" --mode scenario --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

start_broker "$work/scenario.db" restart
dotnet "$probe_dll" --mode scenario --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

if [[ "${SERVICEBUSLITE_MASSTRANSIT_HTTPS:-false}" == true ]]; then
  run_https_scenario
fi

echo "MassTransit integration: OK"
