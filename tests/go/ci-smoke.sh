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
if ! command -v openssl >/dev/null 2>&1; then
  echo "openssl is required for the HTTPS administration check" >&2
  exit 2
fi

amqp_port=15674
admin_port=15304
https_amqp_port=15675
https_admin_port=15444
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/sbl-go-smoke.XXXXXX")"
broker_pid=""
https_broker_pid=""

cleanup() {
  for pid in "$https_broker_pid" "$broker_pid"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$work_dir"
}
trap cleanup EXIT INT TERM

SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
SERVICEBUSLITE_CONFIG_PATH="$repo_root/tests/go/config.json" \
  "$broker" >/dev/null 2>&1 &
broker_pid=$!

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

umask 077
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 2 \
  -keyout "$work_dir/ca.key" -out "$work_dir/ca.crt" \
  -subj "/CN=ServiceBusLite Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1
cat >"$work_dir/server.ext" <<'EOF'
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,DNS:localhost
EOF
openssl req -newkey rsa:2048 -sha256 -nodes \
  -keyout "$work_dir/server.key" -out "$work_dir/server.csr" \
  -subj "/CN=127.0.0.1" >/dev/null 2>&1
openssl x509 -req -in "$work_dir/server.csr" \
  -CA "$work_dir/ca.crt" -CAkey "$work_dir/ca.key" -CAcreateserial \
  -out "$work_dir/server.crt" -days 2 -sha256 -extfile "$work_dir/server.ext" >/dev/null 2>&1
cat "$work_dir/server.crt" "$work_dir/server.key" >"$work_dir/admin.pem"
chmod 600 "$work_dir/admin.pem"

SERVICEBUSLITE_AMQP_PORT="$https_amqp_port" \
SERVICEBUSLITE_ADMIN_PORT="$https_admin_port" \
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work_dir/admin.pem" \
SERVICEBUSLITE_METADATA_PATH="$work_dir/https.db" \
SERVICEBUSLITE_UI_ENABLED=false \
  "$broker" >"$work_dir/https-broker.log" 2>&1 &
https_broker_pid=$!

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  if ! kill -0 "$https_broker_pid" 2>/dev/null; then
    echo "HTTPS servicebus-lite exited before becoming ready" >&2
    cat "$work_dir/https-broker.log" >&2 || true
    exit 1
  fi
  if curl --silent --fail --cacert "$work_dir/ca.crt" --max-time 1 \
      "https://127.0.0.1:${https_admin_port}/health" >/dev/null; then
    break
  fi
  sleep 0.1
done
if ! curl --silent --fail --cacert "$work_dir/ca.crt" --max-time 1 \
    "https://127.0.0.1:${https_admin_port}/health" >/dev/null; then
  echo "timed out waiting for https://127.0.0.1:${https_admin_port}/health" >&2
  cat "$work_dir/https-broker.log" >&2 || true
  exit 1
fi

SSL_CERT_FILE="$work_dir/ca.crt" \
SERVICEBUSLITE_HTTPS_ADMIN_PORT="$https_admin_port" \
  "$go_cmd" test -count=1 -v -run '^TestOfficialAdministrationClientHTTPS$' ./...
