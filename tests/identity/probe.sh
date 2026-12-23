#!/usr/bin/env bash
set -euo pipefail
if ! grep -Eq '^[[:space:]]*lo:' /proc/net/dev || grep ':' /proc/net/dev | grep -Evq '^[[:space:]]*lo:'; then
  echo 'Run this probe in an isolated network namespace with loopback only.' >&2
  exit 1
fi
work=$(mktemp -d)
pid=""
header=$(<header)
stage="configuration"
cleanup() {
  local status=$?
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  # Broker and SDK exceptions may contain request data. Never replay raw logs in CI.
  if grep -Fq -e "${header:4}" -e 'sbl-local-' -e 'unissued-synthetic' "$work"/*.log; then
    echo "Identity material detected in $stage logs; output withheld." >&2
    status=1
  elif (( status != 0 )); then
    echo "Identity probe failed during $stage (exit $status); output withheld." >&2
  fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
if env -i PATH="$PATH" HOME="$work" SERVICEBUSLITE_IDENTITY_PORT=5672 \
  SERVICEBUSLITE_TLS_CERT_PATH="$PWD/server.crt" SERVICEBUSLITE_TLS_KEY_PATH="$PWD/server.key" \
  SERVICEBUSLITE_IDENTITY_HEADER="$header" \
  timeout 10s dotnet broker/ServiceBusLite.Native.dll >"$work/collision.log" 2>&1; then
  echo 'Identity listener accepted a port collision.' >&2
  exit 1
fi
grep -q 'SERVICEBUSLITE_IDENTITY_PORT must differ' "$work/collision.log"
stage="broker startup"
env -i PATH="$PATH" HOME="$work" \
  SERVICEBUSLITE_AMQP_PORT=15671 SERVICEBUSLITE_ADMIN_PORT=15301 \
  SERVICEBUSLITE_TLS_CERT_PATH="$PWD/server.crt" SERVICEBUSLITE_TLS_KEY_PATH="$PWD/server.key" \
  SERVICEBUSLITE_IDENTITY_PORT=15303 SERVICEBUSLITE_IDENTITY_HEADER="$header" \
  SERVICEBUSLITE_UI_ENABLED=false \
  dotnet broker/ServiceBusLite.Native.dll >"$work/broker.log" 2>&1 &
pid=$!
deadline=$((SECONDS + 20))
until grep -q '^AMQP ready on 127.0.0.1:15671' "$work/broker.log"; do
  if ! kill -0 "$pid" 2>/dev/null || (( SECONDS >= deadline )); then
    exit 1
  fi
  sleep 0.1
done
for mode in managed default invalid invalid-receive sas wrong-header untrusted wrong-name; do
  stage="$mode"
  mkdir "$work/$mode"
  trust=(SSL_CERT_FILE="$PWD/server.crt")
  if [[ "$mode" == untrusted ]]; then
    trust=()
  fi
  client_header="$header"
  if [[ "$mode" == wrong-header ]]; then
    client_header="bad-${header:4}"
  fi
  env -i PATH="$PATH" HOME="$work/$mode" "${trust[@]}" \
    IDENTITY_ENDPOINT=http://127.0.0.1:15303/identity IDENTITY_HEADER="$client_header" \
    AZURE_TOKEN_CREDENTIALS=ManagedIdentityCredential \
    timeout 45s dotnet client/IdentityProbe.dll "$mode" >"$work/$mode.log" 2>&1
  echo "Identity probe: $mode passed"
done
