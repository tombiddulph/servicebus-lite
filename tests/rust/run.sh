#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-rust.XXXXXXXX")
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

broker=${SERVICEBUSLITE_BROKER:-}
if [[ -n "$broker" ]]; then
  if [[ "$broker" != /* ]]; then
    echo "SERVICEBUSLITE_BROKER must be an absolute path: $broker" >&2
    exit 2
  fi
  if [[ ! -x "$broker" ]]; then
    echo "SERVICEBUSLITE_BROKER is not executable: $broker" >&2
    exit 2
  fi
  broker_command=("$broker")
else
  dotnet build src/ServiceBusLite.Native -c Release --nologo -warnaserror
  broker_command=(dotnet src/ServiceBusLite.Native/bin/Release/net11.0/ServiceBusLite.Native.dll)
fi
target=${CARGO_TARGET_DIR:-tests/rust/target}
cargo build --locked --target-dir "$target" --manifest-path tests/rust/Cargo.toml

# The pinned SDK always opens AMQPS on 5671. Use a fresh trust root for this run.
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -sha256 \
  -subj '/CN=127.0.0.1' -addext 'subjectAltName=IP:127.0.0.1' \
  -keyout "$work/server.key" -out "$work/server.crt" 2>"$work/openssl.log" || {
    cat "$work/openssl.log" >&2
    exit 1
  }

if [[ -n "${DOTNET_ROOT:-}" ]]; then
  dotnet_root="$DOTNET_ROOT"
else
  dotnet_path=$(command -v dotnet) || {
    echo "dotnet is required to locate the .NET runtime" >&2
    exit 2
  }
  dotnet_root=$(dirname "$(readlink -f "$dotnet_path")")
fi

# Ignore ambient broker configuration, especially storage and container binds.
env -i PATH="$PATH" HOME="$HOME" DOTNET_ROOT="$dotnet_root" \
  SERVICEBUSLITE_AMQP_PORT=5671 SERVICEBUSLITE_ADMIN_PORT=15302 \
  SERVICEBUSLITE_UI_ENABLED=false \
  SERVICEBUSLITE_TLS_CERT_PATH="$work/server.crt" \
  SERVICEBUSLITE_TLS_KEY_PATH="$work/server.key" \
  "${broker_command[@]}" >"$work/broker.log" 2>&1 &
pid=$!
deadline=$((SECONDS + 20))
until grep -q '^AMQP ready on 127.0.0.1:5671' "$work/broker.log"; do
  if ! kill -0 "$pid" 2>/dev/null || (( SECONDS >= deadline )); then
    cat "$work/broker.log" >&2
    exit 1
  fi
  sleep 0.1
done

SSL_CERT_FILE="$work/server.crt" SSL_CERT_DIR="$work" \
  timeout 60s "$target/debug/servicebus-lite-rust-probe"
