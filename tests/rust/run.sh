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

dotnet build src/ServiceBusLite -c Release --nologo -warnaserror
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

# Ignore ambient broker configuration, especially storage and container binds.
env -i PATH="$PATH" HOME="$HOME" \
  SERVICEBUSLITE_AMQP_PORT=5671 SERVICEBUSLITE_ADMIN_PORT=15302 \
  SERVICEBUSLITE_UI_ENABLED=false \
  SERVICEBUSLITE_TLS_CERT_PATH="$work/server.crt" \
  SERVICEBUSLITE_TLS_KEY_PATH="$work/server.key" \
  dotnet src/ServiceBusLite/bin/Release/net11.0/ServiceBusLite.dll >"$work/broker.log" 2>&1 &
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
