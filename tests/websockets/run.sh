#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
work=$(mktemp -d)
pid=
cleanup() {
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        wait "$pid" || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT
port=${SERVICEBUSLITE_ADMIN_PORT:-15443}
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
    -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
    -keyout "$work/key" -out "$work/cert" 2>/dev/null
cat "$work/cert" "$work/key" > "$work/server.pem"
SERVICEBUSLITE_ADMIN_PORT="$port" SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true \
    SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work/server.pem" SERVICEBUSLITE_AMQP_PORT="${SERVICEBUSLITE_AMQP_PORT:-15692}" \
    "${1:?broker executable required}" >"$work/broker.log" 2>&1 &
pid=$!
for _ in {1..100}; do
    kill -0 "$pid" 2>/dev/null || { cat "$work/broker.log" >&2; exit 1; }
    if curl -fs --cacert "$work/cert" "https://127.0.0.1:$port/health" >/dev/null; then
        shift
        if (( $# )); then
            export NODE_EXTRA_CA_CERTS="$work/cert" SSL_CERT_FILE="$work/cert"
            "$@" "$port" "$work/cert"
        else
            dotnet build tests/websockets/WebSocketsProbe.csproj -c Release
            SSL_CERT_FILE="$work/cert" dotnet run --no-build -c Release \
                --project tests/websockets/WebSocketsProbe.csproj -- "$port" "$work/cert"
        fi
        exit 0
    fi
    sleep 0.1
done
echo "WebSocket broker failed readiness" >&2
exit 1
