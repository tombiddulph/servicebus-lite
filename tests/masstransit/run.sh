#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"
sbl_init masstransit "${SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT:-15671}" "${SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT:-15301}"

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

dotnet build tests/masstransit/MassTransitProbe.csproj \
    -c Release --nologo -warnaserror --disable-build-servers --verbosity quiet \
    --artifacts-path "$work/build" -o "$work/probe"
probe_dll="$work/probe/MassTransitProbe.dll"
[[ -f "$probe_dll" ]] || fail "missing built probe at $probe_dll."

start_broker "" blockers
dotnet "$probe_dll" --mode blockers --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

start_broker "$work/scenario.db" scenario
dotnet "$probe_dll" --mode scenario --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

start_broker "$work/scenario.db" restart
dotnet "$probe_dll" --mode scenario --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

persistence_id="${work##*/}"
start_broker "$work/persistence.db" persistence-send
MASSTRANSIT_PERSISTENCE_ID="$persistence_id" dotnet "$probe_dll" --mode persistence-send --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker
start_broker "$work/persistence.db" persistence-receive
MASSTRANSIT_PERSISTENCE_ID="$persistence_id" dotnet "$probe_dll" --mode persistence-receive --amqp-port "$amqp_port" --admin-port "$admin_port"
stop_broker

if [[ "${SERVICEBUSLITE_MASSTRANSIT_HTTPS:-false}" == true ]]; then
    run_https_scenario
fi

echo "MassTransit integration: OK"
