#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"
sbl_init masstransit "${SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT:-15671}" "${SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT:-15301}"
dotnet build samples/MassTransit/MassTransitOrders.csproj \
    -c Release --nologo -warnaserror --disable-build-servers --verbosity quiet \
    --artifacts-path "$work/build" -o "$work/sample"
start_broker "$work/orders.db" orders
export SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT="$amqp_port" SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT="$admin_port"
sample="$work/sample/MassTransitOrders.dll"
check_invalid_ports() {
    local status=0
    env SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT="$1" SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT="$2" \
        timeout --kill-after=5s 10s dotnet "$sample" >/dev/null 2>&1 || status=$?
    [[ "$status" == 2 ]] || fail "invalid ports were not rejected (exit $status)."
}
check_invalid_ports 0 15301
check_invalid_ports 65536 15301
check_invalid_ports 15671 invalid
check_invalid_ports 15671 15671
timeout --kill-after=5s 75s dotnet "$sample"
timeout --kill-after=5s 75s dotnet "$sample"
stop_broker
echo 'MassTransit hosted orders: OK (including application restart)'
