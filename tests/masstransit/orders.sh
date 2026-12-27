#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"
sbl_init masstransit "${SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT:-15671}" "${SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT:-15301}"
dotnet build samples/MassTransit/MassTransitOrders.csproj -c Release --nologo -warnaserror --disable-build-servers
start_broker "$work/orders.db" orders
export SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT="$amqp_port" SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT="$admin_port"
dotnet "$root/samples/MassTransit/bin/Release/net11.0/MassTransitOrders.dll"
dotnet "$root/samples/MassTransit/bin/Release/net11.0/MassTransitOrders.dll"
stop_broker
echo 'MassTransit hosted orders: OK (including application restart)'
