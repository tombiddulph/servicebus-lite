#!/usr/bin/env bash
set -Eeuo pipefail

# shellcheck source=../frameworks/broker.sh
source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"
sbl_init wolverine "${SERVICEBUSLITE_WOLVERINE_AMQP_PORT:-17671}" "${SERVICEBUSLITE_WOLVERINE_ADMIN_PORT:-17301}"
dotnet build samples/Wolverine/WolverineSample.csproj \
    -c Release --nologo -warnaserror --disable-build-servers --verbosity quiet \
    --artifacts-path "$work/build" -o "$work/sample"
sample="$work/sample/WolverineSample.dll"

run_sample() {
    local mode=$1 id=$2
    if [[ "${SERVICEBUSLITE_WOLVERINE_DEFAULTS:-false}" == true ]]; then
        [[ "$amqp_port" == 5672 && "$admin_port" == 5300 ]] || fail "default mode requires ports 5672 and 5300."
        env -u SBL_AMQP_PORT -u SBL_ADMIN_PORT timeout --kill-after=5s 90s dotnet "$sample" "$mode" "$id"
    else
        SBL_AMQP_PORT="$amqp_port" SBL_ADMIN_PORT="$admin_port" timeout --kill-after=5s 90s dotnet "$sample" "$mode" "$id"
    fi
}

id="wolverine-$(date +%s)-$$-$RANDOM"
start_broker "$work/scenario.db" first
run_sample flow "$id-first"
run_sample flow "$id-second"
# The sender has no listeners. The final order remains in the queue while the broker is stopped.
run_sample send "$id-pending"
stop_broker
start_broker "$work/scenario.db" restart
run_sample receive "$id-pending"
stop_broker
echo "wolverine: OK"
