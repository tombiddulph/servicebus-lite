#!/usr/bin/env bash
set -Eeuo pipefail

# shellcheck source=../frameworks/broker.sh
source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"

pick_free_port() {
    local preferred=$1 avoid=${2:-}
    if [[ "$preferred" != "$avoid" ]] && ! (exec 3<>"/dev/tcp/127.0.0.1/$preferred") 2>/dev/null; then
        echo "$preferred"
        return 0
    fi
    if command -v python3 >/dev/null 2>&1; then
        python3 - "$avoid" <<'PY'
import socket, sys
avoid = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1] else -1
for _ in range(32):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        if port != avoid:
            print(port)
            sys.exit(0)
sys.exit(1)
PY
        return $?
    fi
    local candidate
    for _ in {1..64}; do
        candidate=$((20000 + RANDOM % 40000))
        if [[ "$candidate" != "$avoid" ]] && ! (exec 3<>"/dev/tcp/127.0.0.1/$candidate") 2>/dev/null; then
            echo "$candidate"
            return 0
        fi
    done
    echo "$preferred"
}

if [[ "${SERVICEBUSLITE_WOLVERINE_DEFAULTS:-false}" != true ]] \
    && [[ -z "${SERVICEBUSLITE_WOLVERINE_AMQP_PORT+x}" ]] \
    && [[ -z "${SERVICEBUSLITE_WOLVERINE_ADMIN_PORT+x}" ]]; then
    selected_amqp_port=$(pick_free_port 17671)
    selected_admin_port=$(pick_free_port 17301 "$selected_amqp_port")
else
    selected_amqp_port="${SERVICEBUSLITE_WOLVERINE_AMQP_PORT:-17671}"
    selected_admin_port="${SERVICEBUSLITE_WOLVERINE_ADMIN_PORT:-17301}"
fi

sbl_init wolverine "$selected_amqp_port" "$selected_admin_port"
dotnet build samples/Wolverine/WolverineSample.csproj \
    -c Release --nologo -warnaserror --disable-build-servers --verbosity quiet \
    --artifacts-path "$work/build" -o "$work/sample"
sample="$work/sample/WolverineSample.dll"

run_sample() {
    local mode=$1 id=$2
    if [[ "${SERVICEBUSLITE_WOLVERINE_DEFAULTS:-false}" == true ]]; then
        [[ "$amqp_port" == 5672 && "$admin_port" == 5300 ]] || fail "default mode requires ports 5672 and 5300."
        env -u SBL_AMQP_PORT -u SBL_ADMIN_PORT timeout --kill-after=5s 120s dotnet "$sample" "$mode" "$id"
    else
        SBL_AMQP_PORT="$amqp_port" SBL_ADMIN_PORT="$admin_port" timeout --kill-after=5s 120s dotnet "$sample" "$mode" "$id"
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
