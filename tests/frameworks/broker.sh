#!/usr/bin/env bash
# Source from a bash script with set -Eeuo pipefail.

fail() {
    echo "${sbl_suite:-Framework integration}: $*" >&2
    exit 1
}

stop_broker() {
    if [[ -n "${broker_pid:-}" ]]; then
        if kill -0 "$broker_pid" 2>/dev/null; then
            kill -TERM "$broker_pid" 2>/dev/null || true
            local deadline=$((SECONDS + 10))
            while kill -0 "$broker_pid" 2>/dev/null && ((SECONDS < deadline)); do
                sleep 0.1
            done
            if kill -0 "$broker_pid" 2>/dev/null; then
                echo "$sbl_suite: broker did not stop; killing owned process $broker_pid." >&2
                kill -KILL "$broker_pid" 2>/dev/null || true
            fi
        fi
        wait "$broker_pid" 2>/dev/null || true
        broker_pid=""
    fi
}

sbl_cleanup() {
    stop_broker
    if [[ -n "${work:-}" && -d "$work" ]]; then
        rm -rf -- "$work"
    fi
}

sbl_require_free_port() {
    if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then
        fail "port $1 is already in use; refusing to reuse an existing broker."
    fi
}

sbl_init() {
    sbl_suite=$1
    amqp_port=$2
    admin_port=$3
    [[ "$sbl_suite" =~ ^[A-Za-z0-9_-]+$ ]] || fail "invalid suite name."
    local port
    for port in "$amqp_port" "$admin_port"; do
        if [[ ! "$port" =~ ^[1-9][0-9]{0,4}$ ]] || ((10#$port > 65535)); then
            fail "invalid port: $port."
        fi
    done
    [[ "$amqp_port" != "$admin_port" ]] || fail "AMQP and admin ports must differ."
    root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
    work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-$sbl_suite.XXXXXX")
    broker_pid=""
    trap sbl_cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    cd "$root" || fail "cannot enter repository root."
    sbl_require_free_port "$amqp_port"
    sbl_require_free_port "$admin_port"
    # Parallel suites must not write to the same bin/obj directories.
    dotnet build src/ServiceBusLite.Native/ServiceBusLite.Native.csproj \
        -c Release --nologo -warnaserror --disable-build-servers --verbosity quiet \
        --artifacts-path "$work/build" -o "$work/broker"
    broker_dll="$work/broker/ServiceBusLite.Native.dll"
    [[ -f "$broker_dll" ]] || fail "missing built broker at $broker_dll."
}

start_broker() {
    local database=$1 label=$2 scheme=http
    shift 2
    [[ -z "${broker_pid:-}" ]] || fail "a broker is already owned by this suite."
    [[ "$label" =~ ^[A-Za-z0-9_-]+$ ]] || fail "invalid broker label."
    sbl_require_free_port "$amqp_port"
    sbl_require_free_port "$admin_port"
    local -a trust=()
    if [[ "$label" == https ]]; then
        scheme=https
        trust=(--cacert "$work/admin.crt")
    fi
    # Do not inherit a developer's container bind, storage or security settings.
    local key
    local -a settings=()
    for key in "${!SERVICEBUSLITE_@}"; do
        settings+=(-u "$key")
    done
    if [[ -n "$database" ]]; then
        settings+=(SERVICEBUSLITE_METADATA_PATH="$database")
    fi
    env "${settings[@]}" "$@" SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
        SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
        SERVICEBUSLITE_UI_ENABLED=false \
        dotnet "$broker_dll" >"$work/broker-$label.log" 2>&1 &
    broker_pid=$!
    local deadline=$((SECONDS + 30))
    while ((SECONDS < deadline)); do
        if ! kill -0 "$broker_pid" 2>/dev/null; then
            echo "$sbl_suite: broker exited before readiness ($label)." >&2
            cat "$work/broker-$label.log" >&2 || true
            exit 1
        fi
        if curl --noproxy '*' --silent --fail "${trust[@]}" --max-time 1 "$scheme://127.0.0.1:$admin_port/health" 2>/dev/null | grep -q '"ready":true' &&
            (exec 3<>"/dev/tcp/127.0.0.1/$amqp_port") 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    echo "$sbl_suite: timed out waiting for broker readiness ($label)." >&2
    cat "$work/broker-$label.log" >&2 || true
    exit 1
}
