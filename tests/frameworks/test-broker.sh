#!/usr/bin/env bash
set -Eeuo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
test_work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-lifecycle-test.XXXXXX")
listener=""
cleanup_test() {
    if [[ -n "$listener" ]]; then
        kill "$listener" 2>/dev/null || true
        wait "$listener" 2>/dev/null || true
    fi
    rm -rf -- "$test_work"
}
trap cleanup_test EXIT

export TMPDIR="$test_work"
export SBL_HELPER="$root/tests/frameworks/broker.sh"
port=${SERVICEBUSLITE_LIFECYCLE_TEST_PORT:-25671}
if [[ ! "$port" =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65532)); then
    echo "Expected a first port between 1 and 65532." >&2
    exit 2
fi
admin=$((port + 1))
port2=$((port + 2))
admin2=$((port + 3))

# A separate process owns the occupied port; the helper must not touch it.
python3 -m http.server "$port" --bind 127.0.0.1 --directory "$test_work" >"$test_work/listener.log" 2>&1 &
listener=$!
for _ in {1..100}; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then break; fi
    sleep 0.05
done
if bash -c 'set -Eeuo pipefail; source "$SBL_HELPER"; sbl_init occupied "$1" "$2"' _ "$port" "$admin" >"$test_work/occupied.log" 2>&1; then
    echo "occupied port unexpectedly succeeded" >&2
    exit 1
fi
grep -q "port $port is already in use" "$test_work/occupied.log"
kill -0 "$listener"
kill "$listener"
wait "$listener" 2>/dev/null || true
listener=""

# Startup error emits broker diagnostics and leaves no broker or temporary directory.
if bash -c 'set -Eeuo pipefail; source "$SBL_HELPER"; sbl_init failure "$1" "$2"; start_broker "$work/missing/db.sqlite" failure' _ "$port" "$admin" >"$test_work/failure.log" 2>&1; then
    echo "failed startup unexpectedly succeeded" >&2
    exit 1
fi
grep -q "broker exited before readiness" "$test_work/failure.log"
if compgen -G "$test_work/sbl-failure.*" >/dev/null; then
    echo "failure leaked temporary data" >&2
    exit 1
fi

# A broken inherited setting must not affect either isolated broker.
export SERVICEBUSLITE_ADMIN_HTTPS_PEM="$test_work/does-not-exist.pem"
# Run both brokers simultaneously; a marker verifies their data directories differ.
run_instance() {
    bash -c '
        set -Eeuo pipefail
        source "$SBL_HELPER"
        sbl_init "$1" "$2" "$3"
        printf "%s\n" "$work" > "$4"
        start_broker "$work/data.db" running
        touch "$5"
        for _ in {1..200}; do
            [[ -f "$6" ]] && break
            sleep 0.05
        done
        [[ -f "$6" ]]
        kill -0 "$broker_pid"
        stop_broker
    ' _ "$1" "$2" "$3" "$test_work/$1.path" "$test_work/$1.ready" "$test_work/$4.ready"
}
run_instance one "$port" "$admin" two &
first=$!
run_instance two "$port2" "$admin2" one &
second=$!
result=0
wait "$first" || result=1
wait "$second" || result=1
((result == 0)) || exit 1
first_work=$(<"$test_work/one.path")
second_work=$(<"$test_work/two.path")
[[ "$first_work" != "$second_work" && ! -e "$first_work" && ! -e "$second_work" ]]
echo "Broker lifecycle isolation, failure and cleanup: OK"
