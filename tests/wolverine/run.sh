#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../frameworks/broker.sh"
sbl_init wolverine "${SERVICEBUSLITE_WOLVERINE_AMQP_PORT:-17671}" "${SERVICEBUSLITE_WOLVERINE_ADMIN_PORT:-17301}"
dotnet build samples/Wolverine/WolverineSample.csproj -c Release --nologo -warnaserror --disable-build-servers >/dev/null
sample="$root/samples/Wolverine/bin/Release/net11.0/WolverineSample.dll"

run_sample() {
  local label=$1
  if [[ "${SERVICEBUSLITE_WOLVERINE_DEFAULTS:-false}" == true ]]; then
    [[ "$amqp_port" == 5672 && "$admin_port" == 5300 ]] || fail "default mode requires ports 5672 and 5300."
    env -u SBL_AMQP_PORT -u SBL_ADMIN_PORT dotnet "$sample" >"$work/sample-$label.log" 2>&1 || { cat "$work/sample-$label.log" >&2; fail "sample failed ($label)."; }
  else
    SBL_AMQP_PORT="$amqp_port" SBL_ADMIN_PORT="$admin_port" dotnet "$sample" >"$work/sample-$label.log" 2>&1 || { cat "$work/sample-$label.log" >&2; fail "sample failed ($label)."; }
  fi
  grep -Fq 'Started message listening at asb://queue/wolverine-orders' "$work/sample-$label.log" || fail "missing order listener ($label)."
  grep -Fq 'Started message listening at asb://topic/wolverine-order-events/billing' "$work/sample-$label.log" || fail "missing billing listener ($label)."
  grep -Fq 'Started message listening at asb://topic/wolverine-order-events/shipping' "$work/sample-$label.log" || fail "missing shipping listener ($label)."
  [[ $(grep -c '^ORDER HANDLED ' "$work/sample-$label.log") == 1 ]] || fail "expected one order ($label)."
  [[ $(grep -c '^EVENT HANDLED ' "$work/sample-$label.log") == 2 ]] || fail "expected two events ($label)."
  echo "wolverine: $label order and two event deliveries OK"
}

start_broker "$work/scenario.db" first
run_sample first
run_sample application-restart
stop_broker
start_broker "$work/scenario.db" broker-restart
run_sample broker-restart
stop_broker
echo "wolverine: OK"
