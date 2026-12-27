#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."

# Keep the xUnit collection isolation rules inside each test host. The slow
# timer-based collections can wait concurrently in separate processes.
results=$(mktemp -d "$RUNNER_TEMP/dotnet-results.XXXXXXXX")
trap 'rm -rf "$results"' EXIT
conformance=tests/ServiceBusLite.Conformance
differential=ServiceBusLite.Conformance.Differential.
sessions=ServiceBusLite.Conformance.Session
packaged=ServiceBusLite.Conformance.PackagedToolTests

suite() {
  local group=$1
  shift
  bash .github/scripts/test-dotnet.sh "$@" --results-directory "$results/$group" --logger trx
}

status=0
# Package/install and standalone broker startup need an uncontended runner.
suite packaged "$conformance" --filter "FullyQualifiedName~$packaged" || status=1

suite differential "$conformance" --filter "FullyQualifiedName~$differential" &
diff_pid=$!
suite sessions "$conformance" --filter "FullyQualifiedName~$sessions" &
sessions_pid=$!
bash tests/identity/run.sh docker --no-build &
identity_pid=$!

# The complement includes new projects and test classes by default.
# Management, Explorer, and conformance tests use isolated local management instances.
suite remaining --filter "FullyQualifiedName!~$differential&FullyQualifiedName!~$sessions&FullyQualifiedName!~$packaged" || status=1
wait "$diff_pid" || status=1
wait "$sessions_pid" || status=1
wait "$identity_pid" || status=1
python3 .github/scripts/test_report.py "$results" > "$RUNNER_TEMP/test-report.md"
cat "$RUNNER_TEMP/test-report.md" >> "$GITHUB_STEP_SUMMARY"
exit "$status"
