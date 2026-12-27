#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."

# Keep the xUnit collection isolation rules inside each test host. The slow
# timer-based collections can wait concurrently in separate processes.
results=$(mktemp -d "$RUNNER_TEMP/dotnet-results.XXXXXXXX")
trap 'rm -rf "$results"; rm -f "${remaining_solution:-}"' EXIT
remaining_solution=$(mktemp "$PWD/.ci-remaining.XXXXXXXX.slnx")
python3 - "$remaining_solution" <<'PY'
from pathlib import Path
import sys

solution = Path("ServiceBusLite.slnx").read_text()
project = '    <Project Path="tests/ServiceBusLite.Tests/ServiceBusLite.Tests.csproj" />\n'
if solution.count(project) != 1:
    raise SystemExit("Expected exactly one broker test project in the solution")
Path(sys.argv[1]).write_text(solution.replace(project, ""))
PY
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
# Run the entire fast broker project alone before starting concurrent workloads.
suite broker tests/ServiceBusLite.Tests || status=1
# Package/install and standalone broker startup need an uncontended runner.
suite packaged "$conformance" --filter "FullyQualifiedName~$packaged" || status=1
# Session expiry tests also rely on timely scheduling.
suite sessions "$conformance" --filter "FullyQualifiedName~$sessions" || status=1

suite differential "$conformance" --filter "FullyQualifiedName~$differential" &
diff_pid=$!
bash tests/identity/run.sh docker --no-build &
identity_pid=$!

# The complement includes new projects and test classes by default.
# Management, Explorer, and conformance tests use isolated local management instances.
suite remaining "$remaining_solution" --filter "FullyQualifiedName!~$differential&FullyQualifiedName!~$sessions&FullyQualifiedName!~$packaged" || status=1
wait "$diff_pid" || status=1
wait "$identity_pid" || status=1
python3 .github/scripts/test_report.py "$results" > "$RUNNER_TEMP/test-report.md"
cat "$RUNNER_TEMP/test-report.md" >> "$GITHUB_STEP_SUMMARY"
exit "$status"
