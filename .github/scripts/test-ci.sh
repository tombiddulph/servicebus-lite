#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."

# Keep the xUnit collection isolation rules inside each test host. The slow
# timer-based collections can wait concurrently in separate processes.
results=$(mktemp -d "$RUNNER_TEMP/dotnet-results.XXXXXXXX")
identity_work=$(mktemp -d "$RUNNER_TEMP/sbl-identity.XXXXXXXX")
trap 'rm -rf "$results" "$identity_work"; rm -f "${remaining_solution:-}"' EXIT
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
packaged_mcp=ServiceBusLite.Mcp.Tests.PackagedMcpToolTests

suite() {
  local group=$1
  shift
  if ! bash .github/scripts/test-dotnet.sh "$@" --results-directory "$results/$group" --logger trx; then
    echo "::error::Suite $group failed"
    return 1
  fi
}

status=0
# Run the entire fast broker project alone before starting concurrent workloads.
SBL_XUNIT_MAX_THREADS=4 suite broker tests/ServiceBusLite.Tests || status=1
# Package/install and standalone broker startup need an uncontended runner.
suite packaged "$conformance" --filter "FullyQualifiedName~$packaged" || status=1
suite packaged-mcp tests/ServiceBusLite.Mcp.Tests --filter "FullyQualifiedName~$packaged_mcp" || status=1
# Session expiry tests also rely on timely scheduling.
suite sessions "$conformance" --filter "FullyQualifiedName~$sessions" || status=1

# Publish and stage the identity probe before starting concurrent test hosts
# so dotnet publish never contends with dotnet test on shared project outputs.
identity_staged=0
if bash tests/identity/run.sh stage "$identity_work" --no-build; then
  identity_staged=1
else
  echo "::error::Suite identity (stage) failed"
  status=1
fi

SBL_XUNIT_MAX_THREADS=2 suite differential "$conformance" --filter "FullyQualifiedName~$differential" &
diff_pid=$!
identity_pid=""
if (( identity_staged )); then
  bash tests/identity/run.sh docker --staged "$identity_work" &
  identity_pid=$!
fi

# The complement includes new projects and test classes by default.
# Management, Explorer, and conformance tests use isolated local management instances.
# Cap MSBuild concurrency to 2 test hosts alongside the background differential host.
SBL_XUNIT_MAX_THREADS=2 suite remaining "$remaining_solution" -m:2 \
  --filter "FullyQualifiedName!~$differential&FullyQualifiedName!~$sessions&FullyQualifiedName!~$packaged&FullyQualifiedName!~$packaged_mcp" || status=1
wait "$diff_pid" || status=1
if [[ -n "$identity_pid" ]]; then
  if ! wait "$identity_pid"; then
    echo "::error::Suite identity failed"
    status=1
  fi
fi
python3 .github/scripts/test_report.py "$results" > "$RUNNER_TEMP/test-report.md"
cat "$RUNNER_TEMP/test-report.md" >> "$GITHUB_STEP_SUMMARY"
exit "$status"
