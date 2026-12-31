#!/usr/bin/env bash
set -Eeuo pipefail

run_settings=(RunConfiguration.TreatNoTestsAsError=true)
max_threads=${SBL_XUNIT_MAX_THREADS-2}
if [[ -n "$max_threads" ]]; then
  run_settings+=("xUnit.MaxParallelThreads=$max_threads")
fi

msbuild_args=()
has_maxcpu=0
for arg in "$@"; do
  if [[ "$arg" == -m:* || "$arg" == -maxCpuCount* || "$arg" == --maxcpucount* ]]; then
    has_maxcpu=1
    break
  fi
done
if (( !has_maxcpu )); then
  msbuild_args+=(-m:2)
fi

# Retain test names and totals, excluding assertion arguments, user data and dumps.
dotnet test "${msbuild_args[@]}" "$@" --no-build -c Release --blame-hang-timeout 180s --blame-hang-dump-type none \
  -- "${run_settings[@]}" 2>&1 |
  sed -nE '/^(Passed!|Failed!|Skipped!) +-/p; s/^ +Failed ([A-Za-z0-9_.]+).*/Failed \1/p' || {
    status=$?
    echo "::error title=.NET tests failed::Run dotnet test -c Release locally for the full diagnostics."
    exit "$status"
  }
