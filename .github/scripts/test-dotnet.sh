#!/usr/bin/env bash
set -Eeuo pipefail

# Retain test names and totals, excluding assertion arguments, user data and dumps.
dotnet test "$@" --no-build -c Release --blame-hang-timeout 180s --blame-hang-dump-type none \
  -- RunConfiguration.TreatNoTestsAsError=true 2>&1 |
  sed -nE '/^(Passed!|Failed!|Skipped!) +-/p; s/^ +Failed ([A-Za-z0-9_.]+).*/Failed \1/p' || {
    status=$?
    echo "::error title=.NET tests failed::Run dotnet test -c Release locally for the full diagnostics."
    exit "$status"
  }
