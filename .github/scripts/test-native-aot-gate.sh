#!/usr/bin/env bash
set -Eeuo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-native-negative.XXXXXX")
trap 'rm -rf "$work"' EXIT

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64|Linux-amd64) rid=linux-x64 ;;
  Linux-aarch64|Linux-arm64) rid=linux-arm64 ;;
  *) echo "Unsupported host for Native AOT negative test: $(uname -srm)" >&2; exit 1 ;;
esac

fixture="$repo_root/tests/architecture/fixtures/AotIncompatible/AotIncompatible.csproj"
log="$work/publish.log"
output="$work/publish"
[[ -f "$fixture" ]] || { echo "Missing negative fixture: $fixture" >&2; exit 1; }

set +e
bash "$repo_root/.github/scripts/native-aot.sh" publish \
  --project "$fixture" \
  --rid "$rid" \
  --output "$output" \
  >"$log" 2>&1
status=$?
set -e

if (( status == 0 )); then
  cat "$log"
  echo "Negative fixture unexpectedly passed strict Native AOT publish." >&2
  exit 1
fi

if ! grep -q 'IlcTreatWarningsAsErrors=true' "$log"; then
  cat "$log"
  echo "Strict publish settings were not recorded; cannot attribute failure to the strict gate." >&2
  exit 1
fi

diagnostics=$(grep -E '(^|[[:space:]])error IL(2026|3050):' "$log" || true)
if [[ "$diagnostics" != *"error IL2026:"* || "$diagnostics" != *"error IL3050:"* ]]; then
  cat "$log"
  echo "Negative fixture failed without actual IL2026/IL3050 trim or AOT diagnostics." >&2
  exit 1
fi

if grep -q '^Native AOT artifact:' "$log"; then
  cat "$log"
  echo "Negative fixture reached artifact validation instead of failing strict publish." >&2
  exit 1
fi

# Only print raw compiler diagnostics on failure: GitHub annotates them as errors.
echo "PASS: strict Native AOT publish rejected AotIncompatible with IL2026 and IL3050 as expected."
