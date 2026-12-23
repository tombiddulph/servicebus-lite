#!/usr/bin/env bash
# Generate or verify the synthetic legacy AMQP wire corpus.
# Usage: tests/native-baseline/corpus/run.sh [write|check]
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
mode=${1:-check}
if [[ $# -gt 1 || ( "$mode" != "write" && "$mode" != "check" ) ]]; then
  echo "usage: tests/native-baseline/corpus/run.sh [write|check]" >&2
  exit 2
fi

cd "$root"
exec dotnet run --file tests/native-baseline/corpus/LegacyCorpus.cs -- \
  "$mode" tests/native-baseline/corpus/legacy-corpus.json
