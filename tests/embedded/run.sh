#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-embedded.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$root"
if (( $# == 0 )); then
  feed="$work/feed"
  version="0.1.0-test.${RANDOM}${RANDOM}"
  dotnet pack src/ServiceBusLite.Testing -o "$feed" -p:PackageVersion="$version"
else
  feed=$1
  version=$2
fi
dotnet new console -f net11.0 -o "$work/consumer" --no-restore
dotnet add "$work/consumer" package ServiceBusLite.Testing --version "$version" --no-restore
awk '/^```csharp$/ { show=1; next } /^```$/ { show=0 } show' docs/testing.md > "$work/consumer/Program.cs"
export NUGET_PACKAGES="$work/packages"
dotnet restore "$work/consumer" --source "$feed" --source https://api.nuget.org/v3/index.json
# Check that NuGet selected the local bytes before running the example.
cmp "$feed/ServiceBusLite.Testing.$version.nupkg" \
  "$NUGET_PACKAGES/servicebuslite.testing/$version/servicebuslite.testing.$version.nupkg"
output=$(dotnet run --project "$work/consumer" --no-restore)
grep -Fxq hello <<< "$output"
echo "Embedded broker example passed."
