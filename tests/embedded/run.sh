#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-embedded.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$root"
if (($# == 0)); then
    feed="$work/feed"
    version="0.1.0-test.${RANDOM}${RANDOM}"
    dotnet pack src/ServiceBusLite.Testing -o "$feed" -p:PackageVersion="$version"
else
    feed=$1
    version=$2
fi
dotnet new console -f net11.0 -o "$work/consumer" --no-restore
dotnet add "$work/consumer" package ServiceBusLite.Testing --version "$version" --no-restore
# The snapshot example continues the quickstart. Routing and fault injection are standalone.
awk -v main="$work/consumer/Program.cs" -v fault="$work/fault.cs" -v routing="$work/routing.cs" '
  /^## / { section=$0 }
  /^```csharp$/ { show=1; next }
  /^```$/ { show=0 }
  show { print > (section == "## Fault injection" ? fault : section == "## Compare synthetic routing contracts" ? routing : main) }
' docs/testing.md
export NUGET_PACKAGES="$work/packages"
dotnet restore "$work/consumer" --source "$feed" --source https://api.nuget.org/v3/index.json
# Check that NuGet selected the local bytes before running the example.
cmp "$feed/ServiceBusLite.Testing.$version.nupkg" \
    "$NUGET_PACKAGES/servicebuslite.testing/$version/servicebuslite.testing.$version.nupkg"
# Keep the flow recording example's baseline in the disposable workspace.
cd "$work/consumer"
dotnet run --project "$work/consumer" --no-restore | tee "$work/output"
grep -Fxq hello "$work/output"
mv "$work/routing.cs" "$work/consumer/Program.cs"
touch "$work/consumer/Program.cs"
dotnet run --project "$work/consumer" --no-restore
mv "$work/fault.cs" "$work/consumer/Program.cs"
touch "$work/consumer/Program.cs"
dotnet run --project "$work/consumer" --no-restore
echo "Embedded broker example passed."
