#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-embedded.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$root"
# A unique prerelease ensures NuGet cannot reuse a previous local build.
version="0.1.0-test.${RANDOM}${RANDOM}"
dotnet pack src/ServiceBusLite.Testing -o "$work/feed" -p:PackageVersion="$version"
dotnet new console -f net11.0 -o "$work/consumer" --no-restore
dotnet add "$work/consumer" package ServiceBusLite.Testing --version "$version" --no-restore
awk '/^```csharp$/ { show=1; next } /^```$/ { show=0 } show' docs/testing.md > "$work/consumer/Program.cs"
dotnet restore "$work/consumer" --source "$work/feed" --source https://api.nuget.org/v3/index.json
dotnet run --project "$work/consumer" --no-restore
