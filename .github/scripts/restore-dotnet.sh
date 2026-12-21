#!/usr/bin/env bash
set -Eeuo pipefail

cache=${CI_CACHE_DIR:-/opt/ci-cache}
deps_hash=$(bash .github/scripts/dotnet-deps.sh)
if [[ -d "$cache/nuget" && -f "$cache/dotnet-deps.sha256" && "$(<"$cache/dotnet-deps.sha256")" == "$deps_hash" ]]; then
  echo "NuGet cache hit: restoring from the runner image."
  dotnet restore --source "$cache/nuget" "$@"
else
  echo "NuGet cache absent or outdated: restoring from configured sources."
  dotnet restore "$@"
fi
