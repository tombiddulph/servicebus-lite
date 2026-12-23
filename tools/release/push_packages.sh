#!/usr/bin/env bash
# Run after promotion.py verify, once per approved package registry.
set -euo pipefail
cd "${RUNNER_TEMP:?}"
: "${KEY:?}" "${VERSION:?}"

case "${1:?}" in
  nuget)
    source=https://api.nuget.org/v3/index.json
    ;;
  github-packages)
    source=github
    export NuGetPackageSourceCredentials_github="Username=${GITHUB_ACTOR:?};Password=${KEY}"
    echo '<configuration><packageSources><clear/><add key="github" value="https://nuget.pkg.github.com/tombiddulph/index.json"/></packageSources></configuration>' > NuGet.Config
    ;;
  *)
    echo 'Unknown package registry' >&2
    exit 1
    ;;
esac

for package in ServiceBusLite ServiceBusLite.Aspire.Hosting ServiceBusLite.Testing; do
  echo "Publishing $package $VERSION to $1"
  dotnet nuget push "assets/$package.$VERSION.nupkg" --source "$source" --api-key "$KEY" --no-symbols
done
