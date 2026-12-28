#!/usr/bin/env bash
# Run after promotion.py verify, once per approved package registry.
set -euo pipefail
case "${BASH_SOURCE[0]}" in
  */*) script_dir=$(CDPATH='' cd -- "${BASH_SOURCE[0]%/*}/." && pwd) ;;
  *) script_dir=$PWD ;;
esac
cd "${RUNNER_TEMP:?}"
: "${KEY:?}" "${VERSION:?}"

if (($# != 1)); then
  echo 'Usage: push_packages.sh <nuget|github-packages>' >&2
  exit 1
fi

registry=${1:?}
case "$registry" in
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

packages=(ServiceBusLite ServiceBusLite.Aspire.Hosting ServiceBusLite.Testing ServiceBusLite.Mcp ServiceBusLite.Testcontainers)
case "${RECOVERY:-false}" in
  false)
    to_push=("${packages[@]}")
    ;;
  true)
    plan=$(python3 "$script_dir/package_recovery.py" -- "$registry" "$VERSION" assets)
    i=0
    to_push=()
    while IFS= read -r line; do
      if ((i >= ${#packages[@]})); then
        echo 'Unexpected package recovery plan' >&2
        exit 1
      fi
      package=${packages[$i]}
      case "$line" in
        "push $package")
          to_push+=("$package")
          ;;
        "skip $package")
          echo "Skipping $package $VERSION on $registry (verified existing package)"
          ;;
        *)
          echo "Unexpected recovery decision for $package" >&2
          exit 1
          ;;
      esac
      i=$((i + 1))
    done <<<"$plan"
    if ((i != ${#packages[@]})); then
      echo 'Incomplete package recovery plan' >&2
      exit 1
    fi
    ;;
  *)
    echo 'Invalid RECOVERY setting (expected true or false)' >&2
    exit 1
    ;;
esac

for package in ${to_push[@]+"${to_push[@]}"}; do
  echo "Publishing $package $VERSION to $registry"
  dotnet nuget push "assets/$package.$VERSION.nupkg" --source "$source" --api-key "$KEY" --no-symbols
done
