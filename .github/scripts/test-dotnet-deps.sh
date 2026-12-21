#!/usr/bin/env bash
set -Eeuo pipefail

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
mkdir -p "$root/.github/scripts" "$root/src/New Project/obj" "$root/cache/nuget"
cp .github/scripts/{dotnet-deps,restore-dotnet}.sh "$root/.github/scripts/"
cd "$root"
export CI_CACHE_DIR="$root/cache"
dotnet() { echo "$*"; }
export -f dotnet

project='src/New Project/New.csproj'
echo '<Project />' > "$project"
bash .github/scripts/dotnet-deps.sh > cache/dotnet-deps.sha256

check_restore() {
  local result
  result=$(bash .github/scripts/restore-dotnet.sh "$project" | tail -1)
  [[ "$result" == "$1" ]] || { echo "Unexpected command: $result"; exit 1; }
}

printf '<Project />\r\n' > "$project"
touch 'src/New Project/obj/generated.props'
check_restore "restore --source $CI_CACHE_DIR/nuget $project"
echo '<PackageReference Include="Example" Version="1.0.0" />' >> "$project"
check_restore "restore $project"
echo '<Project />' > "$project"
for input in Directory.Packages.props Directory.Build.targets packages.lock.json NuGet.Config tests.csproj; do
  touch "$input"
  check_restore "restore $project"
  rm "$input"
done
echo "NuGet cache hit and invalidation checks passed."
