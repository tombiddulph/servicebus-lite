#!/usr/bin/env bash
set -Eeuo pipefail

# From the repository root, with Docker and the UI tests' Chromium installed.
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-artifacts-XXXXXXXX")
work=$(cd "$work" && pwd -P)
if command -v cygpath >/dev/null; then work=$(cygpath -m "$work"); fi
name=${work##*/}
image=
container=
cleanup() {
    local status=$?
    if [[ -n $container ]]; then docker rm -f "$container" >/dev/null || status=1; fi
    if [[ -n $image ]]; then docker image rm "$image" >/dev/null || status=1; fi
    cd "$work"
    if [[ -d tool-false ]] && ! command -v cygpath >/dev/null; then
        chmod -R u+w published tool-true tool-false
    fi
    cd ..
    # On Windows the test host can briefly retain handles after process exit.
    rm -rf "$work" 2>/dev/null || { sleep 1; rm -rf "$work"; }
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

project=src/ServiceBusLite
export DOTNET_NOLOGO=1 TMP="$work" TEMP="$work" TMPDIR="$work"
version=$(dotnet msbuild "$project/ServiceBusLite.csproj" -getProperty:PackageVersion | tr -d '\r')
hosting=$(dotnet msbuild src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj -getProperty:PackageVersion | tr -d '\r')
if [[ -z $version || $version != "$hosting" ]]; then
    echo "Artifact version mismatch: tool '$version', Aspire '$hosting'." >&2
    exit 1
fi
build=(-c Release -p:TreatWarningsAsErrors=true --disable-build-servers --artifacts-path "$work/build")
dotnet build tests/artifacts/smoke.cs "${build[@]}" -o "$work/probe"
dotnet publish "$project" "${build[@]}" -o "$work/published"
dotnet pack "$project" "${build[@]}" --no-restore -o "$work/feed"
if [[ ! -f "$work/feed/ServiceBusLite.$version.nupkg" ]]; then
    echo "Artifact version mismatch: missing ServiceBusLite tool version $version." >&2
    exit 1
fi
cp global.json "$work"
(cd src/ServiceBusLite.Explorer/wwwroot && printf '%s\n' *.css *.js) > "$work/assets"
image="${name,,}:$version"
docker build -q -t "$image" .
label=$(docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}}' "$image" | tr -d '\r')
if [[ $label != "$version" ]]; then
    echo "Artifact version mismatch: image '$label', tool '$version'." >&2
    exit 1
fi
platform=$(docker image inspect -f '{{.Os}}/{{.Architecture}}' "$image" | tr -d '\r')

cd "$work"
export DOTNET_CLI_HOME="$work" DOTNET_GENERATE_ASPNET_CERTIFICATE=false DOTNET_CLI_TELEMETRY_OPTOUT=1
for mode in true false; do
    NUGET_PACKAGES="$work/packages-$mode" dotnet tool install ServiceBusLite --version "$version" \
        --source "$work/feed" --tool-path "$work/tool-$mode"
done
if ! command -v cygpath >/dev/null; then
    chmod -R a-w published tool-*
    test ! -w published && test ! -w tool-true || { echo "Run as a non-root user." >&2; exit 1; }
fi
for mode in true false; do
    container=$(MSYS_NO_PATHCONV=1 docker create --pull=never --name "$name" --read-only \
        --tmpfs /tmp --tmpfs /data:mode=1777 -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db \
        -e SERVICEBUSLITE_CONTAINER_BIND=true -e SERVICEBUSLITE_UI_ENABLED="$mode" \
        -p 127.0.0.1::5672 -p 127.0.0.1::5300 "$image" | tr -d '\r')
    docker start "$container"
    docker exec "$container" sh -ec 'test "$(id -u)" != 0 && test ! -w /app'
    http=$(docker port "$container" 5300 | tr -d '\r')
    amqp=$(docker port "$container" 5672 | tr -d '\r')
    dotnet probe/smoke.dll "$mode" "$http" "$amqp" "$version"
    docker exec "$container" sh -ec 'test -s /data/broker.db'
    docker rm -f "$container"
    container=
done

echo "Artifact manifest: ServiceBusLite $version (published executable, installed tool, OCI $platform); SDK $(dotnet --version) for build/install, .NET and ASP.NET Core 11 shared runtimes for host execution."
echo 'Artifact smoke: OK'
