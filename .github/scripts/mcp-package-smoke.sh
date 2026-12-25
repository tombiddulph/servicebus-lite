#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."

if (( $# != 0 )); then
  echo "usage: bash .github/scripts/mcp-package-smoke.sh" >&2
  exit 2
fi

# Git Bash passes native executable arguments through MSYS path conversion, but
# paths in environment variables consumed by .NET tools/tests need explicit
# conversion between POSIX and Windows forms.
to_native_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$1"
  else
    printf '%s\n' "$1"
  fi
}

root="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
if command -v cygpath >/dev/null 2>&1; then
  root=$(cygpath -u "$root")
fi
work=$(mktemp -d "$root/sbl-mcp-package-smoke.XXXXXX")
cleanup() {
  rm -rf "$work" 2>/dev/null || true
}
trap cleanup EXIT

version=$(dotnet msbuild src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj -getProperty:PackageVersion)
version=${version%$'\r'}
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "Invalid MCP package version: $version" >&2
  exit 1
fi

feed="$work/feed"
mkdir -p "$feed"
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj \
  -c Release -warnaserror --disable-build-servers \
  --artifacts-path "$work/artifacts-broker" -o "$feed" \
  -p:DebugType=None -p:ContinuousIntegrationBuild=true
dotnet pack src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj \
  -c Release -warnaserror --disable-build-servers \
  --artifacts-path "$work/artifacts-mcp" -o "$feed" \
  -p:DebugType=None -p:ContinuousIntegrationBuild=true

broker_package="$feed/ServiceBusLite.$version.nupkg"
mcp_package="$feed/ServiceBusLite.Mcp.$version.nupkg"
test -f "$broker_package"
test -f "$mcp_package"

install_tool() {
  local package_id=$1 tool_path=$2
  env \
    DOTNET_CLI_HOME="$(to_native_path "$work/cli-home")" \
    DOTNET_GENERATE_ASPNET_CERTIFICATE=false \
    DOTNET_NOLOGO=1 \
    NUGET_PACKAGES="$(to_native_path "$work/packages")" \
    dotnet tool install "$package_id" --version "$version" --source "$feed" --tool-path "$tool_path"
}

install_tool ServiceBusLite "$work/broker"
install_tool ServiceBusLite.Mcp "$work/mcp"

broker="$work/broker/servicebus-lite"
mcp="$work/mcp/servicebus-lite-mcp"
if [[ -f "$broker.exe" ]]; then broker="$broker.exe"; fi
if [[ -f "$mcp.exe" ]]; then mcp="$mcp.exe"; fi
test -f "$broker"
test -f "$mcp"

echo "Packed and installed ServiceBusLite $version and ServiceBusLite.Mcp $version into isolated paths."
echo "Running installed-tool MCP packaging smoke tests (including installed-tool billing, Explorer and restart tests when present)."

broker_native=$(to_native_path "$broker")
mcp_native=$(to_native_path "$mcp")
broker_package_native=$(to_native_path "$broker_package")
mcp_package_native=$(to_native_path "$mcp_package")

SERVICEBUSLITE_MCP_SMOKE_VERSION="$version" \
SERVICEBUSLITE_MCP_SMOKE_BROKER="$broker_native" \
SERVICEBUSLITE_MCP_SMOKE_TOOL="$mcp_native" \
SERVICEBUSLITE_MCP_SMOKE_BROKER_PACKAGE="$broker_package_native" \
SERVICEBUSLITE_MCP_SMOKE_MCP_PACKAGE="$mcp_package_native" \
dotnet test tests/ServiceBusLite.Mcp.Tests/ServiceBusLite.Mcp.Tests.csproj \
  -c Release -warnaserror --disable-build-servers \
  --filter FullyQualifiedName~ServiceBusLite.Mcp.Tests \
  -- RunConfiguration.TreatNoTestsAsError=true
