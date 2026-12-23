#!/usr/bin/env bash
set -euo pipefail

if (( $# != 0 && $# != 2 )); then
    echo "Usage: bash tests/aspire-exports/smoke.sh [<feed> <version>]" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
if command -v cygpath >/dev/null; then root=$(cygpath -m "$root"); fi

work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-exp.XXXXXX")
if command -v cygpath >/dev/null; then work=$(cygpath -m "$work"); fi
cleanup() {
    # DCP can briefly hold its state files open on Windows.
    for delay in 1 2 4; do
        if rm -rf "$work" 2>/dev/null; then return; fi
        sleep "$delay"
    done
    rm -rf "$work"
}
trap cleanup EXIT

if (( $# == 2 )); then
    feed=$(cd "$1" && pwd)
    if command -v cygpath >/dev/null; then feed=$(cygpath -m "$feed"); fi
    version=$2
else
    feed=""
    version=""
fi

cd "$root"
export HOME="$work" USERPROFILE="$work" APPDATA="$work/roaming" LOCALAPPDATA="$work/local"
export DOTNET_CLI_HOME="$work" ASPIRE_HOME="$work/aspire" DOTNET_GENERATE_ASPNET_CERTIFICATE=false
export DOTNET_CLI_TELEMETRY_OPTOUT=1 ASPIRE_CLI_TELEMETRY_OPTOUT=1
export NUGET_PACKAGES="$work/packages" NUGET_HTTP_CACHE_PATH="${NUGET_HTTP_CACHE_PATH:-$work/http}" npm_config_cache="$work/npm"
export MSBUILDDISABLENODEREUSE=1
export TMP="$work" TEMP="$work" TMPDIR="$work"

if [[ -z "$feed" ]]; then
    version=$(dotnet msbuild src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj -getProperty:PackageVersion)
    feed="$work/feed"
    dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -warnaserror --disable-build-servers \
        --artifacts-path "$work/build" -o "$feed"
fi

if [[ ! -f "$feed/ServiceBusLite.Aspire.Hosting.$version.nupkg" ]]; then
    echo "Missing packed package: $feed/ServiceBusLite.Aspire.Hosting.$version.nupkg" >&2
    exit 1
fi

aspire() { dotnet tool exec --yes Aspire.Cli@17.0.2 -- "$@"; }

if [[ -n "${ASPIRE_DCP_PATH:-}" ]]; then
    if [[ ! -d "$ASPIRE_DCP_PATH" ]]; then
        echo "ASPIRE_DCP_PATH does not exist: $ASPIRE_DCP_PATH" >&2
        exit 1
    fi
    if command -v cygpath >/dev/null; then ASPIRE_DCP_PATH=$(cygpath -m "$ASPIRE_DCP_PATH"); fi
    export ASPIRE_DCP_PATH
    export ASPIRE_DASHBOARD_PATH="${ASPIRE_DASHBOARD_PATH:-$(dirname "$ASPIRE_DCP_PATH")/dashboard}"
    if command -v cygpath >/dev/null; then ASPIRE_DASHBOARD_PATH=$(cygpath -m "$ASPIRE_DASHBOARD_PATH"); fi
    if [[ -z "${ASPIRE_LAYOUT_PATH:-}" ]]; then
        candidate_layout=$(cd "$(dirname "$ASPIRE_DCP_PATH")/.." && pwd)
        if [[ -f "$candidate_layout/.aspire-bundle-version" ]]; then
            if command -v cygpath >/dev/null; then candidate_layout=$(cygpath -m "$candidate_layout"); fi
            export ASPIRE_LAYOUT_PATH="$candidate_layout"
        fi
    elif command -v cygpath >/dev/null; then
        ASPIRE_LAYOUT_PATH=$(cygpath -m "$ASPIRE_LAYOUT_PATH")
        export ASPIRE_LAYOUT_PATH
    fi
else
    export ASPIRE_LAYOUT_PATH="$work/runtime"
    aspire setup --install-path "$work/runtime"
    export ASPIRE_DCP_PATH="$work/runtime/bundle/dcp"
    export ASPIRE_DASHBOARD_PATH="$work/runtime/bundle/dashboard"
fi

mkdir "$work/ts" "$work/cs"
cp tests/aspire-exports/{apphost.mts,probe.mjs} "$work/ts/"
cp tests/aspire-exports/probe.mjs "$work/cs/"

(
    cd "$work/ts"
    # Give aspire add a project-local file to update.
    cat > nuget.config <<'XML'
<configuration>
  <packageSources><clear /><add key="nuget.org" value="https://api.nuget.org/v3/index.json" /></packageSources>
  <packageSourceMapping><clear /><packageSource key="nuget.org"><package pattern="*" /></packageSource></packageSourceMapping>
</configuration>
XML
    cat > aspire.config.json <<JSON
{
  "appHost": { "path": "apphost.mts", "language": "typescript/nodejs" },
  "sdk": { "version": "17.0.2" },
  "integrationSources": {
    "default": { "enabled": false },
    "local": { "source": "$feed" }
  }
}
JSON
    npm install --ignore-scripts --no-audit --no-fund typescript@5.9.3 @types/node@24 vscode-jsonrpc@8.2.1
    aspire integration search ServiceBusLite --non-interactive | grep -F ServiceBusLite.Aspire.Hosting
    aspire add ServiceBusLite.Aspire.Hosting --version "$version" --non-interactive
    aspire restore --non-interactive
    node node_modules/typescript/bin/tsc --strict --skipLibCheck --noEmit --module nodenext --target es2022 apphost.mts
)

(
    cd "$work/cs"
    cat > NuGet.Config <<XML
<configuration>
  <config>
    <add key="globalPackagesFolder" value="obj/packages" />
  </config>
  <packageSources>
    <clear />
    <add key="local" value="$feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <clear />
    <packageSource key="local">
      <package pattern="ServiceBusLite.Aspire.Hosting" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
XML
    cat > AppHost.csproj <<XML
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
    <OutputType>Exe</OutputType>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="Aspire.Hosting.AppHost" Version="17.0.2" />
    <PackageReference Include="ServiceBusLite.Aspire.Hosting" Version="[$version]" />
  </ItemGroup>
</Project>
XML
    cat > Program.cs <<'CS'
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
builder.Configuration["DcpPublisher:WaitForResourceCleanup"] = "true";
var bus = builder.AddServiceBusLite("messaging").WithLocalImage(args[0]);
builder.AddExecutable("probe", "node", ".", "probe.mjs").WithReference(bus).WaitFor(bus);
await using var app = builder.Build();
await app.StartAsync(timeout.Token);
var result = await app.ResourceNotifications.WaitForResourceAsync("probe",
    e => e.Snapshot.ExitCode != null || e.Snapshot.State?.Text == KnownResourceStates.FailedToStart, timeout.Token);
await app.StopAsync(timeout.Token);
return result.Snapshot.ExitCode ?? 1;
CS
    dotnet build -c Release -warnaserror --disable-build-servers --artifacts-path "$work/consumer" \
        -p:RestorePackagesPath="$work/cs/obj/packages"
    lower_version=$(printf '%s' "$version" | tr '[:upper:]' '[:lower:]')
    cmp "$feed/ServiceBusLite.Aspire.Hosting.$version.nupkg" \
        "$work/cs/obj/packages/servicebuslite.aspire.hosting/$lower_version/servicebuslite.aspire.hosting.$lower_version.nupkg"
    dotnet "$work/consumer/bin/AppHost/release/AppHost.dll" "${SERVICEBUSLITE_TEST_IMAGE_TAG:-local}"
)
echo 'Aspire exports and Node connection properties: OK'
